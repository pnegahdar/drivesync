package engine

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"golang.org/x/text/cases"
	"golang.org/x/text/unicode/norm"
)

func TestExactExistsMissingDoesNotReadDirectory(t *testing.T) {
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	r := &Replica{root: root}
	if r.exactExists("missing/deep/file") || r.exactListings != 0 {
		t.Fatalf("missing path needed %d directory reads", r.exactListings)
	}
}

func TestExactExistsUsesStoredCase(t *testing.T) {
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if err := root.WriteFile("Foo", nil, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := root.Lstat("foo"); os.IsNotExist(err) {
		t.Skip("case-sensitive filesystem")
	} else if err != nil {
		t.Fatal(err)
	}
	r := &Replica{root: root}
	if r.exactExists("foo") || !r.exactExists("Foo") {
		t.Fatal("exactExists accepted an alias or missed the stored spelling")
	}
	if runtime.GOOS == "darwin" {
		exact, known := exactDiskPath(root, "foo")
		if exact || !known {
			t.Fatal("Darwin name lookup did not distinguish foo from Foo")
		}
	}
}

func TestExactExistsLargeDarwinDirectory(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("Darwin exact name reader")
	}
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if err := root.Mkdir("entries", 0700); err != nil {
		t.Fatal(err)
	}
	for n := range 5000 {
		if err := root.WriteFile(fmt.Sprintf("entries/file%04d", n), nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	r := &Replica{root: root}
	for n := range 5000 {
		if !r.exactExists(fmt.Sprintf("entries/file%04d", n)) {
			t.Fatalf("did not find file %d", n)
		}
	}
	if r.exactListings > 2 {
		t.Fatalf("5000 calls used %d directory reads", r.exactListings)
	}
}

func TestDirtyOnDemandPreparationBoundsWork(t *testing.T) {
	s, _ := testServer(t)
	c := s.Client(owner)
	f, key := folderFor(t, c, Limits{})
	r := attachMeasure(t, c, f, key, t.TempDir())
	defer r.Close()
	r.local.watching = true
	for _, dir := range []string{"dirty", "cold", "cold/collapsed"} {
		if err := r.root.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.root.WriteFile("dirty/edited", []byte("edited"), 0600); err != nil {
		t.Fatal(err)
	}
	for n := range 20000 {
		local := fmt.Sprintf("cold/placeholder-%05d", n)
		if n == 0 {
			local = "dirty/edited"
		}
		r.index[local] = IndexEntry{Path: local, Local: local, Placeholder: true}
		r.trackSpecial(r.index[local], true)
	}
	for n := range 80000 {
		local := fmt.Sprintf("cold/collapsed/file-%05d", n)
		r.index[local] = IndexEntry{Path: local, Local: local, RemoteOnly: true}
		r.trackSpecial(r.index[local], true)
	}
	if _, err := r.ScanLocal(); err != nil {
		t.Fatal(err)
	}
	scope := r.localScanScope(map[string]bool{"dirty": false}, r.patterns())
	if scope == nil {
		t.Fatal("initial full scan did not establish a memo")
	}
	listed := 0
	r.remoteOnlyListed = func(local string) {
		listed++
		if local != "." && local != "dirty" {
			t.Errorf("on-demand preparation listed %q outside the route to the dirty folder", local)
		}
	}
	if err := r.prepareRemoteOnly(t.Context(), scope); err != nil {
		t.Fatal(err)
	}
	if err := r.hydrateRequested(t.Context(), scope); err != nil {
		t.Fatal(err)
	}
	if listed != 2 || r.placeholderStats > 10 {
		t.Fatalf("directory lists=%d placeholder stats=%d", listed, r.placeholderStats)
	}
	t.Logf("directory lists=%d placeholder stats=%d", listed, r.placeholderStats)
}

func TestDirtyCollapsedRemovalStillPauses(t *testing.T) {
	s, _ := testServer(t)
	f, key := folderFor(t, s.Client(owner), Limits{})
	r := attachMeasure(t, s.Client(owner), f, key, t.TempDir())
	defer r.Close()
	r.local.watching = true
	if err := r.root.Mkdir("collapsed", 0700); err != nil {
		t.Fatal(err)
	}
	r.collapsed = map[string]bool{"collapsed": true}
	r.Remember(IndexEntry{Path: "collapsed", Local: "collapsed", Directory: true, Mode: 0700, Hash: indexHash("directory")})
	for n := range 6 {
		p := fmt.Sprintf("collapsed/file%d", n)
		r.Remember(IndexEntry{Path: p, Local: p, RemoteOnly: true, Size: 100})
	}
	if _, err := r.ScanLocal(); err != nil {
		t.Fatal(err)
	}
	if err := r.root.Remove("collapsed"); err != nil {
		t.Fatal(err)
	}
	local, changes, err := r.scanLocal(map[string]bool{".": false, "collapsed": true})
	if err != nil {
		t.Fatal(err)
	}
	if changes.paths == nil {
		t.Fatal("expected scoped deletion candidates")
	}
	r.includeRemoteOnly(local, changes)
	if err := r.deleteSafety(local, changes); err == nil {
		t.Fatal("disappearance of six collapsed files passed the mass-removal guard")
	}
}

func TestPullAuthenticatesMetadataOncePerRow(t *testing.T) {
	s, _ := testServer(t)
	c := s.Client(owner)
	f, key := folderFor(t, c, Limits{})
	const files = 1000
	dirs := seedMeasureRows(t, s, f, key, files)
	r := attachMeasure(t, c, f, key, t.TempDir())
	defer r.Close()
	if err := r.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	if r.metadataOpens != files+int64(dirs) {
		t.Fatalf("%d metadata opens for %d rows", r.metadataOpens, files+dirs)
	}
	t.Logf("metadata opens=%d rows=%d", r.metadataOpens, files+dirs)
}

func TestLocalDeletesBatchIndexCommits(t *testing.T) {
	s, meta := testServer(t)
	c := s.Client(owner)
	f, key := folderFor(t, c, Limits{})
	state := t.TempDir()
	r, err := Attach(t.Context(), c, f.ID, key, filepath.Join(state, "files"), Options{Manual: true, StateDir: filepath.Join(state, "index")})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	const count = 10000
	entries := make([]IndexEntry, 0, count)
	err = meta.Transaction(maintenanceScope(t.Context(), f.ID, nil, []string{}, []string{}), func(m *Metadata) error {
		for n := range count {
			p := fmt.Sprintf("removed-%05d", n)
			pid, err := r.crypto.pathID(p)
			if err != nil {
				return err
			}
			m.Files[f.ID][pid] = Row{FolderID: f.ID, PathID: pid, Version: 1}
			entries = append(entries, IndexEntry{Path: p, Local: p, Version: 1, Size: 1})
		}
		f := m.Folders[f.ID]
		f.Folder.Version = 1
		m.Folders[f.Folder.ID] = f
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.saveEntries(entries); err != nil {
		t.Fatal(err)
	}
	r.version = 1
	r.allowMassDelete = true
	if _, err := r.db.Exec("PRAGMA wal_autocheckpoint=0"); err != nil {
		t.Fatal(err)
	}
	if _, err := r.db.Exec("PRAGMA wal_checkpoint(TRUNCATE)"); err != nil {
		t.Fatal(err)
	}
	if err := r.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	for p, entry := range r.index {
		if !entry.Deleted {
			t.Fatalf("index still tracks %s", p)
		}
	}
	wal, err := os.ReadFile(filepath.Join(state, "index", "index.sqlite-wal"))
	if err != nil || len(wal) < 32 {
		t.Fatalf("WAL: bytes=%d error=%v", len(wal), err)
	}
	frameSize := int(binary.BigEndian.Uint32(wal[8:12])) + 24
	var commits int
	for offset := 32; offset+frameSize <= len(wal); offset += frameSize {
		if binary.BigEndian.Uint32(wal[offset+4:offset+8]) != 0 {
			commits++
		}
	}
	if commits == 0 || commits > 50 {
		t.Fatalf("10k deletes used %d SQLite commits", commits)
	}
	t.Logf("10k deletes used %d SQLite commits", commits)
}

func TestCompiledIgnoreRulesMatchV057(t *testing.T) {
	patterns := []string{"", " # comment ", "*.TMP", "/a/*.Txt", "cache/", "**/bak/**", "Straße", " café/ ", "a/**/all", "/"}
	for n := len(patterns); n < 50; n++ {
		patterns = append(patterns, fmt.Sprintf("/dir%d/%s", n, []string{"**/k?[0-9]", "*.Named", "temp/", "**", "[bad"}[n%5]))
	}
	const guide = "READ MÉ.txt"
	compiled := compileIgnoreRules(patterns, guide)
	legacyFold := func(p string) string {
		return strings.ToLower(norm.NFC.String(cases.Fold().String(norm.NFC.String(p))))
	}
	legacyOne := func(p string, dir bool) bool {
		p = legacyFold(p)
		base := path.Base(p)
		if base == legacyFold(guide) || base == ".ds_store" || base == ".drivesyncignore" || strings.HasPrefix(base, ".drivesync") || strings.HasPrefix(base, ".~") || strings.HasPrefix(base, "~$") || strings.HasSuffix(base, "~") || strings.HasSuffix(base, ".swp") || strings.HasSuffix(base, ".swo") || strings.HasSuffix(base, ".tmp") || strings.Contains("/"+p+"/", "/.git/") {
			return true
		}
		for _, raw := range patterns {
			pattern := legacyFold(strings.TrimSpace(raw))
			if pattern == "" || strings.HasPrefix(pattern, "#") {
				continue
			}
			onlyDir := strings.HasSuffix(pattern, "/")
			pattern = strings.TrimSuffix(pattern, "/")
			if onlyDir && !dir {
				continue
			}
			anchored := strings.HasPrefix(pattern, "/")
			pattern = strings.TrimPrefix(pattern, "/")
			if globPath(strings.Split(pattern, "/"), strings.Split(p, "/")) {
				return true
			}
			if !anchored && !strings.Contains(pattern, "/") {
				if ok, _ := path.Match(pattern, base); ok {
					return true
				}
			}
		}
		return false
	}
	parents := []string{"a", "cache", "CAFE\u0301", "x/bak", "b/STRASSE", "some/.Git", "a/three/deep", "other", "dir24", "dir22/temp"}
	bases := []string{"README", "read me\u0301.txt", "ALL", "test.txt", "hidden.tmp", "a.Named", "kX9", ".DS_Store", "Café", "notes"}
	for n := range 10000 {
		p := fmt.Sprintf("%s/%s", parents[n%len(parents)], bases[(n/len(parents))%len(bases)])
		if n%3 == 0 {
			p = fmt.Sprintf("dir%d/%s/%s", n%50, p, []string{"z", "file", "file.Named"}[(n/3)%3])
		}
		dir := n%2 == 0
		want := legacyOne(p, dir)
		for parent := path.Dir(p); !want && parent != "."; parent = path.Dir(parent) {
			want = legacyOne(parent, true)
		}
		if got := compiled.ignore(p, dir); got != want {
			t.Fatalf("path %q directory=%v: %v, want %v", p, dir, got, want)
		}
	}
}

type uploadBatchRecorder struct {
	Client
	sizes []int
}

func (c *uploadBatchRecorder) Commit(ctx context.Context, folder string, mut []Mutation) (Delta, error) {
	c.sizes = append(c.sizes, len(mut))
	return c.Client.Commit(ctx, folder, mut)
}

func TestReplicaUploadBatchLimits(t *testing.T) {
	for _, tc := range []struct {
		name         string
		files, bytes int
		want         []int
	}{
		{"mutations", 257, ChunkSize + 1, []int{256, 1}},
		{"sealed bytes", 3, 12 << 20, []int{2, 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// A slow transfer flushes what is ready; only the limits may here.
			large, small := largeIdleFlushDelay, smallIdleFlushDelay
			largeIdleFlushDelay, smallIdleFlushDelay = time.Minute, time.Minute
			t.Cleanup(func() { largeIdleFlushDelay, smallIdleFlushDelay = large, small })
			s, _ := testServer(t)
			c := &uploadBatchRecorder{Client: s.Client(owner)}
			f, key := folderFor(t, c, Limits{})
			r := replicaFor(t, c, f, key, "batch-limit", true)
			content := strings.Repeat("a", tc.bytes)
			for n := range tc.files {
				writeLocal(t, r, fmt.Sprintf("batch-%02d", n), content)
			}
			if err := r.Sync(t.Context()); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(c.sizes, tc.want) {
				t.Fatalf("commit sizes %v, want %v", c.sizes, tc.want)
			}
		})
	}
}

type exportURLFixture struct {
	Client
	folder  Folder
	rows    []Row
	blobs   [][]byte
	host    string
	batches []int
	proxy   int
}

func (c *exportURLFixture) GetFolder(context.Context, string) (Folder, error) {
	return c.folder, nil
}

func (c *exportURLFixture) exportPage(context.Context, string, uint64, string) (Delta, error) {
	return Delta{Full: true, Version: c.folder.Version, Rows: c.rows}, nil
}

func (c *exportURLFixture) DownloadURLs(_ context.Context, folder string, blobs []string) ([]string, error) {
	c.batches = append(c.batches, len(blobs))
	if folder != c.folder.ID {
		return nil, ErrDenied
	}
	if len(blobs) == 1 {
		return nil, errors.New("signing temporarily unavailable")
	}
	urls := make([]string, len(blobs))
	for i := range blobs {
		urls[i] = c.host + "/" + strconv.Itoa(i)
	}
	urls[0] = ""
	return urls, nil
}

func (c *exportURLFixture) Download(_ context.Context, folder, blob string) (io.ReadCloser, error) {
	c.proxy++
	for i, row := range c.rows {
		if row.FolderID == folder && row.BlobID == blob {
			return io.NopCloser(bytes.NewReader(c.blobs[i])), nil
		}
	}
	return nil, ErrDenied
}

func TestExportUsesSignedURLBatchesAndFallsBack(t *testing.T) {
	key, id := NewFolderKey(), randomID()
	c := &exportURLFixture{folder: Folder{ID: id, Version: 1, KeyCheck: KeyCheck(key, id)}}
	const files = 257
	for i := range files {
		p := fmt.Sprintf("file-%03d", i)
		pid, err := PathID(key, id, p)
		if err != nil {
			t.Fatal(err)
		}
		blob := randomID()
		meta, err := SealMetadata(key, id, pid, FileMetadata{Path: p, BlobID: blob, Size: int64(len(p)), Hash: hashBytes([]byte(p))})
		if err != nil {
			t.Fatal(err)
		}
		var sealed bytes.Buffer
		if err := SealContent(&sealed, strings.NewReader(p), key, id, blob, pid); err != nil {
			t.Fatal(err)
		}
		c.blobs = append(c.blobs, sealed.Bytes())
		c.rows = append(c.rows, Row{FolderID: id, BlobID: blob, PathID: pid, SealedSize: int64(sealed.Len()), Metadata: meta, Version: 1})
	}
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		i, err := strconv.Atoi(strings.TrimPrefix(r.URL.Path, "/"))
		if err != nil || i < 2 || i >= files {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write(c.blobs[i])
	}))
	defer host.Close()
	c.host = host.URL
	visits := 0
	err := ExportFolder(t.Context(), c, id, key, func(meta FileMetadata, read func(io.Writer) error) error {
		var got bytes.Buffer
		if err := read(&got); err != nil {
			return err
		}
		want := fmt.Sprintf("file-%03d", visits)
		if got.String() != want || meta.Path != want {
			t.Fatalf("visit %d read %q metadata %q", visits, got.String(), meta.Path)
		}
		visits++
		return nil
	})
	if err != nil || visits != files || c.proxy != 3 || !slices.Equal(c.batches, []int{256, 1}) {
		t.Fatalf("exported=%d proxy=%d batches=%v error=%v", visits, c.proxy, c.batches, err)
	}
}
