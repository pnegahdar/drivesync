package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func countContentOpens(t *testing.T) *atomic.Int64 {
	t.Helper()
	var opens atomic.Int64
	original := openLocal
	openLocal = func(root *os.Root, p string) (*os.File, error) {
		if p != ".drivesyncignore" {
			opens.Add(1)
		}
		return original(root, p)
	}
	t.Cleanup(func() { openLocal = original })
	return &opens
}

func TestRescanReadsOnlyChangedFiles(t *testing.T) {
	s, _ := testServer(t)
	c := s.Client(owner)
	f, k := folderFor(t, c, Limits{})
	r := replicaFor(t, c, f, k, "r", true)
	writeLocal(t, r, "kept", "same content")
	writeLocal(t, r, "edited", "before edit!")
	writeLocal(t, r, "removed", "gone soon")
	defer func(v time.Duration) { scanSettle = v }(scanSettle)
	scanSettle = -time.Hour // every file counts as settled

	first, e := r.ScanLocal()
	if e != nil {
		t.Fatal(e)
	}
	if got, want := first["kept"].hashString(), hashBytes([]byte("same content")); got != want {
		t.Fatalf("scanned hash = %s, want %s", got, want)
	}
	opens := countContentOpens(t)
	full := filepath.Join(r.dir, "edited")
	info, e := os.Stat(full)
	if e != nil {
		t.Fatal(e)
	}
	writeLocal(t, r, "edited", "after edit!!") // same size, same mtime below
	if e := os.Chtimes(full, info.ModTime(), info.ModTime()); e != nil {
		t.Fatal(e)
	}
	if e := os.Remove(filepath.Join(r.dir, "removed")); e != nil {
		t.Fatal(e)
	}

	second, e := r.ScanLocal()
	if e != nil {
		t.Fatal(e)
	}
	if opens.Load() != 1 {
		t.Fatalf("expected only edited file to be opened, got %d opens", opens.Load())
	}
	if second["kept"].Hash != first["kept"].Hash {
		t.Fatalf("unchanged file changed hash: %x vs %x", second["kept"].Hash, first["kept"].Hash)
	}
	if got := second["edited"].Hash; got == first["edited"].Hash {
		t.Fatalf("edited file kept its old hash: %x", got)
	}
	if _, ok := r.pendingHashes["removed"]; ok {
		t.Fatal("removed file stayed in pendingHashes")
	}
}

func TestRescanReadsRecentlyWrittenFiles(t *testing.T) {
	s, _ := testServer(t)
	c := s.Client(owner)
	f, k := folderFor(t, c, Limits{})
	r := replicaFor(t, c, f, k, "r", true)
	writeLocal(t, r, "fresh", "just written")
	if _, e := r.ScanLocal(); e != nil {
		t.Fatal(e)
	}
	if _, ok := r.pendingHashes["fresh"]; ok {
		t.Fatal("a file written within the settle window was trusted from its signature")
	}
}

func TestSignatureRespectsSettle(t *testing.T) {
	s, _ := testServer(t)
	c := s.Client(owner)
	f, k := folderFor(t, c, Limits{})
	r := replicaFor(t, c, f, k, "settle", true)

	// Written within scanSettle (2s): Sync commits the file, but must not
	// persist Mtime/Ctime on IndexEntry or in pendingHashes.
	writeLocal(t, r, "fresh", "v1-content")
	if e := r.Sync(syncCtx); e != nil {
		t.Fatal(e)
	}
	if got := r.index["fresh"]; got.Mtime != 0 || got.Ctime != 0 {
		t.Fatalf("unsettled upload persisted signature: %+v", got)
	}
	if _, ok := r.pendingHashes["fresh"]; ok {
		t.Fatal("unsettled file memoized in pendingHashes")
	}

	// Same-size edit within scanSettle must still be read on the next scan.
	opens := countContentOpens(t)
	writeLocal(t, r, "fresh", "v2-content")
	scanned, e := r.ScanLocal()
	if e != nil {
		t.Fatal(e)
	}
	if opens.Load() != 1 || scanned["fresh"].Hash == r.index["fresh"].Hash {
		t.Fatalf("unsettled edit missed: opens=%d hash=%x", opens.Load(), scanned["fresh"].Hash)
	}
	if _, ok := r.pendingHashes["fresh"]; ok {
		t.Fatal("unsettled modified file memoized in pendingHashes")
	}
	if e := r.Sync(syncCtx); e != nil {
		t.Fatal(e)
	}
	if got := r.index["fresh"]; got.Mtime != 0 || got.Ctime != 0 {
		t.Fatalf("unsettled update persisted signature: %+v", got)
	}

	// Once settled, a single scan records the signature in index.sqlite and
	// later scans do zero reads.
	defer func(v time.Duration) { scanSettle = v }(scanSettle)
	scanSettle = -time.Hour
	opens.Store(0)
	if _, e := r.ScanLocal(); e != nil {
		t.Fatal(e)
	}
	if opens.Load() != 1 {
		t.Fatalf("expected 1 settle hash read, got %d", opens.Load())
	}
	if got := loadAll(t, r.db)["fresh"]; got.Mtime == 0 && got.Ctime == 0 {
		t.Fatalf("settled scan did not persist signature to sqlite: %+v", got)
	}
	if len(r.pendingHashes) != 0 {
		t.Fatalf("tracked unchanged file stayed in pendingHashes: %v", r.pendingHashes)
	}
	opens.Store(0)
	if _, e := r.ScanLocal(); e != nil {
		t.Fatal(e)
	}
	if opens.Load() != 0 {
		t.Fatalf("expected 0 reads once memoized in index, got %d", opens.Load())
	}
}

func TestRestartHashesNothing(t *testing.T) {
	defer func(v time.Duration) { scanSettle = v }(scanSettle)
	scanSettle = -time.Hour

	s, _ := testServer(t)
	c := s.Client(owner)
	f, k := folderFor(t, c, Limits{})
	base := t.TempDir()
	dir := filepath.Join(base, "files")
	state := filepath.Join(base, "state")
	for i := 0; i < 2000; i++ {
		p := filepath.Join(dir, fmt.Sprintf("d%02d", i/100), fmt.Sprintf("f%04d.txt", i))
		if e := os.MkdirAll(filepath.Dir(p), 0700); e != nil {
			t.Fatal(e)
		}
		if e := os.WriteFile(p, []byte(fmt.Sprintf("payload-%04d", i)), 0600); e != nil {
			t.Fatal(e)
		}
	}
	// Plant an orphan staging file and an ignored directory with a marker to
	// exercise C1.6's attach/scan walk folding too.
	if e := os.WriteFile(filepath.Join(dir, "d00", ".drivesync-tmp-orphan"), []byte("stale"), 0600); e != nil {
		t.Fatal(e)
	}
	if e := os.MkdirAll(filepath.Join(dir, ".git", "nested"), 0700); e != nil {
		t.Fatal(e)
	}
	if e := os.WriteFile(filepath.Join(dir, ".git", "nested", rootMarker), []byte("{}"), 0600); e != nil {
		t.Fatal(e)
	}

	opts := Options{Name: "r", Manual: true, StateDir: state}
	r, e := Attach(syncCtx, c, f.ID, k, dir, opts)
	if e != nil {
		t.Fatal(e)
	}
	if e := r.Sync(syncCtx); e != nil {
		r.Close()
		t.Fatal(e)
	}
	if _, e := os.Lstat(filepath.Join(dir, "d00", ".drivesync-tmp-orphan")); !errors.Is(e, os.ErrNotExist) {
		r.Close()
		t.Fatalf("orphan staging file survived scan: %v", e)
	}
	if e := r.Close(); e != nil {
		t.Fatal(e)
	}

	opens := countContentOpens(t)
	r, e = Attach(syncCtx, c, f.ID, k, dir, opts)
	if e != nil {
		t.Fatal(e)
	}
	if e := r.Sync(syncCtx); e != nil {
		r.Close()
		t.Fatal(e)
	}
	if got := opens.Load(); got != 0 {
		r.Close()
		t.Fatalf("first pass after restart opened %d content files, want 0", got)
	}

	// touch -m on one file -> exactly one read.
	touched := filepath.Join(dir, "d07", "f0742.txt")
	bump := time.Now().Add(time.Minute)
	if e := os.Chtimes(touched, bump, bump); e != nil {
		r.Close()
		t.Fatal(e)
	}
	opens.Store(0)
	if e := r.Sync(syncCtx); e != nil {
		r.Close()
		t.Fatal(e)
	}
	if got := opens.Load(); got != 1 {
		r.Close()
		t.Fatalf("after touch -m on one file, got %d content opens, want 1", got)
	}
	if e := r.Close(); e != nil {
		t.Fatal(e)
	}

	// Remount simulation (new st_dev in saved index) -> still zero reads.
	renumberIndexDevices(t, state)
	opens.Store(0)
	r, e = Attach(syncCtx, c, f.ID, k, dir, opts)
	if e != nil {
		t.Fatal(e)
	}
	defer r.Close()
	if e := r.Sync(syncCtx); e != nil {
		t.Fatal(e)
	}
	if got := opens.Load(); got != 0 {
		t.Fatalf("after remount simulation (new Dev), got %d content opens, want 0", got)
	}
}

func TestApplyUpdateReadsOldFileOnce(t *testing.T) {
	for _, settled := range []bool{false, true} {
		t.Run(fmt.Sprintf("settled=%v", settled), func(t *testing.T) {
			if settled {
				defer func(v time.Duration) { scanSettle = v }(scanSettle)
				scanSettle = -time.Hour
			}
			s, _ := testServer(t)
			c := s.Client(owner)
			f, k := folderFor(t, c, Limits{})
			a := replicaFor(t, c, f, k, "a", true)
			b := replicaFor(t, c, f, k, "b", true)

			v1 := bytes.Repeat([]byte("A"), 8<<20)
			if e := os.WriteFile(filepath.Join(a.dir, "big.bin"), v1, 0600); e != nil {
				t.Fatal(e)
			}
			if e := a.Sync(syncCtx); e != nil {
				t.Fatal(e)
			}
			if e := b.Sync(syncCtx); e != nil {
				t.Fatal(e)
			}

			// Same-size 8 MiB update exercises every size-matching branch too.
			v2 := bytes.Repeat([]byte("B"), 8<<20)
			if e := os.WriteFile(filepath.Join(a.dir, "big.bin"), v2, 0600); e != nil {
				t.Fatal(e)
			}
			if e := a.Sync(syncCtx); e != nil {
				t.Fatal(e)
			}

			oldInfo, e := os.Lstat(filepath.Join(b.dir, "big.bin"))
			if e != nil {
				t.Fatal(e)
			}
			var reads atomic.Int64
			original := openLocal
			openLocal = func(root *os.Root, p string) (*os.File, error) {
				file, err := original(root, p)
				if err == nil {
					if info, se := file.Stat(); se == nil && os.SameFile(oldInfo, info) {
						reads.Add(1)
					}
				}
				return file, err
			}
			defer func() { openLocal = original }()

			if e := b.Sync(syncCtx); e != nil {
				t.Fatal(e)
			}
			if got := reads.Load(); got > 1 || (settled && got != 0) {
				t.Fatalf("updating unchanged 8 MiB file read old file %d times (settled=%v)", got, settled)
			}
			gotBytes, e := os.ReadFile(filepath.Join(b.dir, "big.bin"))
			if e != nil || !bytes.Equal(gotBytes, v2) {
				t.Fatalf("updated bytes mismatch: err=%v len=%d", e, len(gotBytes))
			}
			if len(b.Status().Conflicts) != 0 {
				t.Fatalf("unexpected conflicts: %v", b.Status().Conflicts)
			}
		})
	}
}

func TestDurableMkdirSyncsOnlyCreated(t *testing.T) {
	dir := t.TempDir()
	if e := os.MkdirAll(filepath.Join(dir, "a/b/c/d/e"), 0700); e != nil {
		t.Fatal(e)
	}
	root, e := os.OpenRoot(dir)
	if e != nil {
		t.Fatal(e)
	}
	defer root.Close()

	original := syncDirectoryFile
	defer func() { syncDirectoryFile = original }()
	var fsyncs int
	syncDirectoryFile = func(f *os.File) error {
		fsyncs++
		return original(f)
	}
	if e := durableMkdirAll(root, "a/b/c/d/e/leaf"); e != nil {
		t.Fatal(e)
	}
	if fsyncs != 1 {
		t.Fatalf("durableMkdirAll did %d parent fsyncs for 1 new leaf under 5 existing ancestors, want 1", fsyncs)
	}
	if e := durableMkdirAll(root, "a/b/c/d/e/leaf"); e != nil {
		t.Fatal(e)
	}
	if fsyncs != 1 {
		t.Fatalf("durableMkdirAll synced existing path: %d fsyncs, want 1", fsyncs)
	}
}

type directoryDownloadSpy struct {
	Client
	downloads    atomic.Int64
	downloadURLs atomic.Int64
	httpGets     atomic.Int64
	urlBase      string
}

func (c *directoryDownloadSpy) Download(ctx context.Context, folder, blob string) (io.ReadCloser, error) {
	c.downloads.Add(1)
	return c.Client.Download(ctx, folder, blob)
}

func (c *directoryDownloadSpy) DownloadURLs(ctx context.Context, folder string, blobs []string) ([]string, error) {
	c.downloadURLs.Add(1)
	out := make([]string, len(blobs))
	for i, id := range blobs {
		out[i] = c.urlBase + "/" + id
	}
	return out, nil
}

func TestFullModeDirectoryNoDownload(t *testing.T) {
	AllowLocalBlobURLs()
	s, _ := testServer(t)
	base := s.Client(owner)
	f, k := folderFor(t, base, Limits{})

	if e := s.Meta.Transaction(syncCtx, func(m *Metadata) error {
		for i := 0; i < 100; i++ {
			p := fmt.Sprintf("group-%02d/dir-%03d", i/10, i)
			if i%10 == 0 {
				p = fmt.Sprintf("group-%02d", i/10)
			}
			pid, err := PathID(k, f.ID, p)
			if err != nil {
				return err
			}
			blob := randomID()
			sealed, err := SealMetadata(k, f.ID, pid, FileMetadata{Path: p, BlobID: blob, Mode: 0755, Directory: true, Hash: "directory"})
			if err != nil {
				return err
			}
			m.Files[f.ID][pid] = Row{FolderID: f.ID, PathID: pid, Version: 1, BlobID: blob, Metadata: sealed, SealedSize: SealedSize(0)}
		}
		rec := m.Folders[f.ID]
		rec.Folder.Version = 1
		m.Folders[f.ID] = rec
		return nil
	}); e != nil {
		t.Fatal(e)
	}

	var spy *directoryDownloadSpy
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		spy.httpGets.Add(1)
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()
	spy = &directoryDownloadSpy{Client: base, urlBase: srv.URL}

	r := replicaFor(t, spy, f, k, "full", true)
	if e := r.Sync(syncCtx); e != nil {
		t.Fatal(e)
	}
	if spy.downloadURLs.Load() != 0 || spy.httpGets.Load() != 0 || spy.downloads.Load() != 0 {
		t.Fatalf("directory rows triggered downloads: DownloadURLs=%d GET=%d Download=%d", spy.downloadURLs.Load(), spy.httpGets.Load(), spy.downloads.Load())
	}
	if len(r.index) != 100 {
		t.Fatalf("indexed %d directories, want 100", len(r.index))
	}
	for p, entry := range r.index {
		info, e := os.Lstat(filepath.Join(r.dir, filepath.FromSlash(p)))
		if e != nil || !info.IsDir() || !entry.Directory || entry.Inode == 0 {
			t.Fatalf("%s: info=%v err=%v entry=%+v", p, info, e, entry)
		}
	}
}
