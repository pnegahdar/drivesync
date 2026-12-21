package engine

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type reserveBaseRecorder struct {
	Client
	lastPathID string
	lastBase   uint64
	calls      int
}

func (r *reserveBaseRecorder) Reserve(ctx context.Context, id string, req UploadRequest) (Ticket, error) {
	r.calls++
	r.lastPathID = req.PathID
	r.lastBase = req.BaseVersion
	return r.Client.Reserve(ctx, id, req)
}

func TestHorizonPrunesTombstones(t *testing.T) {
	for _, httpMode := range []bool{false, true} {
		t.Run(map[bool]string{false: "inprocess", true: "http"}[httpMode], func(t *testing.T) {
			s, _ := testServer(t)
			now := time.Now().UTC().Truncate(time.Second)
			s.Now = func() time.Time { return now }
			s.TombstoneTTL = time.Hour
			c := clients(t, s, httpMode)(owner)
			f, k := folderFor(t, c, Limits{})

			keepRow := putRemote(t, c, f, k, "keep.txt", 0, []byte("keep"), 0600)
			_ = keepRow
			doomedRow := putRemote(t, c, f, k, "nested/doomed.txt", 0, []byte("doomed"), 0600)
			laterRow := putRemote(t, c, f, k, "later.txt", 0, []byte("later"), 0600)

			baseDir := t.TempDir()
			filesDir := filepath.Join(baseDir, "files")
			stateDir := filepath.Join(baseDir, "state")
			r, e := Attach(syncCtx, c, f.ID, k, filesDir, Options{
				Name:           "prune",
				Manual:         true,
				StateDir:       stateDir,
				RescanInterval: time.Hour,
				RetryInterval:  10 * time.Millisecond,
			})
			if e != nil {
				t.Fatal(e)
			}
			t.Cleanup(func() { r.Close() })

			if e := r.Sync(syncCtx); e != nil {
				t.Fatal(e)
			}

			// Delete nested/doomed.txt at t=0 so it expires first.
			delDoomed, e := c.Commit(syncCtx, f.ID, []Mutation{{
				PathID:      doomedRow.PathID,
				BaseVersion: doomedRow.Version,
				Deleted:     true,
			}})
			if e != nil {
				t.Fatal(e)
			}
			doomedTombVersion := delDoomed.Rows[0].Version

			// Delete later.txt 40 minutes later so its tombstone stays above the compacted horizon.
			now = now.Add(40 * time.Minute)
			delLater, e := c.Commit(syncCtx, f.ID, []Mutation{{
				PathID:      laterRow.PathID,
				BaseVersion: laterRow.Version,
				Deleted:     true,
			}})
			if e != nil {
				t.Fatal(e)
			}
			laterTombVersion := delLater.Rows[0].Version

			if e := r.Sync(syncCtx); e != nil {
				t.Fatal(e)
			}
			if entry, ok := r.index["nested/doomed.txt"]; !ok || !entry.Deleted || entry.Version != doomedTombVersion {
				t.Fatalf("expected deleted index entry before compaction, got ok=%v entry=%+v", ok, entry)
			}
			var tombCount, entryCount int
			if e := r.db.QueryRow("SELECT count(*) FROM tombstones WHERE id=?", doomedRow.PathID).Scan(&tombCount); e != nil || tombCount != 1 {
				t.Fatalf("expected tombstone row before compaction: count=%d err=%v", tombCount, e)
			}
			if e := r.db.QueryRow("SELECT count(*) FROM entries WHERE name='doomed.txt'").Scan(&entryCount); e != nil || entryCount != 1 {
				t.Fatalf("expected entries row before compaction: count=%d err=%v", entryCount, e)
			}

			// Release deleted blobs, expire only nested/doomed.txt (total 70m > 1h; later.txt is 30m < 1h), and compact.
			if e := s.CollectGarbage(syncCtx); e != nil {
				t.Fatal(e)
			}
			now = now.Add(30 * time.Minute)
			if e := s.CompactTombstones(syncCtx); e != nil {
				t.Fatal(e)
			}

			// Trigger a next change so caught-up replica learns the new horizon and prunes.
			putRemote(t, c, f, k, "next.txt", 0, []byte("next"), 0600)
			if e := r.Sync(syncCtx); e != nil {
				t.Fatal(e)
			}

			if r.horizon < doomedTombVersion || r.horizon >= laterTombVersion {
				t.Fatalf("unexpected replica horizon=%d (doomed=%d later=%d)", r.horizon, doomedTombVersion, laterTombVersion)
			}
			if persisted := loadHorizon(r.db); persisted != r.horizon {
				t.Fatalf("persisted horizon=%d != r.horizon=%d", persisted, r.horizon)
			}
			if _, ok := r.index["nested/doomed.txt"]; ok {
				t.Fatalf("compacted tombstone remained in r.index: %+v", r.index["nested/doomed.txt"])
			}
			if _, ok := r.byID[indexHash(doomedRow.PathID)]; ok {
				t.Fatal("compacted tombstone remained in r.byID")
			}
			if e := r.db.QueryRow("SELECT count(*) FROM entries WHERE name='doomed.txt'").Scan(&entryCount); e != nil || entryCount != 0 {
				t.Fatalf("compacted tombstone remained in entries: count=%d err=%v", entryCount, e)
			}
			var dirCount int
			if e := r.db.QueryRow("SELECT count(*) FROM dirs WHERE name='nested'").Scan(&dirCount); e != nil || dirCount != 0 {
				t.Fatalf("emptied parent dir remained in dirs: count=%d err=%v", dirCount, e)
			}
			if e := r.db.QueryRow("SELECT count(*) FROM tombstones WHERE id=?", doomedRow.PathID).Scan(&tombCount); e != nil || tombCount != 0 {
				t.Fatalf("compacted tombstone remained in tombstones: count=%d err=%v", tombCount, e)
			}

			// Uncompacted tombstone above horizon must still be retained.
			if entry, ok := r.index["later.txt"]; !ok || !entry.Deleted || entry.Version != laterTombVersion {
				t.Fatalf("uncompacted tombstone lost: ok=%v entry=%+v", ok, entry)
			}
			if e := r.db.QueryRow("SELECT count(*) FROM tombstones WHERE id=?", laterRow.PathID).Scan(&tombCount); e != nil || tombCount != 1 {
				t.Fatalf("uncompacted tombstone lost from tombstones: count=%d err=%v", tombCount, e)
			}

			// Recreate nested/doomed.txt locally and verify Reserve uses base 0 and succeeds.
			rec := &reserveBaseRecorder{Client: c}
			if e := r.Close(); e != nil {
				t.Fatal(e)
			}
			r, e = Attach(syncCtx, rec, f.ID, k, filesDir, Options{
				Name:           "prune",
				Manual:         true,
				StateDir:       stateDir,
				RescanInterval: time.Hour,
				RetryInterval:  10 * time.Millisecond,
			})
			if e != nil {
				t.Fatal(e)
			}
			if r.horizon != loadHorizon(r.db) || r.horizon < doomedTombVersion {
				t.Fatalf("reattached replica lost horizon: %d", r.horizon)
			}
			writeTreeFile(t, filepath.Join(filesDir, "nested/doomed.txt"), "recreated")
			if e := r.Sync(syncCtx); e != nil {
				t.Fatalf("recreate sync failed: %v", e)
			}
			if rec.calls == 0 || rec.lastPathID != doomedRow.PathID || rec.lastBase != 0 {
				t.Fatalf("expected Reserve with base 0 for %s, got calls=%d pid=%s base=%d", doomedRow.PathID, rec.calls, rec.lastPathID, rec.lastBase)
			}
			if got := remoteFiles(t, c, f, k)["nested/doomed.txt"]; got != "recreated" {
				t.Fatalf("remote recreated content=%q", got)
			}
		})
	}
}

func TestAliasMapsStoreOnlyAliases(t *testing.T) {
	s, _ := testServer(t)
	c := s.Client(owner)
	f, k := folderFor(t, c, Limits{})

	putRemote(t, c, f, k, "plain/lower.txt", 0, []byte("lower"), 0600)
	putRemote(t, c, f, k, "Mixed/Readme.MD", 0, []byte("mixed"), 0600)
	putRemote(t, c, f, k, "COLLIDE.txt", 0, []byte("first-upper"), 0600)
	putRemote(t, c, f, k, "collide.txt", 0, []byte("second-lower"), 0600)

	r := lazyReplica(t, c, f, k)
	if e := r.Sync(syncCtx); e != nil {
		t.Fatal(e)
	}

	// Only collide.txt has Local != Path (a lowercase conflict alias).
	if len(r.byLocal) != 1 {
		t.Fatalf("expected exactly 1 alias in byLocal, got %d: %v", len(r.byLocal), r.byLocal)
	}
	lowerEntry := r.index["collide.txt"]
	if lowerEntry.Local == "collide.txt" || foldPath(lowerEntry.Local) != lowerEntry.Local {
		t.Fatalf("expected lowercase conflict alias for collide.txt, got %q", lowerEntry.Local)
	}
	// byFold should contain only entries where foldPath(Local) != Local:
	// Mixed/Readme.MD and COLLIDE.txt (and implicit/explicit uppercase dirs if indexed), never plain/lower.txt or lowercase alias.
	if _, hasPlain := r.byFold["plain/lower.txt"]; hasPlain {
		t.Fatal("byFold stored identity lowercase entry plain/lower.txt")
	}
	if _, hasLowerAlias := r.byFold[lowerEntry.Local]; hasLowerAlias {
		t.Fatalf("byFold stored already-folded alias %q", lowerEntry.Local)
	}

	// Both accessors must resolve all four entries, including folded lookup of the lowercase alias.
	for _, tc := range []struct {
		local  string
		folded string
		want   string
	}{
		{"plain/lower.txt", "plain/lower.txt", "plain/lower.txt"},
		{"Mixed/Readme.MD", "mixed/readme.md", "Mixed/Readme.MD"},
		{"COLLIDE.txt", "collide.txt", "COLLIDE.txt"},
		{lowerEntry.Local, foldPath(strings.ToUpper(lowerEntry.Local)), "collide.txt"},
	} {
		if got, ok := r.pathByLocal(tc.local); !ok || got != tc.want {
			t.Fatalf("pathByLocal(%q) = (%q, %v), want %q", tc.local, got, ok, tc.want)
		}
		if got, ok := r.foldedPath(tc.folded); !ok || got != tc.want {
			t.Fatalf("foldedPath(%q) = (%q, %v), want %q", tc.folded, got, ok, tc.want)
		}
		if got := r.remotePath(tc.local); got != tc.want {
			t.Fatalf("remotePath(%q) = %q, want %q", tc.local, got, tc.want)
		}
	}

	// Forgetting removes aliases cleanly (including the materialized Mixed directory).
	if e := r.forgetAll([]string{"collide.txt", "COLLIDE.txt", "Mixed/Readme.MD", "Mixed"}); e != nil {
		t.Fatal(e)
	}
	if len(r.byLocal) != 0 || len(r.byFold) != 0 {
		t.Fatalf("aliases survived forgetAll: byLocal=%v byFold=%v", r.byLocal, r.byFold)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type samplingReadCloser struct {
	io.ReadCloser
	bytes  int64
	nextAt int64
	sample func()
}

func (s *samplingReadCloser) Read(p []byte) (int, error) {
	n, err := s.ReadCloser.Read(p)
	s.bytes += int64(n)
	if s.bytes >= s.nextAt {
		s.nextAt = s.bytes + (4 << 20)
		s.sample()
	}
	return n, err
}

func replicaStateDigest(t *testing.T, r *Replica) string {
	t.Helper()
	h := sha256.New()
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], r.version)
	h.Write(buf[:])
	binary.BigEndian.PutUint64(buf[:], r.horizon)
	h.Write(buf[:])

	collapsedKeys := make([]string, 0, len(r.collapsed))
	for k, v := range r.collapsed {
		if v {
			collapsedKeys = append(collapsedKeys, k)
		}
	}
	sort.Strings(collapsedKeys)
	for _, k := range collapsedKeys {
		fmt.Fprintf(h, "C:%s\n", k)
	}

	paths := make([]string, 0, len(r.index))
	for p := range r.index {
		paths = append(paths, p)
	}
	sort.Strings(paths)
	for _, p := range paths {
		i := r.index[p]
		fmt.Fprintf(h, "I:%s|%s|%x|%x|%d|%d|%o|%t|%t|%t|%t\n",
			i.Path, i.Local, i.Hash, i.Blob, i.Version, i.Size, i.Mode,
			i.Placeholder, i.RemoteOnly, i.Deleted, i.Directory)
	}

	var stored []string
	if e := LoadIndex(r.db, func(i IndexEntry) error {
		stored = append(stored, fmt.Sprintf("S:%s|%s|%x|%x|%d|%d|%o|%t|%t|%t|%t\n",
			i.Path, i.Local, i.Hash, i.Blob, i.Version, i.Size, i.Mode,
			i.Placeholder, i.RemoteOnly, i.Deleted, i.Directory))
		return nil
	}); e != nil {
		t.Fatal(e)
	}
	sort.Strings(stored)
	for _, s := range stored {
		io.WriteString(h, s)
	}

	rows, e := r.db.Query("SELECT id, version FROM tombstones ORDER BY id")
	if e != nil {
		t.Fatal(e)
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var v uint64
		if e := rows.Scan(&id, &v); e != nil {
			t.Fatal(e)
		}
		fmt.Fprintf(h, "T:%s=%d\n", id, v)
	}
	if e := rows.Err(); e != nil {
		t.Fatal(e)
	}
	return hex.EncodeToString(h.Sum(nil))
}

func runBufferedReferencePull(t *testing.T, c Client, f Folder, k FolderKey, dir, state string) string {
	t.Helper()
	// Wrap Client interface so ChangesPages is not exposed, and run DecodeSnapshot
	// + buffered Changes into single pullDelta calls (the pre-streaming buffered path).
	onlyClient := struct{ Client }{Client: c}
	r, e := Attach(syncCtx, onlyClient, f.ID, k, dir, Options{
		Manual:                true,
		OnDemand:              true,
		MaxFolderPlaceholders: 100,
		StateDir:              state,
	})
	if e != nil {
		t.Fatal(e)
	}
	defer r.Close()

	r.noSnapshot = true
	version, u, e := c.Snapshot(syncCtx, f.ID)
	if e != nil || version == 0 || u == "" {
		t.Fatalf("expected snapshot for buffered reference: v=%d u=%q err=%v", version, u, e)
	}
	req, ok := blobRequest(syncCtx, u, allowLocalBlobURLs)
	if !ok {
		t.Fatal("blobRequest rejected snapshot URL")
	}
	resp, e := blobHTTP.Do(req)
	if e != nil {
		t.Fatal(e)
	}
	snapDelta, e := DecodeSnapshot(directBody{resp.Body}, f.ID, version)
	resp.Body.Close()
	if e != nil {
		t.Fatal(e)
	}
	snapMeta := make(map[string]FileMetadata, len(snapDelta.Rows))
	for _, row := range snapDelta.Rows {
		m, err := r.openMetadata(row)
		if err != nil {
			t.Fatal(err)
		}
		snapMeta[row.PathID] = m
	}
	if e := r.pullDelta(syncCtx, nil, snapDelta, snapMeta); e != nil {
		t.Fatal(e)
	}
	snapDelta = Delta{}
	snapMeta = nil

	changesDelta, e := c.Changes(syncCtx, f.ID, r.version)
	if e != nil {
		t.Fatal(e)
	}
	if e := r.pullDelta(syncCtx, nil, changesDelta, nil); e != nil {
		t.Fatal(e)
	}
	return replicaStateDigest(t, r)
}

func TestStreamingPullBoundedMemory(t *testing.T) {
	snapshotFiles := 5_000
	extraUpdates := 300
	extraCreates := 300
	extraDeletes := 300
	limitBytes := int64(32 << 20)
	if os.Getenv("DRIVESYNC_STREAM_200K") == "1" || os.Getenv("DRIVESYNC_MEASURE") == "1" {
		snapshotFiles = 200_000
		extraUpdates = 400
		extraCreates = 400
		extraDeletes = 400
		limitBytes = 64 << 20
	}
	const seedBatch = 10_000

	s, _ := testServer(t)
	s.SnapshotRows = 1000
	dirBlobs, e := OpenDirectoryBlobStore(t.TempDir())
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { dirBlobs.Close() })

	var sampleHook atomic.Pointer[func()]
	sample := func() {
		if fn := sampleHook.Load(); fn != nil {
			(*fn)()
		}
	}

	store := &signedTestStore{BlobStore: dirBlobs}
	store.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		parts := strings.Split(strings.TrimPrefix(req.URL.Path, "/"), "/")
		stream, err := store.Open(req.Context(), parts[0], parts[1])
		if err != nil {
			http.Error(w, "missing", http.StatusNotFound)
			return
		}
		defer stream.Close()
		_, _ = io.Copy(w, stream)
	}))
	t.Cleanup(store.server.Close)
	s.Blobs = store

	var rpcPages atomic.Int64
	authority := httptest.NewServer(s.Handler(func(*http.Request) (Principal, error) { return owner, nil }))
	t.Cleanup(authority.Close)

	hc := NewHTTPClient(authority.URL, http.Header{"Authorization": {"Bearer test"}})
	baseTransport := hc.HTTP.Transport
	hc.HTTP.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/rpc" {
			rpcPages.Add(1)
			sample()
		}
		return baseTransport.RoundTrip(req)
	})
	origBlobTransport := blobHTTP.Transport
	blobHTTP.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		resp, err := origBlobTransport.RoundTrip(req)
		if err == nil && resp != nil && resp.Body != nil {
			resp.Body = &samplingReadCloser{ReadCloser: resp.Body, sample: sample}
		}
		return resp, err
	})
	t.Cleanup(func() { blobHTTP.Transport = origBlobTransport })
	f, k := folderFor(t, hc, Limits{})
	crypto := newFolderCrypto(k, f.ID)

	filePath := func(i int) string {
		return fmt.Sprintf("d%02d/f%06d", i%10, i)
	}
	makeRow := func(p string, ver uint64, seed uint64) Row {
		pid, err := crypto.pathID(p)
		if err != nil {
			t.Fatal(err)
		}
		var h [32]byte
		binary.LittleEndian.PutUint64(h[:8], seed+1)
		var b [16]byte
		binary.LittleEndian.PutUint64(b[:8], seed+1)
		blobID := hex.EncodeToString(b[:])
		size := int64(100 + seed%1000)
		sealed, err := crypto.sealMetadata(pid, FileMetadata{
			Path:   p,
			BlobID: blobID,
			Hash:   hex.EncodeToString(h[:]),
			Size:   size,
			Mode:   0644,
		})
		if err != nil {
			t.Fatal(err)
		}
		return Row{
			FolderID:   f.ID,
			PathID:     pid,
			BlobID:     blobID,
			Metadata:   sealed,
			Version:    ver,
			SealedSize: SealedSize(size),
		}
	}

	makeDirRow := func(p string, ver uint64) Row {
		pid, err := crypto.pathID(p)
		if err != nil {
			t.Fatal(err)
		}
		blobID := randomID()
		sealed, err := crypto.sealMetadata(pid, FileMetadata{
			Path:      p,
			BlobID:    blobID,
			Hash:      "directory",
			Mode:      0755,
			Directory: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		return Row{
			FolderID:   f.ID,
			PathID:     pid,
			BlobID:     blobID,
			Metadata:   sealed,
			Version:    ver,
			SealedSize: SealedSize(0),
		}
	}

	// Seed 10 parent directories + 200,000 rows in scoped 10k-row transactions
	// so seeding never loads the whole files table back into RAM.
	for start := 0; start < snapshotFiles; start += seedBatch {
		end := min(start+seedBatch, snapshotFiles)
		batch := make([]Row, 0, end-start+10)
		if start == 0 {
			for d := 0; d < 10; d++ {
				batch = append(batch, makeDirRow(fmt.Sprintf("d%02d", d), 1))
			}
		}
		for i := start; i < end; i++ {
			batch = append(batch, makeRow(filePath(i), 1, uint64(i)))
		}
		pids := make([]string, len(batch))
		for i, row := range batch {
			pids[i] = row.PathID
		}
		scope := context.WithValue(context.Background(), scopeKey{}, Scope{
			Folder:  f.ID,
			Paths:   pids,
			Tickets: []string{},
			Garbage: []string{},
		})
		err := s.Meta.Transaction(scope, func(m *Metadata) error {
			files := m.Files[f.ID]
			for _, row := range batch {
				files[row.PathID] = row
			}
			rec := m.Folders[f.ID]
			rec.Folder.Version = 1
			m.Folders[f.ID] = rec
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	// Pre-build the 200k snapshot onto disk before post-snapshot changes and memory baseline.
	snapVer, snapURL, e := hc.Snapshot(syncCtx, f.ID)
	if e != nil || snapVer != 1 || snapURL == "" {
		t.Fatalf("pre-build snapshot: ver=%d url=%q err=%v", snapVer, snapURL, e)
	}

	// Seed 1,200 post-snapshot changes (updates, creates, deletes -> 3 pages of 512 rows) in a scoped tx.
	var changePIDs []string
	updateRows := make([]Row, extraUpdates)
	for i := 0; i < extraUpdates; i++ {
		updateRows[i] = makeRow(filePath(i), 2, uint64(1_000_000+i))
		changePIDs = append(changePIDs, updateRows[i].PathID)
	}
	createRows := make([]Row, extraCreates)
	for i := 0; i < extraCreates; i++ {
		createRows[i] = makeRow(fmt.Sprintf("d00/new%06d", i), 2, uint64(2_000_000+i))
		changePIDs = append(changePIDs, createRows[i].PathID)
	}
	deletePIDs := make([]string, extraDeletes)
	for i := 0; i < extraDeletes; i++ {
		pid, err := crypto.pathID(filePath(extraUpdates + i))
		if err != nil {
			t.Fatal(err)
		}
		deletePIDs[i] = pid
		changePIDs = append(changePIDs, pid)
	}
	changeScope := context.WithValue(context.Background(), scopeKey{}, Scope{
		Folder:  f.ID,
		Paths:   changePIDs,
		Tickets: []string{},
		Garbage: []string{},
	})
	err := s.Meta.Transaction(changeScope, func(m *Metadata) error {
		files := m.Files[f.ID]
		for _, row := range updateRows {
			files[row.PathID] = row
		}
		for _, row := range createRows {
			files[row.PathID] = row
		}
		for _, pid := range deletePIDs {
			old := files[pid]
			old.Deleted = true
			old.BlobID = ""
			old.SealedSize = 0
			old.Metadata = nil
			old.Version = 2
			old.DeletedAt = time.Now().UnixNano()
			files[pid] = old
		}
		rec := m.Folders[f.ID]
		rec.Folder.Version = 2
		m.Folders[f.ID] = rec
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	changePIDs, updateRows, createRows, deletePIDs = nil, nil, nil, nil

	// Settle heap and use tighter GC pacing so HeapInuse reflects live working set
	// rather than uncollected dead spans waiting for a 2x GOGC trigger.
	prevGOGC := debug.SetGCPercent(20)
	defer debug.SetGCPercent(prevGOGC)
	settleHeap()
	debug.FreeOSMemory()

	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	var peakInuse atomic.Uint64
	peakInuse.Store(before.HeapInuse)
	recordSample := func() {
		runtime.Gosched()
		settleHeap()
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		for {
			cur := peakInuse.Load()
			if ms.HeapInuse <= cur || peakInuse.CompareAndSwap(cur, ms.HeapInuse) {
				break
			}
		}
	}
	sampleHook.Store(&recordSample)

	streamBase := t.TempDir()
	rpcPages.Store(0)
	r, e := Attach(syncCtx, hc, f.ID, k, filepath.Join(streamBase, "files"), Options{
		Manual:                true,
		OnDemand:              true,
		MaxFolderPlaceholders: 100,
		StateDir:              filepath.Join(streamBase, "state"),
	})
	if e != nil {
		t.Fatal(e)
	}
	r.syncMu.Lock()
	e = r.pull(syncCtx, nil)
	r.syncMu.Unlock()
	if e != nil {
		r.Close()
		t.Fatal(e)
	}
	recordSample()
	sampleHook.Store(nil)

	var after runtime.MemStats
	settleHeap()
	runtime.ReadMemStats(&after)

	var peakGrowth int64
	if peakInuse.Load() > before.HeapInuse {
		peakGrowth = int64(peakInuse.Load() - before.HeapInuse)
	}
	var liveGrowth int64
	if after.HeapInuse > before.HeapInuse {
		liveGrowth = int64(after.HeapInuse - before.HeapInuse)
	}
	t.Logf("%d snapshot + %d changes: before_inuse=%.2f MiB peak_growth=%.2f MiB settled_inuse_growth=%.2f MiB settled_alloc_growth=%.2f MiB rpc_calls=%d",
		snapshotFiles,
		extraUpdates+extraCreates+extraDeletes,
		float64(before.HeapInuse)/(1<<20),
		float64(peakGrowth)/(1<<20),
		float64(liveGrowth)/(1<<20),
		float64(int64(after.HeapAlloc)-int64(before.HeapAlloc))/(1<<20),
		rpcPages.Load())

	wantLive := snapshotFiles + extraCreates - extraDeletes
	if int(r.Status().Placeholders) != wantLive {
		r.Close()
		t.Fatalf("placeholders=%d, want %d", r.Status().Placeholders, wantLive)
	}
	// GetFolder (Attach) + Snapshot + >=2 Changes pages >= 4 RPCs (confirms multi-page ChangesPages).
	if rpcPages.Load() < 4 {
		r.Close()
		t.Fatalf("expected multi-page RPC stream, got %d RPCs", rpcPages.Load())
	}

	streamDigest := replicaStateDigest(t, r)
	if e := r.Close(); e != nil {
		t.Fatal(e)
	}
	r = nil
	settleHeap()

	if peakGrowth > limitBytes {
		t.Fatalf("peak HeapInuse growth %d (%.2f MiB) exceeded %.2f MiB limit", peakGrowth, float64(peakGrowth)/(1<<20), float64(limitBytes)/(1<<20))
	}

	// Verify the streaming result is identical to the buffered path across all 200k+ rows.
	bufBase := t.TempDir()
	bufDigest := runBufferedReferencePull(t, hc, f, k, filepath.Join(bufBase, "files"), filepath.Join(bufBase, "state"))
	if streamDigest != bufDigest {
		t.Fatalf("streaming replica state digest %s != buffered digest %s", streamDigest, bufDigest)
	}
}

func TestRecreateDuringPartialCompaction(t *testing.T) {
	s, _ := testServer(t)
	c := s.Client(owner)
	f, k := folderFor(t, c, Limits{})
	first, _ := PathID(k, f.ID, "first")
	second, _ := PathID(k, f.ID, "second")
	if _, err := c.Commit(syncCtx, f.ID, []Mutation{{PathID: first, Deleted: true}, {PathID: second, Deleted: true}}); err != nil {
		t.Fatal(err)
	}
	if err := s.compact(syncCtx, f.ID, []string{first}, s.now().Add(time.Hour).UnixNano()); err != nil {
		t.Fatal(err)
	}
	putRemote(t, c, f, k, "second", 0, []byte("recreated"), 0600)
	if _, err := c.Commit(syncCtx, f.ID, []Mutation{{PathID: second, Deleted: true}}); err == nil {
		t.Fatal("base zero replaced a live row")
	}
}
