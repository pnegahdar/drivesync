package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type uploadObserverClient struct {
	Client
	mu             sync.Mutex
	commitBatches  [][]Mutation
	activeUploads  atomic.Int64
	maxUploads     atomic.Int64
	inFlightBytes  int64
	maxFlightBytes int64
	ticketSizes    map[string]int64
	afterPull      func()
	onUpload       func(ctx context.Context, id string, t Ticket, body io.Reader) error
	onCommit       func(ctx context.Context, id string, m []Mutation) (Delta, error)
}

func (c *uploadObserverClient) Changes(ctx context.Context, id string, after uint64) (Delta, error) {
	d, err := c.Client.Changes(ctx, id, after)
	if err == nil && c.afterPull != nil {
		fn := c.afterPull
		c.afterPull = nil
		fn()
	}
	return d, err
}

func (c *uploadObserverClient) Reserve(ctx context.Context, id string, r UploadRequest) (Ticket, error) {
	t, err := c.Client.Reserve(ctx, id, r)
	if err == nil {
		c.mu.Lock()
		if c.ticketSizes == nil {
			c.ticketSizes = map[string]int64{}
		}
		c.ticketSizes[t.ID] = t.SealedSize
		c.inFlightBytes += t.SealedSize
		if c.inFlightBytes > c.maxFlightBytes {
			c.maxFlightBytes = c.inFlightBytes
		}
		c.mu.Unlock()
	}
	return t, err
}

func (c *uploadObserverClient) releaseTicket(tid string) {
	c.mu.Lock()
	if sz, ok := c.ticketSizes[tid]; ok {
		delete(c.ticketSizes, tid)
		c.inFlightBytes -= sz
	}
	c.mu.Unlock()
}

func (c *uploadObserverClient) CancelUpload(ctx context.Context, id, tid string) error {
	err := c.Client.CancelUpload(ctx, id, tid)
	c.releaseTicket(tid)
	return err
}

func (c *uploadObserverClient) Upload(ctx context.Context, id string, t Ticket, body io.Reader) error {
	cur := c.activeUploads.Add(1)
	for {
		prev := c.maxUploads.Load()
		if cur <= prev || c.maxUploads.CompareAndSwap(prev, cur) {
			break
		}
	}
	defer c.activeUploads.Add(-1)
	if c.onUpload != nil {
		return c.onUpload(ctx, id, t, body)
	}
	return c.Client.Upload(ctx, id, t, body)
}

func (c *uploadObserverClient) Commit(ctx context.Context, id string, m []Mutation) (Delta, error) {
	cloned := append([]Mutation(nil), m...)
	c.mu.Lock()
	c.commitBatches = append(c.commitBatches, cloned)
	c.mu.Unlock()
	var (
		d   Delta
		err error
	)
	if c.onCommit != nil {
		d, err = c.onCommit(ctx, id, m)
	} else {
		d, err = c.Client.Commit(ctx, id, m)
	}
	if err == nil {
		for _, mut := range m {
			if mut.TicketID != "" {
				c.releaseTicket(mut.TicketID)
			}
		}
	}
	return d, err
}

func TestParallelUploadsKeepRenamePairs(t *testing.T) {
	fullBatches(t)
	s, _ := testServer(t)
	base := s.Client(owner)
	f, k := folderFor(t, base, Limits{})
	obs := &uploadObserverClient{Client: base}

	dir := filepath.Join(t.TempDir(), "files")
	state := filepath.Join(t.TempDir(), "state")
	r, err := Attach(syncCtx, obs, f.ID, k, dir, Options{
		Name:           "parallel",
		StateDir:       state,
		Manual:         true,
		Uploads:        8,
		RescanInterval: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })

	// Seed 50 files that will be renamed in the parallel batch.
	const numRenames = 50
	const numFiles = 1000
	for i := range numRenames {
		writeLocal(t, r, fmt.Sprintf("seed-%02d.txt", i), fmt.Sprintf("renamed-payload-%02d", i))
	}
	if err := r.Sync(syncCtx); err != nil {
		t.Fatal(err)
	}

	obs.mu.Lock()
	obs.commitBatches = nil
	obs.mu.Unlock()
	obs.maxUploads.Store(0)

	// Perform 50 renames and create 1,000 new files.
	for i := range numRenames {
		oldPath := filepath.Join(r.dir, fmt.Sprintf("seed-%02d.txt", i))
		newPath := filepath.Join(r.dir, fmt.Sprintf("moved-%02d.txt", i))
		if err := os.Rename(oldPath, newPath); err != nil {
			t.Fatal(err)
		}
	}
	for i := range numFiles {
		writeLocal(t, r, fmt.Sprintf("file-%04d.txt", i), fmt.Sprintf("content-%04d", i))
	}

	if err := r.Sync(syncCtx); err != nil {
		t.Fatal(err)
	}

	obs.mu.Lock()
	batches := append([][]Mutation(nil), obs.commitBatches...)
	obs.mu.Unlock()

	if len(batches) == 0 || len(batches) > 5 {
		t.Fatalf("got %d commit RPCs, want 1..5", len(batches))
	}

	// Verify every rename pair stayed in the same Commit batch.
	batchByPath := map[string]int{}
	deletedByPath := map[string]bool{}
	for bIdx, batch := range batches {
		for _, m := range batch {
			if prev, exists := batchByPath[m.PathID]; exists {
				t.Fatalf("pathID %s appeared twice across batches (%d and %d)", m.PathID, prev, bIdx)
			}
			batchByPath[m.PathID] = bIdx
			deletedByPath[m.PathID] = m.Deleted
		}
	}
	for i := range numRenames {
		oldPID, _ := PathID(k, f.ID, fmt.Sprintf("seed-%02d.txt", i))
		newPID, _ := PathID(k, f.ID, fmt.Sprintf("moved-%02d.txt", i))
		oldBatch, okOld := batchByPath[oldPID]
		newBatch, okNew := batchByPath[newPID]
		if !okOld || !okNew || !deletedByPath[oldPID] || deletedByPath[newPID] {
			t.Fatalf("rename %d missing or wrong flags: old=(%v,del=%v) new=(%v,del=%v)", i, okOld, deletedByPath[oldPID], okNew, deletedByPath[newPID])
		}
		if oldBatch != newBatch {
			t.Fatalf("rename %d split across commit batches %d and %d", i, oldBatch, newBatch)
		}
	}

	remote := remoteFiles(t, base, f, k)
	if len(remote) != numFiles+numRenames {
		t.Fatalf("remote live count = %d, want %d", len(remote), numFiles+numRenames)
	}
	for i := range numRenames {
		if _, ok := remote[fmt.Sprintf("seed-%02d.txt", i)]; ok {
			t.Fatalf("old path seed-%02d.txt still live", i)
		}
		want := fmt.Sprintf("renamed-payload-%02d", i)
		if got := remote[fmt.Sprintf("moved-%02d.txt", i)]; got != want {
			t.Fatalf("moved-%02d.txt = %q, want %q", i, got, want)
		}
	}

	// Verify a reservation conflict on one path preserves it and still lands all other files and rename pairs.
	for i := range 20 {
		writeLocal(t, r, fmt.Sprintf("wave2-%02d.txt", i), fmt.Sprintf("wave2-%02d", i))
	}
	if err := os.Rename(filepath.Join(r.dir, "moved-00.txt"), filepath.Join(r.dir, "moved-again-00.txt")); err != nil {
		t.Fatal(err)
	}
	conflictTarget := "wave2-07.txt"
	// Race the next reservation after the pass has read its remote version.
	obs.afterPull = func() { putRemote(t, base, f, k, conflictTarget, 0, []byte("remote-winner"), 0600) }
	if err := r.Sync(syncCtx); err != nil {
		t.Fatal(err)
	}
	if err := r.Sync(syncCtx); err != nil {
		t.Fatal(err)
	}
	remote = remoteFiles(t, base, f, k)
	if remote[conflictTarget] != "remote-winner" {
		t.Fatalf("conflict target = %q, want remote-winner", remote[conflictTarget])
	}
	for i := range 20 {
		name := fmt.Sprintf("wave2-%02d.txt", i)
		if name == conflictTarget {
			continue
		}
		if got := remote[name]; got != fmt.Sprintf("wave2-%02d", i) {
			t.Fatalf("%s = %q after sibling conflict", name, got)
		}
	}
	if remote["moved-again-00.txt"] != "renamed-payload-00" {
		t.Fatalf("moved-again-00.txt = %q", remote["moved-again-00.txt"])
	}
	if _, ok := remote["moved-00.txt"]; ok {
		t.Fatal("moved-00.txt still live after rename")
	}
	if len(r.Status().Conflicts) == 0 {
		t.Fatal("expected conflict copy for losing write")
	}
}

type throttledLargeReader struct {
	r         io.Reader
	unblock   <-chan struct{}
	started   chan struct{}
	startOnce sync.Once
}

func (tr *throttledLargeReader) Read(p []byte) (int, error) {
	tr.startOnce.Do(func() { close(tr.started) })
	select {
	case <-tr.unblock:
		return tr.r.Read(p)
	default:
	}
	if len(p) > 32*1024 {
		p = p[:32*1024]
	}
	n, err := tr.r.Read(p)
	select {
	case <-tr.unblock:
	case <-time.After(15 * time.Millisecond):
	}
	return n, err
}

func TestLargeUploadDoesNotBlockSmall(t *testing.T) {
	s, _ := testServer(t)
	base := s.Client(owner)
	f, k := folderFor(t, base, Limits{})

	const largeSize = 64 << 20
	const smallCount = 100
	largePID, err := PathID(k, f.ID, "00-large.bin")
	if err != nil {
		t.Fatal(err)
	}

	largeStarted := make(chan struct{})
	unthrottle := make(chan struct{})
	var unthrottleOnce sync.Once
	releaseThrottle := func() { unthrottleOnce.Do(func() { close(unthrottle) }) }
	defer releaseThrottle()

	var largeDone atomic.Bool
	var committedSmall atomic.Int64
	var smallCommittedBeforeLarge atomic.Bool

	obs := &uploadObserverClient{Client: base}
	obs.onUpload = func(ctx context.Context, id string, tk Ticket, body io.Reader) error {
		if tk.PathID == largePID {
			defer largeDone.Store(true)
			body = &throttledLargeReader{
				r:       body,
				unblock: unthrottle,
				started: largeStarted,
			}
		} else {
			// Ensure the large upload actually occupies a worker first.
			select {
			case <-largeStarted:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return base.Upload(ctx, id, tk, body)
	}
	obs.onCommit = func(ctx context.Context, id string, m []Mutation) (Delta, error) {
		d, err := base.Commit(ctx, id, m)
		if err == nil {
			var smallInBatch int64
			for _, mut := range m {
				if mut.PathID != largePID {
					smallInBatch++
				}
			}
			if smallInBatch > 0 && committedSmall.Add(smallInBatch) == smallCount {
				if !largeDone.Load() {
					smallCommittedBeforeLarge.Store(true)
				}
				releaseThrottle()
			}
		}
		return d, err
	}

	dir := filepath.Join(t.TempDir(), "files")
	state := filepath.Join(t.TempDir(), "state")
	r, err := Attach(syncCtx, obs, f.ID, k, dir, Options{
		Name:           "large-and-small",
		StateDir:       state,
		Manual:         true,
		Uploads:        8,
		RescanInterval: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })

	largePayload := bytes.Repeat([]byte("L"), largeSize)
	if err := os.WriteFile(filepath.Join(r.dir, "00-large.bin"), largePayload, 0600); err != nil {
		t.Fatal(err)
	}
	for i := range smallCount {
		writeLocal(t, r, fmt.Sprintf("small-%03d.txt", i), fmt.Sprintf("small-%03d", i))
	}

	if err := r.Sync(syncCtx); err != nil {
		t.Fatal(err)
	}
	if !smallCommittedBeforeLarge.Load() {
		t.Fatalf("expected all %d small files to commit before 64 MiB upload finished (committedSmall=%d)", smallCount, committedSmall.Load())
	}

	d, err := base.Changes(syncCtx, f.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(d.Rows) != smallCount+1 {
		t.Fatalf("committed rows = %d, want %d", len(d.Rows), smallCount+1)
	}
	for _, row := range d.Rows {
		if row.PathID == largePID {
			m, err := OpenMetadata(k, f.ID, row)
			if err != nil || m.Size != largeSize || m.Hash != hashBytes(largePayload) {
				t.Fatalf("large metadata = %+v, err=%v", m, err)
			}
		}
	}
}

func TestUploadPoolCapsInFlightBytes(t *testing.T) {
	s, _ := testServer(t)
	base := s.Client(owner)
	f, k := folderFor(t, base, Limits{})
	obs := &uploadObserverClient{Client: base}
	obs.onUpload = func(ctx context.Context, id string, tk Ticket, body io.Reader) error {
		time.Sleep(15 * time.Millisecond)
		return base.Upload(ctx, id, tk, body)
	}

	dir := filepath.Join(t.TempDir(), "files")
	state := filepath.Join(t.TempDir(), "state")
	r, err := Attach(syncCtx, obs, f.ID, k, dir, Options{
		Name:           "byte-cap",
		StateDir:       state,
		Manual:         true,
		Uploads:        8,
		RescanInterval: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })

	// 8 × 12 MiB = 96 MiB total > maxInFlightSealedBytes (64 MiB).
	payload := bytes.Repeat([]byte("m"), 12<<20)
	for i := range 8 {
		if err := os.WriteFile(filepath.Join(r.dir, fmt.Sprintf("med-%d.bin", i)), payload, 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Sync(syncCtx); err != nil {
		t.Fatal(err)
	}

	obs.mu.Lock()
	peak := obs.maxFlightBytes
	obs.mu.Unlock()
	if peak > maxInFlightSealedBytes {
		t.Fatalf("peak in-flight sealed bytes = %d, exceeds cap %d", peak, maxInFlightSealedBytes)
	}
	if peak <= SealedSize(int64(len(payload))) {
		t.Fatalf("uploads did not overlap within byte cap: peak = %d", peak)
	}
}

func TestNewSealReaderFramingAndErrors(t *testing.T) {
	key := NewFolderKey()
	folder, blob := randomID(), randomID()
	pid, err := PathID(key, folder, "doc.bin")
	if err != nil {
		t.Fatal(err)
	}

	for _, bad := range []io.Reader{
		NewSealReader(nil, key, folder, blob, pid),
		NewSealReader(strings.NewReader("x"), key, "bad", blob, pid),
		NewSealReader(strings.NewReader("x"), key, folder, "bad", pid),
		NewSealReader(strings.NewReader("x"), key, folder, blob, "bad"),
	} {
		var buf [16]byte
		if _, err := bad.Read(buf[:]); !errors.Is(err, ErrInvalid) {
			t.Fatalf("expected ErrInvalid, got %v", err)
		}
	}

	for _, size := range []int{0, 1, 19, ChunkSize - 1, ChunkSize, ChunkSize + 1, 3*ChunkSize + 37} {
		plain := bytes.Repeat([]byte("z"), size)
		for _, readBuf := range []int{1, 7, 20, 21, 1024, 32 * 1024, 128 * 1024} {
			sr := NewSealReader(bytes.NewReader(plain), key, folder, blob, pid)
			var sealed bytes.Buffer
			scratch := make([]byte, readBuf)
			for {
				n, err := sr.Read(scratch)
				if n > 0 {
					sealed.Write(scratch[:n])
				}
				if err == io.EOF {
					break
				}
				if err != nil {
					t.Fatalf("size=%d buf=%d: %v", size, readBuf, err)
				}
			}
			if int64(sealed.Len()) != SealedSize(int64(size)) {
				t.Fatalf("size=%d buf=%d: sealed=%d want=%d", size, readBuf, sealed.Len(), SealedSize(int64(size)))
			}
			var opened bytes.Buffer
			if err := OpenContent(&opened, bytes.NewReader(sealed.Bytes()), key, folder, blob, pid); err != nil {
				t.Fatalf("size=%d buf=%d open: %v", size, readBuf, err)
			}
			if !bytes.Equal(opened.Bytes(), plain) {
				t.Fatalf("size=%d buf=%d plaintext mismatch", size, readBuf)
			}
		}
	}

	boom := errors.New("disk read failed")
	failing := NewSealReader(io.MultiReader(bytes.NewReader(bytes.Repeat([]byte("a"), 100)), sealErrReader{boom}), key, folder, blob, pid)
	if _, err := io.ReadAll(failing); !errors.Is(err, boom) {
		t.Fatalf("expected %v, got %v", boom, err)
	}
}

type sealErrReader struct{ err error }

func (e sealErrReader) Read([]byte) (int, error) { return 0, e.err }

// fullBatches stops a transfer that stalls from flushing what is ready, so a
// test that counts commits sees only the batch limits. It holds until t ends.
func fullBatches(t *testing.T) {
	t.Helper()
	large, small := largeIdleFlushDelay, smallIdleFlushDelay
	largeIdleFlushDelay, smallIdleFlushDelay = time.Minute, time.Minute
	t.Cleanup(func() { largeIdleFlushDelay, smallIdleFlushDelay = large, small })
}

func TestImportFolderParallelBatch256WithoutChunkFlush(t *testing.T) {
	fullBatches(t)
	eachTransport(t, func(t *testing.T, s *Server, c Client) {
		f, k := folderFor(t, c, Limits{})
		fault := &importFault{Client: c}
		files := make([]importFile, 0, 530)
		for i := range 520 {
			files = append(files, importFile{path: fmt.Sprintf("f-%03d.txt", i), data: fmt.Sprintf("val-%03d", i)})
		}
		for i := range 5 {
			files = append(files, importFile{path: fmt.Sprintf("multi-%d.bin", i), data: strings.Repeat("M", 2*ChunkSize+11+i)})
		}
		got, err := runImport(t, fault, f, k, files)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != len(files) {
			t.Fatalf("got %d outcomes, want %d", len(got), len(files))
		}
		// 525 entries at batch size 256 should commit in ceil(525/256) = 3 RPCs,
		// without flushing early on the 5 multi-chunk files.
		if fault.commits > 3 {
			t.Fatalf("got %d commit RPCs for %d entries (with 5 >ChunkSize), want <= 3", fault.commits, len(files))
		}
		tree := exportTree(t, c, f, k)
		if len(tree) != len(files) {
			t.Fatalf("exported %d files, want %d", len(tree), len(files))
		}
	})
}

func TestTransferPoolCancellationWaitsForWorker(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	started := make(chan struct{})
	unwind := make(chan struct{})
	p := newTransferPool(ctx, 1, func(context.Context, int) int {
		close(started)
		<-unwind
		return 42
	})
	defer p.close()
	p.submit(1, 1)
	<-started
	p.mu.Lock()
	stopping := p.changed
	p.mu.Unlock()
	cancel()
	result := make(chan poolResult[int], 1)
	go func() {
		r, _, _, _ := p.waitNext(true, false, time.Time{}, time.Now)
		result <- r
	}()
	select {
	case <-stopping:
	case <-time.After(2 * time.Second):
		close(unwind)
		t.Fatal("waitNext did not observe cancellation")
	}

	// Each repeated cancellation would broadcast again while the only
	// worker is still blocked and cannot have changed the pool.
	p.mu.Lock()
	changed := p.changed
	p.mu.Unlock()
	select {
	case <-changed:
		t.Error("waitNext repeatedly broadcast cancellation")
	case <-time.After(25 * time.Millisecond):
	}
	close(unwind)
	select {
	case r := <-result:
		if r.val != 42 {
			t.Fatal("lost active worker result")
		}
		r.release()
	case <-time.After(2 * time.Second):
		t.Fatal("waitNext did not wake after worker exit")
	}
}
