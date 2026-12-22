package engine

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSharedDriveWritesSkipOwnerLock(t *testing.T) {
	reviewSkip(t)
	stores, db, schema := openReviewStores(t, 1)
	s := NewServer(stores[0], NewMemoryBlobStore())
	ctx := context.Background()
	c := s.Client(owner)
	guest := Principal{Tenant: "partner", Subject: "writer"}
	caps := Limits{MaxTotalBytes: 1 << 20, MaxFileBytes: 1 << 20, MaxRows: 100}

	a, _ := folderFor(t, c, caps)
	if e := c.Grant(ctx, a.ID, guest, Writer); e != nil {
		t.Fatal(e)
	}
	b, bk := folderFor(t, c, caps)
	if e := c.Grant(ctx, b.ID, guest, Writer); e != nil {
		t.Fatal(e)
	}
	priv, pk := folderFor(t, c, Limits{})
	privTicket, privMeta := uploadedTicket(t, s, owner, priv, pk, "priv-file", []byte("private"))

	// Prepare upload on shared folder B before or while holding A's owner lock.
	bTicket, bMeta := uploadedTicket(t, s, owner, b, bk, "shared-file", []byte("shared"))

	sideTx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer sideTx.Rollback()
	if _, err = sideTx.ExecContext(ctx, "SET LOCAL idle_in_transaction_session_timeout = '10s'"); err != nil {
		t.Fatal(err)
	}
	if _, err = sideTx.ExecContext(ctx, "SELECT pg_advisory_xact_lock($1, hashtext($2))", lockFolder, advisoryIdentity(schema, a.ID)); err != nil {
		t.Fatal(err)
	}
	if _, err = sideTx.ExecContext(ctx, "SELECT pg_advisory_xact_lock($1, hashtext($2))", lockOwner, advisoryIdentity(schema, principalKey(owner))); err != nil {
		t.Fatal(err)
	}

	if _, e := s.Commit(ctx, owner, b.ID, []Mutation{{PathID: bTicket.PathID, TicketID: bTicket.ID, Metadata: bMeta}}); e != nil {
		t.Fatalf("shared folder B commit failed while owner lock held: %v", e)
	}
	// sideTx still open means the lock was held throughout, so a commit that
	// needed it could not have finished, however slow the machine is.
	if _, e := sideTx.ExecContext(ctx, "SELECT 1"); e != nil {
		t.Fatalf("owner lock was released before shared folder B committed: %v", e)
	}

	// A private (non-allocated) folder updates the owner account and must wait on lockOwner.
	privDone := make(chan error, 1)
	go func() {
		_, e := s.Commit(ctx, owner, priv.ID, []Mutation{{PathID: privTicket.PathID, TicketID: privTicket.ID, Metadata: privMeta}})
		privDone <- e
	}()
	awaitAdvisoryWaiters(t, db, 1)
	select {
	case e := <-privDone:
		t.Fatalf("private folder commit finished while owner lock was held: %v", e)
	case <-time.After(30 * time.Millisecond):
	}
	if err := sideTx.Rollback(); err != nil {
		t.Fatal(err)
	}
	select {
	case e := <-privDone:
		if e != nil {
			t.Fatalf("private folder commit after owner lock release: %v", e)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("private folder commit did not finish after owner lock release")
	}
}

type countingAccountStore struct {
	testStore
	loads atomic.Int32
}

func (c *countingAccountStore) Transaction(ctx context.Context, fn func(*Metadata) error) error {
	return c.testStore.Transaction(ctx, func(m *Metadata) error {
		if orig := m.loadAccount; orig != nil {
			m.loadAccount = func(key string) (Account, error) {
				c.loads.Add(1)
				return orig(key)
			}
		}
		return fn(m)
	})
}

func TestAccountUnchangedNotLoaded(t *testing.T) {
	_, raw := testServer(t)
	counted := &countingAccountStore{testStore: raw}
	s := NewServer(counted, NewMemoryBlobStore())
	ctx := context.Background()
	c := s.Client(owner)
	guest := Principal{Tenant: "partner", Subject: "writer"}

	shared, sk := folderFor(t, c, Limits{MaxTotalBytes: 1 << 20, MaxFileBytes: 1 << 20, MaxRows: 100})
	if e := c.Grant(ctx, shared.ID, guest, Writer); e != nil {
		t.Fatal(e)
	}
	priv, pk := folderFor(t, c, Limits{})

	// Allocated folder: Reserve, Commit, and CancelUpload must load the owner account 0 times.
	counted.loads.Store(0)
	spid1, _ := PathID(sk, shared.ID, "a")
	st1, e := c.Reserve(ctx, shared.ID, UploadRequest{PathID: spid1, SealedSize: SealedSize(5), MetadataBytes: 28})
	if e != nil {
		t.Fatal(e)
	}
	if n := counted.loads.Load(); n != 0 {
		t.Fatalf("allocated Reserve loaded account %d time(s), want 0", n)
	}
	if e = c.Upload(ctx, shared.ID, st1, bytes.NewReader(sealedBody(t, sk, shared, spid1, st1.BlobID, []byte("hello")))); e != nil {
		t.Fatal(e)
	}
	smeta1, e := SealMetadata(sk, shared.ID, spid1, FileMetadata{Path: "a", BlobID: st1.BlobID, Size: 5, Mode: 0600, Hash: hashBytes([]byte("hello"))})
	if e != nil {
		t.Fatal(e)
	}
	counted.loads.Store(0)
	if _, e = c.Commit(ctx, shared.ID, []Mutation{{PathID: spid1, TicketID: st1.ID, Metadata: smeta1}}); e != nil {
		t.Fatal(e)
	}
	if n := counted.loads.Load(); n != 0 {
		t.Fatalf("allocated Commit loaded account %d time(s), want 0", n)
	}
	spid2, _ := PathID(sk, shared.ID, "b")
	st2, e := c.Reserve(ctx, shared.ID, UploadRequest{PathID: spid2, SealedSize: 16})
	if e != nil {
		t.Fatal(e)
	}
	counted.loads.Store(0)
	if e = c.CancelUpload(ctx, shared.ID, st2.ID); e != nil {
		t.Fatal(e)
	}
	if n := counted.loads.Load(); n != 0 {
		t.Fatalf("allocated CancelUpload loaded account %d time(s), want 0", n)
	}

	// Private folder: Reserve, CancelUpload, and Commit must each load the owner account at least once.
	ppid1, _ := PathID(pk, priv.ID, "p1")
	counted.loads.Store(0)
	pt1, e := c.Reserve(ctx, priv.ID, UploadRequest{PathID: ppid1, SealedSize: 16})
	if e != nil {
		t.Fatal(e)
	}
	if n := counted.loads.Load(); n < 1 {
		t.Fatalf("private Reserve loaded account %d time(s), want >= 1", n)
	}
	counted.loads.Store(0)
	if e = c.CancelUpload(ctx, priv.ID, pt1.ID); e != nil {
		t.Fatal(e)
	}
	if n := counted.loads.Load(); n < 1 {
		t.Fatalf("private CancelUpload loaded account %d time(s), want >= 1", n)
	}

	ppid2, _ := PathID(pk, priv.ID, "p2")
	pt2, e := c.Reserve(ctx, priv.ID, UploadRequest{PathID: ppid2, SealedSize: SealedSize(5), MetadataBytes: 64})
	if e != nil {
		t.Fatal(e)
	}
	if e = c.Upload(ctx, priv.ID, pt2, bytes.NewReader(sealedBody(t, pk, priv, ppid2, pt2.BlobID, []byte("world")))); e != nil {
		t.Fatal(e)
	}
	pmeta2, e := SealMetadata(pk, priv.ID, ppid2, FileMetadata{Path: "p2", BlobID: pt2.BlobID, Size: 5, Mode: 0600, Hash: hashBytes([]byte("world"))})
	if e != nil {
		t.Fatal(e)
	}
	counted.loads.Store(0)
	if _, e = c.Commit(ctx, priv.ID, []Mutation{{PathID: ppid2, TicketID: pt2.ID, Metadata: pmeta2}}); e != nil {
		t.Fatal(e)
	}
	if n := counted.loads.Load(); n < 1 {
		t.Fatalf("private Commit loaded account %d time(s), want >= 1", n)
	}
}

type txTrackingStore struct {
	testStore
	inTx           atomic.Int32
	writeCallbacks atomic.Int32
	flipHintOnce   atomic.Bool
}

func (s *txTrackingStore) Transaction(ctx context.Context, fn func(*Metadata) error) error {
	s.inTx.Add(1)
	defer s.inTx.Add(-1)
	scope, _ := ScopeFromContext(ctx)
	return s.testStore.Transaction(ctx, func(m *Metadata) error {
		if !scope.ReadOnly {
			s.writeCallbacks.Add(1)
		}
		return fn(m)
	})
}

func (s *txTrackingStore) folderQuotaOwner(ctx context.Context, p Principal, id string) (Principal, bool, error) {
	if s.flipHintOnce.CompareAndSwap(true, false) {
		// Simulate a racing SetLimits/allocation flip between the pre-tx hint read
		// and the write transaction so the write transaction sees !f.Allocated
		// without a pre-resolved quota and must rerun via errNeedQuota.
		return Principal{}, false, nil
	}
	if hint, ok := s.testStore.(folderQuotaHint); ok {
		return hint.folderQuotaOwner(ctx, p, id)
	}
	return Principal{}, false, nil
}

func TestQuotaNeverInsideTransaction(t *testing.T) {
	_, raw := testServer(t)
	tracker := &txTrackingStore{testStore: raw}
	s := NewServer(tracker, NewMemoryBlobStore())
	var quotaCalls atomic.Int32
	s.Quotas = QuotaFunc(func(ctx context.Context, p Principal) (Quota, error) {
		quotaCalls.Add(1)
		if n := tracker.inTx.Load(); n != 0 {
			t.Errorf("Quotas.Quota called inside open metadata transaction (inTx=%d)", n)
		}
		return Quota{MaxTotalBytes: 10 << 20, MaxFolders: 10, MaxFileBytes: 1 << 20, MaxFiles: 1000}, nil
	})
	ctx := context.Background()
	c := s.Client(owner)
	guest := Principal{Tenant: "partner", Subject: "writer"}

	// 1. CreateFolder
	quotaCalls.Store(0)
	tracker.writeCallbacks.Store(0)
	priv, pk := folderFor(t, c, Limits{})
	if quotaCalls.Load() != 1 {
		t.Fatalf("CreateFolder quota calls=%d, want 1", quotaCalls.Load())
	}
	if tracker.writeCallbacks.Load() != 1 {
		t.Fatalf("CreateFolder write callbacks=%d, want 1", tracker.writeCallbacks.Load())
	}

	// 2. Reserve on private folder
	quotaCalls.Store(0)
	pid, _ := PathID(pk, priv.ID, "file1")
	tk, e := c.Reserve(ctx, priv.ID, UploadRequest{PathID: pid, SealedSize: SealedSize(4), MetadataBytes: 64})
	if e != nil {
		t.Fatal(e)
	}
	if quotaCalls.Load() != 1 {
		t.Fatalf("Reserve quota calls=%d, want 1", quotaCalls.Load())
	}

	// 3. Commit on private folder
	if e = c.Upload(ctx, priv.ID, tk, bytes.NewReader(sealedBody(t, pk, priv, pid, tk.BlobID, []byte("data")))); e != nil {
		t.Fatal(e)
	}
	meta, e := SealMetadata(pk, priv.ID, pid, FileMetadata{Path: "file1", BlobID: tk.BlobID, Size: 4, Mode: 0600, Hash: hashBytes([]byte("data"))})
	if e != nil {
		t.Fatal(e)
	}
	quotaCalls.Store(0)
	tracker.writeCallbacks.Store(0)
	if _, e = c.Commit(ctx, priv.ID, []Mutation{{PathID: pid, TicketID: tk.ID, Metadata: meta}}); e != nil {
		t.Fatal(e)
	}
	if quotaCalls.Load() != 1 {
		t.Fatalf("Commit quota calls=%d, want 1", quotaCalls.Load())
	}
	if tracker.writeCallbacks.Load() != 1 {
		t.Fatalf("Commit write callbacks=%d, want 1", tracker.writeCallbacks.Load())
	}

	// 4. SetLimits allocation growth (and Grant initial allocation)
	shared, _ := folderFor(t, c, Limits{MaxTotalBytes: 1 << 20, MaxFileBytes: 512 << 10, MaxRows: 100})
	quotaCalls.Store(0)
	tracker.writeCallbacks.Store(0)
	if e = c.Grant(ctx, shared.ID, guest, Writer); e != nil {
		t.Fatal(e)
	}
	if quotaCalls.Load() != 1 || tracker.writeCallbacks.Load() != 2 {
		t.Fatalf("Grant initial allocation: quotaCalls=%d writeCallbacks=%d, want 1 and 2", quotaCalls.Load(), tracker.writeCallbacks.Load())
	}

	quotaCalls.Store(0)
	tracker.writeCallbacks.Store(0)
	if e = c.SetLimits(ctx, shared.ID, Limits{MaxTotalBytes: 2 << 20, MaxFileBytes: 512 << 10, MaxRows: 200}); e != nil {
		t.Fatal(e)
	}
	if quotaCalls.Load() != 1 || tracker.writeCallbacks.Load() != 2 {
		t.Fatalf("SetLimits growth: quotaCalls=%d writeCallbacks=%d, want 1 and 2", quotaCalls.Load(), tracker.writeCallbacks.Load())
	}

	// 5. Limit reduction makes zero quota calls
	quotaCalls.Store(0)
	tracker.writeCallbacks.Store(0)
	if e = c.SetLimits(ctx, shared.ID, Limits{MaxTotalBytes: 1 << 20, MaxFileBytes: 256 << 10, MaxRows: 100}); e != nil {
		t.Fatal(e)
	}
	if quotaCalls.Load() != 0 {
		t.Fatalf("SetLimits reduction made %d quota call(s), want 0", quotaCalls.Load())
	}
	if tracker.writeCallbacks.Load() != 1 {
		t.Fatalf("SetLimits reduction writeCallbacks=%d, want 1", tracker.writeCallbacks.Load())
	}

	// 6. Racing allocated flip on Reserve reruns callback exactly once (2 total runs)
	pid2, _ := PathID(pk, priv.ID, "file2")
	quotaCalls.Store(0)
	tracker.writeCallbacks.Store(0)
	tracker.flipHintOnce.Store(true)
	tk2, e := c.Reserve(ctx, priv.ID, UploadRequest{PathID: pid2, SealedSize: 8})
	if e != nil {
		t.Fatal(e)
	}
	_ = c.CancelUpload(ctx, priv.ID, tk2.ID)
	if quotaCalls.Load() != 1 {
		t.Fatalf("Reserve after allocated flip: quotaCalls=%d, want 1", quotaCalls.Load())
	}
	// CancelUpload adds 1 write callback, so Reserve itself ran 2 (1 initial + 1 rerun).
	if got := tracker.writeCallbacks.Load() - 1; got != 2 {
		t.Fatalf("Reserve after allocated flip ran callback %d time(s), want 2 (1 rerun)", got)
	}
}

type blockingSizeBlobStore struct {
	*MemoryBlobStore
	blockSizes  atomic.Bool
	entered     atomic.Int32
	allEntered  chan struct{}
	targetCount int32
	release     chan struct{}
	once        sync.Once
}

func (b *blockingSizeBlobStore) Size(ctx context.Context, folder, id string) (int64, error) {
	if b.blockSizes.Load() {
		if b.entered.Add(1) >= b.targetCount {
			b.once.Do(func() { close(b.allEntered) })
		}
		select {
		case <-b.release:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	return b.MemoryBlobStore.Size(ctx, folder, id)
}

func TestHookPoolsIsolated(t *testing.T) {
	_, meta := testServer(t)
	blobs := &blockingSizeBlobStore{
		MemoryBlobStore: NewMemoryBlobStore(),
		allEntered:      make(chan struct{}),
		release:         make(chan struct{}),
	}
	s := NewServer(meta, blobs)
	// Use smaller pools so saturating either pool completely needs only a few goroutines.
	const testPoolSlots = 8
	s.quotaHooks = make(hookPool, testPoolSlots)
	s.sizeHooks = make(hookPool, testPoolSlots)
	s.deleteHooks = make(hookPool, testPoolSlots)

	var blockQuotas atomic.Bool
	var quotaEntered atomic.Int32
	allQuotasEntered := make(chan struct{})
	releaseQuotas := make(chan struct{})
	var quotaOnce sync.Once

	s.Quotas = QuotaFunc(func(ctx context.Context, p Principal) (Quota, error) {
		if blockQuotas.Load() {
			if quotaEntered.Add(1) >= testPoolSlots {
				quotaOnce.Do(func() { close(allQuotasEntered) })
			}
			select {
			case <-releaseQuotas:
			case <-ctx.Done():
				return Quota{}, ctx.Err()
			}
		}
		return Quota{MaxTotalBytes: 10 << 20, MaxFolders: 100, MaxFileBytes: 1 << 20, MaxFiles: 1000}, nil
	})

	ctx := context.Background()
	c := s.Client(owner)
	guest := Principal{Tenant: "partner", Subject: "writer"}
	shared, sk := folderFor(t, c, Limits{MaxTotalBytes: 4 << 20, MaxFileBytes: 1 << 20, MaxRows: 500})
	if e := c.Grant(ctx, shared.ID, guest, Writer); e != nil {
		t.Fatal(e)
	}

	// Direction 1: saturate all sizeHooks slots in Blobs.Size and verify Quotas is not delayed.
	var batch []Mutation
	for i := 0; i < testPoolSlots; i++ {
		name := fmt.Sprintf("s-%d", i)
		tk, m := uploadedTicket(t, s, owner, shared, sk, name, []byte("payload"))
		batch = append(batch, Mutation{PathID: tk.PathID, TicketID: tk.ID, Metadata: m})
	}
	blobs.targetCount = testPoolSlots
	blobs.blockSizes.Store(true)
	commitDone := make(chan error, 1)
	go func() {
		_, e := s.Commit(ctx, owner, shared.ID, batch)
		commitDone <- e
	}()
	select {
	case <-blobs.allEntered:
	case <-time.After(3 * time.Second):
		t.Fatalf("only %d/%d Blobs.Size calls entered", blobs.entered.Load(), testPoolSlots)
	}

	start := time.Now()
	if _, e := CreateFolder(ctx, c, FolderSpec{Name: "while-sizes-blocked"}, NewFolderKey()); e != nil {
		t.Fatalf("CreateFolder failed while Blobs.Size saturated: %v", e)
	}
	if elapsed := time.Since(start); elapsed >= 500*time.Millisecond {
		t.Fatalf("Quotas delayed %s by blocked Blobs.Size pool", elapsed)
	}
	blobs.blockSizes.Store(false)
	close(blobs.release)
	if e := <-commitDone; e != nil {
		t.Fatalf("saturated Commit failed after release: %v", e)
	}

	// Direction 2: saturate all quotaHooks slots in Quotas.Quota and verify Blobs.Size is not delayed.
	tk, m := uploadedTicket(t, s, owner, shared, sk, "after-quotas-blocked", []byte("fast"))
	blockQuotas.Store(true)
	var wg sync.WaitGroup
	quotaErrs := make(chan error, testPoolSlots)
	for i := 0; i < testPoolSlots; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, e := CreateFolder(ctx, c, FolderSpec{Name: fmt.Sprintf("q-%d", i)}, NewFolderKey())
			quotaErrs <- e
		}(i)
	}
	select {
	case <-allQuotasEntered:
	case <-time.After(3 * time.Second):
		t.Fatalf("only %d/%d Quotas.Quota calls entered", quotaEntered.Load(), testPoolSlots)
	}

	start = time.Now()
	if _, e := s.Commit(ctx, owner, shared.ID, []Mutation{{PathID: tk.PathID, TicketID: tk.ID, Metadata: m}}); e != nil {
		t.Fatalf("Commit (Blobs.Size) failed while Quotas pool saturated: %v", e)
	}
	if elapsed := time.Since(start); elapsed >= 500*time.Millisecond {
		t.Fatalf("Blobs.Size delayed %s by blocked Quotas pool", elapsed)
	}
	blockQuotas.Store(false)
	close(releaseQuotas)
	wg.Wait()
	close(quotaErrs)
	for e := range quotaErrs {
		if e != nil {
			t.Fatalf("CreateFolder after Quotas release: %v", e)
		}
	}
}
