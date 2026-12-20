package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestTolerantHTTPReply(t *testing.T) {
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !clientTolerant(r) {
			t.Error("HTTP client omitted its features")
		}
		fmt.Fprint(w, `{"Extra":true,"Ticket":{"ID":"id","FutureTicketField":"ok"}}`)
	}))
	defer host.Close()
	ticket, err := NewHTTPClient(host.URL, nil).Reserve(syncCtx, "folder", UploadRequest{})
	if err != nil || ticket.ID != "id" {
		t.Fatalf("%+v, %v", ticket, err)
	}
	for _, body := range []string{`{"Op":"reserve","Extra":true}`, `{"Op":"reserve","Upload":{"FutureTicketField":"ok"}}`} {
		if err := DecodeWire(strings.NewReader(body), &WireRequest{}); !errors.Is(err, ErrInvalid) {
			t.Fatal(err)
		}
	}
}

func TestWaitManyOnlyChangedOrRevokedFolders(t *testing.T) {
	s, _ := testServer(t)
	peer := Principal{Tenant: "peer", Subject: "reader"}
	other := s.Client(peer)
	checked := make(chan struct{}, 1)
	s.FolderAccess = func(_ context.Context, p Principal, ids []string) (map[string]bool, error) {
		if p != peer || len(ids) != 50 {
			t.Errorf("access query: %v, %v", p, ids)
		}
		allowed := make(map[string]bool, len(ids))
		for _, id := range ids {
			allowed[id] = true
		}
		select {
		case checked <- struct{}{}:
		default:
		}
		return allowed, nil
	}
	waits := make([]FolderWait, 0, 50)
	for range 49 {
		f, _ := folderFor(t, other, Limits{})
		waits = append(waits, FolderWait{Folder: f.ID})
	}
	c := s.Client(owner)
	f, k := folderFor(t, c, Limits{MaxTotalBytes: 1 << 20})
	if err := c.Grant(syncCtx, f.ID, peer, Reader); err != nil {
		t.Fatal(err)
	}
	waits = append(waits, FolderWait{Folder: f.ID})
	s.SetMaxWaitsPerPrincipal(1)
	http := clients(t, s, true)(peer).(*HTTPClient)
	ctx, cancel := context.WithTimeout(syncCtx, 5*time.Second)
	defer cancel()
	poll := func(change func()) FolderVersion {
		t.Helper()
		select {
		case <-checked:
		default:
		}
		results := make(chan wireResponse, 1)
		go func() {
			out, err := http.rpc(ctx, WireRequest{Op: "wait_many", Waits: waits})
			if err != nil {
				t.Error(err)
			}
			results <- out
		}()
		select {
		case <-checked:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		s.wakes.mu.Lock()
		n, subs := s.wakes.principals[principalKey(peer)], len(s.wakes.folders)
		s.wakes.mu.Unlock()
		if n != 1 || subs != len(waits) {
			t.Fatalf("%d slots, %d subscriptions", n, subs)
		}
		if _, err := s.Wait(ctx, peer, f.ID, 0); !errors.Is(err, ErrWaitLimit) {
			t.Fatal(err)
		}
		change()
		out := <-results
		if len(out.Versions) != 1 || out.Versions[0].Folder != f.ID {
			t.Fatalf("%+v", out.Versions)
		}
		return out.Versions[0]
	}
	changed := poll(func() { put(t, c, f, k, "new", 0, []byte("change")) })
	if changed.Version == 0 || changed.Error != nil {
		t.Fatal(changed)
	}
	waits[len(waits)-1].After = changed.Version
	denied := poll(func() {
		if err := c.Revoke(ctx, f.ID, peer); err != nil {
			t.Fatal(err)
		}
	})
	if !errors.Is(decodeError(denied.Error), ErrDenied) {
		t.Fatal(denied)
	}

	for _, invalid := range [][]FolderWait{nil, {{Folder: "bad"}}, {waits[0], waits[0]}, make([]FolderWait, 257)} {
		if _, err := s.WaitMany(ctx, peer, invalid); !errors.Is(err, ErrInvalid) {
			t.Fatal(err)
		}
	}
}

func TestHTTPWaitHubLegacyFallback(t *testing.T) {
	var many, single atomic.Int32
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req WireRequest
		if err := DecodeWire(r.Body, &req); err != nil {
			t.Error(err)
		}
		out := wireResponse{Version: req.After}
		switch req.Op {
		case "wait_many":
			many.Add(1)
			out.Error = encodeError(ErrInvalid)
		case "wait":
			single.Add(1)
		default:
			t.Errorf("unexpected RPC %q", req.Op)
		}
		_ = json.NewEncoder(w).Encode(out)
	}))
	defer host.Close()
	c := NewHTTPClient(host.URL, nil)
	ctx, cancel := context.WithTimeout(syncCtx, 5*time.Second)
	defer cancel()
	for range 3 {
		if v, err := c.Wait(ctx, randomID(), 17); v != 17 || err != nil {
			t.Fatal(v, err)
		}
	}
	if many.Load() != 1 || single.Load() != 3 {
		t.Fatal(many.Load(), single.Load())
	}
}

func TestHTTPWaitHubRefreshesThreeEmptyPolls(t *testing.T) {
	var calls atomic.Int32
	first, second := randomID(), randomID()
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req WireRequest
		if err := DecodeWire(r.Body, &req); err != nil {
			t.Error(err)
		}
		if req.Op != "wait_many" || len(req.Waits) != 2 {
			t.Errorf("poll %+v", req)
		}
		calls.Add(1)
		_ = json.NewEncoder(w).Encode(wireResponse{})
	}))
	defer host.Close()
	c := NewHTTPClient(host.URL, nil)
	now := time.Now()
	replica := &Replica{now: func() time.Time { return now }}
	ctx, cancel := context.WithTimeout(syncCtx, 5*time.Second)
	defer cancel()
	for range 3 {
		replies := make(chan waitResult, 2)
		for id, after := range map[string]uint64{first: 11, second: 29} {
			go func() { v, e := c.Wait(ctx, id, after); replies <- waitResult{v, e} }()
		}
		versions := map[uint64]bool{}
		var observed uint64
		for range 2 {
			result := <-replies
			if result.err != nil {
				t.Fatal(result.err)
			}
			versions[result.version] = true
			if result.version == 29 {
				observed = result.version
			}
		}
		if !versions[11] || !versions[29] {
			t.Fatal(versions)
		}
		now = now.Add(80 * time.Second)
		replica.noteWait(29, observed, nil)
		if !replica.remote.ok || !replica.remote.answered.Equal(now) || replica.remote.version != 29 {
			t.Fatal(replica.remote)
		}
	}
	if n := calls.Load(); n != 3 {
		t.Fatal(n)
	}
}

func TestWaitNotificationsFilterTransferWrites(t *testing.T) {
	s, store := testServer(t)
	c := s.Client(owner)
	f, k := folderFor(t, c, Limits{MaxTotalBytes: 1 << 20})
	peer := Principal{Tenant: owner.Tenant, Subject: "reader"}
	if err := c.Grant(syncCtx, f.ID, peer, Reader); err != nil {
		t.Fatal(err)
	}
	if pg, ok := store.(*PostgresMetaStore); ok {
		awaitPostgresListener(t, pg)
	}
	release, err := s.wakes.acquire(peer, f.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	wake := s.wakes.channel(f.ID)
	reserve := func() Ticket {
		t.Helper()
		ticket, e := c.Reserve(syncCtx, f.ID, UploadRequest{PathID: strings.Repeat("a", 64), SealedSize: 1})
		if e != nil {
			t.Fatal(e)
		}
		if e = c.Upload(syncCtx, f.ID, ticket, strings.NewReader("a")); e != nil {
			t.Fatal(e)
		}
		return ticket
	}
	ticket := reserve()
	if err := c.CancelUpload(syncCtx, f.ID, ticket.ID); err != nil {
		t.Fatal(err)
	}
	if err := s.CollectGarbage(syncCtx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-wake:
		t.Fatal("transfer bookkeeping woke the waiter")
	case <-time.After(100 * time.Millisecond):
	}
	put(t, c, f, k, "new", 0, []byte("commit"))
	awaitWake := func(wake <-chan struct{}) {
		t.Helper()
		select {
		case <-wake:
		case <-time.After(2 * time.Second):
			t.Fatal("missing folder notification")
		}
	}
	awaitWake(wake)
	wake = s.wakes.channel(f.ID)
	if err := c.Revoke(syncCtx, f.ID, peer); err != nil {
		t.Fatal(err)
	}
	awaitWake(wake)
}

type injectedPathWatcher struct {
	root    string
	changed func([]WatchedPath)
	failed  func()
	stopped bool
}

func (w *injectedPathWatcher) Watch(root string, changed func([]WatchedPath), failed func()) (func(), bool, error) {
	w.root, w.changed, w.failed = root, changed, failed
	return func() { w.stopped = true }, true, nil
}

func TestExternalWatcherReportsPathsDirectoriesAndLoss(t *testing.T) {
	s, _ := testServer(t)
	c := s.Client(owner)
	f, k := folderFor(t, c, Limits{})
	w := &injectedPathWatcher{}
	base := t.TempDir()
	root := filepath.Join(base, "root")
	if err := os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	r, err := Attach(syncCtx, c, f.ID, k, root, Options{Manual: true, StateDir: filepath.Join(base, "state"), Watcher: w})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	r.watch()
	if w.root != r.dir || r.Status().Watcher != "external" || !r.local.watching {
		t.Fatalf("%s %s %+v", w.root, r.Status().Watcher, r.local)
	}
	r.local.whole = false
	w.changed([]WatchedPath{{Rel: "a/file"}, {Rel: "b", Dir: true}})
	if got, ok := r.local.dirty["a"]; !ok || got || !r.local.dirty["b"] || r.local.whole {
		t.Fatalf("%+v", r.local)
	}
	w.changed(nil)
	if !r.local.whole {
		t.Fatal("lost batch did not request a walk")
	}
	w.failed()
	if r.Status().Watcher != "polling" || r.local.watching {
		t.Fatal(r.Status().Watcher)
	}
	if err := r.Close(); err != nil || !w.stopped {
		t.Fatal(w.stopped, err)
	}
}

type thresholdUploadStore struct{ *uploadURLStore }

func (*thresholdUploadStore) DirectUploadMin() int64 { return 5 << 20 }

func TestHTTPDirectMinAdvertisedAndSkipsSmallUploadURL(t *testing.T) {
	s, _ := testServer(t)
	store := &thresholdUploadStore{newUploadURLStore(t, s.Blobs)}
	s.Blobs = store
	var through atomic.Int64
	c := directClients(t, s, true, &through)(owner).(*HTTPClient)
	f, k := folderFor(t, c, Limits{})
	for _, size := range []int{1024, 6 << 20} {
		put(t, c, f, k, fmt.Sprint(size), 0, make([]byte, size))
	}
	if through.Load() != 1 || store.signed.Load() != 1 || store.puts.Load() != 1 {
		t.Fatal(through.Load(), store.signed.Load(), store.puts.Load())
	}
	req := httptest.NewRequest(http.MethodPost, "/rpc", bytes.NewBufferString(fmt.Sprintf(`{"Op":"reserve","Folder":%q,"Upload":{"PathID":%q,"SealedSize":1}}`, f.ID, strings.Repeat("a", 64))))
	req.Header.Set("Content-Type", "application/json")
	reply := httptest.NewRecorder()
	s.Handler(func(*http.Request) (Principal, error) { return owner, nil }).ServeHTTP(reply, req)
	if reply.Code != http.StatusOK || strings.Contains(reply.Body.String(), "DirectMin") {
		t.Fatal(reply.Code, reply.Body.String())
	}
}

var errBatchDeleteTest = errors.New("batch delete partial failure")

type partiallyDeletingStore struct {
	*MemoryBlobStore
	failed string
	calls  int
}

func (b *partiallyDeletingStore) DeleteBlobs(ctx context.Context, folder string, ids []string) ([]string, error) {
	b.calls++
	var done []string
	var err error
	for _, id := range ids {
		if id == b.failed {
			err = errBatchDeleteTest
			continue
		}
		if e := b.Delete(ctx, folder, id); e != nil {
			return done, e
		}
		done = append(done, id)
	}
	// The server ignores duplicate and unrequested IDs from the provider.
	if len(done) > 0 {
		done = append(done, done[0], randomID())
	}
	return done, err
}

func TestBatchGarbageDeleteRetainsFailures(t *testing.T) {
	s, meta := testServer(t)
	c := s.Client(owner)
	f, k := folderFor(t, c, Limits{})
	a := put(t, c, f, k, "a", 0, []byte("a"))
	b := put(t, c, f, k, "b", 0, []byte("b"))
	put(t, c, f, k, "a", a.Version, []byte("replacement a"))
	put(t, c, f, k, "b", b.Version, []byte("replacement b"))
	blobs := &partiallyDeletingStore{MemoryBlobStore: s.Blobs.(*MemoryBlobStore), failed: b.BlobID}
	s.Blobs = blobs
	if err := s.CollectGarbage(syncCtx); !errors.Is(err, errBatchDeleteTest) {
		t.Fatal(err)
	}
	keys, err := meta.garbagePage(syncCtx, "", "", 64)
	if err != nil || len(keys) != 1 || keys[0] != f.ID+"/"+b.BlobID || blobs.calls != 1 {
		t.Fatal(keys, err, blobs.calls)
	}
}

func TestHTTPWaitHubReissuesOnNewFolder(t *testing.T) {
	type poll struct {
		waits    []FolderWait
		canceled <-chan struct{}
		reply    chan []FolderVersion
	}
	polls := make(chan poll, 4)
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req WireRequest
		if err := DecodeWire(r.Body, &req); err != nil {
			t.Error(err)
			return
		}
		reply := make(chan []FolderVersion, 1)
		polls <- poll{req.Waits, r.Context().Done(), reply}
		select {
		case versions := <-reply:
			_ = json.NewEncoder(w).Encode(wireResponse{Versions: versions})
		case <-r.Context().Done():
		}
	}))
	defer host.Close()
	c := NewHTTPClient(host.URL, nil)
	ctx, cancel := context.WithTimeout(syncCtx, 5*time.Second)
	defer cancel()
	departingCtx, depart := context.WithCancel(ctx)
	defer depart()
	first, departing, newcomer := randomID(), randomID(), randomID()
	register := func(ctx context.Context, id string, after uint64) <-chan waitResult {
		out := make(chan waitResult, 1)
		go func() { v, e := c.Wait(ctx, id, after); out <- waitResult{v, e} }()
		return out
	}
	firstResult, departure := register(ctx, first, 3), register(departingCtx, departing, 2)
	receive := func() poll {
		t.Helper()
		select {
		case p := <-polls:
			return p
		case <-ctx.Done():
			t.Fatal(ctx.Err())
			return poll{}
		}
	}
	p := receive()
	if len(p.waits) != 2 {
		t.Fatalf("initial batch %+v", p.waits)
	}
	depart()
	if result := <-departure; !errors.Is(result.err, context.Canceled) {
		t.Fatal(result)
	}
	select {
	case <-p.canceled:
		t.Fatal("a departing waiter canceled the poll")
	case <-time.After(2 * waitGather):
	}
	nextResult := register(ctx, newcomer, 7)
	again := receive()
	if len(again.waits) != 2 {
		t.Fatalf("reissued batch %+v", again.waits)
	}
	select {
	case <-p.canceled:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	again.reply <- []FolderVersion{{Folder: newcomer, Version: 8}}
	if result := <-firstResult; result.err != nil || result.version != 3 {
		t.Fatal(result)
	}
	if result := <-nextResult; result.err != nil || result.version != 8 {
		t.Fatal(result)
	}
}

func TestHTTPWaitManyFolderPolicyFailsClosed(t *testing.T) {
	s, _ := testServer(t)
	c := s.Client(owner)
	f, k := folderFor(t, c, Limits{})
	row := put(t, c, f, k, "file", 0, []byte("already changed"))
	gated := clients(t, s, true)(owner)
	var deny atomic.Bool
	s.FolderAccess = func(context.Context, Principal, []string) (map[string]bool, error) {
		if !deny.Load() {
			return nil, ErrDenied
		}
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(syncCtx, 3*time.Second)
	defer cancel()
	if v, e := gated.Wait(ctx, f.ID, 0); v == row.Version || e == nil {
		t.Fatalf("wait bypassed folder policy, version %d, error %v", v, e)
	}
	deny.Store(true)
	if v, e := gated.Wait(ctx, f.ID, 0); v != 0 || !errors.Is(e, ErrDenied) {
		t.Fatal(v, e)
	}
}
