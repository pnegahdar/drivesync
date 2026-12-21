package engine

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// watchedClient counts a replica's calls and lets a test answer its polls and
// act inside its other calls.
type watchedClient struct {
	Client
	mu     sync.Mutex
	ops    map[string]int
	hooks  map[string]func() error // run once, after the call reached the authority
	asked  chan uint64
	answer chan error // nil forwards the poll
}

func (c *watchedClient) called(op string) func() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ops[op]++
	h := c.hooks[op]
	delete(c.hooks, op)
	return h
}
func (c *watchedClient) on(op string, h func() error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.hooks[op] = h
}

// take returns the calls since the last take.
func (c *watchedClient) take() map[string]int {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := c.ops
	c.ops = map[string]int{}
	return out
}
func watched[T any](c *watchedClient, op string, call func() (T, error)) (T, error) {
	h := c.called(op)
	v, e := call()
	if h != nil {
		if he := h(); he != nil {
			return v, he
		}
	}
	return v, e
}
func (c *watchedClient) GetFolder(x context.Context, id string) (Folder, error) {
	return watched(c, "get", func() (Folder, error) { return c.Client.GetFolder(x, id) })
}
func (c *watchedClient) Changes(x context.Context, id string, v uint64) (Delta, error) {
	return watched(c, "changes", func() (Delta, error) { return c.Client.Changes(x, id, v) })
}
func (c *watchedClient) Reserve(x context.Context, id string, u UploadRequest) (Ticket, error) {
	return watched(c, "reserve", func() (Ticket, error) { return c.Client.Reserve(x, id, u) })
}
func (c *watchedClient) Commit(x context.Context, id string, m []Mutation) (Delta, error) {
	return watched(c, "commit", func() (Delta, error) { return c.Client.Commit(x, id, m) })
}
func (c *watchedClient) Upload(x context.Context, id string, t Ticket, r io.Reader) error {
	_, e := watched(c, "upload", func() (struct{}, error) { return struct{}{}, c.Client.Upload(x, id, t, r) })
	return e
}
func (c *watchedClient) Download(x context.Context, id, blob string) (io.ReadCloser, error) {
	return watched(c, "download", func() (io.ReadCloser, error) { return c.Client.Download(x, id, blob) })
}
func (c *watchedClient) DownloadURLs(x context.Context, id string, blobs []string) ([]string, error) {
	return watched(c, "download_urls", func() ([]string, error) { return c.Client.DownloadURLs(x, id, blobs) })
}
func (c *watchedClient) Wait(x context.Context, id string, v uint64) (uint64, error) {
	select {
	case c.asked <- v:
	case <-x.Done():
		return 0, x.Err()
	}
	select {
	case e := <-c.answer:
		c.called("wait")
		if e != nil {
			return 0, e
		}
		return c.Client.Wait(x, id, v)
	case <-x.Done():
		return 0, x.Err()
	}
}

// idleReplica is a replica whose listener is real and whose rescans, polls and
// clock the test drives.
type idleReplica struct {
	*Replica
	t     *testing.T
	c     *watchedClient
	clock struct {
		sync.Mutex
		at time.Time
	}
	state   string
	polling bool
}

func (r *idleReplica) advance(d time.Duration) {
	r.clock.Lock()
	r.clock.at = r.clock.at.Add(d)
	r.clock.Unlock()
}

// idleFolder serves over HTTP, where a poll with no news returns at once.
func idleFolder(t *testing.T) (*Server, func(Principal) Client, Folder, FolderKey) {
	t.Helper()
	s, _ := testServer(t)
	s.waitDeadline = time.Nanosecond
	httpClient := clients(t, s, true)
	makeClient := func(p Principal) Client {
		c := httpClient(p).(*HTTPClient)
		// The tests advance their clock and drive every poll themselves.
		c.waits.gather = -1
		return c
	}
	f, k := folderFor(t, makeClient(owner), Limits{})
	return s, makeClient, f, k
}
func attachIdle(t *testing.T, c Client, f Folder, k FolderKey, name, dir, state string) *idleReplica {
	t.Helper()
	w := &watchedClient{Client: c, ops: map[string]int{}, hooks: map[string]func() error{}, asked: make(chan uint64), answer: make(chan error)}
	inner, e := Attach(syncCtx, w, f.ID, k, dir, Options{Name: name, Manual: true, StateDir: state, RetryInterval: time.Minute})
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { inner.Close() })
	r := &idleReplica{Replica: inner, t: t, c: w, state: state}
	r.clock.at = time.Now()
	r.now = func() time.Time { r.clock.Lock(); defer r.clock.Unlock(); return r.clock.at }
	r.after = func(time.Duration) <-chan time.Time { ch := make(chan time.Time); close(ch); return ch }
	go r.listen(r.version)
	r.next()
	w.take()
	return r
}
func newIdle(t *testing.T, c Client, f Folder, k FolderKey, name string) *idleReplica {
	t.Helper()
	return attachIdle(t, c, f, k, name, filepath.Join(t.TempDir(), "files"), filepath.Join(t.TempDir(), "state"))
}
func (r *idleReplica) next() {
	r.t.Helper()
	select {
	case <-r.c.asked:
	case <-time.After(10 * time.Second):
		r.t.Fatal("the listener never polled again")
	}
}

// poll lets the outstanding poll return and the listener act on it, and
// reports whether it woke a pass.
func (r *idleReplica) poll() bool { r.t.Helper(); return r.pollError(nil) }
func (r *idleReplica) pollError(e error) bool {
	r.t.Helper()
	r.c.answer <- e
	r.next()
	select {
	case <-r.wake:
		return true
	default:
		return false
	}
}

// rescan runs the pass a timer, a watcher or a wake runs.
func (r *idleReplica) rescan() error { return r.syncPass(syncCtx, true) }
func (r *idleReplica) mustRescan() map[string]int {
	r.t.Helper()
	r.c.take()
	if e := r.rescan(); e != nil {
		r.t.Fatalf("%s rescan: %v", r.opts.Name, e)
	}
	return r.c.take()
}

// settle leaves a caught-up replica with a live listener.
func (r *idleReplica) settle() {
	r.t.Helper()
	for range 3 {
		r.mustRescan()
		r.poll()
	}
	if ops := r.mustRescan(); len(ops) != 0 {
		r.t.Fatalf("%s still asks when settled: %v", r.opts.Name, ops)
	}
}
func (r *idleReplica) wantFull(what string) {
	r.t.Helper()
	if ops := r.mustRescan(); ops["get"] != 1 || ops["changes"] == 0 {
		r.t.Fatalf("%s: not a full check: %v", what, ops)
	}
}
func (r *idleReplica) wantQuiet(what string) {
	r.t.Helper()
	if ops := r.mustRescan(); len(ops) != 0 {
		r.t.Fatalf("%s: asked the authority: %v", what, ops)
	}
}
func (r *idleReplica) wantFile(p, content string) {
	r.t.Helper()
	b, e := os.ReadFile(filepath.Join(r.dir, p))
	if e != nil || string(b) != content {
		r.t.Fatalf("%s: %s = %q, %v; want %q", r.opts.Name, p, b, e, content)
	}
}
func wantOps(t *testing.T, what string, got map[string]int, want map[string]int) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: %v, want %v", what, got, want)
	}
	for op, n := range want {
		if got[op] != n {
			t.Fatalf("%s: %v, want %v", what, got, want)
		}
	}
}

func TestIdleReplicaOnlyPolls(t *testing.T) {
	_, client, f, k := idleFolder(t)
	putRemote(t, client(owner), f, k, "a.md", 0, []byte("a"), 0600)
	r := newIdle(t, client(owner), f, k, "a")
	// The first pass always asks, whatever a poll said before it.
	r.poll()
	r.wantFull("first pass")
	r.settle()
	r.c.take()
	for range 12 {
		if r.poll() {
			t.Fatal("a poll with no news woke a pass")
		}
		if e := r.rescan(); e != nil {
			t.Fatal(e)
		}
	}
	wantOps(t, "12 polls and 12 rescans", r.c.take(), map[string]int{"wait": 12})

	r.advance(r.fullInterval)
	r.poll()
	wantOps(t, "periodic check", r.mustRescan(), map[string]int{"get": 1, "changes": 1})
	r.wantQuiet("after the periodic check")
}

func TestSaveCostsOneRoundPerReplica(t *testing.T) {
	_, client, f, k := idleFolder(t)
	putRemote(t, client(owner), f, k, "a.md", 0, []byte("a"), 0600)
	w, r := newIdle(t, client(owner), f, k, "w"), newIdle(t, client(owner), f, k, "r")
	w.settle()
	r.settle()
	for _, content := range []string{"one", "two"} {
		writeTreeFile(t, filepath.Join(w.dir, "a.md"), content)
		w.c.take()
		r.c.take()
		for _, x := range []*idleReplica{w, r} {
			if x == r {
				r.poll()
			}
			if e := x.rescan(); e != nil { // the edit, or the wake
				t.Fatal(e)
			}
			if x == w {
				w.poll()
			}
			if e := x.rescan(); e != nil { // the commit's echo, or the watcher's
				t.Fatal(e)
			}
		}
		r.wantFile("a.md", content)
		wantOps(t, "writer", w.c.take(), map[string]int{"reserve": 1, "upload": 1, "commit": 1, "changes": 1, "wait": 1})
		got := r.c.take()
		delete(got, "download")      // a storage URL in production
		delete(got, "download_urls") // remembered as unsupported by this store
		wantOps(t, "reader", got, map[string]int{"get": 1, "changes": 1, "wait": 1})
	}
}

func TestRemoteChangeBetweenPollsIsPulled(t *testing.T) {
	_, client, f, k := idleFolder(t)
	base := putRemote(t, client(owner), f, k, "a.md", 0, []byte("a"), 0600)
	r := newIdle(t, client(owner), f, k, "r")
	r.settle()
	// The last poll has returned and the next has not read the version yet.
	putRemote(t, client(owner), f, k, "a.md", base.Version, []byte("b"), 0600)
	r.wantQuiet("before the next poll")
	if !r.poll() {
		t.Fatal("the next poll didn't wake a pass")
	}
	r.mustRescan()
	r.wantFile("a.md", "b")
}

func TestRemoteChangeDuringPassIsPulled(t *testing.T) {
	_, client, f, k := idleFolder(t)
	putRemote(t, client(owner), f, k, "a.md", 0, []byte("a"), 0600)
	r := newIdle(t, client(owner), f, k, "r")
	r.settle()

	// Seen by the listener before the pass ends: the same pass pulls it.
	r.advance(r.fullInterval)
	r.poll()
	r.c.on("changes", func() error {
		putRemote(t, client(owner), f, k, "seen.md", 0, []byte("seen"), 0600)
		r.poll()
		return nil
	})
	r.mustRescan()
	r.wantFile("seen.md", "seen")

	// Not seen until after it: the wake's pass pulls it.
	r.settle()
	r.advance(r.fullInterval)
	r.poll()
	r.c.on("changes", func() error {
		putRemote(t, client(owner), f, k, "late.md", 0, []byte("late"), 0600)
		return nil
	})
	r.mustRescan()
	if !r.poll() {
		t.Fatal("the change never woke a pass")
	}
	r.mustRescan()
	r.wantFile("late.md", "late")

	// During a pass that skipped its first pull and uploads.
	r.settle()
	writeTreeFile(t, filepath.Join(r.dir, "mine.md"), "mine")
	r.c.on("reserve", func() error {
		putRemote(t, client(owner), f, k, "theirs.md", 0, []byte("theirs"), 0600)
		return nil
	})
	if ops := r.mustRescan(); ops["get"] != 0 {
		t.Fatal("control: the pass didn't skip", ops)
	}
	r.wantFile("theirs.md", "theirs")
	if got := remoteFiles(t, client(owner), f, k); got["mine.md"] != "mine" {
		t.Fatal(got)
	}

	// A wake raised while a pass runs survives it.
	r.settle()
	r.syncMu.Lock()
	putRemote(t, client(owner), f, k, "held.md", 0, []byte("held"), 0600)
	woke := r.poll()
	r.syncMu.Unlock()
	if !woke {
		t.Fatal("no wake while a pass held the lock")
	}
	r.mustRescan()
	r.wantFile("held.md", "held")
}

func TestRestartWithPendingWorkAsks(t *testing.T) {
	t.Run("download", func(t *testing.T) {
		_, client, f, k := idleFolder(t)
		r := newIdle(t, client(owner), f, k, "r")
		putRemote(t, client(owner), f, k, "a.md", 0, []byte("a"), 0600)
		r.c.on("download", func() error { return io.ErrUnexpectedEOF })
		if e := r.rescan(); e == nil {
			t.Fatal("control: the download didn't fail")
		}
		r.Close()
		again := attachIdle(t, client(owner), f, k, "r", r.dir, r.state)
		if len(again.retryRows) != 1 {
			t.Fatal("control: no pending row survived", again.retryRows)
		}
		again.poll()
		again.wantFull("first pass after a restart")
		again.advance(2 * time.Minute)
		again.poll()
		again.mustRescan()
		again.wantFile("a.md", "a")
		again.settle()
	})
	t.Run("commit with a lost reply", func(t *testing.T) {
		_, client, f, k := idleFolder(t)
		putRemote(t, client(owner), f, k, "a.md", 0, []byte("a"), 0600)
		r := newIdle(t, client(owner), f, k, "r")
		r.settle()
		writeTreeFile(t, filepath.Join(r.dir, "b.md"), "b")
		r.c.on("commit", func() error { return io.ErrUnexpectedEOF })
		// Everything after the commit is lost with the process.
		r.c.on("changes", func() error { return io.ErrUnexpectedEOF })
		if e := r.rescan(); e == nil {
			t.Fatal("control: the commit didn't fail")
		}
		r.Close()
		again := attachIdle(t, client(owner), f, k, "r", r.dir, r.state)
		again.poll()
		again.wantFull("first pass after a restart")
		again.settle()
		if got := filesOn(t, again.Replica); len(got) != 2 || got["b.md"] != "b" {
			t.Fatal(got)
		}
		if got := remoteFiles(t, client(owner), f, k); len(got) != 2 || got["b.md"] != "b" {
			t.Fatal(got)
		}
	})
	t.Run("upload", func(t *testing.T) {
		_, client, f, k := idleFolder(t)
		putRemote(t, client(owner), f, k, "a.md", 0, []byte("a"), 0600)
		r := newIdle(t, client(owner), f, k, "r")
		r.settle()
		writeTreeFile(t, filepath.Join(r.dir, "b.md"), "b")
		ctx, cancel := context.WithCancel(syncCtx)
		r.c.on("upload", func() error { cancel(); return io.ErrUnexpectedEOF })
		if e := r.syncPass(ctx, true); e == nil {
			t.Fatal("control: the upload didn't fail")
		}
		r.Close()
		again := attachIdle(t, client(owner), f, k, "r", r.dir, r.state)
		again.settle()
		if got := remoteFiles(t, client(owner), f, k); got["b.md"] != "b" {
			t.Fatal(got)
		}
	})
}

// Both contents survive whether or not the listener has seen the winner.
func TestLocalEditWhileRemoteAhead(t *testing.T) {
	for _, seen := range []bool{true, false} {
		_, client, f, k := idleFolder(t)
		base := putRemote(t, client(owner), f, k, "a.md", 0, []byte("a"), 0600)
		r := newIdle(t, client(owner), f, k, "r")
		r.settle()
		putRemote(t, client(owner), f, k, "a.md", base.Version, []byte("theirs"), 0600)
		writeTreeFile(t, filepath.Join(r.dir, "a.md"), "mine")
		if seen {
			r.poll()
		}
		if ops := r.mustRescan(); (ops["get"] == 1) != seen || ops["changes"] == 0 {
			t.Fatal(seen, ops)
		}
		r.poll()
		r.mustRescan()
		r.wantFile("a.md", "theirs")
		kept := false
		for p, content := range filesOn(t, r.Replica) {
			kept = kept || strings.Contains(p, "conflict") && content == "mine"
		}
		if !kept {
			t.Fatal(seen, "the local edit was lost", filesOn(t, r.Replica))
		}
		r.settle()
	}
}

func TestPendingLocalStateGoesThroughPull(t *testing.T) {
	setup := func(t *testing.T) (func(Principal) Client, Folder, FolderKey, Row, *idleReplica) {
		_, client, f, k := idleFolder(t)
		row := putRemote(t, client(owner), f, k, "a.md", 0, []byte("a"), 0600)
		r := newIdle(t, client(owner), f, k, "r")
		r.settle()
		return client, f, k, row, r
	}
	t.Run("retry row", func(t *testing.T) {
		client, f, k, row, r := setup(t)
		putRemote(t, client(owner), f, k, "a.md", row.Version, []byte("b"), 0600)
		r.poll()
		r.c.on("download", func() error { return io.ErrUnexpectedEOF })
		if e := r.rescan(); e == nil {
			t.Fatal("control: the download didn't fail")
		}
		r.wantFull("after a failed pass")
		r.wantQuiet("before the row is due")
		r.advance(r.opts.RetryInterval)
		r.poll()
		r.wantFull("the row is due")
		r.wantFile("a.md", "b")
		r.wantQuiet("after the retry")
	})
	t.Run("ignore rules", func(t *testing.T) {
		client, f, k, _, r := setup(t)
		writeTreeFile(t, filepath.Join(r.dir, ".drivesyncignore"), "skip/\n")
		r.wantFull("rules added")
		r.settle()
		putRemote(t, client(owner), f, k, "skip/x.md", 0, []byte("x"), 0600)
		r.poll()
		r.mustRescan()
		r.settle()
		if len(r.ignoredRows) == 0 {
			t.Fatal("control: the row wasn't ignored")
		}
		if e := os.Remove(filepath.Join(r.dir, ".drivesyncignore")); e != nil {
			t.Fatal(e)
		}
		r.wantFull("rules removed")
		r.wantFile("skip/x.md", "x")
	})
	t.Run("version zero", func(t *testing.T) {
		_, client, f, k := idleFolder(t)
		r := newIdle(t, client(owner), f, k, "r")
		for range 3 {
			r.poll()
			r.wantFull("an empty folder")
		}
	})
	t.Run("delete conflict", func(t *testing.T) {
		client, f, k, row, r := setup(t)
		putRemote(t, client(owner), f, k, "a.md", row.Version, []byte("theirs"), 0600)
		if e := os.Remove(filepath.Join(r.dir, "a.md")); e != nil {
			t.Fatal(e)
		}
		// The winner's row waits one pass for a missing file, as a rename would.
		r.c.take()
		if e := r.rescan(); !errors.Is(e, ErrBusy) {
			t.Fatal(e)
		}
		if ops := r.c.take(); ops["get"] != 0 || ops["commit"] != 1 || ops["changes"] != 1 {
			t.Fatal(ops)
		}
		r.wantFull("after the conflict")
		r.wantFile("a.md", "theirs")
	})
	t.Run("awaiting a winner", func(t *testing.T) {
		_, _, _, _, r := setup(t)
		if e := r.awaitWinner("a.md"); e != nil {
			t.Fatal(e)
		}
		r.wantFull("awaiting")
	})
	t.Run("busy path", func(t *testing.T) {
		client, f, k, row, r := setup(t)
		if _, e := client(owner).Reserve(syncCtx, f.ID, UploadRequest{PathID: row.PathID, BaseVersion: row.Version, SealedSize: 1}); e != nil {
			t.Fatal(e)
		}
		writeTreeFile(t, filepath.Join(r.dir, "a.md"), "mine")
		wantOps(t, "busy", r.mustRescan(), map[string]int{"reserve": 1, "changes": 1})
		_ = k
	})
	t.Run("mass delete and Retry", func(t *testing.T) {
		_, client, f, k := idleFolder(t)
		names := []string{"1", "2", "3", "4", "5", "6"}
		for _, p := range names {
			putRemote(t, client(owner), f, k, p, 0, []byte(p), 0600)
		}
		r := newIdle(t, client(owner), f, k, "r")
		r.settle()
		for _, p := range names {
			if e := os.Remove(filepath.Join(r.dir, p)); e != nil {
				t.Fatal(e)
			}
		}
		for range 2 {
			if e := r.rescan(); e == nil {
				t.Fatal("control: deletes weren't paused")
			}
		}
		if ops := r.c.take(); ops["commit"] != 0 || ops["get"] == 0 {
			t.Fatal("a paused pass didn't ask", ops)
		}
		r.RetryRejected()
		<-r.wake
		r.wantFull("after Retry")
		if got := remoteFiles(t, client(owner), f, k); len(got) != 0 {
			t.Fatal(got)
		}
		r.settle()
	})
	t.Run("Retry alone", func(t *testing.T) {
		_, _, _, _, r := setup(t)
		r.RetryRejected()
		<-r.wake
		r.allowMassDelete = false // on its own, Retry still asks
		r.wantFull("after Retry")
		r.wantQuiet("once checked")
		r.allowMassDelete = true
		r.wantFull("an acknowledged removal")
		r.wantQuiet("once acknowledged")
		r.adoption = true
		r.wantFull("adopting files")
		r.wantQuiet("once adopted")
	})
	t.Run("both created the path", func(t *testing.T) {
		client, f, k, _, r := setup(t)
		putRemote(t, client(owner), f, k, "new.md", 0, []byte("theirs"), 0600)
		writeTreeFile(t, filepath.Join(r.dir, "new.md"), "mine")
		if ops := r.mustRescan(); ops["get"] != 0 || ops["reserve"] != 1 || ops["changes"] != 1 {
			t.Fatal(ops)
		}
		r.wantFile("new.md", "theirs")
	})
}

func TestUnprovenRemoteStateAsks(t *testing.T) {
	setup := func(t *testing.T) (func(Principal) Client, Folder, FolderKey, *idleReplica) {
		_, client, f, k := idleFolder(t)
		putRemote(t, client(owner), f, k, "a.md", 0, []byte("a"), 0600)
		r := newIdle(t, client(owner), f, k, "r")
		r.settle()
		return client, f, k, r
	}
	t.Run("failed polls and reconnecting", func(t *testing.T) {
		_, _, _, r := setup(t)
		r.pollError(io.ErrUnexpectedEOF)
		r.wantFull("after a failed poll")
		r.wantFull("while polls fail")
		r.poll()
		r.wantFull("after reconnecting")
		r.wantQuiet("once checked")
	})
	t.Run("a poll gone quiet", func(t *testing.T) {
		_, _, _, r := setup(t)
		r.advance(waitFreshness)
		r.wantFull("the poll stalled or the machine slept")
		r.poll()
		r.wantQuiet("once it answers")
	})
	t.Run("a clock set back", func(t *testing.T) {
		_, _, _, r := setup(t)
		r.advance(-time.Hour)
		r.wantFull("the clock went backwards")
	})
	t.Run("failed pass", func(t *testing.T) {
		_, _, _, r := setup(t)
		writeTreeFile(t, filepath.Join(r.dir, "b.md"), "b")
		r.c.on("reserve", func() error { return io.ErrUnexpectedEOF })
		if e := r.rescan(); e == nil {
			t.Fatal("control: the reservation didn't fail")
		}
		r.wantFull("after a failed pass")
	})
	t.Run("a version that went backwards", func(t *testing.T) {
		_, _, _, r := setup(t)
		r.noteWait(r.version, r.version-1, nil)
		r.wantFull("the authority answered an older version")
	})
	t.Run("explicit sync", func(t *testing.T) {
		client, f, k, r := setup(t)
		putRemote(t, client(owner), f, k, "b.md", 0, []byte("b"), 0600)
		r.c.take()
		if e := r.Sync(syncCtx); e != nil {
			t.Fatal(e)
		}
		if ops := r.c.take(); ops["get"] != 1 || ops["changes"] != 2 {
			t.Fatal(ops)
		}
		r.wantFile("b.md", "b")
	})
}

func TestAccessChangesAreNoticed(t *testing.T) {
	member := Principal{"tenant", "member"}
	setup := func(t *testing.T, role Role) (Client, Folder, FolderKey, *idleReplica) {
		s, _ := testServer(t)
		s.waitDeadline = time.Nanosecond
		client := clients(t, s, true)
		admin := client(owner)
		f, k := sharedFor(t, admin)
		putRemote(t, admin, f, k, "a.md", 0, []byte("a"), 0600)
		if e := admin.Grant(syncCtx, f.ID, member, role); e != nil {
			t.Fatal(e)
		}
		r := newIdle(t, client(member), f, k, "r")
		for range 3 {
			r.mustRescan()
			r.poll()
		}
		return admin, f, k, r
	}
	for name, end := range map[string]func(Client, string) error{
		"revoked": func(c Client, id string) error { return c.Revoke(syncCtx, id, member) },
		"deleted": func(c Client, id string) error { return c.DeleteFolder(syncCtx, id) },
	} {
		t.Run(name+" noticed by the poll", func(t *testing.T) {
			admin, f, _, r := setup(t, Writer)
			r.wantQuiet("control")
			if e := end(admin, f.ID); e != nil {
				t.Fatal(e)
			}
			r.poll()
			if e := r.rescan(); !errors.Is(e, ErrDenied) {
				t.Fatal(e)
			}
			if e := r.rescan(); !errors.Is(e, ErrDenied) {
				t.Fatal("second pass:", e)
			}
		})
		t.Run(name+" noticed by the full check", func(t *testing.T) {
			admin, f, _, r := setup(t, Writer)
			r.fullInterval = waitFreshness / 3
			if e := end(admin, f.ID); e != nil {
				t.Fatal(e)
			}
			r.advance(waitFreshness / 2) // the last poll still counts as live
			if e := r.rescan(); !errors.Is(e, ErrDenied) {
				t.Fatal(e)
			}
		})
	}
	t.Run("a writer made a reader", func(t *testing.T) {
		admin, f, k, r := setup(t, Writer)
		if e := admin.Grant(syncCtx, f.ID, member, Reader); e != nil {
			t.Fatal(e)
		}
		writeTreeFile(t, filepath.Join(r.dir, "b.md"), "b")
		if e := r.rescan(); !errors.Is(e, ErrDenied) {
			t.Fatal(e)
		}
		r.wantFull("after the denial")
		if got := remoteFiles(t, admin, f, k); len(got) != 1 {
			t.Fatal(got)
		}
		r.wantFile("b.md", "b")
	})
	t.Run("a reader made a writer", func(t *testing.T) {
		admin, f, k, r := setup(t, Reader)
		r.wantFull("a read-only replica")
		if e := admin.Grant(syncCtx, f.ID, member, Writer); e != nil {
			t.Fatal(e)
		}
		writeTreeFile(t, filepath.Join(r.dir, "b.md"), "b")
		r.mustRescan()
		if got := remoteFiles(t, admin, f, k); got["b.md"] != "b" {
			t.Fatal(got)
		}
	})
}

func TestOverlappingPollsAndPasses(t *testing.T) {
	_, client, f, k := idleFolder(t)
	putRemote(t, client(owner), f, k, "a.md", 0, []byte("a"), 0600)
	r := newIdle(t, client(owner), f, k, "r")
	r.settle()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for _, pass := range []func() error{r.rescan, r.rescan, func() error { return r.Sync(syncCtx) }} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if e := pass(); e != nil && !errors.Is(e, ErrBusy) {
					t.Error(e)
					return
				}
			}
		}()
	}
	for i := range 20 {
		name := string(rune('b' + i))
		putRemote(t, client(owner), f, k, name, 0, []byte(name), 0600)
		writeTreeFile(t, filepath.Join(r.dir, "local-"+name), name)
		r.poll()
	}
	close(stop)
	wg.Wait()
	// Nothing but the listener and a rescan finishes it.
	r.poll()
	r.mustRescan()
	local, remote := filesOn(t, r.Replica), remoteFiles(t, client(owner), f, k)
	if len(local) != 41 || len(remote) != 41 {
		t.Fatalf("%d local, %d remote", len(local), len(remote))
	}
	r.settle()
}

// deadlineMeta runs a hook as the second version read of one wait begins.
type deadlineMeta struct {
	testStore
	mu           sync.Mutex
	reads        int
	transactions int
	first        func()
	second       func()
}

func (m *deadlineMeta) folderVersion(ctx context.Context, p Principal, id string) (uint64, error) {
	m.mu.Lock()
	m.reads++
	var h func()
	switch m.reads {
	case 1:
		h = m.first
	case 2:
		h = m.second
	}
	m.mu.Unlock()
	if h != nil {
		h()
	}
	return m.testStore.folderVersion(ctx, p, id)
}
func (m *deadlineMeta) Transaction(ctx context.Context, fn func(*Metadata) error) error {
	m.mu.Lock()
	m.transactions++
	m.mu.Unlock()
	return m.testStore.Transaction(ctx, fn)
}

func TestTimedOutWaitReadsOnlyTheVersion(t *testing.T) {
	member := Principal{"tenant", "member"}
	setup := func(t *testing.T) (*Server, *deadlineMeta, Client, Client, Folder, Row) {
		_, m := testServer(t)
		dm := &deadlineMeta{testStore: m}
		s := NewServer(dm, NewMemoryBlobStore())
		s.waitDeadline = 20 * time.Millisecond
		server := httptest.NewServer(s.Handler(func(r *http.Request) (Principal, error) {
			return Principal{r.Header.Get("Tenant"), r.Header.Get("Subject")}, nil
		}))
		t.Cleanup(server.Close)
		client := func(p Principal) Client {
			return NewHTTPClient(server.URL, http.Header{"Tenant": {p.Tenant}, "Subject": {p.Subject}})
		}
		admin := client(owner)
		f, k := sharedFor(t, admin)
		row := put(t, admin, f, k, "a", 0, []byte("a"))
		if e := admin.Grant(syncCtx, f.ID, member, Reader); e != nil {
			t.Fatal(e)
		}
		dm.reads, dm.transactions = 0, 0
		return s, dm, admin, client(member), f, row
	}
	t.Run("cost", func(t *testing.T) {
		_, dm, _, c, f, row := setup(t)
		if v, e := c.Wait(syncCtx, f.ID, row.Version); e != nil || v != row.Version {
			t.Fatal(v, e)
		}
		if dm.reads != 1 || dm.transactions != 0 {
			t.Fatalf("%d version reads, %d transactions", dm.reads, dm.transactions)
		}
	})
	t.Run("news at the deadline", func(t *testing.T) {
		s, dm, _, c, f, row := setup(t)
		dm.first = func() { s.wakes.bumpGen() }
		dm.second = func() {
			if e := dm.testStore.Transaction(syncCtx, func(m *Metadata) error {
				v := m.Folders[f.ID]
				v.Folder.Version++
				m.Folders[f.ID] = v
				return nil
			}); e != nil {
				t.Error(e)
			}
		}
		if v, e := c.Wait(syncCtx, f.ID, row.Version); e != nil || v != row.Version+1 {
			t.Fatal(v, e)
		}
	})
	for name, end := range map[string]func(Client, string) error{
		"revoked": func(c Client, id string) error { return c.Revoke(syncCtx, id, member) },
		"deleted": func(c Client, id string) error { return c.DeleteFolder(syncCtx, id) },
	} {
		t.Run(name+" at the deadline", func(t *testing.T) {
			s, dm, admin, c, f, row := setup(t)
			dm.first = func() { s.wakes.bumpGen() }
			dm.second = func() {
				if e := end(admin, f.ID); e != nil {
					t.Error(e)
				}
			}
			if _, e := c.Wait(syncCtx, f.ID, row.Version); !errors.Is(e, ErrDenied) {
				t.Fatal(e)
			}
		})
	}
}
