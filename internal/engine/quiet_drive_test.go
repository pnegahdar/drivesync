package engine

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// Dec 2026: every attached drive walked its whole tree every 30 seconds
// though its watcher and long poll already said when anything changed; on
// quiet computers those walks were a tenth of the station's CPU. A watched
// drive now scans when its watcher reports a change, after sleep, after the
// watcher goes blind, and once an hour as a safety net.

// clockedReplica is an automatic replica with its real watcher, run loop and
// listener, whose clocks, timers and polls the test drives.
type clockedReplica struct {
	*Replica
	t     *testing.T
	c     *watchedClient
	waits chan clockedWait
	clock struct {
		sync.Mutex
		at    time.Time     // the monotonic clock, which pauses in sleep
		slept time.Duration // how far the wall clock ran ahead of it
	}
}

// clockedWait is one wait the run loop asked for.
type clockedWait struct {
	d    time.Duration
	fire chan time.Time
}

func attachClocked(t *testing.T, c Client, f Folder, k FolderKey, dir string, opts ...Options) *clockedReplica {
	t.Helper()
	if !watcherVouches {
		t.Skip("this platform's watcher doesn't vouch for a tree; it rescans every RescanInterval")
	}
	w := &watchedClient{Client: c, ops: map[string]int{}, hooks: map[string]func() error{}, asked: make(chan uint64), answer: make(chan error)}
	o := Options{}
	if len(opts) > 0 {
		o = opts[0]
	}
	o.Name, o.Manual, o.StateDir, o.Debounce, o.RetryInterval = "q", true, filepath.Join(t.TempDir(), "state"), 50*time.Millisecond, time.Minute
	inner, e := Attach(syncCtx, w, f.ID, k, dir, o)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { inner.Close() })
	r := &clockedReplica{Replica: inner, t: t, c: w, waits: make(chan clockedWait)}
	r.clock.at = time.Now()
	r.now = func() time.Time { r.clock.Lock(); defer r.clock.Unlock(); return r.clock.at.Add(r.clock.slept) }
	r.mono = func() time.Time { r.clock.Lock(); defer r.clock.Unlock(); return r.clock.at }
	r.after = func(d time.Duration) <-chan time.Time {
		ch := make(chan time.Time, 1)
		select {
		case r.waits <- clockedWait{d, ch}:
		case <-r.ctx.Done():
		}
		return ch
	}
	// Attached manually so the clock is in place before anything runs.
	r.done = make(chan struct{})
	flushEvents(t, dir) // the tree and Attach's markers
	r.start()
	r.nextPoll()
	return r
}

// flushEvents waits until FSEvents has taken in every write so far under
// dir, so the replica's watcher, which starts from now, doesn't report
// the tree's creation after its first scan began. Event IDs are global and
// in order: once a later write next to dir is reported, the earlier ones have
// IDs before the replica's stream starts.
func flushEvents(t *testing.T, dir string) {
	t.Helper()
	parent := filepath.Dir(dir)
	seen := make(chan struct{}, 1)
	stop, _, e := watchDirectory(syncCtx, parent, func(paths []watchedPath) {
		for _, p := range paths {
			if p.Rel == "barrier" {
				select {
				case seen <- struct{}{}:
				default:
				}
			}
		}
	}, func() { t.Error("watcher exited unexpectedly") })
	if e != nil {
		t.Fatal(e)
	}
	defer stop()
	if e := os.WriteFile(filepath.Join(parent, "barrier"), nil, 0o644); e != nil {
		t.Fatal(e)
	}
	select {
	case <-seen:
	case <-time.After(10 * time.Second):
		t.Fatal("FSEvents never reported the barrier")
	}
}

// advance moves both clocks by d, and the wall clock alone by slept.
func (r *clockedReplica) advance(d, slept time.Duration) {
	r.clock.Lock()
	r.clock.at = r.clock.at.Add(d)
	r.clock.slept += slept
	r.clock.Unlock()
}

// nextWait returns the next wait the run loop asks for, after its pass.
func (r *clockedReplica) nextWait() clockedWait {
	r.t.Helper()
	select {
	case w := <-r.waits:
		return w
	case <-time.After(10 * time.Second):
		r.t.Fatal("the run loop never waited")
		return clockedWait{}
	}
}

func (r *clockedReplica) nextPoll() {
	r.t.Helper()
	select {
	case <-r.c.asked:
	case <-time.After(10 * time.Second):
		r.t.Fatal("the listener never polled")
	}
}

// pass lets w's time go by, after the computer slept for slept: the clocks
// move, the listener's poll returns as an unchanged HTTP poll does well within
// its freshness, and the timer fires.
func (r *clockedReplica) pass(w clockedWait, slept time.Duration) {
	r.t.Helper()
	r.advance(w.d, slept)
	select {
	case r.c.answer <- nil:
	case <-time.After(10 * time.Second):
		r.t.Fatal("the listener never took its poll's answer")
	}
	r.nextPoll()
	w.fire <- r.now()
}

// settle runs the replica until it asks only for the clock's own deadlines,
// longer than RescanInterval, and returns that wait.
func (r *clockedReplica) settle() clockedWait {
	r.t.Helper()
	return r.settleFrom(r.nextWait())
}

// settleFrom settles from the wait w the run loop is in.
func (r *clockedReplica) settleFrom(w clockedWait) clockedWait {
	r.t.Helper()
	for range 20 {
		if w.d > r.opts.RescanInterval {
			return w
		}
		r.pass(w, 0)
		w = r.nextWait()
	}
	r.t.Fatalf("never settled: %+v", r.Status())
	return clockedWait{}
}

func quietTree(t *testing.T) (func(Principal) Client, Folder, FolderKey, string) {
	t.Helper()
	_, client, f, k := idleFolder(t)
	dir := filepath.Join(t.TempDir(), "files")
	for i := range 60 {
		writeTreeFile(t, filepath.Join(dir, fmt.Sprintf("dir%d/sub/file%d", i%6, i)), fmt.Sprint(i))
	}
	return client, f, k, dir
}

func TestQuietDriveDoesNotScan(t *testing.T) {
	client, f, k, dir := quietTree(t)
	r := attachClocked(t, client(owner), f, k, dir)
	w := r.settle()
	scans, last, passes := r.scans.Load(), r.lastScan, 0
	r.c.take()
	for range 200 {
		if r.scans.Load() != scans {
			break
		}
		before := r.lastPass
		r.pass(w, 0)
		w = r.nextWait()
		if r.lastPass != before {
			passes++
		}
	}
	// Only the hourly safety net scans a quiet drive.
	quiet := r.lastScan.Sub(last)
	if got := r.scans.Load() - scans; got != 1 || quiet < watchedRescanInterval {
		t.Fatalf("%d scans; the first %s after the last", got, quiet)
	}
	// Its only passes are the periodic authority checks, every five minutes.
	checks := int(quiet / r.fullInterval)
	if ops := r.c.take(); passes > checks+1 || ops["get"] > checks+1 {
		t.Fatalf("in %s a quiet drive passed %d times and asked the authority %v", quiet, passes, ops)
	}
}

func TestWatchedChangeReadsItsFolder(t *testing.T) {
	client, f, k, dir := quietTree(t)
	r := attachClocked(t, client(owner), f, k, dir)
	r.settle()
	scans := r.scans.Load()
	writeTreeFile(t, filepath.Join(dir, "dir3/sub/new"), "new")
	// The watcher's event wakes one pass, which reads the folder it named,
	// uploads the file and is done with it: the commit's echo from the
	// listener asks nothing of the tree.
	w := r.settle()
	if got := r.scans.Load() - scans; got != 0 {
		t.Fatalf("one new file cost %d whole scans", got)
	}
	if i, ok := r.index["dir3/sub/new"]; !ok || i.Deleted || i.Version == 0 {
		t.Fatalf("not uploaded: %+v", r.Status())
	}
	scans = r.scans.Load()
	for range 4 {
		r.pass(w, 0)
		w = r.nextWait()
	}
	if got := r.scans.Load() - scans; got != 0 {
		t.Fatalf("after the change, %d more scans", got)
	}
}

func TestRemoteChangeReadsOnlyItsEcho(t *testing.T) {
	client, f, k, dir := quietTree(t)
	r := attachClocked(t, client(owner), f, k, dir)
	w := r.settle()
	scans := r.scans.Load()
	putRemote(t, client(owner), f, k, "dir1/remote", 0, []byte("remote"), 0600)
	// The poll returns the new version; the pass it wakes pulls without
	// scanning, and the download's own watcher event reads its folder.
	r.pass(w, 0)
	r.settle()
	b, e := os.ReadFile(filepath.Join(dir, "dir1/remote"))
	if e != nil || string(b) != "remote" {
		t.Fatalf("not pulled: %q %v", b, e)
	}
	if got := r.scans.Load() - scans; got != 0 {
		t.Fatalf("one remote change cost %d whole scans", got)
	}
}

func TestDroppedEventsAndSleepRescan(t *testing.T) {
	client, f, k, dir := quietTree(t)
	r := attachClocked(t, client(owner), f, k, dir)
	w := r.settle()
	scans := r.scans.Load()
	// FSEvents MustScanSubDirs, UserDropped or KernelDropped, or an inotify
	// overflow, reaches the replica as a change without a path.
	r.noteLocalChange(nil)
	w = r.settle()
	if got := r.scans.Load() - scans; got != 1 {
		t.Fatalf("dropped events scanned %d times", got)
	}
	// A wall clock that ran ahead of the monotonic one means the computer slept.
	r.pass(w, 10*time.Minute)
	r.settle()
	if got := r.scans.Load() - scans; got != 2 {
		t.Fatalf("waking from sleep scanned %d times", got-1)
	}
}

func TestUnvouchedTreeRescans(t *testing.T) {
	client, f, k, dir := quietTree(t)
	r := attachClocked(t, client(owner), f, k, dir)
	r.settle()
	scans := r.scans.Load()
	// As on Linux, or after the watcher failed to start.
	r.mu.Lock()
	r.local.watching = false
	r.mu.Unlock()
	r.noteLocalChange(nil)
	for range 3 {
		w := r.nextWait()
		if w.d > r.opts.RescanInterval {
			t.Fatalf("an unwatched tree waits %s", w.d)
		}
		r.pass(w, 0)
	}
	r.nextWait()
	if got := r.scans.Load() - scans; got != 4 {
		t.Fatalf("an unwatched tree scanned %d times in four passes", got)
	}
}

// runQuiet lets the replica's own deadlines, w first, go by until it has
// waited span. It returns the scans it made meanwhile and the wait after.
func (r *clockedReplica) runQuiet(w clockedWait, span time.Duration) (int64, clockedWait) {
	r.t.Helper()
	scans := r.scans.Load()
	for waited := time.Duration(0); waited < span; {
		waited += w.d
		r.pass(w, 0)
		w = r.nextWait()
	}
	return r.scans.Load() - scans, w
}

func TestRejectedNameDoesNotScan(t *testing.T) {
	client, f, k, dir := quietTree(t)
	// A name the authority can't hold stays local, rejected, until it changes.
	writeTreeFile(t, filepath.Join(dir, "dir2/why?.txt"), "why")
	r := attachClocked(t, client(owner), f, k, dir)
	w := r.settle()
	if len(r.Status().Rejected) != 1 {
		t.Fatalf("rejected: %+v", r.Status().Rejected)
	}
	if got, _ := r.runQuiet(w, watchedRescanInterval-10*time.Minute); got != 0 {
		t.Fatalf("a quiet tree holding a rejected name scanned %d times", got)
	}
}

func TestRefusedUploadRetriesByPath(t *testing.T) {
	for _, folder := range []bool{false, true} {
		t.Run(map[bool]string{false: "file", true: "folder"}[folder], func(t *testing.T) { refusedUploadRetriesByPath(t, folder) })
	}
}

// A read-only refusal parks a folder's creation as it does a file's upload.
func refusedUploadRetriesByPath(t *testing.T, folder bool) {
	_, client, f, k := idleFolder(t)
	reader := Principal{"tenant", "reader"}
	if e := client(owner).SetLimits(syncCtx, f.ID, Limits{MaxFileBytes: 1 << 20, MaxTotalBytes: 1 << 30, MaxFiles: 1000, MaxRows: 1000}); e != nil {
		t.Fatal(e)
	}
	if e := client(owner).Grant(syncCtx, f.ID, reader, Reader); e != nil {
		t.Fatal(e)
	}
	dir := filepath.Join(t.TempDir(), "files")
	if folder {
		if e := os.MkdirAll(filepath.Join(dir, "drafts"), 0o755); e != nil {
			t.Fatal(e)
		}
	} else {
		writeTreeFile(t, filepath.Join(dir, "draft.md"), "draft")
	}
	r := attachClocked(t, client(reader), f, k, dir)
	// A read-only replica keeps asking the authority, so it never settles
	// into long waits; it still scans only once.
	first := func() Rejection {
		t.Helper()
		rejected := r.Status().Rejected
		if len(rejected) != 1 {
			t.Fatalf("rejected: %+v", rejected)
		}
		return rejected[0]
	}
	got, w := r.runQuiet(r.nextWait(), r.opts.RescanInterval)
	if got != 0 {
		t.Fatalf("settling scanned %d more times", got)
	}
	before := first()
	if got, _ = r.runQuiet(w, 10*time.Minute); got != 0 {
		t.Fatalf("retrying a refused upload scanned %d times", got)
	}
	if after := first(); !after.RetryAt.After(before.RetryAt.Add(5 * time.Minute)) {
		t.Fatalf("the refused upload wasn't retried: %v then %v", before.RetryAt, after.RetryAt)
	}
}

func TestEventsOnIgnoredPathsDoNotCount(t *testing.T) {
	client, f, k, dir := quietTree(t)
	r := attachClocked(t, client(owner), f, k, dir)
	r.settle()
	events := func() uint64 { r.mu.Lock(); defer r.mu.Unlock(); return r.local.events }
	before := events()
	r.noteLocalChange([]watchedPath{{Rel: ".git/objects/ab/cdef"}, {Rel: "dir1/.git", Dir: true}, {Rel: ".DS_Store"}, {Rel: "dir1/notes.md.swp"}, {Rel: "dir2/.drivesync-tmp-x"}})
	if got := events() - before; got != 0 {
		t.Fatalf("ignored paths counted %d changes", got)
	}
	for _, p := range [][]watchedPath{nil, {{Rel: ".drivesyncignore"}}, {{Rel: "dir3/sub", Dir: true}}, {{Rel: "."}}, {{Rel: ".DS_Store"}, {Rel: "dir1/sub/file1"}}} {
		before = events()
		r.noteLocalChange(p)
		if events() != before+1 {
			t.Fatalf("%v didn't count", p)
		}
	}
}

// A retry pass that neither lands a due upload nor parks it again leaves the
// tree to a scan: the retry's time is behind it now, and no watcher event will
// come for a file that didn't change.
func TestFailedRetryRescans(t *testing.T) {
	_, client, f, k := idleFolder(t)
	small := Limits{MaxFileBytes: 1 << 10, MaxTotalBytes: 1 << 30, MaxFiles: 1000, MaxRows: 1000}
	if e := client(owner).SetLimits(syncCtx, f.ID, small); e != nil {
		t.Fatal(e)
	}
	dir := filepath.Join(t.TempDir(), "files")
	writeTreeFile(t, filepath.Join(dir, "big.md"), strings.Repeat("x", 4<<10))
	r := attachClocked(t, client(owner), f, k, dir)
	w := r.nextWait()
	if rejected := r.Status().Rejected; len(rejected) != 1 {
		t.Fatalf("rejected: %+v", rejected)
	}
	// At the retry the authority still refuses; the answer is lost on the
	// way back as a busy reservation, and the quota is raised meanwhile.
	r.c.on("reserve", func() error {
		small.MaxFileBytes = 1 << 20
		if e := client(owner).SetLimits(syncCtx, f.ID, small); e != nil {
			t.Error(e)
		}
		return ErrBusy
	})
	_, _ = r.runQuiet(w, 5*time.Minute)
	r.syncMu.Lock()
	_, landed := r.index["big.md"]
	r.syncMu.Unlock()
	if !landed || len(r.Status().Rejected) != 0 {
		t.Fatalf("the upload was lost after a failed retry: rejected %+v", r.Status().Rejected)
	}
	if r.c.take()["reserve"] < 2 {
		t.Fatal("the retry never reached the authority")
	}
}

// A placeholder whose remote content failed authentication stays quarantined
// until Retry. Moving it fails again on every scan, which no retry pass or
// later scan can fix, so it doesn't keep the tree unsettled.
func TestQuarantinedMoveDoesNotScan(t *testing.T) {
	_, client, f, k := idleFolder(t)
	putRemote(t, client(owner), f, k, "file", 0, []byte("remote"), 0600)
	dir := filepath.Join(t.TempDir(), "files")
	if e := os.MkdirAll(dir, 0o755); e != nil {
		t.Fatal(e)
	}
	r := attachClocked(t, client(owner), f, k, dir, Options{OnDemand: true})
	r.settle()
	r.syncMu.Lock()
	i, ok := r.index["file"]
	if !ok || !i.Placeholder {
		r.syncMu.Unlock()
		t.Fatalf("no placeholder: %+v", i)
	}
	row := r.contentRow(i)
	r.quarantine[row.PathID] = row
	r.syncMu.Unlock()
	visited := r.visited.Load()
	if e := os.Rename(filepath.Join(dir, "file"), filepath.Join(dir, "moved")); e != nil {
		t.Fatal(e)
	}
	// The watcher reports the move, and the pass it brings reads its folder.
	w := r.nextWait()
	if r.visited.Load() == visited {
		t.Fatal("the move wasn't scanned")
	}
	w = r.settleFrom(w)
	if got, _ := r.runQuiet(w, 20*time.Minute); got != 0 {
		t.Fatalf("a quarantined placeholder's move scanned %d times", got)
	}
}

// While storage is down, a retried upload fails and parks again until its
// next retry; that retry is on the clock, so the tree needs no walk.
func TestRetryDuringOutageDoesNotScan(t *testing.T) {
	_, client, f, k := idleFolder(t)
	small := Limits{MaxFileBytes: 1 << 10, MaxTotalBytes: 1 << 30, MaxFiles: 1000, MaxRows: 1000}
	if e := client(owner).SetLimits(syncCtx, f.ID, small); e != nil {
		t.Fatal(e)
	}
	dir := filepath.Join(t.TempDir(), "files")
	writeTreeFile(t, filepath.Join(dir, "big.md"), strings.Repeat("x", 4<<10))
	r := attachClocked(t, client(owner), f, k, dir)
	w := r.nextWait()
	small.MaxFileBytes = 1 << 20
	if e := client(owner).SetLimits(syncCtx, f.ID, small); e != nil {
		t.Fatal(e)
	}
	outage := errors.New("storage unavailable")
	var fail func() error
	fail = func() error { r.c.on("upload", fail); return outage }
	r.c.on("upload", fail)
	got, _ := r.runQuiet(w, 10*time.Minute)
	if got != 0 {
		t.Fatalf("retrying through an outage scanned %d times", got)
	}
	if ops := r.c.take(); ops["upload"] < 5 {
		t.Fatalf("the upload wasn't retried each minute: %v", ops)
	}
	if rejected := r.Status().Rejected; len(rejected) != 1 || !strings.Contains(rejected[0].Reason, "storage unavailable") {
		t.Fatalf("rejected: %+v", rejected)
	}
}

// An event may already be queued when startup or a timer starts a pass.
// Once that pass takes the event, its wake would walk an unvouched tree
// all over again. A change during the pass still needs its own wake.
func TestBackgroundScanTakesQueuedWake(t *testing.T) {
	s, _ := testServer(t)
	c := &watchedClient{Client: s.Client(owner), ops: map[string]int{}, hooks: map[string]func() error{}}
	f, k := folderFor(t, c, Limits{})
	r := replicaFor(t, c, f, k, "polling", true)
	r.watchFailed()
	if e := r.syncPass(syncCtx, true); e != nil {
		t.Fatal(e)
	}
	select {
	case <-r.changed:
		t.Fatal("watcher failure already scanned but still queued another walk")
	default:
	}
	writeLocal(t, r, "first", "a")
	c.on("commit", func() error {
		writeLocal(t, r, "second", "b")
		r.noteLocalChange(nil)
		return nil
	})
	if e := r.syncPass(syncCtx, true); e != nil {
		t.Fatal(e)
	}
	select {
	case <-r.changed:
	default:
		t.Fatal("lost the wake for a change after the scan")
	}
}
