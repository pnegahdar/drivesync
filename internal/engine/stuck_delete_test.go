package engine

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// renumberIndexDevices rewrites every saved entry's st_dev, as if the
// replica's volume mounted with another device number since it saved them.
func renumberIndexDevices(t *testing.T, state string) {
	t.Helper()
	db, e := sql.Open("sqlite", filepath.Join(state, "index.sqlite"))
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	rows, e := db.Query("SELECT dir,name,data FROM entries")
	if e != nil {
		t.Fatal(e)
	}
	type saved struct {
		dir  int64
		name string
		data []byte
	}
	var all []saved
	for rows.Next() {
		var s saved
		if e = rows.Scan(&s.dir, &s.name, &s.data); e != nil {
			t.Fatal(e)
		}
		all = append(all, s)
	}
	rows.Close()
	changed := 0
	for _, s := range all {
		v, e := decodeIndexEntry("x", s.data)
		if e != nil {
			t.Fatal(e)
		}
		if v.Dev == 0 {
			continue
		}
		v.Dev += 2
		b, e := encodeIndexEntry(v)
		if e != nil {
			t.Fatal(e)
		}
		if _, e = db.Exec("UPDATE entries SET data=? WHERE dir=? AND name=?", b, s.dir, s.name); e != nil {
			t.Fatal(e)
		}
		changed++
	}
	if changed == 0 {
		t.Fatal("no saved device numbers to renumber")
	}
}

func pendingCount(t *testing.T, r *Replica) int {
	t.Helper()
	var n int
	if e := r.db.QueryRow("SELECT count(*) FROM pending").Scan(&n); e != nil {
		t.Fatal(e)
	}
	return n
}

func lazyAt(t *testing.T, c Client, f Folder, k FolderKey, d string) *Replica {
	t.Helper()
	r, e := Attach(syncCtx, c, f.ID, k, filepath.Join(d, "files"), Options{Name: "lazy", Manual: true, OnDemand: true, StateDir: filepath.Join(d, "state")})
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { r.Close() })
	return r
}

func gone(t *testing.T, r *Replica, p string) bool {
	t.Helper()
	_, e := os.Lstat(filepath.Join(r.dir, filepath.FromSlash(p)))
	return errors.Is(e, os.ErrNotExist)
}

// A volume's st_dev can change between mounts (macOS numbers volumes in
// attach order). Placeholders saved under the old number stayed in the index
// as foreign copies: every rescan skipped them, the mass-removal guard counted
// them gone, and each remote delete of one failed and retried forever, so the
// replica never became current.
func TestRenumberedVolumeKeepsPlaceholdersAndAppliesRemoteDeletes(t *testing.T) {
	s, _ := testServer(t)
	c := s.Client(owner)
	f, k := folderFor(t, c, Limits{})
	peer := tempReplica(t, c, f, k, filepath.Join(t.TempDir(), "peer"), "peer")
	for _, p := range []string{"old/x.md", "old/y.md", "old/deep/z.md", "keep1.md", "keep2.md", "keep3.md", "keep4.md", "keep5.md", "keep6.md", "keep7.md", "edit.md"} {
		writeLocal(t, peer, p, "peer "+p)
	}
	syncTree(t, peer)
	d := t.TempDir()
	a := lazyAt(t, c, f, k, d)
	if e := a.Sync(syncCtx); e != nil {
		t.Fatal(e)
	}
	assertPlaceholder(t, a, "old/x.md")
	fetchOK(t, a, "edit.md")
	a.Close()
	renumberIndexDevices(t, filepath.Join(d, "state"))

	a = lazyAt(t, c, f, k, d)
	if e := a.Sync(syncCtx); e != nil {
		t.Fatalf("renumbered volume: %v", e)
	}
	if st := a.Status(); len(st.Skipped) != 0 || len(st.Errors) != 0 {
		t.Fatalf("placeholders on a renumbered volume read as foreign: skipped=%q errors=%q", st.Skipped, st.Errors)
	}
	// Placeholders saved under the old number still fetch and move.
	fetchOK(t, a, "keep2.md")
	if e := os.Rename(filepath.Join(a.dir, "keep3.md"), filepath.Join(a.dir, "moved.md")); e != nil {
		t.Fatal(e)
	}
	if e := a.Sync(syncCtx); e != nil {
		t.Fatal(e)
	}
	if remote := remoteFiles(t, c, f, k); remote["moved.md"] != "peer keep3.md" || remote["keep3.md"] != "" {
		t.Fatalf("placeholder move after a renumber: moved=%q old=%q", remote["moved.md"], remote["keep3.md"])
	}

	// The peer removes a tree while this replica edits a downloaded file the
	// peer also removes: the edit survives, the placeholders go.
	writeLocal(t, a, "edit.md", "local edit")
	if e := os.RemoveAll(filepath.Join(peer.dir, "old")); e != nil {
		t.Fatal(e)
	}
	if e := os.Remove(filepath.Join(peer.dir, "edit.md")); e != nil {
		t.Fatal(e)
	}
	syncTree(t, peer)
	if e := a.Sync(syncCtx); e != nil {
		t.Fatal(e)
	}
	for _, p := range []string{"old/x.md", "old/y.md", "old/deep/z.md", "old/deep", "old"} {
		if !gone(t, a, p) {
			t.Fatalf("remote delete of %s not applied; pending=%d errors=%q", p, pendingCount(t, a), a.Status().Errors)
		}
	}
	if n := pendingCount(t, a); n != 0 || len(a.retryRows) != 0 {
		t.Fatalf("remote rows still pending after the deletes applied: table=%d memory=%d", n, len(a.retryRows))
	}
	assertPlaceholder(t, a, "keep1.md")
	syncTree(t, a, peer)
	found := false
	for _, content := range filesOn(t, peer) {
		found = found || content == "local edit"
	}
	if !found {
		t.Fatalf("local edit racing a remote delete was lost: %v", filesOn(t, peer))
	}
}

// refusingClient fails Changes while refuse is set, like an authority that
// turns the replica away for a while.
type refusingClient struct {
	Client
	refuse bool
}

func (c *refusingClient) Changes(ctx context.Context, id string, v uint64) (Delta, error) {
	if c.refuse {
		return Delta{}, ErrDenied
	}
	return c.Client.Changes(ctx, id, v)
}

// A remote delete that cannot apply retries with a growing wait, shows why in
// Status.Errors even after a successful pass, keeps its schedule across a
// restart and a refused pull, and completes once its obstacle is gone. Its
// directory waits the same way instead of retrying silently on every pass.
func TestFailingRemoteDeleteBacksOffSurvivesRestartAndCompletes(t *testing.T) {
	s, _ := testServer(t)
	base := s.Client(owner)
	c := &refusingClient{Client: base}
	f, k := folderFor(t, base, Limits{})
	peer := tempReplica(t, base, f, k, filepath.Join(t.TempDir(), "peer"), "peer")
	for _, p := range []string{"dir/stuck.md", "dir/ok.md", "k1.md", "k2.md", "k3.md", "k4.md", "k5.md", "k6.md"} {
		writeLocal(t, peer, p, "peer "+p)
	}
	syncTree(t, peer)
	d := t.TempDir()
	a := lazyAt(t, c, f, k, d)
	clock := time.Now()
	a.now = func() time.Time { return clock }
	if e := a.Sync(syncCtx); e != nil {
		t.Fatal(e)
	}
	// A copy of a placeholder, a different empty 0000 file, takes its place.
	// It exists before the original goes: ext4 gives a new file the inode a
	// removed one just freed, and then nothing tells the two apart.
	stuck := filepath.Join(a.dir, "dir", "stuck.md")
	elsewhere := filepath.Join(d, "copy.md")
	if e := os.WriteFile(elsewhere, nil, 0); e != nil {
		t.Fatal(e)
	}
	if e := os.Rename(elsewhere, stuck); e != nil {
		t.Fatal(e)
	}
	if e := os.RemoveAll(filepath.Join(peer.dir, "dir")); e != nil {
		t.Fatal(e)
	}
	syncTree(t, peer)
	stuckID, _ := PathID(k, f.ID, "dir/stuck.md")
	dirID, _ := PathID(k, f.ID, "dir")
	if _, ok := a.index["dir"]; !ok {
		t.Fatal("test needs a tracked directory row")
	}

	if e := a.Sync(syncCtx); e == nil || !strings.Contains(e.Error(), "copied from elsewhere") {
		t.Fatalf("first failing pass: %v", e)
	}
	if !gone(t, a, "dir/ok.md") {
		t.Fatal("the delete that could apply did not")
	}
	check := func(pid string, failures int, wait time.Duration) {
		t.Helper()
		n := a.retryNotes[pid]
		if _, ok := a.retryRows[pid]; !ok || n.Failures != failures {
			t.Fatalf("%s: failures %d, want %d (row kept %v)", pid[:8], n.Failures, failures, ok)
		}
		at := a.retryAt[pid]
		if wait == 0 && !at.IsZero() || wait > 0 && !at.Equal(clock.Add(wait)) {
			t.Fatalf("%s: next try %v, want now+%v", pid[:8], at.Sub(clock), wait)
		}
	}
	check(stuckID, 1, time.Minute)
	check(dirID, 1, 0)

	// The directory waits once more, then backs off; it never blocks silently.
	if e := a.Sync(syncCtx); e != nil {
		t.Fatal(e)
	}
	check(stuckID, 1, time.Minute)
	check(dirID, 2, time.Minute)
	errs := strings.Join(a.Status().Errors, "\n")
	if !strings.Contains(errs, "remote delete of dir/stuck.md not applied after 1 tries: placeholder copied from elsewhere") || !strings.Contains(errs, "remote delete of dir not applied after 2 tries: directory delete waits for tracked children") {
		t.Fatalf("a successful pass hides the waiting deletes: %q", errs)
	}
	// Between tries the waiting rows don't keep the replica asking.
	a.remote = remoteState{ok: true, answered: a.wallNow(), version: a.version}
	if !a.current() {
		t.Fatal("waiting rows keep the replica from being current between tries")
	}

	clock = clock.Add(time.Minute)
	_ = a.Sync(syncCtx)
	check(stuckID, 2, 2*time.Minute)
	check(dirID, 3, 2*time.Minute)

	// Restart midway: the schedule and its reasons come back from disk.
	a.Close()
	a = lazyAt(t, c, f, k, d)
	a.now = func() time.Time { return clock }
	check(stuckID, 2, 2*time.Minute)
	check(dirID, 3, 2*time.Minute)

	// A refused pull leaves the waiting rows as they were.
	clock = clock.Add(2 * time.Minute)
	before, beforeDir := a.retryAt[stuckID], a.retryAt[dirID]
	c.refuse = true
	if e := a.Sync(syncCtx); !errors.Is(e, ErrDenied) {
		t.Fatalf("refused pull: %v", e)
	}
	c.refuse = false
	if a.retryNotes[stuckID].Failures != 2 || a.retryNotes[dirID].Failures != 3 || !a.retryAt[stuckID].Equal(before) || !a.retryAt[dirID].Equal(beforeDir) {
		t.Fatalf("a refused pull changed the waiting rows: %+v %+v", a.retryNotes[stuckID], a.retryNotes[dirID])
	}
	if n := pendingCount(t, a); n != 2 {
		t.Fatalf("pending rows after a refused pull: %d", n)
	}

	_ = a.Sync(syncCtx)
	check(stuckID, 3, 4*time.Minute)

	// The obstacle goes: the next due try completes the file, and its
	// directory follows in the same pass even though its own wait is longer.
	if e := os.Remove(stuck); e != nil {
		t.Fatal(e)
	}
	clock = clock.Add(4 * time.Minute)
	a.retryAt[dirID] = clock.Add(time.Hour)
	if e := a.Sync(syncCtx); e != nil {
		t.Fatal(e)
	}
	if !gone(t, a, "dir") || len(a.retryRows) != 0 || pendingCount(t, a) != 0 || len(a.Status().Errors) != 0 {
		t.Fatalf("deletes did not complete: dir gone=%v rows=%d pending=%d errors=%q", gone(t, a, "dir"), len(a.retryRows), pendingCount(t, a), a.Status().Errors)
	}
}

// A directory deleted remotely while this replica tracks a live child it
// committed meanwhile waits a few passes for the child's own row, then keeps
// the child and stops tracking the directory instead of waiting forever.
func TestDirectoryDeleteWithLiveChildStopsWaiting(t *testing.T) {
	s, _ := testServer(t)
	c := s.Client(owner)
	f, k := folderFor(t, c, Limits{})
	a := tempReplica(t, c, f, k, filepath.Join(t.TempDir(), "a"), "a")
	clock := time.Now()
	a.now = func() time.Time { return clock }
	for _, p := range []string{"D/x.md", "k1.md", "k2.md", "k3.md", "k4.md", "k5.md"} {
		writeLocal(t, a, p, "a "+p)
	}
	syncTree(t, a)
	xv, dv := remoteVersion(t, c, f, k, "D/x.md"), remoteVersion(t, c, f, k, "D")
	writeLocal(t, a, "D/new.md", "added here")
	syncTree(t, a)
	// A peer that never saw D/new.md removes the tree.
	xID, _ := PathID(k, f.ID, "D/x.md")
	dID, _ := PathID(k, f.ID, "D")
	if _, e := c.Commit(syncCtx, f.ID, []Mutation{{PathID: xID, BaseVersion: xv, Deleted: true}, {PathID: dID, BaseVersion: dv, Deleted: true}}); e != nil {
		t.Fatal(e)
	}
	for pass := 0; pass < 20 && len(a.retryRows) > 0 || pass == 0; pass++ {
		if e := a.Sync(syncCtx); e != nil {
			t.Fatal(e)
		}
		clock = clock.Add(maxRetryDelay)
	}
	if len(a.retryRows) != 0 || len(a.Status().Errors) != 0 {
		t.Fatalf("directory delete still waiting: rows=%d errors=%q", len(a.retryRows), a.Status().Errors)
	}
	if got := filesOn(t, a); got["D/new.md"] != "added here" || got["D/x.md"] != "" {
		t.Fatalf("local tree: %v", got)
	}
	if remote := remoteFiles(t, c, f, k); remote["D/new.md"] != "added here" {
		t.Fatalf("remote tree: %v", remote)
	}
}

// The one-pass wait for a possible move is planned: it neither counts as a
// failure nor schedules a backoff.
func TestMissingCopyWaitIsNoFailure(t *testing.T) {
	s, _ := testServer(t)
	c := s.Client(owner)
	f, k := folderFor(t, c, Limits{})
	a := tempReplica(t, c, f, k, filepath.Join(t.TempDir(), "a"), "a")
	row := Row{FolderID: f.ID, PathID: "p", Version: 3, Metadata: []byte{1}}
	a.retryNotes["p"] = retryNote{Version: 3, Failures: 5, Reason: "earlier"}
	a.retryLater(row, errMissingDeferred)
	if n := a.retryNotes["p"]; n.Failures != 5 || !a.retryAt["p"].IsZero() {
		t.Fatalf("planned wait counted: %+v next=%v", n, a.retryAt["p"])
	}
	a.generation++
	a.retryLater(row, errors.New("disk said no"))
	if n := a.retryNotes["p"]; n.Failures != 6 || !a.retryAt["p"].After(a.now()) {
		t.Fatalf("real failure: %+v next in %v", n, a.retryAt["p"].Sub(a.now()))
	}
}
