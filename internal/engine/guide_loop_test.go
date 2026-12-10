package engine

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Production, Dec 2026: on-demand drives holding remote deletes stuck in retry
// replaced their guide on every pass. The rewrite woke the replica's own
// watcher, and the stuck rows made each woken pass ask the authority: get and
// two changes several times a second on an idle drive, without end. The same
// loop ran when the guide's name was taken by a directory, through the temp
// file a refresh created before its rename failed.

type guideLoop struct {
	t      *testing.T
	mk     func(Principal) Client
	f      Folder
	k      FolderKey
	src    *Replica
	files  string
	attach func() (*Replica, *watchedClient)
}

func newGuideLoop(t *testing.T) *guideLoop {
	if testing.Short() {
		t.Skip("native watcher, seconds of idle time")
	}
	s, _ := testServer(t)
	g := &guideLoop{t: t, mk: clients(t, s, true)}
	g.f, g.k = folderFor(t, g.mk(owner), Limits{})
	g.src = tempReplica(t, g.mk(owner), g.f, g.k, t.TempDir(), "src")
	for _, p := range []string{"docs/a", "docs/b", "top"} {
		writeTreeFile(t, filepath.Join(g.src.dir, p), p)
	}
	syncTree(t, g.src)
	d := t.TempDir()
	g.files = filepath.Join(d, "files")
	opts := Options{Name: "r", StateDir: filepath.Join(d, "state"), OnDemand: true, GuideName: "GUIDE.md", Guide: "Fetch files to read them.", RescanInterval: time.Hour}
	g.attach = func() (*Replica, *watchedClient) {
		t.Helper()
		// Its polls never answer, so current() stays false and every pass asks.
		w := &watchedClient{Client: g.mk(owner), ops: map[string]int{}, hooks: map[string]func() error{}}
		r, e := Attach(syncCtx, w, g.f.ID, g.k, g.files, opts)
		if e != nil {
			t.Fatal(e)
		}
		t.Cleanup(func() { r.Close() })
		g.until(r, "settled", func() bool { return r.Status().Placeholders >= 3 })
		return r, w
	}
	return g
}

func (g *guideLoop) until(r *Replica, what string, ok func() bool) {
	g.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			g.t.Fatalf("never %s: %+v", what, r.Status())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// quiet wakes the replica once and checks it settles after a pass or two.
func (g *guideLoop) quiet(r *Replica, w *watchedClient, when string) {
	g.t.Helper()
	time.Sleep(time.Second)
	w.take()
	r.wake <- struct{}{}
	time.Sleep(2 * time.Second)
	if ops := w.take(); ops["get"] > 2 {
		g.t.Fatalf("%s: one wake became a loop: %v", when, ops)
	}
}

func TestStuckRemoteDeleteDoesNotRewakeOnDemandReplica(t *testing.T) {
	g := newGuideLoop(t)
	r, w := g.attach()
	// Deleting only the docs directory row, with its files live, leaves a
	// tombstone that waits on tracked children (errDirectoryPending) on every pass.
	c := g.mk(owner)
	d, e := c.Changes(syncCtx, g.f.ID, 0)
	if e != nil {
		t.Fatal(e)
	}
	pid, _ := PathID(g.k, g.f.ID, "docs")
	var base uint64
	for _, row := range d.Rows {
		if row.PathID == pid {
			base = row.Version
		}
	}
	if base == 0 {
		t.Fatal("no docs directory row")
	}
	if _, e := c.Commit(syncCtx, g.f.ID, []Mutation{{PathID: pid, BaseVersion: base, Deleted: true}}); e != nil {
		t.Fatal(e)
	}
	r.wake <- struct{}{}
	g.until(r, "held the delete", func() bool {
		r.syncMu.Lock()
		defer r.syncMu.Unlock()
		return len(r.retryRows) == 1
	})
	guide := filepath.Join(g.files, "GUIDE.md")
	before, e := os.Stat(guide)
	if e != nil {
		t.Fatal(e)
	}
	g.quiet(r, w, "stuck delete")
	if after, e := os.Stat(guide); e != nil || !os.SameFile(before, after) {
		t.Fatalf("an unchanged guide was replaced: %v", e)
	}

	// The held row is persisted and comes back after a restart.
	if e := r.Close(); e != nil {
		t.Fatal(e)
	}
	r, w = g.attach()
	r.syncMu.Lock()
	held := len(r.retryRows)
	r.syncMu.Unlock()
	if held != 1 {
		t.Fatalf("restart lost the held delete: %d rows", held)
	}
	g.quiet(r, w, "stuck delete after a restart")

	// Changes on both sides still sync, and the guide follows them.
	writeTreeFile(t, filepath.Join(g.src.dir, "docs", "c"), "c")
	syncTree(t, g.src)
	writeTreeFile(t, filepath.Join(g.files, "mine"), "mine")
	r.wake <- struct{}{}
	g.until(r, "synced both ways", func() bool {
		text, _ := os.ReadFile(guide)
		return remoteFiles(t, c, g.f, g.k)["mine"] == "mine" && r.Status().Placeholders == 4 && strings.Contains(string(text), "\ndocs/ (3 files")
	})
}

func TestGuideNameTakenByDirectoryDoesNotRewakeReplica(t *testing.T) {
	g := newGuideLoop(t)
	r, _ := g.attach()
	if e := r.Close(); e != nil {
		t.Fatal(e)
	}
	guide := filepath.Join(g.files, "GUIDE.md")
	if e := os.Remove(guide); e != nil {
		t.Fatal(e)
	}
	if e := os.Mkdir(guide, 0755); e != nil {
		t.Fatal(e)
	}
	r, w := g.attach()
	g.quiet(r, w, "guide name taken by a directory")
	if info, e := os.Lstat(guide); e != nil || !info.IsDir() {
		t.Fatalf("the person's directory was touched: %v", e)
	}
	// Remote changes still arrive.
	writeTreeFile(t, filepath.Join(g.src.dir, "later"), "later")
	syncTree(t, g.src)
	r.wake <- struct{}{}
	g.until(r, "pulled the new file", func() bool { return r.Status().Placeholders == 4 })
}
