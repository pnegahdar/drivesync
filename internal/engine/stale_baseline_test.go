package engine

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// A replica that was stopped for a week reattaches with its old index while
// its files and the folder both moved on, mostly to the same bytes (another
// computer mirrored this one). Same-content changes on both sides are in
// sync, with no conflict copies. Its own changes
// still upload. A file the other side changed again after the mirror keeps
// the folder's version, with this replica's older bytes in a conflict copy.
func TestStaleReplicaReattachesOverMatchingChanges(t *testing.T) {
	s, _ := testServer(t)
	c := s.Client(owner)
	f, k := folderFor(t, c, Limits{})
	dirA, stateA := filepath.Join(t.TempDir(), "a"), filepath.Join(t.TempDir(), "state-a")
	opts := Options{Name: "a", Manual: true, StateDir: stateA, RescanInterval: time.Hour, RetryInterval: 10 * time.Millisecond}
	a, e := Attach(syncCtx, c, f.ID, k, dirA, opts)
	if e != nil {
		t.Fatal(e)
	}
	for _, p := range []string{"brief.md", "tracker.md", "gone.md", "kept.md"} {
		writeLocal(t, a, p, p+" v1")
	}
	b := tempReplica(t, c, f, k, filepath.Join(t.TempDir(), "b"), "b")
	syncTree(t, a, b)
	if e = a.Close(); e != nil {
		t.Fatal(e)
	}

	// While a is stopped its files change; the other computer mirrors them.
	edits := map[string]string{"brief.md": "brief v2", "tracker.md": "tracker v2", "new/memory.md": "memory"}
	for p, content := range edits {
		writeTreeFile(t, filepath.Join(dirA, filepath.FromSlash(p)), content)
		writeLocal(t, b, p, content)
	}
	if e = os.Remove(filepath.Join(dirA, "gone.md")); e != nil {
		t.Fatal(e)
	}
	if e = os.Remove(filepath.Join(b.dir, "gone.md")); e != nil {
		t.Fatal(e)
	}
	syncTree(t, b)
	// Then the other side moves on alone, and so does a.
	writeLocal(t, b, "brief.md", "brief v3")
	syncTree(t, b)
	writeTreeFile(t, filepath.Join(dirA, "lss-only.md"), "only on a")

	opts.Moved = true
	a, e = Attach(syncCtx, c, f.ID, k, dirA, opts)
	if e != nil {
		t.Fatal(e)
	}
	defer a.Close()
	syncTree(t, a, b)
	// Only brief.md really diverged: a's copy is older than the folder's, so
	// the folder keeps its version and a's is kept beside it.
	conflicts := a.Status().Conflicts
	if len(conflicts) != 1 || len(b.Status().Conflicts) != 0 {
		t.Fatalf("conflicts on a %v, on b %v", conflicts, b.Status().Conflicts)
	}
	want := map[string]string{"brief.md": "brief v3", "tracker.md": "tracker v2", "new/memory.md": "memory", "kept.md": "kept.md v1", "lss-only.md": "only on a", filepath.ToSlash(conflicts[0]): "brief v2"}
	for name, r := range map[string]*Replica{"a": a, "b": b} {
		got := filesOn(t, r)
		if len(got) != len(want) {
			t.Fatalf("%s has %v, want %v", name, got, want)
		}
		for p, content := range want {
			if got[p] != content {
				t.Fatalf("%s %s = %q, want %q (all: %v)", name, p, got[p], content, got)
			}
		}
	}
}
