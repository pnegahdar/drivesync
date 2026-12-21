package engine

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestRebindUploadsSettledSameSizeAdoptionConflict(t *testing.T) {
	s, _ := testServer(t)
	c := s.Client(owner)
	f, k := folderFor(t, c, Limits{})
	dir := filepath.Join(t.TempDir(), "a")
	a := tempReplica(t, c, f, k, dir, "a")
	b := tempReplica(t, c, f, k, filepath.Join(t.TempDir(), "b"), "b")
	writeLocal(t, b, "draft", "their")
	syncTree(t, b, a)
	if err := os.Remove(filepath.Join(dir, rootMarker)); err != nil {
		t.Fatal(err)
	}
	writeLocal(t, a, "draft", "local")
	if err := a.Sync(syncCtx); err == nil {
		t.Fatal("expected changed root to pause sync")
	}
	a.RetryRejected()
	defer func(v time.Duration) { scanSettle = v }(scanSettle)
	scanSettle = -time.Hour // Treat the restored file as settled on the first scan.
	syncTree(t, a, b)
	for _, r := range []*Replica{a, b} {
		files := filesOn(t, r)
		if files["draft"] != "local" {
			t.Fatalf("%s lost canonical local write: %v", r.opts.Name, files)
		}
		found := false
		for name, data := range files {
			if strings.Contains(name, "conflict from authority") && data == "their" {
				found = true
			}
		}
		if !found {
			t.Fatalf("%s missing authority conflict: %v", r.opts.Name, files)
		}
	}
}
