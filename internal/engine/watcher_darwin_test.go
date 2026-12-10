//go:build darwin

package engine

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// FSEvents names resolved paths (/private/var for /var); the watcher reports
// them relative to the root as given, so the replica can filter ignored ones.
func TestFSEventsNameRelativePaths(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "root")
	if e := os.MkdirAll(filepath.Join(dir, ".git"), 0700); e != nil {
		t.Fatal(e)
	}
	got := make(chan []watchedPath, 64)
	ctx, cancel := context.WithCancel(syncCtx)
	defer cancel()
	stop, _, e := watchDirectory(ctx, dir, func(p []watchedPath) { got <- p })
	if e != nil {
		t.Fatal(e)
	}
	defer stop()
	writeTreeFile(t, filepath.Join(dir, ".git", "index"), "x")
	writeTreeFile(t, filepath.Join(dir, "sub", "file"), "y")
	want := map[string]bool{".git/index": false, "sub/file": false, "sub": true}
	seen := map[string]bool{}
	deadline := time.After(10 * time.Second)
	for len(seen) < len(want) {
		select {
		case paths := <-got:
			if paths == nil {
				t.Fatal("a plain write reported unknown paths")
			}
			for _, p := range paths {
				if dir, ok := want[p.Rel]; ok {
					if p.Dir != dir {
						t.Fatalf("%s: dir %v", p.Rel, p.Dir)
					}
					seen[p.Rel] = true
				}
			}
		case <-deadline:
			t.Fatalf("saw only %v", seen)
		}
	}
}
