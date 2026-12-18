//go:build darwin

package engine

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"
	"unsafe"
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
	stop, _, e := watchDirectory(ctx, dir, func(p []watchedPath) { got <- p }, func() { t.Error("watcher exited unexpectedly") })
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

// A stream with no sources keeps returning Finished without waiting. Feed
// that result through the same goroutine, close path and cleanup as a live
// stream without changing the process-wide CoreFoundation bindings.
func TestFSEventsTerminalRunLoop(t *testing.T) {
	initMacEvents()
	if macEvents.err != nil {
		t.Fatal(macEvents.err)
	}
	for name, result := range map[string]int32{"finished": 1, "stopped": 2} {
		t.Run(name, func(t *testing.T) {
			r := &Replica{changed: make(chan struct{}, 1), now: time.Now}
			r.local.watching = true
			r.noteScan(time.Now(), true)
			calls := 0
			run := func(uintptr, float64, bool) int32 {
				calls++
				switch calls {
				case 1:
					return 3 // timeout
				case 2:
					return 4 // handled source
				case 3:
					return result
				default:
					t.Error("re-entered a terminal run loop")
					runtime.Goexit()
					return result
				}
			}
			stop := func(uintptr) { t.Error("stopped a retired run loop") }
			closeWatch, _, err := watchFSEvents(t.Context(), t.TempDir(), r.noteLocalChange, r.watchFailed, run, stop)
			if err != nil {
				t.Fatal(err)
			}
			select {
			case <-r.changed:
			case <-time.After(5 * time.Second):
				t.Fatal("no wake on watcher failure")
			}
			closed := make(chan struct{})
			go func() {
				closeWatch()
				closeWatch()
				close(closed)
			}()
			select {
			case <-closed:
			case <-time.After(5 * time.Second):
				t.Fatal("close hung after watcher exit")
			}
			if calls != 3 || r.Status().Watcher != "polling" {
				t.Fatalf("run loop calls %d, watcher %q", calls, r.Status().Watcher)
			}
			for range 2 {
				if work, _ := r.localDue(true); work != localWalk {
					t.Fatalf("dead watcher still trusted: %v", work)
				}
				r.noteScan(time.Now(), true)
			}
		})
	}
}

func TestFSEventsMetadataKeepsPath(t *testing.T) {
	name := []byte("/root/sub/file\x00")
	names := []*byte{&name[0]}
	read := func(flags uint32) []watchedPath {
		return fsEventPaths([]string{"/root"}, 1, unsafe.Pointer(&names[0]), unsafe.Pointer(&flags))
	}
	for _, flag := range []uint32{0x400, 0x2000, 0x4000, 0x8000} { // inode, Finder info, owner, xattr
		paths := read(flag | 0x10000)
		if len(paths) != 1 || paths[0] != (watchedPath{Rel: "sub/file"}) {
			t.Fatalf("metadata flag %#x: %v", flag, paths)
		}
	}
	for _, flag := range []uint32{1, 2, 4, 8, 32, 64, 128} {
		if paths := read(flag | 0x2000); paths != nil {
			t.Fatalf("loss or root flag %#x kept paths %v", flag, paths)
		}
	}
}
