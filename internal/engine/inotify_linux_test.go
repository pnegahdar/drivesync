//go:build linux

package engine

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/fsnotify/fsnotify"
)

func restoreWatchSeams(t *testing.T) {
	t.Helper()
	origAdd, origWalk, origCompile, origCreated := watchAdd, watchWalk, watchCompile, watchCreated
	t.Cleanup(func() {
		watchAdd = origAdd
		watchWalk = origWalk
		watchCompile = origCompile
		watchCreated = origCreated
	})
}

func waitWatchedPath(t *testing.T, got <-chan []watchedPath, want watchedPath) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case paths := <-got:
			if paths == nil {
				t.Fatalf("expected path-scoped event %+v, got nil (whole-tree)", want)
			}
			if slices.Contains(paths, want) {
				return
			}
		case <-deadline:
			t.Fatalf("timed out waiting for %+v", want)
		}
	}
}

// watchDirectory adds an inotify watch for every directory under the root,
// skipping ignored trees (node_modules, .git, build output), cross-device
// mounts and foreign attachments. Watches count against the per-user
// fs.inotify.max_user_watches shared with IDEs and build tools.
func TestInotifyWatchesIgnoredTrees(t *testing.T) {
	s, _ := testServer(t)
	c := s.Client(owner)
	f, k := folderFor(t, c, Limits{})
	dir := filepath.Join(t.TempDir(), "a")
	for i := 0; i < 300; i++ {
		writeTreeFile(t, filepath.Join(dir, "node_modules", fmt.Sprint("pkg", i), "index.js"), "x")
	}
	writeTreeFile(t, filepath.Join(dir, ".drivesyncignore"), "node_modules/\n")
	writeTreeFile(t, filepath.Join(dir, "src", "main.go"), "package main")
	r, e := Attach(syncCtx, c, f.ID, k, dir, Options{Name: "a", StateDir: filepath.Join(t.TempDir(), "state"), RescanInterval: time.Hour})
	if e != nil {
		t.Fatal(e)
	}
	defer r.Close()
	time.Sleep(200 * time.Millisecond)
	watches := 0
	fds, _ := os.ReadDir("/proc/self/fd")
	for _, fd := range fds {
		if target, _ := os.Readlink("/proc/self/fd/" + fd.Name()); target == "anon_inode:inotify" {
			b, _ := os.ReadFile("/proc/self/fdinfo/" + fd.Name())
			watches += strings.Count(string(b), "inotify wd:")
		}
	}
	if watches > 10 {
		t.Fatalf("%d inotify watches for a root with 2 synced directories (300 ignored)", watches)
	}
}

func TestLinuxWatcherCreateFileNoWalk(t *testing.T) {
	restoreWatchSeams(t)

	dir := filepath.Join(t.TempDir(), "root")
	writeTreeFile(t, filepath.Join(dir, ".drivesyncignore"), "ignored_dir/\n")
	if e := os.MkdirAll(filepath.Join(dir, "sub"), 0700); e != nil {
		t.Fatal(e)
	}

	var walks, compiles atomic.Int64
	var raw *fsnotify.Watcher
	watchWalk = func(root string, fn fs.WalkDirFunc) error {
		walks.Add(1)
		return filepath.WalkDir(root, fn)
	}
	watchCompile = func(d string) *ignoreRules {
		compiles.Add(1)
		return defaultWatchCompile(d)
	}
	watchCreated = func(w *fsnotify.Watcher) { raw = w }

	got := make(chan []watchedPath, 128)
	ctx, cancel := context.WithCancel(syncCtx)
	t.Cleanup(cancel)
	stop, kind, e := watchDirectory(ctx, dir, func(p []watchedPath) { got <- p }, func() { t.Error("unexpected watcher failure") })
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(stop)
	if kind != "inotify" {
		t.Fatalf("watcher kind %q", kind)
	}
	if walks.Load() != 1 || compiles.Load() != 1 {
		t.Fatalf("startup walks=%d compiles=%d, want 1 and 1", walks.Load(), compiles.Load())
	}

	walks.Store(0)
	compiles.Store(0)

	// File create, write, chmod, rename, and delete must not walk or re-read .drivesyncignore.
	if e := os.WriteFile(filepath.Join(dir, "root.txt"), []byte("a"), 0600); e != nil {
		t.Fatal(e)
	}
	waitWatchedPath(t, got, watchedPath{Rel: "root.txt", Dir: false})

	nested := filepath.Join(dir, "sub", "nested.txt")
	if e := os.WriteFile(nested, []byte("b"), 0600); e != nil {
		t.Fatal(e)
	}
	waitWatchedPath(t, got, watchedPath{Rel: "sub/nested.txt", Dir: false})

	if e := os.Chmod(nested, 0644); e != nil {
		t.Fatal(e)
	}
	waitWatchedPath(t, got, watchedPath{Rel: "sub/nested.txt", Dir: false})

	moved := filepath.Join(dir, "sub", "moved.txt")
	if e := os.Rename(nested, moved); e != nil {
		t.Fatal(e)
	}
	waitWatchedPath(t, got, watchedPath{Rel: "sub/moved.txt", Dir: false})

	if e := os.Remove(filepath.Join(dir, "root.txt")); e != nil {
		t.Fatal(e)
	}
	waitWatchedPath(t, got, watchedPath{Rel: "root.txt", Dir: false})

	if walks.Load() != 0 || compiles.Load() != 0 {
		t.Fatalf("file events triggered walks=%d compiles=%d, want 0 and 0", walks.Load(), compiles.Load())
	}

	// Creating an ignored directory skips walking and watching it.
	if e := os.MkdirAll(filepath.Join(dir, "ignored_dir"), 0700); e != nil {
		t.Fatal(e)
	}
	waitWatchedPath(t, got, watchedPath{Rel: "ignored_dir", Dir: true})
	if walks.Load() != 0 || slices.Contains(raw.WatchList(), filepath.Join(dir, "ignored_dir")) {
		t.Fatalf("ignored directory walked (%d) or watched (%v)", walks.Load(), raw.WatchList())
	}

	// Creating a real directory walks once using cached patterns, without re-reading .drivesyncignore.
	if e := os.Mkdir(filepath.Join(dir, "fresh"), 0700); e != nil {
		t.Fatal(e)
	}
	waitWatchedPath(t, got, watchedPath{Rel: "fresh", Dir: true})
	if walks.Load() != 1 || compiles.Load() != 0 {
		t.Fatalf("directory create walks=%d compiles=%d, want 1 and 0", walks.Load(), compiles.Load())
	}
	if e := os.WriteFile(filepath.Join(dir, "fresh", "inside.txt"), []byte("c"), 0600); e != nil {
		t.Fatal(e)
	}
	waitWatchedPath(t, got, watchedPath{Rel: "fresh/inside.txt", Dir: false})

	// Updating <root>/.drivesyncignore restores watches for previously ignored directories.
	walks.Store(0)
	staged := filepath.Join(t.TempDir(), "next-ignore")
	if e := os.WriteFile(staged, []byte("newly_ignored/\n"), 0600); e != nil {
		t.Fatal(e)
	}
	if e := os.Rename(staged, filepath.Join(dir, ".drivesyncignore")); e != nil {
		t.Fatal(e)
	}
	waitWatchedPath(t, got, watchedPath{Rel: ".drivesyncignore", Dir: false})
	if compiles.Load() == 0 || walks.Load() == 0 {
		t.Fatalf(".drivesyncignore update compiles=%d walks=%d, want both >=1", compiles.Load(), walks.Load())
	}
	writeTreeFile(t, filepath.Join(dir, "ignored_dir", "visible.txt"), "visible")
	waitWatchedPath(t, got, watchedPath{Rel: "ignored_dir/visible.txt"})
	if e := os.Mkdir(filepath.Join(dir, "newly_ignored"), 0700); e != nil {
		t.Fatal(e)
	}
	waitWatchedPath(t, got, watchedPath{Rel: "newly_ignored", Dir: true})
	if slices.Contains(raw.WatchList(), filepath.Join(dir, "newly_ignored")) {
		t.Fatalf("recompiled ignore rules did not skip newly_ignored: %v", raw.WatchList())
	}

	// Queue overflow reports nil so the replica performs a whole-tree scan.
	raw.Errors <- fsnotify.ErrEventOverflow
	deadline := time.After(5 * time.Second)
	for {
		select {
		case paths := <-got:
			if paths == nil {
				return
			}
		case <-deadline:
			t.Fatal("timed out waiting for nil overflow notification")
		}
	}
}

func TestLinuxWatcherENOSPC(t *testing.T) {
	const wantMsg = "inotify watch limit reached (fs.inotify.max_user_watches)"

	t.Run("on attach", func(t *testing.T) {
		restoreWatchSeams(t)
		var adds atomic.Int64
		watchAdd = func(w *fsnotify.Watcher, p string) error {
			if adds.Add(1) > 1 {
				return syscall.ENOSPC
			}
			return w.Add(p)
		}

		s, _ := testServer(t)
		c := s.Client(owner)
		f, k := folderFor(t, c, Limits{})
		dir := filepath.Join(t.TempDir(), "a")
		writeTreeFile(t, filepath.Join(dir, "sub1", "one.txt"), "1")
		writeTreeFile(t, filepath.Join(dir, "sub2", "two.txt"), "2")

		r, e := Attach(syncCtx, c, f.ID, k, dir, Options{
			Name:           "a",
			StateDir:       filepath.Join(t.TempDir(), "state"),
			Debounce:       20 * time.Millisecond,
			RescanInterval: 60 * time.Millisecond,
		})
		if e != nil {
			t.Fatal(e)
		}
		t.Cleanup(func() { _ = r.Close() })

		st := r.Status()
		if st.Watcher != "polling" {
			t.Fatalf("watcher = %q, want polling", st.Watcher)
		}
		if !slices.Contains(st.Errors, wantMsg) {
			t.Fatalf("errors = %v, want %q", st.Errors, wantMsg)
		}

		// Polling fallback keeps syncing new edits.
		writeTreeFile(t, filepath.Join(dir, "sub2", "after.txt"), "polled")
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if remoteFiles(t, c, f, k)["sub2/after.txt"] == "polled" {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatalf("polling fallback did not sync new file: %+v", r.Status())
	})

	t.Run("on runtime mkdir EMFILE", func(t *testing.T) {
		restoreWatchSeams(t)
		var failNext atomic.Bool
		watchAdd = func(w *fsnotify.Watcher, p string) error {
			if failNext.Load() {
				return syscall.EMFILE
			}
			return w.Add(p)
		}

		s, _ := testServer(t)
		c := s.Client(owner)
		f, k := folderFor(t, c, Limits{})
		dir := filepath.Join(t.TempDir(), "a")
		writeTreeFile(t, filepath.Join(dir, "seed.txt"), "seed")

		r, e := Attach(syncCtx, c, f.ID, k, dir, Options{
			Name:           "a",
			StateDir:       filepath.Join(t.TempDir(), "state"),
			Debounce:       20 * time.Millisecond,
			RescanInterval: 60 * time.Millisecond,
		})
		if e != nil {
			t.Fatal(e)
		}
		t.Cleanup(func() { _ = r.Close() })

		if st := r.Status(); st.Watcher != "inotify" {
			t.Fatalf("initial watcher = %q, want inotify", st.Watcher)
		}

		failNext.Store(true)
		if e := os.Mkdir(filepath.Join(dir, "boom"), 0700); e != nil {
			t.Fatal(e)
		}

		deadline := time.Now().Add(5 * time.Second)
		for {
			st := r.Status()
			if st.Watcher == "polling" && slices.Contains(st.Errors, wantMsg) {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("did not switch to polling with message: %+v", st)
			}
			time.Sleep(15 * time.Millisecond)
		}
		// The reason outlives successful passes for as long as the root is polled.
		if e := r.Sync(syncCtx); e != nil {
			t.Fatal(e)
		}
		if st := r.Status(); st.Watcher != "polling" || !slices.Contains(st.Errors, wantMsg) {
			t.Fatalf("a successful pass hides why the root is polled: %+v", st)
		}

		writeTreeFile(t, filepath.Join(dir, "boom", "after.txt"), "recovered")
		deadline = time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if remoteFiles(t, c, f, k)["boom/after.txt"] == "recovered" {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatalf("polling fallback did not sync file after runtime EMFILE: %+v", r.Status())
	})
}

func TestLinuxWatcherRenamedFolder(t *testing.T) {
	t.Run("watch list re-paths moved subtree", func(t *testing.T) {
		restoreWatchSeams(t)
		var raw *fsnotify.Watcher
		watchCreated = func(w *fsnotify.Watcher) { raw = w }

		dir := filepath.Join(t.TempDir(), "root")
		outside := filepath.Join(t.TempDir(), "outside")
		if e := os.MkdirAll(outside, 0700); e != nil {
			t.Fatal(e)
		}
		writeTreeFile(t, filepath.Join(dir, "a", "sub", "deep", "seed.txt"), "seed")

		got := make(chan []watchedPath, 128)
		ctx, cancel := context.WithCancel(syncCtx)
		t.Cleanup(cancel)
		stop, _, e := watchDirectory(ctx, dir, func(p []watchedPath) { got <- p }, func() { t.Error("unexpected watcher failure") })
		if e != nil {
			t.Fatal(e)
		}
		t.Cleanup(stop)

		for _, rel := range []string{"a", "a/sub", "a/sub/deep"} {
			if !slices.Contains(raw.WatchList(), filepath.Join(dir, rel)) {
				t.Fatalf("missing initial watch %s in %v", rel, raw.WatchList())
			}
		}

		if e := os.Rename(filepath.Join(dir, "a"), filepath.Join(dir, "b")); e != nil {
			t.Fatal(e)
		}
		waitWatchedPath(t, got, watchedPath{Rel: "b", Dir: true})

		list := raw.WatchList()
		for _, p := range list {
			if sameOrUnder(p, filepath.Join(dir, "a")) {
				t.Fatalf("stale watch retained after rename: %s in %v", p, list)
			}
		}
		for _, rel := range []string{"b", "b/sub", "b/sub/deep"} {
			if !slices.Contains(list, filepath.Join(dir, rel)) {
				t.Fatalf("missing re-added watch %s in %v", rel, list)
			}
		}

		// Edits deep inside the renamed folder must report under the new path.
		if e := os.WriteFile(filepath.Join(dir, "b", "sub", "deep", "edit.txt"), []byte("after"), 0600); e != nil {
			t.Fatal(e)
		}
		deadline := time.After(5 * time.Second)
		for {
			select {
			case paths := <-got:
				for _, p := range paths {
					if strings.HasPrefix(p.Rel, "a/") || p.Rel == "a" {
						t.Fatalf("received stale pre-rename path %+v", p)
					}
				}
				if slices.Contains(paths, watchedPath{Rel: "b/sub/deep/edit.txt", Dir: false}) {
					goto movedCheck
				}
			case <-deadline:
				t.Fatal("timed out waiting for event under renamed nested folder")
			}
		}

	movedCheck:
		// Moving a watched folder out of the root drops all of its watches.
		if e := os.Rename(filepath.Join(dir, "b"), filepath.Join(outside, "b")); e != nil {
			t.Fatal(e)
		}
		waitWatchedPath(t, got, watchedPath{Rel: "b", Dir: true})
		for _, p := range raw.WatchList() {
			if sameOrUnder(p, filepath.Join(dir, "b")) {
				t.Fatalf("watch retained after move outside root: %s", p)
			}
		}
	})

	t.Run("replica propagates edits inside renamed folder", func(t *testing.T) {
		s, _ := testServer(t)
		c := s.Client(owner)
		f, k := folderFor(t, c, Limits{})
		dirA := filepath.Join(t.TempDir(), "a")
		dirB := filepath.Join(t.TempDir(), "b")
		a, e := Attach(syncCtx, c, f.ID, k, dirA, Options{Name: "a", StateDir: filepath.Join(t.TempDir(), "sa"), Debounce: 20 * time.Millisecond, RescanInterval: time.Hour})
		if e != nil {
			t.Fatal(e)
		}
		t.Cleanup(func() { _ = a.Close() })
		b, e := Attach(syncCtx, c, f.ID, k, dirB, Options{Name: "b", StateDir: filepath.Join(t.TempDir(), "sb"), Debounce: 20 * time.Millisecond, RescanInterval: time.Hour})
		if e != nil {
			t.Fatal(e)
		}
		t.Cleanup(func() { _ = b.Close() })

		writeTreeFile(t, filepath.Join(dirA, "folder1", "nested", "one.txt"), "one")
		deadline := time.Now().Add(5 * time.Second)
		for {
			if d, err := os.ReadFile(filepath.Join(dirB, "folder1", "nested", "one.txt")); err == nil && string(d) == "one" {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("initial sync timed out: %+v %+v", a.Status(), b.Status())
			}
			time.Sleep(15 * time.Millisecond)
		}

		if e := os.Rename(filepath.Join(dirA, "folder1"), filepath.Join(dirA, "folder2")); e != nil {
			t.Fatal(e)
		}
		deadline = time.Now().Add(5 * time.Second)
		for {
			if d, err := os.ReadFile(filepath.Join(dirB, "folder2", "nested", "one.txt")); err == nil && string(d) == "one" {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("rename sync timed out: %+v %+v", a.Status(), b.Status())
			}
			time.Sleep(15 * time.Millisecond)
		}

		writeTreeFile(t, filepath.Join(dirA, "folder2", "nested", "two.txt"), "two")
		deadline = time.Now().Add(5 * time.Second)
		for {
			if d, err := os.ReadFile(filepath.Join(dirB, "folder2", "nested", "two.txt")); err == nil && string(d) == "two" {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("edit inside renamed folder did not propagate: %+v %+v", a.Status(), b.Status())
			}
			time.Sleep(15 * time.Millisecond)
		}
	})
}
