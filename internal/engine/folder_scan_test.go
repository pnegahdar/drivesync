package engine

import (
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// Dec 2026: a watched drive that people and agents edit walked its whole tree
// for every change, its own downloads included: on a shared Mac mini with a
// 34k-entry drive edited a few times a minute, those walks kept the station
// near a tenth of a core. A change now costs a listing of the folders its
// events name.

// editTree is a drive of files spread over nested folders, as notebooks are.
// DRIVESYNC_EDIT_FILES sizes it for a measurement run.
func editTree(t *testing.T) (func(Principal) Client, Folder, FolderKey, string, int) {
	t.Helper()
	n := 300
	if v, e := strconv.Atoi(os.Getenv("DRIVESYNC_EDIT_FILES")); e == nil && v > 0 {
		n = v
	}
	_, client, f, k := idleFolder(t)
	dir := filepath.Join(t.TempDir(), "files")
	for i := range n {
		writeTreeFile(t, filepath.Join(dir, fmt.Sprintf("area%d/topic%d/notes%d/file%d.md", i%7, i%31, i%97, i)), fmt.Sprint(i))
	}
	return client, f, k, dir, n
}

func cpuNow() time.Duration {
	var u syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &u)
	return time.Duration(u.Utime.Nano() + u.Stime.Nano())
}

// TestEditCostsItsFolders measures what local and remote edits cost a
// settled watched drive: whole-tree scans and entries looked at per edit.
func TestEditCostsItsFolders(t *testing.T) {
	client, f, k, dir, n := editTree(t)
	r := attachClocked(t, client(owner), f, k, dir)
	var w clockedWait
	select {
	case w = <-r.waits: // the first upload of a large tree takes a while
	case <-time.After(10 * time.Minute):
		t.Fatal("the first pass never ended")
	}
	w = r.settleFrom(w)
	// The first upload's own index writes name every folder once.
	writeTreeFile(t, filepath.Join(dir, "area0/warm.md"), "warm")
	w = r.settle()
	const edits = 5
	scans, visited, cpu := r.scans.Load(), r.visited.Load(), cpuNow()
	for i := range edits {
		writeTreeFile(t, filepath.Join(dir, fmt.Sprintf("area%d/topic%d/notes%d/file%d.md", i%7, i%31, i%97, i)), "edited "+fmt.Sprint(i))
		w = r.settle()
	}
	localScans, localVisited, localCPU := r.scans.Load()-scans, r.visited.Load()-visited, cpuNow()-cpu
	for i := range edits {
		if got := readLocal(t, dir, fmt.Sprintf("area%d/topic%d/notes%d/file%d.md", i%7, i%31, i%97, i)); got != "edited "+fmt.Sprint(i) {
			t.Fatalf("edit %d: %q", i, got)
		}
	}
	scans, visited, cpu = r.scans.Load(), r.visited.Load(), cpuNow()
	for i := range edits {
		putRemote(t, client(owner), f, k, fmt.Sprintf("area%d/remote%d.md", i%7, i), 0, []byte("remote"), 0600)
		r.pass(w, 0)
		w = r.settle()
	}
	remoteScans, remoteVisited, remoteCPU := r.scans.Load()-scans, r.visited.Load()-visited, cpuNow()-cpu
	for i := range edits {
		if got := readLocal(t, dir, fmt.Sprintf("area%d/remote%d.md", i%7, i)); got != "remote" {
			t.Fatalf("remote %d: %q", i, got)
		}
	}
	t.Logf("%d files; per local edit: %.1f scans, %d entries, %s CPU; per remote edit: %.1f scans, %d entries, %s CPU", n,
		float64(localScans)/edits, localVisited/edits, localCPU/edits, float64(remoteScans)/edits, remoteVisited/edits, remoteCPU/edits)
	if limit := int64(4 * (n/97 + 20)); localVisited/edits > limit || remoteVisited/edits > limit {
		t.Fatalf("an edit looked at %d (local) and %d (remote) entries of %d; at most %d", localVisited/edits, remoteVisited/edits, n, limit)
	}
}

// settleAll settles, then again for any event that comes after: a step's
// events may arrive after a pass an earlier step's late event woke.
func (r *clockedReplica) settleAll() clockedWait {
	r.t.Helper()
	w := r.settle()
	for {
		select {
		case next := <-r.waits:
			w = r.settleFrom(next)
		case <-time.After(time.Second):
			return w
		}
	}
}

func readLocal(t *testing.T, dir, p string) string {
	t.Helper()
	b, e := os.ReadFile(filepath.Join(dir, p))
	if e != nil {
		t.Fatal(e)
	}
	return string(b)
}

// localFiles reads the tree as remoteFiles reads the authority: path ->
// content, folders with a trailing slash, drivesync's own names left out.
func localFiles(t *testing.T, dir string) map[string]string {
	t.Helper()
	out := map[string]string{}
	e := filepath.WalkDir(dir, func(full string, d os.DirEntry, e error) error {
		if e != nil {
			return e
		}
		rel, _ := filepath.Rel(dir, full)
		if rel == "." || strings.HasPrefix(d.Name(), ".drivesync") {
			return nil
		}
		if d.IsDir() {
			out[filepath.ToSlash(rel)+"/"] = ""
			return nil
		}
		b, e := os.ReadFile(full)
		out[filepath.ToSlash(rel)] = string(b)
		return e
	})
	if e != nil {
		t.Fatal(e)
	}
	return out
}

// TestFolderScansMatchAWalk makes the changes a watcher reports by path,
// each settled by scans of the folders it named, and checks that the
// authority holds the tree and that what those scans carried over is what a
// whole walk finds.
func TestFolderScansMatchAWalk(t *testing.T) {
	client, f, k, dir := quietTree(t)
	outside := filepath.Join(t.TempDir(), "outside")
	writeTreeFile(t, filepath.Join(outside, "deep/a/b.md"), "moved in")
	writeTreeFile(t, filepath.Join(outside, "deep/c.md"), "moved in too")
	writeTreeFile(t, filepath.Join(outside, "replacement/sub/file4"), "replaced")
	writeTreeFile(t, filepath.Join(outside, "replacement/sub/other.md"), "other")
	writeTreeFile(t, filepath.Join(dir, "next/sub/fresh.md"), "fresh")
	r := attachClocked(t, client(owner), f, k, dir)
	r.settle()
	// The first upload's own index writes name every folder once.
	writeTreeFile(t, filepath.Join(dir, "warm.md"), "warm")
	r.settle()
	scans := r.scans.Load()
	steps := []struct {
		name string
		do   func() error
	}{
		{"edit", func() error { return os.WriteFile(filepath.Join(dir, "dir1/sub/file1"), []byte("edited"), 0o600) }},
		{"create", func() error { return os.WriteFile(filepath.Join(dir, "dir2/sub/new.md"), []byte("new"), 0o600) }},
		{"delete", func() error { return os.Remove(filepath.Join(dir, "dir3/sub/file3")) }},
		{"rename a file across folders", func() error {
			return os.Rename(filepath.Join(dir, "dir4/sub/file4"), filepath.Join(dir, "dir5/sub/file4-moved"))
		}},
		{"rename a folder", func() error { return os.Rename(filepath.Join(dir, "dir0/sub"), filepath.Join(dir, "dir0/renamed")) }},
		{"move a folder into another", func() error { return os.Rename(filepath.Join(dir, "dir1/sub"), filepath.Join(dir, "dir2/sub/nested")) }},
		{"move a tree in from outside", func() error { return os.Rename(filepath.Join(outside, "deep"), filepath.Join(dir, "dir3/deep")) }},
		{"remove a folder", func() error { return os.RemoveAll(filepath.Join(dir, "dir5")) }},
		{"make nested folders", func() error {
			return os.WriteFile(filepath.Join(dir, "fresh/x/y/z.md"), []byte("z"), 0o600)
		}},
		{"chmod", func() error { return os.Chmod(filepath.Join(dir, "dir2/sub/new.md"), 0o700) }},
		// A folder replaced by another of the same name: its events name it,
		// not the folders under it.
		{"swap folders", func() error {
			if e := os.Rename(filepath.Join(dir, "dir3"), filepath.Join(dir, "dir3-old")); e != nil {
				return e
			}
			return os.Rename(filepath.Join(dir, "next"), filepath.Join(dir, "dir3"))
		}},
		// Changed outside the tree, where no watcher sees it, under the inode
		// it left with.
		{"round trip outside", func() error {
			r.syncMu.Lock()
			defer r.syncMu.Unlock()
			away := filepath.Join(outside, "away")
			if e := os.Rename(filepath.Join(dir, "dir2"), away); e != nil {
				return e
			}
			if e := os.Rename(filepath.Join(away, "sub/file2"), filepath.Join(away, "sub/nested/file2")); e != nil {
				return e
			}
			if e := os.WriteFile(filepath.Join(away, "sub/file8"), []byte("edited away"), 0o600); e != nil {
				return e
			}
			return os.Rename(away, filepath.Join(dir, "dir2"))
		}},
		{"replace a folder from outside", func() error {
			if e := os.RemoveAll(filepath.Join(dir, "dir4")); e != nil {
				return e
			}
			return os.Rename(filepath.Join(outside, "replacement"), filepath.Join(dir, "dir4"))
		}},
	}
	for _, step := range steps {
		if step.name == "make nested folders" {
			if e := os.MkdirAll(filepath.Join(dir, "fresh/x/y"), 0o700); e != nil {
				t.Fatal(e)
			}
		}
		if e := step.do(); e != nil {
			t.Fatalf("%s: %v", step.name, e)
		}
		r.settleAll()
		if want, got := localFiles(t, dir), remoteFiles(t, client(owner), f, k); !maps.Equal(want, got) {
			t.Fatalf("after %s the authority holds\n%v\nnot\n%v", step.name, got, want)
		}
	}
	if got := r.scans.Load() - scans; got != 0 {
		t.Fatalf("path-named changes cost %d whole scans", got)
	}
	r.syncMu.Lock()
	defer r.syncMu.Unlock()
	carried := r.lastScanned.out
	walked, e := r.ScanLocal()
	if e != nil {
		t.Fatal(e)
	}
	if !maps.Equal(carried, walked) {
		t.Fatalf("folder scans hold\n%v\na walk finds\n%v", carried, walked)
	}
}

// A change the replica made itself, a download in the pass's first pull, is
// read though its watcher event comes after the pass took the named folders.
func TestOwnWriteBeforeItsEventIsRead(t *testing.T) {
	client, f, k, dir := quietTree(t)
	r := attachClocked(t, client(owner), f, k, dir)
	w := r.settle()
	scans := r.scans.Load()
	putRemote(t, client(owner), f, k, "dir1/sub/remote.md", 0, []byte("remote"), 0o600)
	// The pass the poll wakes downloads, and a local edit elsewhere names
	// only its own folder.
	writeTreeFile(t, filepath.Join(dir, "dir2/sub/local.md"), "local")
	r.pass(w, 0)
	r.settle()
	got := remoteFiles(t, client(owner), f, k)
	if got["dir1/sub/remote.md"] != "remote" || got["dir2/sub/local.md"] != "local" {
		t.Fatalf("authority: %v", got)
	}
	if b, e := os.ReadFile(filepath.Join(dir, "dir1/sub/remote.md")); e != nil || string(b) != "remote" {
		t.Fatalf("local: %q %v", b, e)
	}
	// Taken for gone, the download would have failed to delete and left the
	// tree to a whole scan.
	if got := r.scans.Load() - scans; got != 0 {
		t.Fatalf("%d whole scans", got)
	}
}

// New ignore rules change what every folder holds, so the next pass walks
// the tree.
func TestIgnoreRulesChangeWalks(t *testing.T) {
	client, f, k, dir := quietTree(t)
	r := attachClocked(t, client(owner), f, k, dir)
	r.settle()
	scans := r.scans.Load()
	// Publish the new rules in one filesystem operation. An in-place create
	// and write can reach the watcher in separate batches on a busy host.
	staged := filepath.Join(filepath.Dir(dir), "new-ignore")
	writeTreeFile(t, staged, "file1\n")
	if err := os.Rename(staged, filepath.Join(dir, ".drivesyncignore")); err != nil {
		t.Fatal(err)
	}
	r.settle()
	if got := r.scans.Load() - scans; got != 1 {
		t.Fatalf("new rules cost %d whole scans", got)
	}
}
