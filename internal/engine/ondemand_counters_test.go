package engine

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func TestOnDemandUpdateIsIncremental(t *testing.T) {
	s, _ := testServer(t)
	c := s.Client(owner)
	f, k := folderFor(t, c, Limits{})
	const totalFiles = 100000
	seededDirs := seedMeasureRows(t, s, f, k, totalFiles)
	putRemote(t, c, f, k, "open/doc-0.md", 0, []byte("doc0"), 0644)

	d := t.TempDir()
	opts := Options{
		Manual:                true,
		OnDemand:              true,
		MaxFolderPlaceholders: 5,
		StateDir:              filepath.Join(d, "state"),
	}
	r, e := Attach(syncCtx, c, f.ID, k, filepath.Join(d, "files"), opts)
	if e != nil {
		t.Fatal(e)
	}
	defer func() {
		if r != nil {
			r.Close()
		}
	}()
	if e := r.Sync(syncCtx); e != nil {
		t.Fatal(e)
	}
	if len(r.index) < totalFiles+seededDirs {
		t.Fatalf("seeded index size=%d, want >= %d", len(r.index), totalFiles+seededDirs)
	}
	if !r.collapsed["projects"] || r.collapsed["open"] {
		t.Fatalf("unexpected collapsed set: %v", r.collapsed)
	}
	assertPlaceholder(t, r, "open/doc-0.md")

	// Establish a watched baseline so a background pull pass skips a full walk.
	r.local.watching = true
	if e := r.Sync(syncCtx); e != nil {
		t.Fatal(e)
	}

	// 1-file remote addition deep inside the 100k-entry collapsed subtree.
	const addedCollapsed = "projects/client-00/reports/2026/01/incremental.pdf"
	putRemote(t, c, f, k, addedCollapsed, 0, []byte("incremental"), 0644)
	before, diskBefore := r.compared, r.visited.Load()
	if e := r.syncPass(syncCtx, true); e != nil {
		t.Fatal(e)
	}
	visits := r.compared - before
	diskVisits := r.visited.Load() - diskBefore
	if entry, ok := r.index[addedCollapsed]; !ok || entry.Deleted || !entry.RemoteOnly {
		t.Fatalf("collapsed addition state: ok=%v entry=%+v", ok, entry)
	}
	// depth is 5 ("projects/.../01/incremental.pdf"); planPlaceholders + refreshGuides must stay O(depth).
	const maxIncrementalVisits = 5 * 8
	if visits <= 0 || visits > maxIncrementalVisits || diskVisits != 0 {
		t.Fatalf("1-file collapsed pull visited %d index entries and %d disk entries; want <= %d and 0", visits, diskVisits, maxIncrementalVisits)
	}

	// Fill the non-collapsed folder to MaxFolderPlaceholders (5), then verify the 6th entry becomes RemoteOnly via dirCount.materialized.
	for n := 1; n < 5; n++ {
		putRemote(t, c, f, k, fmt.Sprintf("open/doc-%d.md", n), 0, []byte("doc"), 0644)
	}
	if e := r.syncPass(syncCtx, true); e != nil {
		t.Fatal(e)
	}
	if got := r.dirMaterialized("open"); got != 5 {
		t.Fatalf("dirMaterialized(open)=%d, want 5", got)
	}
	putRemote(t, c, f, k, "open/doc-5.md", 0, []byte("overflow"), 0644)
	before = r.compared
	if e := r.syncPass(syncCtx, true); e != nil {
		t.Fatal(e)
	}
	if visits := r.compared - before; visits <= 0 || visits > maxIncrementalVisits {
		t.Fatalf("1-file folder-cap pull visited %d entries; want <= %d", visits, maxIncrementalVisits)
	}
	if !r.index["open/doc-5.md"].RemoteOnly {
		t.Fatalf("6th child in MaxFolderPlaceholders=5 folder did not become RemoteOnly: %+v", r.index["open/doc-5.md"])
	}

	// Restart rebuilds identical directory counters from the persisted index.
	wantMaterialized := r.materialized
	wantOpen := r.dirMaterialized("open")
	wantRemoteBelow := r.dirRemoteOnlyBelow("projects")
	dir := r.dir
	if e := r.Close(); e != nil {
		t.Fatal(e)
	}
	r = nil
	r, e = Attach(syncCtx, c, f.ID, k, dir, opts)
	if e != nil {
		t.Fatal(e)
	}
	if r.materialized != wantMaterialized || r.dirMaterialized("open") != wantOpen || r.dirRemoteOnlyBelow("projects") != wantRemoteBelow {
		t.Fatalf("counters after restart: materialized=%d/%d open=%d/%d remoteBelow=%d/%d",
			r.materialized, wantMaterialized, r.dirMaterialized("open"), wantOpen, r.dirRemoteOnlyBelow("projects"), wantRemoteBelow)
	}
}

func TestC7SmallFixes(t *testing.T) {
	t.Run("http_transport_and_inodes", func(t *testing.T) {
		s, _ := testServer(t)
		srv := httptest.NewServer(s.Handler(func(*http.Request) (Principal, error) { return owner, nil }))
		defer srv.Close()
		hc := NewHTTPClient(srv.URL, nil)
		tr, ok := hc.HTTP.Transport.(*http.Transport)
		if !ok || tr.MaxIdleConnsPerHost != 64 || tr.MaxIdleConns != 256 {
			t.Fatalf("unexpected HTTPClient transport: %#v", hc.HTTP.Transport)
		}
		if _, e := hc.ListFolders(syncCtx); e != nil {
			t.Fatal(e)
		}

		if inodeOf(nil) != 0 || device(nil) != 0 {
			t.Fatal("nil FileInfo returned nonzero inode or device")
		}
		tmp := t.TempDir()
		info, e := os.Lstat(tmp)
		if e != nil {
			t.Fatal(e)
		}
		st := info.Sys().(*syscall.Stat_t)
		if inodeOf(info) != uint64(st.Ino) || device(info) != uint64(st.Dev) {
			t.Fatalf("inode/device mismatch: got (%d,%d), want (%d,%d)", inodeOf(info), device(info), st.Ino, st.Dev)
		}
	})

	t.Run("status_dedup_tighten_once_and_conflicts_cap", func(t *testing.T) {
		s, _ := testServer(t)
		c := s.Client(owner)
		f, k := folderFor(t, c, Limits{})
		a := replicaFor(t, c, f, k, "a", true)
		b := replicaFor(t, c, f, k, "b", true)

		writeLocal(t, a, "seed.txt", "v1")
		syncReplicas(t, a, b)

		statusFile := filepath.Join(a.opts.StateDir, "status.json")
		firstInfo, e := os.Stat(statusFile)
		if e != nil {
			t.Fatal(e)
		}
		if e := a.persistStatus(); e != nil {
			t.Fatal(e)
		}
		secondInfo, e := os.Stat(statusFile)
		if e != nil {
			t.Fatal(e)
		}
		if !os.SameFile(firstInfo, secondInfo) {
			t.Fatal("unchanged status rewrote status.json")
		}
		a.addError(fmt.Errorf("boom"))
		if e := a.persistStatus(); e != nil {
			t.Fatal(e)
		}
		thirdInfo, e := os.Stat(statusFile)
		if e != nil {
			t.Fatal(e)
		}
		if os.SameFile(secondInfo, thirdInfo) {
			t.Fatal("changed status did not rewrite status.json")
		}

		// tightenState runs on Attach, not on every syncPass.
		sentinel := filepath.Join(a.opts.StateDir, "sentinel")
		if e := os.WriteFile(sentinel, []byte("x"), 0640); e != nil {
			t.Fatal(e)
		}
		if e := os.Chmod(sentinel, 0640); e != nil {
			t.Fatal(e)
		}
		writeLocal(t, a, "seed.txt", "v2")
		if e := a.Sync(syncCtx); e != nil {
			t.Fatal(e)
		}
		if info, e := os.Stat(sentinel); e != nil || info.Mode().Perm() != 0640 {
			t.Fatalf("syncPass ran tightenState: mode=%v err=%v", info.Mode().Perm(), e)
		}
		aDir, aOpts := a.dir, a.opts
		if e := a.Close(); e != nil {
			t.Fatal(e)
		}
		reattached, e := Attach(syncCtx, c, f.ID, k, aDir, aOpts)
		if e != nil {
			t.Fatal(e)
		}
		defer reattached.Close()
		if info, e := os.Stat(sentinel); e != nil || info.Mode().Perm() != 0600 {
			t.Fatalf("Attach did not tighten state file: mode=%v err=%v", info.Mode().Perm(), e)
		}

		// Conflicts list is capped at 20 most recent conflict copies.
		for n := 0; n < 25; n++ {
			p := fmt.Sprintf("c-%02d.txt", n)
			writeLocal(t, reattached, p, "base")
		}
		syncReplicas(t, reattached, b)
		for n := 0; n < 25; n++ {
			p := fmt.Sprintf("c-%02d.txt", n)
			writeLocal(t, reattached, p, fmt.Sprintf("winner-%02d", n))
			writeLocal(t, b, p, fmt.Sprintf("loser-%02d", n))
		}
		syncReplicas(t, reattached, b)
		conflicts := b.Status().Conflicts
		if len(conflicts) != 20 {
			t.Fatalf("Status().Conflicts length=%d, want 20", len(conflicts))
		}
	})

	t.Run("rejected_hashes_protect_missing_source", func(t *testing.T) {
		s, _ := testServer(t)
		c := s.Client(owner)
		f, k := folderFor(t, c, Limits{})
		r := replicaFor(t, c, f, k, "r", true)

		writeLocal(t, r, "keep.txt", "precious-bytes")
		writeLocal(t, r, "gone.txt", "delete-bytes")
		if e := r.Sync(syncCtx); e != nil {
			t.Fatal(e)
		}
		// Rename keep.txt to a Windows-reserved unportable name (rejected locally with keep.txt's content hash)
		// and remove gone.txt outright.
		if e := os.Rename(filepath.Join(r.dir, "keep.txt"), filepath.Join(r.dir, "COM1.txt")); e != nil {
			t.Fatal(e)
		}
		if e := os.Remove(filepath.Join(r.dir, "gone.txt")); e != nil {
			t.Fatal(e)
		}
		if e := r.Sync(syncCtx); e != nil {
			t.Fatal(e)
		}
		remote := remoteFiles(t, c, f, k)
		if remote["keep.txt"] != "precious-bytes" {
			t.Fatalf("missing source with rejected same-hash replacement was deleted: remote=%v", remote)
		}
		if _, exists := remote["gone.txt"]; exists || !r.index["gone.txt"].Deleted {
			t.Fatalf("unrelated missing file was not deleted: remote=%v entry=%+v", remote, r.index["gone.txt"])
		}
	})
}
