package engine

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// Compare successful transactions, preserving the boundary between an
// atomic rename and an upload followed by an independent delete.
type recordingDrive struct {
	Client
	batches [][]Mutation
}

func (c *recordingDrive) Commit(ctx context.Context, folder string, batch []Mutation) (Delta, error) {
	d, e := c.Client.Commit(ctx, folder, batch)
	if e == nil {
		c.batches = append(c.batches, slices.Clone(batch))
	}
	return d, e
}
func (c *recordingDrive) takeBatches(r *Replica) string {
	var out []string
	for _, batch := range c.batches {
		var ops []string
		for _, m := range batch {
			p := r.byID[indexHash(m.PathID)]
			op := "+"
			if m.Deleted {
				op = "-"
			}
			ops = append(ops, op+p)
		}
		slices.Sort(ops)
		out = append(out, strings.Join(ops, ","))
	}
	c.batches = nil
	return strings.Join(out, ";")
}

func TestWatchedChangesMatchWholePass(t *testing.T) {
	const seed = 12172026
	t.Logf("seed %d", seed)
	rng := rand.New(rand.NewSource(seed))
	s, _ := testServer(t)
	var rs [2]*Replica
	var clients [2]*recordingDrive
	for j := range rs {
		c := &recordingDrive{Client: s.Client(owner)}
		f, k := folderFor(t, c, Limits{})
		w := replicaFor(t, c.Client, f, k, "writer", true)
		for n := range 6 {
			writeLocal(t, w, fmt.Sprintf("virtual/f%d", n), "unfetched")
		}
		if e := w.Sync(syncCtx); e != nil {
			t.Fatal(e)
		}
		r := collapsedReplica(t, c, f, k, 200, 4)
		r.local.watching = j == 0
		if e := r.Sync(syncCtx); e != nil {
			t.Fatal(e)
		}
		if !r.index["virtual/f0"].RemoteOnly {
			t.Fatal("missing virtual fixture")
		}
		for n := range 20 {
			p := fmt.Sprintf("d%d/f%d", n%4, n)
			writeLocal(t, r, p, "original "+p)
		}
		rs[j], clients[j] = r, c
	}
	normalized := func(r *Replica) map[string]IndexEntry {
		out := maps.Clone(r.index)
		for p, v := range out {
			v.Blob = [16]byte{}
			v.Dev, v.Inode = 0, 0
			v.Mtime, v.Ctime = 0, 0
			out[p] = v
		}
		return out
	}
	step := 0
	pass := func(pause bool, events ...watchedPath) string {
		t.Helper()
		step++
		var batches [2]string
		var reasons [2]string
		for j, r := range rs {
			before := r.scans.Load()
			if events != nil {
				r.noteLocalChange(events)
			}
			if j == 1 || events == nil {
				r.requireScan()
			}
			r.noteWait(r.version, r.version, nil)
			if e := r.syncPass(syncCtx, true); e != nil {
				reasons[j] = e.Error()
				if !strings.Contains(e.Error(), "deletes paused") {
					t.Fatalf("step %d: %v", step, e)
				}
			}
			if j == 0 && events != nil && !wholeTreePath(events[0].Rel) && r.scans.Load() != before {
				t.Fatalf("step %d: unexpected whole walk", step)
			}
			batches[j] = clients[j].takeBatches(r)
		}
		a, b := rs[0], rs[1]
		if reasons[0] != reasons[1] || (reasons[0] != "") != pause || a.baselineFiles != b.baselineFiles || a.baselineBytes != b.baselineBytes || a.allowMassDelete != b.allowMassDelete || batches[0] != batches[1] {
			t.Fatalf("step %d %v: guard %q, baselines %d/%d and %d/%d, batches %q", step, events, reasons, a.baselineFiles, a.baselineBytes, b.baselineFiles, b.baselineBytes, batches)
		}
		x, y := normalized(a), normalized(b)
		if !maps.Equal(x, y) {
			for p, i := range x {
				if i != y[p] {
					t.Fatalf("step %d %s: %+v vs %+v", step, p, i, y[p])
				}
			}
			t.Fatalf("step %d: index lengths %d/%d", step, len(x), len(y))
		}
		return batches[0]
	}
	pass(false)
	pass(false) // all the initial index writes are now accounted for
	move := func(from, to string, both bool) {
		t.Helper()
		for _, r := range rs {
			if e := os.Rename(filepath.Join(r.dir, from), filepath.Join(r.dir, to)); e != nil {
				t.Fatal(e)
			}
		}
		events := []watchedPath{{Rel: to}}
		if both {
			events = append(events, watchedPath{Rel: from})
		}
		if got := pass(false, events...); got != "+"+to+",-"+from {
			t.Fatalf("rename split: %s", got)
		}
	}
	move("d0/f0", "d1/moved", true)
	// Only the destination event has arrived. The source folder is clean
	// in the watcher, and wasn't touched by the preceding commit either.
	move("d2/f2", "d3/one-sided", false)
	paths := []string{"d1/moved", "d3/one-sided"}
	for i := range 36 {
		j := rng.Intn(len(paths))
		p := paths[j]
		next := fmt.Sprintf("d%d/new%d", rng.Intn(4), i)
		switch rng.Intn(5) {
		case 0:
			if len(paths) > 1 {
				for _, r := range rs {
					if e := os.Remove(filepath.Join(r.dir, p)); e != nil {
						t.Fatal(e)
					}
				}
				paths = slices.Delete(paths, j, j+1)
				pass(false, watchedPath{Rel: p})
				continue
			}
			fallthrough
		case 1:
			move(p, next, true)
			paths[j] = next
		case 2, 3:
			if i%2 == 0 {
				p = next
				paths = append(paths, p)
			}
			for _, r := range rs {
				writeLocal(t, r, p, fmt.Sprintf("edit %d", i))
			}
			pass(false, watchedPath{Rel: p})
		case 4:
			rules := "ignored/\n*.tmp2"
			if i%2 == 0 {
				rules = "*.tmp3"
			}
			for _, r := range rs {
				writeLocal(t, r, ".drivesyncignore", rules)
				writeLocal(t, r, "ignored/child/f", "hidden")
			}
			pass(false, watchedPath{Rel: ".drivesyncignore"})
		}
	}
	for _, r := range rs {
		if e := os.Symlink("absent", filepath.Join(r.dir, "d1/link")); e != nil {
			t.Fatal(e)
		}
	}
	pass(false, watchedPath{Rel: "d1/link"})
	for _, r := range rs {
		writeLocal(t, r, "d0/a", "a")
	}
	pass(false, watchedPath{Rel: "d0/a"})
	var wipe []watchedPath
	for n := range 4 {
		d := fmt.Sprintf("d%d", n)
		for _, r := range rs {
			if e := os.RemoveAll(filepath.Join(r.dir, d)); e != nil {
				t.Fatal(e)
			}
		}
		wipe = append(wipe, watchedPath{Rel: d, Dir: true})
	}
	pass(true, wipe...)
	pass(true)
	for _, r := range rs {
		r.RetryRejected()
	}
	pass(false)
	for _, r := range rs {
		if e := os.RemoveAll(filepath.Join(r.dir, "virtual")); e != nil {
			t.Fatal(e)
		}
	}
	pass(true, watchedPath{Rel: "virtual", Dir: true})
}

func TestWatchedPassVisitCount50K(t *testing.T) {
	s, _ := testServer(t)
	c := s.Client(owner)
	f, k := folderFor(t, c, Limits{})
	r := replicaFor(t, c, f, k, "cost", true)
	r.local.watching = true
	const target = "d0/file0"
	writeLocal(t, r, target, "seed")
	if e := r.Sync(syncCtx); e != nil {
		t.Fatal(e)
	}
	for i := 1; i < 50000; i++ {
		writeLocal(t, r, fmt.Sprintf("d%d/file%d", i/100, i), "data")
	}
	files, e := r.ScanLocal()
	if e != nil {
		t.Fatal(e)
	}
	for p, v := range files {
		if _, ok := r.index[p]; !ok {
			r.Remember(IndexEntry{Path: p, Local: v.Local, Hash: v.Hash, Size: v.Size, Directory: v.Directory, Mode: v.Mode, Version: 1})
		}
	}
	if e := r.Sync(syncCtx); e != nil {
		t.Fatal(e)
	}
	before, disk := r.compared, r.visited.Load()
	writeLocal(t, r, target, "edited")
	r.noteLocalChange([]watchedPath{{Rel: target}})
	r.noteWait(r.version, r.version, nil)
	if e := r.syncPass(syncCtx, true); e != nil {
		t.Fatal(e)
	}
	visits := r.visited.Load() - disk
	work := r.compared - before
	t.Logf("disk entries %d, comparison visits %d", visits, work)
	if visits > 605 || work == 0 || work > 10*visits || r.baselineFiles != 50000 || r.baselineBytes != 200002 || remoteFiles(t, c, f, k)[target] != "edited" {
		t.Fatal("work exceeded listed folders or edit was lost")
	}
}

func TestRestartDuringWatchedPass(t *testing.T) {
	s, _ := testServer(t)
	c := &watchedClient{Client: s.Client(owner), ops: map[string]int{}, hooks: map[string]func() error{}}
	f, k := folderFor(t, c, Limits{})
	r := replicaFor(t, c, f, k, "restart", true)
	r.local.watching = true
	writeLocal(t, r, "a/x", "original")
	writeLocal(t, r, "b/y", "original")
	for range 2 {
		if e := r.Sync(syncCtx); e != nil {
			t.Fatal(e)
		}
	}
	writeLocal(t, r, "a/x", "committed")
	r.noteLocalChange([]watchedPath{{Rel: "a/x"}})
	stop := errors.New("lost commit response")
	c.on("commit", func() error {
		writeLocal(t, r, "b/y", "after scan")
		r.noteLocalChange([]watchedPath{{Rel: "b/y"}})
		return stop
	})
	if e := r.syncPass(syncCtx, true); !errors.Is(e, stop) {
		t.Fatal(e)
	}
	if e := r.Close(); e != nil {
		t.Fatal(e)
	}
	next, e := Attach(syncCtx, c, f.ID, k, r.dir, r.opts)
	if e != nil {
		t.Fatal(e)
	}
	defer next.Close()
	next.local.watching = true
	if e = next.syncPass(syncCtx, true); e != nil {
		t.Fatal(e)
	}
	if got := remoteFiles(t, c, f, k); got["a/x"] != "committed" || got["b/y"] != "after scan" {
		t.Fatalf("restart lost edits: %v", got)
	}
}
