package maintenance

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	ds "github.com/pnegahdar/drivesync/internal/engine"
	"github.com/pnegahdar/drivesync/internal/testkit"
)

func randomHex(i int) string { return fmt.Sprintf("%032x", 1<<40+i) }

type drainResult struct {
	n      int
	took   time.Duration
	passes int
	worst  time.Duration
}

func (d drainResult) perItem() time.Duration { return d.took / time.Duration(d.n) }

// A garbage backlog must drain in linear time. Each batch loads only the
// garbage it deletes and releases the global writer before the next batch, so
// time per collected row stays flat as the backlog grows and another tenant's
// write has a fixed hold ceiling.
func TestGarbageBacklogDrainIsQuadraticAndHoldsWriter(t *testing.T) {
	smallN, largeN := 4000, 16000
	if v := os.Getenv("GARBAGE_COUNT"); v != "" {
		largeN, _ = strconv.Atoi(v)
		if largeN < 4 {
			t.Fatalf("GARBAGE_COUNT=%s", v)
		}
		smallN = largeN / 4
	}
	// Scaling is measured without a competing writer. That writer's own commits
	// otherwise land inside the drain and make a larger backlog look slower.
	small := measureDrain(t, smallN, false)
	large := measureDrain(t, largeN, false)
	held := measureDrain(t, largeN, true)
	t.Logf("garbage backlog %d: %v in %d passes (%v/item)", small.n, small.took, small.passes, small.perItem())
	t.Logf("garbage backlog %d: %v in %d passes (%v/item)", large.n, large.took, large.passes, large.perItem())
	t.Logf("garbage backlog %d with a competing writer: %v in %d passes, victim %v", held.n, held.took, held.passes, held.worst)
	// A quadratic drain makes the larger backlog several times more expensive
	// per row. Fixed overhead can make the smaller one look slightly worse.
	if large.perItem() > small.perItem()*2 {
		t.Errorf("GC time per item grew with backlog: %v at %d rows vs %v at %d", small.perItem(), small.n, large.perItem(), large.n)
	}
	// The writer is held for one page. 256 rows is too many for SQLite's one
	// writer on a slow machine.
	page := 128
	if testkit.Postgres() {
		page = 256
	}
	if got := largestPage(t, 1000); got == 0 || got > page {
		t.Errorf("GC deleted %d rows in one transaction, want at most %d", got, page)
	}
	// A write that waits out the whole drain waits for most of it. A slow
	// machine alone can pass the fixed part, not that share.
	if held.worst > max(200*time.Millisecond, held.took/8) {
		t.Errorf("GC cleanup held the writer: victim waited %v", held.worst)
	}
}

// pageBlobs records the most blobs deleted while their rows still counted as
// garbage: the rows one transaction then removes.
type pageBlobs struct {
	ds.BlobStore
	rows    func() int64
	seeded  int64
	deleted int64
	most    int64
}

func (b *pageBlobs) Delete(ctx context.Context, folder, id string) error {
	b.deleted++
	b.most = max(b.most, b.deleted-(b.seeded-b.rows()))
	return b.BlobStore.Delete(ctx, folder, id)
}

func largestPage(t *testing.T, g int) int {
	t.Helper()
	m := testkit.OpenEngine(t)
	blobs := &pageBlobs{BlobStore: ds.NewMemoryBlobStore(), seeded: int64(g)}
	s := ds.NewServer(m, blobs)
	ev := s.Client(eve)
	ef, _ := mkFolder(t, ev, ds.Limits{})
	seedGarbage(t, m, ef.ID, g)
	blobs.rows = func() int64 {
		f, e := ev.GetFolder(bg, ef.ID)
		if e != nil {
			t.Error(e)
		}
		return f.Usage.GarbageRows
	}
	if _, _, e := drain(s, ev, ef.ID, int64(g)); e != nil {
		t.Fatal(e)
	}
	if blobs.deleted != int64(g) {
		t.Errorf("deleted %d blobs, want %d", blobs.deleted, g)
	}
	return int(blobs.most)
}

// seedGarbage leaves the state of eve deleting a folder of g files.
func seedGarbage(t *testing.T, m testkit.EngineStore, folder string, g int) {
	t.Helper()
	if e := m.Transaction(bg, func(md *ds.Metadata) error {
		for i := 0; i < g; i++ {
			id := randomHex(i)
			md.Garbage[folder+"/"+id] = ds.Garbage{FolderID: folder, BlobID: id, Owner: eve, Size: 300}
		}
		return nil
	}); e != nil {
		t.Fatal(e)
	}
}

func measureDrain(t *testing.T, g int, compete bool) drainResult {
	t.Helper()
	s, m, _ := newServer(t)
	ev := s.Client(eve)
	ef, _ := mkFolder(t, ev, ds.Limits{})
	seedGarbage(t, m, ef.ID, g)
	var worst time.Duration
	if compete {
		al := s.Client(alice)
		af, ak := mkFolder(t, al, ds.Limits{})
		stop := make(chan struct{})
		ready := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			var once sync.Once
			i := 0
			for {
				select {
				case <-stop:
					return
				default:
				}
				pid, _ := ds.PathID(ak, af.ID, fmt.Sprintf("v/%d-%d", seq.Add(1), i))
				i++
				start := time.Now()
				_, e := al.Commit(bg, af.ID, []ds.Mutation{{PathID: pid, Deleted: true}})
				if d := time.Since(start); d > worst {
					worst = d
				}
				once.Do(func() { close(ready) })
				if e != nil {
					t.Logf("victim error: %v", e)
				}
				time.Sleep(5 * time.Millisecond)
			}
		}()
		select {
		case <-ready:
		case <-time.After(5 * time.Second):
			close(stop)
			wg.Wait()
			t.Fatal("victim write did not start")
		}
		took, passes, e := drain(s, ev, ef.ID, int64(g))
		close(stop)
		wg.Wait()
		if e != nil {
			t.Fatal(e)
		}
		return drainResult{n: g, took: took, passes: passes, worst: worst}
	}
	took, passes, e := drain(s, ev, ef.ID, int64(g))
	if e != nil {
		t.Fatal(e)
	}
	return drainResult{n: g, took: took, passes: passes}
}

// drain runs maintenance until none of the folder's left garbage rows remain. A pass ends on a
// 5 s budget, so how many it takes depends on the machine; each one must
// collect something, and the next must resume what it left.
func drain(s *ds.Server, c ds.Client, id string, left int64) (took time.Duration, passes int, e error) {
	for {
		start := time.Now()
		if e = s.CollectGarbage(bg); e != nil {
			return took, passes, e
		}
		took += time.Since(start)
		passes++
		f, e := c.GetFolder(bg, id)
		if e != nil {
			return took, passes, e
		}
		if f.Usage.GarbageRows == 0 {
			return took, passes, nil
		}
		if f.Usage.GarbageRows >= left {
			return took, passes, fmt.Errorf("GC pass %d collected nothing: %d rows left", passes, f.Usage.GarbageRows)
		}
		left = f.Usage.GarbageRows
	}
}
