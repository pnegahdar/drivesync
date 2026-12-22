package convergence

import (
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"

	ds "github.com/pnegahdar/drivesync/internal/engine"
)

// Grants need no consent and a grantee cannot leave a folder. N distinct owners
// that each share one folder with a principal make that principal's
// ListFolders O(N^2): Metadata.Finish recomputes contributions(m) for every
// owner key. The listing holds the global SQLite writer lock, so a third,
// unrelated tenant's request waits behind it.
func TestListFoldersQuadraticInSharingOwners(t *testing.T) {
	n := 3000
	if v := os.Getenv("LIST_OWNERS"); v != "" {
		n, _ = strconv.Atoi(v)
		if n < 4 {
			t.Fatalf("LIST_OWNERS=%s", v)
		}
	}
	small, _ := measureList(t, n/4)
	large, waited := measureList(t, n)
	t.Logf("sharers=%d victimList=%v; sharers=%d victimList=%v bystanderGetFolder=%v", n/4, small, n, large, waited)
	// Four times the owners cost four times the time when linear and sixteen
	// when quadratic, whatever the machine.
	if large > 8*small {
		t.Errorf("listing %d shared folders took %v, but %d took %v", n, large, n/4, small)
	}
	if waited > time.Second {
		t.Errorf("unrelated bystander waited %v for a listing of %d shared folders", waited, n)
	}
}

// measureList times a listing of n owners' shared folders, the fastest of five
// so a stall on the machine doesn't count, and an unrelated tenant's read
// during one.
func measureList(t *testing.T, n int) (list, waited time.Duration) {
	t.Helper()
	s, m := newServer(t)
	victim := ds.Principal{Tenant: "victim", Subject: "bot"}
	bystander := s.Client(ds.Principal{Tenant: "bystander", Subject: "b"})
	bf, _ := mkFolder(t, bystander, ds.Limits{})
	seedOwners(t, s, m, n, &victim)
	vc := s.Client(victim)
	for i := range 5 {
		done := make(chan error, 1)
		var took time.Duration
		go func() {
			start := time.Now()
			got, e := vc.ListFolders(bg)
			took = time.Since(start)
			if e == nil && len(got) != n {
				e = fmt.Errorf("listed %d folders, want %d", len(got), n)
			}
			done <- e
		}()
		if i == 1 {
			time.Sleep(list / 4) // land inside the listing, however fast it is
			start := time.Now()
			if _, e := bystander.GetFolder(bg, bf.ID); e != nil {
				t.Error(e)
			}
			waited = time.Since(start)
		}
		if e := <-done; e != nil {
			t.Fatal(e)
		}
		if i == 0 || took < list {
			list = took
		}
	}
	return list, waited
}
