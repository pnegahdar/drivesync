package sharing

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"sync"
	"testing"
	"time"

	ds "github.com/pnegahdar/drivesync/internal/engine"
)

func overCap(e error) bool {
	var l *ds.LimitError
	return errors.As(e, &l) && l.Limit == "folder bytes"
}

type oneByte struct{ r io.Reader }

func (o oneByte) Read(p []byte) (int, error) { return o.r.Read(p[:1]) }

// A writer trickling bytes must not saturate the writer connection that every
// tenant shares by renewing its ticket on each Read. The collector runs as it
// does in production: a canceled upload stays charged until its blob is gone.
func TestRenewalWriteAmplification(t *testing.T) {
	s := newServer(t)
	ctx, cancel := context.WithCancel(bg)
	collected := make(chan error, 1)
	go func() { collected <- s.Run(ctx, 5*time.Millisecond) }()
	defer func() {
		cancel()
		if e := <-collected; !errors.Is(e, context.Canceled) {
			t.Error(e)
		}
	}()
	attacker := s.Client(ds.Principal{Tenant: "evil", Subject: "a"})
	af, _ := mkFolder(t, attacker, ds.Limits{MaxTotalBytes: 1 << 20, MaxRows: 1000})
	victim := s.Client(ds.Principal{Tenant: "victim", Subject: "v"})
	vf, vk := mkFolder(t, victim, ds.Limits{})
	measure := func() time.Duration {
		var out []time.Duration
		for i := 0; i < 15; i++ {
			start := time.Now()
			putFile(t, victim, vf, vk, fmt.Sprintf("f%d-%d", time.Now().UnixNano(), i), 0, []byte("x"))
			out = append(out, time.Since(start))
		}
		sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
		return out[len(out)/2]
	}
	base := measure()
	const n = 3000
	var wg sync.WaitGroup
	var elapsed time.Duration
	stop := make(chan struct{})
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				tk, e := attacker.Reserve(bg, af.ID, ds.UploadRequest{PathID: fmt.Sprintf("%064x", w+1), SealedSize: n})
				if overCap(e) {
					// Canceling outran the collector. Its garbage still counts.
					time.Sleep(time.Millisecond)
					continue
				}
				if e != nil {
					t.Error(e)
					return
				}
				start := time.Now()
				attacker.Upload(bg, af.ID, tk, oneByte{bytes.NewReader(make([]byte, n))})
				if w == 0 && elapsed == 0 {
					elapsed = time.Since(start)
				}
				attacker.CancelUpload(bg, af.ID, tk.ID)
			}
		}(w)
	}
	time.Sleep(300 * time.Millisecond)
	during := measure()
	close(stop)
	wg.Wait()
	t.Logf("a %d-byte upload read 1 byte at a time took %v; victim median put: %v idle -> %v with 4 trickling uploads (x%.0f)",
		n, elapsed, base, during, float64(during)/float64(base))
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		f, e := attacker.GetFolder(bg, af.ID)
		if e != nil {
			t.Fatal(e)
		}
		if f.Usage == (ds.Usage{}) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("canceled uploads still charged: %+v", f.Usage)
		}
	}
}

// A canceled upload's stored bytes count against the cap until the collector
// deletes them, so canceling can't get around the cap. Then all of it returns.
func TestCanceledUploadsReturnTheirQuotaOnceCollected(t *testing.T) {
	const size, fit = 3000, 4
	s := newServer(t)
	c := s.Client(ds.Principal{Tenant: "t", Subject: "a"})
	f, _ := mkFolder(t, c, ds.Limits{MaxTotalBytes: fit * (size + ds.RowCost), MaxRows: 100})
	request := ds.UploadRequest{PathID: fmt.Sprintf("%064x", 1), SealedSize: size}
	check := func(want ds.Usage) {
		t.Helper()
		got, e := c.GetFolder(bg, f.ID)
		if e != nil || got.Usage != want {
			t.Fatalf("usage %+v, want %+v (%v)", got.Usage, want, e)
		}
	}
	for round := range 3 {
		var blobs []string
		for range fit {
			tk, e := c.Reserve(bg, f.ID, request)
			if e != nil {
				t.Fatal(round, e)
			}
			if e = c.Upload(bg, f.ID, tk, bytes.NewReader(make([]byte, size))); e != nil {
				t.Fatal(e)
			}
			if e = c.CancelUpload(bg, f.ID, tk.ID); e != nil {
				t.Fatal(e)
			}
			blobs = append(blobs, tk.BlobID)
		}
		check(ds.Usage{Bytes: fit * (size + ds.RowCost), GarbageRows: fit})
		if _, e := c.Reserve(bg, f.ID, request); !overCap(e) {
			t.Fatal("stored bytes of canceled uploads escaped the cap", e)
		}
		if e := s.CollectGarbage(bg); e != nil {
			t.Fatal(e)
		}
		check(ds.Usage{})
		for _, blob := range blobs {
			if _, e := s.Blobs.Size(bg, f.ID, blob); !errors.Is(e, os.ErrNotExist) {
				t.Fatal("charge released while the blob is still stored", e)
			}
		}
	}
	// A reservation that never stored bytes costs nothing once canceled.
	tk, e := c.Reserve(bg, f.ID, request)
	if e != nil {
		t.Fatal(e)
	}
	if e = c.CancelUpload(bg, f.ID, tk.ID); e != nil {
		t.Fatal(e)
	}
	check(ds.Usage{})
}
