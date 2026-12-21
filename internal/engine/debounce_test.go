package engine

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestDebounceDeadline(t *testing.T) {
	newDebounceReplica := func(ctx context.Context, d time.Duration) *Replica {
		return &Replica{
			ctx:     ctx,
			opts:    Options{Debounce: d},
			wake:    make(chan struct{}, 1),
			changed: make(chan struct{}, 1),
		}
	}

	t.Run("quiet settles after debounce", func(t *testing.T) {
		ctx, cancel := context.WithCancel(syncCtx)
		defer cancel()
		r := newDebounceReplica(ctx, 30*time.Millisecond)
		start := time.Now()
		if !r.debounce() {
			t.Fatal("debounce returned false on live ctx")
		}
		if elapsed := time.Since(start); elapsed < 25*time.Millisecond || elapsed > 500*time.Millisecond {
			t.Fatalf("quiet debounce took %s", elapsed)
		}
	})

	t.Run("continuous churn bounded by 10x debounce", func(t *testing.T) {
		ctx, cancel := context.WithCancel(syncCtx)
		defer cancel()
		r := newDebounceReplica(ctx, 25*time.Millisecond) // 10*Debounce = 250ms < 2s
		stopChurn := make(chan struct{})
		defer close(stopChurn)
		go func() {
			tick := time.NewTicker(4 * time.Millisecond)
			defer tick.Stop()
			for {
				select {
				case <-stopChurn:
					return
				case <-tick.C:
					select {
					case r.changed <- struct{}{}:
					default:
					}
				}
			}
		}()
		start := time.Now()
		if !r.debounce() {
			t.Fatal("debounce returned false on live ctx")
		}
		elapsed := time.Since(start)
		if elapsed < 200*time.Millisecond || elapsed > 1200*time.Millisecond {
			t.Fatalf("churn debounce took %s, want ~250ms", elapsed)
		}
	})

	t.Run("continuous churn capped at 2s", func(t *testing.T) {
		ctx, cancel := context.WithCancel(syncCtx)
		defer cancel()
		r := newDebounceReplica(ctx, 300*time.Millisecond) // 10*Debounce = 3s > 2s
		stopChurn := make(chan struct{})
		defer close(stopChurn)
		go func() {
			tick := time.NewTicker(40 * time.Millisecond)
			defer tick.Stop()
			for {
				select {
				case <-stopChurn:
					return
				case <-tick.C:
					select {
					case r.wake <- struct{}{}:
					default:
					}
				}
			}
		}()
		start := time.Now()
		if !r.debounce() {
			t.Fatal("debounce returned false on live ctx")
		}
		elapsed := time.Since(start)
		if elapsed < 1800*time.Millisecond || elapsed > 2800*time.Millisecond {
			t.Fatalf("2s-capped churn debounce took %s, want ~2s (must not wait 3s)", elapsed)
		}
	})

	t.Run("cancel exits promptly", func(t *testing.T) {
		ctx, cancel := context.WithCancel(syncCtx)
		r := newDebounceReplica(ctx, time.Second)
		go func() {
			time.Sleep(20 * time.Millisecond)
			cancel()
		}()
		start := time.Now()
		if r.debounce() {
			t.Fatal("debounce returned true after ctx cancel")
		}
		if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
			t.Fatalf("cancelled debounce took %s", elapsed)
		}
	})

	t.Run("constant local churn does not starve replica passes", func(t *testing.T) {
		s, _ := testServer(t)
		c := s.Client(owner)
		f, k := folderFor(t, c, Limits{})
		dir := filepath.Join(t.TempDir(), "churn")
		r, e := Attach(syncCtx, c, f.ID, k, dir, Options{
			Name:           "churn",
			StateDir:       filepath.Join(t.TempDir(), "state"),
			Debounce:       20 * time.Millisecond, // deadline 200ms
			RescanInterval: time.Hour,
		})
		if e != nil {
			t.Fatal(e)
		}
		defer r.Close()

		stopChurn := make(chan struct{})
		doneChurn := make(chan struct{})
		go func() {
			defer close(doneChurn)
			for i := 0; ; i++ {
				select {
				case <-stopChurn:
					return
				default:
				}
				name := fmt.Sprintf("f-%d.txt", i)
				if err := os.WriteFile(filepath.Join(dir, name), []byte("x"), 0600); err != nil {
					t.Error(err)
					return
				}
				r.noteLocalChange([]watchedPath{{Rel: name}})
				time.Sleep(4 * time.Millisecond)
			}
		}()

		// Even while churn continues every 4ms (< 20ms Debounce), the 200ms
		// debounce deadline forces passes to run and commit files.
		syncedDuringChurn := false
		deadline := time.Now().Add(4 * time.Second)
		for time.Now().Before(deadline) {
			d, err := c.Changes(syncCtx, f.ID, 0)
			if err == nil && len(d.Rows) > 0 {
				syncedDuringChurn = true
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		close(stopChurn)
		<-doneChurn
		if !syncedDuringChurn {
			t.Fatalf("continuous churn starved background passes: %+v", r.Status())
		}
	})
}
