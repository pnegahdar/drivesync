package engine

import (
	"errors"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

type brokenWatcher struct{ e error }

func (w *brokenWatcher) Watch(string, func([]WatchedPath), func()) (func(), bool, error) {
	return func() {}, w.e == nil, w.e
}

// Status.Errors keeps saying why a root is polled through successful passes,
// and stops once a watcher works again.
func TestWatcherFailureStaysInStatus(t *testing.T) {
	s, _ := testServer(t)
	c := s.Client(owner)
	f, k := folderFor(t, c, Limits{})
	d := t.TempDir()
	w := &brokenWatcher{e: errors.New("no watches left")}
	r, e := Attach(syncCtx, c, f.ID, k, filepath.Join(d, "a"), Options{Name: "a", StateDir: filepath.Join(d, "state"), Watcher: w, RescanInterval: time.Hour})
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { r.Close() })
	for range 2 {
		if e := r.Sync(syncCtx); e != nil {
			t.Fatal(e)
		}
	}
	if st := r.Status(); st.Watcher != "polling" || !slices.Equal(st.Errors, []string{"no watches left"}) {
		t.Fatalf("polled root: watcher=%q errors=%q", st.Watcher, st.Errors)
	}
	r.syncMu.Lock()
	w.e = nil
	r.rewatch()
	r.syncMu.Unlock()
	if e := r.Sync(syncCtx); e != nil {
		t.Fatal(e)
	}
	if st := r.Status(); st.Watcher != "external" || len(st.Errors) != 0 {
		t.Fatalf("watched root: watcher=%q errors=%q", st.Watcher, st.Errors)
	}
}
