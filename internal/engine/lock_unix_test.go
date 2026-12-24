//go:build darwin || linux

package engine

import (
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
)

// A process another goroutine starts holds copies of this one's descriptors
// until it execs. A lock closed in that window must still be free, or the next
// attach of the same drive fails with nobody holding it.
func TestClosedLockIsFreeWhileACopyOfItsDescriptorIsOpen(t *testing.T) {
	copyOf := func(t *testing.T, f *os.File) {
		t.Helper()
		fd, e := syscall.Dup(int(f.Fd()))
		if e != nil {
			t.Fatal(e)
		}
		t.Cleanup(func() { _ = syscall.Close(fd) })
	}
	t.Run("state and marker", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "lock")
		for _, lock := range []func(string) (*lockFile, error){lockState, lockExisting, lockState} {
			held, e := lock(path)
			if e != nil {
				t.Fatal(e)
			}
			copyOf(t, held.File)
			if second, e := lockState(path); e == nil {
				second.Close()
				t.Fatal("a held lock was taken twice")
			}
			if e = held.Close(); e != nil {
				t.Fatal(e)
			}
		}
	})
	t.Run("reattached replica", func(t *testing.T) {
		_, client, f, k := idleFolder(t)
		dir, state := t.TempDir(), filepath.Join(t.TempDir(), "state")
		attach := func() *Replica {
			t.Helper()
			r, e := Attach(syncCtx, client(owner), f.ID, k, dir, Options{StateDir: state, Manual: true})
			if e != nil {
				t.Fatal(e)
			}
			return r
		}
		r := attach()
		copyOf(t, r.lock.File)
		copyOf(t, r.rootLock.File)
		if e := r.Close(); e != nil {
			t.Fatal(e)
		}
		if e := attach().Close(); e != nil {
			t.Fatal(e)
		}
	})
	t.Run("admission", func(t *testing.T) {
		dir := t.TempDir()
		stop, forked := startProcesses(t)
		defer stop()
		for n := forked(); forked() < n+20; {
			release, e := attachmentAdmission(dir)
			if e != nil {
				t.Fatalf("a released folder was still locked: %v", e)
			}
			release()
		}
	})
}

// startProcesses starts one process after another until stop is called.
func startProcesses(t *testing.T) (stop func(), started func() int64) {
	t.Helper()
	exe, e := os.Executable()
	if e != nil {
		t.Fatal(e)
	}
	var n atomic.Int64
	quit, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-quit:
				return
			default:
				_ = exec.Command(exe, "-test.run=^$").Run()
				n.Add(1)
			}
		}
	}()
	return func() { close(quit); <-done }, n.Load
}
