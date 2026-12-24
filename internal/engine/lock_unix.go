//go:build darwin || linux

package engine

import (
	"os"
	"path/filepath"
	"syscall"
)

// lockFile holds a flock until Close. A process being started by another
// goroutine has a copy of every open descriptor until it execs, and a flock
// lasts while any copy is open, so Close unlocks before it closes: otherwise
// the next lock of the same file can fail with nobody holding it.
type lockFile struct{ *os.File }

func (f *lockFile) Close() error {
	e := syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	if ce := f.File.Close(); e == nil {
		e = ce
	}
	return e
}

func lockOpened(f *os.File, mode int) (*lockFile, error) {
	if e := syscall.Flock(int(f.Fd()), mode|syscall.LOCK_NB); e != nil {
		f.Close()
		return nil, e
	}
	return &lockFile{f}, nil
}

func lockExclusive(f *os.File) (*lockFile, error) { return lockOpened(f, syscall.LOCK_EX) }

func lockState(path string) (*lockFile, error) {
	f, e := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if e != nil {
		return nil, e
	}
	return lockExclusive(f)
}

func openLocalRoot(root *os.Root, p string) (*os.File, error) {
	return root.OpenFile(p, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
}

// Exclusive root/shared ancestors serialize overlapping attachment admission
// across processes. Disjoint roots can still attach concurrently.
func attachmentAdmission(dir string) (func(), error) {
	var held []*lockFile
	release := func() {
		for _, f := range held {
			f.Close()
		}
	}
	for p := dir; ; p = filepath.Dir(p) {
		f, e := os.Open(p)
		if e != nil {
			release()
			return nil, e
		}
		mode := syscall.LOCK_SH
		if p == dir {
			mode = syscall.LOCK_EX
		}
		lock, e := lockOpened(f, mode)
		if e != nil {
			release()
			return nil, e
		}
		held = append(held, lock)
		if p == filepath.Dir(p) {
			break
		}
	}
	return release, nil
}
