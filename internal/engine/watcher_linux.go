//go:build linux

package engine

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"

	"github.com/fsnotify/fsnotify"
)

var errInotifyWatchLimit = errors.New("inotify watch limit reached (fs.inotify.max_user_watches)")

var (
	watchAdd     = func(w *fsnotify.Watcher, p string) error { return w.Add(p) }
	watchWalk    = filepath.WalkDir
	watchCompile = defaultWatchCompile
	watchCreated func(*fsnotify.Watcher)
)

func watchDirectory(ctx context.Context, dir string, changed func([]watchedPath), failed func()) (func(), string, error) {
	return watchRoot(ctx, dir, changed, func(error) {
		if failed != nil {
			failed()
		}
	})
}

// watchRoot reports path-scoped inotify events and nil on queue overflow,
// re-watching moved directory subtrees on rename and switching to polling when
// the inotify watch limit is reached. Linux trees still keep the RescanInterval
// fallback: see watcherVouches.
func watchRoot(ctx context.Context, dir string, changed func([]watchedPath), failed func(error)) (func(), string, error) {
	dir = filepath.Clean(dir)
	rootInfo, e := os.Lstat(dir)
	if e != nil {
		return nil, "polling", e
	}
	w, e := fsnotify.NewWatcher()
	if e != nil {
		if isWatchLimit(e) {
			return nil, "polling", errInotifyWatchLimit
		}
		return nil, "polling", e
	}
	if hook := watchCreated; hook != nil {
		hook(w)
	}
	rootDev := device(rootInfo)
	rules := watchCompile(dir)

	var stopping atomic.Bool
	var closeOnce, failOnce sync.Once
	closeWatcher := func() {
		closeOnce.Do(func() { _ = w.Close() })
	}
	failLimit := func() {
		closeWatcher()
		if !stopping.Load() && ctx.Err() == nil && failed != nil {
			failOnce.Do(func() { failed(errInotifyWatchLimit) })
		}
	}

	add := func(p string) bool {
		p = filepath.Clean(p)
		if rel, ok := watchRel(dir, p); !ok || (rel != "." && rules.ignore(rel, true)) {
			return true
		}
		we := watchWalk(p, func(p string, d fs.DirEntry, e error) error {
			if e != nil || !d.IsDir() {
				return nil
			}
			info, ie := d.Info()
			if ie != nil {
				return nil
			}
			if device(info) != rootDev {
				return fs.SkipDir
			}
			rel, ok := watchRel(dir, p)
			if !ok {
				return fs.SkipDir
			}
			if rel != "." {
				if rules.ignore(rel, true) {
					return fs.SkipDir
				}
				if _, e := os.Lstat(filepath.Join(p, rootMarker)); e == nil {
					return fs.SkipDir
				}
				if _, e := os.Lstat(filepath.Join(p, stateMarker)); e == nil {
					return fs.SkipDir
				}
			}
			if err := watchAdd(w, p); isWatchLimit(err) {
				return errInotifyWatchLimit
			}
			return nil
		})
		if errors.Is(we, errInotifyWatchLimit) {
			failLimit()
			return false
		}
		return true
	}

	if !add(dir) {
		return func() {}, "polling", nil
	}

	overflow := make(chan struct{}, 1)
	go func() {
		for err := range w.Errors {
			if errors.Is(err, fsnotify.ErrEventOverflow) || err != nil {
				select {
				case overflow <- struct{}{}:
				default:
				}
			}
		}
	}()

	removeSubtree := func(prefix string) bool {
		prefix = filepath.Clean(prefix)
		removed := false
		for _, p := range w.WatchList() {
			if sameOrUnder(p, prefix) {
				_ = w.Remove(p)
				removed = true
			}
		}
		return removed
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-ctx.Done():
				closeWatcher()
				return
			case <-overflow:
				if stopping.Load() {
					return
				}
				changed(nil)
			case event, ok := <-w.Events:
				if !ok || stopping.Load() {
					return
				}
				rel, ok := watchRel(dir, event.Name)
				if !ok {
					changed(nil)
					continue
				}
				if strings.EqualFold(rel, ".drivesyncignore") {
					rules = watchCompile(dir)
					// Newly included directories emit no Create event.
					if !add(dir) {
						return
					}
				}
				wasDir := false
				if event.Op.Has(fsnotify.Rename) {
					wasDir = removeSubtree(event.Name)
				}
				info, le := os.Lstat(event.Name)
				statDir := le == nil && info.IsDir()
				if event.Op.Has(fsnotify.Create) && statDir {
					if !add(event.Name) {
						return
					}
				}
				if stopping.Load() {
					return
				}
				changed([]watchedPath{{Rel: rel, Dir: statDir || wasDir}})
			}
		}
	}()

	stop := func() {
		stopping.Store(true)
		closeWatcher()
		<-done
	}
	return stop, "inotify", nil
}

func isWatchLimit(err error) bool {
	return errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EMFILE)
}

func watchRel(dir, p string) (string, bool) {
	rel, e := filepath.Rel(dir, p)
	if e != nil {
		return "", false
	}
	rel = filepath.ToSlash(rel)
	if rel == ".." || strings.HasPrefix(rel, "../") {
		return "", false
	}
	return rel, true
}

func sameOrUnder(p, prefix string) bool {
	if p == prefix {
		return true
	}
	if prefix == string(filepath.Separator) {
		return strings.HasPrefix(p, prefix)
	}
	return strings.HasPrefix(p, prefix+string(filepath.Separator))
}

func defaultWatchCompile(dir string) *ignoreRules {
	return compileIgnoreRules(watchPatterns(dir), "")
}

func watchPatterns(dir string) []string {
	p := filepath.Join(dir, ".drivesyncignore")
	info, e := os.Lstat(p)
	if e != nil || !info.Mode().IsRegular() {
		return nil
	}
	f, e := os.OpenFile(p, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if e != nil {
		return nil
	}
	defer f.Close()
	b, e := io.ReadAll(io.LimitReader(f, 64*1024))
	if e != nil {
		return nil
	}
	return strings.Split(string(b), "\n")
}
