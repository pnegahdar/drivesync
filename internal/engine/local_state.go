package engine

import (
	"path"
	"runtime"
	"strings"
	"sync"
	"time"
)

// watcherVouches says whether this platform's watcher reports every change
// under a tree, so a quiet tree needs no rescans. FSEvents does. Linux inotify,
// through fsnotify, has two known holes, so Linux trees are still rescanned
// every RescanInterval until a change verified on Linux closes them:
//   - B1: fsnotify doesn't re-path the watches under a renamed folder. A
//     folder created under the new name gets no watch, and edits in it go
//     unreported.
//   - B2: folders that watchDirectory skips (ignored by .drivesyncignore, or
//     holding a nested attachment's markers) never get a watch once they join
//     the tree.
const watcherVouches = runtime.GOOS == "darwin"

// watchedRescanInterval is the safety net under a watcher that vouches for
// the tree. FSEvents reports every change on a local volume and says when it
// lost events, so this scan only bounds how long an unreported change could go
// unseen if the operating system itself failed to report it (a kernel or
// fseventsd bug, a write the watcher can't see). An hour costs one walk per
// drive per hour, against one per RescanInterval.
const watchedRescanInterval = time.Hour

// lateWake is how far the wall clock may run ahead of the monotonic clock
// across one wait before the run loop treats the gap as sleep or a clock jump.
// The monotonic clock pauses while the computer sleeps; the wall clock does not.
const lateWake = time.Minute

type watchedPath = WatchedPath

// localState is what the watcher vouches for. Guarded by mu.
type localState struct {
	watching bool            // a watcher reports every change under the root
	events   uint64          // changes it reported
	settled  bool            // the last scan found nothing to do locally
	whole    bool            // a change no folder names: lost events, the root, ignore rules or markers
	dirty    map[string]bool // folded local paths of the folders whose entries changed since a scan began; true reads the whole subtree
	rules    *ignoreRules    // ignore rules of the last pass, for the watcher's filter
}

// localWork is what a background pass does with the tree.
type localWork int

const (
	localNone  localWork = iota // the watcher vouches for it: pull only
	localRetry                  // retry due rejections and placeholder fetches by path
	localDirs                   // read the folders the watcher named; carry the rest over
	localWalk                   // walk the whole tree
)

// start runs the watcher, the run loop and the listener of an automatic
// replica.
func (r *Replica) start() {
	r.watch()
	version := r.version
	go r.run()
	go r.listen(version)
}

// watch starts a watcher on the root. Without one that vouches for the tree,
// it is rescanned every RescanInterval.
func (r *Replica) watch() {
	var mu sync.Mutex
	installed, failed := false, false
	r.mu.Lock()
	r.watchError = ""
	r.mu.Unlock()
	failWith := func(err error) {
		if err != nil {
			r.addWatchError(err)
		}
		mu.Lock()
		defer mu.Unlock()
		failed = true
		if installed {
			r.watchFailed()
		}
	}
	onFailure := func() { failWith(nil) }
	var stop func()
	var e error
	kind := "external"
	vouches := false
	if r.opts.Watcher != nil {
		stop, vouches, e = r.opts.Watcher.Watch(r.dir, r.noteLocalChange, onFailure)
	} else {
		stop, kind, e = watchRoot(r.ctx, r.dir, r.noteLocalChange, failWith)
		vouches = watcherVouches && kind != "polling"
	}
	if e != nil {
		r.addWatchError(e)
		if stop != nil {
			stop()
			stop = nil
		}
	}
	mu.Lock()
	defer mu.Unlock()
	r.mu.Lock()
	r.watcherClose = stop
	r.status.Watcher = kind
	r.local.watching = vouches
	r.local.settled = false
	r.mu.Unlock()
	installed = true
	if failed || e != nil {
		r.watchFailed()
	}

}

// addWatchError reports why the root is polled. It stays in Status.Errors
// through successful passes, until the next watch.
func (r *Replica) addWatchError(e error) {
	r.mu.Lock()
	r.watchError = e.Error()
	r.mu.Unlock()
	r.addError(e)
}

// A lost batch needs one scan. A dead stream needs that scan and every
// subsequent poll, even after a scan settles the tree.
func (r *Replica) watchFailed() {
	r.mu.Lock()
	r.local.watching = false
	r.status.Watcher = "polling"
	r.local.whole = true
	r.signalChangeLocked()
	r.mu.Unlock()
}

// rewatch replaces the watcher after the root was reopened or rebound: a
// watch on the old mount or inode sees nothing of the new one. The caller holds
// syncMu.
func (r *Replica) rewatch() {
	r.mu.Lock()
	closeWatch, manual := r.watcherClose, r.status.Watcher == "manual"
	r.watcherClose = nil
	r.local.settled = false
	r.mu.Unlock()
	if closeWatch != nil {
		closeWatch()
	}
	if !manual && r.ctx.Err() == nil {
		r.watch()
	}
}

func (r *Replica) stopWatching() {
	r.mu.Lock()
	closeWatch := r.watcherClose
	r.watcherClose = nil
	r.mu.Unlock()
	if closeWatch != nil {
		closeWatch()
	}
}

// noteLocalChange is the watcher's report that the named paths, or anything
// under the root when paths is nil, may have changed. Each path a scan would
// look at marks its folder, and a folder itself, for the next pass to read;
// the root, the ignore rules and drivesync's markers change what the whole
// tree holds.
func (r *Replica) noteLocalChange(paths []watchedPath) {
	r.mu.Lock()
	relevant := false
	if paths == nil {
		relevant, r.local.whole = true, true
	}
	for _, p := range paths {
		switch {
		case wholeTreePath(p.Rel):
			relevant, r.local.whole = true, true
		case !r.local.rules.ignore(p.Rel, p.Dir):
			relevant = true
			if r.local.dirty == nil {
				r.local.dirty = map[string]bool{}
			}
			if parent := foldPath(path.Dir(p.Rel)); !r.local.dirty[parent] {
				r.local.dirty[parent] = false
			}
			// A folder named itself may have come back from outside the
			// tree with changes the watcher never saw, under its own inode.
			if p.Dir {
				r.local.dirty[foldPath(p.Rel)] = true
			}
		}
	}
	if relevant {
		r.signalChangeLocked()
	}
	r.mu.Unlock()
}

func (r *Replica) signalChangeLocked() {
	r.local.events++
	select {
	case r.changed <- struct{}{}:
	default:
	}
}

// wholeTreePath reports a path whose change can change what a scan sees
// anywhere: the root, the ignore rules file, or a marker. Case-insensitive
// volumes report a name as it was typed.
func wholeTreePath(rel string) bool {
	base := path.Base(rel)
	for _, name := range []string{".", ".drivesyncignore", rootMarker, stateMarker} {
		if strings.EqualFold(base, name) {
			return true
		}
	}
	return false
}

// watchRules gives the watcher's filter the rules a pass is about to scan
// with. A path they newly stop ignoring changed before that scan began, so the
// scan sees it. The caller holds syncMu.
func (r *Replica) watchRules(rules *ignoreRules) {
	r.mu.Lock()
	r.local.rules = rules
	r.mu.Unlock()
}

// reschedule makes the run loop recompute its next deadline, for one set
// outside a pass: a failed poll, or a fetch's retry.
func (r *Replica) reschedule() {
	select {
	case r.rescheduled <- struct{}{}:
	default:
	}
}

// requireScan makes the next pass scan the whole tree whatever the watcher
// says.
func (r *Replica) requireScan() {
	r.mu.Lock()
	r.local.settled = false
	r.mu.Unlock()
}

// vouched reports that nothing changed locally since a scan found nothing to
// do: a watcher sees the whole tree, has reported nothing since, and the
// safety-net scan isn't due. The caller holds syncMu.
func (r *Replica) vouched() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.trustedLocked() && len(r.local.dirty) == 0
}

// trustedLocked reports that the watcher named every change since a settled
// scan and the safety-net scan isn't due. The caller holds syncMu and mu.
func (r *Replica) trustedLocked() bool {
	l := &r.local
	return l.watching && l.settled && !l.whole && r.within(r.lastScan, watchedRescanInterval)
}

// localDue checks coverage and takes the named folders under the same lock.
// Events from then on belong to the next pass. The caller holds syncMu.
func (r *Replica) localDue(background bool) (localWork, map[string]bool) {
	r.mu.Lock()
	if background {
		// A timer or startup can beat a queued watcher wake. This pass
		// takes its changes, so don't let it trigger a second walk.
		select {
		case <-r.changed:
		default:
		}
	}
	trusted := background && r.trustedLocked() && !r.adoption && !r.allowMassDelete
	dirty := r.local.dirty
	r.local.dirty = nil
	r.local.whole = false
	r.mu.Unlock()
	switch {
	case !trusted:
		return localWalk, nil
	case len(dirty) > 0:
		return localDirs, dirty
	case r.localRetryDue():
		return localRetry, nil
	}
	return localNone, nil
}

// noteScan records a whole-tree scan. A scan that found work or failed
// leaves the tree unsettled, so the next pass looks again. The caller holds
// syncMu.
func (r *Replica) noteScan(started time.Time, settled bool) {
	r.lastScan = started
	r.mu.Lock()
	r.local.settled = settled
	r.mu.Unlock()
}

// localRetryDue reports a local retry whose time came since the last pass
// began: an upload the authority refused for quota, access or transfer, or a
// placeholder's fetch, which hydration retries. A remote row's retry is the
// pull's. The caller holds syncMu.
func (r *Replica) localRetryDue() bool {
	now := r.wallNow()
	due := func(at time.Time) bool { return at.After(r.lastPass) && !now.Before(at) }
	for pid, at := range r.retryAt {
		if row, ok := r.retryRows[pid]; ok && !pullRetries(row) && due(at) {
			return true
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, v := range r.rejected {
		if v.retry && due(v.RetryAt) {
			return true
		}
	}
	return false
}

// dueRejections returns the rejected uploads whose retry came since the last
// pass began, as files to inspect again. The caller holds syncMu.
func (r *Replica) dueRejections() map[string]string {
	now := r.wallNow()
	out := map[string]string{}
	r.mu.Lock()
	defer r.mu.Unlock()
	for p, v := range r.rejected {
		if v.retry && v.RetryAt.After(r.lastPass) && !now.Before(v.RetryAt) {
			out[p] = v.Local
		}
	}
	return out
}

// untilDue is how long the run loop may wait before a background pass has
// something to do; zero means now. Work left over, an unwatched tree or an
// unproven remote state comes back every RescanInterval. Otherwise only the
// clock's own deadlines remain: retries, the periodic authority check, a poll
// gone stale, and the safety-net scan. The caller holds syncMu.
func (r *Replica) untilDue() time.Duration {
	now := r.wallNow()
	next := now.Add(watchedRescanInterval)
	soon := r.lastPass.Add(r.opts.RescanInterval)
	due := func(at time.Time) {
		// A deadline the last pass already began after was its to meet; if it
		// is still in the past, that pass failed, and the next try waits.
		if !at.After(r.lastPass) {
			at = soon
		}
		if at.Before(next) {
			next = at
		}
	}
	r.mu.Lock()
	remote := r.remote
	r.mu.Unlock()
	if r.vouched() {
		due(r.lastScan.Add(watchedRescanInterval))
	} else {
		due(soon)
	}
	if remote.full || !r.current() {
		due(soon)
	} else {
		due(r.lastFull.Add(r.fullInterval))
		due(remote.answered.Add(waitFreshness))
	}
	for _, at := range r.retryAt {
		if at.After(r.lastPass) {
			due(at)
		}
	}
	r.mu.Lock()
	for _, v := range r.rejected {
		if v.retry && v.RetryAt.After(r.lastPass) {
			due(v.RetryAt)
		}
	}
	r.mu.Unlock()
	return max(next.Sub(now), 0)
}

// run passes when the watcher, the listener or Retry says something changed,
// and otherwise only when a deadline in untilDue comes. A quiet drive under a
// watcher neither scans nor asks the authority between them.
func (r *Replica) run() {
	defer close(r.done)
	_ = r.syncPass(r.ctx, true)
	for r.ctx.Err() == nil {
		r.syncMu.Lock()
		wait := r.untilDue()
		r.syncMu.Unlock()
		if wait > 0 {
			wall, mono := r.wallNow(), r.mono()
			pass := true
			select {
			case <-r.ctx.Done():
				return
			case <-r.after(wait):
				pass = false // recheck: a poll may have pushed the deadline out
			case <-r.rescheduled:
				pass = false
			case <-r.wake:
			case <-r.changed:
			}
			if r.wallNow().Sub(wall) > r.mono().Sub(mono)+lateWake {
				// The computer slept or the clock jumped. Events across
				// either are not to be relied on.
				r.requireScan()
				pass = true
			}
			if !pass {
				continue
			}
			if !r.debounce() {
				return
			}
		}
		_ = r.syncPass(r.ctx, true)
	}
}

// debounce waits until neither the watcher nor the listener has spoken for
// Debounce, or at most min(10*Debounce, 2s) so continuous churn cannot starve
// passes. It reports false once the replica closes.
func (r *Replica) debounce() bool {
	limit := min(10*r.opts.Debounce, 2*time.Second)
	deadline := time.Now().Add(limit)
	timer := time.NewTimer(min(r.opts.Debounce, limit))
	defer timer.Stop()
	for {
		select {
		case <-r.ctx.Done():
			return false
		case <-r.wake:
		case <-r.changed:
		case <-timer.C:
			return true
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return true
		}
		timer.Reset(min(r.opts.Debounce, remaining))
	}
}
