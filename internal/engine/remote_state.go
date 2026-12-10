package engine

import "time"

const (
	// fullCheckInterval bounds how long the run loop relies on its listener.
	fullCheckInterval = 5 * time.Minute
	// waitFreshness is how recently a poll must have returned for its version
	// to be relied on. The HTTP transport ends an unchanged poll well within
	// it, so an older one means a stalled connection or a machine that slept.
	waitFreshness = 90 * time.Second
)

// remoteState is what the listener last learned from the authority.
type remoteState struct {
	version  uint64
	answered time.Time
	ok       bool // the last poll returned without an error
	failed   bool // a poll failed and none has returned since
	full     bool // the next pass asks the authority whatever the rest says
}

// wallNow carries no monotonic reading, which would not advance during sleep.
func (r *Replica) wallNow() time.Time { return r.now().Round(0) }

// within reports whether at is less than limit ago. A clock that went
// backwards says nothing about age, so it is not.
func (r *Replica) within(at time.Time, limit time.Duration) bool {
	age := r.wallNow().Sub(at)
	return !at.IsZero() && age >= 0 && age < limit
}

// noteWait records a poll from after that answered version. The caller wakes
// a pass only afterwards, so that pass sees the version.
func (r *Replica) noteWait(after, version uint64, e error) {
	now := r.wallNow()
	r.mu.Lock()
	defer r.mu.Unlock()
	if e != nil {
		r.remote.ok, r.remote.failed, r.remote.full = false, true, true
		return
	}
	if r.remote.failed || version < after {
		r.remote.full = true
	}
	r.remote.ok, r.remote.failed = true, false
	r.remote.version, r.remote.answered = version, now
}

func (r *Replica) requireFull() {
	r.mu.Lock()
	r.remote.full = true
	r.mu.Unlock()
}

// takeFull clears the request before the pass asks anything, so one made
// during the pass is kept for the next.
func (r *Replica) takeFull() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	full := r.remote.full
	r.remote.full = false
	return full
}

// fullDue reports that the periodic check is due. The caller holds syncMu.
func (r *Replica) fullDue() bool { return !r.within(r.lastFull, r.fullInterval) }

// current reports that a pull would have nothing to do: a live poll confirmed
// this replica's version and no local state waits on a pull. Anything in doubt
// is not current. The caller holds syncMu and has read the ignore rules.
func (r *Replica) current() bool {
	r.mu.Lock()
	remote := r.remote
	r.mu.Unlock()
	if !remote.ok || !r.within(remote.answered, waitFreshness) || remote.version > r.version {
		return false
	}
	// A read-only replica keeps asking, so a granted role is noticed promptly.
	if r.version == 0 || !r.writable || r.ignoredChanged || r.adoption || r.allowMassDelete {
		return false
	}
	now := r.now()
	for pid, row := range r.retryRows {
		if pullRetries(row) && !now.Before(r.retryAt[pid]) {
			return false
		}
	}
	for _, v := range r.index {
		if v.Awaiting {
			return false
		}
	}
	return true
}
