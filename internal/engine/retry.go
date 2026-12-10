package engine

import (
	"errors"
	"fmt"
	"sort"
	"time"
)

// maxRetryDelay bounds the wait between tries of a remote row that keeps
// failing, unless RetryInterval is longer. Retry (RetryRejected) tries every
// row again at once.
const maxRetryDelay = 10 * time.Minute

// directoryWaits is how many passes a directory delete waits for its tracked
// children's own rows before live children keep it, untracked.
const directoryWaits = 3

// retryNote is why a remote row waits: the passes in a row it failed and the
// last error. gen is the pass of the last counted failure, so the two pulls of
// one pass count once. dependent marks a row waiting on other rows (a
// directory on its children, a create on an old spelling's delete), retried as
// soon as another row applies.
type retryNote struct {
	Version   uint64
	Failures  int
	Reason    string
	gen       uint64
	dependent bool
}

// pullRetries reports that a pull retries row. A placeholder's failed fetch
// keeps only its content row, which hydration and Fetch retry instead.
func pullRetries(row Row) bool { return row.Deleted || len(row.Metadata) > 0 }

// retryLater keeps a remote row that failed to apply and schedules its next
// try. A busy path, a local obstacle, or a directory waiting for its children
// first retries on the next pass; transfers first wait RetryInterval. Each
// further failing pass doubles the wait up to maxRetryDelay, so a row that
// cannot apply neither stalls silently nor keeps the replica asking the
// authority on every pass. A planned one-pass wait is no failure. The caller
// holds syncMu.
func (r *Replica) retryLater(row Row, e error) {
	pid := row.PathID
	r.retryRows[pid] = row
	if errors.Is(e, errMissingDeferred) {
		delete(r.retryAt, pid)
		return
	}
	n := r.retryNotes[pid]
	if n.Version != row.Version {
		n = retryNote{Version: row.Version}
	}
	if n.Failures == 0 || n.gen != r.generation {
		n.Failures++
		n.gen = r.generation
	}
	n.Reason = e.Error()
	n.dependent = errors.Is(e, errDirectoryPending) || errors.Is(e, ErrBusy)
	r.retryNotes[pid] = n
	immediate := errors.Is(e, errDirectoryPending) || !isTransferError(e) && !errors.Is(e, errAfterDownload)
	if d := r.retryDelay(n.Failures, immediate); d > 0 {
		r.retryAt[pid] = r.wallNow().Add(d)
	} else {
		delete(r.retryAt, pid)
	}
}

func (r *Replica) retryDelay(failures int, immediate bool) time.Duration {
	if immediate {
		failures--
	}
	if failures <= 0 {
		return 0
	}
	d := r.opts.RetryInterval
	for i := 1; i < failures && d < maxRetryDelay; i++ {
		d *= 2
	}
	return max(min(d, maxRetryDelay), r.opts.RetryInterval)
}

// retryDependents makes rows waiting on other rows due again after a row
// applied, so the pass's final pull tries them instead of their backoff.
func (r *Replica) retryDependents() {
	for pid := range r.retryRows {
		if r.retryNotes[pid].dependent {
			delete(r.retryAt, pid)
		}
	}
}

// dropRetry forgets a remote row's retry state once it applied or moved.
func (r *Replica) dropRetry(pid string) {
	delete(r.retryRows, pid)
	delete(r.retryAt, pid)
	delete(r.retryNotes, pid)
}

// waitingErrors names each remote row still waiting to apply, so a successful
// pass keeps them visible in Status.Errors. The caller holds syncMu.
func (r *Replica) waitingErrors() []string {
	var out []string
	for pid, row := range r.retryRows {
		n, ok := r.retryNotes[pid]
		if !ok || n.Version != row.Version {
			continue
		}
		what := "change to " + pid
		if row.Deleted {
			what = "delete of " + pid
			if p, ok := r.byID[indexHash(pid)]; ok {
				what = "delete of " + p
			}
		} else if m, e := OpenMetadata(r.key, r.folder, row); e == nil {
			what = "change to " + m.Path
		}
		when := "on the next pass"
		if at := r.retryAt[pid]; !at.IsZero() {
			when = "at " + at.Format(time.RFC3339)
		}
		out = append(out, fmt.Sprintf("remote %s not applied after %d tries: %s; retrying %s", what, n.Failures, n.Reason, when))
	}
	sort.Strings(out)
	if len(out) > 20 {
		out = append(out[:19], fmt.Sprintf("%d more remote changes waiting to apply", len(out)-19))
	}
	return out
}
