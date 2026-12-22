package engine

import (
	"context"
	"errors"
	"os"
	"path"
	"sort"
	"strings"
)

// Entry is one path the replica tracks, read from local state without the network.
type Entry struct {
	Path        string
	Size        int64
	Directory   bool
	Placeholder bool
}

// FetchResult reports one Fetch.
type FetchResult struct {
	// Fetched lists the placeholders this call downloaded; Bytes is their plaintext size.
	Fetched []string
	Bytes   int64
	// Present counts matched files that were already downloaded.
	Present int
	// Unmatched lists patterns that matched no tracked file.
	Unmatched []string
	Failed    []Rejection
}

type entryPattern struct {
	text string
	glob []string
}

type entryPatterns []entryPattern

func prepareEntryPattern(p string) entryPattern {
	pattern := entryPattern{text: p}
	if strings.ContainsAny(p, "*?[\\") {
		pattern.glob = strings.Split(p, "/")
	}
	return pattern
}

func normalizePatterns(patterns []string) (entryPatterns, error) {
	out := make(entryPatterns, len(patterns))
	for i, raw := range patterns {
		if raw == "." || raw == "./" {
			out[i].text = "."
			continue
		}
		p := strings.TrimSuffix(strings.TrimPrefix(raw, "./"), "/")
		if p == "." || p == "" {
			return nil, ErrInvalid
		}
		if _, e := path.Match(strings.ReplaceAll(p, "**", "*"), "check"); e != nil {
			return nil, ErrInvalid
		}
		check := strings.NewReplacer("*", "x", "?", "x").Replace(p)
		if _, e := NormalizePath(check); e != nil {
			return nil, e
		}
		out[i] = prepareEntryPattern(p)
	}
	return out, nil
}

// Keep the unfiltered scan cheap by letting the caller inline the empty check.
func (patterns entryPatterns) selects(name string, matched []bool) bool {
	return len(patterns) == 0 || patterns.matches(name, matched)
}

// Entries needs only the first hit. Fetch also records every matching
// pattern across entries, including duplicates and overlapping subtrees.
func (patterns entryPatterns) matches(name string, matched []bool) bool {
	var parts []string
	selected := false
	for i, pattern := range patterns {
		// Even a glob can be a literal file or directory name.
		p := pattern.text
		hit := p == "." || name == p ||
			(len(name) > len(p) && name[len(p)] == '/' && strings.HasPrefix(name, p))
		if !hit && pattern.glob != nil {
			if parts == nil {
				parts = strings.Split(name, "/")
			}
			hit = globPath(pattern.glob, parts)
		}
		if hit {
			if matched == nil {
				return true
			}
			matched[i] = true
			selected = true
		}
	}
	return selected
}

// Entries lists tracked paths matching patterns: an exact path, a folder (its
// whole subtree), or a glob with * ? [] and **. No patterns lists everything.
// Results are sorted by path.
func (r *Replica) Entries(patterns ...string) ([]Entry, error) {
	normalized, e := normalizePatterns(patterns)
	if e != nil {
		return nil, e
	}
	r.syncMu.Lock()
	defer r.syncMu.Unlock()
	if e = r.ctx.Err(); e != nil {
		return nil, e
	}
	out := []Entry{}
	for _, i := range r.index {
		if i.Deleted || !normalized.selects(i.Path, nil) {
			continue
		}
		size := i.Size
		if !i.Placeholder && !i.Directory {
			if e = r.safe(i.Local); e != nil {
				return nil, e
			}
			info, se := r.root.Lstat(i.Local)
			if errors.Is(se, os.ErrNotExist) {
				continue
			}
			if se != nil {
				return nil, se
			}
			if !info.Mode().IsRegular() {
				continue
			}
			size = info.Size()
		}
		out = append(out, Entry{Path: i.Path, Size: size, Directory: i.Directory, Placeholder: i.Placeholder})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	return out, nil
}

type fetchFlight struct {
	done chan struct{}
	err  error
}

// Fetch claims paths under syncMu, transfers without it, then validates the
// index version and inode again under the lock before publishing plaintext.
func (r *Replica) Fetch(ctx context.Context, patterns ...string) (FetchResult, error) {
	result := FetchResult{}
	normalized, e := normalizePatterns(patterns)
	if e != nil {
		return result, e
	}
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(r.ctx, cancel)
	defer func() { stop(); cancel() }()
	r.syncMu.Lock()
	if e = r.ctx.Err(); e != nil {
		r.syncMu.Unlock()
		return result, e
	}
	if e = r.validRoot(); e != nil {
		r.syncMu.Unlock()
		return result, e
	}
	if e = r.prepareGuides(); e != nil {
		r.syncMu.Unlock()
		return result, e
	}
	if e = r.prepareRemoteOnly(ctx, nil); e != nil {
		r.syncMu.Unlock()
		return result, e
	}
	if r.fetching == nil {
		r.fetching = map[string]*fetchFlight{}
	}
	claimed := []IndexEntry{}
	owned := map[string]*fetchFlight{}
	joined := map[string]*fetchFlight{}
	matched := make([]bool, len(patterns))
	if batchErr := r.withPullBatch(ctx, func() error {
		for _, i := range r.index {
			if e = ctx.Err(); e != nil {
				break // The common cancellation path releases all claims already made.
			}
			if i.Deleted || !normalized.selects(i.Path, matched) {
				continue
			}
			if i.Directory {
				if i.RemoteOnly {
					if r.patterns().ignore(i.Local, true) {
						result.Failed = append(result.Failed, Rejection{Path: i.Path, Reason: "path is ignored"})
						continue
					}
					if e = r.materializeDirectory(i); e != nil {
						result.Failed = append(result.Failed, Rejection{Path: i.Path, Reason: e.Error()})
					}
				}
				continue
			}
			if !i.Placeholder {
				result.Present++
				continue
			}
			if r.patterns().ignore(i.Local, false) {
				result.Failed = append(result.Failed, Rejection{Path: i.Path, Reason: "path is ignored"})
				continue
			}
			if !r.fetchTargetUnchanged(i, i.Local) {
				result.Failed = append(result.Failed, Rejection{Path: i.Path, Reason: "placeholder was removed or replaced"})
				continue
			}
			row := r.contentRow(i)
			if q, ok := r.quarantine[row.PathID]; ok && q.Version == i.Version {
				result.Failed = append(result.Failed, Rejection{Path: i.Path, Reason: "remote content quarantined; Retry to try again"})
				continue
			}
			if r.now().Before(r.retryAt[row.PathID]) {
				result.Failed = append(result.Failed, Rejection{Path: i.Path, Reason: "download retry backoff", RetryAt: r.retryAt[row.PathID]})
				continue
			}
			if f, ok := r.fetching[i.Path]; ok {
				joined[i.Path] = f
				continue
			}
			flight := &fetchFlight{done: make(chan struct{})}
			r.fetching[i.Path] = flight
			owned[i.Path] = flight
			claimed = append(claimed, i)
		}
		return nil
	}); batchErr != nil {
		for p, f := range owned {
			f.err = batchErr
			delete(r.fetching, p)
			close(f.done)
		}
		r.syncMu.Unlock()
		return result, batchErr
	}
	r.syncMu.Unlock()
	for n, ok := range matched {
		if !ok {
			result.Unmatched = append(result.Unmatched, patterns[n])
		}
	}
	sort.Slice(claimed, func(i, j int) bool { return claimed[i].Path < claimed[j].Path })
	r.hydrateBatches(ctx, claimed, true, func(i IndexEntry, s stagedDownload) {
		r.syncMu.Lock()
		e := r.publishPlaceholder(ctx, i, i.Local, s)
		// A concurrent sync may have refreshed the placeholder. Recollect once.
		next, ok := r.index[i.Path]
		retry := errors.Is(e, ErrBusy) && ok && next.Placeholder && next.Version != i.Version
		if errors.Is(e, ErrBusy) && ok && !next.Placeholder && !next.Deleted {
			e = nil
		}
		r.syncMu.Unlock()
		if retry {
			fresh := r.stage(ctx, r.contentRow(next))
			r.syncMu.Lock()
			e = r.publishPlaceholder(ctx, next, next.Local, fresh)
			r.syncMu.Unlock()
			fresh.cleanup()
			i = next
		}
		r.syncMu.Lock()
		flight := owned[i.Path]
		flight.err = e
		delete(r.fetching, i.Path)
		delete(owned, i.Path)
		close(flight.done)
		if e != nil {
			r.placeholderRetry(i, e)
		}
		r.syncMu.Unlock()
		if e == nil {
			result.Fetched = append(result.Fetched, i.Path)
			result.Bytes += i.Size
		} else {
			result.Failed = append(result.Failed, Rejection{Path: i.Path, Reason: e.Error()})
		}
	})
	// Cancellation also releases claims that never entered the bounded window.
	r.syncMu.Lock()
	for p, f := range owned {
		f.err = ctx.Err()
		if f.err == nil {
			f.err = ErrBusy
		}
		delete(r.fetching, p)
		close(f.done)
		result.Failed = append(result.Failed, Rejection{Path: p, Reason: f.err.Error()})
	}
	r.mu.Lock()
	r.status.Quarantined = r.quarantinedStatus()
	r.mu.Unlock()
	if r.ctx.Err() == nil {
		if e := r.refreshGuides(); e != nil {
			r.addError(e)
		}
		_ = r.persistStatus()
	}
	r.syncMu.Unlock()
	for p, f := range joined {
		select {
		case <-ctx.Done():
			return result, ctx.Err()
		case <-f.done:
			if f.err == nil {
				result.Present++
			} else {
				result.Failed = append(result.Failed, Rejection{Path: p, Reason: f.err.Error()})
			}
		}
	}
	sort.Strings(result.Fetched)
	sort.Slice(result.Failed, func(i, j int) bool { return result.Failed[i].Path < result.Failed[j].Path })
	return result, ctx.Err()
}

func (r *Replica) quarantinedStatus() []QuarantinedRow {
	out := make([]QuarantinedRow, 0, len(r.quarantine))
	for _, row := range r.quarantine {
		m, _ := r.crypto.openMetadata(row)
		if len(row.Metadata) == 0 {
			m.Path = r.byID[indexHash(row.PathID)]
		}
		out = append(out, QuarantinedRow{Path: m.Path, PathID: row.PathID, Version: row.Version})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].PathID < out[j].PathID })
	return out
}
