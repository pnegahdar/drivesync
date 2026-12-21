package engine

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"path"
	"sort"
	"strings"
)

type pullStream struct {
	tombs         []any // alternating path IDs and versions, flushed before cursor advancement
	r             *Replica
	local         map[string]LocalFile
	firstError    error
	multiPage     bool
	started       bool
	fullStarted   bool
	hadPrior      bool
	deferOnDemand bool
	seen          map[[32]byte]struct{}
	fullAffected  map[string]bool
	tried         map[string]bool
}

func newPullStream(r *Replica, local map[string]LocalFile) *pullStream {
	return &pullStream{r: r, local: local}
}

func (s *pullStream) recordError(e error) {
	if e != nil && s.firstError == nil {
		s.firstError = e
	}
}

func (s *pullStream) startFull() {
	r := s.r
	s.fullStarted = true
	s.firstError = nil
	if _, e := r.db.Exec("DELETE FROM tombstones"); e != nil {
		r.addError(e)
	}
	s.hadPrior = len(r.index) > 0 || len(r.retryRows) > 0 || len(r.ignoredRows) > 0 || len(r.quarantine) > 0
	if s.hadPrior {
		s.seen = make(map[[32]byte]struct{}, len(r.index))
		s.fullAffected = map[string]bool{}
		for _, set := range []map[string]Row{r.retryRows, r.ignoredRows, r.quarantine} {
			for pid := range set {
				s.fullAffected[pid] = true
			}
		}
	}
}

func (s *pullStream) observeFull(rows []Row) {
	if !s.hadPrior {
		return
	}
	r := s.r
	for _, row := range rows {
		s.seen[indexHash(row.PathID)] = struct{}{}
		for n, set := range []map[string]Row{r.retryRows, r.ignoredRows, r.quarantine} {
			if old, ok := set[row.PathID]; ok && old.Version != row.Version {
				if n == 0 {
					r.dropRetry(row.PathID)
				}
				delete(set, row.PathID)
			}
		}
	}
}

// A Full pull replaces pending state with the current snapshot. Missing indexed
// paths are forgotten when already deleted or get synthetic deletes with base
// zero, accepted below the horizon.
func (s *pullStream) finishFull(d *Delta, affected map[string]bool) error {
	for pid := range s.fullAffected {
		affected[pid] = true
	}
	s.fullAffected = nil
	if !s.hadPrior {
		return nil
	}
	r := s.r
	for n, set := range []map[string]Row{r.retryRows, r.ignoredRows, r.quarantine} {
		for pid := range set {
			if _, ok := s.seen[indexHash(pid)]; !ok {
				if n == 0 {
					r.dropRetry(pid)
				}
				delete(set, pid)
			}
		}
	}
	var forget []string
	for id, p := range r.byID {
		if _, ok := s.seen[id]; ok {
			continue
		}
		if r.index[p].Deleted {
			forget = append(forget, p)
			continue
		}
		d.Rows = append(d.Rows, Row{FolderID: r.folder, PathID: hex.EncodeToString(id[:]), Deleted: true})
	}
	s.seen = nil
	return r.forgetAll(forget)
}

func (r *Replica) planDeferredPlaceholders(metadata map[string]FileMetadata) {
	r.remotePlan = make(map[string]bool, len(metadata))
	patterns := r.patterns()
	for _, m := range metadata {
		if !patterns.ignore(m.Path, m.Directory) {
			r.remotePlan[m.Path] = true
		}
	}
	r.guidesDirty = true
}

func (s *pullStream) materializeInitialPlaceholders(ctx context.Context, batch *pullIndexBatch, affected map[string]bool) error {
	r := s.r
	// Commit the last page before any failed expansion deletes its row directly.
	if err := batch.flush(); err != nil {
		return err
	}
	r.remotePlan = nil
	dirs := map[string]bool{}
	childCount := map[string]int{}
	for p, i := range r.index {
		if i.Deleted {
			continue
		}
		childCount[path.Dir(p)]++
		if i.Directory {
			dirs[p] = true
		}
		for q := path.Dir(p); q != "."; q = path.Dir(q) {
			dirs[q] = true
		}
	}
	for d := range dirs {
		if i, ok := r.index[d]; !ok || i.Deleted {
			childCount[path.Dir(d)]++
		}
	}
	children := map[string][]string{}
	for p, i := range r.index {
		if i.Deleted {
			continue
		}
		if parent := path.Dir(p); childCount[parent] <= r.opts.MaxFolderPlaceholders {
			children[parent] = append(children[parent], p)
		}
	}
	for d := range dirs {
		if i, ok := r.index[d]; !ok || i.Deleted {
			if parent := path.Dir(d); childCount[parent] <= r.opts.MaxFolderPlaceholders {
				children[parent] = append(children[parent], d)
			}
		}
	}
	r.collapsed = map[string]bool{}
	count := 0
	queue := []string{"."}
	var expand []string
	for len(queue) > 0 {
		parent := queue[0]
		queue = queue[1:]
		n := childCount[parent]
		if n > r.opts.MaxFolderPlaceholders || count+n > r.opts.MaxPlaceholders {
			r.collapsed[parent] = true
			continue
		}
		count += n
		list := children[parent]
		sort.Strings(list)
		for _, p := range list {
			if i, ok := r.index[p]; ok && !i.Deleted {
				expand = append(expand, p)
			}
			if dirs[p] {
				queue = append(queue, p)
			}
		}
	}
	children = nil
	dirs = nil
	childCount = nil
	for p := range r.collapsed {
		if p == "." {
			continue
		}
		if _, ok := r.index[p]; ok {
			continue
		}
		if _, e := batch.directory(r.remoteLocal(p, strings.Repeat("0", 64))); e != nil {
			return e
		}
	}
	applied := false
	for _, p := range expand {
		if e := ctx.Err(); e != nil {
			return e
		}
		i, ok := r.index[p]
		if !ok || i.Deleted || !i.RemoteOnly {
			continue
		}
		row := r.contentRow(i)
		meta := i.metadata()
		// apply must see an unknown path, but rollback needs the committed row.
		batch.prior[p] = &i
		r.unremember(p)
		e := r.apply(ctx, row, meta)
		if batch.err != nil {
			return batch.err
		}
		if e == nil {
			delete(r.retryNotes, row.PathID)
			applied = true
			continue
		}
		if de := storeIndex(ctx, r.db, nil, []string{p}); de != nil {
			return fmt.Errorf("%w: %w", errPullIndex, de)
		}
		delete(batch.prior, p) // The deletion is already durable.
		row.Metadata, _ = r.crypto.sealMetadata(row.PathID, meta)
		affected[row.PathID] = true
		if errors.Is(e, ErrIntegrity) {
			delete(r.retryNotes, row.PathID)
			r.quarantine[row.PathID] = row
		} else {
			r.retryLater(row, e)
		}
		if errors.Is(e, errDirectoryPending) {
			continue
		}
		r.addError(fmt.Errorf("remote %s: %w", row.PathID, e))
		s.recordError(e)
	}
	if applied {
		r.retryDependents()
	}
	r.guidesDirty = true
	return nil
}

func (r *Replica) pruneHorizon(horizon uint64) error {
	var expired []string
	for p, i := range r.index {
		if i.Deleted && i.Version <= horizon {
			expired = append(expired, p)
		}
	}
	return r.forgetAll(expired)
}

// Only known junk is disposable. Ignored user content is always retained.
func (r *Replica) removeIgnored(dir string) error {
	if e := r.safe(dir); e != nil {
		return e
	}
	f, e := r.root.Open(dir)
	if e != nil {
		return e
	}
	entries, e := f.ReadDir(-1)
	f.Close()
	if e != nil {
		return e
	}
	for _, entry := range entries {
		p := path.Join(dir, entry.Name())
		if entry.IsDir() || (strings.ToLower(foldPath(entry.Name())) != ".ds_store" && strings.ToLower(foldPath(entry.Name())) != "thumbs.db") {
			continue
		}
		if e = r.safe(p); e != nil {
			return e
		}
		if e = r.root.Remove(p); e != nil {
			return e
		}
		if e = r.syncParent(p); e != nil {
			return e
		}
	}
	return nil
}
