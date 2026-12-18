package engine

import (
	"iter"
	"maps"
	"path"
)

// scanChanges partitions a scan into paths to reconcile and the unchanged
// physical files outside them. A nil paths means the entire index. Always
// read the live row: uploads may have committed before deletion selection.
type scanChanges struct {
	paths map[string]bool
	files int
	bytes int64
}

func (c scanChanges) entries(r *Replica) iter.Seq2[string, IndexEntry] {
	if c.paths == nil {
		return maps.All(r.index)
	}
	return func(yield func(string, IndexEntry) bool) {
		for p := range c.paths {
			if i, ok := r.index[p]; ok && !yield(p, i) {
				return
			}
		}
	}
}

// A listing owns its direct children only. Removing a directory retires
// its entire old subtree, even if no event named any of its children.
type scanListing struct {
	paths, hashes, dirs []string
}

func (m *scanMemo) listing(local string) *scanListing {
	d := path.Dir(local)
	l := m.listings[d]
	if l == nil {
		l = &scanListing{}
		m.listings[d] = l
	}
	return l
}

// Outside pending, every live row and scan result is an exact pair. Such
// a pair cannot be either end of a move. Invalidate it BEFORE changing
// either side, once even when both the replica and the watcher touch it.
func (m *scanMemo) revisit(p string) {
	if m == nil || m.pending[p] {
		return
	}
	if v, ok := m.out[p]; ok && !v.Directory {
		m.files--
		m.bytes -= v.Size
	}
	m.pending[p] = true
}

// classify accounts for one path at the scan boundary. The scan included
// this exact spelling and kind under these rules, including its ancestors.
// Keep every exception in the next comparison, even in a quiet folder:
// parked uploads, missing entries, aliases and virtual presence can matter
// to a move or deletion elsewhere.
func (m *scanMemo) classify(r *Replica, p string) {
	v, seen := m.out[p]
	i, known := r.index[p]
	if !seen && (!known || i.Deleted) {
		return
	}
	if !seen || !known || i.RemoteOnly || i.Local != v.Local || r.byLocal[i.Local] != p || r.localBlocked(p) || !sameFile(v, i) {
		m.pending[p] = true
		return
	}
	if !v.Directory {
		m.files++
		m.bytes += v.Size
	}
}

func (m *scanMemo) addListings(s *localScan) {
	for d := range s.listed {
		m.dirs[d] = s.ids[d]
		if d != "." {
			l := m.listing(d)
			l.dirs = append(l.dirs, d)
		}
	}
	for d := range s.carried {
		m.dirs[d] = s.ids[d]
		l := m.listing(d)
		l.dirs = append(l.dirs, d)
	}
	for local := range s.next {
		l := m.listing(local)
		l.hashes = append(l.hashes, local)
	}
	for p, v := range s.out {
		l := m.listing(v.Local)
		l.paths = append(l.paths, p)
	}
}

func (s *localScan) retire(d string) {
	if s.carried[d] {
		return
	}
	m := s.scope.memo
	if l := m.listings[d]; l != nil {
		for _, child := range l.dirs {
			s.retire(child)
		}
		for _, local := range l.hashes {
			s.r.compared++
			delete(m.hashes, local)
		}
		for _, p := range l.paths {
			s.r.compared++
			m.revisit(p)
			delete(m.out, p)
		}
		delete(m.listings, d)
	}
	delete(m.dirs, d)
}

// splice replaces only the listings the scan read. The memo stays a whole
// physical tree. The caller gets a separate working set, which it can
// augment with virtual files and hydrated moves without changing the memo.
func (s *localScan) splice() {
	m := s.scope.memo
	s.retire(".")
	m.addListings(s)
	maps.Copy(m.hashes, s.next)
	for p, v := range s.out {
		m.revisit(p)
		m.out[p] = v
	}
	s.changes = scanChanges{paths: m.pending, files: m.files, bytes: m.bytes}
	m.pending = map[string]bool{}
	for p := range s.changes.paths {
		s.r.compared++
		if v, ok := m.out[p]; ok {
			s.out[p] = v
		}
		m.classify(s.r, p)
	}
	m.blocked, m.notes = s.blocked, s.notes
}

// trackSpecial runs at both index mutation sites, including pull rollback.
// The common case has no virtual files, placeholders or awaited winners.
func (r *Replica) trackSpecial(i IndexEntry, add bool) {
	r.lastScanned.revisit(i.Path)
	if m := r.lastScanned; m != nil && i.Directory && i.Local != i.Path {
		m.remapped = true
	}
	if i.Awaiting {
		if add {
			r.awaiting++
		} else {
			r.awaiting--
		}
	}
	if i.Deleted {
		return
	}
	if i.RemoteOnly {
		if add {
			if r.remoteOnlyPaths == nil {
				r.remoteOnlyPaths = map[string]bool{}
			}
			r.remoteOnlyPaths[i.Path] = true
		} else {
			delete(r.remoteOnlyPaths, i.Path)
		}
	}
	if i.Placeholder {
		if add {
			if r.placeholderPaths == nil {
				r.placeholderPaths = map[string]bool{}
			}
			r.placeholderPaths[i.Path] = true
		} else {
			delete(r.placeholderPaths, i.Path)
		}
	}
}
