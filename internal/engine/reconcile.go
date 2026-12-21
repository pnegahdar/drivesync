package engine

import (
	"path"
	"strings"
)

// A Full pull replaces pending state with the current snapshot. Missing indexed
// paths get synthetic deletes with base zero, accepted below the horizon.
func (r *Replica) reconcileFull(d *Delta) error {
	present := map[string]Row{}
	r.tombstones = map[string]uint64{}
	if _, e := r.db.Exec("DELETE FROM tombstones"); e != nil {
		r.addError(e)
	}
	for _, row := range d.Rows {
		present[row.PathID] = row
	}
	for n, set := range []map[string]Row{r.retryRows, r.ignoredRows, r.quarantine} {
		for pid, row := range set {
			current, ok := present[pid]
			if !ok || current.Version != row.Version {
				if n == 0 {
					r.dropRetry(pid)
				}
				delete(set, pid)
			}
		}
	}
	var entries []IndexEntry
	for p, i := range r.index {
		pid, _ := r.crypto.pathID(p)
		if _, ok := present[pid]; ok {
			continue
		}
		if i.Deleted {
			i.Version = 0
			entries = append(entries, i)
			continue
		}
		d.Rows = append(d.Rows, Row{FolderID: r.folder, PathID: pid, Deleted: true})
	}
	return r.saveEntries(entries)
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
