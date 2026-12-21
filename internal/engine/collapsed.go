package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"sort"
	"strings"
)

type dirCount struct {
	materialized    int
	remoteOnlyBelow int
	localLiveBelow  int
}

func (r *Replica) addDir(dir string, materialized, remoteOnlyBelow, localLiveBelow int) {
	if r.dirs == nil {
		r.dirs = map[string]*dirCount{}
	}
	d := r.dirs[dir]
	if d == nil {
		d = &dirCount{}
		r.dirs[dir] = d
	}
	d.materialized += materialized
	d.remoteOnlyBelow += remoteOnlyBelow
	d.localLiveBelow += localLiveBelow
	if d.materialized == 0 && d.remoteOnlyBelow == 0 && d.localLiveBelow == 0 {
		delete(r.dirs, dir)
	}
}

func (r *Replica) trackDir(v IndexEntry, add bool) {
	if v.Deleted {
		return
	}
	delta := 1
	if !add {
		delta = -1
	}
	if v.Local == v.Path {
		if v.RemoteOnly {
			for parent := path.Dir(v.Path); ; parent = path.Dir(parent) {
				r.addDir(parent, 0, delta, delta)
				if parent == "." {
					break
				}
			}
			return
		}
		r.materialized += delta
		first := path.Dir(v.Path)
		r.addDir(first, delta, 0, delta)
		if first == "." {
			return
		}
		for parent := path.Dir(first); ; parent = path.Dir(parent) {
			r.addDir(parent, 0, 0, delta)
			if parent == "." {
				break
			}
		}
		return
	}
	if v.RemoteOnly {
		for parent := path.Dir(v.Path); ; parent = path.Dir(parent) {
			r.addDir(parent, 0, delta, 0)
			if parent == "." {
				break
			}
		}
	} else {
		r.materialized += delta
		r.addDir(path.Dir(v.Path), delta, 0, 0)
	}
	for parent := path.Dir(v.Local); ; parent = path.Dir(parent) {
		r.addDir(parent, 0, 0, delta)
		if parent == "." {
			break
		}
	}
}

func (r *Replica) dirMaterialized(dir string) int {
	if d := r.dirs[dir]; d != nil {
		return d.materialized
	}
	return 0
}

func (r *Replica) dirRemoteOnlyBelow(dir string) int {
	if d := r.dirs[dir]; d != nil {
		return d.remoteOnlyBelow
	}
	return 0
}

func (r *Replica) dirLocalLiveBelow(dir string) int {
	if d := r.dirs[dir]; d != nil {
		return d.localLiveBelow
	}
	return 0
}

// planPlaceholders decides expansion using the complete authenticated path list,
// before publication order or chunk boundaries can favor a deep subtree.
func (r *Replica) planPlaceholders(metadata map[string]FileMetadata) {
	r.remotePlan = map[string]bool{}
	if !r.opts.OnDemand {
		return
	}
	if r.collapsed == nil {
		r.collapsed = map[string]bool{}
	}
	if r.version == 0 {
		entries := map[string]bool{}
		for p, i := range r.index {
			r.compared++
			if !i.Deleted {
				entries[p] = i.Directory
			}
		}
		for _, m := range metadata {
			r.compared++
			if !r.patterns().ignore(m.Path, m.Directory) {
				entries[m.Path] = m.Directory
			}
		}
		children := map[string][]string{}
		for p := range entries {
			for q := path.Dir(p); q != "."; q = path.Dir(q) {
				entries[q] = true
			}
		}
		for p := range entries {
			children[path.Dir(p)] = append(children[path.Dir(p)], p)
		}
		for p := range children {
			sort.Strings(children[p])
		}
		// Replaying a partially committed initial pull makes the same decisions.
		r.collapsed = map[string]bool{}
		count := 0
		queue := []string{"."}
		for len(queue) > 0 {
			parent := queue[0]
			queue = queue[1:]
			list := children[parent]
			if len(list) > r.opts.MaxFolderPlaceholders || count+len(list) > r.opts.MaxPlaceholders {
				r.collapsed[parent] = true
				continue
			}
			count += len(list)
			for _, p := range list {
				if entries[p] {
					queue = append(queue, p)
				}
			}
		}
	}
	materialized := r.materialized
	added := map[string]int{}
	paths := make([]string, 0, len(metadata))
	for _, m := range metadata {
		paths = append(paths, m.Path)
	}
	sort.Slice(paths, func(a, b int) bool {
		da, db := strings.Count(paths[a], "/"), strings.Count(paths[b], "/")
		if da != db {
			return da < db
		}
		return paths[a] < paths[b]
	})
	for _, p := range paths {
		r.compared++
		i, exists := r.index[p]
		if exists && !i.Deleted && !i.RemoteOnly {
			continue
		}
		parent := path.Dir(p)
		remote := r.underCollapsed(p)
		if r.version != 0 && !remote && (!exists || i.Deleted) {
			remote = materialized >= r.opts.MaxPlaceholders || r.dirMaterialized(parent)+added[parent] >= r.opts.MaxFolderPlaceholders
		}
		if exists && i.RemoteOnly {
			remote = true
		}
		r.remotePlan[p] = remote
		if !remote {
			materialized++
			added[parent]++
		}
	}
	r.guidesDirty = true
}

func (r *Replica) underCollapsed(p string) bool {
	for parent := path.Dir(p); ; parent = path.Dir(parent) {
		r.compared++
		i, known := r.index[parent]
		if r.collapsed[parent] || r.remotePlan[parent] || (known && !i.Deleted && i.RemoteOnly) {
			return true
		}
		if parent == "." {
			return false
		}
	}
}

// No filesystem calls are needed for a path we deliberately do not materialize.
// The same spelling reservations as localPath still protect case collisions.
func (r *Replica) remoteLocal(p, pid string) string {
	if i, ok := r.index[p]; ok && !i.Deleted {
		return i.Local
	}
	if len(r.byLocal) == 0 && len(r.byFold) == 0 && foldPath(p) == p {
		return p
	}
	parts := strings.Split(p, "/")
	local := ""
	for n, part := range parts {
		remote := strings.Join(parts[:n+1], "/")
		if i, ok := r.index[remote]; ok && !i.Deleted && i.Directory {
			local = i.Local
			continue
		}
		want := path.Join(local, part)
		local = want
		for serial := 0; ; serial++ {
			other, ok := r.foldedPath(foldPath(local))
			if !ok || other == remote || r.index[other].Deleted {
				break
			}
			suffix := " (case conflict " + pid[:32] + ")"
			if serial > 0 {
				suffix = fmt.Sprintf(" (case conflict %s-%d)", pid[:32], serial)
			}
			local = variantPath(want, suffix)
		}
	}
	return local
}

func (r *Replica) saveRemoteOnly(row Row, m FileMetadata) error {
	if m.Size < 0 || m.Size > MaxRequestBytes || SealedSize(m.Size) != row.SealedSize || (m.Directory && (m.Size != 0 || m.Hash != "directory")) {
		return ErrIntegrity
	}
	hash, he := parseHash(m.Hash)
	if m.Directory && m.Hash == "directory" {
		he = nil
	}
	blob, be := parseBlob(row.BlobID)
	if he != nil || be != nil || row.BlobID == "" || (!m.Directory && m.Hash == "") {
		return ErrIntegrity
	}
	local := r.remoteLocal(m.Path, row.PathID)
	if _, e := NormalizePath(local); e != nil {
		return e
	}
	if r.patterns().ignore(m.Path, m.Directory) || r.patterns().ignore(local, m.Directory) {
		r.ignoredRows[row.PathID] = row
		return nil
	}
	r.guidesDirty = true
	return r.save(IndexEntry{Path: m.Path, Local: local, Hash: hash, Blob: blob, Version: row.Version, Directory: m.Directory, Mode: m.Mode, Size: m.Size, Placeholder: true, RemoteOnly: true})
}

func (r *Replica) storeCollapsed() error {
	data, e := json.Marshal(r.collapsed)
	if e != nil {
		return e
	}
	_, e = r.db.Exec("INSERT INTO config(key,value) VALUES('collapsed',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", string(data))
	return e
}

// The first existing ancestor is the physical anchor of an absent remote-only
// path. Its disappearance requests deletion of that subtree, rather than every
// intentionally absent child being interpreted as a local removal.
func (r *Replica) remoteOnlyAnchor(i IndexEntry) string {
	for parent := path.Dir(i.Path); parent != "."; parent = path.Dir(parent) {
		if r.collapsed[parent] {
			if a, ok := r.index[parent]; ok {
				return a.Local
			}
			return parent
		}
		if a, ok := r.index[parent]; ok && !a.Deleted && !a.RemoteOnly {
			return a.Local
		}
	}
	return "."
}

func (r *Replica) includeRemoteOnly(local map[string]LocalFile, changes scanChanges) {
	if len(r.remoteOnlyPaths) == 0 {
		return
	}
	present := map[string]bool{".": true}
	checked := map[string]bool{".": true}
	visit := func(p string) {
		i := r.index[p]
		if !i.RemoteOnly || i.Deleted {
			return
		}
		anchor := r.remoteOnlyAnchor(i)
		if !checked[anchor] {
			info, e := r.root.Lstat(anchor)
			// Only a definite absence can request deletion. Scan blocks obstacles.
			present[anchor] = !errors.Is(e, os.ErrNotExist) && (e != nil || info.IsDir())
			checked[anchor] = true
		}
		if present[anchor] {
			local[p] = LocalFile{Path: p, Local: i.Local, Hash: i.Hash, Size: i.Size, Mode: i.Mode, Directory: i.Directory}
		}
	}
	if changes.paths != nil {
		for p := range changes.paths {
			visit(p)
		}
	} else {
		for p := range r.remoteOnlyPaths {
			visit(p)
		}
	}
}

func (r *Replica) remoteOnlyContainerPresent(i IndexEntry, cached map[string]bool) bool {
	anchor := r.remoteOnlyAnchor(i)
	if present, ok := cached[anchor]; ok {
		return present
	}
	_, e := r.root.Lstat(anchor)
	present := !errors.Is(e, os.ErrNotExist)
	cached[anchor] = present
	return present
}

// Preserve an unseen local write before scans can use the remote version as its
// base. This is also used on a mode switch, before all remote-only files hydrate.
func (r *Replica) prepareRemoteOnly(ctx context.Context, scope *scanScope) error {
	if len(r.remoteOnlyPaths) == 0 {
		return nil
	}
	return r.withPullBatch(ctx, func() error {
		return r.prepareRemoteOnlyBatched(ctx, scope)
	})
}

func (r *Replica) prepareRemoteOnlyBatched(ctx context.Context, scope *scanScope) error {
	// A walk visits only materialized paths, avoiding one Lstat per remote row.
	var first error
	patterns := r.patterns()
	var walk func(string, bool) error
	walk = func(parent string, recursive bool) error {
		if e := ctx.Err(); e != nil {
			return e
		}
		if e := r.safe(path.Join(parent, "x")); e != nil {
			return e
		}
		f, e := r.root.Open(parent)
		if e != nil {
			return e
		}
		if r.remoteOnlyListed != nil {
			r.remoteOnlyListed(parent)
		}
		list, e := f.ReadDir(-1)
		f.Close()
		if e != nil {
			return e
		}
		inspect := recursive
		if !recursive {
			_, inspect = scope.dirty[foldPath(parent)]
		}
		for _, d := range list {
			local := path.Join(parent, d.Name())
			named, deep, descend := false, recursive, d.IsDir()
			if !recursive {
				folded := foldPath(local)
				deep, named = scope.dirty[folded]
				descend = descend && (named || scope.ancestors[folded])
			}
			if !(inspect || named || descend) || patterns.ignore(local, d.IsDir()) {
				continue
			}
			p := r.remotePath(local)
			if i, ok := r.index[p]; (inspect || named) && ok && i.RemoteOnly && !i.Deleted {
				if d.Type()&os.ModeSymlink != 0 {
					r.blockLocal(local)
					continue
				}
				if d.IsDir() && i.Directory {
					if e = r.safe(path.Join(local, "x")); e != nil {
						r.blockLocal(local)
						if first == nil {
							first = e
						}
						continue
					}
					if r.pullIndex != nil {
						if _, e = r.pullIndex.prepareParent(local); e != nil {
							return e
						}
					} else if e = r.syncParent(local); e != nil {
						return e
					}
					i.RemoteOnly, i.Placeholder = false, false
					if e = r.save(i); e != nil {
						return e
					}
				} else if d.Type().IsRegular() || d.IsDir() {
					if _, e = r.preserve(local); e != nil {
						return e
					}
					if r.opts.OnDemand {
						if i.Directory {
							if e = r.materializeDirectory(i); e != nil {
								return e
							}
							continue
						}
						if e = r.writePlaceholder(r.contentRow(i), i.metadata(), local, i); e != nil {
							return e
						}
					}
					continue
				}
			}
			if descend {
				if e = walk(local, deep); e != nil && first == nil {
					first = e
				}
			}
		}
		return nil
	}
	// Folded paths select branches. Only directory entries supply the
	// spelling passed to the filesystem, even after a case-only rename.
	if e := walk(".", scope == nil || scope.dirty["."]); e != nil {
		return e
	}
	return first
}

func (r *Replica) materializeParents(local string) error {
	if r.pullIndex != nil {
		if _, e := r.pullIndex.prepareParent(local); e != nil {
			return e
		}
	} else {
		if e := r.safe(local); e != nil {
			return e
		}
		if e := durableMkdirAll(r.root, path.Dir(local)); e != nil {
			return e
		}
	}
	for parent := path.Dir(local); parent != "."; parent = path.Dir(parent) {
		p, ok := r.pathByLocal(parent)
		if !ok {
			continue
		}
		i := r.index[p]
		if i.Deleted || !i.Directory || !i.RemoteOnly {
			continue
		}
		i.RemoteOnly, i.Placeholder = false, false
		if e := r.save(i); e != nil {
			return e
		}
	}
	r.guidesDirty = true
	return nil
}

func (r *Replica) materializeDirectory(i IndexEntry) error {
	if !i.Directory || i.Size != 0 {
		return ErrIntegrity
	}
	if e := r.materializeParents(path.Join(i.Local, "x")); e != nil {
		return e
	}
	if e := r.chmod(i.Local, i.Mode, true); e != nil {
		return e
	}
	i.RemoteOnly, i.Placeholder = false, false
	return r.save(i)
}

func (r *Replica) fetchTargetUnchanged(i IndexEntry, local string) bool {
	if !i.RemoteOnly {
		return r.placeholderAt(i, local)
	}
	_, e := r.root.Lstat(local)
	return errors.Is(e, os.ErrNotExist)
}

// A collapsed directory still has an inode. When it moves, hydrate its unseen
// descendants at the new location before ordinary same-hash rename detection.
// Missing contents can then never become delete-only changes for that move.
func (r *Replica) prepareCollapsedMoves(local map[string]LocalFile) {
	if len(r.collapsed) == 0 || len(r.remoteOnlyPaths) == 0 {
		return
	}
	sources := map[uint64]IndexEntry{}
	for p := range r.collapsed {
		if r.dirRemoteOnlyBelow(p) == 0 {
			continue
		}
		i, ok := r.index[p]
		if !ok || i.Deleted || i.RemoteOnly || i.Inode == 0 {
			continue
		}
		if _, e := r.root.Lstat(i.Local); errors.Is(e, os.ErrNotExist) {
			sources[i.Inode] = i
		}
	}
	if len(sources) == 0 {
		return
	}
	for p, v := range local {
		if !v.Directory {
			continue
		}
		if i, ok := r.index[p]; ok && !i.Deleted {
			continue
		}
		info, e := r.root.Lstat(v.Local)
		if e != nil || !info.IsDir() {
			continue
		}
		old, ok := sources[inodeOf(info)]
		if !ok {
			continue
		}
		prefix := old.Path + "/"
		for child := range r.remoteOnlyPaths {
			if !strings.HasPrefix(child, prefix) {
				continue
			}
			i := r.index[child]
			if i.Deleted || !i.RemoteOnly {
				continue
			}
			next := p + strings.TrimPrefix(child, old.Path)
			nextLocal := v.Local + strings.TrimPrefix(i.Local, old.Local)
			if r.patterns().ignore(nextLocal, i.Directory) {
				r.blockLocal(old.Local)
				continue
			}
			if found, exists := local[next]; exists && sameFile(found, i) {
				continue
			}
			if i.Directory {
				if e = r.safe(nextLocal); e == nil {
					e = durableMkdirAll(r.root, nextLocal)
				}
				if e != nil {
					r.blockLocal(old.Local)
					r.addError(e)
					r.scanTransient = r.scanTransient || transientFSError(e)
					continue
				}
				local[next] = LocalFile{Path: next, Local: nextLocal, Directory: true, Mode: i.Mode}
				continue
			}
			local[next] = LocalFile{Path: next, Local: nextLocal, Hash: i.Hash, Size: i.Size, Mode: i.Mode}
			r.placeholderMoved[next] = i
		}
	}
}
