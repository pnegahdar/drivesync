package engine

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"path"
	"sort"
	"strings"
	"syscall"
)

// verifiedDir is a directory reached from the attachment root one component
// at a time. Every component was a real directory, not a symlink, on the root
// device and without a foreign marker, and each opened handle is the inode
// that the no-follow stat saw. Children are addressed by one name, so no later
// operation through the handle resolves another path component.
//
// A handle stays bound to its inode even if the directory is renamed. Callers
// that acknowledge work done through one must first reopen the path and
// compare identities (see verifiedDirID).
type verifiedDir struct {
	local string
	root  *os.Root
	file  *os.File
	info  os.FileInfo
}

func (d *verifiedDir) id() fileID { return fileID{device(d.info), inodeOf(d.info)} }

func (d *verifiedDir) Close() {
	if d == nil {
		return
	}
	if d.file != nil {
		d.file.Close()
	}
	if d.root != nil && d.local != "." {
		d.root.Close()
	}
}

// rootDevice is the device of this traversal, or of the held root now.
func (r *Replica) rootDevice() (uint64, error) {
	if r.scanBounds != nil {
		return r.scanBounds.dev, nil
	}
	info, e := r.root.Stat(".")
	if e != nil {
		return 0, e
	}
	return device(info), nil
}

// boundaryAt is directoryBoundary for a directory already open as dir. The
// marker checks are single-component stats inside that handle.
func (r *Replica) boundaryAt(local string, info os.FileInfo, dir *os.Root, rootDev uint64) error {
	if info == nil || device(info) != rootDev {
		return fmt.Errorf("mount boundary: %s", local)
	}
	if r.scanBounds != nil {
		if e, ok := r.scanBounds.seen[local]; ok {
			return e
		}
	}
	var e error
	for _, name := range []string{rootMarker, stateMarker} {
		_, le := dir.Lstat(name)
		if le == nil {
			e = fmt.Errorf("foreign drivesync marker: %s", local)
			break
		}
		if !errors.Is(le, os.ErrNotExist) {
			e = le
			break
		}
	}
	if r.scanBounds != nil {
		r.scanBounds.seen[local] = e
	}
	return e
}

// openChild opens the single component name of parent as a directory and
// checks it against info, the no-follow stat already taken of that name.
func openChild(parent *os.Root, name string, info os.FileInfo) (*os.Root, error) {
	child, e := parent.OpenRoot(name)
	if e != nil {
		return nil, e
	}
	held, e := child.Stat(".")
	if e != nil || !os.SameFile(info, held) {
		child.Close()
		if e == nil {
			e = fmt.Errorf("%w: directory exchanged: %s", errLocalObstacle, name)
		}
		return nil, e
	}
	return child, nil
}

// openVerifiedDir walks local from the root without following any component.
// With create, missing components are made 0700 without syncing anything; the
// caller syncs before acknowledging anything beneath them. visit, when set,
// sees "." and then each component with the stat its handle was checked
// against, and whether this walk created it. "." is the held root.
func (r *Replica) openVerifiedDir(local string, create bool, visit func(string, os.FileInfo, bool)) (*verifiedDir, error) {
	if local != "." {
		if _, e := NormalizePath(local); e != nil {
			return nil, e
		}
	}
	rootDev, e := r.rootDevice()
	if e != nil {
		return nil, e
	}
	cur, curLocal := r.root, "."
	release := func() {
		if cur != r.root {
			cur.Close()
		}
	}
	info, e := r.root.Stat(".")
	if e != nil {
		return nil, e
	}
	if visit != nil {
		visit(".", info, false)
	}
	if local != "." {
		for _, name := range strings.Split(local, "/") {
			next := pathJoin(curLocal, name)
			s, e := cur.Lstat(name)
			created := false
			if create && errors.Is(e, os.ErrNotExist) {
				if e = cur.Mkdir(name, 0700); e == nil || errors.Is(e, os.ErrExist) {
					created = e == nil
					s, e = cur.Lstat(name)
				}
			}
			if e != nil {
				release()
				return nil, e
			}
			if s.Mode()&os.ModeSymlink != 0 {
				release()
				return nil, fmt.Errorf("%w: symlink component %s", errLocalObstacle, next)
			}
			if !s.IsDir() {
				release()
				return nil, fmt.Errorf("%w: not a directory: %s", errLocalObstacle, next)
			}
			child, e := openChild(cur, name, s)
			if e != nil {
				release()
				return nil, e
			}
			if e = r.boundaryAt(next, s, child, rootDev); e != nil {
				child.Close()
				release()
				return nil, fmt.Errorf("%w: %v", errLocalObstacle, e)
			}
			release()
			cur, curLocal, info = child, next, s
			if visit != nil {
				visit(next, s, created)
			}
		}
	}
	f, e := cur.Open(".")
	if e != nil {
		release()
		return nil, e
	}
	if held, se := f.Stat(); se != nil || !os.SameFile(info, held) {
		f.Close()
		release()
		if se == nil {
			se = fmt.Errorf("%w: directory exchanged: %s", errLocalObstacle, local)
		}
		return nil, se
	}
	return &verifiedDir{local: local, root: cur, file: f, info: info}, nil
}

// verifiedDirID reopens local without following components and requires it to
// be the directory recorded earlier. Work done through an older handle is
// acknowledged only after this passes, so a parent that was renamed away or
// exchanged for a symlink cannot publish into an untracked tree.
func (r *Replica) verifiedDirID(local string, want fileID) (*verifiedDir, error) {
	d, e := r.openVerifiedDir(local, false, nil)
	if e != nil {
		return nil, e
	}
	if d.id() != want {
		d.Close()
		return nil, ErrBusy
	}
	return d, nil
}

// dirCache keeps verified directory handles for a run of single-component
// operations, at most dirCacheLimit open at once. Each path keeps the identity
// its first handle had; a later handle for the same path must match it, or
// the operation fails with ErrBusy. A result obtained through the cache is a
// snapshot; whoever acknowledges work done through it re-verifies first.
type dirCache struct {
	r       *Replica
	ids     map[string]fileID
	handles map[string]*verifiedDir
}

const dirCacheLimit = 64

func (r *Replica) newDirCache() *dirCache {
	return &dirCache{r: r, ids: map[string]fileID{}, handles: map[string]*verifiedDir{}}
}

// dir returns the cached handle for dir, opening it (and with create, making
// missing components) on first use. visit runs only when a handle is opened.
func (c *dirCache) dir(dir string, create bool, visit func(string, os.FileInfo, bool)) (*verifiedDir, error) {
	if d, ok := c.handles[dir]; ok {
		return d, nil
	}
	if len(c.handles) >= dirCacheLimit {
		c.closeHandles()
	}
	d, e := c.r.openVerifiedDir(dir, create, visit)
	if e != nil {
		return nil, e
	}
	if id, ok := c.ids[dir]; ok && id != d.id() {
		d.Close()
		return nil, ErrBusy
	}
	c.ids[dir] = d.id()
	c.handles[dir] = d
	return d, nil
}

// Lstat is a no-follow stat of local as one name inside its parent's verified
// handle. A missing parent is os.ErrNotExist; it is never created.
func (c *dirCache) Lstat(local string) (os.FileInfo, error) {
	d, e := c.dir(path.Dir(local), false, nil)
	if e != nil {
		return nil, e
	}
	return d.root.Lstat(path.Base(local))
}

func (c *dirCache) closeHandles() {
	for _, d := range c.handles {
		d.Close()
	}
	c.handles = map[string]*verifiedDir{}
}

// Close releases every handle and forgets identities.
func (c *dirCache) Close() {
	c.closeHandles()
	c.ids = map[string]fileID{}
}

// physicalPlaceholder reports whether an index entry should have an empty
// file on disk. Remote-only entries have none.
func physicalPlaceholder(i IndexEntry) bool { return i.Placeholder && !i.Deleted && !i.RemoteOnly }

// placeholderSourcesFrom fills r.placeholderSources after a walk. A name the
// walk listed exactly is present. Anything else is confirmed with a rooted
// Lstat: it may sit in a subtree the walk skipped, and a case- or
// normalization-insensitive volume can resolve a differently spelled name.
func (r *Replica) placeholderSourcesFrom(seen map[string]bool) {
	r.placeholderSources = map[uint64]IndexEntry{}
	for p := range r.placeholderPaths {
		i := r.index[p]
		if !physicalPlaceholder(i) {
			continue
		}
		if seen[i.Local] {
			continue
		}
		if _, e := r.root.Lstat(i.Local); errors.Is(e, os.ErrNotExist) {
			r.placeholderSources[i.Inode] = i
		}
	}
}

// A changed listing time is positive evidence that a folder changed,
// e.g. the other end of a move when only one event has arrived. A matching
// time never overrides a watcher event.
type dirStamp struct {
	id       fileID
	modified int64
}

// localScan is one ScanLocal traversal through verified directory handles.
// Each entry costs one single-component Lstat; regular files are opened by
// name inside their parent, without resolving the path again.
type localScan struct {
	r            *Replica
	patterns     *ignoreRules
	settledIndex []IndexEntry
	pending      map[string]pendingHash
	out          map[string]LocalFile
	skipped      []string
	rootDev      uint64
	seen         map[string]bool
	// What the scan leaves for the next scan to carry over: the folders it
	// listed, the paths it blocked and why it skipped them.
	listed  map[string]bool
	ids     map[string]dirStamp // every folder it saw, by local path
	blocked []string
	notes   []skipNote
	// A scan of named folders only: the folders whose entries changed, by
	// foldPath, with their ancestors, and the folders it saw but carried
	// over from the last scan unread.
	scope   *scanScope
	carried map[string]bool
	changes scanChanges
}

// scanScope is what a scan of the folders the watcher named reads: those
// folders, the folders on the way to them, and any folder the last scan
// didn't list.
type scanScope struct {
	dirty     map[string]bool // folders to read; true reads the whole subtree
	ancestors map[string]bool
	memo      *scanMemo
}

// scanMemo is the last scan's result. A watcher that vouches for the tree
// names every folder whose entries changed since, so a later scan reads only
// those and carries the rest over.
type scanMemo struct {
	listings map[string]*scanListing
	pending  map[string]bool
	files    int
	bytes    int64
	guide    string
	blocks   map[string]bool
	remapped bool

	out     map[string]LocalFile // by remote path
	dirs    map[string]dirStamp  // local folders it listed or carried, with the inode it saw
	blocked []string             // local paths it blocked
	notes   []skipNote
	rules   []string
}

// skipNote is one entry a scan skipped, and why.
type skipNote struct{ local, text string }

// newScanScope returns the scope of a scan of dirty, folded local folder
// paths, over the last scan's memo.
func newScanScope(dirty map[string]bool, memo *scanMemo) *scanScope {
	ancestors := map[string]bool{".": true}
	for d := range dirty {
		for a := path.Dir(d); a != "."; a = path.Dir(a) {
			if ancestors[a] {
				break
			}
			ancestors[a] = true
		}
	}
	return &scanScope{dirty: dirty, ancestors: ancestors, memo: memo}
}

// recursiveParent reports whether a named ancestor covers the whole subtree.
func (s *scanScope) recursiveParent(folded string) bool {
	for folded != "." {
		folded = path.Dir(folded)
		if s.dirty[folded] {
			return true
		}
	}
	return false
}

func (s *scanScope) includesFolder(local string) bool {
	folded := foldPath(local)
	_, named := s.dirty[folded]
	return named || s.recursiveParent(folded)
}

// descends reports whether the scan reads folder local, whose inode is id:
// one the watcher named or on the way to one, one under a folder the watcher
// named itself, or one the last scan didn't list at that path as that folder.
// A folder named itself may have left the tree and come back, changed where
// no watcher saw, so its whole subtree is read; a folder replaced by another
// of the same name differs by inode.
func (s *localScan) descends(local string, id dirStamp) bool {
	if s.scope == nil {
		return true
	}
	folded := foldPath(local)
	if _, named := s.scope.dirty[folded]; named || s.scope.ancestors[folded] {
		return true
	}
	for a := path.Dir(folded); a != "."; a = path.Dir(a) {
		if s.scope.dirty[a] {
			return true
		}
	}
	seen, ok := s.scope.memo.dirs[local]
	return !ok || seen != id
}

// carries reports whether local, from the last scan, lies under a folder this
// scan saw unchanged and didn't read. Under a folder it listed, local is this
// scan's to find; under one that's gone, it's gone.
func (s *localScan) carries(local string) bool {
	for a := path.Dir(local); ; a = path.Dir(a) {
		if s.carried[a] {
			return true
		}
		if s.listed[a] || a == "." {
			return false
		}
	}
}

// block blocks local for this scan and remembers it for the next.
func (s *localScan) block(local string) {
	s.r.blockLocal(local)
	s.blocked = append(s.blocked, local)
}

// note records an entry the scan skipped.
func (s *localScan) note(local, text string) {
	s.notes = append(s.notes, skipNote{local, text})
}

// skip blocks local for this scan. A transient error leaves the tree
// unsettled, so the next pass looks again; a lasting one waits for a change.
func (s *localScan) skip(local string, e error) {
	s.block(local)
	s.note(local, local+": "+e.Error())
	if transientFSError(e) {
		s.r.scanTransient = true
	}
}

// transientFSError reports an error that says nothing about the entry: out
// of descriptors, memory or buffers, an I/O error, or an interrupted call.
func transientFSError(e error) bool {
	for _, n := range []syscall.Errno{syscall.EMFILE, syscall.ENFILE, syscall.EIO, syscall.EINTR, syscall.EAGAIN, syscall.ENOMEM, syscall.ENOBUFS, syscall.ETIMEDOUT} {
		if errors.Is(e, n) {
			return true
		}
	}
	return false
}

func (s *localScan) add(p string, v LocalFile) {
	r := s.r
	if prior, ok := s.out[p]; ok {
		delete(s.out, p)
		s.block(v.Local)
		s.block(prior.Local)
		r.reject(v.Local, v.Local, v.hashString(), fmt.Errorf("ambiguous remote path %s", p), false)
		r.reject(prior.Local, prior.Local, prior.hashString(), fmt.Errorf("ambiguous remote path %s", p), false)
		return
	}
	if !r.localBlocked(p) {
		s.out[p] = v
	}
}

// walk lists dir in name order, like fs.WalkDir. A listing failure aborts the
// scan at the root and blocks the subtree anywhere else.
func (s *localScan) walk(dir *os.Root, local string) error {
	f, e := dir.Open(".")
	var entries []os.DirEntry
	if e == nil {
		entries, e = f.ReadDir(-1)
		f.Close()
	}
	if e != nil {
		if local == "." {
			return e
		}
		s.skip(local, e)
		return nil
	}
	s.listed[local] = true
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
	for _, d := range entries {
		s.seen[pathJoin(local, d.Name())] = true
	}
	for _, d := range entries {
		if e := s.visit(dir, d, pathJoin(local, d.Name())); e != nil {
			return e
		}
	}
	return nil
}

func (s *localScan) visit(dir *os.Root, d os.DirEntry, local string) error {
	r := s.r
	r.visited.Add(1)
	name := d.Name()
	info, le := dir.Lstat(name)
	isDir := d.IsDir()
	if le == nil {
		isDir = info.IsDir()
	}
	if isDir {
		if le != nil {
			s.skip(local, le)
			return nil
		}
		// Every ancestor was descended, so none of them is ignored. An
		// ignored folder isn't opened.
		if s.patterns.ignoreOne(local, true) {
			return nil
		}
		child, e := openChild(dir, name, info)
		if e == nil {
			if e = r.boundaryAt(local, info, child, s.rootDev); e != nil {
				child.Close()
			}
		}
		if e != nil {
			s.skip(local, e)
			return nil
		}
		defer child.Close()
		p := r.remotePath(local)
		if _, err := NormalizePath(p); err != nil {
			s.block(local)
			r.reject(local, local, r.hashUnportable(local), fmt.Errorf("name is not portable; remove reserved characters/names or shorten components (255 bytes): %w", err), false)
			return nil
		}
		if prior, ok := r.index[p]; !ok || !prior.Deleted || !prior.Directory {
			s.add(p, LocalFile{Path: p, Local: local, Mode: uint32(info.Mode().Perm()), Directory: true})
		}
		id := dirStamp{fileID{device(info), inodeOf(info)}, info.ModTime().UnixNano()}
		s.ids[local] = id
		if !s.descends(local, id) {
			s.carried[local] = true
			return nil
		}
		return s.walk(child, local)
	}
	if strings.HasPrefix(name, ".drivesync-tmp-") && le == nil && !info.IsDir() {
		if dir.Remove(name) == nil {
			if f, oe := dir.Open("."); oe == nil {
				_ = syncDirectoryFile(f)
				f.Close()
			}
		}
		delete(s.seen, local)
		return nil
	}
	if s.patterns.ignoreOne(local, false) {
		return nil
	}
	mode := d.Type()
	if le == nil {
		mode = info.Mode().Type()
	}
	if mode&os.ModeSymlink != 0 || !mode.IsRegular() {
		s.block(local)
		s.note(local, local+": unsupported entry or symlink")
		return nil
	}
	p := r.remotePath(local)
	if _, err := NormalizePath(p); err != nil {
		s.block(local)
		r.reject(local, local, r.hashUnportable(local), fmt.Errorf("name is not portable; remove reserved characters/names or shorten components (255 bytes): %w", err), false)
		return nil
	}
	var v LocalFile
	var sig fileSignature
	var settled bool
	e := le
	if e == nil {
		v, sig, settled, e = r.inspectStat(dir, name, p, local, info)
	}
	if e != nil {
		if !errors.Is(e, os.ErrNotExist) {
			s.skip(local, e)
		}
		return nil
	}
	s.add(p, v)
	if _, kept := s.out[p]; kept && settled {
		if i, ok := r.index[p]; ok && !i.Deleted && !i.Directory && !i.Placeholder && !i.RemoteOnly && i.Local == local && sameFile(v, i) {
			if _, memoed := i.memo(sig); !memoed {
				updated := i
				updated.Dev, updated.Inode, updated.Size, updated.Mtime, updated.Ctime = sig.dev, sig.ino, sig.size, sig.mtime, sig.ctime
				s.settledIndex = append(s.settledIndex, updated)
			}
		} else {
			if s.pending == nil {
				s.pending = map[string]pendingHash{}
			}
			s.pending[local] = pendingHash{sig: sig, hash: v.Hash}
		}
	}
	return nil
}

// scanTree is ScanLocal's traversal. With a scope, it reads only the folders
// the scope names and carries the rest of the tree over from the scope's memo;
// errScopeStale says the memo no longer fits and the caller scans the whole
// tree. The caller owns scanBounds, placeholder state, and status.
func (r *Replica) scanTree(patterns *ignoreRules, out map[string]LocalFile, scope *scanScope) (*localScan, error) {
	s := &localScan{r: r, patterns: patterns, out: out, rootDev: r.scanBounds.dev, seen: map[string]bool{}, listed: map[string]bool{}, ids: map[string]dirStamp{".": {}}, scope: scope, carried: map[string]bool{}}
	if e := s.walk(r.root, "."); e != nil {
		return s, e
	}
	if scope == nil {
		if r.placeholderSources == nil {
			r.placeholderSourcesFrom(s.seen)
		}
		return s, nil
	}
	// A placeholder's source may lie in a folder this scan didn't list; the
	// pre-walk rule finds it by path when one is needed.
	return s, s.carryOver()
}

// errScopeStale says the last scan's result no longer fits the index: a
// path it carries maps to another remote path now.
var errScopeStale = errors.New("the last scan's result is stale")

// Only a new directory can be a collapsed move destination.
func (s *localScan) mayMoveCollapsed() bool {
	if len(s.r.collapsed) == 0 {
		return false
	}
	for p, v := range s.out {
		if i, ok := s.r.index[p]; v.Directory && (!ok || i.Deleted) {
			return true
		}
	}
	// An earlier destination may still be pending.
	for p := range s.scope.memo.pending {
		if v := s.scope.memo.out[p]; v.Directory {
			return true
		}
	}
	return false
}

// carryOver adds what the memo holds under the folders this scan didn't read.
func (s *localScan) carryOver() error {
	r, memo := s.r, s.scope.memo
	for _, local := range memo.blocked {
		if s.carries(local) {
			s.block(local)
		}
	}
	for _, n := range memo.notes {
		if s.carries(n.local) {
			s.notes = append(s.notes, n)
		}
	}
	// Blocks carried over apply to what this scan found as they would in a
	// whole walk.
	for p := range s.out {
		if r.localBlocked(p) {
			delete(s.out, p)
		}
	}
	// A changed block can affect an alias in another folder. A changed
	// directory mapping can change every carried descendant's remote path.
	// Preserve the original whole in-memory merge in those cases, and when
	// placeholder moves can synthesize or block paths outside the listings.
	fast := !memo.remapped && maps.Equal(memo.blocks, r.blockedLocal) && len(r.placeholderMoved) == 0 && !s.mayMoveCollapsed()
	if fast {
		for p := range s.out {
			if old, ok := memo.out[p]; ok && s.carries(old.Local) {
				fast = false
				break
			}
		}
	}
	if fast {
		s.splice()
		return nil
	}
	for p, v := range memo.out {
		r.compared++
		if !s.carries(v.Local) {
			continue
		}
		if r.remotePath(v.Local) != p {
			return errScopeStale
		}
		s.add(p, v)
	}
	return nil
}

// memo is what the next scan of named folders carries over from this one.
func (s *localScan) memo(rules []string) *scanMemo {
	if s.changes.paths != nil {
		return s.scope.memo
	}
	m := &scanMemo{listings: map[string]*scanListing{}, pending: map[string]bool{}, guide: s.r.opts.GuideName, blocks: maps.Clone(s.r.blockedLocal), out: maps.Clone(s.out), dirs: map[string]dirStamp{}, blocked: s.blocked, notes: s.notes, rules: rules}
	m.addListings(s)
	if s.scope != nil {
		for d, id := range s.scope.memo.dirs {
			if s.carries(d) {
				m.dirs[d] = id
				l := m.listing(d)
				l.dirs = append(l.dirs, d)
			}
		}
	}
	for p := range m.out {
		m.classify(s.r, p)
	}
	for p, i := range s.r.index {
		if _, ok := m.out[p]; !ok && !i.Deleted {
			m.pending[p] = true
		}
	}
	return m
}

// placeholderSourcesNow is the pre-walk rule: every tracked placeholder whose
// local path is gone. A walk computes it lazily, only when an untracked empty
// 0000 file needs it, and otherwise derives it from the listings it made.
func (r *Replica) placeholderSourcesNow() {
	r.placeholderSources = map[uint64]IndexEntry{}
	for p := range r.placeholderPaths {
		i := r.index[p]
		if !physicalPlaceholder(i) {
			continue
		}
		if _, e := r.root.Lstat(i.Local); errors.Is(e, os.ErrNotExist) {
			r.placeholderSources[i.Inode] = i
		}
	}
}
