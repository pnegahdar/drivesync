package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/zeebo/blake3"
)

const rootMarker = ".drivesync-root"
const stateMarker = ".drivesync-state"

type rootIdentity struct {
	Folder, Token string
	Inode         uint64
	// Device is checked when a renamed root is reattached. It is not part of
	// the persistent identity: device numbers change across remounts.
	Device uint64
}

func identifyRoot(dir string) (rootIdentity, error) {
	marker := filepath.Join(dir, rootMarker)
	info, e := os.Lstat(marker)
	if e != nil {
		return rootIdentity{}, e
	}
	if !info.Mode().IsRegular() {
		return rootIdentity{}, ErrInvalid
	}
	b, e := os.ReadFile(marker)
	if e != nil {
		return rootIdentity{}, e
	}
	var id rootIdentity
	if e = json.Unmarshal(b, &id); e != nil || id.Token == "" {
		return id, ErrInvalid
	}
	info, e = os.Lstat(dir)
	if e != nil || !info.IsDir() {
		return id, fmt.Errorf("root is not a real directory: %w", ErrInvalid)
	}
	id.Inode = inodeOf(info)
	id.Device = device(info)
	return id, nil
}

// Markers survive Close: nesting remains unsafe while state exists elsewhere.
func checkAttachments(ctx context.Context, dir, folder string, walk bool, rules *ignoreRules) error {
	for p := filepath.Dir(dir); ; p = filepath.Dir(p) {
		if _, e := os.Lstat(filepath.Join(p, rootMarker)); e == nil {
			return fmt.Errorf("nested attachment: %w", ErrInvalid)
		} else if !errors.Is(e, os.ErrNotExist) {
			return e
		}
		if p == filepath.Dir(p) {
			break
		}
	}
	rootInfo, e := os.Lstat(dir)
	if e != nil {
		return e
	}
	if _, e := os.Lstat(filepath.Join(dir, stateMarker)); e == nil {
		return fmt.Errorf("attachment contains another root: %w", ErrInvalid)
	} else if !errors.Is(e, os.ErrNotExist) {
		return e
	}
	if _, e := os.Lstat(filepath.Join(dir, rootMarker)); e == nil {
		id, ie := identifyRoot(dir)
		if ie != nil {
			return ie
		}
		if id.Folder != folder {
			return fmt.Errorf("root belongs to another folder: %w", ErrInvalid)
		}
	} else if !errors.Is(e, os.ErrNotExist) {
		return e
	}
	if !walk {
		return nil
	}
	return filepath.WalkDir(dir, func(p string, d fs.DirEntry, e error) error {
		if ce := ctx.Err(); ce != nil {
			return ce
		}
		if e != nil {
			if p == dir {
				return e
			}
			return filepath.SkipDir
		}
		if d.IsDir() && p != dir {
			info, err := d.Info()
			if err != nil || device(info) != device(rootInfo) {
				return filepath.SkipDir
			}
			if rel, err := filepath.Rel(dir, p); err == nil && rules != nil && !strings.HasPrefix(strings.ToLower(d.Name()), ".drivesync") && rules.ignoreOne(filepath.ToSlash(rel), true) {
				return filepath.SkipDir
			}
		}
		if d.Name() != rootMarker && d.Name() != stateMarker {
			return nil
		}
		if filepath.Dir(p) != dir {
			return fmt.Errorf("attachment contains another root: %w", ErrInvalid)
		}
		return nil
	})
}

func attachmentIgnoreRules(dir string, extra []string, guide string) *ignoreRules {
	patterns := append([]string(nil), extra...)
	ignorePath := filepath.Join(dir, ".drivesyncignore")
	if info, e := os.Lstat(ignorePath); e == nil && info.Mode().IsRegular() && info.Mode()&os.ModeSymlink == 0 {
		if f, e := os.Open(ignorePath); e == nil {
			b, re := io.ReadAll(io.LimitReader(f, 64*1024))
			f.Close()
			if re == nil {
				patterns = append(patterns, strings.Split(string(b), "\n")...)
			}
		}
	}
	return compileIgnoreRules(patterns, guide)
}

func hasBoundState(dir, folder, state string) bool {
	id, e := identifyRoot(dir)
	if e != nil || id.Folder != folder {
		return false
	}
	if state == "" {
		cache, e := os.UserCacheDir()
		if e != nil {
			return false
		}
		sum := blake3.Sum256([]byte(dir))
		state = filepath.Join(cache, "drivesync", folder, fmt.Sprintf("%x", sum[:16]))
	}
	state, e = filepath.Abs(state)
	if e != nil {
		return false
	}
	state, e = filepath.EvalSymlinks(state)
	if e != nil {
		return false
	}
	b, e := os.ReadFile(filepath.Join(state, stateMarker))
	if e != nil || string(b) != folder+"/"+dir {
		return false
	}
	_, e = os.Lstat(filepath.Join(state, "index.sqlite"))
	return e == nil
}

func prepareState(dir, folder, state string) (string, error) {
	var e error
	dir, e = filepath.EvalSymlinks(dir)
	if e != nil {
		return "", e
	}
	if state == "" {
		state, e = os.UserCacheDir()
		if e != nil {
			return "", e
		}
		sum := blake3.Sum256([]byte(dir))
		state = filepath.Join(state, "drivesync", folder, fmt.Sprintf("%x", sum[:16]))
	}
	state, e = filepath.Abs(state)
	if e != nil {
		return "", e
	}
	// Resolve existing ancestors before validating or creating anything.
	base, tail := state, []string{}
	for {
		resolved, re := filepath.EvalSymlinks(base)
		if re == nil {
			state = resolved
			for i := len(tail) - 1; i >= 0; i-- {
				state = filepath.Join(state, tail[i])
			}
			break
		}
		if !errors.Is(re, os.ErrNotExist) || base == filepath.Dir(base) {
			return "", re
		}
		tail = append(tail, filepath.Base(base))
		base = filepath.Dir(base)
	}
	rel, e := filepath.Rel(dir, state)
	if e != nil || rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))) {
		return "", ErrInvalid
	}
	for p := filepath.Dir(state); ; p = filepath.Dir(p) {
		if _, e := os.Lstat(filepath.Join(p, rootMarker)); e == nil {
			return "", fmt.Errorf("state inside an attachment: %w", ErrInvalid)
		}
		if p == filepath.Dir(p) {
			break
		}
	}
	// Refuse unrelated files before chmod or cleanup, even when explicitly set.
	entries, e := os.ReadDir(state)
	if e != nil && !errors.Is(e, os.ErrNotExist) {
		return "", e
	}
	if len(entries) > 0 {
		b, e := os.ReadFile(filepath.Join(state, stateMarker))
		if e != nil || string(b) != folder+"/"+dir {
			return "", fmt.Errorf("state directory is not dedicated to this replica: %w", ErrInvalid)
		}
	}
	if e = durableDirectory(state); e != nil {
		return "", e
	}
	state, e = filepath.EvalSymlinks(state)
	if e != nil {
		return "", e
	}
	if _, e = os.Lstat(filepath.Join(state, stateMarker)); errors.Is(e, os.ErrNotExist) {
		if e = writeMarker(filepath.Join(state, stateMarker), []byte(folder+"/"+dir)); e != nil {
			return "", e
		}
	}
	return state, nil
}

func writeMarker(name string, b []byte) error {
	f, e := os.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if e != nil {
		return e
	}
	if _, e = f.Write(b); e != nil {
		f.Close()
		return e
	}
	return finishMarkerWrite(f)
}

// finishMarkerWrite syncs the file and its directory. The caller chooses
// O_EXCL or a temporary file; that is the only difference between the markers.
func finishMarkerWrite(f *os.File) error {
	e := f.Sync()
	ce := f.Close()
	if e == nil {
		e = ce
	}
	if e != nil {
		return e
	}
	d, e := os.Open(filepath.Dir(f.Name()))
	if e != nil {
		return e
	}
	defer d.Close()
	return syncDirectoryFile(d)
}

func (r *Replica) bindRoot() error {
	var saved string
	_ = r.db.QueryRow("SELECT value FROM config WHERE key='root'").Scan(&saved)
	if saved != "" {
		if e := json.Unmarshal([]byte(saved), &r.identity); e != nil {
			return e
		}
		return nil
	}
	if _, e := os.Lstat(filepath.Join(r.dir, rootMarker)); errors.Is(e, os.ErrNotExist) {
		id := rootIdentity{Folder: r.folder, Token: randomID()}
		b, _ := json.Marshal(id)
		if e = writeMarker(filepath.Join(r.dir, rootMarker), b); e != nil {
			return e
		}
	}
	id, e := identifyRoot(r.dir)
	if e != nil {
		return e
	}
	d, e := os.Open(r.dir)
	if e != nil {
		return e
	}
	e = syncDirectoryFile(d)
	d.Close()
	if e != nil {
		return e
	}
	r.identity = id
	b, _ := json.Marshal(id)
	_, e = r.db.Exec("INSERT INTO config(key,value) VALUES('root',?)", string(b))
	return e
}

func (r *Replica) validRoot() error {
	id, e := identifyRoot(r.dir)
	info, le := os.Lstat(r.dir)
	held, he := r.root.Stat(".")
	if e != nil || le != nil || he != nil || !info.IsDir() || !os.SameFile(info, held) || !samePersistentIdentity(id, r.identity) {
		return fmt.Errorf("attachment root identity missing or changed; sync paused")
	}
	if r.rootLock != nil {
		marker := filepath.Join(r.dir, rootMarker)
		m, me := os.Lstat(marker)
		l, se := r.rootLock.Stat()
		if me != nil || se != nil || !os.SameFile(m, l) {
			lock, le := lockExisting(marker)
			if le != nil {
				return fmt.Errorf("root marker replaced and held elsewhere; sync paused")
			}
			r.rootLock.Close()
			r.rootLock = lock
		}
	}
	return nil
}

// holdRoot makes root the attachment's handle. An open handle pins its mount,
// so its device number holds until the next handle replaces it.
func (r *Replica) holdRoot(root *os.Root) {
	r.root = root
	r.rootDev = 0
	if info, e := root.Stat("."); e == nil {
		r.rootDev = device(info)
	}
	r.probeRootSpelling()
}

func (r *Replica) probeRootSpelling() {
	r.rootExact = false
	if _, err := r.root.Lstat(rootMarker); err != nil {
		return
	}
	_, err := r.root.Lstat(strings.ToUpper(rootMarker))
	r.rootExact = errors.Is(err, os.ErrNotExist) && rootLookupExact(r.root)
}

func samePersistentIdentity(a, b rootIdentity) bool {
	a.Device, b.Device = 0, 0
	return a == b
}

func lockExisting(name string) (*lockFile, error) {
	before, e := os.Lstat(name)
	if e != nil || !before.Mode().IsRegular() {
		return nil, ErrInvalid
	}
	f, e := os.OpenFile(name, os.O_RDWR, 0)
	if e != nil {
		return nil, e
	}
	lock, e := lockExclusive(f)
	if e != nil {
		return nil, e
	}
	after, e := lock.Stat()
	if e != nil || !os.SameFile(before, after) {
		lock.Close()
		return nil, ErrInvalid
	}
	return lock, nil
}

// reopenSameRoot attaches the held replica to a root whose marker matches the
// saved identity. A volume that mounts after startup keeps its index.
func (r *Replica) reopenSameRoot() error {
	id, e := identifyRoot(r.dir)
	if e != nil || !samePersistentIdentity(id, r.identity) {
		return ErrInvalid
	}
	root, e := os.OpenRoot(r.dir)
	if e != nil {
		return e
	}
	info, le := os.Lstat(r.dir)
	held, he := root.Stat(".")
	if le != nil || he != nil || !info.IsDir() || !os.SameFile(info, held) {
		root.Close()
		return ErrInvalid
	}
	lock, e := lockExisting(filepath.Join(r.dir, rootMarker))
	if e != nil {
		root.Close()
		return e
	}
	r.root.Close()
	r.holdRoot(root)
	if r.rootLock != nil {
		r.rootLock.Close()
	}
	r.rootLock = lock
	return nil
}

func inodeOf(info os.FileInfo) uint64 {
	if info == nil || info.Sys() == nil {
		return 0
	}
	switch s := info.Sys().(type) {
	case *syscall.Stat_t:
		return uint64(s.Ino)
	case syscall.Stat_t:
		return uint64(s.Ino)
	}
	return 0
}

func (r *Replica) deleteSafety(local map[string]LocalFile, changes scanChanges) error {
	if e := r.validRoot(); e != nil {
		return e
	}
	tracked, missing, present := changes.files, 0, changes.files
	presentBytes := changes.bytes
	// A rename is still present. Keep each unmatched local size so a move of
	// the tree is not counted as a byte wipe.
	moved := map[[32]byte][]int64{}
	patterns := r.patterns()
	for p, v := range local {
		r.compared++
		if v.Directory {
			continue
		}
		if old, known := r.index[p]; !known || old.Deleted {
			moved[v.Hash] = append(moved[v.Hash], v.Size)
		}
	}
	for p, entry := range changes.entries(r) {
		r.compared++
		if entry.Deleted || entry.Directory || r.localBlocked(p) {
			continue
		}
		// An exact physical scan match passed the same file and ancestor
		// rules. Virtual files and spelling or kind changes need the full test.
		var scanned LocalFile
		if m := r.lastScanned; m != nil {
			scanned = m.out[p]
		}
		if (scanned.Local != entry.Local || scanned.Directory || scanned.Local == "") && patterns.ignore(entry.Local, false) {
			continue
		}
		// Expected remote-only absence is virtual presence and does not enter
		// the baseline. Losing its physical container is an actual subtree
		// removal, so protect that deletion just like missing placeholders.
		if entry.RemoteOnly {
			if _, present := local[p]; present {
				continue
			}
		}
		tracked++
		if v, ok := local[p]; ok && !v.Directory {
			present++
			presentBytes += v.Size
			continue
		}
		if sizes := moved[entry.Hash]; len(sizes) > 0 {
			present++
			presentBytes += sizes[len(sizes)-1]
			moved[entry.Hash] = sizes[:len(sizes)-1]
			continue
		}
		missing++
	}
	refFiles := r.baselineFiles
	if int64(tracked) > refFiles {
		refFiles = int64(tracked)
	}
	gone := missing
	if refFiles > int64(present) {
		fromBase := int(refFiles) - present
		if fromBase > gone {
			gone = fromBase
		}
	}
	refBytes := r.baselineBytes
	if presentBytes > refBytes && missing == 0 {
		refBytes = presentBytes
	}
	goneBytes := int64(0)
	if refBytes > presentBytes {
		goneBytes = refBytes - presentBytes
	}
	fileWipe := refFiles >= 5 && int64(gone)*5 >= refFiles*4
	byteWipe := refFiles >= 5 && refBytes > 0 && goneBytes*5 >= refBytes*4
	if !fileWipe && !byteWipe {
		r.allowMassDelete = false
		if int64(present) >= r.baselineFiles {
			r.baselineFiles = int64(present)
			r.baselineBytes = presentBytes
			if e := r.storeBaseline(); e != nil {
				return e
			}
		}
		return nil
	}
	if !r.allowMassDelete {
		return fmt.Errorf("%d of %d tracked files disappeared; deletes paused (Retry acknowledges intentional removal)", gone, refFiles)
	}
	return nil
}

// Device numbers are ephemeral across remounts. They bound each traversal, but
// are deliberately not part of the persistent root identity.
func device(info os.FileInfo) uint64 {
	if info == nil || info.Sys() == nil {
		return 0
	}
	switch s := info.Sys().(type) {
	case *syscall.Stat_t:
		return uint64(s.Dev)
	case syscall.Stat_t:
		return uint64(s.Dev)
	}
	return 0
}

// dirBounds is one traversal's root device and the directories already checked
// for a mount crossing or a foreign drivesync marker.
type dirBounds struct {
	dev  uint64
	seen map[string]error
}

func (r *Replica) directoryBoundary(p string, info os.FileInfo) error {
	if info == nil {
		return fmt.Errorf("mount boundary: %s", p)
	}
	rootDev := uint64(0)
	cached := false
	if r.scanBounds != nil {
		rootDev = r.scanBounds.dev
		cached = true
	} else {
		root, e := r.root.Stat(".")
		if e != nil {
			return e
		}
		rootDev = device(root)
	}
	// Compare the device already on this stat. Do not stat the root again.
	if device(info) != rootDev {
		return fmt.Errorf("mount boundary: %s", p)
	}
	if !info.IsDir() {
		return nil
	}
	if cached {
		if e, ok := r.scanBounds.seen[p]; ok {
			return e
		}
	}
	var e error
	for _, name := range []string{rootMarker, stateMarker} {
		_, le := r.root.Lstat(pathJoin(p, name))
		if le == nil {
			e = fmt.Errorf("foreign drivesync marker: %s", p)
			break
		}
		if !errors.Is(le, os.ErrNotExist) {
			e = le
			break
		}
	}
	if cached {
		r.scanBounds.seen[p] = e
	}
	return e
}
func pathJoin(p, name string) string { return filepath.ToSlash(filepath.Join(p, name)) }

// Acknowledging a changed root starts fresh adoption. No entry from the old
// index can contribute a delete, even when the restored tree is empty.
func (r *Replica) rebindRoot() error {
	info, e := os.Lstat(r.dir)
	if e != nil || !info.IsDir() {
		return fmt.Errorf("root must be a real directory")
	}
	release, e := attachmentAdmission(r.dir)
	if e != nil {
		return e
	}
	defer release()
	if e = checkAttachments(context.Background(), r.dir, r.folder, true, attachmentIgnoreRules(r.dir, r.opts.Ignore, r.opts.GuideName)); e != nil {
		return e
	}
	root, e := os.OpenRoot(r.dir)
	if e != nil {
		return e
	}
	defer func() {
		if root != nil {
			root.Close()
		}
	}()
	marker := filepath.Join(r.dir, rootMarker)
	if current, ie := identifyRoot(r.dir); ie == nil {
		if current.Token != r.identity.Token && current.Inode != r.identity.Inode {
			return fmt.Errorf("root is neither the attached directory nor a copy of it; attach with fresh state to adopt it: %w", ErrInvalid)
		}
	} else if inodeOf(info) != r.identity.Inode {
		return fmt.Errorf("root is neither the attached directory nor a copy of it; attach with fresh state to adopt it: %w", ErrInvalid)
	}
	if _, e = os.Lstat(marker); errors.Is(e, os.ErrNotExist) {
		b, _ := json.Marshal(rootIdentity{Folder: r.folder, Token: randomID()})
		if e = writeMarker(marker, b); e != nil {
			return e
		}
	}
	id, e := identifyRoot(r.dir)
	if e != nil || id.Folder != r.folder {
		return ErrInvalid
	}
	oldMarker, _ := r.rootLock.Stat()
	newMarker, e := os.Lstat(marker)
	if e != nil {
		return e
	}
	var lock *lockFile
	if oldMarker == nil || !os.SameFile(oldMarker, newMarker) {
		lock, e = lockState(marker)
		if e != nil {
			return e
		}
		defer func() {
			if lock != nil {
				lock.Close()
			}
		}()
	}
	tx, e := r.db.Begin()
	if e != nil {
		return e
	}
	defer tx.Rollback()
	for _, table := range []string{"entries", "pending", "tombstones", "dirs"} {
		if _, e = tx.Exec("DELETE FROM " + table); e != nil {
			return e
		}
	}
	b, _ := json.Marshal(id)
	if _, e = tx.Exec("INSERT OR REPLACE INTO config(key,value) VALUES('root',?),('version','0'),('horizon','0'),('adoption','1'),('baseline-files','0'),('baseline-bytes','0')", string(b)); e != nil {
		return e
	}
	if e = tx.Commit(); e != nil {
		return e
	}
	r.root.Close()
	r.holdRoot(root)
	root = nil
	if lock != nil {
		r.rootLock.Close()
		r.rootLock = lock
		lock = nil
	}
	r.identity = id
	r.version = 0
	r.horizon = 0
	r.baselineFiles = 0
	r.baselineBytes = 0
	r.mu.Lock()
	r.status.Placeholders = 0
	r.status.PlaceholderBytes = 0
	r.mu.Unlock()
	r.index = map[string]IndexEntry{}
	r.pendingHashes = nil
	r.lastScanned = nil
	r.remoteOnlyPaths, r.placeholderPaths = nil, nil
	r.dirs, r.materialized = nil, 0
	r.awaiting = 0
	r.byID = map[[32]byte]string{}
	r.byLocal = map[string]string{}
	r.byFold = map[string]string{}
	r.missingDeferred = map[string]uint64{}
	r.quarantine = map[string]Row{}
	r.retryRows = map[string]Row{}
	r.ignoredRows = map[string]Row{}
	r.hasPendingDB = false
	r.adoption = true
	return nil
}
