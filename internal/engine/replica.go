package engine

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/zeebo/blake3"
)

// WatchedPath identifies a changed path relative to the replica root.
type WatchedPath struct {
	Rel string
	Dir bool
}

// Watcher supplies local filesystem changes. A nil batch asks for a whole-tree
// scan. failed switches to polling. stop stops the stream and its callbacks.
type Watcher interface {
	Watch(root string, changed func([]WatchedPath), failed func()) (stop func(), vouches bool, err error)
}

type Options struct {
	Watcher                                 Watcher
	Name, StateDir                          string
	Debounce, RescanInterval, RetryInterval time.Duration
	Ignore                                  []string
	Manual                                  bool
	// Moved reports that dir is the attached root renamed on the same volume.
	Moved bool
	// OnDemand keeps undownloaded files as empty, unreadable placeholders.
	OnDemand bool
	// Downloads bounds concurrent blob downloads; zero selects 8.
	Downloads int
	// Uploads bounds concurrent blob uploads; zero selects 8.
	Uploads int
	// MaxPlaceholders (default 20,000, breadth first) and MaxFolderPlaceholders
	// (default 1,000 direct entries) bound placeholders; past either, a folder collapses.
	MaxPlaceholders, MaxFolderPlaceholders int
	// GuideName and Guide write a local-only guide at the root and in collapsed folders.
	GuideName, Guide string
}
type Rejection struct {
	Path, Reason string
	Hash         string
	RetryAt      time.Time
	Local        string // where the file is, for a retry by path
	// retry marks a refusal only time can lift (quota, access, a failed
	// transfer), retried at RetryAt by path. Other rejections are local (a
	// name, a clash, an unreadable file): the file changing brings a scan.
	retry bool
}
type QuarantinedRow struct {
	Path    string
	PathID  string
	Version uint64
}
type Status struct {
	Quarantined                      []QuarantinedRow
	PendingUpBytes, PendingDownBytes int64
	Conflicts                        []string
	Rejected                         []Rejection
	Skipped                          []string
	LastSync                         time.Time
	Errors                           []string
	Version                          uint64
	Watcher                          string
	Placeholders, PlaceholderBytes   int64
}

// IndexEntry contains only authenticated local state, never sealed metadata.
// Path and Local share their string storage unless a case collision needs an alias.
type IndexEntry struct {
	Path, Local                                           string
	Hash                                                  [32]byte
	Blob                                                  [16]byte
	Version                                               uint64
	Size                                                  int64
	Dev, Inode                                            uint64
	Mtime, Ctime                                          int64
	Mode                                                  uint32
	Placeholder, RemoteOnly, Deleted, Awaiting, Directory bool
}
type LocalFile struct {
	Path, Local string
	Hash        [32]byte
	Size        int64
	Mode        uint32
	Directory   bool
}

func (v LocalFile) hashString() string {
	if v.Directory {
		return "directory"
	}
	return hex.EncodeToString(v.Hash[:])
}

type pendingRow struct {
	Row     Row
	Kind    string
	RetryAt time.Time
	// Failures and Reason describe a retry row: the passes it failed in a row
	// and the last error.
	Failures int    `json:",omitempty"`
	Reason   string `json:",omitempty"`
}
type Replica struct {
	collapsed          map[string]bool
	remotePlan         map[string]bool
	guidesDirty        bool
	pullIndex          *pullIndexBatch
	downloadSlots      chan struct{}
	stagingMu          sync.Mutex
	stagingChanged     chan struct{}
	stagingFiles       int
	stagingBytes       int64
	placeholderSources map[uint64]IndexEntry // tracked placeholders whose path is gone, by inode
	placeholderMoved   map[string]IndexEntry
	urlMu              sync.Mutex
	urls               map[string]blobURL
	noSnapshot         bool
	noURLs             bool
	prefetched         map[string]stagedDownload
	fetching           map[string]*fetchFlight
	identity           rootIdentity
	allowMassDelete    bool
	retryAt            map[string]time.Time
	retryNotes         map[string]retryNote

	client            Client
	folder            string
	session           string
	crypto            folderCrypto
	dir               string
	opts              Options
	root              *os.Root
	rootExact         bool
	rootDev           uint64 // root's st_dev while root stays open; see holdRoot
	db                *sql.DB
	lock              *lockFile
	rootLock          *lockFile
	generation        uint64
	missingDeferred   map[string]uint64
	ignoreFingerprint string
	ignoredChanged    bool
	ruleSnap          *ignoreRules
	baselineFiles     int64
	baselineBytes     int64
	adoption          bool
	index             map[string]IndexEntry
	awaiting          int
	remoteOnlyPaths   map[string]struct{}
	placeholderPaths  map[string]struct{}
	dirs              map[string]*dirCount
	materialized      int
	lastStatus        []byte
	metadataOpens     int64
	exactListings     int64
	placeholderStats  int64
	remoteOnlyListed  func(string) // optional listing observer for tests
	compared          int64        // scan and reconciliation loop visits, under syncMu, for tests
	byID              map[[32]byte]string
	byLocal           map[string]string
	byFold            map[string]string
	version           uint64
	horizon           uint64
	syncMu            sync.Mutex
	mu                sync.Mutex
	status            Status
	quarantine        map[string]Row
	ignoredRows       map[string]Row
	retryRows         map[string]Row
	hasPendingDB      bool
	blockedLocal      map[string]bool
	scanBounds        *dirBounds
	pendingHashes     map[string]pendingHash
	lastScanned       *scanMemo       // the last scan's result, under syncMu
	touched           map[string]bool // folded local folders whose tracked entries changed since the last scan, under syncMu
	rejected          map[string]Rejection
	pendingUploads    map[string]pendingUpload // claimed direct uploads to retry, by path
	ctx               context.Context
	cancel            context.CancelFunc
	done              chan struct{}
	wake              chan struct{} // the listener saw news, or Retry
	changed           chan struct{} // the watcher saw a change under the root
	rescheduled       chan struct{} // a deadline was set outside a pass
	remote            remoteState   // guarded by mu
	local             localState    // guarded by mu
	fullInterval      time.Duration
	now               func() time.Time
	mono              func() time.Time // a reading that pauses during sleep, unlike now's wall time
	after             func(time.Duration) <-chan time.Time
	writable          bool      // the role the last GetFolder answered, under syncMu
	lastFull          time.Time // when the last successful full check began, under syncMu
	lastPass          time.Time // when the last pass began, under syncMu
	lastScan          time.Time // when the last whole-tree scan began, under syncMu
	localSettled      bool      // the last scan found nothing to do locally, under syncMu
	scanTransient     bool      // the last scan left something only another scan retries (a transient skip, a failed move), under syncMu
	scans             atomic.Int64
	visited           atomic.Int64 // entries scans looked at, for tests
	watcherClose      func()       // guarded by mu
	watchError        string       // why the root is polled; guarded by mu
	closed            sync.Once
}

func Attach(ctx context.Context, c Client, id string, k FolderKey, dir string, o Options) (*Replica, error) {
	f, e := c.GetFolder(ctx, id)
	if e != nil {
		return nil, e
	}
	if len(f.KeyCheck) != 64 || hex.EncodeToString(f.KeyCheck[:16]) != id {
		return nil, ErrKey
	}
	if e = CheckKey(k, f.KeyCheck); e != nil {
		return nil, e
	}
	if o.Name == "" {
		o.Name = "replica"
	}
	o.Name = safeReplicaName(o.Name)
	if o.Debounce <= 0 {
		o.Debounce = 150 * time.Millisecond
	}
	if o.RescanInterval <= 0 {
		o.RescanInterval = 30 * time.Second
	}
	if o.RetryInterval <= 0 {
		o.RetryInterval = time.Minute
	}
	if o.Downloads <= 0 {
		o.Downloads = 8
	}
	if o.Downloads > 256 {
		o.Downloads = 256
	}
	if o.Uploads <= 0 {
		o.Uploads = defaultUploads
	}
	if o.Uploads > maxUploads {
		o.Uploads = maxUploads
	}
	if o.MaxPlaceholders <= 0 {
		o.MaxPlaceholders = 20000
	}
	if o.MaxFolderPlaceholders <= 0 {
		o.MaxFolderPlaceholders = 1000
	}
	if o.GuideName != "" {
		name, err := NormalizePath(o.GuideName)
		if err != nil || name != o.GuideName || strings.Contains(name, "/") {
			return nil, ErrInvalid
		}
	}
	dir, e = filepath.Abs(dir)
	if e != nil {
		return nil, e
	}
	if e = durableDirectory(dir); e != nil {
		return nil, e
	}
	dir, e = filepath.EvalSymlinks(dir)
	if e != nil {
		return nil, e
	}
	release, e := attachmentAdmission(dir)
	if e != nil {
		return nil, e
	}
	defer release()
	if e = checkAttachments(ctx, dir, id, false, nil); e != nil {
		return nil, e
	}
	if o.Moved {
		if e = relocateMovedRoot(dir, id, o.StateDir); e != nil {
			return nil, e
		}
	}
	if !hasBoundState(dir, id, o.StateDir) {
		if e = checkAttachments(ctx, dir, id, true, attachmentIgnoreRules(dir, o.Ignore, o.GuideName)); e != nil {
			return nil, e
		}
	}
	o.StateDir, e = prepareState(dir, id, o.StateDir)
	if e != nil {
		return nil, e
	}
	rel, e := filepath.Rel(dir, o.StateDir)
	if e != nil || rel == "." || (!strings.HasPrefix(rel, ".."+string(filepath.Separator)) && rel != "..") {
		return nil, fmt.Errorf("state directory must be outside synced directory")
	}
	if e = os.Chmod(o.StateDir, 0700); e != nil {
		return nil, e
	}
	root, e := os.OpenRoot(dir)
	if e != nil {
		return nil, e
	}
	lock, e := lockState(filepath.Join(o.StateDir, "lock"))
	if e != nil {
		root.Close()
		return nil, e
	}
	db, e := sql.Open("sqlite", filepath.Join(o.StateDir, "index.sqlite"))
	if e != nil {
		lock.Close()
		root.Close()
		return nil, e
	}
	db.SetMaxOpenConns(1)
	cleanup := func() { db.Close(); lock.Close(); root.Close() }
	if e = initializeIndex(db); e != nil {
		cleanup()
		return nil, e
	}
	tightenState(o.StateDir)
	binding := id + "/" + dir
	var old string
	e = db.QueryRow("SELECT value FROM config WHERE key='binding'").Scan(&old)
	if e != nil && !errors.Is(e, sql.ErrNoRows) {
		cleanup()
		return nil, e
	}
	if old != "" && old != binding {
		cleanup()
		return nil, ErrInvalid
	}
	if _, e = db.Exec("INSERT OR IGNORE INTO config(key,value) VALUES('binding',?)", binding); e != nil {
		cleanup()
		return nil, e
	}
	var session string
	e = db.QueryRow("SELECT value FROM config WHERE key='session'").Scan(&session)
	if e != nil && !errors.Is(e, sql.ErrNoRows) {
		cleanup()
		return nil, e
	}
	if session == "" {
		session = randomID()
		if _, e = db.Exec("INSERT INTO config(key,value) VALUES('session',?)", session); e != nil {
			cleanup()
			return nil, e
		}
	}
	rctx, cancel := context.WithCancel(context.Background())
	r := &Replica{missingDeferred: map[string]uint64{}, retryAt: map[string]time.Time{}, retryNotes: map[string]retryNote{}, session: session, quarantine: map[string]Row{}, ignoredRows: map[string]Row{}, retryRows: map[string]Row{}, blockedLocal: map[string]bool{}, client: c, folder: id, crypto: newFolderCrypto(k, id), dir: dir, opts: o, root: root, db: db, lock: lock, index: map[string]IndexEntry{}, byID: map[[32]byte]string{}, byLocal: map[string]string{}, byFold: map[string]string{}, rejected: map[string]Rejection{}, ctx: rctx, cancel: cancel, done: make(chan struct{}), wake: make(chan struct{}, 1), changed: make(chan struct{}, 1), rescheduled: make(chan struct{}, 1), fullInterval: fullCheckInterval, now: time.Now, mono: time.Now, after: time.After}
	r.holdRoot(root)
	r.watchRules(compileIgnoreRules(o.Ignore, o.GuideName))
	r.downloadSlots = make(chan struct{}, o.Downloads)
	r.stagingChanged = make(chan struct{})
	if _, me := os.Lstat(filepath.Join(dir, rootMarker)); errors.Is(me, os.ErrNotExist) {
		b, _ := json.Marshal(rootIdentity{Folder: id, Token: randomID()})
		e = writeMarker(filepath.Join(dir, rootMarker), b)
	}
	if e == nil {
		e = ctx.Err()
	}
	if e == nil {
		e = r.bindRoot()
	}
	if e == nil {
		r.rootLock, e = lockState(filepath.Join(dir, rootMarker))
	}
	if e != nil {
		cancel()
		cleanup()
		return nil, e
	}
	r.probeRootSpelling()
	cleanupBase := cleanup
	cleanup = func() { r.rootLock.Close(); cleanupBase() }
	if e = loadIndex(db, func(v IndexEntry) error { r.Remember(v); return nil }); e != nil {
		cancel()
		cleanup()
		return nil, e
	}
	_ = db.QueryRow("SELECT value FROM config WHERE key='version'").Scan(&r.version)
	r.horizon = loadHorizon(db)
	var collapsed string
	_ = db.QueryRow("SELECT value FROM config WHERE key='collapsed'").Scan(&collapsed)
	r.collapsed = map[string]bool{}
	if collapsed != "" && json.Unmarshal([]byte(collapsed), &r.collapsed) != nil {
		cancel()
		cleanup()
		return nil, ErrInvalid
	}
	r.guidesDirty = true
	_ = db.QueryRow("SELECT value FROM config WHERE key='ignore'").Scan(&r.ignoreFingerprint)
	var adoption, baseFiles, baseBytes string
	_ = db.QueryRow("SELECT value FROM config WHERE key='adoption'").Scan(&adoption)
	_ = db.QueryRow("SELECT value FROM config WHERE key='baseline-files'").Scan(&baseFiles)
	_ = db.QueryRow("SELECT value FROM config WHERE key='baseline-bytes'").Scan(&baseBytes)
	r.adoption = adoption == "1"
	r.baselineFiles, _ = strconv.ParseInt(baseFiles, 10, 64)
	r.baselineBytes, _ = strconv.ParseInt(baseBytes, 10, 64)
	pendingRows, pe := db.Query("SELECT id,data FROM pending")
	if pe != nil {
		cancel()
		cleanup()
		return nil, pe
	}
	for pendingRows.Next() {
		var pid string
		var data []byte
		var saved pendingRow
		if pe = pendingRows.Scan(&pid, &data); pe == nil {
			pe = json.Unmarshal(data, &saved)
		}
		if pe != nil {
			pendingRows.Close()
			cancel()
			cleanup()
			return nil, pe
		}
		r.hasPendingDB = true
		switch saved.Kind {
		case "ignored":
			r.ignoredRows[pid] = saved.Row
		case "retry":
			r.retryRows[pid] = saved.Row
			r.retryAt[pid] = saved.RetryAt
			if saved.Failures > 0 {
				r.retryNotes[pid] = retryNote{Version: saved.Row.Version, Failures: saved.Failures, Reason: saved.Reason}
			}
		case "quarantine":
			r.quarantine[pid] = saved.Row
		default:
			pe = ErrInvalid
		}
	}
	pe = pendingRows.Err()
	pendingRows.Close()
	if pe != nil {
		cancel()
		cleanup()
		return nil, pe
	}
	for _, item := range mustReadDir(o.StateDir) {
		if (strings.HasPrefix(item.Name(), "upload-") || strings.HasPrefix(item.Name(), "download-")) && !item.IsDir() {
			_ = os.Remove(filepath.Join(o.StateDir, item.Name()))
		}
	}
	if o.Manual {
		r.status.Watcher = "manual"
		close(r.done)
	} else {
		r.start()
	}
	return r, nil
}
func safeReplicaName(s string) string {
	var b strings.Builder
	for _, c := range s {
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_' {
			b.WriteRune(c)
		}
	}
	if b.Len() == 0 {
		return "replica"
	}
	v := b.String()
	if len(v) > 32 {
		v = v[:32]
	}
	return v
}
func (r *Replica) Status() Status {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.status
	s.Conflicts = append([]string(nil), s.Conflicts...)
	s.Skipped = append([]string(nil), s.Skipped...)
	s.Errors = append([]string(nil), s.Errors...)
	s.Quarantined = append([]QuarantinedRow(nil), s.Quarantined...)
	s.Rejected = nil
	for _, v := range r.rejected {
		s.Rejected = append(s.Rejected, v)
	}
	sort.Slice(s.Rejected, func(i, j int) bool { return s.Rejected[i].Path < s.Rejected[j].Path })
	return s
}
func (r *Replica) addError(e error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.status.Errors = append(r.status.Errors, e.Error())
	if len(r.status.Errors) > 20 {
		r.status.Errors = r.status.Errors[len(r.status.Errors)-20:]
	}
}
func (r *Replica) addConflict(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.status.Conflicts = append(r.status.Conflicts, name)
	if len(r.status.Conflicts) > 20 {
		r.status.Conflicts = r.status.Conflicts[len(r.status.Conflicts)-20:]
	}
}
func (r *Replica) Close() error {
	var e error
	r.closed.Do(func() {
		r.cancel()
		r.stopWatching()
		<-r.done
		r.syncMu.Lock()
		defer r.syncMu.Unlock()
		r.stopWatching() // one a pass or Retry replaced meanwhile
		e = r.db.Close()
		if ce := r.root.Close(); e == nil {
			e = ce
		}
		if r.rootLock != nil {
			r.rootLock.Close()
		}
		if ce := r.lock.Close(); e == nil {
			e = ce
		}
	})
	return e
}
func (r *Replica) RetryRejected() {
	r.syncMu.Lock()
	r.requireFull()
	r.requireScan()
	r.allowMassDelete = true
	if r.validRoot() != nil {
		if e := r.rebindRoot(); e != nil {
			r.addError(e)
		} else {
			r.rewatch()
		}
	}
	r.retryAt = map[string]time.Time{}
	r.retryNotes = map[string]retryNote{}
	for pid, row := range r.quarantine {
		r.retryRows[pid] = row
		delete(r.quarantine, pid)
	}
	r.syncMu.Unlock()
	r.mu.Lock()
	r.rejected = map[string]Rejection{}
	r.mu.Unlock()
	select {
	case r.wake <- struct{}{}:
	default:
	}
}
func (r *Replica) listen(v uint64) {
	for {
		n, e := r.client.Wait(r.ctx, r.folder, v)
		r.noteWait(v, n, e)
		if e != nil {
			if r.ctx.Err() != nil {
				return
			}
			r.reschedule() // the next pass asks the authority
			r.addError(e)
			select {
			case <-r.ctx.Done():
				return
			case <-r.after(func() time.Duration {
				if errors.Is(e, ErrWaitLimit) {
					return 5 * time.Second
				}
				return time.Second
			}()):
			}
			continue
		}
		// A poll that ended unchanged is not news.
		newer := n > v
		v = n
		if !newer {
			continue
		}
		select {
		case r.wake <- struct{}{}:
		default:
		}
	}
}
func (r *Replica) save(v IndexEntry) error {
	r.guidesDirty = true
	if v.Deleted {
		v.Mtime, v.Ctime = 0, 0
	} else if v.Directory && !v.RemoteOnly && v.Inode == 0 {
		if info, e := r.root.Lstat(v.Local); e == nil && info.IsDir() {
			v.Dev, v.Inode = device(info), inodeOf(info)
		}
	}
	if !v.Deleted {
		if other, ok := r.pathByLocal(v.Local); ok && other != v.Path && !r.index[other].Deleted {
			return fmt.Errorf("local path already mapped: %s", v.Local)
		}
	}
	if r.pullIndex != nil {
		return r.pullIndex.save(v)
	}
	e := storeIndex(r.ctx, r.db, []IndexEntry{v}, nil)
	if e == nil {
		r.Remember(v)
	}
	return e
}

func (r *Replica) stampFile(entry IndexEntry) IndexEntry {
	if info, e := r.root.Lstat(entry.Local); e == nil && info.Mode().IsRegular() {
		entry.Dev, entry.Inode = device(info), inodeOf(info)
		if sig, ok := statSignature(info); ok && sig.size == entry.Size && sig.settledBefore(time.Now()) {
			entry.Mtime, entry.Ctime = sig.mtime, sig.ctime
		}
	}
	return entry
}

// saveEntries persists a committed authority batch before changing the local
// lookup maps. A tombstone and its replacement may share a local spelling.
func (r *Replica) saveEntries(entries []IndexEntry) error {
	if len(entries) == 0 {
		return nil
	}
	replaced := make(map[string]IndexEntry, len(entries))
	for n, v := range entries {
		if v.Deleted {
			v.Mtime, v.Ctime = 0, 0
			entries[n] = v
		} else if v.Directory && !v.RemoteOnly && v.Inode == 0 {
			if info, err := r.root.Lstat(v.Local); err == nil && info.IsDir() {
				v.Dev, v.Inode = device(info), inodeOf(info)
				entries[n] = v
			}
		} else if !v.Directory && !v.Placeholder && !v.RemoteOnly {
			if info, err := r.root.Lstat(v.Local); err == nil && info.Mode().IsRegular() {
				v.Dev, v.Inode = device(info), inodeOf(info)
				if sig, ok := statSignature(info); ok {
					if sh, ok := r.pendingHashes[v.Local]; ok && sh.sig == sig && sh.hash == v.Hash {
						v.Mtime, v.Ctime = sig.mtime, sig.ctime
					}
				}
				entries[n] = v
			}
		}
		replaced[v.Path] = v
	}
	locals := make(map[string]string, len(entries))
	for _, v := range entries {
		if v.Deleted {
			continue
		}
		if other := locals[v.Local]; other != "" && other != v.Path {
			return fmt.Errorf("local path already mapped: %s", v.Local)
		}
		if other, ok := r.pathByLocal(v.Local); ok && other != v.Path {
			next, changing := replaced[other]
			if !changing || !next.Deleted && next.Local == v.Local {
				return fmt.Errorf("local path already mapped: %s", v.Local)
			}
		}
		locals[v.Local] = v.Path
	}
	if err := storeIndex(r.ctx, r.db, entries, nil); err != nil {
		return err
	}
	r.guidesDirty = true
	for _, v := range entries {
		if v.Deleted {
			r.Remember(v)
		}
	}
	for _, v := range entries {
		if !v.Deleted {
			r.Remember(v)
		}
	}
	return nil
}

func (r *Replica) forgetAll(paths []string) error {
	if len(paths) == 0 {
		return nil
	}
	if e := storeIndex(r.ctx, r.db, nil, paths); e != nil {
		return e
	}
	r.guidesDirty = true
	for _, p := range paths {
		r.unremember(p)
	}
	return nil
}

type ignoreRule struct {
	parts   []string
	base    string
	onlyDir bool
}

type ignoreRules struct {
	raw   []string
	guide string
	rules []ignoreRule
}

func compileIgnoreRules(raw []string, guide string) *ignoreRules {
	out := &ignoreRules{raw: raw, guide: strings.ToLower(foldPath(guide))}
	for _, text := range raw {
		pattern := strings.ToLower(foldPath(strings.TrimSpace(text)))
		if pattern == "" || strings.HasPrefix(pattern, "#") {
			continue
		}
		rule := ignoreRule{onlyDir: strings.HasSuffix(pattern, "/")}
		pattern = strings.TrimSuffix(pattern, "/")
		if !strings.Contains(pattern, "/") {
			rule.base = pattern
		}
		rule.parts = strings.Split(strings.TrimPrefix(pattern, "/"), "/")
		out.rules = append(out.rules, rule)
	}
	return out
}

func pathIgnored(p string, dir bool, patterns []string) bool {
	return compileIgnoreRules(patterns, "").ignore(p, dir)
}

func (rules *ignoreRules) ignore(p string, dir bool) bool {
	if rules.ignoreOne(p, dir) {
		return true
	}
	for parent := path.Dir(p); parent != "."; parent = path.Dir(parent) {
		if rules.ignoreOne(parent, true) {
			return true
		}
	}
	return false
}

func (rules *ignoreRules) ignoreOne(p string, dir bool) bool {
	p = strings.ToLower(foldPath(p))
	base := path.Base(p)
	if rules != nil && rules.guide != "" && base == rules.guide {
		return true
	}
	if base == ".ds_store" || base == ".drivesyncignore" || strings.HasPrefix(base, ".drivesync") || strings.HasPrefix(base, ".~") || strings.HasPrefix(base, "~$") || strings.HasSuffix(base, "~") || strings.HasSuffix(base, ".swp") || strings.HasSuffix(base, ".swo") || strings.HasSuffix(base, ".tmp") {
		return true
	}
	// Repositories move through git. A drive copy of .git breaks concurrent commits.
	if strings.Contains("/"+p+"/", "/.git/") {
		return true
	}
	if rules == nil || len(rules.rules) == 0 {
		return false
	}
	names := strings.Split(p, "/")
	for _, rule := range rules.rules {
		if rule.onlyDir && !dir {
			continue
		}
		if globPath(rule.parts, names) {
			return true
		}
		if rule.base != "" {
			if ok, _ := path.Match(rule.base, base); ok {
				return true
			}
		}
	}
	return false
}

func (r *Replica) remotePath(local string) string {
	if p, ok := r.pathByLocal(local); ok {
		return p
	}
	for parent := path.Dir(local); parent != "."; parent = path.Dir(parent) {
		if remote, ok := r.pathByLocal(parent); ok {
			v := r.index[remote]
			if v.Directory && !v.Deleted {
				return remote + strings.TrimPrefix(local, parent)
			}
		}
	}
	return local
}

func (r *Replica) ScanLocal() (map[string]LocalFile, error) {
	out, _, e := r.scanLocal(nil)
	return out, e
}

// scanLocal scans the tree. With dirty, the folded local paths of the folders
// whose entries changed since the last scan, it reads only those and carries
// the rest over from the last scan, unless that scan's result doesn't fit.
func (r *Replica) scanLocal(dirty map[string]bool) (map[string]LocalFile, scanChanges, error) {
	patterns := r.patterns()
	scope := r.localScanScope(dirty, patterns)
	r.lastScanned, r.touched = nil, nil
	out, changes, e := r.scanWith(patterns, scope)
	if errors.Is(e, errScopeStale) {
		out, changes, e = r.scanWith(patterns, nil)
	}
	return out, changes, e
}

func (r *Replica) localScanScope(dirty map[string]bool, patterns *ignoreRules) *scanScope {
	memo := r.lastScanned
	if dirty == nil || memo == nil || memo.remapped || memo.guide != r.opts.GuideName || !slices.Equal(memo.rules, patterns.raw) {
		return nil
	}
	dirty = maps.Clone(dirty)
	// A download just now may not have reached the watcher yet.
	for d := range r.touched {
		if _, named := dirty[d]; !named {
			dirty[d] = false
		}
	}
	return newScanScope(dirty, memo)
}

func (r *Replica) scanWith(patterns *ignoreRules, scope *scanScope) (map[string]LocalFile, scanChanges, error) {
	if scope == nil {
		r.scans.Add(1)
	}
	r.scanTransient = false
	out := map[string]LocalFile{}
	r.scanPlaceholders()
	r.blockedLocal = map[string]bool{}
	rootInfo, e := r.root.Stat(".")
	if e != nil {
		return nil, scanChanges{}, e
	}
	// One root device for this walk. Marker and mount checks run once per
	// directory; files reuse that result instead of stating the root again.
	r.scanBounds = &dirBounds{dev: device(rootInfo), seen: map[string]error{}}
	defer func() { r.scanBounds = nil }()
	skipped := []string{}
	for _, rule := range patterns.raw {
		raw := strings.TrimSpace(rule)
		_, err := path.Match(strings.ReplaceAll(raw, "**", "*"), "check")
		if strings.HasPrefix(raw, "!") || strings.Contains(raw, "\\") || err != nil {
			skipped = append(skipped, "unsupported ignore rule: "+raw)
		}
	}
	// Directory handles bound every entry to one single-component stat.
	s, e := r.scanTree(patterns, out, scope)
	if errors.Is(e, errScopeStale) {
		return nil, scanChanges{}, e
	}
	if e == nil {
		if len(s.settledIndex) > 0 {
			if se := storeIndex(r.ctx, r.db, s.settledIndex, nil); se == nil {
				for _, entry := range s.settledIndex {
					r.index[entry.Path] = entry
					delete(r.pendingHashes, entry.Local)
				}
			}
		}
		if scope == nil {
			r.pendingHashes = s.pending
		} else {
			for local := range r.pendingHashes {
				if !s.carries(local) {
					delete(r.pendingHashes, local)
				}
			}
			if len(s.pending) > 0 {
				if r.pendingHashes == nil {
					r.pendingHashes = make(map[string]pendingHash, len(s.pending))
				}
				maps.Copy(r.pendingHashes, s.pending)
			}
		}
	}
	for _, n := range s.notes {
		skipped = append(skipped, n.text)
	}
	r.mu.Lock()
	r.status.Skipped = skipped
	watching := r.local.watching
	r.mu.Unlock()
	// Only a watcher that vouches for the tree names the folders a later
	// scan reads; without one, every scan walks the tree.
	if e == nil && watching {
		r.lastScanned = s.memo(patterns.raw)
	}
	return out, s.changes, e
}

// safe walks p one component at a time through directory handles. No
// component may be a symlink, a mount crossing, or carry a foreign marker,
// and only the last may be a non-directory. A missing component ends the walk.
func (r *Replica) safe(p string) error {
	if _, e := NormalizePath(p); e != nil {
		return e
	}
	rootDev, e := r.rootDevice()
	if e != nil {
		return e
	}
	parts := strings.Split(p, "/")
	cur := r.root
	defer func() {
		if cur != r.root {
			cur.Close()
		}
	}()
	for i, name := range parts {
		s, e := cur.Lstat(name)
		if errors.Is(e, os.ErrNotExist) {
			return nil
		}
		if e != nil {
			return e
		}
		if s.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: symlink component %s", errLocalObstacle, p)
		}
		if !s.IsDir() {
			if i < len(parts)-1 {
				return errLocalObstacle
			}
			return nil
		}
		component := strings.Join(parts[:i+1], "/")
		child, e := openChild(cur, name, s)
		if errors.Is(e, os.ErrNotExist) {
			return nil
		}
		if e == nil {
			if e = r.boundaryAt(component, s, child, rootDev); e != nil {
				child.Close()
			}
		}
		if e != nil {
			return fmt.Errorf("%w: %v", errLocalObstacle, e)
		}
		if cur != r.root {
			cur.Close()
		}
		cur = child
	}
	return nil
}

// inspect reuses the indexed hash when a regular file's stat signature matches
// what was hashed, falling back to pendingHashes for unsettled/uncommitted work.
func (r *Replica) inspect(p, local string) (LocalFile, error) {
	v := LocalFile{Path: p, Local: local}
	if e := r.safe(local); e != nil {
		return v, e
	}
	before, e := r.root.Lstat(local)
	if e != nil {
		return v, e
	}
	v, _, _, e = r.inspectStat(r.root, local, p, local, before)
	return v, e
}

// inspectStat finishes inspect for before, a no-follow stat of name in dir.
// name is one component of a verified directory handle or the whole rooted
// path; the file is opened through dir by that same name.
func (r *Replica) inspectStat(dir *os.Root, name, p, local string, before os.FileInfo) (LocalFile, fileSignature, bool, error) {
	v := LocalFile{Path: p, Local: local}
	if v, ok, err := r.inspectPlaceholder(p, local, before); ok || err != nil {
		return v, fileSignature{}, false, err
	}
	if !before.IsDir() && !before.Mode().IsRegular() {
		return v, fileSignature{}, false, fmt.Errorf("%w: unsupported entry %s", errLocalObstacle, local)
	}
	if before.Mode().IsRegular() {
		if sig, ok := statSignature(before); ok {
			if i, ok := r.index[p]; ok {
				if h, ok := i.memo(sig); ok {
					v.Mode = uint32(before.Mode().Perm())
					v.Size = before.Size()
					v.Hash = h
					return v, sig, false, nil
				}
			}
			if cached, ok := r.pendingHashes[local]; ok && cached.sig == sig {
				v.Mode = uint32(before.Mode().Perm())
				v.Size = before.Size()
				v.Hash = cached.hash
				return v, sig, true, nil
			}
		}
	}
	f, e := openLocal(dir, name)
	if e != nil {
		return v, fileSignature{}, false, e
	}
	defer f.Close()
	s, e := f.Stat()
	if e != nil {
		return v, fileSignature{}, false, e
	}
	if !os.SameFile(before, s) || (!s.IsDir() && !s.Mode().IsRegular()) {
		return v, fileSignature{}, false, fmt.Errorf("%w: unsupported entry %s", errLocalObstacle, local)
	}
	v.Mode = uint32(s.Mode().Perm())
	v.Directory = s.IsDir()
	v.Size = s.Size()
	if v.Directory {
		v.Size = 0
		return v, fileSignature{}, false, nil
	}
	if !s.Mode().IsRegular() {
		return v, fileSignature{}, false, fmt.Errorf("%w: unsupported entry %s", errLocalObstacle, local)
	}
	started := time.Now()
	h := blake3.New()
	if _, e = io.CopyN(h, f, v.Size); e != nil {
		return v, fileSignature{}, false, e
	}
	v.Hash = [32]byte(h.Sum(v.Hash[:0]))
	if sig, ok := statSignature(s); ok && sig.settledBefore(started) {
		if after, ae := f.Stat(); ae == nil {
			if afterSig, aok := statSignature(after); aok && afterSig == sig {
				return v, sig, true, nil
			}
		}
	}
	return v, fileSignature{}, false, nil
}
func sameFile(v LocalFile, i IndexEntry) bool {
	return !i.Deleted && v.Hash == i.Hash && v.Directory == i.Directory && v.Mode&0100 == i.Mode&0100
}

// Sync always asks the authority, so it returns caught up with every change
// committed before the call. Only the run loop may rely on its listener.
func (r *Replica) Sync(ctx context.Context) error { return r.syncPass(ctx, false) }
func (r *Replica) syncPass(ctx context.Context, background bool) error {
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(r.ctx, cancel)
	defer func() { stop(); cancel() }()
	r.syncMu.Lock()
	defer r.syncMu.Unlock()
	r.generation++
	if e := r.ctx.Err(); e != nil {
		return e
	}
	started, required := r.wallNow(), r.takeFull()
	work, dirty := r.localDue(background)
	checked, e := r.sync(ctx, background, required, work, dirty)
	r.lastPass = started
	switch {
	case work == localWalk:
		r.noteScan(started, r.localSettled)
	case work == localDirs && !r.localSettled:
		// The folders it took are this pass's; one that didn't finish with
		// them leaves the tree to a scan, as a whole walk would.
		r.requireScan()
	case work == localRetry && !r.localSettled:
		// The retries' times are behind lastPass now, so only a scan finds
		// what this pass failed to land or park again. A pass that stopped
		// early never settled.
		r.requireScan()
	}
	if e != nil {
		r.addError(e)
	}
	if e == nil {
		waiting := r.waitingErrors()
		r.mu.Lock()
		if r.watchError != "" {
			waiting = append(waiting, r.watchError)
		}
		r.status.Errors = waiting
		r.status.LastSync = time.Now()
		r.mu.Unlock()
	}
	r.mu.Lock()
	r.status.Quarantined = r.quarantinedStatus()
	r.mu.Unlock()
	if pe := r.persistStatus(); pe != nil && e == nil {
		e = pe
		r.addError(pe)
	}
	if e != nil {
		r.requireFull()
	} else if checked {
		r.lastFull = started
	}
	return e
}

// sync reports whether it checked the folder and its changes with the authority.
// work says what to do with the tree. localSettled reports whether a whole
// scan found nothing to do.
// dirty, with work localDirs, is the folders the watcher named.
func (r *Replica) sync(ctx context.Context, background, required bool, work localWork, dirty map[string]bool) (checked bool, err error) {
	r.localSettled = false
	if e := r.validRoot(); e != nil {
		if r.reopenSameRoot() != nil {
			return checked, e
		}
		r.rewatch()
		if e = r.validRoot(); e != nil {
			return checked, e
		}
	}
	if e := r.prepareGuides(); e != nil {
		return checked, e
	}
	rules, re := r.readRules()
	if re != nil {
		return checked, re
	}
	r.ruleSnap = compileIgnoreRules(rules, r.opts.GuideName)
	defer func() { r.ruleSnap = nil }()
	r.watchRules(r.ruleSnap)
	var firstError error
	failures := 0
	record := func(e error) {
		if e != nil {
			failures++
			r.addError(e)
			if firstError == nil {
				firstError = e
			}
		}
	}
	if required || !background || r.fullDue() || !r.current() {
		folder, e := r.client.GetFolder(ctx, r.folder)
		if e != nil {
			return false, e
		}
		r.writable = folder.Role == Owner || folder.Role == Writer
		checked = true
		pullErr := r.pull(ctx, nil)
		record(pullErr)
		if errors.Is(pullErr, errPullIndex) {
			return checked, pullErr
		}
	}
	if work == localNone {
		// The watcher vouches for the tree: nothing changed locally since a
		// scan found nothing to do, so only the authority can have news.
		if e := r.refreshGuides(); e != nil {
			record(e)
		}
		return checked, firstError
	}
	// touched means the authority answered a write in a way the final pull must
	// settle: a commit, whatever its result, or a lost or busy reservation.
	touched := false
	localFailures := failures
	// A retry pass looks only at the files whose retry came due. Absent files
	// say nothing about the rest of the tree, so it neither deletes nor
	// matches renames; the watcher brings a scan for those.
	partial := work == localRetry
	var local map[string]LocalFile
	var changes scanChanges
	var deleteErr, e error
	due, hydrated := 0, false
	if partial {
		record(r.hydrateRequested(ctx, nil))
		hydrated = failures == localFailures
		local, due = r.inspectRejections()
		changes.paths = map[string]bool{}
	} else {
		scope := r.localScanScope(dirty, r.ruleSnap)
		record(r.prepareRemoteOnly(ctx, scope))
		// Preparation may touch additional directories before hydration.
		scope = r.localScanScope(dirty, r.ruleSnap)
		record(r.hydrateRequested(ctx, scope))
		if local, changes, e = r.scanLocal(dirty); e != nil {
			return checked, e
		}
		r.includeRemoteOnly(local, changes)
		r.prepareCollapsedMoves(local)
		r.hydrateMoves(ctx, local)
		deleteErr = r.deleteSafety(local, changes)
		record(deleteErr)
	}

	paths := make([]string, 0, len(local))
	var up int64
	for p, v := range local {
		r.compared++
		if i, ok := r.index[p]; !ok || !sameFile(v, i) {
			paths = append(paths, p)
			up += SealedSize(v.Size)
		}
	}
	sort.Slice(paths, func(i, j int) bool {
		if strings.Count(paths[i], "/") == strings.Count(paths[j], "/") {
			return paths[i] < paths[j]
		}
		return strings.Count(paths[i], "/") < strings.Count(paths[j], "/")
	})
	if !partial {
		r.mu.Lock()
		r.status.PendingUpBytes = up
		r.mu.Unlock()
	}
	renames := map[string]string{}
	heldDeletes := map[string]bool{}
	// Build candidate indexes once. Scan contains exact on-disk spelling and
	// already excludes unreadable trees, so no per-candidate directory listing.
	type renameHash struct {
		digest    [32]byte
		directory bool
	}
	hashes := map[renameHash][]string{}
	folded := map[string][]string{}
	presentLocal := map[string]bool{}
	for _, v := range local {
		r.compared++
		presentLocal[v.Local] = true
	}
	for old, i := range changes.entries(r) {
		r.compared++
		if partial || deleteErr != nil || i.Deleted || i.Awaiting || presentLocal[i.Local] || r.localBlocked(old) || r.patterns().ignore(i.Local, i.Directory) {
			continue
		}
		// Only an entry that's gone, with remote retries waiting, pays for
		// its path ID.
		if len(r.retryRows) > 0 {
			oldPID, _ := r.crypto.pathID(old)
			if _, remotePending := r.retryRows[oldPID]; remotePending {
				continue
			}
		}
		key := renameHash{i.Hash, i.Directory}
		hashes[key] = append(hashes[key], old)
		folded[foldPath(i.Local)] = append(folded[foldPath(i.Local)], old)
	}
	takeCandidate := func(list []string, directory bool) (string, []string) {
		for len(list) > 0 {
			old := list[len(list)-1]
			list = list[:len(list)-1]
			if !heldDeletes[old] && r.index[old].Directory == directory {
				return old, list
			}
		}
		return "", list
	}
	for _, p := range paths {
		v := local[p]
		if i, known := r.index[p]; known && !i.Deleted {
			continue
		}
		key := renameHash{v.Hash, v.Directory}
		var old string
		if candidates, ok := hashes[key]; ok {
			old, hashes[key] = takeCandidate(candidates, v.Directory)
		}
		if old == "" {
			key := foldPath(v.Local)
			if candidates, ok := folded[key]; ok {
				old, folded[key] = takeCandidate(candidates, v.Directory)
			}
		}
		if old != "" {
			renames[p] = old
			heldDeletes[old] = true
		}
	}
	// Independent uploads get their headroom before pending atomic renames.
	sort.SliceStable(paths, func(i, j int) bool { _, a := renames[paths[i]]; _, b := renames[paths[j]]; return !a && b })
	pairs := map[string]string{}
	for next, old := range renames {
		a, _ := r.crypto.pathID(next)
		b, _ := r.crypto.pathID(old)
		pairs[a] = b
		pairs[b] = a
	}
	batch := []Mutation{}
	snapshots := map[string]LocalFile{}
	tickets := []Ticket{}
	var flush func() error
	flush = func() error {
		if len(batch) == 0 {
			return nil
		}
		for _, m := range batch {
			if m.Deleted {
				if e := r.validRoot(); e != nil {
					return e
				}
				break
			}
		}
		touched = true
		d, e := commitPatiently(ctx, r.client, r.folder, batch)
		if errors.Is(e, ErrConflict) {
			// Atomic rollback leaves non-conflicting tickets usable. Archive only stale
			// paths and retry the rest, retaining any rename pair as one transaction.
			var ce *ConflictError
			bad := map[string]bool{}
			if errors.As(e, &ce) {
				for _, pid := range ce.Paths {
					bad[pid] = true
				}
			}
			for _, m := range batch {
				if bad[m.PathID] {
					if other := pairs[m.PathID]; other != "" {
						bad[other] = true
					}
				}
			}
			remaining := []Mutation{}
			for _, m := range batch {
				if bad[m.PathID] {
					if !m.Deleted {
						for p, v := range snapshots {
							pid, _ := r.crypto.pathID(p)
							if pid == m.PathID {
								if ae := r.awaitWinner(p); ae != nil {
									return ae
								}
								if !v.Directory {
									if _, pe := r.preserve(v.Local); pe != nil {
										return pe
									}
								}
							}
						}
						_ = r.client.CancelUpload(ctx, r.folder, m.TicketID)
					}
					continue
				}
				remaining = append(remaining, m)
			}
			if len(bad) == 0 {
				record(e)
				batch = nil
				snapshots = map[string]LocalFile{}
				tickets = nil
				return nil
			}
			if len(remaining) > 0 {
				d, e = commitPatiently(ctx, r.client, r.folder, remaining)
			} else {
				e = nil
				d = Delta{}
			}
		}
		if isLimit(e) && len(batch) > 1 {
			units := [][]Mutation{}
			used := map[string]bool{}
			byPath := map[string]Mutation{}
			for _, m := range batch {
				byPath[m.PathID] = m
			}
			for _, m := range batch {
				if used[m.PathID] {
					continue
				}
				unit := []Mutation{m}
				used[m.PathID] = true
				if peer, ok := byPath[pairs[m.PathID]]; ok {
					unit = append(unit, peer)
					used[peer.PathID] = true
				}
				units = append(units, unit)
			}
			if len(units) > 1 {
				saved, uploaded := snapshots, tickets
				for _, unit := range units {
					batch = unit
					snapshots = map[string]LocalFile{}
					tickets = nil
					ids := map[string]bool{}
					for _, m := range unit {
						ids[m.PathID] = true
					}
					for p, v := range saved {
						pid, _ := r.crypto.pathID(p)
						if ids[pid] {
							snapshots[p] = v
						}
					}
					for _, t := range uploaded {
						if ids[t.PathID] {
							tickets = append(tickets, t)
						}
					}
					if fe := flush(); fe != nil {
						return fe
					}
				}
				return nil
			}
		}
		if e != nil {
			for _, t := range tickets {
				_ = r.client.CancelUpload(ctx, r.folder, t.ID)
			}
			if isLimit(e) {
				for p, v := range snapshots {
					r.reject(p, v.Local, v.hashString(), e, true)
				}
			} else {
				record(e)
			}
			batch = nil
			snapshots = map[string]LocalFile{}
			tickets = nil
			return nil
		}
		entries := make([]IndexEntry, 0, len(d.Rows))
		for _, row := range d.Rows {
			if row.Deleted {
				if p, ok := r.byID[indexHash(row.PathID)]; ok {
					i := r.index[p]
					i.Deleted = true
					i.Hash = [32]byte{}
					i.Version = row.Version
					entries = append(entries, i)
				}
				continue
			}
			m, me := r.crypto.openMetadata(row)
			if me != nil {
				return me
			}
			v := snapshots[m.Path]
			entries = append(entries, IndexEntry{Path: m.Path, Local: v.Local, Hash: v.Hash, Version: row.Version, Directory: v.Directory, Size: v.Size, Mode: v.Mode})
		}
		if err := r.saveEntries(entries); err != nil {
			return err
		}
		batch = nil
		snapshots = map[string]LocalFile{}
		tickets = nil
		return nil
	}
	tombs := tombstoneReader{ctx: ctx, db: r.db}
	defer tombs.close()
	jobs := make([]replicaUploadJob, 0, len(paths))
	for _, p := range paths {
		v := local[p]
		r.mu.Lock()
		rej, blocked := r.rejected[p]
		r.mu.Unlock()
		hash := v.hashString()
		if blocked && rej.Hash == hash && r.now().Before(rej.RetryAt) {
			continue
		}
		if !r.writable {
			r.reject(p, v.Local, hash, ErrDenied, true)
			continue
		}
		if v.Directory {
			if e = durableMkdirAll(r.root, v.Local); e != nil {
				record(e)
				continue
			}
		}
		pid, _ := r.crypto.pathID(p)
		base, e := r.uploadBase(p, pid, &tombs)
		if e != nil {
			return checked, e
		}
		var renameDelete []Mutation
		if old, ok := renames[p]; ok {
			i := r.index[old]
			oldpid, _ := r.crypto.pathID(old)
			renameDelete = []Mutation{{PathID: oldpid, BaseVersion: i.Version, Deleted: true}}
		}
		sealedSize := SealedSize(v.Size)
		metadata := FileMetadata{Path: p, BlobID: strings.Repeat("0", 32), Size: v.Size, Mode: v.Mode, Directory: v.Directory, Hash: hash}
		metadataBytes, e := sealedMetadataSize(metadata)
		if e != nil {
			return checked, e
		}
		request := UploadRequest{SessionID: r.session, PathID: pid, BaseVersion: base, SealedSize: sealedSize, MetadataBytes: metadataBytes}
		jobs = append(jobs, replicaUploadJob{
			p:            p,
			v:            v,
			pid:          pid,
			base:         base,
			metadata:     metadata,
			request:      request,
			renameDelete: renameDelete,
		})
	}
	if len(jobs) > 0 {
		committer := newUploadCommitter(commitBatchLimit, time.Now, func(items []replicaBatchItem) error {
			batch = make([]Mutation, 0, len(items))
			snapshots = make(map[string]LocalFile, len(items))
			tickets = make([]Ticket, 0, len(items))
			for _, item := range items {
				batch = append(batch, item.mutation)
				batch = append(batch, item.renameDelete...)
				snapshots[item.path] = item.file
				tickets = append(tickets, item.ticket)
			}
			err := flush()
			if err != nil {
				for _, t := range tickets {
					_ = r.client.CancelUpload(context.WithoutCancel(ctx), r.folder, t.ID)
				}
				batch = nil
				snapshots = map[string]LocalFile{}
				tickets = nil
			}
			return err
		})
		handleUpload := func(res replicaUploadResult, release func()) error {
			job := res.job
			p, v := job.p, job.v
			switch res.stage {
			case uploadStageReserve:
				if release != nil {
					release()
				}
				var l *LimitError
				if errors.As(res.err, &l) || errors.Is(res.err, ErrQuota) {
					r.reject(p, v.Local, job.metadata.Hash, res.err, true)
					return nil
				}
				if errors.Is(res.err, ErrBusy) {
					touched = true
					return nil
				}
				if errors.Is(res.err, ErrConflict) {
					touched = true
					if ae := r.awaitWinner(p); ae != nil {
						return ae
					}
					if !v.Directory {
						if _, pe := r.preserve(v.Local); pe != nil {
							return pe
						}
					}
					return nil
				}
				record(res.err)
				return nil
			case uploadStageOpen:
				if release != nil {
					release()
				}
				_ = r.client.CancelUpload(ctx, r.folder, res.ticket.ID)
				// A transient open failure (too many open files, an I/O error)
				// retries by path; any other waits for the file to change.
				r.reject(p, v.Local, job.metadata.Hash, res.err, transientFSError(res.err))
				record(res.err)
				return nil
			case uploadStageTransfer:
				if release != nil {
					release()
				}
				if !r.keepPending(p, job.request, v.Hash, res.ticket, res.err) {
					_ = r.client.CancelUpload(ctx, r.folder, res.ticket.ID)
				}
				var pe *os.PathError
				if isTransferError(res.err) || errors.As(res.err, &pe) {
					r.reject(p, v.Local, job.metadata.Hash, res.err, true)
				}
				record(res.err)
				return nil
			case uploadStageSealMeta:
				if release != nil {
					release()
				}
				_ = r.client.CancelUpload(ctx, r.folder, res.ticket.ID)
				return res.err
			default:
				r.mu.Lock()
				delete(r.rejected, p)
				r.mu.Unlock()
				item := replicaBatchItem{
					path:         p,
					file:         v,
					ticket:       res.ticket,
					mutation:     Mutation{PathID: job.pid, BaseVersion: job.base, TicketID: res.ticket.ID, Metadata: res.sealedMeta},
					renameDelete: job.renameDelete,
				}
				if err := committer.add(item, 1+len(job.renameDelete), res.ticket.SealedSize, res.ticket.Expires, release); err != nil {
					_ = r.client.CancelUpload(context.WithoutCancel(ctx), r.folder, res.ticket.ID)
					return err
				}
				return nil
			}
		}
		if e = r.runUploads(ctx, jobs, committer, handleUpload, record); e != nil {
			return checked, e
		}
	}
	// Missing tracked files become CAS tombstones. A failed delete restores the winner on pull.
	deleted := []string{}
	rejectedHashes := r.rejectedHashes()
	for p, v := range changes.entries(r) {
		r.compared++
		if _, ok := local[p]; !ok && !partial && !v.Deleted && !v.Awaiting && !heldDeletes[p] && !r.localBlocked(p) && deleteErr == nil {
			if !r.writable || r.patterns().ignore(v.Local, v.Directory) || (!v.Directory && rejectedHashes[v.Hash]) {
				continue
			}
			deleted = append(deleted, p)
		}
	}
	sort.Slice(deleted, func(i, j int) bool { return len(deleted[i]) > len(deleted[j]) })
	deletes := deleted

	for len(deleted) > 0 {
		n := min(len(deleted), 256)
		group := deleted[:n]
		deleted = deleted[n:]
		mutations := []Mutation{}
		for _, p := range group {
			i := r.index[p]
			pid, _ := r.crypto.pathID(p)
			if r.exactExists(i.Local) {
				continue
			}
			if _, pending := r.retryRows[pid]; pending {
				continue
			}
			mutations = append(mutations, Mutation{PathID: pid, BaseVersion: i.Version, Deleted: true})
		}
		if len(mutations) == 0 {
			continue
		}
		if e = r.validRoot(); e != nil {
			return checked, e
		}
		touched = true
		d, err := r.client.Commit(ctx, r.folder, mutations)
		if errors.Is(err, ErrConflict) {
			var conflict *ConflictError
			if errors.As(err, &conflict) {
				bad := map[string]bool{}
				for _, pid := range conflict.Paths {
					bad[pid] = true
				}
				retry := mutations[:0]
				for _, m := range mutations {
					if !bad[m.PathID] {
						retry = append(retry, m)
					}
				}
				if len(retry) > 0 {
					d, err = r.client.Commit(ctx, r.folder, retry)
				}
			}
		}
		if err != nil {
			if !errors.Is(err, ErrConflict) {
				record(err)
			}
			continue
		}
		entries := make([]IndexEntry, 0, len(d.Rows))
		for _, row := range d.Rows {
			p := r.byID[indexHash(row.PathID)]
			i := r.index[p]
			i.Deleted = true
			i.Hash = [32]byte{}
			i.Version = row.Version
			entries = append(entries, i)
		}
		if e = r.saveEntries(entries); e != nil {
			return checked, e
		}
	}
	if partial {
		// Every due path must have landed or parked again until a later
		// retry. One gone, ignored, blocked or unreadable is a scan's to judge.
		// An upload that failed and parked again (storage down) retries on
		// its own time, so its error doesn't ask for a scan.
		r.localSettled = hydrated && len(local) == due && r.localDone(local, slices.Collect(maps.Keys(local)), nil)
	} else {
		r.localSettled = !r.scanTransient && deleteErr == nil && failures == localFailures && r.localDone(local, paths, deletes)
	}
	if !background || touched || firstError != nil || !r.current() {
		whole := local
		if partial {
			whole = nil
		}
		record(r.pull(ctx, whole))
	}
	if deleteErr == nil && r.allowMassDelete {
		files, bytes := r.presentContent(local)
		r.baselineFiles = int64(files)
		r.baselineBytes = bytes
		if e := r.storeBaseline(); e != nil {
			return checked, e
		}
	}
	if firstError == nil {
		if deleteErr == nil {
			r.allowMassDelete = false
		}
		if r.adoption {
			if _, e := r.db.Exec("DELETE FROM config WHERE key='adoption'"); e != nil {
				return checked, e
			}
		}
		r.adoption = false
	}
	if e = r.refreshGuides(); e != nil {
		record(e)
	}
	return checked, firstError
}

// localDone reports whether a scan's local work all landed: every changed
// path is in the index as scanned, or parked until its rejection's retry, and
// every missing path is a tombstone. Anything else (a busy reservation, a
// conflict, a delete waiting on a remote row) needs another scan, which no
// watcher event will ask for. The caller holds syncMu.
func (r *Replica) localDone(local map[string]LocalFile, paths, deletes []string) bool {
	for _, p := range paths {
		v := local[p]
		if i, ok := r.index[p]; ok && sameFile(v, i) {
			continue
		}
		r.mu.Lock()
		rej, parked := r.rejected[p]
		r.mu.Unlock()
		// A local rejection waits for the file to change; a retry for its time.
		if !parked || rej.Hash != v.hashString() || rej.retry && !r.now().Before(rej.RetryAt) {
			return false
		}
	}
	for _, p := range deletes {
		if i, ok := r.index[p]; ok && !i.Deleted {
			return false
		}
	}
	return true
}

// pull reconciles exactly the delta supplied by the authority, including Full
// deltas that arrive after the preliminary GetFolder. No stability retry loop.
func (r *Replica) pull(ctx context.Context, local map[string]LocalFile) error {
	after := r.version
	var snapshotErr error
	if r.version == 0 {
		if err, ok := r.pullSnapshot(ctx, local); ok {
			snapshotErr = err
			if snapshotErr == nil {
				after = r.version
			} else {
				after = 0
			}
		}
	}
	stream := newPullStream(r, local)
	if pager, ok := r.client.(changesPageClient); ok {
		if e := pager.ChangesPages(ctx, r.folder, after, func(d Delta) error {
			return stream.page(ctx, d, nil)
		}); e != nil {
			return e
		}
	} else {
		delta, e := r.client.Changes(ctx, r.folder, after)
		if e != nil {
			return e
		}
		if e = stream.page(ctx, delta, nil); e != nil {
			return e
		}
	}
	if stream.firstError != nil {
		return stream.firstError
	}
	return snapshotErr
}
func (r *Replica) pullDelta(ctx context.Context, local map[string]LocalFile, delta Delta, snapshotMetadata map[string]FileMetadata) error {
	stream := newPullStream(r, local)
	if e := stream.page(ctx, delta, snapshotMetadata); e != nil {
		return e
	}
	return stream.firstError
}
func (s *pullStream) page(ctx context.Context, delta Delta, snapshotMetadata map[string]FileMetadata) error {
	r := s.r
	lastPage := delta.Next == ""
	if !lastPage {
		s.multiPage = true
	}
	if !s.started {
		s.started = true
		if r.opts.OnDemand && r.version == 0 && (!lastPage || len(r.remoteOnlyPaths) > 0) {
			s.deferOnDemand = true
		}
	}
	snapshotOnly := snapshotMetadata != nil && len(delta.Rows) == len(snapshotMetadata)
	var snapshotVersions map[string]uint64
	if snapshotMetadata != nil && !snapshotOnly {
		snapshotVersions = make(map[string]uint64, len(delta.Rows))
		for _, row := range delta.Rows {
			snapshotVersions[row.PathID] = row.Version
		}
	}
	var e error
	affected := map[string]bool{}
	if delta.Full {
		if !s.fullStarted {
			s.startFull()
		}
		s.observeFull(delta.Rows)
	}
	if lastPage && s.fullStarted {
		if err := s.finishFull(&delta, affected); err != nil {
			return fmt.Errorf("%w: %w", errPullIndex, err)
		}
	}
	for _, row := range delta.Rows {
		if old, ok := r.quarantine[row.PathID]; ok && old.Version != row.Version {
			delete(r.quarantine, row.PathID)
		}
		if old, ok := r.retryRows[row.PathID]; ok && row.Version > old.Version {
			r.dropRetry(row.PathID)
			affected[row.PathID] = true
		}
		if old, ok := r.ignoredRows[row.PathID]; ok && row.Version > old.Version {
			delete(r.ignoredRows, row.PathID)
			affected[row.PathID] = true
		}
	}
	if lastPage {
		for pid, row := range r.retryRows {
			if r.now().Before(r.retryAt[pid]) || !pullRetries(row) {
				continue
			}
			if s.tried[pid] && !r.retryNotes[pid].dependent {
				continue
			}
			delta.Rows = append(delta.Rows, row)
		}
		r.patterns()
		if r.ignoredChanged {
			r.ignoredChanged = false
			for pid, row := range r.ignoredRows {
				delta.Rows = append(delta.Rows, row)
				delete(r.ignoredRows, pid)
				affected[pid] = true
			}
		}
	}
	pruneHorizon := lastPage && (delta.Horizon > r.horizon || s.fullStarted && delta.Horizon > 0)
	if len(delta.Rows) == 0 && !delta.Full && !s.multiPage && !pruneHorizon {
		return nil
	}
	if snapshotOnly && len(delta.Rows) != len(snapshotMetadata) {
		snapshotOnly = false
		snapshotVersions = make(map[string]uint64, len(delta.Rows))
		for _, row := range delta.Rows {
			if _, ok := snapshotMetadata[row.PathID]; ok {
				snapshotVersions[row.PathID] = row.Version
			}
		}
	}
	if !snapshotOnly {
		latest := map[string]Row{}
		for _, row := range delta.Rows {
			old, ok := latest[row.PathID]
			if !ok || row.Version > old.Version {
				latest[row.PathID] = row
			}
		}
		delta.Rows = nil
		for _, row := range latest {
			delta.Rows = append(delta.Rows, row)
		}
	}
	var down int64
	for _, row := range delta.Rows {
		down += row.SealedSize
	}
	r.mu.Lock()
	r.status.PendingDownBytes = down
	r.mu.Unlock()
	// Materialize directory markers before children, including rows in the same batch.
	var metadata map[string]FileMetadata
	if snapshotOnly {
		metadata = snapshotMetadata
		snapshotMetadata = nil
	} else {
		metadata = map[string]FileMetadata{}
		for _, row := range delta.Rows {
			if !row.Deleted {
				if m, ok := snapshotMetadata[row.PathID]; ok && snapshotVersions[row.PathID] == row.Version {
					metadata[row.PathID] = m
					continue
				}
				if old, ok := r.quarantine[row.PathID]; ok && old.Version == row.Version {
					continue
				}
				m, me := r.openMetadata(row)
				if me != nil {
					r.quarantine[row.PathID] = row
					r.addError(fmt.Errorf("remote %s: %w", row.PathID, me))
					s.recordError(me)
					continue
				}
				metadata[row.PathID] = m
			}
		}
		snapshotMetadata = nil
		snapshotVersions = nil
	}
	{
		var newPIDs []string
		total := 0
		for pid, m := range metadata {
			if old, ok := r.index[m.Path]; ok {
				m.Path = old.Path
				metadata[pid] = m
				continue
			}
			if newPIDs == nil {
				newPIDs = make([]string, 0, len(metadata))
			}
			newPIDs = append(newPIDs, pid)
			total += len(m.Path)
		}
		if len(newPIDs) > 0 {
			var pathSlab strings.Builder
			pathSlab.Grow(total)
			for _, pid := range newPIDs {
				pathSlab.WriteString(metadata[pid].Path)
			}
			packed := pathSlab.String()
			off := 0
			for _, pid := range newPIDs {
				m := metadata[pid]
				n := len(m.Path)
				m.Path = packed[off : off+n]
				off += n
				metadata[pid] = m
			}
		}
	}
	if s.deferOnDemand {
		r.planDeferredPlaceholders(metadata)
	} else {
		r.planPlaceholders(metadata)
	}
	defer func() { r.remotePlan = nil }()
	sort.SliceStable(delta.Rows, func(i, j int) bool {
		a, b := delta.Rows[i], delta.Rows[j]
		if a.Deleted != b.Deleted {
			return a.Deleted
		}
		if a.Deleted {
			return len(r.byID[indexHash(a.PathID)]) > len(r.byID[indexHash(b.PathID)])
		}
		ma, mb := metadata[a.PathID], metadata[b.PathID]
		if ma.Directory != mb.Directory {
			return ma.Directory
		}
		depthA, depthB := strings.Count(ma.Path, "/"), strings.Count(mb.Path, "/")
		if depthA != depthB {
			return depthA < depthB
		}
		return ma.Path < mb.Path
	})
	batch := newPullIndexBatch(r, ctx)
	r.pullIndex = batch
	defer func() { r.pullIndex = nil; batch.discard() }()
	// Path-bound ciphertext needs a new upload for a rename, but a peer can
	// move its verified plaintext instead of downloading the same bytes again.
	moved := map[string]bool{}
	sources := map[[32]byte][]Row{}
	for _, row := range delta.Rows {
		if row.Deleted {
			if p, ok := r.byID[indexHash(row.PathID)]; ok {
				i := r.index[p]
				if !i.Deleted && !i.Directory && !r.patterns().ignore(i.Local, false) {
					sources[i.Hash] = append(sources[i.Hash], row)
				}
			}
		}
	}
	for _, row := range delta.Rows {
		m, ok := metadata[row.PathID]
		if len(sources) == 0 || !ok || m.Directory || m.Hash == "" {
			continue
		}
		hash, err := parseHash(m.Hash)
		if err != nil {
			continue
		}
		for len(sources[hash]) > 0 {
			list := sources[hash]
			old := list[len(list)-1]
			sources[hash] = list[:len(list)-1]
			if old.Version != row.Version {
				continue
			}
			i := r.index[r.byID[indexHash(old.PathID)]]
			if e = r.moveRemote(row, m, hash, i); e != nil {
				if batch.err != nil {
					return batch.err
				}
				continue
			}
			moved[old.PathID] = true
			moved[row.PathID] = true
			break
		}
	}
	for p := range r.collapsed {
		if p == "." {
			continue
		}
		if _, ok := r.index[p]; ok {
			continue
		}
		// A valid remote file need not carry directory marker rows.
		if _, e = batch.directory(r.remoteLocal(p, strings.Repeat("0", 64))); e != nil {
			return e
		}
	}
	pending := delta.Rows
	applied := false
	defer func() { cleanupDownloads(r.prefetched); r.prefetched = nil }()
	windowRemaining := 0
	for len(pending) > 0 {
		if e = ctx.Err(); e != nil {
			return e
		}
		if windowRemaining == 0 {
			cleanupDownloads(r.prefetched)
			batch := []Row{}
			var bytes int64
			for _, candidate := range pending {
				m, valid := metadata[candidate.PathID]
				needed := valid && !moved[candidate.PathID] && r.needsDownload(candidate, m)
				if needed && candidate.SealedSize <= downloadWindowBytes {
					if len(batch) >= r.opts.Downloads || bytes > downloadWindowBytes-candidate.SealedSize {
						break
					}
					batch = append(batch, candidate)
					bytes += candidate.SealedSize
				}
				windowRemaining++
				if needed && candidate.SealedSize > downloadWindowBytes {
					break
				}
			}
			r.prefetched = r.stageRows(ctx, batch)
		}
		windowRemaining--
		row := pending[0]
		pending = pending[1:]
		// A batch is drained before refilling; each file is removed immediately after apply.

		if moved[row.PathID] {
			r.dropRetry(row.PathID)
			continue
		}
		if prior, ok := r.retryRows[row.PathID]; ok && prior.Version == row.Version && r.now().Before(r.retryAt[row.PathID]) {
			continue
		}
		delete(r.retryRows, row.PathID)
		delete(r.retryAt, row.PathID)
		if old, ok := r.quarantine[row.PathID]; ok && old.Version == row.Version {
			continue
		}
		e = r.apply(ctx, row, metadata[row.PathID])
		if batch.err != nil {
			return batch.err
		}
		if staged, ok := r.prefetched[row.BlobID]; ok {
			staged.cleanup()
			delete(r.prefetched, row.BlobID)
		}
		if e == nil {
			delete(r.retryNotes, row.PathID)
			applied = true
		} else {
			if errors.Is(e, ErrIntegrity) {
				delete(r.retryNotes, row.PathID)
				r.quarantine[row.PathID] = row
			} else {
				r.retryLater(row, e)
				if s.tried == nil {
					s.tried = map[string]bool{}
				}
				s.tried[row.PathID] = true
			}
			// A directory waits for its children's own rows; its note says so.
			if errors.Is(e, errDirectoryPending) {
				continue
			}
			r.addError(fmt.Errorf("remote %s: %w", row.PathID, e))
			s.recordError(e)
			continue
		}
	}
	metadata = nil
	pending = nil
	trackPending := r.hasPendingDB || len(r.quarantine) > 0 || len(r.ignoredRows) > 0 || len(r.retryRows) > 0
	for _, row := range delta.Rows {
		if trackPending {
			affected[row.PathID] = true
		}
		if row.Deleted && row.Version > 0 {
			s.tombs = append(s.tombs, row.PathID, row.Version)
		}
	}
	delta.Rows = nil
	if applied {
		r.retryDependents()
	}
	if lastPage {
		if s.deferOnDemand {
			if e = s.materializeInitialPlaceholders(ctx, batch, affected); e != nil {
				return e
			}
		}
		if e = r.refreshGuides(); e != nil {
			return fmt.Errorf("%w: %w", errPullIndex, e)
		}
	}
	if e = batch.flush(); e != nil {
		return e
	}
	r.pullIndex = nil
	if pruneHorizon {
		if e = r.pruneHorizon(delta.Horizon); e != nil {
			return fmt.Errorf("%w: %w", errPullIndex, e)
		}
	}
	if !lastPage && len(affected) == 0 && len(s.tombs) < 2*2048 {
		return nil
	}
	// Persist retry rows before advancing the cursor, including locally ignored rows.
	stateTx, se := r.db.Begin()
	if se != nil {
		return se
	}
	defer stateTx.Rollback()
	if len(affected) > 0 {
		pendingIDs := make([]any, 0, len(affected))
		for pid := range affected {
			pendingIDs = append(pendingIDs, pid)
		}
		if e = execIn(ctx, stateTx, "DELETE FROM pending WHERE id IN (", pendingIDs); e != nil {
			return e
		}
		for pid := range affected {
			for kind, set := range map[string]map[string]Row{"quarantine": r.quarantine, "ignored": r.ignoredRows, "retry": r.retryRows} {
				if row, ok := set[pid]; ok {
					saved := pendingRow{Row: row, Kind: kind, RetryAt: r.retryAt[pid]}
					if n, ok := r.retryNotes[pid]; ok && kind == "retry" && n.Version == row.Version {
						saved.Failures, saved.Reason = n.Failures, n.Reason
					}
					b, me := json.Marshal(saved)
					if me != nil {
						return me
					}
					if _, me = stateTx.Exec("INSERT OR REPLACE INTO pending(id,data) VALUES(?,?)", pid, b); me != nil {
						return me
					}
					r.hasPendingDB = true
				}
			}
		}
	}
	// Coalesce short pages of deletes. Until the final page commits the cursor,
	// an interrupted pull replays these rows from the authority.
	if lastPage || len(s.tombs) >= 2*2048 {
		for args := range slices.Chunk(s.tombs, 256) {
			q := "INSERT INTO tombstones(id,version) VALUES " + strings.TrimSuffix(strings.Repeat("(?,?),", len(args)/2), ",") + " ON CONFLICT(id) DO UPDATE SET version=excluded.version WHERE excluded.version>tombstones.version"
			if _, e = stateTx.Exec(q, args...); e != nil {
				return e
			}
		}
		s.tombs = nil
	}
	if lastPage {
		if delta.Horizon > r.horizon {
			if _, e = stateTx.Exec("DELETE FROM tombstones WHERE version <= ?", delta.Horizon); e != nil {
				return e
			}
			if e = storeHorizon(stateTx, delta.Horizon); e != nil {
				return e
			}
		}
		if _, e = stateTx.Exec("INSERT OR REPLACE INTO config(key,value) VALUES('ignore',?)", r.ignoreFingerprint); e != nil {
			return e
		}
		collapsed, ce := json.Marshal(r.collapsed)
		if ce != nil {
			return ce
		}
		if _, e = stateTx.Exec("INSERT INTO config(key,value) VALUES('collapsed',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", string(collapsed)); e != nil {
			return e
		}
		if _, e = stateTx.Exec("INSERT INTO config(key,value) VALUES('version',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", delta.Version); e != nil {
			return e
		}
	}
	if e = stateTx.Commit(); e != nil {
		return e
	}
	if !lastPage {
		return nil
	}
	r.version = delta.Version
	if delta.Horizon > r.horizon {
		r.horizon = delta.Horizon
	}
	r.mu.Lock()
	r.status.Version = r.version
	r.status.Quarantined = r.quarantinedStatus()
	r.status.LastSync = time.Now()
	// Without a whole scan's files, what waits to upload is the last scan's.
	if s.local != nil {
		remaining := int64(0)
		for p, v := range s.local {
			if i, ok := r.index[p]; !ok || !sameFile(v, i) {
				if _, e := r.root.Lstat(v.Local); e == nil {
					remaining += SealedSize(v.Size)
				}
			}
		}
		r.status.PendingUpBytes = remaining
	}
	r.status.PendingDownBytes = 0
	r.mu.Unlock()
	return nil
}

// reject keeps a local file from uploading until RetryAt. retry says only
// time can lift the refusal, so the file is tried again then by path.
func (r *Replica) reject(p, local, h string, e error, retry bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.rejected[p] = Rejection{Path: p, Reason: e.Error(), Hash: h, RetryAt: r.wallNow().Add(r.opts.RetryInterval), Local: local, retry: retry}
}

// inspectRejections reads again the files whose upload retry came due, and
// says how many came due. One gone, blocked, ignored or unreadable is left
// out, and the pass leaves the tree to a scan. The caller holds syncMu.
func (r *Replica) inspectRejections() (map[string]LocalFile, int) {
	out := map[string]LocalFile{}
	due := r.dueRejections()
	for p, local := range due {
		if r.localBlocked(p) {
			continue
		}
		// Directories too: a read-only or quota refusal parks a folder's
		// creation like a file's upload.
		if r.safe(local) != nil {
			continue
		}
		before, e := r.root.Lstat(local)
		if e != nil {
			continue
		}
		v, sig, settled, e := r.inspectStat(r.root, local, p, local, before)
		if e == nil && !r.patterns().ignore(local, v.Directory) {
			out[p] = v
			if settled && !v.Directory {
				if i, ok := r.index[p]; !ok || !sameFile(v, i) {
					if r.pendingHashes == nil {
						r.pendingHashes = map[string]pendingHash{}
					}
					r.pendingHashes[local] = pendingHash{sig: sig, hash: v.Hash}
				}
			}
		}
	}
	return out, len(due)
}
func (r *Replica) preserve(local string) (string, error) {
	if e := r.safe(local); e != nil {
		return "", e
	}
	if _, e := r.root.Lstat(local); errors.Is(e, os.ErrNotExist) {
		return "", nil
	} else if e != nil {
		return "", e
	}
	if f, e := openLocal(r.root, local); e == nil {
		info, se := f.Stat()
		if se == nil && info.Mode().IsRegular() {
			se = f.Sync()
		}
		f.Close()
		if se != nil {
			return "", se
		}
	} else {
		return "", e
	}
	name := variantPath(local, fmt.Sprintf(" (conflict from %s %s-%s)", r.opts.Name, time.Now().UTC().Format("20060102T150405.000000000Z"), randomID()))
	if _, e := NormalizePath(name); e != nil {
		return "", e
	}
	if e := renameIfAbsent(r.root, local, name); e != nil {
		return "", e
	}
	if e := r.syncParent(name); e != nil {
		return "", e
	}
	r.addConflict(name)
	return name, nil
}
func (r *Replica) syncParent(p string) error {
	dir := path.Dir(p)
	f, e := r.root.Open(dir)
	if e != nil {
		return e
	}
	defer f.Close()
	return syncDirectoryFile(f)
}
func (r *Replica) localPath(p, pid string) string {
	if v, ok := r.index[p]; ok && !v.Deleted {
		return v.Local
	}
	parts := strings.Split(p, "/")
	candidate := ""
	for n, part := range parts {
		remote := strings.Join(parts[:n+1], "/")
		if v, ok := r.index[remote]; ok && !v.Deleted && v.Directory {
			candidate = v.Local
			continue
		}
		desired := path.Join(candidate, part)
		isParent := n < len(parts)-1
		collision := func(c string) bool {
			if other, ok := r.pathByLocal(c); ok && other != remote && !r.index[other].Deleted {
				return true
			}
			if other, ok := r.foldedPath(foldPath(c)); ok && other != remote && !r.index[other].Deleted {
				return true
			}
			var info os.FileInfo
			var e error
			if r.pullIndex != nil {
				info, e = r.pullIndex.lookup(c)
			} else {
				info, e = r.root.Lstat(c)
			}
			if e == nil {
				if c != desired {
					return true
				}
				if info.Mode()&os.ModeSymlink != 0 {
					return false
				}
				if !r.exactExists(c) || (isParent && !info.IsDir()) {
					return true
				}
			}
			return false
		}
		candidate = desired
		for serial := 0; collision(candidate); serial++ {
			suffix := " (case conflict " + pid[:32] + ")"
			if serial > 0 {
				suffix = fmt.Sprintf(" (case conflict %s-%d)", pid[:32], serial)
			}
			candidate = variantPath(desired, suffix)
			// Never reuse an untracked existing alias. It may be another user's file.
			if _, e := r.root.Lstat(candidate); e == nil {
				continue
			}
		}
	}
	return candidate
}

var errAfterDownload = errors.New("local failure after download")

// A directory tombstone waits while tracked children are still live.
var errDirectoryPending = errors.New("directory delete waits for tracked children")

// errMissingDeferred holds a row for one pass while a tracked file's missing
// local copy may be a move the next scan pairs up. It is a planned wait.
var errMissingDeferred = fmt.Errorf("%w: local copy missing; waiting one pass for a move", ErrBusy)

func (r *Replica) openMetadata(row Row) (FileMetadata, error) {
	r.metadataOpens++
	return r.crypto.openMetadata(row)
}

func (r *Replica) apply(ctx context.Context, row Row, m FileMetadata) (err error) {
	downloaded := false
	defer func() {
		if err != nil && downloaded && !errors.Is(err, ErrIntegrity) && !errors.Is(err, errLocalObstacle) && !isTransferError(err) {
			err = fmt.Errorf("%w: %w", errAfterDownload, err)
		}
	}()
	p, known := r.byID[indexHash(row.PathID)]
	i := r.index[p]
	if row.Deleted {
		r.guidesDirty = true
		if known && i.RemoteOnly {
			i.Deleted = true
			i.Version = row.Version
			return r.save(i)
		}
		if !known && len(row.Metadata) > 0 {
			m, e := r.openMetadata(row)
			if e != nil {
				return e
			}
			p = m.Path
			i = IndexEntry{Path: p, Local: p, Hash: indexHash(m.Hash), Directory: m.Directory, Size: m.Size, Mode: m.Mode}
			// A tombstone can be the first row replayed after a placeholder's
			// directory was durable but its index transaction had not committed.
			if r.opts.OnDemand && !m.Directory {
				if info, err := r.root.Lstat(p); err == nil && emptyPlaceholder(info) {
					i.Placeholder = true
					i.Size = m.Size
					i.Dev = device(info)
					i.Inode = inodeOf(info)
				}
			}
			v, err := r.inspect(p, p)
			if i.Placeholder && r.placeholderAt(i, p) {
				v = LocalFile{Path: p, Local: p, Hash: i.Hash, Size: i.Size, Mode: i.Mode}
				err = nil
			}
			if err == nil && (v.hashString() != m.Hash || r.adoption) {
				i.Deleted = true
				i.Version = row.Version
				return r.save(i)
			}
			if err == nil {
				i.Mode = v.Mode
			}
			known = true
		}
		if !known {
			return nil
		}
		if r.patterns().ignore(i.Local, i.Directory) {
			i.Deleted = true
			i.Version = row.Version
			return r.save(i)
		}
		if !r.exactExists(i.Local) {
			i.Deleted = true
			i.Hash = [32]byte{}
			i.Version = row.Version
			return r.save(i)
		}
		if e := r.safe(i.Local); e != nil {
			if errors.Is(e, os.ErrNotExist) {
				i.Deleted = true
				i.Hash = [32]byte{}
				i.Version = row.Version
				return r.save(i)
			}
			return e
		}
		if r.placeholderAt(i, i.Local) {
			if e := r.root.Remove(i.Local); e != nil {
				return e
			}
			if e := r.syncParent(i.Local); e != nil {
				return e
			}
			i.Deleted = true
			i.Hash = [32]byte{}
			i.Version = row.Version
			return r.save(i)
		}
		v, e := r.inspect(p, i.Local)
		if e == nil && !sameFile(v, i) && !v.Directory {
			if _, e = r.preserve(i.Local); e != nil {
				return e
			}
		} else if e == nil {
			if e = r.root.Remove(i.Local); e != nil {
				if !v.Directory {
					return e
				}
				if e = r.removeIgnored(i.Local); e != nil {
					return e
				}
				if e = r.root.Remove(i.Local); e != nil {
					// Wait for children whose own rows may still delete them. Past
					// directoryWaits failing passes, children that are live and not
					// waiting on a remote delete keep the directory, untracked.
					if r.dirLocalLiveBelow(i.Local) > 0 {
						if r.retryNotes[row.PathID].Failures < directoryWaits {
							return errDirectoryPending
						}
						prefix := i.Local + "/"
						for pid, pending := range r.retryRows {
							if !pending.Deleted {
								continue
							}
							if child, ok := r.byID[indexHash(pid)]; ok && child != p {
								if entry := r.index[child]; !entry.Deleted && strings.HasPrefix(entry.Local, prefix) {
									return errDirectoryPending
								}
							}
						}
					}
					// User-ignored or still-live contents survive. The directory becomes untracked.
					i.Deleted = true
					i.Hash = [32]byte{}
					i.Version = row.Version
					return r.save(i)
				}
				if e = r.syncParent(i.Local); e != nil {
					return e
				}
			} else {
				if e = r.syncParent(i.Local); e != nil {
					return e
				}
			}
		} else if !errors.Is(e, os.ErrNotExist) {
			return e
		}
		i.Deleted = true
		i.Hash = [32]byte{}
		i.Version = row.Version
		return r.save(i)
	}
	var e error
	var hash [32]byte
	if !m.Directory {
		if hash, e = parseHash(m.Hash); e != nil || m.Hash == "" {
			return ErrIntegrity
		}
	}
	p = m.Path
	if r.opts.OnDemand && r.remotePlan[p] {
		if old, ok := r.index[p]; !ok || old.Deleted || old.RemoteOnly {
			return r.saveRemoteOnly(row, m)
		}
	}
	for parent := p; parent != "."; parent = path.Dir(parent) {
		if old, ok := r.foldedPath(foldPath(parent)); ok && old != parent {
			pid, _ := r.crypto.pathID(old)
			if pending, ok := r.retryRows[pid]; ok && pending.Deleted {
				return ErrBusy
			}
		}
	}
	if prior, ok := r.index[p]; ok && !prior.Deleted && prior.Local != p && !r.exactExists(prior.Local) && r.exactExists(p) {
		if actual, err := r.inspect(p, p); err == nil && actual.Directory == prior.Directory && actual.Hash == prior.Hash {
			prior.Local = p
			if err = r.save(prior); err != nil {
				return err
			}
		}
	}
	local := r.localPath(p, row.PathID)
	if _, e = NormalizePath(local); e != nil {
		return e
	}
	var fast os.FileInfo
	fastErr := errors.New("none")
	if r.pullIndex != nil {
		fast, fastErr = r.pullIndex.lookup(local)
		if fastErr != nil && !errors.Is(fastErr, os.ErrNotExist) {
			return fastErr
		}
		if fastErr == nil {
			if fast.Mode()&os.ModeSymlink != 0 {
				return errLocalObstacle
			}
			if fast.IsDir() {
				if e = r.safe(local); e != nil {
					return e
				}
			}
		}
	} else if e = r.safe(local); e != nil {
		return e
	}
	i, known = r.index[p]
	if known && i.Version >= row.Version && !i.Awaiting {
		return nil
	}
	if known && !i.Deleted && !i.RemoteOnly && !i.Awaiting && !r.exactExists(i.Local) {
		generation, seen := r.missingDeferred[row.PathID]
		if !seen {
			r.missingDeferred[row.PathID] = r.generation
			return errMissingDeferred
		}
		if generation == r.generation {
			return errMissingDeferred
		}
	}
	delete(r.missingDeferred, row.PathID)
	// Ignore a remote path locally but keep its row unacknowledged in the index. It remains on the server.
	patterns := r.patterns()
	if patterns.ignore(m.Path, m.Directory) || patterns.ignore(local, m.Directory) {
		r.ignoredRows[row.PathID] = row
		return nil
	}
	if !m.Directory && errors.Is(fastErr, os.ErrNotExist) {
	} else if !m.Directory && !r.placeholderAt(i, local) {
		canAdopt := fastErr != nil || (fast.Mode().IsRegular() && fast.Size() == m.Size)
		if canAdopt && known && !i.Deleted && !i.Awaiting && !r.adoption && !i.Placeholder && i.Hash != hash {
			canAdopt = false
		}
		if canAdopt {
			if v, ve := r.inspect(p, local); ve == nil && !v.Directory && v.Hash == hash && v.Size == m.Size {
				if e = durableMkdirAll(r.root, path.Dir(local)); e != nil {
					return e
				}
				f, oe := openLocal(r.root, local)
				if oe != nil {
					return oe
				}
				e = applyMode(f, m.Mode, false, r.localMode(local, false))
				if e == nil {
					e = f.Sync()
				}
				f.Close()
				if e != nil {
					return e
				}
				if e = r.syncParent(local); e != nil {
					return e
				}
				return r.save(r.stampFile(IndexEntry{Path: p, Local: local, Hash: hash, Version: row.Version, Size: m.Size, Mode: r.localMode(local, false)}))
			}
		}
	}
	if !m.Directory && r.opts.OnDemand && (!known || i.Deleted || i.Placeholder) {
		info, se := fast, fastErr
		if fastErr != nil && !errors.Is(fastErr, os.ErrNotExist) {
			info, se = r.root.Lstat(local)
		}
		if errors.Is(se, os.ErrNotExist) || (se == nil && (r.ownsPlaceholder(i, info) || emptyPlaceholder(info))) {
			return r.writePlaceholder(row, m, local, i)
		}
	}
	if m.Directory {
		if m.Size != 0 || m.Hash != "directory" {
			return ErrIntegrity
		}
		if fastErr != nil && !errors.Is(fastErr, os.ErrNotExist) || (fastErr == nil && !fast.IsDir()) {
			if v, ve := r.inspect(p, local); ve == nil && !v.Directory {
				if _, e = r.preserve(local); e != nil {
					return e
				}
			}
		}
		d, de := r.pullIndex.directory(local)
		if de != nil {
			return de
		}
		if e = r.chmod(local, m.Mode, true); e != nil {
			return e
		}
		return r.save(IndexEntry{Path: p, Local: local, Hash: indexHash("directory"), Version: row.Version, Directory: true, Mode: r.localMode(local, true), Dev: device(d.info), Inode: inodeOf(d.info)})
	}
	if e = durableMkdirAll(r.root, path.Dir(local)); e != nil {
		return e
	}
	if e = r.safe(local); e != nil {
		return e
	}
	if info, le := r.root.Lstat(local); le != nil {
		if !errors.Is(le, os.ErrNotExist) {
			return le
		}
	} else if _, _, pe := r.inspectPlaceholder(p, local, info); pe != nil {
		return pe
	} else if !info.IsDir() && !info.Mode().IsRegular() {
		return fmt.Errorf("%w: unsupported entry %s", errLocalObstacle, local)
	}
	temp := path.Join(path.Dir(local), ".drivesync-tmp-"+randomID())
	f, e := r.root.OpenFile(temp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if e != nil {
		return e
	}
	defer r.root.Remove(temp)
	stream, e := r.contentStream(ctx, row)
	if e != nil {
		f.Close()
		return e
	}
	h := blake3.New()
	counter := &countWriter{Writer: io.MultiWriter(f, h)}
	received := &countReader{Reader: stream}
	downloaded = true
	e = OpenContent(counter, received, r.crypto.key, r.folder, row.BlobID, row.PathID)
	stream.Close()
	e = storedContentError(e, received.n, row.SealedSize)
	if e == nil && (counter.n != m.Size || !equalDigest(h.Sum(nil), hash)) {
		e = ErrIntegrity
	}
	if e == nil {
		e = applyMode(f, m.Mode, false, r.localMode(local, false))
	}
	if e == nil {
		e = f.Sync()
	}
	ce := f.Close()
	if e == nil {
		e = ce
	}
	if e != nil {
		return e
	}
	// Inspect immediately before publishing: edits during download are preserved too.
	// A no-overwrite rename is used when the destination should be absent. Replacing
	// the indexed bytes is the one path where the destination is expected to exist.
	v, ve := r.inspect(p, local)
	replaceExisting := false
	if ve == nil {
		dirty := (!known || !sameFile(v, i)) && (v.Directory || v.Hash != hash || v.Size != m.Size)
		if dirty && !v.Directory && r.adoption {
			conflict := variantPath(local, " (conflict from authority "+randomID()+")")
			if e = renameIfAbsent(r.root, temp, conflict); e != nil {
				return e
			}
			if e = r.syncParent(conflict); e != nil {
				return e
			}
			r.addConflict(conflict)
			// The authority hash belongs to the conflict copy. Leave the local file unstamped so the next scan hashes it.
			return r.save(IndexEntry{Path: p, Local: local, Hash: hash, Version: row.Version, Size: m.Size, Mode: r.localMode(local, false)})
		}
		if dirty || v.Directory {
			if _, e = r.preserve(local); e != nil {
				return e
			}
		} else {
			replaceExisting = true
		}
	} else if !errors.Is(ve, os.ErrNotExist) {
		return ve
	}
	if e = r.safe(local); e != nil {
		return e
	}
	if replaceExisting {
		if e = r.root.Rename(temp, local); e != nil {
			return e
		}
	} else if e = renameIfAbsent(r.root, temp, local); e != nil {
		return e
	}
	if e = r.syncParent(local); e != nil {
		return e
	}
	return r.save(r.stampFile(IndexEntry{Path: p, Local: local, Hash: hash, Version: row.Version, Size: m.Size, Mode: r.localMode(local, false)}))
}

type countWriter struct {
	io.Writer
	n int64
}

func (w *countWriter) Write(p []byte) (int, error) {
	n, e := w.Writer.Write(p)
	w.n += int64(n)
	return n, e
}

func mustReadDir(p string) []os.DirEntry { entries, _ := os.ReadDir(p); return entries }
func (r *Replica) patterns() *ignoreRules {
	if r.ruleSnap != nil {
		return r.ruleSnap
	}
	rules, e := r.readRules()
	if e != nil {
		rules = r.opts.Ignore
	}
	return compileIgnoreRules(rules, r.opts.GuideName)
}

// readRules loads ignore rules once. The caller of Sync keeps the result for
// the whole pass, so an editor replacing .drivesyncignore cannot open a window
// with no rules. A file that exists but is not a readable regular file pauses.
func (r *Replica) readRules() ([]string, error) {
	patterns := append([]string(nil), r.opts.Ignore...)
	info, e := r.root.Lstat(".drivesyncignore")
	if e == nil && info.Mode().IsRegular() && info.Mode()&os.ModeSymlink == 0 {
		f, oe := openLocal(r.root, ".drivesyncignore")
		if oe != nil {
			return nil, fmt.Errorf(".drivesyncignore unreadable; sync paused: %w", oe)
		}
		b, re := io.ReadAll(io.LimitReader(f, 64*1024))
		f.Close()
		if re != nil {
			return nil, fmt.Errorf(".drivesyncignore unreadable; sync paused: %w", re)
		}
		patterns = append(patterns, strings.Split(string(b), "\n")...)
	} else if !errors.Is(e, os.ErrNotExist) {
		return nil, fmt.Errorf(".drivesyncignore must be a readable regular file; sync paused")
	}
	fingerprint := fmt.Sprintf("%x", blake3.Sum256([]byte(strings.Join(patterns, "\n")+"\x00guide:"+foldPath(r.opts.GuideName))))
	if fingerprint != r.ignoreFingerprint {
		r.ignoredChanged = true
		r.ignoreFingerprint = fingerprint
	}
	return patterns, nil
}

func (r *Replica) presentContent(local map[string]LocalFile) (int, int64) {
	files := 0
	var bytes int64
	patterns := r.patterns()
	for p, entry := range r.index {
		if entry.Deleted || entry.RemoteOnly || entry.Directory || r.localBlocked(p) || patterns.ignore(entry.Local, entry.Directory) {
			continue
		}
		v, ok := local[p]
		if !ok || v.Directory {
			continue
		}
		files++
		bytes += v.Size
	}
	return files, bytes
}

func (r *Replica) storeBaseline() error {
	_, e := r.db.Exec(`INSERT INTO config(key,value) VALUES('baseline-files',?),('baseline-bytes',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value`, strconv.FormatInt(r.baselineFiles, 10), strconv.FormatInt(r.baselineBytes, 10))
	return e
}

func (r *Replica) rejectedHashes() map[[32]byte]bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.rejected) == 0 {
		return nil
	}
	out := make(map[[32]byte]bool, len(r.rejected))
	for _, rej := range r.rejected {
		if rej.Hash == "" || rej.Hash == "directory" {
			continue
		}
		if h, e := parseHash(rej.Hash); e == nil {
			out[h] = true
		}
	}
	return out
}

func (r *Replica) hashUnportable(local string) string {
	f, e := openLocal(r.root, local)
	if e != nil {
		f, e = os.Open(filepath.Join(r.dir, filepath.FromSlash(local)))
		if e != nil {
			return ""
		}
	}
	defer f.Close()
	info, e := f.Stat()
	if e != nil || !info.Mode().IsRegular() {
		return ""
	}
	h := blake3.New()
	if _, e = io.Copy(h, f); e != nil {
		return ""
	}
	return fmt.Sprintf("%x", h.Sum(nil))
}

func tightenState(dir string) {
	entries, e := os.ReadDir(dir)
	if e != nil {
		return
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		_ = os.Chmod(filepath.Join(dir, entry.Name()), 0600)
	}
}

func variantPath(p, suffix string) string {
	name := path.Base(p)
	ext := path.Ext(name)
	if len(ext) > 32 {
		ext = ""
	}
	stem := strings.TrimSuffix(name, ext)
	maximum := 255 - len(suffix) - len(ext)
	for len(stem) > maximum {
		_, size := utf8.DecodeLastRuneInString(stem)
		stem = stem[:len(stem)-size]
	}
	variant := path.Join(path.Dir(p), stem+suffix+ext)
	if len(variant) > 4096 {
		return stem + suffix + ext
	}
	return variant
}
func (r *Replica) persistStatus() error {
	b, e := json.MarshalIndent(r.Status(), "", "  ")
	if e != nil {
		return e
	}
	if slices.Equal(b, r.lastStatus) {
		return nil
	}
	f, e := os.CreateTemp(r.opts.StateDir, "status-")
	if e != nil {
		return e
	}
	defer os.Remove(f.Name())
	_, e = f.Write(b)
	ce := f.Close()
	if e == nil {
		e = ce
	}
	if e != nil {
		return e
	}
	if e = os.Rename(f.Name(), filepath.Join(r.opts.StateDir, "status.json")); e != nil {
		return e
	}
	r.lastStatus = b
	return nil
}

func (r *Replica) pathByLocal(l string) (string, bool) {
	if len(r.byLocal) > 0 {
		if p, ok := r.byLocal[l]; ok {
			return p, true
		}
	}
	if i, ok := r.index[l]; ok && !i.Deleted && i.Local == l {
		return i.Path, true
	}
	return "", false
}

func (r *Replica) foldedPath(f string) (string, bool) {
	if len(r.byFold) > 0 {
		if p, ok := r.byFold[f]; ok {
			return p, true
		}
	}
	return r.pathByLocal(f)
}

func (r *Replica) unremember(p string) {
	if old, ok := r.index[p]; ok {
		if old.Placeholder && !old.Deleted {
			r.mu.Lock()
			r.status.Placeholders--
			r.status.PlaceholderBytes -= old.Size
			r.mu.Unlock()
		}
		if len(r.byLocal) > 0 && r.byLocal[old.Local] == p {
			delete(r.byLocal, old.Local)
		}
		if len(r.byFold) > 0 {
			folded := foldPath(old.Local)
			if r.byFold[folded] == p {
				delete(r.byFold, folded)
			}
		}
		pid, _ := r.crypto.pathID(p)
		delete(r.byID, indexHash(pid))
		delete(r.pendingHashes, old.Local)
		r.trackSpecial(old, false)
		delete(r.index, p)
		r.touch(old.Local)
	}
}

// touch marks local's folder for the next scan: the replica changed what it
// tracks there, and with it, most likely, the file, before its watcher could
// say so.
func (r *Replica) touch(local string) {
	if r.touched == nil {
		r.touched = map[string]bool{}
	}
	r.touched[foldPath(path.Dir(local))] = true
}
func (r *Replica) Remember(v IndexEntry) {
	if old, ok := r.index[v.Path]; ok {
		v.Path = old.Path
	}
	if v.Local == v.Path {
		v.Local = v.Path
	}
	r.unremember(v.Path)
	delete(r.pendingHashes, v.Local)
	r.trackSpecial(v, true)
	r.index[v.Path] = v
	r.touch(v.Local)
	if v.Placeholder && !v.Deleted {
		r.mu.Lock()
		r.status.Placeholders++
		r.status.PlaceholderBytes += v.Size
		r.mu.Unlock()
	}
	pid, _ := r.crypto.pathID(v.Path)
	r.byID[indexHash(pid)] = v.Path
	if !v.Deleted {
		if v.Local != v.Path {
			r.byLocal[v.Local] = v.Path
		}
		if folded := foldPath(v.Local); folded != v.Local {
			r.byFold[folded] = v.Path
		}
	}
}

func isLimit(e error) bool { var l *LimitError; return errors.As(e, &l) || errors.Is(e, ErrQuota) }
func (r *Replica) awaitWinner(p string) error {
	if i, ok := r.index[p]; ok {
		i.Awaiting = true
		return r.save(i)
	}
	return nil
}
func (r *Replica) exactExists(p string) bool {
	info, err := r.root.Lstat(p)
	if err != nil {
		return !errors.Is(err, os.ErrNotExist)
	}
	if r.rootExact && r.rootDev != 0 && device(info) == r.rootDev && !strings.Contains(p, "/") {
		return true
	}
	if exact, known := exactDiskPath(r.root, p); known {
		return exact
	}
	parts := strings.Split(p, "/")
	for i, part := range parts {
		dir := "."
		if i > 0 {
			dir = strings.Join(parts[:i], "/")
		}
		f, e := r.root.Open(dir)
		if e != nil {
			return !errors.Is(e, os.ErrNotExist)
		}
		r.exactListings++
		entries, e := f.ReadDir(-1)
		f.Close()
		if e != nil {
			return !errors.Is(e, os.ErrNotExist)
		}
		found := false
		for _, v := range entries {
			if v.Name() == part {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func (r *Replica) localBlocked(p string) bool {
	for {
		if r.blockedLocal[p] {
			return true
		}
		p = path.Dir(p)
		if p == "." {
			return r.blockedLocal["."]
		}
	}
}

func (r *Replica) blockLocal(local string) {
	r.blockedLocal[r.remotePath(local)] = true
	if old, ok := r.foldedPath(foldPath(local)); ok {
		r.blockedLocal[old] = true
	}
	for parent := path.Dir(local); parent != "."; parent = path.Dir(parent) {
		if old, ok := r.foldedPath(foldPath(parent)); ok {
			r.blockedLocal[old+strings.TrimPrefix(local, parent)] = true
			break
		}
	}
}

func globPath(pattern, names []string) bool {
	if len(pattern) == 0 {
		return len(names) == 0
	}
	if pattern[0] == "**" {
		for i := 0; i <= len(names); i++ {
			if globPath(pattern[1:], names[i:]) {
				return true
			}
		}
		return false
	}
	if len(names) == 0 {
		return false
	}
	ok, _ := path.Match(pattern[0], names[0])
	return ok && globPath(pattern[1:], names[1:])
}

func (r *Replica) localMode(local string, directory bool) uint32 {
	if info, e := r.root.Lstat(local); e == nil {
		return uint32(info.Mode().Perm())
	}
	if directory {
		return 0700
	}
	return 0600
}
func applyMode(f *os.File, remote uint32, directory bool, local uint32) error {
	mode := local&^0100 | remote&0100 | 0600
	if directory {
		mode |= 0100
	}
	return f.Chmod(os.FileMode(mode))
}
func (r *Replica) chmod(local string, remote uint32, directory bool) error {
	f, e := openLocal(r.root, local)
	if e != nil {
		return e
	}
	defer f.Close()
	return applyMode(f, remote, directory, r.localMode(local, directory))
}

func (r *Replica) moveRemote(row Row, m FileMetadata, hash [32]byte, old IndexEntry) error {
	if foldPath(old.Local) == foldPath(m.Path) && old.Local != m.Path {
		return ErrBusy
	}
	local := r.localPath(m.Path, row.PathID)
	if known, ok := r.index[m.Path]; ok && !known.Deleted && !r.exactExists(known.Local) {
		return ErrBusy
	}
	if r.patterns().ignore(local, false) {
		return ErrBusy
	}
	if r.placeholderAt(old, old.Local) {
		return r.movePlaceholder(row, m, old, local)
	}
	v, e := r.inspect(old.Path, old.Local)
	if e != nil {
		return e
	}
	if v.Directory || v.Hash != hash || v.Size != m.Size {
		return ErrBusy
	}
	if r.exactExists(local) && local != old.Local {
		return ErrBusy
	}
	if e = r.safe(local); e != nil {
		return e
	}
	if e = durableMkdirAll(r.root, path.Dir(local)); e != nil {
		return e
	}
	if local != old.Local {
		if e = renameIfAbsent(r.root, old.Local, local); e != nil {
			return e
		}
	}
	if e = r.chmod(local, m.Mode, false); e != nil {
		return e
	}
	f, e := openLocal(r.root, local)
	if e != nil {
		return e
	}
	e = f.Sync()
	f.Close()
	if e != nil {
		return e
	}
	if e = r.syncParent(local); e != nil {
		return e
	}
	if e = r.syncParent(old.Local); e != nil {
		return e
	}
	old.Deleted = true
	old.Mtime, old.Ctime = 0, 0
	old.Version = row.Version
	if e = r.save(old); e != nil {
		return e
	}
	return r.save(r.stampFile(IndexEntry{Path: m.Path, Local: local, Hash: hash, Version: row.Version, Size: m.Size, Mode: r.localMode(local, false)}))
}

// pendingUpload is a ticket whose direct upload failed after the authority
// claimed it. Sending the same content again reuses it, so retries share one
// reservation instead of each holding a new one until its lease ends.
type pendingUpload struct {
	ticket  Ticket
	request UploadRequest
	hash    [32]byte
	until   time.Time
}

// maxPendingUploads bounds the tickets a replica keeps between passes.
const maxPendingUploads = 64

// takePending returns the claimed ticket kept for p when the same content is
// being sent under the same request. A ticket that no longer matches is
// cancelled.
func (r *Replica) takePending(ctx context.Context, p string, request UploadRequest, hash [32]byte) (Ticket, bool) {
	r.mu.Lock()
	pending, ok := r.pendingUploads[p]
	delete(r.pendingUploads, p)
	r.mu.Unlock()
	if !ok {
		return Ticket{}, false
	}
	if pending.request == request && pending.hash == hash && time.Now().Before(pending.until) {
		return pending.ticket, true
	}
	_ = r.client.CancelUpload(ctx, r.folder, pending.ticket.ID)
	return Ticket{}, false
}

// keepPending keeps the ticket of a direct upload that failed with its claim
// standing, until the time the error says the claim is known to last. The
// authority's lease runs longer, so a kept ticket does not lapse in use.
func (r *Replica) keepPending(p string, request UploadRequest, hash [32]byte, t Ticket, failure error) bool {
	var pending *pendingError
	if !errors.As(failure, &pending) {
		return false
	}
	now := time.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.pendingUploads == nil {
		r.pendingUploads = map[string]pendingUpload{}
	}
	for path, kept := range r.pendingUploads {
		if !now.Before(kept.until) {
			delete(r.pendingUploads, path)
		}
	}
	if len(r.pendingUploads) >= maxPendingUploads || !now.Before(pending.until) {
		return false
	}
	r.pendingUploads[p] = pendingUpload{ticket: t, request: request, hash: hash, until: pending.until}
	return true
}
