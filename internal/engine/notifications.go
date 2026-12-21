package engine

import (
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

type publications struct {
	mu      sync.Mutex
	active  map[string]bool
	running bool
}

func (p *publications) begin(key string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.active[key] {
		return false
	}
	p.active[key] = true
	return true
}

func (p *publications) end(key string) {
	p.mu.Lock()
	delete(p.active, key)
	p.mu.Unlock()
}

func (p *publications) live(key string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.active[key]
}

func (p *publications) startRun() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.running {
		return false
	}
	p.running = true
	return true
}

func (p *publications) stopRun() {
	p.mu.Lock()
	p.running = false
	p.mu.Unlock()
}

// Waits hold entries only while active. A mutation wakes only its folder.
type folderWake struct {
	ch      chan struct{}
	refs    int
	version uint64
	subs    map[*multiWait]struct{}
}

type notifications struct {
	authChanges atomic.Uint64 // invalidates recent stream checks across grant changes
	creationKey FolderKey     // used by stores without a durable key
	pubs        publications
	mu          sync.Mutex
	gen         uint64
	folders     map[string]*folderWake
	principals  map[string]int
	maxWaits    int
}

func newNotifications() *notifications {
	return &notifications{
		creationKey: NewFolderKey(),
		pubs:        publications{active: map[string]bool{}},
		folders:     map[string]*folderWake{},
		principals:  map[string]int{},
		maxWaits:    defaultMaxWaitsPerPrincipal,
	}
}

const defaultMaxWaitsPerPrincipal = 256

func (n *notifications) setMaxWaits(limit int) {
	if limit <= 0 {
		limit = defaultMaxWaitsPerPrincipal
	}
	n.mu.Lock()
	n.maxWaits = limit
	n.mu.Unlock()
}

func (n *notifications) generation() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.gen
}

func (n *notifications) bumpGen() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.gen++
	return n.gen
}

func (n *notifications) noteVersion(id string, version uint64) {
	n.mu.Lock()
	if w := n.folders[id]; w != nil && version > w.version {
		w.version = version
		w.notify(id, version)
	}
	n.mu.Unlock()
}

func (n *notifications) noteVersions(versions map[string]uint64) {
	if len(versions) == 0 {
		return
	}
	n.mu.Lock()
	for id, version := range versions {
		if w := n.folders[id]; w != nil && version > w.version {
			w.version = version
			w.notify(id, version)
		}
	}
	n.mu.Unlock()
}

func (n *notifications) watchedIDs() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	if len(n.folders) == 0 {
		return nil
	}
	ids := make([]string, 0, len(n.folders))
	for id := range n.folders {
		ids = append(ids, id)
	}
	return ids
}

type multiWait struct {
	wake  chan struct{}
	mu    sync.Mutex
	woken map[string]uint64
}

func (w *multiWait) notify(id string, version uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.woken == nil {
		w.woken = make(map[string]uint64)
	}
	if prev, ok := w.woken[id]; !ok {
		w.woken[id] = version
	} else if version == 0 || prev == 0 {
		w.woken[id] = 0
	} else if version > prev {
		w.woken[id] = version
	}
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

func (w *multiWait) take() map[string]uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	// A second signal can arrive between receiving the first and taking
	// the set. Its folder is already included in this check.
	select {
	case <-w.wake:
	default:
	}
	ids := w.woken
	w.woken = nil
	return ids
}

func (n *notifications) acquire(p Principal, id string) (func(), error) {
	return n.acquireFolders(p, []FolderWait{{Folder: id}}, nil)
}

func (n *notifications) acquireFolders(p Principal, waits []FolderWait, sub *multiWait) (func(), error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	key := principalKey(p)
	if n.principals[key] >= n.maxWaits {
		return nil, ErrWaitLimit
	}
	n.principals[key]++
	for _, wait := range waits {
		w := n.folders[wait.Folder]
		if w == nil {
			w = &folderWake{ch: make(chan struct{})}
			n.folders[wait.Folder] = w
		}
		w.refs++
		if sub != nil {
			if w.subs == nil {
				w.subs = make(map[*multiWait]struct{})
			}
			w.subs[sub] = struct{}{}
		}
	}
	return func() {
		n.mu.Lock()
		defer n.mu.Unlock()
		n.principals[key]--
		if n.principals[key] == 0 {
			delete(n.principals, key)
		}
		for _, wait := range waits {
			w := n.folders[wait.Folder]
			delete(w.subs, sub)
			w.refs--
			if w.refs == 0 {
				delete(n.folders, wait.Folder)
			}
		}
	}, nil
}

func (n *notifications) channel(id string) <-chan struct{} {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.folders[id].ch
}

func (n *notifications) notify(id string, version uint64) {
	if version == 0 {
		n.authChanges.Add(1)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if w := n.folders[id]; w != nil {
		if version > w.version {
			w.version = version
		}
		w.notify(id, version)
	}
}

func (w *folderWake) notify(id string, version uint64) {
	close(w.ch)
	w.ch = make(chan struct{})
	for sub := range w.subs {
		sub.notify(id, version)
	}
}

func parseNotifyPayload(payload string) (id string, version uint64, control bool) {
	if strings.HasPrefix(payload, "!") {
		return payload, 0, true
	}
	if folder, raw, ok := strings.Cut(payload, ":"); ok {
		v, err := strconv.ParseUint(raw, 10, 64)
		if err != nil {
			return folder, 0, false
		}
		return folder, v, false
	}
	return payload, 0, false
}

func formatNotifyPayload(id string, version uint64) string {
	if version == 0 {
		return id
	}
	return id + ":" + strconv.FormatUint(version, 10)
}

// Authorities opening the same SQLite database in this process share wakes.
// The embedder must route cross-process notifications through its transport;
// external stores can provide NotificationSource for that purpose.
type NotificationSource interface{ Notifications() *Notifications }

// Notifications is the process-local folder wake hub used by a metadata store.
type Notifications = notifications

// NewNotifications creates a hub shared by authorities using an external store.
func NewNotifications() *Notifications { return newNotifications() }

// Notify wakes subscribers after a durable folder/grant mutation. External
// stores must distribute these events between processes before acknowledging it.
func (n *notifications) Notify(payload string) {
	id, v, control := parseNotifyPayload(payload)
	if !control && id != "" {
		n.notify(id, v)
	}
}

var sqliteHubs = struct {
	sync.Mutex
	hubs map[string]*hubRef
}{hubs: map[string]*hubRef{}}

type hubRef struct {
	n    *notifications
	refs int
}

func sqliteNotifications(name string) (*notifications, func()) {
	sqliteHubs.Lock()
	defer sqliteHubs.Unlock()
	if name == ":memory:" {
		return newNotifications(), func() {}
	}
	h := sqliteHubs.hubs[name]
	if h == nil {
		h = &hubRef{n: newNotifications()}
		sqliteHubs.hubs[name] = h
	}
	h.refs++
	return h.n, func() {
		sqliteHubs.Lock()
		defer sqliteHubs.Unlock()
		h.refs--
		if h.refs == 0 {
			delete(sqliteHubs.hubs, name)
		}
	}
}

func (n *notifications) live(key string) bool { return n.pubs.live(key) }
