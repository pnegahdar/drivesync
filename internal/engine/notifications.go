package engine

import "sync"

// Waits hold entries only while active. A mutation wakes only its folder.
type folderWake struct {
	ch   chan struct{}
	refs int
	subs map[*multiWait]struct{}
}
type notifications struct {
	creationKey FolderKey // used by stores without a durable key
	publication sync.RWMutex
	running     bool
	active      map[string]bool
	mu          sync.Mutex
	folders     map[string]*folderWake
	principals  map[string]int
	maxWaits    int
}

func newNotifications() *notifications {
	return &notifications{creationKey: NewFolderKey(), active: map[string]bool{}, folders: map[string]*folderWake{}, principals: map[string]int{}, maxWaits: defaultMaxWaitsPerPrincipal}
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

type multiWait struct {
	wake  chan struct{}
	mu    sync.Mutex
	woken map[string]struct{}
	all   bool
}

func (w *multiWait) notify(id string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if id == "" {
		w.all = true
	} else if !w.all {
		if w.woken == nil {
			w.woken = make(map[string]struct{})
		}
		w.woken[id] = struct{}{}
	}
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

func (w *multiWait) take() (map[string]struct{}, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	// A second signal can arrive between receiving the first and taking
	// the set. Its folder is already included in this check.
	select {
	case <-w.wake:
	default:
	}
	ids, all := w.woken, w.all
	w.woken, w.all = nil, false
	return ids, all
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
func (n *notifications) notify(id string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if w := n.folders[id]; w != nil {
		w.notify(id)
	}
}

// wakeAll wakes every folder waiter once. A Postgres listener that dropped and
// reconnected calls this so a commit during the gap is not missed.
func (n *notifications) wakeAll() {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, w := range n.folders {
		w.notify("")
	}
}

func (w *folderWake) notify(id string) {
	close(w.ch)
	w.ch = make(chan struct{})
	for sub := range w.subs {
		sub.notify(id)
	}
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
func (n *notifications) Notify(id string) { n.notify(id) }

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

func (n *notifications) live(key string) bool { n.mu.Lock(); defer n.mu.Unlock(); return n.active[key] }
