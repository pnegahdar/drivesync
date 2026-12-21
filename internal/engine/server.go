package engine

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"sort"
	"strings"
	"time"
	"unicode/utf8"
)

type Server struct {
	Meta           MetaStore
	Blobs          BlobStore
	Quotas         QuotaPolicy
	ReservationTTL time.Duration
	Now            func() time.Time
	wakes          *notifications
	creationKey    FolderKey
	quotaHooks     hookPool
	sizeHooks      hookPool
	deleteHooks    hookPool
	FolderAccess   func(context.Context, Principal, []string) (map[string]bool, error)
	// MaintenanceError, when set, receives each failed maintenance pass.
	MaintenanceError func(error)
	// phase bounds one phase of a pass; tests end it themselves.
	phase        func(context.Context) (context.Context, context.CancelFunc)
	cursors      maintenanceCursors
	waitDeadline time.Duration // how long the HTTP transport holds an unchanged poll
	TombstoneTTL time.Duration
	// writerID marks leases this authority publishes. Another authority,
	// including one in the same process, leaves that lease alone until it
	// expires. This authority retires its own ticket once publication ends.
	writerID string
	// SnapshotRows is the live-row count at which Snapshot offers a packed
	// snapshot. Zero selects 1,000; negative disables snapshots.
	SnapshotRows int
	snapshots    snapshotCache
}

func NewServer(meta MetaStore, blobs BlobStore) *Server {
	s := &Server{Meta: meta, Blobs: blobs, ReservationTTL: 5 * time.Minute, Now: time.Now, wakes: newNotifications(), waitDeadline: 25 * time.Second, phase: maintenancePhase, TombstoneTTL: 30 * 24 * time.Hour, writerID: randomID(), quotaHooks: make(hookPool, quotaHookSlots), sizeHooks: make(hookPool, sizeHookSlots), deleteHooks: make(hookPool, deleteHookSlots)}
	if source, ok := meta.(NotificationSource); ok {
		s.wakes = source.Notifications()
	}
	s.creationKey = s.wakes.creationKey
	if store, ok := meta.(interface{ creationKey() FolderKey }); ok {
		s.creationKey = store.creationKey()
	}
	return s
}
func principalKey(p Principal) string { b, _ := json.Marshal(p); return string(b) }
func access(m *Metadata, p Principal, id string, write, owner bool) (FolderRecord, error) {
	f, ok := m.Folders[id]
	if !p.valid() || !ok || f.Deleted {
		return f, ErrDenied
	}
	role := f.Grants[principalKey(p)]
	if p == f.Folder.Owner {
		role = Owner
	}
	if role != Owner && role != Writer && role != Reader {
		return f, ErrDenied
	}
	if owner && role != Owner || write && role == Reader {
		return f, ErrDenied
	}
	return f, nil
}

func (s *Server) stampLease(t *Ticket) {
	if t.Writing {
		t.Lease = later(t.Expires, s.now().Add(streamLeaseFloor))
		if t.Writer == "" {
			t.Writer = s.writerID
		}
	}
}

func (s *Server) reservationTTL() time.Duration {
	if s.ReservationTTL <= 0 {
		return 5 * time.Minute
	}
	return s.ReservationTTL
}

func (s *Server) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}
func (s *Server) notify(id string) {
	s.notifyVersion(id, 0)
}
func (s *Server) notifyVersion(id string, version uint64) {
	if _, ok := s.Meta.(interface{ publishesNotifications() }); !ok {
		s.wakes.notify(id, version)
	}
}

// SetMaxWaitsPerPrincipal raises or lowers the long-poll cap for every
// principal on this authority. Zero restores the default.
func (s *Server) SetMaxWaitsPerPrincipal(n int) {
	if s != nil && s.wakes != nil {
		s.wakes.setMaxWaits(n)
	}
}
func (s *Server) expire(m *Metadata) {
	for id, t := range m.Tickets {
		if s.writingLive(t) {
			continue
		}
		if !t.Expires.After(s.now()) {
			s.retireTicket(m, t)

			delete(m.Tickets, id)
		}
	}
}
func (s *Server) resolveQuota(ctx context.Context, p Principal) (Quota, error) {
	if s.Quotas == nil {
		return Quota{}, nil
	}
	q, e := bounded(ctx, s.quotaHooks, func(c context.Context) (Quota, error) { return s.Quotas.Quota(c, p) })
	if e == nil && (q.MaxTotalBytes < 0 || q.MaxFolders < 0 || q.MaxFileBytes < 0 || q.MaxFiles < 0) {
		e = ErrInvalid
	}
	return q, e
}
func sat(a, b int64) int64 {
	if b > 0 && a > math.MaxInt64-b {
		return math.MaxInt64
	}
	return a + b
}
func rowBytes(r Row) int64               { return sat(RowCost, sat(r.SealedSize, int64(len(r.Metadata)))) }
func usage(m *Metadata, id string) Usage { return allUsage(m)[id] }
func allocatedRows(l Limits) int64       { return min(l.MaxTotalBytes/RowCost, l.MaxRows) }
func ownerLimit(p Principal, f FolderRecord, name string, max, n int64) error {
	if e := limit(name, max, n); e != nil {
		if p != f.Folder.Owner {
			return ErrQuota
		}
		return e
	}
	return nil
}

// Allocations are sticky until folder deletion. Revocations and downgrades
// change authorization only, so they never query the owner's pricing policy.
func (s *Server) allocation(ctx context.Context, m *Metadata, p Principal, f, old FolderRecord) error {
	if (!old.Allocated && len(f.Grants) > 0) || f.Folder.Limits != old.Folder.Limits {
		u := usage(m, f.Folder.ID)
		if e := limit("folder bytes", f.Folder.Limits.MaxTotalBytes, sat(u.Bytes, u.Reserved)); e != nil {
			return e
		}
		if e := limit("folder rows", rowBudget(f.Folder.Limits), sat(sat(u.Rows, u.GarbageRows), u.ReservedRows)); e != nil {
			return e
		}
		if e := limit("folder files", f.Folder.Limits.MaxFiles, sat(u.Files, u.ReservedFiles)); e != nil {
			return e
		}
	}
	if !f.Allocated && len(f.Grants) == 0 {
		m.Folders[f.Folder.ID] = f
		return nil
	}
	if f.Folder.Limits.MaxTotalBytes <= 0 || f.Folder.Limits.MaxRows <= 0 || f.Folder.Limits.MaxFileBytes <= 0 {
		return ErrInvalid
	}
	grows := !old.Allocated || f.Folder.Limits.MaxTotalBytes > old.Folder.Limits.MaxTotalBytes || allocatedRows(f.Folder.Limits) > allocatedRows(old.Folder.Limits) || (old.Folder.Limits.MaxFileBytes > 0 && (f.Folder.Limits.MaxFileBytes == 0 || f.Folder.Limits.MaxFileBytes > old.Folder.Limits.MaxFileBytes))
	f.Allocated = true
	m.Folders[f.Folder.ID] = f
	if !grows {
		return nil
	}
	if p != f.Folder.Owner {
		return ErrDenied
	}
	q, e := m.quota(f.Folder.Owner)
	if e != nil {
		return e
	}
	if e = limit("owner file bytes", q.MaxFileBytes, f.Folder.Limits.MaxFileBytes); e != nil {
		return e
	}
	bytes, rows, e := ownerUsage(m, f.Folder.Owner)
	if e != nil {
		return e
	}
	if e = ownerLimit(p, f, "owner bytes", q.MaxTotalBytes, bytes); e != nil {
		return e
	}
	return ownerLimit(p, f, "owner rows", q.MaxFiles, rows)
}
func limit(name string, max, requested int64) error {
	if max > 0 && requested > max {
		return &LimitError{name, max, requested}
	}
	return nil
}
func visibleFolder(p Principal, f FolderRecord, u Usage) Folder {
	v := f.Folder
	v.Usage = u
	v.Role = f.Grants[principalKey(p)]
	if v.Owner == p {
		v.Role = Owner
	}
	return v
}
func (s *Server) CreateFolder(ctx context.Context, p Principal, spec FolderSpec) (Folder, error) {
	var f Folder
	if !p.valid() {
		return f, ErrDenied
	}
	// NUL is valid UTF-8. Postgres and SQLite both reject it here so a name
	// cannot collide with one that drops the byte, and both stores share the rule.
	if spec.Name == "" || strings.ContainsRune(spec.Name, 0) || !utf8.ValidString(spec.Name) || strings.ContainsRune(spec.Description, 0) || !utf8.ValidString(spec.Description) || len(spec.Name) > 255 || len(spec.Description) > 4096 || !s.validCreation(p, spec) || !validLimits(spec.Limits) {
		return f, ErrInvalid
	}
	if s.Quotas != nil {
		q, e := s.resolveQuota(ctx, p)
		if e != nil {
			return f, e
		}
		ctx = withQuotaHint(ctx, p, q)
	}
	e := s.transaction(ctx, p, "", true, func(m *Metadata) error {
		q, e := m.quota(p)
		if e != nil {
			return e
		}
		acct, e := accountUsage(m, principalKey(p))
		if e != nil {
			return e
		}
		if e = limit("owner folders", q.MaxFolders, acct.Folders+1); e != nil {
			return e
		}
		f = Folder{ID: spec.ID, Owner: p, Name: spec.Name, Description: spec.Description, Limits: spec.Limits, KeyCheck: append([]byte(nil), spec.KeyCheck...)}
		m.Folders[f.ID] = FolderRecord{Folder: f, Grants: map[string]Role{}}
		m.Files[f.ID] = map[string]Row{}
		return nil
	})
	return f, e
}
func (s *Server) Grant(ctx context.Context, p Principal, id string, grantee Principal, role Role) error {
	ctx = context.WithValue(ctx, ticketIDsKey{}, []string{})
	ctx = context.WithValue(ctx, garbageIDsKey{}, []string{})
	ctx = context.WithValue(ctx, ownerKey{}, true)
	ctx = context.WithValue(ctx, noFilesKey{}, true)
	e := s.transaction(ctx, p, id, true, func(m *Metadata) error {
		f, e := access(m, p, id, false, true)
		if e != nil {
			return e
		}
		if !grantee.valid() || (role != Reader && role != Writer && role != Owner) || grantee == f.Folder.Owner {
			return ErrInvalid
		}
		if _, exists := f.Grants[principalKey(grantee)]; !exists && len(f.Grants) >= MaxGrants {
			return ErrInvalid
		}
		old := f
		previous := f.Grants[principalKey(grantee)]
		f.Grants[principalKey(grantee)] = role
		if previous != role {
			f.AuthEpoch = randomID()
		}
		m.Folders[id] = f
		return s.allocation(m.ctx, m, p, f, old)
	})
	if e == nil {
		s.notify(id)
	}
	return e
}
func (s *Server) Revoke(ctx context.Context, p Principal, id string, grantee Principal) error {
	ctx = context.WithValue(ctx, ticketIDsKey{}, []string{})
	ctx = context.WithValue(ctx, garbageIDsKey{}, []string{})
	ctx = context.WithValue(ctx, ownerKey{}, true)
	ctx = context.WithValue(ctx, noFilesKey{}, true)
	e := s.transaction(ctx, p, id, true, func(m *Metadata) error {
		f, e := access(m, p, id, false, true)
		if e != nil {
			return e
		}
		if !grantee.valid() || grantee == f.Folder.Owner {
			return ErrInvalid
		}
		if _, exists := f.Grants[principalKey(grantee)]; exists {
			f.AuthEpoch = randomID()
		}
		delete(f.Grants, principalKey(grantee))
		m.Folders[id] = f
		return nil
	})
	if e == nil {
		s.notify(id)
	}
	return e
}
func (s *Server) DeleteFolder(ctx context.Context, p Principal, id string) error {
	ctx = context.WithValue(ctx, ownerKey{}, true)
	ctx = context.WithValue(ctx, noFilesKey{}, true)
	ctx = context.WithValue(ctx, ticketIDsKey{}, []string{})
	ctx = context.WithValue(ctx, garbageIDsKey{}, []string{})
	e := s.transaction(ctx, p, id, true, func(m *Metadata) error {
		f, e := access(m, p, id, false, true)
		if e != nil {
			return e
		}
		f.Deleted = true
		f.SnapshotVersion = 0
		f.SnapshotHorizon = 0
		f.Grants = map[string]Role{}
		m.Folders[id] = f
		return nil
	})
	if e == nil {
		s.notify(id)
	}
	return e
}
func (s *Server) SetLimits(ctx context.Context, p Principal, id string, l Limits) error {
	ctx = context.WithValue(ctx, ticketIDsKey{}, []string{})
	ctx = context.WithValue(ctx, garbageIDsKey{}, []string{})
	ctx = context.WithValue(ctx, ownerKey{}, true)
	ctx = context.WithValue(ctx, noFilesKey{}, true)
	return s.transaction(ctx, p, id, true, func(m *Metadata) error {
		f, e := access(m, p, id, false, true)
		if e != nil {
			return e
		}
		if !validLimits(l) {
			return ErrInvalid
		}
		if f.Allocated && p != f.Folder.Owner && l != f.Folder.Limits {
			return ErrDenied
		}
		old := f
		f.Folder.Limits = l
		m.Folders[id] = f
		return s.allocation(m.ctx, m, p, f, old)
	})
}
func (s *Server) ListFolders(ctx context.Context, p Principal) ([]Folder, error) {
	if !p.valid() {
		return nil, ErrDenied
	}
	// The generic loader looks up every visible folder and its grants one
	// index probe at a time. Under the race detector that exceeds the list
	// budget long before the result is quadratic. Ownership is a grant row,
	// so one principal index range produces the same folders and cached usage.
	if db, ok := s.Meta.(interface {
		listFolders(context.Context, Principal) ([]Folder, error)
	}); ok {
		out, e := db.listFolders(ctx, p)
		if e != nil {
			return nil, e
		}
		sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
		return out, nil
	}
	ctx = context.WithValue(ctx, ticketIDsKey{}, []string{})
	ctx = context.WithValue(ctx, garbageIDsKey{}, []string{})
	out := []Folder{}
	e := s.read(ctx, p, "", func(m *Metadata) error {
		s.expire(m)
		totals := allUsage(m)
		for id, f := range m.Folders {
			if _, e := access(m, p, id, false, false); e == nil {
				out = append(out, visibleFolder(p, f, totals[id]))
			}
		}
		return nil
	})
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, e
}
func (s *Server) GetFolder(ctx context.Context, p Principal, id string) (Folder, error) {
	if store, ok := s.Meta.(interface {
		getFolder(context.Context, Principal, string) (Folder, error)
	}); ok {
		return store.getFolder(ctx, p, id)
	}
	ctx = context.WithValue(ctx, ticketIDsKey{}, []string{})
	ctx = context.WithValue(ctx, garbageIDsKey{}, []string{})
	ctx = context.WithValue(ctx, noFilesKey{}, true)
	var out Folder
	e := s.read(ctx, p, id, func(m *Metadata) error {
		f, e := access(m, p, id, false, false)
		if e != nil {
			return e
		}
		s.expire(m)
		out = visibleFolder(p, f, usage(m, id))
		return nil
	})
	return out, e
}

type folderQuotaHint interface {
	folderQuotaOwner(ctx context.Context, p Principal, id string) (Principal, bool, error)
}

func validReserveRequest(r UploadRequest) bool {
	return validPathID(r.PathID) && r.SealedSize >= 0 && r.SealedSize <= MaxRequestBytes && r.MetadataBytes >= 0 && r.MetadataBytes <= 16384 && (r.SessionID == "" || validID(r.SessionID))
}

func (s *Server) Reserve(ctx context.Context, p Principal, id string, r UploadRequest) (Ticket, error) {
	if s.Quotas != nil && p.valid() && validID(id) && validReserveRequest(r) {
		if hint, ok := s.Meta.(folderQuotaHint); ok {
			if owner, need, err := hint.folderQuotaOwner(ctx, p, id); err == nil && need {
				q, e := s.resolveQuota(ctx, owner)
				if e != nil {
					return Ticket{}, e
				}
				ctx = withQuotaHint(ctx, owner, q)
			}
		}
	}
	ctx = context.WithValue(ctx, pathsKey{}, []string{r.PathID})
	ctx = context.WithValue(ctx, ticketPathsKey{}, []string{r.PathID})
	ctx = context.WithValue(ctx, garbageIDsKey{}, []string{})
	var t Ticket
	e := s.transaction(ctx, p, id, true, func(m *Metadata) error {
		f, e := access(m, p, id, true, false)
		if e != nil {
			return e
		}
		s.expire(m)
		if !validReserveRequest(r) {
			return ErrInvalid
		}
		old := m.Files[id][r.PathID]
		if !baseMatches(f.Folder, old, r.BaseVersion) {
			return &ConflictError{[]string{r.PathID}}
		}
		for tid, v := range m.Tickets {
			if v.FolderID == id && v.PathID == r.PathID {
				if v.Principal != p || r.SessionID == "" || v.SessionID != r.SessionID {
					return ErrBusy
				}
				s.retireTicket(m, v)
				delete(m.Tickets, tid)
			}
		}
		q := Quota{}
		if !f.Allocated {
			q, e = m.quota(f.Folder.Owner)
			if e != nil {
				return e
			}
		}
		if e = limit("file bytes", f.Folder.Limits.MaxFileBytes, r.SealedSize); e != nil {
			return e
		}
		if !f.Allocated {
			if e = ownerLimit(p, f, "owner file bytes", q.MaxFileBytes, r.SealedSize); e != nil {
				return e
			}
		}
		delta := sat(r.SealedSize, sat(RowCost, r.MetadataBytes))
		files := int64Bool(old.Version == 0 || old.Deleted)
		rows := int64(1)

		u := usage(m, id)
		if e = limit("folder files", f.Folder.Limits.MaxFiles, sat(sat(u.Files, u.ReservedFiles), max(files, 0))); e != nil {
			return e
		}
		if e = limit("folder bytes", f.Folder.Limits.MaxTotalBytes, sat(sat(u.Bytes, u.Reserved), delta)); e != nil {
			return e
		}
		if e = limit("folder rows", rowBudget(f.Folder.Limits), sat(sat(sat(u.Rows, u.GarbageRows), u.ReservedRows), rows)); e != nil {
			return e
		}
		if !f.Allocated {
			bytes, nrows, e := ownerUsage(m, f.Folder.Owner)
			if e != nil {
				return e
			}
			if e = ownerLimit(p, f, "owner bytes", q.MaxTotalBytes, sat(bytes, delta)); e != nil {
				return e
			}
			if e = ownerLimit(p, f, "owner rows", q.MaxFiles, sat(nrows, rows)); e != nil {
				return e
			}
		}
		ttl := s.ReservationTTL
		if ttl <= 0 {
			ttl = 5 * time.Minute
		}
		t = Ticket{AuthEpoch: f.AuthEpoch, SessionID: r.SessionID, ID: randomID(), FolderID: id, BlobID: randomID(), PathID: r.PathID, Principal: p, BaseVersion: r.BaseVersion, SealedSize: r.SealedSize, ReservedBytes: delta, ReservedFiles: max(files, 0), ReservedRows: rows, Expires: s.now().Add(ttl)}
		m.Tickets[t.ID] = t
		return nil
	})

	return t, e
}
func (s *Server) ticket(ctx context.Context, p Principal, id, tid string) (Ticket, error) {
	if reader, ok := s.Meta.(authorizationReader); ok {
		return reader.authorize(ctx, p, id, true, tid, "", s.now())
	}
	var t Ticket
	e := s.read(ctx, p, id, func(m *Metadata) error {
		if _, e := access(m, p, id, true, false); e != nil {
			return e
		}
		v, ok := m.Tickets[tid]
		if !ok || v.FolderID != id || v.Principal != p || v.AuthEpoch != m.Folders[id].AuthEpoch {
			return ErrDenied
		}
		if !v.Expires.After(s.now()) {
			return ErrExpired
		}
		t = v
		return nil
	})
	return t, e
}
func (s *Server) Upload(ctx context.Context, p Principal, id string, provided Ticket, r io.Reader) error {
	ctx = context.WithValue(ctx, noFilesKey{}, true)
	ctx = context.WithValue(ctx, ticketIDsKey{}, []string{provided.ID})
	ctx = context.WithValue(ctx, garbageIDsKey{}, []string{id + "/" + provided.BlobID})
	t, e := s.ticket(ctx, p, id, provided.ID)
	if e != nil {
		return e
	}
	if t.Uploaded {
		return s.uploadAgain(ctx, p, id, t, r)
	}
	publication := id + "/" + t.BlobID
	if !s.wakes.pubs.begin(publication) {
		return ErrBusy
	}
	defer s.wakes.pubs.end(publication)
	// claimed is the lease of a direct claim this upload took over. Its URL
	// may still write until then, so the blob keeps that lease.
	var claimed time.Time
	update := func(v *Ticket) error {
		if !v.Expires.After(s.now()) {
			return ErrExpired
		}
		// A direct claim this principal gave up on may take this path instead.
		if v.Uploaded || v.Writing && v.Writer != directWriter {
			return ErrBusy
		}
		claimed = time.Time{}
		if v.Writing {
			claimed = v.Lease
		}
		v.Writing = true
		v.Writer = s.writerID
		v.Lease = later(claimed, s.now().Add(max(s.reservationTTL(), streamLeaseFloor)))
		return nil
	}
	checked := s.now()
	pg, fast := s.Meta.(*PostgresMetaStore)
	if fast {
		e = pg.updateUploadTicket(ctx, p, id, t.ID, update)
	} else {
		e = s.transaction(ctx, p, id, false, func(m *Metadata) error {
			if _, e := access(m, p, id, true, false); e != nil {
				return e
			}
			v, ok := m.Tickets[t.ID]
			if !ok || v.Principal != p || v.FolderID != id || v.AuthEpoch != m.Folders[id].AuthEpoch {
				return ErrDenied
			}
			if e := update(&v); e != nil {
				return e
			}
			m.Tickets[t.ID] = v
			return nil
		})
	}

	if e != nil {
		return e
	}
	guard := &renewingReader{r: r, now: s.now, checked: checked, renew: func() error { return s.renew(ctx, p, id, t.ID) }}
	n, putErr := s.Blobs.Put(ctx, id, t.BlobID, &exactReader{r: guard, left: t.SealedSize})
	if putErr == nil && n != t.SealedSize {
		putErr = ErrInvalid
	}
	// Publication has finished. This internal transition needs no current grant:
	// revocation/cancellation must still be able to finish durable cleanup.
	finishCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	acknowledge := func(v *Ticket) error {
		if !v.Writing && !v.Expires.After(s.now()) {
			return ErrExpired
		}
		v.Uploaded = true
		v.Writing = false
		expires := s.now().Add(s.reservationTTL())
		if !v.Expires.After(expires) {
			v.Expires = expires
		}
		if claimed.After(s.now()) {
			v.Writer, v.Lease = directWriter, claimed
		} else {
			v.Writer, v.Lease = "", time.Time{}
		}
		return nil
	}
	if fast && putErr == nil {
		err := pg.updateUploadTicket(finishCtx, p, id, t.ID, acknowledge)
		if err == nil {
			return ctx.Err()
		}
		if !errors.Is(err, ErrDenied) && !errors.Is(err, ErrExpired) {
			s.cursors.noteUnacked(t)
			return err
		}
		// An invalidated upload may have become garbage during publication.
		// Settle its charge and lease in the general accounting transaction.
	}
	finishCtx = context.WithValue(finishCtx, scopeKey{}, Scope{Folder: id, NoFiles: true, Tickets: []string{t.ID}, Garbage: []string{id + "/" + t.BlobID}})
	ack := s.Meta.Transaction(finishCtx, func(m *Metadata) error {
		v, ok := m.Tickets[t.ID]
		_, authorized := access(m, p, id, true, false)
		if ok && authorized == nil && v.Principal == p && v.AuthEpoch == m.Folders[id].AuthEpoch && putErr == nil && acknowledge(&v) == nil {
			m.Tickets[t.ID] = v
			return nil
		}

		if ok {
			s.retireTicket(m, v)
			delete(m.Tickets, t.ID)
		}
		key := id + "/" + t.BlobID
		if g, ok := m.Garbage[key]; ok {
			g.Writing = false
			if claimed.After(s.now()) {
				g.Writer, g.Lease = directWriter, claimed
			} else {
				g.Writer, g.Lease = "", time.Time{}
			}
			m.Garbage[key] = g
		}
		return nil
	})
	if ack != nil {
		s.cursors.noteUnacked(t)
		return ack
	}
	if putErr != nil {
		return putErr
	}
	_, e = s.ticket(ctx, p, id, t.ID)
	return e
}

func (s *Server) CancelUpload(ctx context.Context, p Principal, id, tid string) error {
	ctx = context.WithValue(ctx, ticketIDsKey{}, []string{tid})
	ctx = context.WithValue(ctx, garbageIDsKey{}, []string{})
	ctx = context.WithValue(ctx, noFilesKey{}, true)
	return s.transaction(ctx, p, id, true, func(m *Metadata) error {
		if _, e := access(m, p, id, true, false); e != nil {
			return e
		}
		t, ok := m.Tickets[tid]
		if !ok || t.Principal != p || t.FolderID != id || t.AuthEpoch != m.Folders[id].AuthEpoch {
			return ErrDenied
		}
		s.retireTicket(m, t)
		delete(m.Tickets, tid)
		return nil
	})
}
func baseMatches(f Folder, r Row, base uint64) bool {
	// A page of compaction can advance the horizon past a tombstone
	// still awaiting collection. Replicas have already forgotten its base.
	return r.Version == base || r.Version == 0 && base <= f.Horizon ||
		base == 0 && r.Deleted && r.Version <= f.Horizon
}
func (s *Server) Commit(ctx context.Context, p Principal, id string, mut []Mutation) (Delta, error) {
	paths := make([]string, 0, len(mut))
	for _, v := range mut {
		paths = append(paths, v.PathID)
	}
	sizes, quotaOwner, needQuota, e := s.commitSizesAndHint(ctx, p, id, mut)
	if e != nil {
		return Delta{}, e
	}
	if s.Quotas != nil && needQuota {
		q, e := s.resolveQuota(ctx, quotaOwner)
		if e != nil {
			return Delta{}, e
		}
		ctx = withQuotaHint(ctx, quotaOwner, q)
	}
	ctx = context.WithValue(ctx, pathsKey{}, paths)
	ids := []string{}
	for _, v := range mut {
		if v.TicketID != "" {
			ids = append(ids, v.TicketID)
		}
	}
	ctx = context.WithValue(ctx, ticketIDsKey{}, ids)
	ctx = context.WithValue(ctx, garbageIDsKey{}, []string{})
	// out is assigned once, from a Delta built inside this attempt. A retried
	// callback replaces it. Appending to the outer value would return rows
	// from an attempt that did not commit.
	var out Delta
	e = s.transaction(ctx, p, id, true, func(m *Metadata) error {
		f, e := access(m, p, id, true, false)
		if e != nil {
			return e
		}
		for _, v := range mut {
			if t, ok := m.Tickets[v.TicketID]; ok && t.Principal == p && t.FolderID == id && !t.Expires.After(s.now()) {
				return ErrExpired
			}
		}
		s.expire(m)
		if !validBatch(mut) {
			return ErrInvalid
		}
		var conflicts []string
		for _, v := range mut {
			if !baseMatches(f.Folder, m.Files[id][v.PathID], v.BaseVersion) {
				conflicts = append(conflicts, v.PathID)
			}
		}
		if len(conflicts) > 0 {
			return &ConflictError{conflicts}
		}
		needsQuota := false
		for _, v := range mut {
			if !v.Deleted || m.Files[id][v.PathID].Version == 0 {
				needsQuota = true
			}
		}
		q := Quota{}
		if !f.Allocated && needsQuota {
			q, e = m.quota(f.Folder.Owner)
			if e != nil {
				return e
			}
		}
		var retired []Row
		writes := false
		growth := false
		var unread error
		if f.Folder.Version == math.MaxUint64 {
			return ErrInvalid
		}
		delta := Delta{}
		f.Folder.Version++
		for _, v := range mut {
			old := m.Files[id][v.PathID]
			row := Row{FolderID: id, PathID: v.PathID, Version: f.Folder.Version, Deleted: v.Deleted}
			if v.Deleted {
				row.DeletedAt = s.now().UnixNano()
				row.BlobID = old.BlobID
				row.SealedSize = old.SealedSize
				row.Metadata = old.Metadata
				if !validDelete(v) {
					return ErrInvalid
				}
				if old.Version == 0 {
					growth = true
				}
			} else {
				writes = true
				t, e := s.commitTicket(m, f, p, v)
				if e != nil {
					return e
				}
				n, e := sizes.of(t)
				if errors.Is(e, ErrBusy) {
					// A refusal of any other mutation is the answer instead.
					n, unread = t.SealedSize, e
				} else if e != nil {
					return e
				}
				if e = limit("file bytes", f.Folder.Limits.MaxFileBytes, n); e != nil {
					return e
				}
				if !f.Allocated {
					if e = ownerLimit(p, f, "owner file bytes", q.MaxFileBytes, n); e != nil {
						return e
					}
				}
				row.BlobID = t.BlobID
				row.SealedSize = n
				row.Metadata = append([]byte(nil), v.Metadata...)
				delete(m.Tickets, t.ID)
			}
			if old.BlobID != "" && !v.Deleted {
				retired = append(retired, old)
			}
			m.Files[id][v.PathID] = row
			delta.Rows = append(delta.Rows, row)
		}
		for _, row := range retired {
			s.retireRow(m, row)
		}
		if writes || growth {
			u := usage(m, id)
			if e = limit("folder files", f.Folder.Limits.MaxFiles, sat(u.Files, u.ReservedFiles)); e != nil {
				return e
			}
			if e = limit("folder bytes", f.Folder.Limits.MaxTotalBytes, sat(u.Bytes, u.Reserved)); e != nil {
				return e
			}
			if e = limit("folder rows", rowBudget(f.Folder.Limits), sat(sat(u.Rows, u.GarbageRows), u.ReservedRows)); e != nil {
				return e
			}
			if !f.Allocated {
				bytes, rows, e := ownerUsage(m, f.Folder.Owner)
				if e != nil {
					return e
				}
				if e = ownerLimit(p, f, "owner bytes", q.MaxTotalBytes, bytes); e != nil {
					return e
				}
				if e = ownerLimit(p, f, "owner rows", q.MaxFiles, rows); e != nil {
					return e
				}
			}
		}
		if unread != nil {
			return unread
		}
		m.Folders[id] = f
		delta.Version = f.Folder.Version
		out = delta
		return nil
	})
	if e == nil {
		s.notifyVersion(id, out.Version)
	}
	return out, e
}
func (s *Server) Changes(ctx context.Context, p Principal, id string, after uint64) (Delta, error) {
	ctx = context.WithValue(ctx, ticketIDsKey{}, []string{})
	ctx = context.WithValue(ctx, garbageIDsKey{}, []string{})
	if _, ok := s.Meta.(interface {
		changesPage(context.Context, Principal, string, uint64, uint64, string) (Delta, error)
	}); ok {
		var out Delta
		page := ""
		until := uint64(0)
		for {
			d, e := s.ChangesPage(ctx, p, id, after, until, page)
			if errors.Is(e, errFullRestart) {
				out, page, after, until = Delta{}, "", 0, 0
				continue
			}
			if e != nil {
				return Delta{}, e
			}
			out.Rows = append(out.Rows, d.Rows...)
			out.Version = d.Version
			out.Horizon = d.Horizon
			out.Full = d.Full
			if d.Next == "" {
				return out, nil
			}
			page = d.Next
			until = d.Version
		}
	}
	var out Delta
	e := s.read(ctx, p, id, func(m *Metadata) error {
		f, e := access(m, p, id, false, false)
		if e != nil {
			return e
		}
		if after > f.Folder.Version {
			return ErrInvalid
		}
		out.Version = f.Folder.Version
		out.Horizon = f.Folder.Horizon
		out.Full = after == 0 || after < out.Horizon
		if out.Full {
			after = 0
		}
		for _, r := range m.Files[id] {
			if r.Version > after {
				r.Metadata = append([]byte(nil), r.Metadata...)
				out.Rows = append(out.Rows, r)
			}
		}
		sort.Slice(out.Rows, func(i, j int) bool {
			if out.Rows[i].Version == out.Rows[j].Version {
				return out.Rows[i].PathID < out.Rows[j].PathID
			}
			return out.Rows[i].Version < out.Rows[j].Version
		})
		return nil
	})
	return out, e
}
func (s *Server) blobAccess(ctx context.Context, p Principal, id, blob string) error {
	// Only ticketed hex ids are downloadable; derived keys never are.
	if !validID(blob) {
		return ErrDenied
	}
	if reader, ok := s.Meta.(authorizationReader); ok {
		_, e := reader.authorize(ctx, p, id, false, "", blob, s.now())
		return e
	}
	return s.read(ctx, p, id, func(m *Metadata) error {
		if _, e := access(m, p, id, false, false); e != nil {
			return e
		}
		for _, r := range m.Files[id] {
			if !r.Deleted && r.BlobID == blob {
				return nil
			}
		}
		return ErrDenied
	})
}
func (s *Server) Download(ctx context.Context, p Principal, id, blob string) (io.ReadCloser, error) {
	epoch, checked := s.wakes.authChanges.Load(), s.now()
	if e := s.blobAccess(ctx, p, id, blob); e != nil {
		return nil, e
	}
	r, e := s.Blobs.Open(ctx, id, blob)
	if e != nil {
		return nil, e
	}
	return &checkedReadCloser{checkedReader{r: r, ctx: ctx, check: func() error { return s.blobAccess(ctx, p, id, blob) }, now: s.now, checked: checked, epoch: epoch, currentEpoch: s.wakes.authChanges.Load}, r}, nil
}

// DownloadURLs authorizes the entire request before issuing bearer URLs.
func (s *Server) DownloadURLs(ctx context.Context, p Principal, id string, blobs []string) ([]string, error) {
	if len(blobs) > 256 {
		return nil, ErrInvalid
	}
	if store, ok := s.Meta.(interface {
		liveBlobs(context.Context, Principal, string, []string) error
	}); ok {
		if err := store.liveBlobs(ctx, p, id, blobs); err != nil {
			return nil, err
		}
	} else {
		if _, e := s.GetFolder(ctx, p, id); e != nil {
			return nil, e
		}
		for _, blob := range blobs {
			if e := s.blobAccess(ctx, p, id, blob); e != nil {
				return nil, e
			}
		}
	}
	urls := make([]string, len(blobs))
	if store, ok := s.Blobs.(BlobURLStore); ok {
		for i, blob := range blobs {
			if u, e := store.DownloadURL(ctx, id, blob, 5*time.Minute); e == nil {
				urls[i] = u
			}
		}
	}
	return urls, nil
}

type checkedReader struct {
	epoch        uint64
	currentEpoch func() uint64
	r            io.Reader
	ctx          context.Context
	check        func() error
	now          func() time.Time
	checked      time.Time
	failure      error
}

func (r *checkedReader) Read(p []byte) (int, error) {
	if e := r.ctx.Err(); e != nil {
		return 0, e
	}
	if r.failure != nil {
		return 0, r.failure
	}
	now := time.Now
	if r.now != nil {
		now = r.now
	}
	if r.currentEpoch != nil {
		if next := r.currentEpoch(); next != r.epoch {
			r.epoch = next
			r.checked = time.Time{}
		}
	}
	if r.check != nil && (r.checked.IsZero() || now().Sub(r.checked) >= streamCheckInterval) {
		r.failure = r.check()
		r.checked = now()
		if r.failure != nil {
			return 0, r.failure
		}
	}
	return r.r.Read(p)
}

type checkedReadCloser struct {
	checkedReader
	closer io.Closer
}

func (r *checkedReadCloser) Close() error { return r.closer.Close() }

// folderVersion authorizes p to read the folder and returns its version.
func (s *Server) folderVersion(ctx context.Context, p Principal, id string) (uint64, error) {
	if reader, ok := s.Meta.(versionReader); ok {
		return reader.folderVersion(ctx, p, id)
	}
	f, e := s.GetFolder(ctx, p, id)
	return f.Version, e
}
func (s *Server) Wait(ctx context.Context, p Principal, id string, after uint64) (uint64, error) {
	return s.wait(ctx, p, id, after, 0)
}
func (s *Server) wait(ctx context.Context, p Principal, id string, after uint64, timeout time.Duration) (uint64, error) {
	if !p.valid() {
		return 0, ErrDenied
	}
	sub := &multiWait{wake: make(chan struct{}, 1)}
	release, e := s.wakes.acquireFolders(p, []FolderWait{{Folder: id, After: after}}, sub)
	if e != nil {
		return 0, e
	}
	defer release()
	version, e := s.folderVersion(ctx, p, id)
	if e != nil {
		return 0, e
	}
	s.wakes.noteVersion(id, version)
	if after > version {
		return 0, ErrInvalid
	}
	if version > after {
		return version, nil
	}
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	for {
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-sub.wake:
			woken := sub.take()
			v, ok := woken[id]
			if !ok {
				continue
			}
			if v > after {
				return v, nil
			}
			if v > 0 {
				continue
			}
			version, e = s.folderVersion(ctx, p, id)
			if e != nil {
				return 0, e
			}
			s.wakes.noteVersion(id, version)
			if after > version {
				return 0, ErrInvalid
			}
			if version > after {
				return version, nil
			}
		}
	}
}

// Subscribe closes after cancellation or revocation, with a terminal error event.
func (s *Server) Subscribe(ctx context.Context, p Principal, id string, after uint64) (<-chan Event, error) {
	if _, e := s.GetFolder(ctx, p, id); e != nil {
		return nil, e
	}
	ch := make(chan Event, 1)
	go func() {
		defer close(ch)
		for {
			v, e := s.Wait(ctx, p, id, after)
			select {
			case ch <- Event{v, e}:
			case <-ctx.Done():
				return
			}
			if e != nil {
				return
			}
			after = v
		}
	}()
	return ch, nil
}

type InProcessClient struct {
	Server    *Server
	Principal Principal
	direct    directGate
}

func (s *Server) Client(p Principal) *InProcessClient {
	return &InProcessClient{Server: s, Principal: p}
}
func (c *InProcessClient) CreateFolder(x context.Context, v FolderSpec) (Folder, error) {
	return c.Server.CreateFolder(x, c.Principal, v)
}
func (c *InProcessClient) Grant(x context.Context, id string, p Principal, r Role) error {
	return c.Server.Grant(x, c.Principal, id, p, r)
}
func (c *InProcessClient) Revoke(x context.Context, id string, p Principal) error {
	return c.Server.Revoke(x, c.Principal, id, p)
}
func (c *InProcessClient) DeleteFolder(x context.Context, id string) error {
	return c.Server.DeleteFolder(x, c.Principal, id)
}
func (c *InProcessClient) SetLimits(x context.Context, id string, l Limits) error {
	return c.Server.SetLimits(x, c.Principal, id, l)
}
func (c *InProcessClient) ListFolders(x context.Context) ([]Folder, error) {
	return c.Server.ListFolders(x, c.Principal)
}
func (c *InProcessClient) GetFolder(x context.Context, id string) (Folder, error) {
	return c.Server.GetFolder(x, c.Principal, id)
}
func (c *InProcessClient) Reserve(x context.Context, id string, r UploadRequest) (Ticket, error) {
	return c.Server.Reserve(x, c.Principal, id, r)
}
func (c *InProcessClient) Upload(x context.Context, id string, t Ticket, r io.Reader) error {
	return uploadDirect(x, &c.direct, t, r,
		func() (DirectUpload, error) { return c.UploadURL(x, id, t) },
		func() error { return c.UploadDone(x, id, t) },
		func() error { return c.Server.Upload(x, c.Principal, id, t, r) })
}
func (c *InProcessClient) CancelUpload(x context.Context, id, tid string) error {
	return c.Server.CancelUpload(x, c.Principal, id, tid)
}
func (c *InProcessClient) Commit(x context.Context, id string, m []Mutation) (Delta, error) {
	return c.Server.Commit(x, c.Principal, id, m)
}
func (c *InProcessClient) Changes(x context.Context, id string, v uint64) (Delta, error) {
	return c.Server.Changes(x, c.Principal, id, v)
}
func (c *InProcessClient) Download(x context.Context, id, blob string) (io.ReadCloser, error) {
	return c.Server.Download(x, c.Principal, id, blob)
}
func (c *InProcessClient) DownloadURLs(ctx context.Context, id string, blobs []string) ([]string, error) {
	return c.Server.DownloadURLs(ctx, c.Principal, id, blobs)
}
func (c *InProcessClient) Snapshot(x context.Context, id string) (uint64, string, error) {
	return c.Server.Snapshot(x, c.Principal, id)
}
func (c *InProcessClient) Wait(x context.Context, id string, v uint64) (uint64, error) {
	return c.Server.Wait(x, c.Principal, id, v)
}

func rowBudget(l Limits) int64 {
	if l.MaxRows > 0 {
		return l.MaxRows
	}
	if l.MaxFiles > 0 {
		if l.MaxFiles >= 62_500 {
			return 1_000_000
		}
		return l.MaxFiles * 16
	}
	return 1_000_000
}
func int64Bool(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

func (c *InProcessClient) PrepareFolder(ctx context.Context) (FolderChallenge, error) {
	return c.Server.PrepareFolder(ctx, c.Principal)
}
