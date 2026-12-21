package engine

import (
	"context"
	"errors"
	"io"
	"os"
	"path"
	"strings"
	"time"
)

type hookPool chan struct{}

const (
	quotaHookSlots  = 64
	sizeHookSlots   = 512
	deleteHookSlots = 64
)

// External hooks are bounded, even if they ignore cancellation. The semaphore
// limits leaked workers from a broken embedding hook.
func bounded[T any](ctx context.Context, pool hookPool, fn func(context.Context) (T, error)) (T, error) {
	var zero T
	c, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	select {
	case pool <- struct{}{}:
	case <-c.Done():
		return zero, c.Err()
	}
	type result struct {
		v T
		e error
	}
	ch := make(chan result, 1)
	go func() { defer func() { <-pool }(); v, e := fn(c); ch <- result{v, e} }()
	select {
	case r := <-ch:
		return r.v, r.e
	case <-c.Done():
		return zero, c.Err()
	}
}

type noFilesKey struct{}
type pathsKey struct{}
type readKey struct{}
type ownerKey struct{}
type ticketIDsKey struct{}
type ticketPathsKey struct{}
type garbageIDsKey struct{}
type quotaHintKey struct{}

type quotaHint struct {
	owner Principal
	quota Quota
}

func withQuotaHint(ctx context.Context, owner Principal, q Quota) context.Context {
	return context.WithValue(ctx, quotaHintKey{}, quotaHint{owner: owner, quota: q})
}

func (s *Server) read(ctx context.Context, p Principal, id string, fn func(*Metadata) error) error {
	return s.transaction(context.WithValue(ctx, readKey{}, true), p, id, false, fn)
}

func (s *Server) transaction(ctx context.Context, p Principal, id string, create bool, fn func(*Metadata) error) error {
	if !p.valid() {
		return ErrDenied
	}
	var resolved map[Principal]Quota
	if hint, ok := ctx.Value(quotaHintKey{}).(quotaHint); ok {
		resolved = map[Principal]Quota{hint.owner: hint.quota}
	}
	for attempt := 0; attempt < 2; attempt++ {
		hasPolicy := s.Quotas != nil
		txctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		scoped := context.WithValue(txctx, scopeKey{}, Scope{Principal: p, Folder: id, Create: create && id == "", NoFiles: (id == "" && !create) || ctx.Value(noFilesKey{}) == true, ReadOnly: ctx.Value(readKey{}) == true, Write: ctx.Value(readKey{}) != true, Owner: ctx.Value(ownerKey{}) == true, Now: s.now(), TicketPaths: func() []string { v, _ := ctx.Value(ticketPathsKey{}).([]string); return v }(), Tickets: func() []string { v, _ := ctx.Value(ticketIDsKey{}).([]string); return v }(), Garbage: func() []string { v, _ := ctx.Value(garbageIDsKey{}).([]string); return v }(), Paths: func() []string { v, _ := ctx.Value(pathsKey{}).([]string); return v }()})
		err := s.Meta.Transaction(scoped, func(m *Metadata) error {
			m.ctx = txctx
			m.hasQuotaPolicy = hasPolicy
			m.quotas = resolved
			return fn(m)
		})
		cancel()
		var need errNeedQuota
		if !errors.As(err, &need) {
			return err
		}
		if attempt == 1 {
			return ErrBusy
		}
		q, qerr := s.resolveQuota(ctx, need.owner)
		if qerr != nil {
			return qerr
		}
		if resolved == nil {
			resolved = map[Principal]Quota{}
		}
		resolved[need.owner] = q
	}
	return ErrBusy
}
func (s *Server) retireTicket(m *Metadata, t Ticket) {
	if !t.Uploaded && !t.Writing {
		return
	}
	f := m.Folders[t.FolderID]
	g := Garbage{FolderID: t.FolderID, BlobID: t.BlobID, Owner: f.Folder.Owner, Size: sat(t.SealedSize, RowCost), Writing: t.Writing, Writer: t.Writer, Lease: t.Lease}
	if !t.Writing && t.Writer != directWriter || !s.garbageHeld(g) {
		g.Writing, g.Writer, g.Lease = false, "", time.Time{}
	}
	m.Garbage[t.FolderID+"/"+t.BlobID] = g
}
func (s *Server) retireRow(m *Metadata, r Row) {
	if r.BlobID != "" {
		m.Garbage[r.FolderID+"/"+r.BlobID] = Garbage{FolderID: r.FolderID, BlobID: r.BlobID, Owner: m.Folders[r.FolderID].Folder.Owner, Size: sat(r.SealedSize, RowCost)}
	}
}

// CollectGarbage expires tickets and durably queues and collects obsolete blobs.
// Run periodically even when no clients are active. Failed deletions remain
// charged. A backlog larger than one pass is not an error: the next resumes it.
func (s *Server) CollectGarbage(ctx context.Context) error {
	return s.runMaintenance(ctx, func(ctx context.Context) error {
		return errors.Join(s.collect(ctx), s.compactTombstones(ctx))
	})
}

// writingLive is true while this authority is publishing the ticket, or while
// another authority's lease is still open. A finished publication on this
// authority, including a failed acknowledgement, is not live: maintenance
// here may retire it without waiting out the lease.
func (s *Server) writingLive(t Ticket) bool {
	if !t.Writing {
		return false
	}
	if s.wakes.live(t.FolderID + "/" + t.BlobID) {
		return true
	}
	return t.Writer != "" && t.Writer != s.writerID && t.Lease.After(s.now())
}

// ticketStale reports a reservation collect may retire. Another authority's
// writing ticket stays until its lease expires. This authority's own ticket
// is stale once publication has left this server.
func (s *Server) ticketStale(t Ticket, folderDeleted bool, epoch string) bool {
	// An epoch change used to retire another authority's upload immediately.
	// A live lease still owns the blob, so the ticket stays until it expires.
	if !folderDeleted && s.writingLive(t) {
		return false
	}
	if folderDeleted || t.AuthEpoch != epoch {
		return true
	}
	return t.Writing || !t.Expires.After(s.now())
}

// garbageHeld is true while this process is still publishing the blob, or
// while another authority's copied lease has not expired.
func (s *Server) garbageHeld(g Garbage) bool {
	if s.wakes.live(g.FolderID + "/" + g.BlobID) {
		return true
	}
	return g.Writer != "" && g.Writer != s.writerID && g.Lease.After(s.now())
}

func (s *Server) ticketReferences(m *Metadata, key string) bool {
	for _, t := range m.Tickets {
		if t.FolderID+"/"+t.BlobID == key {
			return true
		}
	}
	return false
}

// fileReferences reports a live file row naming the blob. Nothing queues such
// a blob, and deleting one would lose content, so it is checked anyway.
func fileReferences(m *Metadata, folder, blob string) bool {
	for _, row := range m.Files[folder] {
		if !row.Deleted && row.BlobID == blob {
			return true
		}
	}
	return false
}

func (s *Server) maintenance(ctx context.Context) (context.Context, func(), bool, error) {
	g, ok := s.Meta.(interface {
		tryMaintenance(context.Context) (context.Context, func(), bool, error)
	})
	if !ok {
		return ctx, func() {}, true, nil
	}
	return g.tryMaintenance(ctx)
}

func (s *Server) runMaintenance(ctx context.Context, run func(context.Context) error) error {
	mctx, release, ok, err := s.maintenance(ctx)
	if err != nil || !ok {
		return err
	}
	defer release()
	return run(mctx)
}

// RunGC runs maintenance in a background worker owned by the embedder. Start
// it once per authority and cancel its context before closing stores.
func (s *Server) RunGC(ctx context.Context, interval time.Duration) error {
	if interval <= 0 {
		interval = time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			s.reportMaintenance(ctx, s.CollectGarbage(ctx))
		}
	}
}

const maintenanceBatch = 128

func maintenanceScope(ctx context.Context, folder string, paths, tickets, garbage []string) context.Context {
	return context.WithValue(ctx, scopeKey{}, Scope{Folder: folder, Paths: paths, Tickets: tickets, Garbage: garbage})
}

const (
	streamCheckInterval = time.Second
	// An in-flight lease covers the check interval even with a short reservation TTL.
	streamLeaseFloor = 2 * streamCheckInterval
)

func (s *Server) renew(ctx context.Context, p Principal, id, tid string) error {
	ctx = context.WithValue(ctx, noFilesKey{}, true)
	t, e := s.ticket(ctx, p, id, tid)
	// The read that noticed a short window can itself outlast that window.
	// An idle reservation stays expired. An upload already holding it does not.
	inFlight := errors.Is(e, ErrExpired)
	if e != nil && !inFlight {
		return e
	}
	ttl := s.ReservationTTL
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	if e == nil && t.Expires.Sub(s.now()) >= ttl/2 {
		return nil
	}
	observed := t.Expires
	update := func(t *Ticket) error {
		// Carry a renewal observed while valid across the write.
		if inFlight || !t.Expires.Equal(observed) {
			if !t.Expires.After(s.now()) {
				if !t.Writing {
					return ErrExpired
				}
			} else if t.Expires.Sub(s.now()) >= ttl/2 {
				return nil
			}
		}
		t.Expires = s.now().Add(ttl)
		s.stampLease(t)
		return nil
	}
	if pg, ok := s.Meta.(*PostgresMetaStore); ok {
		return pg.updateUploadTicket(ctx, p, id, tid, update)
	}
	ctx = context.WithValue(ctx, scopeKey{}, Scope{Principal: p, Folder: id, NoFiles: true, Write: true, Tickets: []string{tid}, Garbage: []string{}})
	return s.Meta.Transaction(ctx, func(m *Metadata) error {
		if _, e := access(m, p, id, true, false); e != nil {
			return e
		}
		t, ok := m.Tickets[tid]
		if !ok || t.Principal != p || t.FolderID != id || t.AuthEpoch != m.Folders[id].AuthEpoch {
			return ErrDenied
		}
		if err := update(&t); err != nil {
			return err
		}
		m.Tickets[tid] = t
		return nil
	})
}

type renewingReader struct {
	r       io.Reader
	renew   func() error
	now     func() time.Time
	checked time.Time
	failure error
}

func (r *renewingReader) check() error {
	if r.failure != nil {
		return r.failure
	}
	now := r.now()
	if !r.checked.IsZero() && now.Sub(r.checked) < streamCheckInterval {
		return nil
	}
	r.failure = r.renew()
	r.checked = r.now()
	return r.failure
}

func (r *renewingReader) Read(p []byte) (int, error) {
	if e := r.check(); e != nil {
		return 0, e
	}
	n, e := r.r.Read(p)
	if n > 0 {
		if re := r.check(); re != nil {
			return 0, re
		}
	}
	return n, e
}

// Sync each new component's parent before returning. All operations stay rooted.
func durableMkdirAll(root *os.Root, p string) error {
	if p == "." {
		return nil
	}
	parts := strings.Split(p, "/")
	for i := range parts {
		component := strings.Join(parts[:i+1], "/")
		e := root.Mkdir(component, 0700)
		if errors.Is(e, os.ErrExist) {
			info, se := root.Lstat(component)
			if se != nil {
				return se
			}
			if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
				return ErrInvalid
			}
			continue
		}
		if e != nil {
			return e
		}
		d, e := root.Open(path.Dir(component))
		if e != nil {
			_ = root.Remove(component)
			return e
		}
		e = syncDirectoryFile(d)
		d.Close()
		if e != nil {
			_ = root.Remove(component)
			return e
		}
	}
	return nil
}

// Attachment and blob roots are trusted embedder paths; make their creation
// durable too, before os.Root confines all peer-derived operations beneath them.
func durableDirectory(dir string) error {
	if info, e := os.Stat(dir); e == nil {
		if !info.IsDir() {
			return ErrInvalid
		}
		parent := path.Dir(dir)
		d, e := os.Open(parent)
		if e != nil {
			return e
		}
		defer d.Close()
		return syncDirectoryFile(d)
	} else if !errors.Is(e, os.ErrNotExist) {
		return e
	}
	parent := path.Dir(dir)
	if parent == dir {
		return ErrInvalid
	}
	if e := durableDirectory(parent); e != nil {
		return e
	}
	if e := os.Mkdir(dir, 0700); e != nil && !errors.Is(e, os.ErrExist) {
		return e
	}
	d, e := os.Open(parent)
	if e != nil {
		return e
	}
	defer d.Close()
	return syncDirectoryFile(d)
}

var syncDirectoryFile = func(f *os.File) error { return f.Sync() }

// RecoverUploads retires interrupted publications. A writing ticket records the
// publishing authority and a lease that is renewed while bytes flow. This
// authority retires its own ticket once that publication ends. Another
// authority retires it only after the lease expires. SQLite is one process
// per database file and uses the same rule.
func (s *Server) RecoverUploads(ctx context.Context) error {
	// The ordinary collector also retires publications with no live Put. Use
	// the same bounded transitions during recovery instead of a global write.
	return s.runMaintenance(ctx, s.collect)
}

// Run recovers interrupted publications, then performs background collection
// and compaction. Postgres authorities share one schema: each pass claims the
// maintenance lease or skips. An in-flight upload is not a reason to wait.
// This process's publication is visible through wakes.live, and another
// authority's lease stays charged until it expires. SQLite remains one
// process per database file. A failed recovery or pass is reported through
// MaintenanceError and retried; Run returns only when ctx ends, or ErrBusy.
func (s *Server) Run(ctx context.Context, interval time.Duration) error {
	if !s.wakes.pubs.startRun() {
		return ErrBusy
	}
	defer s.wakes.pubs.stopRun()
	s.reportMaintenance(ctx, s.RecoverUploads(ctx))
	return s.RunGC(ctx, interval)
}
