package engine

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

// maintenancePages reads what a pass acts on, at most limit rows at a time, in
// the order of a key. Each page follows after and, when until is not zero, does
// not pass it. Keys are compared by the store, never in Go.
type maintenancePages interface {
	ticketPage(ctx context.Context, now int64, after, until dueKey, limit int) ([]surveyedTicket, error)
	deletedFolders(ctx context.Context, after, until string, limit int) ([]deletedFolder, error)
	garbagePage(ctx context.Context, now int64, after, until dueKey, limit int) ([]dueKey, error)
	// garbageBatch is how many garbage rows are read, confirmed, and deleted at
	// a time. Each batch is its own transaction, so the writer is released
	// between batches.
	garbageBatch() int
	// unreferencedGarbage reads, from one committed snapshot, the rows of one
	// folder's keys whose blob no ticket or live file row names.
	unreferencedGarbage(ctx context.Context, folder string, keys []string) (map[string]int64, error)
	// tombstonePage reads tombstones whose blob is stored, or with a cutoff,
	// those whose blob is gone and that are older than it.
	tombstonePage(ctx context.Context, after, until tombstoneKey, cutoff int64, limit int) ([]tombstone, error)
	folderRows(ctx context.Context, folder string, limit int) ([]Row, error)
}
type dueKey struct {
	due int64
	id  string
}
type surveyedTicket struct {
	due int64
	Ticket
}
type deletedFolder struct {
	id string
	FolderRecord
}
type tombstoneKey struct {
	at           int64
	folder, path string
}
type tombstone struct {
	tombstoneKey
	blob string
}

// cursor is where a pass stopped. It survives passes, not restarts: handled
// rows are gone by then, so starting over only revisits the ones that failed.
type cursor[K comparable] struct {
	mu sync.Mutex
	at K
}

func (c *cursor[K]) get() K  { c.mu.Lock(); defer c.mu.Unlock(); return c.at }
func (c *cursor[K]) set(k K) { c.mu.Lock(); c.at = k; c.mu.Unlock() }

type maintenanceCursors struct {
	tickets, garbage        cursor[dueKey]
	folders, removals       cursor[string]
	tombstones, compactable cursor[tombstoneKey]
	unackedMu               sync.Mutex
	unacked                 map[string]Ticket
}

func (c *maintenanceCursors) noteUnacked(t Ticket) {
	c.unackedMu.Lock()
	if c.unacked == nil {
		c.unacked = map[string]Ticket{}
	}
	c.unacked[t.ID] = t
	c.unackedMu.Unlock()
}

func (c *maintenanceCursors) takeUnacked() map[string][]Ticket {
	c.unackedMu.Lock()
	defer c.unackedMu.Unlock()
	if len(c.unacked) == 0 {
		return nil
	}
	out := map[string][]Ticket{}
	for _, t := range c.unacked {
		out[t.FolderID] = append(out[t.FolderID], t)
	}
	c.unacked = nil
	return out
}

// maintenanceTime bounds each phase of a pass separately, so a backlog in one
// does not starve the others.
const maintenanceTime = 5 * time.Second

func maintenancePhase(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, maintenanceTime)
}

// errPhaseOver means the phase used its time. The next pass resumes it.
var errPhaseOver = errors.New("maintenance phase ran out of time")

// sweep reads pages from where the last pass stopped to the end, then from the
// start round to that point. handle may move the cursor within its page; a
// completed page moves it to its last key.
func sweep[K comparable, T any](ctx context.Context, c *cursor[K], read func(after, until K) ([]T, error), key func(T) K, handle func([]T) error) error {
	var zero, until K
	start := c.get()
	after, wrapped, progressed := start, start == zero, false
	// Time that ran out before any page was done is a failure worth reporting.
	over := func(e error) error {
		if ctx.Err() != nil && progressed {
			return errPhaseOver
		}
		return e
	}
	for {
		if ctx.Err() != nil {
			return errPhaseOver
		}
		page, e := read(after, until)
		if e != nil {
			return over(e)
		}
		if len(page) == 0 {
			if wrapped {
				c.set(zero)
				return nil
			}
			after, until, wrapped = zero, start, true
			c.set(zero)
			continue
		}
		if e = handle(page); e != nil {
			return over(e)
		}
		progressed = true
		after = key(page[len(page)-1])
		c.set(after)
	}
}

// failures keeps a bounded sample: one pass can fail on thousands of blobs.
type failures struct {
	errs  []error
	extra int
}

func (f *failures) add(e error) {
	if e == nil {
		return
	}
	if len(f.errs) == 16 {
		f.extra++
		return
	}
	f.errs = append(f.errs, e)
}
func (f *failures) join() error {
	if f.extra > 0 {
		return errors.Join(append(f.errs, fmt.Errorf("and %d more maintenance failures", f.extra))...)
	}
	return errors.Join(f.errs...)
}

// deletePass is what one pass knows about the blob store.
type deletePass struct {
	failures
	deleted int
	paused  bool // the provider asked for less, or is unavailable
}

// removed records a blob deletion result and reports whether its charge may be released.
func (d *deletePass) removed(phase context.Context, e error) bool {
	if e == nil || errors.Is(e, os.ErrNotExist) {
		d.deleted++
		return true
	}
	if phase.Err() != nil && d.deleted > 0 {
		return false // out of time, after making progress
	}
	d.add(e)
	d.paused = d.paused || providerUnavailable(e)
	return false
}

// providerUnavailable reports an error that says nothing about one blob: the
// next delete would meet it too. Object store SDKs expose the HTTP status.
func providerUnavailable(e error) bool {
	var status interface{ HTTPStatusCode() int }
	if errors.As(e, &status) {
		code := status.HTTPStatusCode()
		return code == http.StatusTooManyRequests || code >= 500
	}
	return errors.Is(e, context.DeadlineExceeded)
}

func (s *Server) reportMaintenance(ctx context.Context, e error) {
	if e != nil && ctx.Err() == nil && s.MaintenanceError != nil {
		s.MaintenanceError(e)
	}
}

// collect runs one pass. A phase that fails is reported and does not stop the
// others. One that only runs out of time is resumed by the next pass.
func (s *Server) collect(ctx context.Context) error {
	d := &deletePass{}
	for _, run := range []func(context.Context, context.Context, *deletePass) error{
		s.retireTickets, s.retireDeletedFolders, s.collectGarbage, s.collectTombstones, s.removeDeletedFolders, s.migrateFiles,
	} {
		if ctx.Err() != nil {
			break
		}
		phase, cancel := s.phase(ctx)
		e := run(phase, ctx, d)
		cancel()
		if !errors.Is(e, errPhaseOver) {
			d.add(e)
		}
	}
	d.add(ctx.Err())
	return d.join()
}

// settle runs a transaction that records work already done. It has its own
// time, so a phase that ends meanwhile doesn't repeat that work.
func (s *Server) settle(ctx context.Context, fn func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, maintenanceTime)
	defer cancel()
	return fn(ctx)
}

func (s *Server) retireTicketMap(phase context.Context, stale map[string][]Ticket, requeue bool, d *deletePass) error {
	for folder, tickets := range stale {
		if phase.Err() != nil {
			if requeue {
				for _, t := range tickets {
					s.cursors.noteUnacked(t)
				}
			}
			return errPhaseOver
		}
		ids, blobs := make([]string, 0, len(tickets)), make([]string, 0, len(tickets))
		for _, t := range tickets {
			ids = append(ids, t.ID)
			blobs = append(blobs, folder+"/"+t.BlobID)
		}
		e := s.Meta.Transaction(maintenanceScope(phase, folder, []string{}, ids, blobs), func(m *Metadata) error {
			f, folderExists := m.Folders[folder]
			folderDeleted := !folderExists || f.Deleted
			for tid, t := range m.Tickets {
				// A retry may have renewed it since the survey. Completed publications
				// remain charged until this durable retirement succeeds.
				if !s.ticketStale(t, folderDeleted, f.AuthEpoch) {
					continue
				}
				if folderExists {
					s.retireTicket(m, t)
				}
				delete(m.Tickets, tid)
				key := folder + "/" + t.BlobID
				g, ok := m.Garbage[key]
				if !ok || s.garbageHeld(g) || s.writingLive(t) {
					continue
				}
				g.Writing, g.Writer, g.Lease = false, "", time.Time{}
				m.Garbage[key] = g
			}
			return nil
		})
		if e != nil && requeue {
			for _, t := range tickets {
				s.cursors.noteUnacked(t)
			}
		}
		if phase.Err() != nil && e != nil {
			return e
		}
		if e != nil && !serializationFailure(e) {
			d.add(e)
		}
	}
	return nil
}

func (s *Server) retireTickets(phase, ctx context.Context, d *deletePass) error {
	if unacked := s.cursors.takeUnacked(); len(unacked) > 0 {
		if e := s.retireTicketMap(phase, unacked, true, d); e != nil {
			return e
		}
	}
	now := s.now().UnixNano()
	return sweep(phase, &s.cursors.tickets,
		func(after, until dueKey) ([]surveyedTicket, error) {
			return s.Meta.ticketPage(phase, now, after, until, maintenanceBatch)
		},
		func(t surveyedTicket) dueKey { return dueKey{due: t.due, id: t.ID} },
		func(page []surveyedTicket) error {
			stale := map[string][]Ticket{}
			for _, t := range page {
				stale[t.FolderID] = append(stale[t.FolderID], t.Ticket)
			}
			return s.retireTicketMap(phase, stale, false, d)
		})
}

// Folder deletion is acknowledged before any row scan. Retirement work loops
// batches within the phase budget and transfers the complete row charge to cleanup.
func (s *Server) retireDeletedFolders(phase, ctx context.Context, d *deletePass) error {
	return s.sweepDeletedFolders(phase, &s.cursors.folders, func(f deletedFolder) error {
		for {
			if phase.Err() != nil {
				return errPhaseOver
			}
			rows, e := s.Meta.folderRows(phase, f.id, 512)
			if e != nil {
				if phase.Err() != nil {
					return e
				}
				d.add(e)
				return nil
			}
			if len(rows) == 0 {
				return nil
			}
			full := len(rows) == 512
			for len(rows) > 0 {
				if phase.Err() != nil {
					return errPhaseOver
				}
				batch := rows[:min(len(rows), maintenanceBatch)]
				rows = rows[len(batch):]
				paths, blobs := make([]string, 0, len(batch)), []string{}
				for _, row := range batch {
					paths = append(paths, row.PathID)
					if row.BlobID != "" {
						blobs = append(blobs, f.id+"/"+row.BlobID)
					}
				}
				retired := false
				e = s.Meta.Transaction(maintenanceScope(phase, f.id, paths, []string{}, blobs), func(m *Metadata) error {
					if !m.Folders[f.id].Deleted {
						return nil
					}
					retired = true
					for pid, row := range m.Files[f.id] {
						if row.BlobID != "" {
							m.Garbage[f.id+"/"+row.BlobID] = Garbage{FolderID: f.id, BlobID: row.BlobID, Owner: m.Folders[f.id].Folder.Owner, Size: rowBytes(row)}
						}
						delete(m.Files[f.id], pid)
					}
					return nil
				})
				if phase.Err() != nil && e != nil {
					return e
				}
				if e != nil {
					if !serializationFailure(e) {
						d.add(e)
					}
					return nil
				}
				if !retired {
					return nil
				}
			}
			if !full {
				return nil
			}
		}
	})
}

func (s *Server) sweepDeletedFolders(phase context.Context, c *cursor[string], each func(deletedFolder) error) error {
	return sweep(phase, c,
		func(after, until string) ([]deletedFolder, error) {
			return s.Meta.deletedFolders(phase, after, until, maintenanceBatch)
		},
		func(f deletedFolder) string { return f.id },
		func(page []deletedFolder) error {
			for _, f := range page {
				if phase.Err() != nil {
					return errPhaseOver
				}
				// A folder that keeps failing must not stop the next pass here.
				c.set(f.id)
				if e := each(f); e != nil {
					return e
				}
			}
			return nil
		})
}

// collectGarbage walks due garbage by (due, id). A row stays charged until its
// blob is deleted.
func (s *Server) collectGarbage(phase, ctx context.Context, d *deletePass) error {
	now := s.now().UnixNano()
	return sweep(phase, &s.cursors.garbage,
		func(after, until dueKey) ([]dueKey, error) {
			limit := s.Meta.garbageBatch()
			if _, postgres := s.Meta.(*PostgresMetaStore); !postgres {
				if _, ok := s.Blobs.(BlobBatchDeleteStore); ok {
					limit = min(limit, 64)
				}
			}
			return s.Meta.garbagePage(phase, now, after, until, limit)
		},
		func(k dueKey) dueKey { return k },
		func(page []dueKey) error {
			for len(page) > 0 {
				if d.paused || phase.Err() != nil {
					return errPhaseOver
				}
				folder, blob, _ := strings.Cut(page[0].id, "/")
				if !validID(folder) || !validID(blob) {
					d.add(ErrInvalid)
					page = page[1:]
					continue
				}
				n := 1
				for n < len(page) {
					if next, blob, _ := strings.Cut(page[n].id, "/"); next != folder || !validID(blob) {
						break
					}
					n++
				}
				if e := s.collectGarbageBatch(phase, ctx, folder, page[:n], d); e != nil {
					return e
				}
				page = page[n:]
			}
			if d.paused || phase.Err() != nil {
				return errPhaseOver
			}
			return nil
		})
}

// collectGarbageBatch deletes one folder's keys from one page. It is confirmed
// against committed rows before any blob delete: tickets and live rows are
// checked there, and the lease immediately before each delete. Nothing
// names a blob again once it is garbage, and a lock taken to read would end
// before the first delete, so the read takes none.
func (s *Server) collectGarbageBatch(phase, ctx context.Context, folder string, entries []dueKey, d *deletePass) error {
	keys := make([]string, len(entries))
	for i, entry := range entries {
		keys[i] = entry.id
	}
	confirmed, e := s.Meta.unreferencedGarbage(phase, folder, keys)
	if e != nil {
		// A batch that keeps failing must not hold up the rest of the backlog.
		s.cursors.garbage.set(entries[len(entries)-1])
		if phase.Err() != nil {
			return e
		}
		if !serializationFailure(e) {
			d.add(e)
		}
		return nil
	}
	drop := []string{}
	batch, useBatch := s.Blobs.(BlobBatchDeleteStore)
	var ids []string
	for _, entry := range entries {
		if d.paused || phase.Err() != nil {
			break
		}
		s.cursors.garbage.set(entry)
		key := entry.id
		due, ok := confirmed[key]
		if !ok || due > s.now().UnixNano() || s.wakes.live(key) {
			continue
		}
		if useBatch {
			ids = append(ids, key[33:])
			continue
		}
		if d.removed(phase, s.Blobs.Delete(phase, folder, key[33:])) {
			drop = append(drop, key)
		}
	}
	if len(ids) != 0 && phase.Err() == nil {
		requested := make(map[string]bool, len(ids))
		for _, id := range ids {
			requested[id] = true
		}
		deleted, err := batch.DeleteBlobs(phase, folder, ids)
		for _, id := range deleted {
			if requested[id] {
				drop = append(drop, folder+"/"+id)
				delete(requested, id)
			}
		}
		d.deleted += len(drop)
		if err != nil && (phase.Err() == nil || d.deleted == 0) {
			d.add(err)
			d.paused = d.paused || providerUnavailable(err)
		}
	}
	if len(drop) == 0 {
		return nil
	}
	e = s.settle(ctx, func(ctx context.Context) error {
		if db, ok := s.Meta.(interface {
			deleteGarbageBatch(context.Context, string, []string, func(string) bool) error
		}); ok {
			return db.deleteGarbageBatch(ctx, folder, drop, s.wakes.live)
		}
		return s.Meta.Transaction(garbageScope(ctx, folder, drop), func(m *Metadata) error {
			for _, key := range drop {
				if g, ok := m.Garbage[key]; ok && s.garbageCollectable(m, key, g) {
					delete(m.Garbage, key)
				}
			}
			return nil
		})
	})
	// A batch that loses a race stays charged, and its rows are deleted again.
	if e != nil && !serializationFailure(e) {
		d.add(e)
	}
	return nil
}

func (s *Server) garbageCollectable(m *Metadata, key string, g Garbage) bool {
	return !s.garbageHeld(g) && !s.ticketReferences(m, key) && !fileReferences(m, g.FolderID, g.BlobID)
}

// garbageScope selects the garbage rows and only the tickets and file rows
// that name their blobs.
func garbageScope(ctx context.Context, folder string, keys []string) context.Context {
	blobs := make([]string, 0, len(keys))
	for _, key := range keys {
		blobs = append(blobs, key[33:])
	}
	return context.WithValue(ctx, scopeKey{}, Scope{Folder: folder, Blobs: blobs, Garbage: keys})
}

// Tombstones retain their existing blob charge until physical deletion.
func (s *Server) collectTombstones(phase, ctx context.Context, d *deletePass) error {
	if d.paused {
		return nil
	}
	return sweep(phase, &s.cursors.tombstones,
		func(after, until tombstoneKey) ([]tombstone, error) {
			return s.Meta.tombstonePage(phase, after, until, 0, maintenanceBatch)
		},
		func(t tombstone) tombstoneKey { return t.tombstoneKey },
		func(page []tombstone) error {
			collected := map[string]map[string]string{}
			if batch, ok := s.Blobs.(BlobBatchDeleteStore); ok {
				collected = s.deleteTombstonePage(phase, batch, page, d)
			} else {
				for _, t := range page {
					if d.paused || phase.Err() != nil {
						break
					}
					s.cursors.tombstones.set(t.tombstoneKey)
					_, deleteErr := bounded(phase, s.deleteHooks, func(c context.Context) (struct{}, error) { return struct{}{}, s.Blobs.Delete(c, t.folder, t.blob) })
					if !d.removed(phase, deleteErr) {
						continue
					}
					if collected[t.folder] == nil {
						collected[t.folder] = map[string]string{}
					}
					collected[t.folder][t.path] = t.blob
				}
			}
			settleFolder := func(folder string, blobs map[string]string) error {
				paths := make([]string, 0, len(blobs))
				for pid := range blobs {
					paths = append(paths, pid)
				}
				return s.settle(ctx, func(ctx context.Context) error {
					return s.Meta.Transaction(maintenanceScope(ctx, folder, paths, []string{}, []string{}), func(m *Metadata) error {
						for pid, blob := range blobs {
							current, ok := m.Files[folder][pid]
							if ok && current.Deleted && current.BlobID == blob {
								current.BlobID = ""
								current.SealedSize = 0
								// Keep authenticated tombstone metadata until compaction.
								m.Files[folder][pid] = current
							}
						}
						return nil
					})
				})
			}
			if len(collected) == 1 {
				for folder, blobs := range collected {
					if e := settleFolder(folder, blobs); e != nil && !serializationFailure(e) {
						d.add(e)
					}
				}
			} else if len(collected) > 1 {
				type settleJob struct {
					folder string
					blobs  map[string]string
				}
				jobs := make(chan settleJob, len(collected))
				for folder, blobs := range collected {
					jobs <- settleJob{folder: folder, blobs: blobs}
				}
				close(jobs)
				var mu sync.Mutex
				var wg sync.WaitGroup
				for range min(8, len(collected)) {
					wg.Add(1)
					go func() {
						defer wg.Done()
						for j := range jobs {
							if e := settleFolder(j.folder, j.blobs); e != nil && !serializationFailure(e) {
								mu.Lock()
								d.add(e)
								mu.Unlock()
							}
						}
					}()
				}
				wg.Wait()
			}
			if d.paused || phase.Err() != nil {
				return errPhaseOver
			}
			return nil
		})
}

// deleteTombstonePage returns only the rows whose blobs the provider
// confirmed absent. A partial response leaves all other charges in place.
func (s *Server) deleteTombstonePage(phase context.Context, batch BlobBatchDeleteStore, page []tombstone, d *deletePass) map[string]map[string]string {
	requested := map[string]map[string][]string{}
	collected := map[string]map[string]string{}
	folders := []string{}
	for _, t := range page {
		if requested[t.folder] == nil {
			requested[t.folder] = map[string][]string{}
			folders = append(folders, t.folder)
		}
		requested[t.folder][t.blob] = append(requested[t.folder][t.blob], t.path)
	}
	attempted := map[string]bool{}
	for _, folder := range folders {
		if d.paused || phase.Err() != nil {
			break
		}
		byBlob := requested[folder]
		ids := make([]string, 0, len(byBlob))
		for id := range byBlob {
			ids = append(ids, id)
		}
		attempted[folder] = true
		deleted, err := bounded(phase, s.deleteHooks, func(ctx context.Context) ([]string, error) {
			return batch.DeleteBlobs(ctx, folder, ids)
		})
		for _, id := range deleted {
			paths := byBlob[id]
			if len(paths) == 0 {
				continue
			}
			if collected[folder] == nil {
				collected[folder] = map[string]string{}
			}
			for _, path := range paths {
				collected[folder][path] = id
			}
			delete(byBlob, id)
			d.deleted++
		}
		if err != nil && (phase.Err() == nil || d.deleted == 0) {
			d.add(err)
			d.paused = d.paused || providerUnavailable(err)
		}
	}
	// Resume at the first row that hasn't been offered, even if another
	// folder's batch also contained rows farther ahead in the page.
	for _, t := range page {
		if !attempted[t.folder] {
			break
		}
		s.cursors.tombstones.set(t.tombstoneKey)
	}
	return collected
}

// removeDeletedFolders drops the records of deleted folders nothing is left of.
func (s *Server) removeDeletedFolders(phase, ctx context.Context, d *deletePass) error {
	return s.sweepDeletedFolders(phase, &s.cursors.removals, func(f deletedFolder) error {
		if d.paused {
			return errPhaseOver
		}
		if f.FileUsage.Rows != 0 || f.TransferUsage.GarbageRows != 0 || f.TransferUsage.ReservedRows != 0 {
			return nil
		}
		// The packed snapshot is derived and uncharged. It goes before the
		// folder record, which is what keeps this cleanup scheduled.
		// A publisher still holds the folder guard. Keep cleanup scheduled
		// until its Put finishes, even if the publisher crashes.
		snapshotErr := s.deleteSnapshot(phase, f.id)
		if errors.Is(snapshotErr, errNoSnapshot) || !d.removed(phase, snapshotErr) {
			return nil
		}
		e := s.Meta.Transaction(maintenanceScope(phase, f.id, []string{}, []string{}, []string{}), func(m *Metadata) error {
			cur, ok := m.Folders[f.id]
			if !ok || !cur.Deleted {
				return nil
			}
			u := usage(m, f.id)
			if u.Rows == 0 && u.GarbageRows == 0 && u.ReservedRows == 0 {
				delete(m.Folders, f.id)
			}
			return nil
		})
		if phase.Err() != nil && e != nil {
			return e
		}
		if e != nil && !serializationFailure(e) {
			d.add(e)
		}
		return nil
	})
}
