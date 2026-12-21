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
	ticketPage(ctx context.Context, after, until string, limit int) ([]surveyedTicket, error)
	deletedFolders(ctx context.Context, after, until string, limit int) ([]string, error)
	garbagePage(ctx context.Context, after, until string, limit int) ([]string, error)
	// garbageBatch is how many garbage rows are read, confirmed, and deleted at
	// a time. Each batch is its own transaction, so the writer is released
	// between batches.
	garbageBatch() int
	// unreferencedGarbage reads, from one committed snapshot, the rows of one
	// folder's consecutive keys whose blob no ticket or live file row names.
	unreferencedGarbage(ctx context.Context, folder string, keys []string) (map[string]Garbage, error)
	// tombstonePage reads tombstones whose blob is stored, or with a cutoff,
	// those whose blob is gone and that are older than it.
	tombstonePage(ctx context.Context, after, until tombstoneKey, cutoff int64, limit int) ([]tombstone, error)
	folderRows(ctx context.Context, folder string, limit int) ([]Row, error)
}
type surveyedTicket struct {
	Ticket
	epoch         string
	folderDeleted bool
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
	tickets, folders, removals, garbage cursor[string]
	tombstones, compactable             cursor[tombstoneKey]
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

// remove deletes one blob and reports whether its charge may be released.
func (d *deletePass) remove(phase context.Context, call func(context.Context) error) bool {
	e := call(phase)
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
		s.retireTickets, s.retireDeletedFolders, s.collectGarbage, s.collectTombstones, s.removeDeletedFolders,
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

func (s *Server) retireTickets(phase, ctx context.Context, d *deletePass) error {
	return sweep(phase, &s.cursors.tickets,
		func(after, until string) ([]surveyedTicket, error) {
			return s.Meta.ticketPage(phase, after, until, maintenanceBatch)
		},
		func(t surveyedTicket) string { return t.ID },
		func(page []surveyedTicket) error {
			stale := map[string][]Ticket{}
			for _, t := range page {
				if s.ticketStale(t.Ticket, t.folderDeleted, t.epoch) {
					stale[t.FolderID] = append(stale[t.FolderID], t.Ticket)
				}
			}
			for folder, tickets := range stale {
				if phase.Err() != nil {
					return errPhaseOver
				}
				ids, blobs := []string{}, []string{}
				for _, t := range tickets {
					ids = append(ids, t.ID)
					blobs = append(blobs, folder+"/"+t.BlobID)
				}
				e := s.Meta.Transaction(maintenanceScope(phase, folder, []string{}, ids, blobs), func(m *Metadata) error {
					for tid, t := range m.Tickets {
						// A retry may have renewed it since the survey. Completed publications
						// remain charged until this durable retirement succeeds.
						if !s.ticketStale(t, m.Folders[folder].Deleted, m.Folders[folder].AuthEpoch) {
							continue
						}
						s.retireTicket(m, t)
						delete(m.Tickets, tid)
						key := folder + "/" + t.BlobID
						g, ok := m.Garbage[key]
						if !ok || s.garbageHeld(g) || s.writingLive(t) {
							continue
						}
						g.Writing = false
						m.Garbage[key] = g
					}
					return nil
				})
				if phase.Err() != nil && e != nil {
					return e
				}
				if e != nil && !serializationFailure(e) {
					d.add(e)
				}
			}
			return nil
		})
}

// Folder deletion is acknowledged before any row scan. Retirement work is
// bounded per pass and transfers the complete row charge to cleanup.
func (s *Server) retireDeletedFolders(phase, ctx context.Context, d *deletePass) error {
	return s.sweepDeletedFolders(phase, &s.cursors.folders, func(folder string) error {
		rows, e := s.Meta.folderRows(phase, folder, 512)
		if e != nil {
			if phase.Err() != nil {
				return e
			}
			d.add(e)
			return nil
		}
		for len(rows) > 0 {
			if phase.Err() != nil {
				return errPhaseOver
			}
			batch := rows[:min(len(rows), maintenanceBatch)]
			rows = rows[len(batch):]
			paths, blobs := []string{}, []string{}
			for _, row := range batch {
				paths = append(paths, row.PathID)
				if row.BlobID != "" {
					blobs = append(blobs, folder+"/"+row.BlobID)
				}
			}
			e = s.Meta.Transaction(maintenanceScope(phase, folder, paths, []string{}, blobs), func(m *Metadata) error {
				if !m.Folders[folder].Deleted {
					return nil
				}
				for pid, row := range m.Files[folder] {
					if row.BlobID != "" {
						m.Garbage[folder+"/"+row.BlobID] = Garbage{FolderID: folder, BlobID: row.BlobID, Owner: m.Folders[folder].Folder.Owner, Size: rowBytes(row)}
					}
					delete(m.Files[folder], pid)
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
		}
		return nil
	})
}

func (s *Server) sweepDeletedFolders(phase context.Context, c *cursor[string], each func(string) error) error {
	return sweep(phase, c,
		func(after, until string) ([]string, error) {
			return s.Meta.deletedFolders(phase, after, until, maintenanceBatch)
		},
		func(id string) string { return id },
		func(page []string) error {
			for _, folder := range page {
				if phase.Err() != nil {
					return errPhaseOver
				}
				// A folder that keeps failing must not stop the next pass here.
				c.set(folder)
				if e := each(folder); e != nil {
					return e
				}
			}
			return nil
		})
}

// collectGarbage walks the garbage primary key. A row stays charged until its
// blob is deleted.
func (s *Server) collectGarbage(phase, ctx context.Context, d *deletePass) error {
	return sweep(phase, &s.cursors.garbage,
		func(after, until string) ([]string, error) {
			limit := s.Meta.garbageBatch()
			if _, postgres := s.Meta.(*PostgresMetaStore); !postgres {
				if _, ok := s.Blobs.(BlobBatchDeleteStore); ok {
					limit = min(limit, 64)
				}
			}
			return s.Meta.garbagePage(phase, after, until, limit)
		},
		func(id string) string { return id },
		func(page []string) error {
			for len(page) > 0 {
				if d.paused || phase.Err() != nil {
					return errPhaseOver
				}
				folder, blob, _ := strings.Cut(page[0], "/")
				if !validID(folder) || !validID(blob) {
					d.add(ErrInvalid)
					page = page[1:]
					continue
				}
				n := 1
				for n < len(page) {
					if next, blob, _ := strings.Cut(page[n], "/"); next != folder || !validID(blob) {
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
func (s *Server) collectGarbageBatch(phase, ctx context.Context, folder string, keys []string, d *deletePass) error {
	confirmed, e := s.Meta.unreferencedGarbage(phase, folder, keys)
	if e != nil {
		// A batch that keeps failing must not hold up the rest of the backlog.
		s.cursors.garbage.set(keys[len(keys)-1])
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
	for _, key := range keys {
		if d.paused || phase.Err() != nil {
			break
		}
		s.cursors.garbage.set(key)
		g, ok := confirmed[key]
		if !ok || s.garbageHeld(g) {
			continue
		}
		if useBatch {
			ids = append(ids, key[33:])
			continue
		}
		if d.remove(phase, func(c context.Context) error { return s.Blobs.Delete(c, folder, key[33:]) }) {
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
					if !d.remove(phase, func(c context.Context) error {
						_, e := bounded(c, s, func(c context.Context) (struct{}, error) { return struct{}{}, s.Blobs.Delete(c, t.folder, t.blob) })
						return e
					}) {
						continue
					}
					if collected[t.folder] == nil {
						collected[t.folder] = map[string]string{}
					}
					collected[t.folder][t.path] = t.blob
				}
			}
			for folder, blobs := range collected {
				paths := []string{}
				for pid := range blobs {
					paths = append(paths, pid)
				}
				e := s.settle(ctx, func(ctx context.Context) error {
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
				if e != nil && !serializationFailure(e) {
					d.add(e)
				}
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
		deleted, err := bounded(phase, s, func(ctx context.Context) ([]string, error) {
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
	return s.sweepDeletedFolders(phase, &s.cursors.removals, func(folder string) error {
		if d.paused {
			return errPhaseOver
		}
		// The packed snapshot is derived and uncharged. It goes before the
		// folder record, which is what keeps this cleanup scheduled.
		if !d.remove(phase, func(c context.Context) error { return s.deleteSnapshot(c, folder) }) {
			return nil
		}
		e := s.Meta.Transaction(maintenanceScope(phase, folder, []string{}, []string{}, []string{}), func(m *Metadata) error {
			f, ok := m.Folders[folder]
			if !ok || !f.Deleted {
				return nil
			}
			u := usage(m, folder)
			if u.Rows == 0 && u.GarbageRows == 0 && u.ReservedRows == 0 {
				delete(m.Folders, folder)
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
