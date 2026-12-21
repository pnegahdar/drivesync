package engine

import (
	"context"
	"encoding/hex"
	"errors"
	"io"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/zeebo/blake3"
)

// ImportEntry is one path ImportFolder writes. Open is nil for a directory and
// is called once per attempt; its stream must yield exactly Size bytes.
type ImportEntry struct {
	Path      string
	Directory bool
	Size      int64
	Open      func(context.Context) (io.ReadCloser, error)
}

// ImportOutcome is a path's final state: imported, already, or rejected.
type ImportOutcome struct {
	State  string
	Reason string
}

const (
	ImportImported = "imported"
	ImportAlready  = "already"
	ImportRejected = "rejected"

	importReasonName      = "its name can't be stored in a drive"
	importReasonUnderFile = "a file is where its folder would be"
	importReasonOccupied  = "something else is already at its path"
	importReasonDifferent = "a different file was already there; it was left alone"
	importReasonBytes     = "its bytes don't match the export"
	importReasonOpen      = "it couldn't be read"
	importReasonBusy      = "another upload holds its path"
	importReasonFileLimit = "over the drive's file size limit"
	importReasonAppeared  = "a different file appeared at its path"
	importReasonExpiring  = "its upload kept expiring"

	importBatch     = commitBatchLimit
	importMaxQueued = 2 * importBatch
)

// ImportBusyWait is how long ImportFolder waits once for another session's
// ticket on a path to expire: the default ReservationTTL.
var ImportBusyWait = 5 * time.Minute

// importSleep and importNow are the clock seams tests replace.
var (
	importSleep = sleepFor
	importNow   = time.Now
)

func sleepFor(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// errImportSource marks a failure of the caller's stream, never the authority's.
var errImportSource = errors.New("import source changed")

type importRow struct {
	version uint64
	deleted bool
	blob    string
	path    string
	dir     bool
	size    int64
	hash    string
}

type importPending struct {
	entry    ImportEntry
	pid      string
	base     uint64
	ticket   Ticket
	mutation Mutation
	expired  bool // reserved again once after ErrExpired
}

type importJob struct {
	entry   ImportEntry
	pid     string
	base    uint64
	tries   int
	request UploadRequest
}

type importTransferResult struct {
	job       importJob
	ticket    Ticket
	hasTicket bool
	mutation  Mutation
	stage     uploadStage
	err       error
}

type importer struct {
	c       Client
	pages   exportPageReader
	id      string
	crypto  folderCrypto
	session string
	result  func(string, ImportOutcome) error

	rows      map[string]importRow // PathID → row
	liveFiles map[string]bool
	liveDirs  map[string]bool
	planFiles map[string]bool
	planDirs  map[string]bool

	// held is every ticket reserved and not yet committed or in doubt, by
	// ID: what the import retires when it returns, whatever stopped it.
	held map[string]Ticket
}

// ImportFolder writes entries into an existing folder without a replica. It
// keeps exact paths, never overwrites a live row, and adopts a path whose live
// row already holds the same bytes. session is 32 hex and the same on every
// retry of one import, so a lost Reserve is recoverable. result is called once
// per path after its outcome is final; its error stops the import.
func ImportFolder(ctx context.Context, c Client, id string, key FolderKey, session string,
	next func(context.Context) (ImportEntry, bool, error), result func(string, ImportOutcome) error) (err error) {
	if key == (FolderKey{}) {
		return ErrKey
	}
	if b, e := hex.DecodeString(session); e != nil || len(b) != 16 || strings.ToLower(session) != session {
		return ErrInvalid
	}
	if next == nil || result == nil {
		return ErrInvalid
	}
	pages, ok := c.(exportPageReader)
	if !ok {
		return ErrInvalid
	}
	folder, err := c.GetFolder(ctx, id)
	if err != nil {
		return err
	}
	if err = CheckKey(key, folder.KeyCheck); err != nil {
		return err
	}
	im := &importer{c: c, pages: pages, id: id, crypto: newFolderCrypto(key, id), session: session, result: result,
		planFiles: map[string]bool{}, planDirs: map[string]bool{}, held: map[string]Ticket{}}
	defer func() {
		// Retire every ticket that can't have landed. An in-doubt batch is left
		// for the next call's index, which adopts what committed by BlobID.
		for _, ticket := range slices.Sorted(maps.Keys(im.held)) {
			_ = c.CancelUpload(context.WithoutCancel(ctx), id, ticket)
		}
		if err == nil {
			err = ctx.Err()
		}
	}()
	if err = im.index(ctx); err != nil {
		return err
	}
	pool := newTransferPool(ctx, defaultUploads, func(workCtx context.Context, job importJob) importTransferResult {
		return im.transfer(workCtx, ctx, job)
	})
	committer := newUploadCommitter(importBatch, importNow, func(batch []*importPending) error {
		return im.commit(ctx, batch)
	})
	defer func() {
		for _, left := range pool.close() {
			if left.val.hasTicket {
				im.held[left.val.ticket.ID] = left.val.ticket
			}
		}
		committer.drain()
	}()
	eof := false
	for !eof {
		for {
			res, ok := pool.tryPopReady()
			if !ok {
				break
			}
			if err = im.handleTransfer(ctx, pool, committer, res.val, res.release); err != nil {
				return err
			}
		}
		if pool.inFlight() >= importMaxQueued {
			res, got, flushNow, _ := pool.waitNext(false, committer.hasPending(), committer.earliestExpiry(), importNow)
			if flushNow {
				if err = committer.flush(); err != nil {
					return err
				}
				continue
			}
			if got {
				if err = im.handleTransfer(ctx, pool, committer, res.val, res.release); err != nil {
					return err
				}
			}
			if err = ctx.Err(); err != nil {
				return err
			}
			continue
		}
		if err = ctx.Err(); err != nil {
			return err
		}
		entry, more, e := next(ctx)
		if e != nil {
			return e
		}
		if !more {
			eof = true
			break
		}
		if err = im.plan(ctx, pool, entry, 0); err != nil {
			return err
		}
	}
	for {
		res, got, flushNow, done := pool.waitNext(true, committer.hasPending(), committer.earliestExpiry(), importNow)
		if done {
			break
		}
		if flushNow {
			if err = committer.flush(); err != nil {
				return err
			}
			continue
		}
		if got {
			if err = im.handleTransfer(ctx, pool, committer, res.val, res.release); err != nil {
				return err
			}
		}
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	return committer.flush()
}

// index reads the pinned current tree: every row's version and blob, and the
// sealed path, type, size, and hash of each live row.
func (im *importer) index(ctx context.Context) error {
	folder, err := im.c.GetFolder(ctx, im.id)
	if err != nil {
		return err
	}
	if err = CheckKey(im.crypto.key, folder.KeyCheck); err != nil {
		return err
	}
	rows := map[string]importRow{}
	files, dirs := map[string]bool{}, map[string]bool{}
	for page := ""; ; {
		delta, err := im.pages.exportPage(ctx, im.id, folder.Version, page)
		if err != nil {
			return err
		}
		if !delta.Full || delta.Version != folder.Version {
			return ErrConflict
		}
		for _, row := range delta.Rows {
			if row.Version > folder.Version {
				return ErrConflict
			}
			r := importRow{version: row.Version, deleted: row.Deleted, blob: row.BlobID}
			if !row.Deleted {
				meta, err := im.crypto.openMetadata(row)
				if err != nil {
					return ErrIntegrity
				}
				r.path, r.dir, r.size, r.hash = meta.Path, meta.Directory, meta.Size, meta.Hash
				if r.dir {
					dirs[r.path] = true
				} else {
					files[r.path] = true
				}
			}
			rows[row.PathID] = r
		}
		if delta.Next == "" {
			break
		}
		if delta.Next == page {
			return ErrInvalid
		}
		page = delta.Next
	}
	im.rows, im.liveFiles, im.liveDirs = rows, files, dirs
	return nil
}

func (im *importer) reject(path, reason string) error {
	return im.result(path, ImportOutcome{State: ImportRejected, Reason: reason})
}

// plan validates one entry, checks live/planned collisions and adoption, and
// submits entries that need writing to the transfer pool. tries counts
// re-plans after a reservation conflict.
func (im *importer) plan(ctx context.Context, pool *transferPool[importJob, importTransferResult], e ImportEntry, tries int) error {
	p := e.Path
	if n, err := NormalizePath(p); err != nil || n != p {
		return im.reject(p, importReasonName)
	}
	if e.Size < 0 || (e.Directory && (e.Size != 0 || e.Open != nil)) || (!e.Directory && e.Open == nil) {
		return ErrInvalid
	}
	for i := strings.IndexByte(p, '/'); i >= 0; i = nextSlash(p, i) {
		if a := p[:i]; im.liveFiles[a] || im.planFiles[a] {
			return im.reject(p, importReasonUnderFile)
		}
	}
	if e.Directory && (im.liveFiles[p] || im.planFiles[p]) || !e.Directory && (im.liveDirs[p] || im.planDirs[p]) {
		return im.reject(p, importReasonOccupied)
	}
	pid, err := im.crypto.pathID(p)
	if err != nil {
		return im.reject(p, importReasonName)
	}
	if e.Directory && im.planDirs[p] || !e.Directory && im.planFiles[p] {
		return im.reject(p, importReasonOccupied) // the same path twice in one import
	}
	row, known := im.rows[pid]
	if known && !row.deleted {
		if row.dir {
			return im.result(p, ImportOutcome{State: ImportAlready})
		}
		if row.size != e.Size {
			return im.reject(p, importReasonDifferent)
		}
		hash, err := im.hashSource(ctx, e)
		if err != nil {
			if ce := ctx.Err(); ce != nil {
				return ce
			}
			return im.reject(p, reasonOf(err))
		}
		if hash != row.hash {
			return im.reject(p, importReasonDifferent)
		}
		return im.result(p, ImportOutcome{State: ImportAlready})
	}
	var base uint64
	if known {
		base = row.version
	}
	metadataBytes, err := sealedMetadataSize(FileMetadata{Path: e.Path, BlobID: strings.Repeat("0", 32), Size: e.Size, Mode: e.mode(), Directory: e.Directory, Hash: placeholderHash(e)})
	if err != nil {
		return im.reject(e.Path, importReasonName)
	}
	if e.Directory {
		im.planDirs[e.Path] = true
	} else {
		im.planFiles[e.Path] = true
	}
	sealedSize := SealedSize(e.Size)
	request := UploadRequest{SessionID: im.session, PathID: pid, BaseVersion: base, SealedSize: sealedSize, MetadataBytes: metadataBytes}
	pool.submit(importJob{entry: e, pid: pid, base: base, tries: tries, request: request}, sealedSize)
	return nil
}

// mode is the entry's stored mode: an import carries none, so files are
// 0644 and directories 0755.
func (e ImportEntry) mode() uint32 {
	if e.Directory {
		return 0755
	}
	return 0644
}

func nextSlash(p string, i int) int {
	j := strings.IndexByte(p[i+1:], '/')
	if j < 0 {
		return -1
	}
	return i + 1 + j
}

func reasonOf(err error) string {
	if errors.Is(err, errImportSource) {
		return importReasonBytes
	}
	return importReasonOpen
}

// hashSource streams an entry to EOF through BLAKE3, with the same final-read
// check an upload makes.
func (im *importer) hashSource(ctx context.Context, e ImportEntry) (string, error) {
	src, err := e.Open(ctx)
	if err != nil {
		return "", err
	}
	defer src.Close()
	h := blake3.New()
	if _, err = io.Copy(h, &exactSource{ctx: ctx, r: src, left: e.Size}); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// exactSource yields exactly left bytes, then requires one more Read to answer
// (0, io.EOF). A short or long stream, or an error from the stream itself, is
// errImportSource.
type exactSource struct {
	ctx  context.Context
	r    io.Reader
	left int64
	done bool
}

func (s *exactSource) Read(p []byte) (int, error) {
	if e := s.ctx.Err(); e != nil {
		return 0, e
	}
	if s.done {
		return 0, io.EOF
	}
	if s.left == 0 {
		var one [1]byte
		n, e := s.r.Read(one[:])
		for n == 0 && e == nil {
			n, e = s.r.Read(one[:])
		}
		if n > 0 || e != io.EOF {
			return 0, sourceError(s.ctx, e)
		}
		s.done = true
		return 0, io.EOF
	}
	if int64(len(p)) > s.left {
		p = p[:s.left]
	}
	n, e := s.r.Read(p)
	s.left -= int64(n)
	if e == io.EOF {
		if s.left > 0 {
			return n, errImportSource
		}
		e = nil
		s.done = true // the stream ended with its last byte; that is its final read
		if n == 0 {
			return 0, io.EOF
		}
	}
	if e != nil {
		return n, sourceError(s.ctx, e)
	}
	return n, nil
}

func sourceError(ctx context.Context, e error) error {
	if ce := ctx.Err(); ce != nil {
		return ce
	}
	if e == nil {
		return errImportSource
	}
	return errors.Join(errImportSource, e)
}

// transfer runs inside a pool worker: it reserves (waiting once on ErrBusy),
// streams sealed content through NewSealReader, and seals metadata without
// touching importer maps or reporting outcomes.
func (im *importer) transfer(workCtx, reserveCtx context.Context, job importJob) importTransferResult {
	if err := workCtx.Err(); err != nil {
		return importTransferResult{job: job, stage: uploadStageReserve, err: err}
	}
	t, err := im.c.Reserve(reserveCtx, im.id, job.request)
	if errors.Is(err, ErrBusy) {
		if se := importSleep(workCtx, ImportBusyWait); se != nil {
			return importTransferResult{job: job, stage: uploadStageReserve, err: se}
		}
		t, err = im.c.Reserve(reserveCtx, im.id, job.request)
	}
	if err != nil {
		return importTransferResult{job: job, stage: uploadStageReserve, err: err}
	}
	if err = workCtx.Err(); err != nil {
		return importTransferResult{job: job, ticket: t, hasTicket: true, stage: uploadStageTransfer, err: err}
	}
	e := job.entry
	hash, err := im.uploadTicket(workCtx, e, job.pid, t)
	if err != nil {
		return importTransferResult{job: job, ticket: t, hasTicket: true, stage: uploadStageTransfer, err: err}
	}
	sealed, err := im.crypto.sealMetadata(job.pid, FileMetadata{Path: e.Path, BlobID: t.BlobID, Size: e.Size, Mode: e.mode(), Directory: e.Directory, Hash: hash})
	if err != nil {
		return importTransferResult{job: job, ticket: t, hasTicket: true, stage: uploadStageSealMeta, err: err}
	}
	mut := Mutation{PathID: job.pid, BaseVersion: job.base, TicketID: t.ID, Metadata: sealed}
	return importTransferResult{job: job, ticket: t, hasTicket: true, mutation: mut, stage: uploadStageOK}
}

func (im *importer) handleTransfer(ctx context.Context, pool *transferPool[importJob, importTransferResult], committer *uploadCommitter[*importPending], res importTransferResult, release func()) error {
	if res.hasTicket {
		im.held[res.ticket.ID] = res.ticket
	}
	e := res.job.entry
	switch res.stage {
	case uploadStageReserve:
		if release != nil {
			release()
		}
		if errors.Is(res.err, ErrBusy) {
			im.forgetEntry(e)
			return im.reject(e.Path, importReasonBusy)
		}
		var limit *LimitError
		switch {
		case errors.As(res.err, &limit) && limit.Limit == "file bytes":
			im.forgetEntry(e)
			return im.reject(e.Path, importReasonFileLimit)
		case errors.Is(res.err, ErrConflict) && !errors.As(res.err, &limit):
			// An intervening create: read the tree again and plan the entry anew.
			im.forgetEntry(e)
			if res.job.tries >= 2 {
				return im.reject(e.Path, importReasonAppeared)
			}
			if err := im.index(ctx); err != nil {
				return err
			}
			return im.plan(ctx, pool, e, res.job.tries+1)
		}
		im.forgetEntry(e)
		return res.err
	case uploadStageTransfer:
		if release != nil {
			release()
		}
		if ce := ctx.Err(); ce != nil {
			return ce
		}
		if errors.Is(res.err, errImportSource) || errors.Is(res.err, errImportOpen) {
			if ce := im.c.CancelUpload(context.WithoutCancel(ctx), im.id, res.ticket.ID); ce == nil || errors.Is(ce, ErrDenied) {
				delete(im.held, res.ticket.ID)
			}
			im.forgetEntry(e)
			return im.reject(e.Path, reasonOf(res.err))
		}
		return res.err
	case uploadStageSealMeta:
		if release != nil {
			release()
		}
		return res.err
	default:
		pending := &importPending{
			entry:    e,
			pid:      res.job.pid,
			base:     res.job.base,
			ticket:   res.ticket,
			mutation: res.mutation,
		}
		return committer.add(pending, 1, res.ticket.SealedSize, res.ticket.Expires, release)
	}
}

var errImportOpen = errors.New("import source unreadable")

func placeholderHash(e ImportEntry) string {
	if e.Directory {
		return "directory"
	}
	return strings.Repeat("0", 64)
}

// uploadTicket streams the entry's sealed content to t and returns the
// plaintext BLAKE3, or "directory".
func (im *importer) uploadTicket(ctx context.Context, e ImportEntry, pid string, t Ticket) (string, error) {
	var src io.ReadCloser = io.NopCloser(strings.NewReader(""))
	if !e.Directory {
		s, err := e.Open(ctx)
		if err != nil {
			if ce := ctx.Err(); ce != nil {
				return "", ce
			}
			return "", errors.Join(errImportOpen, err)
		}
		src = s
	}
	h := blake3.New()
	exact := &exactSource{ctx: ctx, r: src, left: e.Size}
	sr := newSealReader(io.TeeReader(exact, h), im.crypto.key, im.id, t.BlobID, pid)
	err := im.c.Upload(ctx, im.id, t, sr)
	se := sr.finish()
	_ = src.Close()
	if se != nil && (errors.Is(se, errImportSource) || ctx.Err() != nil) {
		return "", se
	}
	if err != nil {
		// A retried request answers ErrInvalid once the first copy was stored.
		if !(errors.Is(err, ErrInvalid) && se == nil && exact.done) {
			return "", err
		}
	}
	if se != nil {
		return "", se
	}
	if !exact.done {
		return "", errImportSource
	}
	if e.Directory {
		return "directory", nil
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func (im *importer) commit(ctx context.Context, batch []*importPending) error {
	for len(batch) > 0 {
		muts := make([]Mutation, len(batch))
		for i, p := range batch {
			muts[i] = p.mutation
		}
		_, err := commitPatiently(ctx, im.c, im.id, muts)
		if err == nil {
			for _, p := range batch {
				im.landed(p)
			}
			for _, p := range batch {
				if e := im.result(p.entry.Path, ImportOutcome{State: ImportImported}); e != nil {
					return e
				}
			}
			return nil
		}
		var conflict *ConflictError
		var limit *LimitError
		switch {
		case errors.As(err, &conflict):
			// Read each conflicting path: our BlobID there means it landed.
			if e := im.index(ctx); e != nil {
				return e
			}
			lost := map[string]bool{}
			for _, pid := range conflict.Paths {
				lost[pid] = true
			}
			rest := batch[:0:0]
			for _, p := range batch {
				if !lost[p.pid] {
					rest = append(rest, p)
					continue
				}
				if row, ok := im.rows[p.pid]; ok && !row.deleted && row.blob == p.ticket.BlobID {
					im.landed(p)
					if e := im.result(p.entry.Path, ImportOutcome{State: ImportImported}); e != nil {
						return e
					}
					continue
				}
				// A ticket whose cancel didn't go through stays for cleanup.
				if e := im.c.CancelUpload(context.WithoutCancel(ctx), im.id, p.ticket.ID); e == nil || errors.Is(e, ErrDenied) {
					delete(im.held, p.ticket.ID)
				}
				im.forget(p)
				if e := im.reject(p.entry.Path, importReasonAppeared); e != nil {
					return e
				}
			}
			batch = rest
		case errors.Is(err, ErrExpired):
			again := batch[:0:0]
			for _, p := range batch {
				if p.expired {
					im.forget(p)
					if e := im.reject(p.entry.Path, importReasonExpiring); e != nil {
						return e
					}
					continue
				}
				again = append(again, p)
			}
			for _, p := range again {
				p.expired = true
				im.forget(p)
				pending := &importPending{entry: p.entry, pid: p.pid, base: p.base, expired: true}
				if e := im.rewrite(ctx, pending); e != nil {
					return e
				}
			}
			return nil
		case (errors.As(err, &limit) || errors.Is(err, ErrQuota)) && len(batch) > 1:
			for _, p := range batch {
				if e := im.commit(ctx, []*importPending{p}); e != nil {
					return e
				}
			}
			return nil
		case errors.As(err, &limit) && limit.Limit == "file bytes":
			p := batch[0]
			im.forget(p)
			return im.reject(p.entry.Path, importReasonFileLimit)
		case errors.As(err, &limit) || errors.Is(err, ErrQuota):
			return err
		case commitRefused(err):
			// The server answered and rolled the batch back: its tickets stay
			// for cleanup to cancel.
			return err
		default:
			// A lost or unreadable answer leaves the batch in doubt: never cancel it.
			for _, p := range batch {
				delete(im.held, p.ticket.ID)
			}
			return err
		}
	}
	return nil
}

// commitRefused says the server answered a commit with its verdict, after
// which nothing of it is committed. A store's own error, a cancelled context
// or a reply that never came, or came unreadable, may have committed.
func commitRefused(err error) bool {
	for _, verdict := range []error{ErrDenied, ErrInvalid, ErrIntegrity, ErrKey, ErrBusy, ErrConflict, ErrWaitLimit} {
		if errors.Is(err, verdict) {
			return true
		}
	}
	return false
}

// rewrite reserves and uploads an expired entry again, keeping it marked so a
// second expiry rejects it, and commits it alone.
func (im *importer) rewrite(ctx context.Context, p *importPending) error {
	e := p.entry
	metadataBytes, err := sealedMetadataSize(FileMetadata{Path: e.Path, BlobID: strings.Repeat("0", 32), Size: e.Size, Mode: e.mode(), Directory: e.Directory, Hash: placeholderHash(e)})
	if err != nil {
		return err
	}
	t, err := im.c.Reserve(ctx, im.id, UploadRequest{SessionID: im.session, PathID: p.pid, BaseVersion: p.base, SealedSize: SealedSize(e.Size), MetadataBytes: metadataBytes})
	if err != nil {
		return err
	}
	p.ticket = t
	im.held[t.ID] = t
	hash, err := im.uploadTicket(ctx, e, p.pid, t)
	if err != nil {
		if errors.Is(err, errImportSource) || errors.Is(err, errImportOpen) {
			return im.reject(e.Path, reasonOf(err))
		}
		return err
	}
	sealed, err := im.crypto.sealMetadata(p.pid, FileMetadata{Path: e.Path, BlobID: t.BlobID, Size: e.Size, Mode: e.mode(), Directory: e.Directory, Hash: hash})
	if err != nil {
		return err
	}
	p.mutation = Mutation{PathID: p.pid, BaseVersion: p.base, TicketID: t.ID, Metadata: sealed}
	if e.Directory {
		im.planDirs[e.Path] = true
	} else {
		im.planFiles[e.Path] = true
	}
	return im.commit(ctx, []*importPending{p})
}

// landed records a committed path in the index so later entries see it.
func (im *importer) landed(p *importPending) {
	delete(im.held, p.ticket.ID)
	e := p.entry
	im.rows[p.pid] = importRow{path: e.Path, dir: e.Directory, size: e.Size, blob: p.ticket.BlobID}
	if e.Directory {
		im.liveDirs[e.Path] = true
	} else {
		im.liveFiles[e.Path] = true
	}
}

// forgetEntry drops an entry's path from the planned sets.
func (im *importer) forgetEntry(e ImportEntry) {
	delete(im.planDirs, e.Path)
	delete(im.planFiles, e.Path)
}

// forget drops a path that won't land from the planned sets.
func (im *importer) forget(p *importPending) {
	im.forgetEntry(p.entry)
}
