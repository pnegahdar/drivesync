package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/zeebo/blake3"
)

type countReader struct {
	io.Reader
	n int64
}

func (r *countReader) Read(p []byte) (int, error) {
	n, e := r.Reader.Read(p)
	r.n += int64(n)
	return n, e
}
func storedContentError(e error, received, size int64) error {
	var truncated *incompleteContent
	if errors.As(e, &truncated) && received == size {
		return ErrIntegrity
	}
	return e
}

var errLocalObstacle = errors.New("local obstacle")

func isTransferError(e error) bool {
	var p *os.PathError
	return !errors.As(e, &p) && !errors.Is(e, errLocalObstacle) && !errors.Is(e, ErrBusy)
}

const (
	defaultUploads               = 8
	maxUploads                   = 256
	commitBatchLimit             = 256
	batchSealedLimit       int64 = 32 << 20
	maxInFlightSealedBytes int64 = batchSealedLimit * 2
)

// How long a ready batch waits on a slow transfer. Tests change them.
var (
	largeIdleFlushDelay = 20 * time.Millisecond
	smallIdleFlushDelay = 250 * time.Millisecond
)

type uploadStage uint8

const (
	uploadStageOK uploadStage = iota
	uploadStageReserve
	uploadStageOpen
	uploadStageTransfer
	uploadStageSealMeta
)

type poolJob[J any] struct {
	job   J
	cost  int64
	large bool
}

type poolResult[R any] struct {
	val     R
	release func()
}

// transferPool runs up to workers concurrent upload transfers while bounding
// in-flight sealed bytes to maxInFlightSealedBytes. At most one oversized
// transfer (> batchSealedLimit) runs at a time and occupies half the byte
// budget so smaller files continue on the remaining workers.
type transferPool[J, R any] struct {
	ctx     context.Context
	cancel  context.CancelFunc
	workers int
	fn      func(context.Context, J) R

	mu          sync.Mutex
	changed     chan struct{}
	queue       []poolJob[J]
	ready       []poolResult[R]
	spawned     int
	active      int
	usedBytes   int64
	largeActive bool
	stopped     bool
	dropped     bool
	wg          sync.WaitGroup
}

func newTransferPool[J, R any](parent context.Context, workers int, fn func(context.Context, J) R) *transferPool[J, R] {
	if workers <= 0 {
		workers = defaultUploads
	}
	if workers > maxUploads {
		workers = maxUploads
	}
	ctx, cancel := context.WithCancel(parent)
	return &transferPool[J, R]{
		ctx:     ctx,
		cancel:  cancel,
		workers: workers,
		fn:      fn,
		changed: make(chan struct{}),
	}
}

func (p *transferPool[J, R]) broadcastLocked() {
	close(p.changed)
	p.changed = make(chan struct{})
}

func (p *transferPool[J, R]) runnableIndexLocked() int {
	if p.active >= p.workers {
		return -1
	}
	for i, q := range p.queue {
		if q.large && p.largeActive {
			continue
		}
		if p.usedBytes+q.cost > maxInFlightSealedBytes {
			continue
		}
		return i
	}
	return -1
}

func (p *transferPool[J, R]) submit(job J, sealedBytes int64) {
	large := sealedBytes > batchSealedLimit
	cost := max(sealedBytes, 0)
	if large {
		cost = batchSealedLimit
	}
	p.mu.Lock()
	if p.stopped {
		p.mu.Unlock()
		return
	}
	p.queue = append(p.queue, poolJob[J]{job: job, cost: cost, large: large})
	idleWorkers := p.spawned - p.active
	if p.spawned < p.workers && idleWorkers < len(p.queue) {
		p.spawned++
		p.wg.Add(1)
		go p.worker()
	}
	p.broadcastLocked()
	p.mu.Unlock()
}

func (p *transferPool[J, R]) makeRelease(cost int64, large bool) func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			p.mu.Lock()
			p.usedBytes -= cost
			if large {
				p.largeActive = false
			}
			p.broadcastLocked()
			p.mu.Unlock()
		})
	}
}

func (p *transferPool[J, R]) worker() {
	defer p.wg.Done()
	for {
		job, rel, ok := p.take()
		if !ok {
			return
		}
		res := p.fn(p.ctx, job)
		p.mu.Lock()
		p.active--
		p.ready = append(p.ready, poolResult[R]{val: res, release: rel})
		p.broadcastLocked()
		p.mu.Unlock()
	}
}

func (p *transferPool[J, R]) take() (J, func(), bool) {
	var zero J
	for {
		p.mu.Lock()
		if p.stopped {
			p.mu.Unlock()
			return zero, nil, false
		}
		if p.ctx.Err() != nil {
			if len(p.queue) > 0 {
				p.dropped = true
			}
			p.stopped = true
			p.queue = nil
			p.broadcastLocked()
			p.mu.Unlock()
			return zero, nil, false
		}
		if idx := p.runnableIndexLocked(); idx >= 0 {
			q := p.queue[idx]
			p.queue = slices.Delete(p.queue, idx, idx+1)
			if len(p.queue) == 0 {
				p.queue = nil
			}
			p.active++
			p.usedBytes += q.cost
			if q.large {
				p.largeActive = true
			}
			p.mu.Unlock()
			return q.job, p.makeRelease(q.cost, q.large), true
		}
		wait := p.changed
		p.mu.Unlock()
		select {
		case <-wait:
		case <-p.ctx.Done():
			p.mu.Lock()
			if len(p.queue) > 0 {
				p.dropped = true
			}
			p.stopped = true
			p.queue = nil
			p.broadcastLocked()
			p.mu.Unlock()
			return zero, nil, false
		}
	}
}

func (p *transferPool[J, R]) inFlight() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.queue) + p.active + len(p.ready)
}

func (p *transferPool[J, R]) tryPopReady() (poolResult[R], bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.ready) == 0 {
		return poolResult[R]{}, false
	}
	r := p.ready[0]
	p.ready[0] = poolResult[R]{}
	p.ready = p.ready[1:]
	if len(p.ready) == 0 {
		p.ready = nil
	}
	return r, true
}

// waitNext returns the next completed result, signals flushNow when queued
// commits should flush instead of waiting on a slow in-flight transfer or
// approaching ticket expiry, or reports done once no queued or active work
// remains.
func (p *transferPool[J, R]) waitNext(noMoreInput, hasBatch bool, earliestExpiry time.Time, now func() time.Time) (res poolResult[R], got bool, flushNow bool, done bool) {
	for {
		p.mu.Lock()
		if len(p.ready) > 0 {
			r := p.ready[0]
			p.ready[0] = poolResult[R]{}
			p.ready = p.ready[1:]
			if len(p.ready) == 0 {
				p.ready = nil
			}
			p.mu.Unlock()
			return r, true, false, false
		}
		if noMoreInput && (len(p.queue) == 0 || p.stopped) && p.active == 0 {
			p.mu.Unlock()
			return poolResult[R]{}, false, false, true
		}
		if !noMoreInput && p.stopped && p.active == 0 {
			p.mu.Unlock()
			return poolResult[R]{}, false, false, true
		}
		var idleDelay time.Duration
		if hasBatch && p.active > 0 && p.runnableIndexLocked() < 0 {
			if p.largeActive {
				idleDelay = largeIdleFlushDelay
			} else if noMoreInput {
				idleDelay = smallIdleFlushDelay
			}
		}
		wait := p.changed
		stopped := p.stopped
		p.mu.Unlock()

		var timer *time.Timer
		var timerC <-chan time.Time
		if hasBatch {
			delay := idleDelay
			if !earliestExpiry.IsZero() {
				untilExp := earliestExpiry.Add(-time.Second).Sub(now())
				if untilExp <= 0 {
					return poolResult[R]{}, false, true, false
				}
				if delay == 0 || untilExp < delay {
					delay = untilExp
				}
			}
			if delay > 0 {
				timer = time.NewTimer(delay)
				timerC = timer.C
			}
		}

		// Once stopped, wait for active workers or a flush deadline.
		// The cancelled context would otherwise wake every iteration.
		var ctxDone <-chan struct{}
		if !stopped {
			ctxDone = p.ctx.Done()
		}
		select {
		case <-wait:
			if timer != nil {
				timer.Stop()
			}
		case <-timerC:
			return poolResult[R]{}, false, true, false
		case <-ctxDone:
			if timer != nil {
				timer.Stop()
			}
			p.mu.Lock()
			if len(p.queue) > 0 {
				p.dropped = true
			}
			p.stopped = true
			p.queue = nil
			p.broadcastLocked()
			p.mu.Unlock()
		}
	}
}

func (p *transferPool[J, R]) droppedJobs() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.dropped
}

func (p *transferPool[J, R]) close() []poolResult[R] {
	p.mu.Lock()
	p.stopped = true
	p.queue = nil
	p.broadcastLocked()
	p.mu.Unlock()
	p.cancel()
	p.wg.Wait()
	p.mu.Lock()
	left := p.ready
	p.ready = nil
	p.mu.Unlock()
	for _, r := range left {
		if r.release != nil {
			r.release()
		}
	}
	return left
}

// uploadCommitter batches completed transfers on the single state-owning
// goroutine and flushes at commitBatchLimit mutations, batchSealedLimit bytes,
// or within one second of the earliest ticket's expiry.
type uploadCommitter[T any] struct {
	limit   int
	now     func() time.Time
	commit  func([]T) error
	items   []T
	rels    []func()
	count   int
	bytes   int64
	expires time.Time
}

func newUploadCommitter[T any](limit int, now func() time.Time, commit func([]T) error) *uploadCommitter[T] {
	if limit <= 0 || limit > commitBatchLimit {
		limit = commitBatchLimit
	}
	if now == nil {
		now = time.Now
	}
	return &uploadCommitter[T]{limit: limit, now: now, commit: commit}
}

func (c *uploadCommitter[T]) hasPending() bool          { return len(c.items) > 0 }
func (c *uploadCommitter[T]) earliestExpiry() time.Time { return c.expires }

func (c *uploadCommitter[T]) add(item T, mutations int, sealedSize int64, expires time.Time, release func()) error {
	if len(c.items) > 0 && (c.count+mutations > c.limit || sealedSize > batchSealedLimit-c.bytes || c.now().Add(time.Second).After(c.expires)) {
		if err := c.flush(); err != nil {
			if release != nil {
				release()
			}
			return err
		}
	}
	if len(c.items) == 0 || (!expires.IsZero() && (c.expires.IsZero() || expires.Before(c.expires))) {
		c.expires = expires
	}
	c.items = append(c.items, item)
	if release != nil {
		c.rels = append(c.rels, release)
	}
	c.count += mutations
	c.bytes += sealedSize
	if c.count >= c.limit || c.bytes >= batchSealedLimit {
		return c.flush()
	}
	return nil
}

func (c *uploadCommitter[T]) flush() error {
	if len(c.items) == 0 {
		return nil
	}
	items := c.items
	rels := c.rels
	c.items = nil
	c.rels = nil
	c.count = 0
	c.bytes = 0
	c.expires = time.Time{}
	err := c.commit(items)
	for _, rel := range rels {
		rel()
	}
	return err
}

func (c *uploadCommitter[T]) drain() []T {
	items := c.items
	rels := c.rels
	c.items = nil
	c.rels = nil
	c.count = 0
	c.bytes = 0
	c.expires = time.Time{}
	for _, rel := range rels {
		rel()
	}
	return items
}

type replicaUploadJob struct {
	p            string
	v            LocalFile
	pid          string
	base         uint64
	metadata     FileMetadata
	request      UploadRequest
	renameDelete []Mutation
}

type replicaUploadResult struct {
	job        replicaUploadJob
	ticket     Ticket
	hasTicket  bool
	sealedMeta []byte
	stage      uploadStage
	err        error
}

type replicaBatchItem struct {
	path         string
	file         LocalFile
	ticket       Ticket
	mutation     Mutation
	renameDelete []Mutation
}

// transferUpload executes one path's reservation, local handle check, sealed
// upload, hash check, and metadata sealing without touching replica index or
// rejection state.
func (r *Replica) transferUpload(workCtx, reserveCtx context.Context, job replicaUploadJob) replicaUploadResult {
	if e := workCtx.Err(); e != nil {
		return replicaUploadResult{job: job, stage: uploadStageReserve, err: e}
	}
	t, reused := r.takePending(reserveCtx, job.p, job.request, job.v.Hash)
	var e error
	if !reused {
		t, e = r.client.Reserve(reserveCtx, r.folder, job.request)
	}
	if e != nil {
		return replicaUploadResult{job: job, stage: uploadStageReserve, err: e}
	}
	if e = workCtx.Err(); e != nil {
		return replicaUploadResult{job: job, ticket: t, hasTicket: true, stage: uploadStageTransfer, err: e}
	}
	var src io.ReadCloser = io.NopCloser(strings.NewReader(""))
	if !job.v.Directory {
		if e = r.safe(job.v.Local); e == nil {
			var before os.FileInfo
			before, e = r.root.Lstat(job.v.Local)
			if e == nil && !before.Mode().IsRegular() {
				e = fmt.Errorf("unsupported local entry: %s", job.v.Local)
			}
			if e == nil {
				var file *os.File
				file, e = openLocal(r.root, job.v.Local)
				if e == nil {
					var opened os.FileInfo
					opened, e = file.Stat()
					if e == nil && (!os.SameFile(before, opened) || opened.Size() < job.v.Size) {
						e = ErrBusy
					}
					if e != nil {
						file.Close()
					} else {
						src = file
					}
				}
			}
		}
	}
	if e != nil {
		src.Close()
		return replicaUploadResult{job: job, ticket: t, hasTicket: true, stage: uploadStageOpen, err: e}
	}
	h := blake3.New()
	plain := io.TeeReader(io.LimitReader(&contextReader{workCtx, src}, job.v.Size), h)
	sr := newSealReader(plain, r.crypto.key, r.folder, t.BlobID, job.pid)
	e = r.client.Upload(workCtx, r.folder, t, sr)
	se := sr.finish()
	src.Close()
	if e == nil || (se != nil && (workCtx.Err() != nil || !isTransferError(se))) {
		e = se
	}
	if e == nil && !job.v.Directory && !equalDigest(h.Sum(nil), job.v.Hash) {
		e = ErrBusy
	}
	if e != nil {
		return replicaUploadResult{job: job, ticket: t, hasTicket: true, stage: uploadStageTransfer, err: e}
	}
	meta := job.metadata
	meta.BlobID = t.BlobID
	sealed, e := r.crypto.sealMetadata(job.pid, meta)
	if e != nil {
		return replicaUploadResult{job: job, ticket: t, hasTicket: true, stage: uploadStageSealMeta, err: e}
	}
	return replicaUploadResult{job: job, ticket: t, hasTicket: true, sealedMeta: sealed, stage: uploadStageOK}
}

func (r *Replica) runUploads(ctx context.Context, jobs []replicaUploadJob, committer *uploadCommitter[replicaBatchItem], handle func(replicaUploadResult, func()) error, record func(error)) error {
	if len(jobs) == 1 {
		if err := handle(r.transferUpload(ctx, ctx, jobs[0]), nil); err != nil {
			return err
		}
		return committer.flush()
	}
	pool := newTransferPool(ctx, r.opts.Uploads, func(workCtx context.Context, job replicaUploadJob) replicaUploadResult {
		return r.transferUpload(workCtx, ctx, job)
	})
	defer func() {
		for _, left := range pool.close() {
			if left.val.hasTicket {
				_ = r.client.CancelUpload(context.WithoutCancel(ctx), r.folder, left.val.ticket.ID)
			}
		}
		for _, item := range committer.drain() {
			_ = r.client.CancelUpload(context.WithoutCancel(ctx), r.folder, item.ticket.ID)
		}
	}()
	for _, job := range jobs {
		pool.submit(job, job.request.SealedSize)
	}
	for {
		res, got, flushNow, done := pool.waitNext(true, committer.hasPending(), committer.earliestExpiry(), time.Now)
		if done {
			break
		}
		if flushNow {
			if err := committer.flush(); err != nil {
				return err
			}
			continue
		}
		if got {
			if err := handle(res.val, res.release); err != nil {
				return err
			}
		}
	}
	if pool.droppedJobs() {
		record(ctx.Err())
	}
	return committer.flush()
}
