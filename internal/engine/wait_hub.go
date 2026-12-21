package engine

import (
	"context"
	"errors"
	"sync"
	"time"
)

const (
	waitGather    = 20 * time.Millisecond
	waitGatherMax = 200 * time.Millisecond
	waitLegacyTTL = 10 * time.Minute
)

var errLegacyWait = errors.New("drivesync: use single-folder wait")

type waitResult struct {
	version uint64
	err     error
}

type httpWait struct {
	after  uint64
	result chan waitResult
}

type waitFlight struct {
	cancel  context.CancelFunc
	folders map[string][]*httpWait
}

type waitHub struct {
	mu          sync.Mutex
	wake        chan struct{}
	waiters     map[string]map[*httpWait]struct{}
	flights     map[string]*waitFlight
	legacy      time.Time
	multiplexed bool
	gather      time.Duration // zero selects the normal gather window
}

func (c *HTTPClient) Wait(ctx context.Context, id string, after uint64) (uint64, error) {
	if !validID(id) {
		return 0, ErrDenied
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	h := &c.waits
	h.mu.Lock()
	if time.Now().Before(h.legacy) {
		h.mu.Unlock()
		return c.waitSingle(ctx, id, after)
	}
	if h.wake == nil {
		h.wake = make(chan struct{}, 1)
		h.waiters = make(map[string]map[*httpWait]struct{})
		h.flights = make(map[string]*waitFlight)
		go h.run(c)
	}
	w := &httpWait{after: after, result: make(chan waitResult, 1)}
	if h.waiters[id] == nil {
		h.waiters[id] = make(map[*httpWait]struct{})
	}
	h.waiters[id][w] = struct{}{}
	h.signal()
	h.mu.Unlock()
	select {
	case result := <-w.result:
		if result.err == errLegacyWait {
			return c.waitSingle(ctx, id, after)
		}
		return result.version, result.err
	case <-ctx.Done():
		h.mu.Lock()
		h.remove(id, w)
		h.signal()
		h.mu.Unlock()
		return 0, ctx.Err()
	}
}

func (h *waitHub) signal() {
	select {
	case h.wake <- struct{}{}:
	default:
	}
}

func (h *waitHub) remove(id string, w *httpWait) {
	delete(h.waiters[id], w)
	if len(h.waiters[id]) == 0 {
		delete(h.waiters, id)
	}
}

func (h *waitHub) run(c *HTTPClient) {
	for {
		h.mu.Lock()
		if len(h.waiters) == 0 {
			h.cancelFlights()
			h.wake = nil
			h.mu.Unlock()
			return
		}
		wake := h.wake
		pending := false
		for id := range h.waiters {
			if h.flights[id] == nil {
				pending = true
				break
			}
		}
		h.mu.Unlock()
		if !pending {
			<-wake
			continue
		}
		gatherWaiters(wake, h.gather)
		h.mu.Lock()
		h.dispatch(c)
		h.mu.Unlock()
	}
}

func gatherWaiters(wake <-chan struct{}, delay time.Duration) {
	if delay < 0 {
		return
	}
	if delay == 0 {
		delay = waitGather
	}
	limit := time.Now().Add(waitGatherMax)
	timer := time.NewTimer(delay)
	defer timer.Stop()
	for {
		select {
		case <-timer.C:
			return
		case <-wake:
			remaining := time.Until(limit)
			if remaining <= 0 {
				return
			}
			timer.Reset(min(delay, remaining))
		}
	}
}

func (h *waitHub) cancelFlights() {
	for id, flight := range h.flights {
		flight.cancel()
		delete(h.flights, id)
	}
}

func (h *waitHub) dispatch(c *HTTPClient) {
	var waits []FolderWait
	var flight *waitFlight
	var ctx context.Context
	for id, waiters := range h.waiters {
		if h.flights[id] != nil {
			continue
		}
		if len(waits) == 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithCancel(context.Background())
			flight = &waitFlight{cancel: cancel, folders: make(map[string][]*httpWait)}
			waits = make([]FolderWait, 0, min(maxWaitFolders, len(h.waiters)))
		}
		after := ^uint64(0)
		for w := range waiters {
			after = min(after, w.after)
			flight.folders[id] = append(flight.folders[id], w)
		}
		waits = append(waits, FolderWait{Folder: id, After: after})
		h.flights[id] = flight
		if len(waits) == maxWaitFolders {
			go h.poll(c, ctx, flight, waits)
			waits = nil
		}
	}
	if len(waits) > 0 {
		go h.poll(c, ctx, flight, waits)
	}
}

func (h *waitHub) poll(c *HTTPClient, ctx context.Context, flight *waitFlight, waits []FolderWait) {
	defer flight.cancel()
	out, err := c.rpc(ctx, WireRequest{Op: "wait_many", Waits: waits})
	h.mu.Lock()
	defer h.mu.Unlock()
	if err == nil {
		h.multiplexed = true
	}
	if h.flights[waits[0].Folder] != flight {
		return
	}
	if errors.Is(err, ErrInvalid) || !h.multiplexed && errors.Is(err, ErrDenied) {
		h.legacy = time.Now().Add(waitLegacyTTL)
		h.cancelFlights()
		for id, waiters := range h.waiters {
			for w := range waiters {
				w.result <- waitResult{err: errLegacyWait}
			}
			delete(h.waiters, id)
		}
		h.signal()
		return
	}
	versions := make(map[string]FolderVersion, len(out.Versions))
	for _, v := range out.Versions {
		versions[v.Folder] = v
	}
	emptyPoll := err == nil && len(out.Versions) == 0
	for _, wait := range waits {
		delete(h.flights, wait.Folder)
		v, reported := versions[wait.Folder]
		if err == nil && !emptyPoll && !reported {
			continue
		}
		version, resultErr := v.Version, err
		if err == nil {
			resultErr = decodeError(v.Error)
			if emptyPoll {
				version = wait.After
			}
		}
		if err == nil && reported {
			for w := range h.waiters[wait.Folder] {
				result := waitResult{version, resultErr}
				if result.err == nil && w.after > version {
					result = waitResult{err: ErrInvalid}
				}
				if result.err == nil && version <= w.after {
					continue
				}
				w.result <- result
				h.remove(wait.Folder, w)
			}
			continue
		}
		for _, w := range flight.folders[wait.Folder] {
			// This folder was polled at its earliest cursor. The reply also
			// identifies cursors ahead of the snapshot.
			if _, active := h.waiters[wait.Folder][w]; !active {
				continue
			}
			result := waitResult{version, resultErr}
			if result.err == nil && w.after > version {
				result = waitResult{err: ErrInvalid}
			}
			w.result <- result
			h.remove(wait.Folder, w)
		}
	}
	h.signal()
}
