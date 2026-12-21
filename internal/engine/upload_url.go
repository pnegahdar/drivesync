package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/textproto"
	"os"
	"sync"
	"time"
)

// DirectUpload is where a replica sends one ticket's sealed bytes itself, so
// they skip the authority. URL is a bearer capability for one blob key.
// Window is how long the PUT may take from when the answer arrives: the
// authority keeps the blob from collection a while longer, and a sender stops
// at Window so no object lands after its ticket could be collected.
type DirectUpload struct {
	URL     string
	Headers http.Header
	Window  time.Duration
}

// directWriter marks a ticket whose bytes a replica PUTs to the blob store.
// No authority has this writer id, so every authority, this one included,
// treats the claim as another's: live, and its blob kept, until its lease ends.
const directWriter = "direct"

// directRate is the slowest transfer, in bytes a second, a direct upload's
// window allows for.
const directRate = 256 << 10

// directStoreTimeout bounds provider calls that sign or verify direct uploads.
var directStoreTimeout = 30 * time.Second

// directWindow is how long a direct upload of size bytes may run after its
// URL is issued: ttl to start, plus the time size takes at directRate.
func directWindow(ttl time.Duration, size int64) time.Duration {
	const most = 7 * 24 * time.Hour
	seconds := size/directRate + 1
	if seconds >= int64(most/time.Second) {
		return most
	}
	return min(most, ttl+time.Duration(seconds)*time.Second)
}

// UploadURL claims an unsent ticket for a direct upload and answers its URL.
// It authorizes like Upload and claims the ticket the way Upload's first
// transaction does, with a lease covering the URL's ttl and the transfer
// window. Asking again for a ticket already claimed this way signs a new URL
// and extends the lease, so a failed PUT is retried on the same ticket and
// charge. An empty answer means the bytes go through Upload instead: the
// store signs no URLs, refused this one, or the bytes were already sent.
func (s *Server) UploadURL(ctx context.Context, p Principal, id string, provided Ticket) (DirectUpload, error) {
	ctx = context.WithValue(ctx, noFilesKey{}, true)
	ctx = context.WithValue(ctx, ticketIDsKey{}, []string{provided.ID})
	ctx = context.WithValue(ctx, garbageIDsKey{}, []string{})
	t, e := s.ticket(ctx, p, id, provided.ID)
	if e != nil {
		return DirectUpload{}, e
	}
	store, ok := s.Blobs.(BlobUploadURLStore)
	if !ok || t.Uploaded {
		return DirectUpload{}, nil
	}
	if t.Writing && t.Writer != directWriter {
		return DirectUpload{}, ErrBusy
	}
	ttl := s.reservationTTL()
	// Signed before the claim: a URL nobody receives is harmless, and a
	// refusal leaves the ticket free for Upload.
	signCtx, cancel := context.WithTimeout(ctx, directStoreTimeout)
	u, h, e := store.UploadURL(signCtx, id, t.BlobID, t.SealedSize, ttl)
	cancel()
	if e != nil || u == "" {
		return DirectUpload{}, ctx.Err()
	}
	window := directWindow(ttl, t.SealedSize)
	e = s.updateDirectTicket(ctx, p, id, t, func(v *Ticket) error {
		if !v.Expires.After(s.now()) {
			return ErrExpired
		}
		if v.Uploaded || v.Writing && v.Writer != directWriter {
			return ErrBusy
		}
		// An earlier URL for this claim keeps its own, longer lease.
		v.Writing = true
		v.Writer = directWriter
		v.Lease = later(v.Lease, s.now().Add(window+ttl))
		v.Expires = v.Lease
		return nil
	})
	if e != nil {
		return DirectUpload{}, e
	}
	return DirectUpload{URL: u, Headers: h.Clone(), Window: window}, nil
}

// updateDirectTicket rechecks the ticket after the provider call.
func (s *Server) updateDirectTicket(ctx context.Context, p Principal, id string, t Ticket, update func(*Ticket) error) error {
	checked := func(v *Ticket) error {
		if v.BlobID != t.BlobID {
			return ErrDenied
		}
		return update(v)
	}
	if pg, ok := s.Meta.(*PostgresMetaStore); ok {
		return pg.updateUploadTicket(ctx, p, id, t.ID, checked)
	}
	return s.transaction(ctx, p, id, false, func(m *Metadata) error {
		if _, err := access(m, p, id, true, false); err != nil {
			return err
		}
		v, ok := m.Tickets[t.ID]
		if !ok || v.Principal != p || v.FolderID != id || v.AuthEpoch != m.Folders[id].AuthEpoch {
			return ErrDenied
		}
		if err := checked(&v); err != nil {
			return err
		}
		m.Tickets[t.ID] = v
		return nil
	})
}

// errStoredSize refuses a direct upload whose stored object has the wrong size
// or is missing. Its ticket is retired, so the bytes must be sent again under
// a new one. It is not ErrInvalid: that answers a repeated upload whose first
// copy stands.
var errStoredSize = errors.New("drivesync: direct upload refused: stored size differs")

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// UploadDone settles a direct upload. A stored size equal to the ticket's
// marks it uploaded, ready to commit. Any other size, or no object, retires
// the ticket with errStoredSize, and its blob goes to garbage collection
// once its lease ends. Settling again after success changes nothing.
func (s *Server) UploadDone(ctx context.Context, p Principal, id string, provided Ticket) error {
	ctx = context.WithValue(ctx, noFilesKey{}, true)
	ctx = context.WithValue(ctx, ticketIDsKey{}, []string{provided.ID})
	t, e := s.ticket(context.WithValue(ctx, garbageIDsKey{}, []string{}), p, id, provided.ID)
	if e != nil {
		return e
	}
	if t.Uploaded {
		return nil
	}
	store, ok := s.Blobs.(BlobUploadURLStore)
	if !ok || !t.Writing || t.Writer != directWriter {
		return ErrInvalid
	}
	checkCtx, cancel := context.WithTimeout(ctx, directStoreTimeout)
	n, e := store.Uploaded(checkCtx, id, t.BlobID)
	cancel()
	if e != nil && !errors.Is(e, os.ErrNotExist) {
		// The store could not say. The ticket stands, so the sender may ask again.
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("drivesync: stored size unavailable")
	}
	if e == nil && n == t.SealedSize {
		ctx = context.WithValue(ctx, garbageIDsKey{}, []string{})
		return s.updateDirectTicket(ctx, p, id, t, func(v *Ticket) error {
			if v.Uploaded {
				return nil
			}
			if !v.Writing || v.Writer != directWriter {
				return ErrInvalid
			}
			// A retired ticket still carries the outstanding URL lease.
			v.Uploaded = true
			v.Writing = false
			if ttl := s.reservationTTL(); !v.Expires.After(s.now().Add(ttl)) {
				v.Expires = s.now().Add(ttl)
			}
			return nil
		})
	}
	ctx = context.WithValue(ctx, garbageIDsKey{}, []string{id + "/" + t.BlobID})
	var refused bool
	e = s.transaction(ctx, p, id, false, func(m *Metadata) error {
		refused = false
		if _, e := access(m, p, id, true, false); e != nil {
			return e
		}
		v, ok := m.Tickets[t.ID]
		if !ok || v.Principal != p || v.FolderID != id || v.AuthEpoch != m.Folders[id].AuthEpoch || v.BlobID != t.BlobID {
			return ErrDenied
		}
		if v.Uploaded {
			return nil
		}
		if !v.Writing || v.Writer != directWriter {
			return ErrInvalid
		}
		// Keep the lease so collection waits for the URL to stop writing.
		s.retireTicket(m, v)
		delete(m.Tickets, t.ID)
		refused = true
		return nil
	})
	if e != nil {
		return e
	}
	if refused {
		return errStoredSize
	}
	return nil
}

func (c *InProcessClient) UploadURL(ctx context.Context, id string, t Ticket) (DirectUpload, error) {
	return c.Server.UploadURL(ctx, c.Principal, id, t)
}
func (c *InProcessClient) UploadDone(ctx context.Context, id string, t Ticket) error {
	return c.Server.UploadDone(ctx, c.Principal, id, t)
}

func (c *HTTPClient) UploadURL(ctx context.Context, id string, t Ticket) (DirectUpload, error) {
	r, e := c.rpc(ctx, WireRequest{Op: "upload_url", Folder: id, Ticket: t.ID})
	if e != nil || r.URL == "" {
		return DirectUpload{}, e
	}
	return DirectUpload{URL: r.URL, Headers: r.Headers, Window: time.Duration(r.Window) * time.Millisecond}, nil
}
func (c *HTTPClient) UploadDone(ctx context.Context, id string, t Ticket) error {
	_, e := c.rpc(ctx, WireRequest{Op: "upload_done", Folder: id, Ticket: t.ID})
	return e
}

// directPause is how long a client sends uploads through the authority after
// the blob host refused a URL or could not be reached.
const directPause = 10 * time.Minute

// directGate pauses direct uploads after the blob host proves unusable.
type directGate struct {
	mu    sync.Mutex
	until time.Time
}

func (g *directGate) open() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return !time.Now().Before(g.until)
}
func (g *directGate) pause() {
	g.mu.Lock()
	g.until = time.Now().Add(directPause)
	g.mu.Unlock()
}

// directDoneWaits spaces repeated settlements after a passing failure.
// Settling is idempotent, so a lost answer costs nothing to ask again.
var directDoneWaits = []time.Duration{time.Second, 2 * time.Second, 4 * time.Second}

// directSleep is a clock seam tests replace.
var directSleep = sleepFor

// errDirectPending means a direct upload failed after its ticket was claimed.
// The claim stands: uploading the same ticket again signs a new URL under the
// same charge, so callers keep the ticket instead of cancelling it.
var errDirectPending = errors.New("direct upload: unfinished, retry the same ticket")

// pendingError carries until, the local time through which the claim is
// known to stand: the transfer window from when the URL arrived. The
// authority's lease runs a ttl longer.
type pendingError struct {
	cause error
	until time.Time
}

// pendingUnknown is how long a claim whose URL never arrived is kept: the
// default reservation ttl, which every claim's lease outlasts.
const pendingUnknown = 5 * time.Minute

func (e *pendingError) Error() string   { return errDirectPending.Error() + ": " + e.cause.Error() }
func (e *pendingError) Unwrap() []error { return []error{errDirectPending, e.cause} }

// uploadDirect sends a ticket's bytes to the URL the authority issues for it,
// then settles the upload. Without a URL the bytes go through the authority:
// when direct uploads are paused, when the store signs none, and when the
// authority does not know the operation. An older drivesync answers that
// ErrInvalid, and an embedder that filters operations may answer ErrDenied;
// both come before anything is claimed, and Upload authorizes again.
func uploadDirect(ctx context.Context, gate *directGate, t Ticket, body io.Reader, issue func() (DirectUpload, error), done func() error, through func() error) error {
	if !gate.open() {
		return through()
	}
	d, e := issue()
	if errors.Is(e, ErrInvalid) || errors.Is(e, ErrDenied) || e == nil && d.URL == "" {
		return through()
	}
	if e != nil {
		// The claim may have landed with the answer lost: keep the ticket.
		if directPassing(ctx, e) && !errors.Is(e, ErrBusy) {
			return &pendingError{e, time.Now().Add(pendingUnknown)}
		}
		return e
	}
	until := time.Now().Add(d.Window)
	if e = putDirect(ctx, d, t.SealedSize, body); e != nil {
		// A transfer the window cut short would be cut short again.
		windowOver := errors.Is(e, context.DeadlineExceeded) && ctx.Err() == nil
		if errors.Is(e, errDirectRefused) || errors.Is(e, errDirectUnreachable) || windowOver {
			gate.pause()
		}
		return &pendingError{e, until}
	}
	for _, wait := range directDoneWaits {
		e = done()
		if !directPassing(ctx, e) {
			return directVerdict(e, until)
		}
		if se := directSleep(ctx, wait); se != nil {
			return &pendingError{errors.Join(e, se), until}
		}
	}
	if e = done(); directPassing(ctx, e) {
		return &pendingError{e, until}
	}
	return directVerdict(e, until)
}

// directVerdict is a settlement's final answer. ErrInvalid there means the
// authority knows no direct claim on the ticket, as from an older authority
// behind the same address. It is not "stored already", which is what callers
// read ErrInvalid from Upload as, so the claim is kept for another attempt.
func directVerdict(e error, until time.Time) error {
	if errors.Is(e, ErrInvalid) {
		return &pendingError{errDirectUnsettled, until}
	}
	return e
}

// errDirectUnsettled replaces the authority's ErrInvalid for a settlement, so
// nothing reads it as a repeated upload whose first copy stands.
var errDirectUnsettled = errors.New("direct upload: the authority knows no claim to settle")

// directPassing is a settlement or claim that failed for a passing reason: the
// store could not answer, or the answer was lost. A verdict is final, and so
// is this caller's own cancellation; a cancellation reported by the
// authority is not.
func directPassing(ctx context.Context, e error) bool {
	return e != nil && ctx.Err() == nil && !errors.Is(e, ErrDenied) && !errors.Is(e, ErrExpired) && !errors.Is(e, ErrInvalid) && !errors.Is(e, errStoredSize)
}

var (
	errDirectRefused     = errors.New("direct upload: URL not allowed")
	errDirectUnreachable = errors.New("direct upload: blob host unreachable")
	errDirectFailed      = errors.New("direct upload: transfer failed")
)

// directHeaderDenied names headers a blob store cannot set: the transport
// owns framing and the host.
var directHeaderDenied = map[string]bool{"Host": true, "Content-Length": true, "Transfer-Encoding": true, "Connection": true, "Te": true, "Trailer": true, "Upgrade": true, "Expect": true}

// bodyError remembers the error the PUT's body returned, so a local failure
// is not mistaken for the blob host's.
type bodyError struct {
	r   io.Reader
	err error
}

func (b *bodyError) Read(p []byte) (int, error) {
	n, e := b.r.Read(p)
	if e != nil && e != io.EOF {
		b.err = e
	}
	return n, e
}

// putDirect PUTs exactly size bytes with only the store's headers, through
// the blob transport: HTTPS to public addresses, no proxy, no redirects, and
// no authority credentials. Errors never carry the URL. A URL the guard or
// the host refuses answers errDirectRefused, and a host that cannot be
// reached errDirectUnreachable.
func putDirect(ctx context.Context, d DirectUpload, size int64, body io.Reader) error {
	if d.Window <= 0 || size < 0 {
		return errDirectRefused
	}
	ctx, cancel := context.WithTimeout(ctx, d.Window)
	defer cancel()
	exact := &bodyError{r: &exactReader{r: body, left: size}}
	var payload io.Reader = exact
	if size == 0 {
		// net/http sends an empty non-nil body chunked; the stream must still end here.
		if _, e := io.Copy(io.Discard, exact); e != nil {
			return e
		}
		payload = http.NoBody
	}
	req, ok := blobMethodRequest(ctx, http.MethodPut, d.URL, payload, allowLocalBlobURLs)
	if !ok {
		return errDirectRefused
	}
	for name, values := range d.Headers {
		name = textproto.CanonicalMIMEHeaderKey(name)
		if !directHeaderDenied[name] {
			req.Header[name] = append([]string(nil), values...)
		}
	}
	req.ContentLength = size
	resp, e := blobHTTP.Do(req)
	if e != nil {
		if exact.err != nil {
			return exact.err
		}
		reason := redactedError(e, errDirectUnreachable)
		if reason == errDirectUnreachable {
			return reason
		}
		return fmt.Errorf("%w: %w", errDirectFailed, reason)
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	resp.Body.Close()
	switch {
	case resp.StatusCode >= 200 && resp.StatusCode <= 299:
		return nil
	case resp.StatusCode >= 400 && resp.StatusCode <= 499 && resp.StatusCode != http.StatusRequestTimeout && resp.StatusCode != http.StatusTooManyRequests:
		return fmt.Errorf("%w: HTTP %d", errDirectRefused, resp.StatusCode)
	}
	return fmt.Errorf("%w: HTTP %d", errDirectFailed, resp.StatusCode)
}
