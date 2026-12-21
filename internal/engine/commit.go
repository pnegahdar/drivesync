package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

// sizeReads is how many stored sizes one commit reads at once.
const sizeReads = 8

func validBatch(mut []Mutation) bool {
	if len(mut) == 0 || len(mut) > 256 {
		return false
	}
	seen := make(map[string]bool, len(mut))
	for _, v := range mut {
		if !validPathID(v.PathID) || len(v.Metadata) > 16384 || seen[v.PathID] {
			return false
		}
		seen[v.PathID] = true
	}
	return true
}

func validDelete(v Mutation) bool { return v.TicketID == "" && len(v.Metadata) == 0 }

// commitTicket returns the uploaded ticket v commits, or why it may not.
func (s *Server) commitTicket(m *Metadata, f FolderRecord, p Principal, v Mutation) (Ticket, error) {
	t, ok := m.Tickets[v.TicketID]
	if !ok || t.FolderID != f.Folder.ID || t.PathID != v.PathID || t.Principal != p || t.BaseVersion != v.BaseVersion || t.AuthEpoch != f.AuthEpoch || !t.Uploaded {
		return Ticket{}, ErrDenied
	}
	if !t.Expires.After(s.now()) {
		return Ticket{}, ErrExpired
	}
	if len(v.Metadata) < 28 {
		return Ticket{}, ErrInvalid
	}
	return t, nil
}

// uncommitted is a commit the authority rolled back for a passing reason. Its
// tickets stay valid, so the same batch can be sent again without its uploads.
type uncommitted struct{ cause error }

func (e *uncommitted) Error() string { return fmt.Sprintf("commit can be retried: %v", e.cause) }
func (e *uncommitted) Unwrap() error { return ErrBusy }

type blobSize struct {
	blob string
	n    int64
	err  error
}

// blobSizes holds the stored sizes read for a commit, by ticket.
type blobSizes map[string]blobSize

// of checks a committed ticket against the size read for its blob.
func (b blobSizes) of(t Ticket) (int64, error) {
	read, ok := b[t.ID]
	if !ok || read.blob != t.BlobID {
		return 0, &uncommitted{errors.New("the upload changed during the commit")}
	}
	if read.err != nil && !errors.Is(read.err, os.ErrNotExist) {
		return 0, &uncommitted{read.err}
	}
	if read.err != nil || read.n != t.SealedSize {
		return 0, ErrInvalid
	}
	return read.n, nil
}

// commitSizes reads the stored size of every blob a commit publishes while no
// transaction or connection is held. It decides nothing but access: a batch
// the transaction would refuse asks the blob store nothing and is refused
// there, with the verdict it always had. A ticket still present there has
// kept its blob from collection since this read.
func (s *Server) commitSizes(ctx context.Context, p Principal, id string, mut []Mutation) (blobSizes, error) {
	sizes, _, _, err := s.commitSizesAndHint(ctx, p, id, mut)
	return sizes, err
}

func (s *Server) commitSizesAndHint(ctx context.Context, p Principal, id string, mut []Mutation) (blobSizes, Principal, bool, error) {
	ids := []string{}
	for _, v := range mut {
		if !v.Deleted {
			ids = append(ids, v.TicketID)
		}
	}
	if len(ids) == 0 || !validBatch(mut) {
		return nil, Principal{}, false, nil
	}
	var tickets []Ticket
	var quotaOwner Principal
	var needQuota bool
	selectTickets := func(m *Metadata) error {
		tickets = nil
		quotaOwner = Principal{}
		needQuota = false
		f, e := access(m, p, id, true, false)
		if e != nil {
			return e
		}
		found := make([]Ticket, 0, len(ids))
		for _, v := range mut {
			if v.Deleted {
				if !validDelete(v) {
					return nil
				}
				continue
			}
			t, e := s.commitTicket(m, f, p, v)
			if e != nil {
				return nil
			}
			found = append(found, t)
		}
		tickets = found
		if !f.Allocated {
			quotaOwner = f.Folder.Owner
			needQuota = true
		}
		return nil
	}
	var e error
	if pg, ok := s.Meta.(*PostgresMetaStore); ok {
		e = pg.readCommitTickets(ctx, p, id, ids, selectTickets)
	} else {
		scoped := context.WithValue(ctx, noFilesKey{}, true)
		scoped = context.WithValue(scoped, ticketIDsKey{}, ids)
		scoped = context.WithValue(scoped, garbageIDsKey{}, []string{})
		e = s.read(scoped, p, id, selectTickets)
	}
	if e != nil {
		return nil, Principal{}, false, e
	}
	// Paths are unique and a ticket names one path, so no blob repeats.
	read := make([]blobSize, len(tickets))
	sizing, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	var next atomic.Int64
	var wg sync.WaitGroup
	for range min(sizeReads, len(tickets)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := int(next.Add(1)) - 1; i < len(tickets); i = int(next.Add(1)) - 1 {
				blob := tickets[i].BlobID
				n, e := int64(0), sizing.Err()
				if e == nil {
					n, e = bounded(sizing, s.sizeHooks, func(c context.Context) (int64, error) { return s.Blobs.Size(c, id, blob) })
				}
				if e != nil && !errors.Is(e, os.ErrNotExist) {
					// The batch can't commit now, so the rest need no answer.
					stop(e)
					e = context.Cause(sizing)
				}
				read[i] = blobSize{blob, n, e}
			}
		}()
	}
	wg.Wait()
	sizes := make(blobSizes, len(tickets))
	for i, t := range tickets {
		sizes[t.ID] = read[i]
	}
	return sizes, quotaOwner, needQuota, nil
}

// uploadAgain answers a repeated upload whose first copy landed. The stored
// blob stands: this body is read to its exact end, so the sender finishes, and
// dropped.
func (s *Server) uploadAgain(ctx context.Context, p Principal, id string, t Ticket, r io.Reader) error {
	guard := &renewingReader{r: r, now: s.now, checked: s.now(), renew: func() error { return s.renew(ctx, p, id, t.ID) }}
	n, e := io.Copy(io.Discard, &exactReader{r: guard, left: t.SealedSize})
	if e != nil {
		return e
	}
	if n != t.SealedSize {
		return ErrInvalid
	}
	_, e = s.ticket(ctx, p, id, t.ID)
	return e
}

// commitWaits spaces the attempts of a commit the authority couldn't finish
// for a passing reason.
var commitWaits = []time.Duration{time.Second, 2 * time.Second, 4 * time.Second}

// commitSleep is a clock seam tests replace.
var commitSleep = sleepFor

// commitPatiently commits mut, sending the same uploads again while the
// authority answers that it rolled back and they still stand.
func commitPatiently(ctx context.Context, c Client, id string, mut []Mutation) (Delta, error) {
	d, e := c.Commit(ctx, id, mut)
	for _, wait := range commitWaits {
		if !errors.Is(e, ErrBusy) {
			break
		}
		if se := commitSleep(ctx, wait); se != nil {
			return d, errors.Join(e, se)
		}
		d, e = c.Commit(ctx, id, mut)
	}
	return d, e
}
