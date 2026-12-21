package engine

import (
	"context"
	"errors"
	"net/http"
)

const snapshotPageRows = 4096

type changesPageClient interface {
	ChangesPages(context.Context, string, uint64, func(Delta) error) error
}

func (c *InProcessClient) ChangesPages(ctx context.Context, id string, after uint64, fn func(Delta) error) error {
	if _, ok := c.Server.Meta.(interface {
		changesPage(context.Context, Principal, string, uint64, uint64, string) (Delta, error)
	}); !ok {
		d, e := c.Changes(ctx, id, after)
		if e != nil {
			return e
		}
		return fn(d)
	}
	ctx = context.WithValue(ctx, ticketIDsKey{}, []string{})
	ctx = context.WithValue(ctx, garbageIDsKey{}, []string{})
	page := ""
	until := uint64(0)
	for {
		d, e := c.Server.ChangesPage(ctx, c.Principal, id, after, until, page)
		if errors.Is(e, errFullRestart) {
			page, after, until = "", 0, 0
			continue
		}
		if e != nil {
			return e
		}
		until = d.Version
		if d.Next != "" && d.Next == page {
			return ErrInvalid
		}
		next := d.Next
		if e = fn(d); e != nil {
			return e
		}
		if next == "" {
			return nil
		}
		page = next
	}
}

// Snapshot is an optional acceleration: every failure uses the ordinary feed.
// Requests use the blob transport, which has no authority credentials.
func (r *Replica) pullSnapshot(ctx context.Context, local map[string]LocalFile) (error, bool) {
	if r.noSnapshot {
		return nil, false
	}
	version, u, e := r.client.Snapshot(ctx, r.folder)
	if errors.Is(e, ErrInvalid) {
		r.noSnapshot = true
	}
	if e != nil || version == 0 || u == "" {
		return nil, false
	}
	req, ok := blobRequest(ctx, u, allowLocalBlobURLs)
	if !ok {
		return nil, false
	}
	resp, e := blobHTTP.Do(req)
	if e != nil {
		return nil, false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, false
	}
	stream := newPullStream(r, local)
	rows := make([]Row, 0, snapshotPageRows)
	var fatalErr error
	badSnapshot := false
	flush := func(horizon uint64, next string) error {
		metadata := make(map[string]FileMetadata, len(rows))
		for _, row := range rows {
			m, err := r.openMetadata(row)
			if err != nil {
				badSnapshot = true
				return err
			}
			metadata[row.PathID] = m
		}
		pageRows := rows
		if next != "" {
			rows = make([]Row, 0, snapshotPageRows)
		} else {
			rows = nil
		}
		if err := stream.page(ctx, Delta{Full: true, Horizon: horizon, Next: next, Version: version, Rows: pageRows}, metadata); err != nil {
			fatalErr = err
			return err
		}
		return nil
	}
	horizon, e := ReadSnapshot(directBody{resp.Body}, r.folder, version, func(row Row) error {
		if len(rows) == snapshotPageRows {
			if err := flush(0, "snapshot"); err != nil {
				return err
			}
		}
		rows = append(rows, row)
		return nil
	})
	if e != nil {
		if fatalErr != nil {
			return fatalErr, true
		}
		return nil, false
	}
	if err := flush(horizon, ""); err != nil {
		if badSnapshot {
			return nil, false
		}
		return err, true
	}
	return stream.firstError, true
}
