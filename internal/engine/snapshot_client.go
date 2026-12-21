package engine

import (
	"context"
	"errors"
	"net/http"
)

// Snapshot is an optional acceleration: every failure uses the ordinary feed.
// Requests use the blob transport, which has no authority credentials.
func (r *Replica) initialSnapshot(ctx context.Context) (Delta, map[string]FileMetadata, bool) {
	if r.noSnapshot {
		return Delta{}, nil, false
	}
	version, u, e := r.client.Snapshot(ctx, r.folder)
	if errors.Is(e, ErrInvalid) {
		r.noSnapshot = true
	}
	if e != nil || version == 0 || u == "" {
		return Delta{}, nil, false
	}
	req, ok := blobRequest(ctx, u, allowLocalBlobURLs)
	if !ok {
		return Delta{}, nil, false
	}
	resp, e := blobHTTP.Do(req)
	if e != nil {
		return Delta{}, nil, false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return Delta{}, nil, false
	}
	delta, e := DecodeSnapshot(directBody{resp.Body}, r.folder, version)
	if e != nil {
		return Delta{}, nil, false
	}
	metadata := make(map[string]FileMetadata, len(delta.Rows))
	for _, row := range delta.Rows {
		m, err := r.openMetadata(row)
		if err != nil {
			return Delta{}, nil, false
		}
		metadata[row.PathID] = m
	}
	return delta, metadata, true
}
