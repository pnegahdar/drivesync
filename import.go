package drivesync

import (
	"context"
	"encoding/binary"
	"io"
	"time"

	"github.com/pnegahdar/drivesync/internal/engine"
)

// FolderChallenge is the authority's prepared folder ID. Proof lets its
// principal create that folder until Expires.
type FolderChallenge struct {
	ID      string
	Proof   []byte
	Expires time.Time
}

// PrepareFolder asks the authority to name a folder without creating it.
func (c *Client) PrepareFolder(ctx context.Context) (FolderChallenge, error) {
	ch, err := c.client.PrepareFolder(ctx)
	if err != nil {
		return FolderChallenge{}, publicError(err)
	}
	out := FolderChallenge{ID: ch.ID, Proof: append([]byte(nil), ch.Proof...)}
	if len(ch.Proof) >= 8 {
		out.Expires = time.Unix(0, int64(binary.BigEndian.Uint64(ch.Proof[:8])))
	}
	return out, nil
}

// CreatePreparedFolder creates ch's folder with a key check the caller
// computed with KeyCheck: the authority never sees the key.
func (c *Client) CreatePreparedFolder(ctx context.Context, ch FolderChallenge, spec FolderSpec, keyCheck []byte) (Folder, error) {
	f, err := c.client.CreateFolder(ctx, engine.FolderSpec{ID: ch.ID, CreationProof: append([]byte(nil), ch.Proof...),
		Name: spec.Name, Description: spec.Description, Limits: engine.Limits(spec.Limits), KeyCheck: append([]byte(nil), keyCheck...)})
	out := publicFolder(f)
	if err == nil {
		out.Role = Owner
	}
	return out, publicError(err)
}

// KeyCheck is the 64-byte verifier of key for folderID that creation stores.
func KeyCheck(key FolderKey, folderID string) []byte {
	return engine.KeyCheck(engine.FolderKey(key), folderID)
}

// VerifyKey reports ErrKey unless key made folder id, and ErrDenied when the
// folder is absent or unreadable.
func (c *Client) VerifyKey(ctx context.Context, id string, key FolderKey) error {
	if key == (FolderKey{}) {
		return ErrKey
	}
	f, err := c.client.GetFolder(ctx, id)
	if err != nil {
		return publicError(err)
	}
	return engine.CheckKey(engine.FolderKey(key), f.KeyCheck)
}

// ImportEntry is one path to write. Open is nil for a directory and is called
// once per attempt; it must yield exactly Size bytes, and its final Read must
// answer io.EOF.
type ImportEntry struct {
	Path      string // exactly as exported: case and normalization kept
	Directory bool
	Size      int64  // plaintext; 0 for a directory
	Mode      uint32 // perm bits; 0 means 0644 for files, 0755 for directories
	Open      func(context.Context) (io.ReadCloser, error)
}

// ImportOutcome is a path's final state: imported, already, or rejected.
type ImportOutcome struct {
	State  string
	Reason string
}

// ImportFolder writes entries into an existing folder without a replica. It
// never overwrites a live path: one whose live row already holds the same
// type and bytes is adopted as already, and anything else there is rejected.
// session is 32 lowercase hex, the same on every retry of one import, so a
// lost Reserve is recoverable. result is called once per path after its
// outcome is final; its error stops the import.
func (c *Client) ImportFolder(ctx context.Context, id string, key FolderKey, session string,
	next func(context.Context) (ImportEntry, bool, error), result func(path string, o ImportOutcome) error) error {
	if c == nil || next == nil || result == nil {
		return ErrInvalid
	}
	return publicError(engine.ImportFolder(ctx, c.client, id, engine.FolderKey(key), session,
		func(ctx context.Context) (engine.ImportEntry, bool, error) {
			e, more, err := next(ctx)
			return engine.ImportEntry(e), more, err
		},
		func(path string, o engine.ImportOutcome) error { return result(path, ImportOutcome(o)) }))
}
