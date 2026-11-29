package drivesync

import (
	"context"
	"io"

	"github.com/pnegahdar/drivesync/internal/engine"
)

// ExportEntry describes an authenticated path in the folder's current tree.
type ExportEntry struct {
	Path      string
	Size      int64
	Directory bool
	Mode      uint32 // perm bits, as stored
}

// ExportFolder visits the authority's current folder tree without a replica.
// For a file, writeTo streams and verifies its plaintext. Call it during the
// visit, and keep any output private until ExportFolder succeeds. Directories
// have no writeTo. Concurrent edits cause ErrConflict rather than a mixed tree.
func (c *Client) ExportFolder(ctx context.Context, id string, key FolderKey, visit func(ExportEntry, func(io.Writer) error) error) error {
	if c == nil || visit == nil {
		return ErrInvalid
	}
	return publicError(engine.ExportFolder(ctx, c.client, id, engine.FolderKey(key), func(m engine.FileMetadata, writeTo func(io.Writer) error) error {
		return visit(ExportEntry{Path: m.Path, Size: m.Size, Directory: m.Directory, Mode: m.Mode}, writeTo)
	}))
}
