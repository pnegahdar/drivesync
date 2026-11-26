package engine

import (
	"context"
	"encoding/hex"
	"io"

	"github.com/zeebo/blake3"
)

type exportPageReader interface {
	exportPage(context.Context, string, uint64, string) (Delta, error)
}

func (c *HTTPClient) exportPage(ctx context.Context, id string, version uint64, page string) (Delta, error) {
	out, err := c.rpc(ctx, WireRequest{Op: "changes", Folder: id, Until: version, Page: page})
	return out.Delta, err
}

func (c *InProcessClient) exportPage(ctx context.Context, id string, version uint64, page string) (Delta, error) {
	return c.Server.ChangesPage(ctx, c.Principal, id, 0, version, page)
}

// ExportFolder uses the same authenticated metadata pages as initial sync.
// Full pages can include concurrent edits, so verify the folder version again
// before allowing the caller to publish.
func ExportFolder(ctx context.Context, c Client, id string, key FolderKey, visit func(FileMetadata, func(io.Writer) error) error) error {
	if key == (FolderKey{}) {
		return ErrKey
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
	for page := ""; ; {
		delta, err := pages.exportPage(ctx, id, folder.Version, page)
		if err != nil {
			return err
		}
		if !delta.Full || delta.Version != folder.Version {
			return ErrConflict
		}
		for _, row := range delta.Rows {
			if err = ctx.Err(); err != nil {
				return err
			}
			if row.Version > folder.Version {
				return ErrConflict
			}
			if row.Deleted {
				continue
			}
			meta, err := OpenMetadata(key, id, row)
			if err != nil {
				return err
			}
			if meta.Directory {
				if meta.Size != 0 || meta.Hash != "directory" {
					return ErrIntegrity
				}
				err = visit(meta, nil)
			} else {
				err = visit(meta, func(w io.Writer) error {
					return exportContent(ctx, c, key, row, meta, w)
				})
			}
			if err != nil {
				return err
			}
		}
		if delta.Next == "" {
			break
		}
		if delta.Next == page {
			return ErrInvalid
		}
		page = delta.Next
	}
	current, err := c.GetFolder(ctx, id)
	if err != nil {
		return err
	}
	if current.Version != folder.Version {
		return ErrConflict
	}
	return ctx.Err()
}

func exportContent(ctx context.Context, c Client, key FolderKey, row Row, meta FileMetadata, out io.Writer) error {
	if expected := SealedSize(meta.Size); expected < 0 || expected != row.SealedSize {
		return ErrIntegrity
	}
	stream, err := c.Download(ctx, row.FolderID, row.BlobID)
	if err != nil {
		return err
	}
	defer stream.Close()
	h := blake3.New()
	written := &countWriter{Writer: io.MultiWriter(out, h)}
	received := &countReader{Reader: stream}
	err = OpenContent(written, received, key, row.FolderID, row.BlobID, row.PathID)
	if err != nil {
		return storedContentError(err, received.n, row.SealedSize)
	}
	if received.n != row.SealedSize || written.n != meta.Size || hex.EncodeToString(h.Sum(nil)) != meta.Hash {
		return ErrIntegrity
	}
	return nil
}
