package drivesync

import (
	"context"
	"database/sql"
	"io"
	"net/http"
	"time"

	"github.com/pnegahdar/drivesync/internal/engine"
)

// metaStore is the private authority store. SQLite and Postgres both implement it.
type metaStore interface {
	engine.MetaStore
	Close() error
}

// MetaStore is the authority metadata store. Metadata storage is concrete because
// a custom transaction interface would expose private replication/accounting
// records. BlobStore and QuotaPolicy remain the pluggable extension points.
type MetaStore struct{ store metaStore }

func OpenSQLiteMetaStore(path string) (*MetaStore, error) {
	s, e := engine.OpenSQLiteMetaStore(path)
	if e != nil {
		return nil, e
	}
	return &MetaStore{store: s}, nil
}

// OpenPostgresMetaStore uses db, which the caller owns and must open with the
// pgx stdlib driver (driver name "pgx"). schema is created when missing; an
// empty schema name uses "drivesync". Close does not close db. Several
// authority processes may share one schema. db must allow at least three
// connections: one stays on LISTEN and two remain for transactions. A limit
// of one or two is rejected; unlimited (zero) is accepted. Garbage collection
// claims a lease row in the schema (a holder id and an expiry, renewed during
// the pass) and does not hold a pooled connection. A frozen holder stops
// blocking after the lease expires.
func OpenPostgresMetaStore(ctx context.Context, db *sql.DB, schema string) (*MetaStore, error) {
	s, e := engine.OpenPostgresMetaStore(ctx, db, schema)
	if e != nil {
		return nil, e
	}
	return &MetaStore{store: s}, nil
}

func (m *MetaStore) Close() error { return m.store.Close() }

// BlobStore holds immutable sealed blobs. Keys are authority-generated IDs.
// Put streams bytes, Size reports actual stored bytes, and Delete is idempotent
// (os.ErrNotExist is also accepted). Size answers os.ErrNotExist only for a
// missing blob: any other error makes its commit retryable. Implementations must
// honor cancellation.
// Put must publish only after clean EOF; a reader error must discard staging.
// Besides hexadecimal blob IDs, stores must accept the reserved key "snapshot"
// for a folder's replaceable packed file list. The authority deletes it before
// replacement; it is derived data and is excluded from quota.
// A Delete error that fails one blob does not stop a maintenance pass. One that
// exposes HTTPStatusCode() int with 429 or 5xx, as the AWS SDK's do, or that
// wraps context.DeadlineExceeded, ends the pass's deletes until the next pass.
type BlobStore interface {
	Put(context.Context, string, string, io.Reader) (int64, error)
	Open(context.Context, string, string) (io.ReadCloser, error)
	Size(context.Context, string, string) (int64, error)
	Delete(context.Context, string, string) error
}

// BlobURLStore is an optional BlobStore extension. When the authority's store
// implements it, an authorized download answers with a URL valid for ttl that
// the replica fetches directly, so blob bytes skip the authority. The URL is a
// bearer capability for one sealed blob: it must name only that blob, expire,
// and never appear in errors or logs.
// Implementations also sign the reserved key "snapshot" for packed file lists.
type BlobURLStore interface {
	DownloadURL(ctx context.Context, folder, id string, ttl time.Duration) (string, error)
}

// BlobBatchDeleteStore optionally deletes multiple blobs in the same folder.
// Return every requested ID that is now absent, even when other deletes fail.
type BlobBatchDeleteStore interface {
	DeleteBlobs(ctx context.Context, folder string, ids []string) (deleted []string, err error)
}

// BlobDirectUploadMinStore optionally advertises the minimum sealed size for
// direct uploads. A zero size lets the store decide for each upload.
type BlobDirectUploadMinStore interface {
	BlobUploadURLStore
	DirectUploadMin() int64
}

// BlobUploadURLStore is an optional BlobStore extension. When the authority's
// store implements it, an authorized upload answers with a URL that the
// replica PUTs the sealed blob to directly, so blob bytes skip the authority.
//
// UploadURL signs one PUT of exactly size bytes, valid for ttl, and returns
// the headers the PUT must carry (nil when none). The replica sends only those
// headers, never its authority credentials. The URL is a bearer capability: it
// must name one key, expire, accept no other size (sign the content length),
// and never appear in errors or logs. An error, or an empty URL, sends that
// upload through the authority instead, so UploadURL must refuse a size above
// the store's single-PUT limit (5 GiB on S3 and R2). The authority may ask
// again for the same blob after a failed PUT.
//
// Stores must stage direct uploads: sign the PUT to a staging key that the
// bucket expires (a lifecycle rule of a day or more), never to the blob's own
// key, and move the object into place in Uploaded. A URL stays usable until
// ttl ends, even after its blob was committed, replaced, and collected; a URL
// for the blob's own key could then leave an object nothing charges or
// collects. Staged, such a PUT only lands in a key the bucket expires.
//
// Uploaded moves the staged object to the blob's key and reports the bytes
// stored there, or os.ErrNotExist when nothing was uploaded. The authority
// calls it when the replica reports its PUT finished, before the blob can be
// committed and outside any metadata transaction, so a store may meter
// storage there. A retried report calls it again for the same blob: once the
// object is in place, report its size again, and meter by key. A size other
// than the reserved one discards the upload, and the authority deletes the
// blob's key. Any other error leaves the upload pending, and the replica asks
// again. Uploaded must honor cancellation.
type BlobUploadURLStore interface {
	UploadURL(ctx context.Context, folder, id string, size int64, ttl time.Duration) (url string, headers http.Header, err error)
	Uploaded(ctx context.Context, folder, id string) (int64, error)
}

// MemoryBlobStore is useful for tests and small in-process deployments.
type MemoryBlobStore struct{ store *engine.MemoryBlobStore }

func NewMemoryBlobStore() *MemoryBlobStore {
	return &MemoryBlobStore{store: engine.NewMemoryBlobStore()}
}
func (b *MemoryBlobStore) Put(ctx context.Context, folder, id string, r io.Reader) (int64, error) {
	return b.store.Put(ctx, folder, id, r)
}
func (b *MemoryBlobStore) Open(ctx context.Context, folder, id string) (io.ReadCloser, error) {
	return b.store.Open(ctx, folder, id)
}
func (b *MemoryBlobStore) Size(ctx context.Context, folder, id string) (int64, error) {
	return b.store.Size(ctx, folder, id)
}
func (b *MemoryBlobStore) Delete(ctx context.Context, folder, id string) error {
	return b.store.Delete(ctx, folder, id)
}

// DirectoryBlobStore streams sealed bytes to a durable local directory.
type DirectoryBlobStore struct{ store *engine.DirectoryBlobStore }

func OpenDirectoryBlobStore(path string) (*DirectoryBlobStore, error) {
	b, e := engine.OpenDirectoryBlobStore(path)
	if e != nil {
		return nil, e
	}
	return &DirectoryBlobStore{store: b}, nil
}
func (b *DirectoryBlobStore) Close() error { return b.store.Close() }
func (b *DirectoryBlobStore) Put(ctx context.Context, folder, id string, r io.Reader) (int64, error) {
	return b.store.Put(ctx, folder, id, r)
}
func (b *DirectoryBlobStore) Open(ctx context.Context, folder, id string) (io.ReadCloser, error) {
	return b.store.Open(ctx, folder, id)
}
func (b *DirectoryBlobStore) Size(ctx context.Context, folder, id string) (int64, error) {
	return b.store.Size(ctx, folder, id)
}
func (b *DirectoryBlobStore) Delete(ctx context.Context, folder, id string) error {
	return b.store.Delete(ctx, folder, id)
}

// The authority finds these extensions on the caller's store by method set.
var (
	_ engine.BlobURLStore       = BlobURLStore(nil)
	_ engine.BlobUploadURLStore = BlobUploadURLStore(nil)
)
