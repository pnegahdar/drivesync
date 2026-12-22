package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pnegahdar/drivesync/internal/embedpg"
)

var owner = Principal{"tenant", "owner"}

// testStore is the metadata backend selected by DRIVESYNC_STORE.
type testStore interface {
	MetaStore
	Close() error
	Notifications() *Notifications
	authorize(context.Context, Principal, string, bool, string, string, time.Time) (Ticket, error)
	folderVersion(context.Context, Principal, string) (uint64, error)
	changesPage(context.Context, Principal, string, uint64, uint64, string) (Delta, error)
}

func postgresMode() bool { return os.Getenv("DRIVESYNC_STORE") == "postgres" }

// openTestSQLite skips the disk flush on each commit. A shared runner's disk can
// stall longer than the 5 s an upload's acknowledgement gets, and no test cuts
// the power: a killed process keeps what it committed either way.
func openTestSQLite(name string) (*SQLiteMetaStore, error) {
	m, err := OpenSQLiteMetaStore(name)
	if err != nil {
		return nil, err
	}
	if _, err = m.db.Exec("PRAGMA synchronous=OFF"); err != nil {
		m.Close()
		return nil, err
	}
	return m, nil
}

func openMeta(t testing.TB) testStore {
	t.Helper()
	if !postgresMode() {
		m, err := openTestSQLite(filepath.Join(t.TempDir(), "meta.sqlite"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { m.Close() })
		return m
	}
	db := embedpg.SharedDB(t)
	schema := embedpg.NewSchema()
	m, err := OpenPostgresMetaStore(context.Background(), db, schema)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		m.Close()
		embedpg.DropSchema(db, schema)
	})
	return m
}

func openMetaPair(t testing.TB) (testStore, testStore) {
	t.Helper()
	if !postgresMode() {
		name := filepath.Join(t.TempDir(), "meta.sqlite")
		a, err := openTestSQLite(name)
		if err != nil {
			t.Fatal(err)
		}
		b, err := openTestSQLite(name)
		if err != nil {
			a.Close()
			t.Fatal(err)
		}
		t.Cleanup(func() { a.Close(); b.Close() })
		return a, b
	}
	db := embedpg.SharedDB(t)
	schema := embedpg.NewSchema()
	a, err := OpenPostgresMetaStore(context.Background(), db, schema)
	if err != nil {
		t.Fatal(err)
	}
	b, err := OpenPostgresMetaStore(context.Background(), db, schema)
	if err != nil {
		a.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		a.Close()
		b.Close()
		embedpg.DropSchema(db, schema)
	})
	return a, b
}

func testServer(t testing.TB) (*Server, testStore) {
	t.Helper()
	m := openMeta(t)
	return NewServer(m, NewMemoryBlobStore()), m
}

func insertFileRow(t testing.TB, m testStore, folder, path, data string) {
	t.Helper()
	switch s := m.(type) {
	case *SQLiteMetaStore:
		if _, err := s.db.Exec("INSERT INTO files(folder,path,data) VALUES(?,?,?)", folder, path, []byte(data)); err != nil {
			t.Fatal(err)
		}
	case *PostgresMetaStore:
		_, err := s.db.Exec(`INSERT INTO "`+s.schema+`".files(folder,path,data) VALUES($1,$2,$3)`, folder, path, []byte(data))
		if err != nil {
			t.Fatal(err)
		}
	default:
		t.Fatalf("%T", m)
	}
}
func folderFor(t testing.TB, c Client, l Limits) (Folder, FolderKey) {
	t.Helper()
	if l.MaxTotalBytes > 0 && l.MaxRows == 0 {
		l.MaxRows = max(1, l.MaxTotalBytes/RowCost)
	}
	if l.MaxTotalBytes > 0 && l.MaxFileBytes == 0 {
		l.MaxFileBytes = l.MaxTotalBytes
	}
	k := NewFolderKey()
	f, e := CreateFolder(context.Background(), c, FolderSpec{Name: randomID(), Limits: l}, k)
	if e != nil {
		t.Fatal(e)
	}
	return f, k
}
func clients(t testing.TB, s *Server, httpMode bool) func(Principal) Client {
	if !httpMode {
		return func(p Principal) Client { return s.Client(p) }
	}
	server := httptest.NewServer(s.Handler(func(r *http.Request) (Principal, error) {
		return Principal{r.Header.Get("Tenant"), r.Header.Get("Subject")}, nil
	}))
	t.Cleanup(server.Close)
	return func(p Principal) Client {
		return NewHTTPClient(server.URL, http.Header{"Tenant": {p.Tenant}, "Subject": {p.Subject}})
	}
}
func put(t testing.TB, c Client, f Folder, k FolderKey, p string, base uint64, data []byte) Row {
	t.Helper()
	ctx := context.Background()
	pid, e := PathID(k, f.ID, p)
	if e != nil {
		t.Fatal(e)
	}
	ticket, e := c.Reserve(ctx, f.ID, UploadRequest{PathID: pid, BaseVersion: base, SealedSize: SealedSize(int64(len(data)))})
	if e != nil {
		t.Fatal(e)
	}
	var sealed bytes.Buffer
	if e = SealContent(&sealed, bytes.NewReader(data), k, f.ID, ticket.BlobID, pid); e != nil {
		t.Fatal(e)
	}
	if e = c.Upload(ctx, f.ID, ticket, &sealed); e != nil {
		t.Fatal(e)
	}
	h := hashBytes(data)
	meta, e := SealMetadata(k, f.ID, pid, FileMetadata{Path: p, BlobID: ticket.BlobID, Size: int64(len(data)), Mode: 0600, Hash: h})
	if e != nil {
		t.Fatal(e)
	}
	d, e := c.Commit(ctx, f.ID, []Mutation{{PathID: pid, BaseVersion: base, TicketID: ticket.ID, Metadata: meta}})
	if e != nil {
		t.Fatal(e)
	}
	return d.Rows[0]
}
func TestAccessMatrix(t *testing.T) {
	for _, httpMode := range []bool{false, true} {
		t.Run(fmt.Sprint(httpMode), func(t *testing.T) {
			roles := []struct {
				name                string
				p                   Principal
				read, write, manage bool
			}{{"owner", owner, true, true, true}, {"delegated owner", Principal{"tenant", "delegated"}, true, true, true}, {"writer", Principal{"tenant", "writer"}, true, true, false}, {"reader", Principal{"tenant", "reader"}, true, false, false}, {"other tenant", Principal{"other", "owner"}, false, false, false}, {"ungranted", Principal{"tenant", "stranger"}, false, false, false}, {"revoked", Principal{"tenant", "revoked"}, false, false, false}, {"anonymous", Principal{}, false, false, false}}
			methods := []string{"get", "changes", "wait", "download", "download_urls", "reserve", "upload", "commit", "cancel", "grant", "revoke", "delete", "limits", "list", "create", "prepare"}
			for _, role := range roles {
				for _, method := range methods {
					t.Run(role.name+"/"+method, func(t *testing.T) {
						s, _ := testServer(t)
						makeClient := clients(t, s, httpMode)
						admin := makeClient(owner)
						f, k := sharedFor(t, admin)
						ctx := context.Background()
						if role.name == "writer" || role.name == "reader" || role.name == "revoked" || role.name == "delegated owner" {
							r := Writer
							if role.name == "delegated owner" {
								r = Owner
							}
							if role.name == "reader" {
								r = Reader
							}
							if e := admin.Grant(ctx, f.ID, role.p, r); e != nil {
								t.Fatal(e)
							}
							if role.name == "revoked" {
								_ = admin.Revoke(ctx, f.ID, role.p)
							}
						}
						row := put(t, admin, f, k, "file", 0, []byte("secret"))
						c := makeClient(role.p)
						allowed := role.read
						var e error
						switch method {
						case "get":
							_, e = c.GetFolder(ctx, f.ID)
						case "changes":
							_, e = c.Changes(ctx, f.ID, 0)
						case "wait":
							_, e = c.Wait(ctx, f.ID, 0)
						case "download_urls":
							_, e = c.DownloadURLs(ctx, f.ID, []string{row.BlobID})
						case "download":
							var r io.ReadCloser
							r, e = c.Download(ctx, f.ID, row.BlobID)
							if e == nil {
								_, e = io.ReadAll(r)
								r.Close()
							}
						case "reserve":
							allowed = role.write
							_, e = c.Reserve(ctx, f.ID, UploadRequest{PathID: row.PathID, BaseVersion: row.Version, SealedSize: 1})
						case "upload":
							allowed = role.write
							creator := admin
							if allowed {
								creator = c
							}
							pid := fmt.Sprintf("%064x", 99)
							ticket, ce := creator.Reserve(ctx, f.ID, UploadRequest{PathID: pid, BaseVersion: 0, SealedSize: 1})
							if ce != nil {
								t.Fatal(ce)
							}
							e = c.Upload(ctx, f.ID, ticket, bytes.NewReader([]byte{1}))
						case "commit":
							allowed = role.write
							_, e = c.Commit(ctx, f.ID, []Mutation{{PathID: row.PathID, BaseVersion: row.Version, Deleted: true}})
						case "cancel":
							allowed = role.write
							creator := admin
							if allowed {
								creator = c
							}
							pid := fmt.Sprintf("%064x", 99)
							ticket, ce := creator.Reserve(ctx, f.ID, UploadRequest{PathID: pid, BaseVersion: 0, SealedSize: 1})
							if ce != nil {
								t.Fatal(ce)
							}
							e = c.CancelUpload(ctx, f.ID, ticket.ID)
						case "grant":
							allowed = role.manage
							e = c.Grant(ctx, f.ID, Principal{"tenant", "new"}, Reader)
						case "revoke":
							allowed = role.manage
							e = c.Revoke(ctx, f.ID, Principal{"tenant", "new"})
						case "delete":
							allowed = role.manage
							e = c.DeleteFolder(ctx, f.ID)
						case "limits":
							allowed = role.manage
							e = c.SetLimits(ctx, f.ID, f.Limits)
						case "list":
							allowed = role.p.valid()
							var folders []Folder
							folders, e = c.ListFolders(ctx)
							if e == nil {
								want := 0
								if role.read {
									want = 1
								}
								if len(folders) != want {
									t.Fatalf("listed %d, want %d", len(folders), want)
								}
							}
						case "prepare":
							allowed = role.p.valid()
							_, e = c.PrepareFolder(ctx)
						case "create":
							allowed = role.p.valid()
							_, e = CreateFolder(ctx, c, FolderSpec{Name: "own"}, k)
						}
						if allowed && e != nil {
							t.Fatalf("allowed: %v", e)
						}
						if !allowed && !errors.Is(e, ErrDenied) {
							t.Fatalf("denied: %v", e)
						}
					})
				}
			}
		})
	}
}
func TestOpaqueDenialAndBlobBinding(t *testing.T) {
	for _, httpMode := range []bool{false, true} {
		t.Run(fmt.Sprint(httpMode), func(t *testing.T) {
			s, _ := testServer(t)
			cc := clients(t, s, httpMode)
			admin := cc(owner)
			f, k := sharedFor(t, admin)
			g, _ := sharedFor(t, admin)
			row := put(t, admin, f, k, "secret", 0, []byte("bytes"))
			ctx := context.Background()
			stranger := cc(Principal{"tenant", "other"})
			for _, id := range []string{f.ID, randomID()} {
				if _, e := stranger.GetFolder(ctx, id); e != ErrDenied {
					t.Fatal(e)
				}
			}
			if _, e := admin.Download(ctx, g.ID, row.BlobID); e != ErrDenied {
				t.Fatal(e)
			}
			pid, _ := PathID(k, f.ID, "pending")
			ticket, e := admin.Reserve(ctx, f.ID, UploadRequest{PathID: pid, BaseVersion: 0, SealedSize: 1})
			if e != nil {
				t.Fatal(e)
			}
			if e = admin.Upload(ctx, g.ID, ticket, bytes.NewReader([]byte{1})); e != ErrDenied {
				t.Fatal(e)
			}
			_, e = admin.Commit(ctx, g.ID, []Mutation{{PathID: pid, TicketID: ticket.ID, Metadata: make([]byte, 32)}})
			if e != ErrDenied {
				t.Fatal(e)
			}
			writer := Principal{"tenant", "writer"}
			_ = admin.Grant(ctx, f.ID, writer, Writer)
			if e = cc(writer).Upload(ctx, f.ID, ticket, bytes.NewReader([]byte{1})); e != ErrDenied {
				t.Fatal(e)
			}
			_ = admin.DeleteFolder(ctx, f.ID)
			if _, e = admin.Download(ctx, f.ID, row.BlobID); e != ErrDenied {
				t.Fatal(e)
			}
			if _, e = admin.Changes(ctx, f.ID, 0); e != ErrDenied {
				t.Fatal(e)
			}
		})
	}
}
func TestImmediateRevocation(t *testing.T) {
	for _, httpMode := range []bool{false, true} {
		t.Run(fmt.Sprint(httpMode), func(t *testing.T) {
			s, _ := testServer(t)
			cc := clients(t, s, httpMode)
			admin := cc(owner)
			f, k := sharedFor(t, admin)
			p := Principal{"tenant", "writer"}
			_ = admin.Grant(context.Background(), f.ID, p, Writer)
			c := cc(p)
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			row := put(t, admin, f, k, "file", 0, []byte("payload"))
			open, e := c.Download(ctx, f.ID, row.BlobID)
			if e != nil {
				t.Fatal(e)
			}
			defer open.Close()
			pid, _ := PathID(k, f.ID, "next")
			ticket, e := c.Reserve(ctx, f.ID, UploadRequest{PathID: pid, BaseVersion: 0, SealedSize: 1})
			if e != nil {
				t.Fatal(e)
			}
			waited := make(chan error, 1)
			go func() { _, e := c.Wait(ctx, f.ID, row.Version); waited <- e }()
			if e = admin.Revoke(ctx, f.ID, p); e != nil {
				t.Fatal(e)
			}
			if e = <-waited; e != ErrDenied {
				t.Fatal(e)
			}
			if e = c.Upload(ctx, f.ID, ticket, bytes.NewReader([]byte{1})); e != ErrDenied {
				t.Fatal(e)
			}
			if _, e = c.Commit(ctx, f.ID, []Mutation{{PathID: pid, TicketID: ticket.ID, Metadata: make([]byte, 32)}}); e != ErrDenied {
				t.Fatal(e)
			}
			if !httpMode {
				if _, e = open.Read(make([]byte, 1)); e != ErrDenied {
					t.Fatal(e)
				}
			}
		})
	}
}
func TestSubscriptions(t *testing.T) {
	s, _ := testServer(t)
	c := s.Client(owner)
	f, k := folderFor(t, c, Limits{MaxTotalBytes: 1 << 20})
	p := Principal{"t", "p"}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_ = c.Grant(ctx, f.ID, p, Reader)
	ch, e := s.Subscribe(ctx, p, f.ID, 0)
	if e != nil {
		t.Fatal(e)
	}
	put(t, c, f, k, "x", 0, []byte("x"))
	select {
	case event := <-ch:
		if event.Version != 1 || event.Err != nil {
			t.Fatal(event)
		}
	case <-time.After(time.Second):
		t.Fatal("no event")
	}
	_ = c.Revoke(ctx, f.ID, p)
	select {
	case event := <-ch:
		if event.Err != ErrDenied {
			t.Fatal(event)
		}
	case <-time.After(time.Second):
		t.Fatal("no revocation event")
	}
}
func TestLimitsBoundaries(t *testing.T) {
	ctx := context.Background()
	for _, httpMode := range []bool{false, true} {
		for _, which := range []string{"file", "bytes", "files"} {
			t.Run(fmt.Sprint(httpMode)+which, func(t *testing.T) {
				s, _ := testServer(t)
				c := clients(t, s, httpMode)(owner)
				l := Limits{}
				switch which {
				case "file":
					l.MaxFileBytes = SealedSize(3)
				case "bytes":
					l.MaxTotalBytes = accountedTestFile("one", []byte("abc"))
				case "files":
					l.MaxFiles = 1
				}
				f, k := folderFor(t, c, l)
				row := put(t, c, f, k, "one", 0, []byte("abc"))
				p, _ := PathID(k, f.ID, "two")
				size := SealedSize(1)
				base := uint64(0)
				if which == "file" {
					p = row.PathID
					base = row.Version
					size = SealedSize(4)
				}
				_, e := c.Reserve(ctx, f.ID, UploadRequest{PathID: p, BaseVersion: base, SealedSize: size})
				var le *LimitError
				if !errors.As(e, &le) {
					t.Fatalf("expected limit: %v", e)
				}
				if _, e = c.Commit(ctx, f.ID, []Mutation{{PathID: row.PathID, BaseVersion: row.Version, Deleted: true}}); e != nil {
					t.Fatal(e)
				}
				if e = s.CollectGarbage(ctx); e != nil {
					t.Fatal(e)
				}
				if which == "bytes" {
					if e = c.SetLimits(ctx, f.ID, Limits{MaxTotalBytes: RowCost + int64(len(row.Metadata)) + RowCost + SealedSize(1)}); e != nil {
						t.Fatal(e)
					}
				}
				if _, e = c.Reserve(ctx, f.ID, UploadRequest{PathID: p, BaseVersion: 0, SealedSize: SealedSize(1)}); e != nil && which != "file" {
					t.Fatal(e)
				}
			})
		}
	}
}
func TestReservationRacesExpiryAndLies(t *testing.T) {
	s, _ := testServer(t)
	c := s.Client(owner)
	f, _ := folderFor(t, c, Limits{MaxTotalBytes: 10 * (RowCost + 1), MaxFiles: 10})
	ctx := context.Background()
	var count atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			pid := fmt.Sprintf("%064x", i)
			if _, e := c.Reserve(ctx, f.ID, UploadRequest{PathID: pid, BaseVersion: 0, SealedSize: 1}); e == nil {
				count.Add(1)
			} else {
				var l *LimitError
				if !errors.As(e, &l) {
					t.Error(e)
				}
			}
		}()
	}
	wg.Wait()
	if count.Load() != 10 {
		t.Fatalf("%d reservations", count.Load())
	}
	got, _ := c.GetFolder(ctx, f.ID)
	if got.Usage.Reserved != 10*(RowCost+1) {
		t.Fatal(got.Usage)
	}
	s.Now = func() time.Time { return time.Now().Add(time.Hour) }
	if e := s.CollectGarbage(ctx); e != nil {
		t.Fatal(e)
	}
	got, _ = c.GetFolder(ctx, f.ID)
	if got.Usage.Reserved != 0 {
		t.Fatal(got.Usage)
	}
	pid := fmt.Sprintf("%064x", 200)
	ticket, e := c.Reserve(ctx, f.ID, UploadRequest{PathID: pid, BaseVersion: 0, SealedSize: 3})
	if e != nil {
		t.Fatal(e)
	}
	if e = c.Upload(ctx, f.ID, ticket, bytes.NewBufferString("1234")); e != ErrInvalid {
		t.Fatal(e)
	}
	ticket, e = c.Reserve(ctx, f.ID, UploadRequest{PathID: pid, BaseVersion: 0, SealedSize: 3})
	if e != nil {
		t.Fatal(e)
	}
	if e = c.Upload(ctx, f.ID, ticket, bytes.NewBufferString("12")); e != ErrInvalid {
		t.Fatal(e)
	}
}
func TestOwnerQuotaAndLowering(t *testing.T) {
	s, _ := testServer(t)
	c := s.Client(owner)
	ctx := context.Background()
	var max atomic.Int64
	max.Store(accountedTestFile("x", []byte("abc")))
	s.Quotas = QuotaFunc(func(context.Context, Principal) (Quota, error) {
		return Quota{MaxTotalBytes: max.Load(), MaxFolders: 2, MaxFileBytes: SealedSize(3)}, nil
	})
	f, k := folderFor(t, c, Limits{MaxFileBytes: 1000})
	row := put(t, c, f, k, "x", 0, []byte("abc"))
	g, _ := folderFor(t, c, Limits{})
	pid, _ := PathID(k, g.ID, "x")
	if _, e := c.Reserve(ctx, g.ID, UploadRequest{PathID: pid, BaseVersion: 0, SealedSize: 1}); e == nil {
		t.Fatal("owner quota exceeded")
	}
	if _, e := CreateFolder(ctx, c, FolderSpec{Name: "third"}, k); e == nil {
		t.Fatal("folder quota exceeded")
	}
	max.Store(1)
	if _, e := c.Reserve(ctx, f.ID, UploadRequest{PathID: row.PathID, BaseVersion: row.Version, SealedSize: 1}); e == nil {
		t.Fatal("write below usage allowed")
	}
	if _, e := c.Commit(ctx, f.ID, []Mutation{{PathID: row.PathID, BaseVersion: row.Version, Deleted: true}}); e != nil {
		t.Fatal(e)
	}
	if e := s.CollectGarbage(ctx); e != nil {
		t.Fatal(e)
	}
	// A collected tombstone still charges its row and authenticated metadata.
	max.Store(2*RowCost + int64(len(row.Metadata)) + 1)
	if _, e := c.Reserve(ctx, g.ID, UploadRequest{PathID: pid, BaseVersion: 0, SealedSize: 1}); e != nil {
		t.Fatal(e)
	}
}

func TestEveryOperationAfterDeletion(t *testing.T) {
	for _, httpMode := range []bool{false, true} {
		t.Run(fmt.Sprint(httpMode), func(t *testing.T) {
			s, _ := testServer(t)
			c := clients(t, s, httpMode)(owner)
			f, k := sharedFor(t, c)
			ctx := context.Background()
			row := put(t, c, f, k, "file", 0, []byte("file"))
			pid, _ := PathID(k, f.ID, "pending")
			ticket, e := c.Reserve(ctx, f.ID, UploadRequest{PathID: pid, BaseVersion: 0, SealedSize: 1})
			if e != nil {
				t.Fatal(e)
			}
			if e = c.DeleteFolder(ctx, f.ID); e != nil {
				t.Fatal(e)
			}
			methods := map[string]func() error{
				"download_urls": func() error { _, e := c.DownloadURLs(ctx, f.ID, []string{row.BlobID}); return e },
				"get":           func() error { _, e := c.GetFolder(ctx, f.ID); return e }, "changes": func() error { _, e := c.Changes(ctx, f.ID, 0); return e }, "wait": func() error { _, e := c.Wait(ctx, f.ID, 0); return e }, "download": func() error { _, e := c.Download(ctx, f.ID, row.BlobID); return e }, "reserve": func() error {
					_, e := c.Reserve(ctx, f.ID, UploadRequest{PathID: pid, BaseVersion: 0, SealedSize: 1})
					return e
				}, "upload": func() error { return c.Upload(ctx, f.ID, ticket, bytes.NewReader([]byte{1})) }, "cancel": func() error { return c.CancelUpload(ctx, f.ID, ticket.ID) }, "commit": func() error {
					_, e := c.Commit(ctx, f.ID, []Mutation{{PathID: row.PathID, BaseVersion: row.Version, Deleted: true}})
					return e
				}, "grant": func() error { return c.Grant(ctx, f.ID, Principal{"t", "p"}, Reader) }, "revoke": func() error { return c.Revoke(ctx, f.ID, Principal{"t", "p"}) }, "delete": func() error { return c.DeleteFolder(ctx, f.ID) }, "limits": func() error { return c.SetLimits(ctx, f.ID, f.Limits) }, "subscribe": func() error { _, e := s.Subscribe(ctx, owner, f.ID, 0); return e }}
			for name, fn := range methods {
				if e := fn(); e != ErrDenied {
					t.Errorf("%s: %v", name, e)
				}
			}
			folders, e := c.ListFolders(ctx)
			if e != nil || len(folders) != 0 {
				t.Fatal(folders, e)
			}
		})
	}
}

func TestInvalidUTF8PrincipalsNeverAlias(t *testing.T) {
	for _, httpMode := range []bool{false, true} {
		t.Run(fmt.Sprint(httpMode), func(t *testing.T) {
			s, _ := testServer(t)
			cc := clients(t, s, httpMode)
			admin := cc(owner)
			f, k := sharedFor(t, admin)
			ctx := context.Background()
			replacement := Principal{"tenant", "\uFFFD"}
			if e := admin.Grant(ctx, f.ID, replacement, Reader); e != nil {
				t.Fatal(e)
			}
			if _, e := cc(replacement).GetFolder(ctx, f.ID); e != nil {
				t.Fatal(e)
			}
			for _, bad := range []Principal{{"tenant", "\xff"}, {"tenant", "\xfe"}, {"\xff", "owner"}} {
				if _, e := cc(bad).GetFolder(ctx, f.ID); e != ErrDenied {
					t.Fatal("invalid identity aliased", e)
				}
				if _, e := CreateFolder(ctx, cc(bad), FolderSpec{Name: "invalid"}, k); e != ErrDenied {
					t.Fatal(e)
				}
				if e := admin.Grant(ctx, f.ID, bad, Reader); e != ErrInvalid {
					t.Fatal(e)
				}
				if e := admin.Revoke(ctx, f.ID, bad); e != ErrInvalid {
					t.Fatal(e)
				}
			}
		})
	}
}

func accountedTestFile(path string, content []byte) int64 {
	k := FolderKey{}
	id := strings.Repeat("0", 32)
	pid, _ := PathID(k, id, path)
	meta, _ := SealMetadata(k, id, pid, FileMetadata{Path: path, BlobID: id, Size: int64(len(content)), Mode: 0600, Hash: hashBytes(content)})
	return RowCost + int64(len(meta)) + SealedSize(int64(len(content)))
}

func sharedFor(t testing.TB, c Client) (Folder, FolderKey) {
	return folderFor(t, c, Limits{MaxTotalBytes: 64 << 20, MaxRows: 10000})
}
