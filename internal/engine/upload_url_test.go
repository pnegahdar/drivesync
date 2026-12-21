package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// uploadURLStore signs PUT URLs served by an httptest blob host, the way an
// object store's presigner would.
type uploadURLStore struct {
	BlobStore
	host     *httptest.Server
	sign     func(folder, id string, size int64) string // overrides the URL
	refuse   atomic.Bool                                // UploadURL fails
	short    atomic.Bool                                // the host stores one byte less
	signed   atomic.Int64
	puts     atomic.Int64
	through  atomic.Int64 // Puts that came through the authority
	uploaded atomic.Int64
	leaked   atomic.Bool
	failPuts atomic.Int64 // answer this many PUTs with failCode, storing nothing
	failCode int
	failSize atomic.Int64 // Uploaded can't answer this many times
}

func newUploadURLStore(t *testing.T, inner BlobStore) *uploadURLStore {
	b := &uploadURLStore{BlobStore: inner}
	b.host = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for _, name := range []string{"Authorization", "Tenant", "Subject", "X-Authority", "Cookie"} {
			if r.Header.Get(name) != "" {
				b.leaked.Store(true)
			}
		}
		parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/"), "/")
		size, _ := strconv.ParseInt(r.URL.Query().Get("size"), 10, 64)
		if r.Method != http.MethodPut || len(parts) != 2 || r.Header.Get("X-Signed") != "yes" || r.ContentLength != size || r.URL.Query().Get("sig") != "DO-NOT-LEAK" {
			http.Error(w, "signature mismatch", http.StatusForbidden)
			return
		}
		body, e := io.ReadAll(r.Body)
		if e != nil {
			return
		}
		if b.failPuts.Add(-1) >= 0 {
			http.Error(w, "failed", b.failCode)
			return
		}
		b.failPuts.Store(0)
		if b.short.Load() && len(body) > 0 {
			body = body[:len(body)-1]
		}
		_ = b.BlobStore.Delete(r.Context(), parts[0], parts[1]) // a PUT replaces
		if _, e := b.BlobStore.Put(r.Context(), parts[0], parts[1], bytes.NewReader(body)); e != nil {
			http.Error(w, "store", http.StatusInternalServerError)
			return
		}
		b.puts.Add(1)
	}))
	t.Cleanup(b.host.Close)
	return b
}

func (b *uploadURLStore) Put(ctx context.Context, f, id string, r io.Reader) (int64, error) {
	b.through.Add(1)
	return b.BlobStore.Put(ctx, f, id, r)
}
func (b *uploadURLStore) UploadURL(ctx context.Context, f, id string, size int64, ttl time.Duration) (string, http.Header, error) {
	if b.refuse.Load() || ttl <= 0 {
		return "", nil, errors.New("sign failed")
	}
	b.signed.Add(1)
	u := fmt.Sprintf("%s/%s/%s?size=%d&sig=DO-NOT-LEAK", b.host.URL, f, id, size)
	if b.sign != nil {
		u = b.sign(f, id, size)
	}
	return u, http.Header{"X-Signed": {"yes"}, "Host": {"evil.example"}}, nil
}
func (b *uploadURLStore) Uploaded(ctx context.Context, f, id string) (int64, error) {
	b.uploaded.Add(1)
	if b.failSize.Add(-1) >= 0 {
		return 0, errors.New("size unavailable")
	}
	b.failSize.Store(0)
	return b.BlobStore.Size(ctx, f, id)
}

// directClients serves s over HTTP with authority credentials the blob host
// must never see, and counts PUT /upload requests.
func directClients(t *testing.T, s *Server, httpMode bool, through *atomic.Int64) func(Principal) Client {
	if !httpMode {
		return func(p Principal) Client { return s.Client(p) }
	}
	h := s.Handler(func(r *http.Request) (Principal, error) {
		return Principal{r.Header.Get("Tenant"), r.Header.Get("Subject")}, nil
	})
	authority := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/upload/") {
			through.Add(1)
		}
		h.ServeHTTP(w, r)
	}))
	t.Cleanup(authority.Close)
	return func(p Principal) Client {
		return NewHTTPClient(authority.URL, http.Header{"Tenant": {p.Tenant}, "Subject": {p.Subject}, "Authorization": {"Bearer authority"}, "X-Authority": {"private"}})
	}
}

func TestDirectUploadEndToEnd(t *testing.T) {
	for _, httpMode := range []bool{false, true} {
		t.Run(fmt.Sprint(httpMode), func(t *testing.T) {
			s, _ := testServer(t)
			store := newUploadURLStore(t, s.Blobs)
			s.Blobs = store
			var throughHTTP atomic.Int64
			c := directClients(t, s, httpMode, &throughHTTP)(owner)
			f, k := folderFor(t, c, Limits{})
			writer := replicaFor(t, c, f, k, "writer", true)
			content := strings.Repeat("direct bytes ", 100000)
			writeLocal(t, writer, "dir/big", content)
			writeLocal(t, writer, "empty", "") // with dir, three blobs
			if e := writer.Sync(syncCtx); e != nil {
				t.Fatal(e)
			}
			if store.puts.Load() != 3 || store.through.Load() != 0 || throughHTTP.Load() != 0 {
				t.Fatalf("direct %d, through %d/%d", store.puts.Load(), store.through.Load(), throughHTTP.Load())
			}
			if store.leaked.Load() {
				t.Fatal("authority credentials reached the blob host")
			}
			reader := replicaFor(t, c, f, k, "reader", true)
			if e := reader.Sync(syncCtx); e != nil {
				t.Fatal(e)
			}
			got, e := os.ReadFile(filepath.Join(reader.dir, "dir", "big"))
			if e != nil || string(got) != content {
				t.Fatal("content differs", e)
			}
			// The ticket carried the stored bytes into the folder's usage.
			folder, e := c.GetFolder(syncCtx, f.ID)
			if e != nil || folder.Usage.Bytes < SealedSize(int64(len(content))) {
				t.Fatal(folder.Usage, e)
			}
		})
	}
}

func TestDirectUploadFallsBack(t *testing.T) {
	for _, httpMode := range []bool{false, true} {
		t.Run(fmt.Sprint(httpMode), func(t *testing.T) {
			// A store without the extension, one that refuses to sign, and an
			// authority that predates the operation all take PUT /upload.
			for _, mode := range []string{"plain", "refused", "old authority", "filtering authority"} {
				t.Run(mode, func(t *testing.T) {
					s, _ := testServer(t)
					store := newUploadURLStore(t, s.Blobs)
					if mode != "plain" {
						s.Blobs = store
					}
					store.refuse.Store(mode == "refused")
					var through atomic.Int64
					c := directClients(t, s, httpMode, &through)(owner)
					if strings.HasSuffix(mode, " authority") {
						if !httpMode {
							t.Skip("in-process clients share their authority's version")
						}
						code := "invalid"
						if mode == "filtering authority" {
							code = "denied"
						}
						c = oldAuthorityClient(t, s, &through, code)
					}
					f, k := folderFor(t, c, Limits{})
					putRemote(t, c, f, k, "file", 0, []byte("through the authority"), 0600)
					if store.puts.Load() != 0 || httpMode && through.Load() != 1 {
						t.Fatal(store.puts.Load(), through.Load())
					}
					if got := remoteFiles(t, c, f, k)["file"]; got != "through the authority" {
						t.Fatal(got)
					}
				})
			}
		})
	}
}

// oldAuthorityClient talks to s as an authority without direct uploads would.
func oldAuthorityClient(t *testing.T, s *Server, through *atomic.Int64, code string) Client {
	h := s.Handler(func(r *http.Request) (Principal, error) { return owner, nil })
	authority := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/rpc" {
			body, _ := io.ReadAll(r.Body)
			var req WireRequest
			_ = json.Unmarshal(body, &req)
			if req.Op == "upload_url" || req.Op == "upload_done" {
				status := http.StatusBadRequest
				if code == "denied" {
					status = http.StatusNotFound // an embedder that filters operations
				}
				w.WriteHeader(status)
				_ = json.NewEncoder(w).Encode(wireResponse{Error: &wireError{Code: code}})
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(body))
		}
		if strings.HasPrefix(r.URL.Path, "/upload/") {
			through.Add(1)
		}
		h.ServeHTTP(w, r)
	}))
	t.Cleanup(authority.Close)
	return NewHTTPClient(authority.URL, nil)
}

// reserveSealed reserves one path and seals data for its ticket.
func reserveSealed(t *testing.T, c Client, f Folder, k FolderKey, p string, data []byte) (Ticket, []byte, []byte) {
	t.Helper()
	pid, _ := PathID(k, f.ID, p)
	ticket, e := c.Reserve(syncCtx, f.ID, UploadRequest{PathID: pid, SealedSize: SealedSize(int64(len(data)))})
	if e != nil {
		t.Fatal(e)
	}
	var sealed bytes.Buffer
	if e = SealContent(&sealed, bytes.NewReader(data), k, f.ID, ticket.BlobID, pid); e != nil {
		t.Fatal(e)
	}
	meta, e := SealMetadata(k, f.ID, pid, FileMetadata{Path: p, BlobID: ticket.BlobID, Size: int64(len(data)), Mode: 0600, Hash: hashBytes(data)})
	if e != nil {
		t.Fatal(e)
	}
	return ticket, sealed.Bytes(), meta
}

func TestDirectUploadSettlesOnce(t *testing.T) {
	for _, httpMode := range []bool{false, true} {
		t.Run(fmt.Sprint(httpMode), func(t *testing.T) {
			s, _ := testServer(t)
			store := newUploadURLStore(t, s.Blobs)
			s.Blobs = store
			var through atomic.Int64
			c := directClients(t, s, httpMode, &through)(owner)
			direct := c.(interface {
				UploadURL(context.Context, string, Ticket) (DirectUpload, error)
				UploadDone(context.Context, string, Ticket) error
			})
			f, k := folderFor(t, c, Limits{})
			ticket, sealed, meta := reserveSealed(t, c, f, k, "file", []byte("settled once"))
			if e := direct.UploadDone(syncCtx, f.ID, ticket); !errors.Is(e, ErrInvalid) {
				t.Fatal("settled an unclaimed ticket", e)
			}
			d, e := direct.UploadURL(syncCtx, f.ID, ticket)
			if e != nil || d.URL == "" || d.Window <= 0 {
				t.Fatal(d, e)
			}
			// The same claim signs again, so a failed PUT retries on this ticket.
			if again, e := direct.UploadURL(syncCtx, f.ID, ticket); e != nil || again.URL == "" {
				t.Fatal("a claimed ticket was not signed again", e)
			}
			if e = putDirect(syncCtx, d, ticket.SealedSize, bytes.NewReader(sealed)); e != nil {
				t.Fatal(e)
			}
			for range 2 {
				if e = direct.UploadDone(syncCtx, f.ID, ticket); e != nil {
					t.Fatal(e)
				}
			}
			if store.uploaded.Load() != 1 {
				t.Fatal("stored size read", store.uploaded.Load())
			}
			if _, e = c.Commit(syncCtx, f.ID, []Mutation{{PathID: ticket.PathID, TicketID: ticket.ID, Metadata: meta}}); e != nil {
				t.Fatal(e)
			}
			if got := remoteFiles(t, c, f, k)["file"]; got != "settled once" {
				t.Fatal(got)
			}
			if e = direct.UploadDone(syncCtx, f.ID, ticket); !errors.Is(e, ErrDenied) {
				t.Fatal("a committed ticket settled", e)
			}
		})
	}
}

func TestDirectUploadSizeMismatchRetiresTicket(t *testing.T) {
	for _, httpMode := range []bool{false, true} {
		t.Run(fmt.Sprint(httpMode), func(t *testing.T) {
			s, _ := testServer(t)
			var clock sync.Mutex
			now := time.Now()
			s.Now = func() time.Time { clock.Lock(); defer clock.Unlock(); return now }
			store := newUploadURLStore(t, s.Blobs)
			s.Blobs = store
			store.short.Store(true)
			var through atomic.Int64
			c := directClients(t, s, httpMode, &through)(owner)
			f, k := folderFor(t, c, Limits{})
			ticket, sealed, meta := reserveSealed(t, c, f, k, "file", []byte("one byte goes missing"))
			e := c.Upload(syncCtx, f.ID, ticket, bytes.NewReader(sealed))
			if !errors.Is(e, errStoredSize) || errors.Is(e, ErrInvalid) || errors.Is(e, errDirectPending) {
				t.Fatal(e)
			}
			if _, e := c.Commit(syncCtx, f.ID, []Mutation{{PathID: ticket.PathID, TicketID: ticket.ID, Metadata: meta}}); !errors.Is(e, ErrDenied) {
				t.Fatal("a refused upload committed", e)
			}
			stored := func() bool { _, e := store.BlobStore.Size(syncCtx, f.ID, ticket.BlobID); return e == nil }
			if !stored() {
				t.Fatal("the short object was not stored")
			}
			// The URL could still put the object back, so it stays until the lease ends.
			if e := s.CollectGarbage(syncCtx); e != nil {
				t.Fatal(e)
			}
			if !stored() {
				t.Fatal("collected while the URL could still write")
			}
			folder, _ := c.GetFolder(syncCtx, f.ID)
			if folder.Usage.GarbageRows == 0 {
				t.Fatal("pending garbage is not charged", folder.Usage)
			}
			clock.Lock()
			now = now.Add(directWindow(s.reservationTTL(), ticket.SealedSize) + 2*s.reservationTTL())
			clock.Unlock()
			if e := s.CollectGarbage(syncCtx); e != nil {
				t.Fatal(e)
			}
			if stored() {
				t.Fatal("garbage outlived its lease")
			}
			folder, _ = c.GetFolder(syncCtx, f.ID)
			if folder.Usage.GarbageRows != 0 || folder.Usage.Reserved != 0 || folder.Usage.Bytes != 0 {
				t.Fatal(folder.Usage)
			}
		})
	}
}

func TestDirectUploadAuthorization(t *testing.T) {
	for _, httpMode := range []bool{false, true} {
		t.Run(fmt.Sprint(httpMode), func(t *testing.T) {
			s, _ := testServer(t)
			store := newUploadURLStore(t, s.Blobs)
			s.Blobs = store
			var through atomic.Int64
			cc := directClients(t, s, httpMode, &through)
			admin := cc(owner)
			f, k := sharedFor(t, admin)
			if e := admin.Grant(syncCtx, f.ID, Principal{"tenant", "writer"}, Writer); e != nil {
				t.Fatal(e)
			}
			if e := admin.Grant(syncCtx, f.ID, Principal{"tenant", "reader"}, Reader); e != nil {
				t.Fatal(e)
			}
			ticket, _, _ := reserveSealed(t, admin, f, k, "file", []byte("owner's"))
			type direct interface {
				UploadURL(context.Context, string, Ticket) (DirectUpload, error)
				UploadDone(context.Context, string, Ticket) error
			}
			// A stolen ticket names nothing to anyone else, writers included.
			for _, p := range []Principal{{"tenant", "writer"}, {"tenant", "reader"}, {"other", "owner"}, {"tenant", "stranger"}, {}} {
				c := cc(p).(direct)
				if _, e := c.UploadURL(syncCtx, f.ID, ticket); !errors.Is(e, ErrDenied) {
					t.Errorf("%v: %v", p, e)
				}
				if e := c.UploadDone(syncCtx, f.ID, ticket); !errors.Is(e, ErrDenied) {
					t.Errorf("%v: %v", p, e)
				}
			}
			if _, e := cc(owner).(direct).UploadURL(syncCtx, "0123456789abcdef0123456789abcdef", ticket); !errors.Is(e, ErrDenied) {
				t.Error("guessed folder", e)
			}
			if store.signed.Load() != 0 {
				t.Fatal("signed for an unauthorized caller")
			}
			// Deletion and revocation end a claimed upload's settlement.
			d, e := admin.(direct).UploadURL(syncCtx, f.ID, ticket)
			if e != nil || d.URL == "" {
				t.Fatal(e)
			}
			if e = admin.DeleteFolder(syncCtx, f.ID); e != nil {
				t.Fatal(e)
			}
			if e = admin.(direct).UploadDone(syncCtx, f.ID, ticket); !errors.Is(e, ErrDenied) {
				t.Fatal(e)
			}
		})
	}
}

func TestDirectUploadRefusesUnsafeURLs(t *testing.T) {
	for _, raw := range []string{
		"https://10.0.0.5/blob?sig=DO-NOT-LEAK",
		"https://169.254.169.254/latest?sig=DO-NOT-LEAK",
		"ftp://blobs.example.com/blob?sig=DO-NOT-LEAK",
		"https://user:DO-NOT-LEAK@blobs.example.com/blob",
		"file:///etc/passwd?sig=DO-NOT-LEAK",
	} {
		t.Run(raw, func(t *testing.T) {
			s, _ := testServer(t)
			store := newUploadURLStore(t, s.Blobs)
			store.sign = func(string, string, int64) string { return raw }
			s.Blobs = store
			var through atomic.Int64
			c := directClients(t, s, true, &through)(owner)
			f, k := folderFor(t, c, Limits{})
			ticket, sealed, _ := reserveSealed(t, c, f, k, "file", []byte("data"))
			e := c.Upload(syncCtx, f.ID, ticket, bytes.NewReader(sealed))
			if !errors.Is(e, errDirectRefused) || strings.Contains(e.Error(), "DO-NOT-LEAK") {
				t.Fatal(e)
			}
			// The claimed ticket cancels like any other.
			if e = c.CancelUpload(syncCtx, f.ID, ticket.ID); e != nil {
				t.Fatal(e)
			}
		})
	}
	// Plain HTTP and loopback are refused unless tests allow them.
	for _, raw := range []string{"http://blobs.example.com/a", "https://127.0.0.1/a", "https://[::1]/a"} {
		if _, ok := blobMethodRequest(syncCtx, http.MethodPut, raw, nil, false); ok {
			t.Errorf("%s was allowed", raw)
		}
	}
}

func TestDirectUploadFailureIsTransient(t *testing.T) {
	ctx := syncCtx
	failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		http.Error(w, "slow down", http.StatusServiceUnavailable)
	}))
	defer failing.Close()
	e := putDirect(ctx, DirectUpload{URL: failing.URL + "/a?sig=DO-NOT-LEAK", Window: time.Minute}, 4, strings.NewReader("data"))
	if !errors.Is(e, errDirectFailed) || errors.Is(e, ErrDenied) || errors.Is(e, ErrQuota) || strings.Contains(e.Error(), "DO-NOT-LEAK") {
		t.Fatal(e)
	}
	// A transfer that outlasts its window stops, so it cannot land after the lease.
	release := make(chan struct{})
	stalled := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-release }))
	defer stalled.Close()
	defer close(release)
	e = putDirect(ctx, DirectUpload{URL: stalled.URL + "/a?sig=DO-NOT-LEAK", Window: 100 * time.Millisecond}, 1<<20, slowReader{})
	if !errors.Is(e, context.DeadlineExceeded) {
		t.Fatal(e)
	}
	// A body longer than the reservation never completes the PUT.
	var got atomic.Int64
	counting := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n, _ := io.Copy(io.Discard, r.Body)
		got.Store(n)
	}))
	defer counting.Close()
	if e = putDirect(ctx, DirectUpload{URL: counting.URL, Window: time.Minute}, 4, strings.NewReader("data+")); e == nil {
		t.Fatal("an oversize body was accepted")
	}
}

// slowReader yields a byte every 10ms, as a slow uplink would.
type slowReader struct{}

func (slowReader) Read(p []byte) (int, error) {
	time.Sleep(10 * time.Millisecond)
	p[0] = 'x'
	return 1, nil
}

// A failed PUT through a replica leaves the file pending, and the next pass
// sends it with a new ticket.
func TestDirectUploadReplicaRetries(t *testing.T) {
	s, _ := testServer(t)
	store := newUploadURLStore(t, s.Blobs)
	s.Blobs = store
	var through atomic.Int64
	c := directClients(t, s, true, &through)(owner)
	f, k := folderFor(t, c, Limits{})
	r := tempReplica(t, c, f, k, filepath.Join(t.TempDir(), "files"), "writer")
	writeLocal(t, r, "file", "retry me")
	store.short.Store(true)
	if e := r.Sync(syncCtx); e == nil {
		t.Fatal("a refused upload synced")
	}
	if len(remoteFiles(t, c, f, k)) != 0 {
		t.Fatal("published a refused upload")
	}
	store.short.Store(false)
	time.Sleep(20 * time.Millisecond) // the replica's retry interval
	if e := r.Sync(syncCtx); e != nil {
		t.Fatal(e)
	}
	if got := remoteFiles(t, c, f, k)["file"]; got != "retry me" {
		t.Fatal(got)
	}
}

// ticketCounter counts reservations and cancellations.
type ticketCounter struct {
	Client
	reserves, cancels atomic.Int64
}

func (c *ticketCounter) Reserve(ctx context.Context, id string, r UploadRequest) (Ticket, error) {
	c.reserves.Add(1)
	return c.Client.Reserve(ctx, id, r)
}
func (c *ticketCounter) CancelUpload(ctx context.Context, id, ticket string) error {
	c.cancels.Add(1)
	return c.Client.CancelUpload(ctx, id, ticket)
}

// A PUT that fails after the claim is retried on the same ticket: one
// reservation, nothing cancelled, nothing left charged.
func TestDirectUploadRetriesTheSameTicket(t *testing.T) {
	for _, httpMode := range []bool{false, true} {
		t.Run(fmt.Sprint(httpMode), func(t *testing.T) {
			s, _ := testServer(t)
			store := newUploadURLStore(t, s.Blobs)
			s.Blobs = store
			store.failCode = http.StatusServiceUnavailable
			var through atomic.Int64
			c := &ticketCounter{Client: directClients(t, s, httpMode, &through)(owner)}
			f, k := folderFor(t, c, Limits{})
			r := tempReplica(t, c, f, k, filepath.Join(t.TempDir(), "files"), "writer")
			writeLocal(t, r, "file", strings.Repeat("retry on the same ticket ", 1000))
			store.failPuts.Store(2)
			for attempt := range 2 {
				if e := r.Sync(syncCtx); !errors.Is(e, errDirectPending) {
					t.Fatal(attempt, e)
				}
				time.Sleep(20 * time.Millisecond) // the replica's retry interval
			}
			if e := r.Sync(syncCtx); e != nil {
				t.Fatal(e)
			}
			if c.reserves.Load() != 1 || c.cancels.Load() != 0 || store.signed.Load() != 3 || store.through.Load() != 0 {
				t.Fatalf("reserves %d, cancels %d, signed %d, through %d", c.reserves.Load(), c.cancels.Load(), store.signed.Load(), store.through.Load())
			}
			folder, _ := c.GetFolder(syncCtx, f.ID)
			if folder.Usage.Reserved != 0 || folder.Usage.GarbageRows != 0 || folder.Usage.Files != 1 {
				t.Fatal(folder.Usage)
			}
			// Content that changed meanwhile gives up the kept ticket.
			store.failPuts.Store(1)
			writeLocal(t, r, "file", "first")
			if e := r.Sync(syncCtx); !errors.Is(e, errDirectPending) {
				t.Fatal(e)
			}
			writeLocal(t, r, "file", "second")
			time.Sleep(20 * time.Millisecond)
			if e := r.Sync(syncCtx); e != nil {
				t.Fatal(e)
			}
			if c.reserves.Load() != 3 || c.cancels.Load() != 1 {
				t.Fatalf("reserves %d, cancels %d", c.reserves.Load(), c.cancels.Load())
			}
			if got := remoteFiles(t, c, f, k)["file"]; got != "second" {
				t.Fatal(got)
			}
		})
	}
}

// After the blob host refuses a URL or can't be reached, the client sends
// uploads through the authority for a while, starting with the claimed ticket.
func TestDirectUploadPausesAfterTheHostFails(t *testing.T) {
	for _, httpMode := range []bool{false, true} {
		for _, failure := range []string{"refused", "unreachable"} {
			t.Run(fmt.Sprint(httpMode, failure), func(t *testing.T) {
				s, _ := testServer(t)
				store := newUploadURLStore(t, s.Blobs)
				s.Blobs = store
				want := errDirectUnreachable
				if failure == "refused" {
					store.failCode = http.StatusForbidden
					store.failPuts.Store(1)
					want = errDirectRefused
				} else {
					gone := httptest.NewServer(http.NotFoundHandler())
					gone.Close()
					store.sign = func(string, string, int64) string { return gone.URL + "/blob?sig=DO-NOT-LEAK" }
				}
				var through atomic.Int64
				c := directClients(t, s, httpMode, &through)(owner)
				f, k := folderFor(t, c, Limits{})
				ticket, sealed, meta := reserveSealed(t, c, f, k, "file", []byte("paused"))
				e := c.Upload(syncCtx, f.ID, ticket, bytes.NewReader(sealed))
				if !errors.Is(e, want) || !errors.Is(e, errDirectPending) || strings.Contains(e.Error(), "DO-NOT-LEAK") {
					t.Fatal(e)
				}
				// The authority takes over the claimed ticket.
				if e = c.Upload(syncCtx, f.ID, ticket, bytes.NewReader(sealed)); e != nil {
					t.Fatal(e)
				}
				if _, e = c.Commit(syncCtx, f.ID, []Mutation{{PathID: ticket.PathID, TicketID: ticket.ID, Metadata: meta}}); e != nil {
					t.Fatal(e)
				}
				putRemote(t, c, f, k, "next", 0, []byte("also through"), 0600)
				if store.signed.Load() != 1 || store.through.Load() != 2 {
					t.Fatalf("signed %d, through %d", store.signed.Load(), store.through.Load())
				}
				tree := remoteFiles(t, c, f, k)
				if tree["file"] != "paused" || tree["next"] != "also through" {
					t.Fatal(tree)
				}
			})
		}
	}
}

// Settling is retried while the store can't say, and a claim that still
// can't settle stays pending on its ticket.
func TestDirectUploadDoneRetries(t *testing.T) {
	directSleep = func(context.Context, time.Duration) error { return nil }
	t.Cleanup(func() { directSleep = sleepFor })
	for _, httpMode := range []bool{false, true} {
		t.Run(fmt.Sprint(httpMode), func(t *testing.T) {
			s, _ := testServer(t)
			store := newUploadURLStore(t, s.Blobs)
			s.Blobs = store
			var through atomic.Int64
			c := directClients(t, s, httpMode, &through)(owner)
			f, k := folderFor(t, c, Limits{})
			store.failSize.Store(2)
			putRemote(t, c, f, k, "file", 0, []byte("settled on the third try"), 0600)
			if store.uploaded.Load() != 3 {
				t.Fatal(store.uploaded.Load())
			}
			ticket, sealed, meta := reserveSealed(t, c, f, k, "other", []byte("settled later"))
			store.failSize.Store(100)
			if e := c.Upload(syncCtx, f.ID, ticket, bytes.NewReader(sealed)); !errors.Is(e, errDirectPending) {
				t.Fatal(e)
			}
			store.failSize.Store(0)
			if e := c.Upload(syncCtx, f.ID, ticket, bytes.NewReader(sealed)); e != nil {
				t.Fatal(e)
			}
			if _, e := c.Commit(syncCtx, f.ID, []Mutation{{PathID: ticket.PathID, TicketID: ticket.ID, Metadata: meta}}); e != nil {
				t.Fatal(e)
			}
		})
	}
}

// A refused direct upload is not mistaken for a repeated one whose first copy
// stands, so Import never commits its retired ticket.
func TestImportFolderRefusedDirectUpload(t *testing.T) {
	for _, httpMode := range []bool{false, true} {
		t.Run(fmt.Sprint(httpMode), func(t *testing.T) {
			s, _ := testServer(t)
			store := newUploadURLStore(t, s.Blobs)
			s.Blobs = store
			var through atomic.Int64
			c := directClients(t, s, httpMode, &through)(owner)
			f, k := folderFor(t, c, Limits{})
			store.short.Store(true)
			got, err := runImport(t, c, f, k, []importFile{{path: "a", data: "refused by size"}})
			if !errors.Is(err, errStoredSize) || got["a"].State == ImportImported {
				t.Fatal("a refused upload was taken as stored", got, err)
			}
			store.short.Store(false)
			got, err = runImport(t, c, f, k, []importFile{{path: "a", data: "refused by size"}})
			if err != nil || got["a"].State != ImportImported {
				t.Fatal(got, err)
			}
		})
	}
}

// blockingReader hands over its bytes, then waits for release before EOF.
type blockingReader struct {
	r       io.Reader
	reached chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *blockingReader) Read(p []byte) (int, error) {
	n, e := b.r.Read(p)
	if e == io.EOF {
		b.once.Do(func() { close(b.reached); <-b.release })
	}
	return n, e
}

// A takeover through the authority keeps the claim's lease, so another
// authority on the same metadata doesn't retire it mid-stream.
func TestDirectUploadTakeoverKeepsTheClaimLease(t *testing.T) {
	ma, mb := openMetaPair(t)
	blobs := newUploadURLStore(t, NewMemoryBlobStore())
	a, b := NewServer(ma, blobs), NewServer(mb, blobs)
	b.wakes = newNotifications() // another process: a's publication is not live here
	var clock sync.Mutex
	now := time.Now()
	tick := func() time.Time { clock.Lock(); defer clock.Unlock(); return now }
	a.Now, b.Now = tick, tick
	c := a.Client(owner)
	f, k := folderFor(t, c, Limits{})
	ticket, sealed, meta := reserveSealed(t, c, f, k, "file", bytes.Repeat([]byte("x"), 4096))
	if d, e := a.UploadURL(syncCtx, owner, f.ID, ticket); e != nil || d.URL == "" {
		t.Fatal(d, e)
	}
	body := &blockingReader{r: bytes.NewReader(sealed), reached: make(chan struct{}), release: make(chan struct{})}
	done := make(chan error, 1)
	go func() { done <- a.Upload(syncCtx, owner, f.ID, ticket, body) }()
	<-body.reached
	clock.Lock()
	now = now.Add(6 * time.Minute)
	clock.Unlock()
	if e := b.CollectGarbage(syncCtx); e != nil {
		t.Fatal(e)
	}
	close(body.release)
	if e := <-done; e != nil {
		t.Fatal("the takeover was retired mid-stream:", e)
	}
	if _, e := c.Commit(syncCtx, f.ID, []Mutation{{PathID: ticket.PathID, TicketID: ticket.ID, Metadata: meta}}); e != nil {
		t.Fatal(e)
	}
}

func TestDirectUploadKeepsClaimsAcrossPassingFailures(t *testing.T) {
	live := syncCtx
	accepting := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { io.Copy(io.Discard, r.Body) }))
	defer accepting.Close()
	issued := func() (DirectUpload, error) { return DirectUpload{URL: accepting.URL, Window: time.Minute}, nil }
	never := func() error { t.Fatal("went through the authority"); return nil }
	// A lost answer to upload_url may hide a claim: keep the ticket. Busy may not.
	lost := func() (DirectUpload, error) { return DirectUpload{}, errLost }
	if e := uploadDirect(live, &directGate{}, Ticket{SealedSize: 4}, strings.NewReader("data"), lost, nil, never); !errors.Is(e, errDirectPending) {
		t.Fatal(e)
	}
	busy := func() (DirectUpload, error) { return DirectUpload{}, ErrBusy }
	if e := uploadDirect(live, &directGate{}, Ticket{SealedSize: 4}, strings.NewReader("data"), busy, nil, never); errors.Is(e, errDirectPending) || !errors.Is(e, ErrBusy) {
		t.Fatal(e)
	}
	// ErrInvalid from settling, as from an older authority, is no "stored already".
	invalid := func() error { return ErrInvalid }
	e := uploadDirect(live, &directGate{}, Ticket{SealedSize: 4}, strings.NewReader("data"), issued, invalid, never)
	if !errors.Is(e, errDirectPending) || errors.Is(e, ErrInvalid) {
		t.Fatal(e)
	}
	// A deadline the authority reports is passing; this caller's own is final.
	directSleep = func(context.Context, time.Duration) error { return nil }
	t.Cleanup(func() { directSleep = sleepFor })
	var settles atomic.Int64
	remote := func() error { settles.Add(1); return context.DeadlineExceeded }
	if e := uploadDirect(live, &directGate{}, Ticket{SealedSize: 4}, strings.NewReader("data"), issued, remote, never); !errors.Is(e, errDirectPending) || settles.Load() != int64(len(directDoneWaits)+1) {
		t.Fatal(e, settles.Load())
	}
	cancelled, cancel := context.WithCancel(live)
	cancel()
	if directPassing(cancelled, errLost) || !directPassing(live, context.Canceled) {
		t.Fatal("cancellation judged by the wrong context")
	}
}

// A transfer its window cut short sends the next uploads through the authority.
func TestDirectUploadWindowTimeoutPauses(t *testing.T) {
	release := make(chan struct{})
	stalled := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-release }))
	defer stalled.Close()
	defer close(release)
	gate := &directGate{}
	issue := func() (DirectUpload, error) {
		return DirectUpload{URL: stalled.URL, Window: 100 * time.Millisecond}, nil
	}
	e := uploadDirect(syncCtx, gate, Ticket{SealedSize: 1 << 20}, slowReader{}, issue, nil, nil)
	if !errors.Is(e, context.DeadlineExceeded) || !errors.Is(e, errDirectPending) || gate.open() {
		t.Fatal(e, gate.open())
	}
}

func TestReplicaKeepsPendingUploadsWithinTheirWindow(t *testing.T) {
	r := &Replica{}
	hash := [32]byte{1}
	past, future := time.Now().Add(-time.Second), time.Now().Add(time.Minute)
	for n := range maxPendingUploads {
		if !r.keepPending(fmt.Sprint(n), UploadRequest{}, hash, Ticket{}, &pendingError{errLost, future}) {
			t.Fatal("refused below the cap", n)
		}
	}
	if r.keepPending("over", UploadRequest{}, hash, Ticket{}, &pendingError{errLost, future}) {
		t.Fatal("kept beyond the cap")
	}
	for p, kept := range r.pendingUploads {
		kept.until = past
		r.pendingUploads[p] = kept
	}
	if !r.keepPending("fresh", UploadRequest{}, hash, Ticket{}, &pendingError{errLost, future}) || len(r.pendingUploads) != 1 {
		t.Fatal("expired entries held the cap", len(r.pendingUploads))
	}
	if r.keepPending("lapsed", UploadRequest{}, hash, Ticket{}, &pendingError{errLost, past}) || r.keepPending("plain", UploadRequest{}, hash, Ticket{}, errLost) {
		t.Fatal("kept a ticket with no standing claim")
	}
}
