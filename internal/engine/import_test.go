package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

const importSession = "0123456789abcdef0123456789abcdef"

// importFault wraps a client to lose responses and count calls.
type importFault struct {
	Client
	mu            sync.Mutex
	loseReserve   int // lose this many Reserve responses after they land
	loseCommit    int // lose this many Commit responses after they land
	repeatCommit  int // send this many Commits twice, answering the second (a retrying transport)
	expireCommit  int // advance the clock past expiry before this many Commits
	advance       func()
	reserves      int
	commits       int
	commitPaths   int
	failUploadNth int // fail the nth Upload after its bytes land, then stop the import
	uploads       int
	refuseCommits int    // answer this many Commits ErrQuota without committing
	refuseNth     int    // answer the nth Commit ErrQuota without committing
	invalidCommit int    // send this many Commits with metadata the server refuses
	conflictPath  string // answer the first Commit with a conflict on this path ID
	failCancels   int    // fail this many CancelUploads without cancelling
	calls         int
}

func (f *importFault) CancelUpload(ctx context.Context, id, ticket string) error {
	f.mu.Lock()
	fail := f.failCancels > 0
	if fail {
		f.failCancels--
	}
	f.mu.Unlock()
	if fail {
		return errLost
	}
	return f.Client.CancelUpload(ctx, id, ticket)
}

func (f *importFault) exportPage(ctx context.Context, id string, version uint64, page string) (Delta, error) {
	return f.Client.(exportPageReader).exportPage(ctx, id, version, page)
}

var errLost = errors.New("response lost")

func (f *importFault) Reserve(ctx context.Context, id string, r UploadRequest) (Ticket, error) {
	t, err := f.Client.Reserve(ctx, id, r)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reserves++
	if err == nil && f.loseReserve > 0 {
		f.loseReserve--
		return Ticket{}, errLost
	}
	return t, err
}

func (f *importFault) Upload(ctx context.Context, id string, t Ticket, r io.Reader) error {
	err := f.Client.Upload(ctx, id, t, r)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.uploads++
	if err == nil && f.failUploadNth == f.uploads {
		return errLost
	}
	return err
}

func (f *importFault) Commit(ctx context.Context, id string, m []Mutation) (Delta, error) {
	f.mu.Lock()
	f.calls++
	if f.refuseCommits > 0 || f.calls == f.refuseNth {
		if f.refuseCommits > 0 {
			f.refuseCommits--
		}
		f.mu.Unlock()
		return Delta{}, ErrQuota
	}
	if pid := f.conflictPath; pid != "" {
		f.conflictPath = ""
		f.mu.Unlock()
		return Delta{}, &ConflictError{Paths: []string{pid}}
	}
	expire := f.expireCommit > 0
	if expire {
		f.expireCommit--
	}
	repeat := f.repeatCommit > 0
	if repeat {
		f.repeatCommit--
	}
	if f.invalidCommit > 0 {
		f.invalidCommit--
		m = slices.Clone(m)
		for i := range m {
			m[i].Metadata = m[i].Metadata[:1]
		}
	}
	f.mu.Unlock()
	if expire {
		f.advance()
	}
	d, err := f.Client.Commit(ctx, id, m)
	if repeat && err == nil {
		d, err = f.Client.Commit(ctx, id, m)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.commits++
	if err == nil {
		f.commitPaths += len(m)
	}
	if err == nil && f.loseCommit > 0 {
		f.loseCommit--
		return Delta{}, errLost
	}
	return d, err
}

type importFile struct {
	path string
	dir  bool
	data string
	open func(context.Context) (io.ReadCloser, error)
	size int64 // when set, the declared size differs from data
}

func entriesOf(files []importFile) func(context.Context) (ImportEntry, bool, error) {
	i := 0
	return func(context.Context) (ImportEntry, bool, error) {
		if i == len(files) {
			return ImportEntry{}, false, nil
		}
		f := files[i]
		i++
		e := ImportEntry{Path: f.path, Directory: f.dir}
		if !f.dir {
			e.Size = int64(len(f.data))
			if f.size != 0 {
				e.Size = f.size
			}
			data := f.data
			e.Open = f.open
			if e.Open == nil {
				e.Open = func(context.Context) (io.ReadCloser, error) { return io.NopCloser(strings.NewReader(data)), nil }
			}
		}
		return e, true, nil
	}
}

type importResults map[string]ImportOutcome

func (r importResults) record(t *testing.T) func(string, ImportOutcome) error {
	return func(p string, o ImportOutcome) error {
		if _, ok := r[p]; ok {
			t.Fatalf("result twice for %q", p)
		}
		r[p] = o
		return nil
	}
}

func runImport(t *testing.T, c Client, f Folder, k FolderKey, files []importFile) (importResults, error) {
	t.Helper()
	got := importResults{}
	err := ImportFolder(context.Background(), c, f.ID, k, importSession, entriesOf(files), got.record(t))
	return got, err
}

func exportTree(t *testing.T, c Client, f Folder, k FolderKey) map[string]string {
	t.Helper()
	out := map[string]string{}
	err := ExportFolder(context.Background(), c, f.ID, k, func(m FileMetadata, write func(io.Writer) error) error {
		if m.Directory {
			out[m.Path] = fmt.Sprintf("dir %o", m.Mode)
			return nil
		}
		var b bytes.Buffer
		if err := write(&b); err != nil {
			return err
		}
		out[m.Path] = fmt.Sprintf("%o %s", m.Mode, b.String())
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func eachTransport(t *testing.T, run func(t *testing.T, s *Server, c Client)) {
	for _, httpMode := range []bool{false, true} {
		t.Run(fmt.Sprintf("http=%v", httpMode), func(t *testing.T) {
			s, _ := testServer(t)
			c := clients(t, s, httpMode)(Principal{"tenant", "owner"})
			run(t, s, c)
		})
	}
}

func wantStates(t *testing.T, got importResults, want map[string]string) {
	t.Helper()
	for p, w := range want {
		o, ok := got[p]
		if !ok {
			t.Fatalf("%q has no result; got %v", p, got)
		}
		if o.State+":"+o.Reason != w && o.State != w {
			t.Fatalf("%q = %+v, want %s", p, o, w)
		}
	}
	if len(got) != len(want) {
		t.Fatalf("results %v, want %v", got, want)
	}
}

func TestImportFolderRoundTripsATreeAndAdoptsOnRerun(t *testing.T) {
	eachTransport(t, func(t *testing.T, s *Server, c Client) {
		f, k := folderFor(t, c, Limits{})
		files := []importFile{
			{path: "empty", dir: true},
			{path: "A.txt", data: "upper"},
			{path: "a.txt", data: "lower"},
			{path: "bin", dir: true},
			{path: "bin/run.sh", data: "#!/bin/sh\n"},
			{path: "big.bin", data: strings.Repeat("x", 3*ChunkSize+7)},
		}
		for i := range 520 {
			files = append(files, importFile{path: fmt.Sprintf("many/%03d", i), data: fmt.Sprint(i)})
		}
		files = append([]importFile{{path: "many", dir: true}}, files...)
		got, err := runImport(t, c, f, k, files)
		if err != nil {
			t.Fatal(err)
		}
		want := map[string]string{}
		for _, file := range files {
			want[file.path] = ImportImported
		}
		wantStates(t, got, want)
		tree := exportTree(t, c, f, k)
		if len(tree) != len(files) || tree["empty"] != "dir 755" || tree["A.txt"] != "644 upper" || tree["a.txt"] != "644 lower" || tree["bin/run.sh"] != "644 #!/bin/sh\n" || tree["many/519"] != "644 519" {
			t.Fatalf("exported %d paths: %v %v %v", len(tree), tree["empty"], tree["A.txt"], tree["bin/run.sh"])
		}
		again, err := runImport(t, c, f, k, files)
		if err != nil {
			t.Fatal(err)
		}
		for p := range want {
			want[p] = ImportAlready
		}
		wantStates(t, again, want)
		if after := exportTree(t, c, f, k); fmt.Sprint(after) != fmt.Sprint(tree) {
			t.Fatal("a rerun changed the tree")
		}
	})
}

func TestImportFolderNeverAdoptsByLengthAlone(t *testing.T) {
	eachTransport(t, func(t *testing.T, s *Server, c Client) {
		f, k := folderFor(t, c, Limits{})
		put(t, c, f, k, "same.txt", 0, []byte("abcdef"))
		put(t, c, f, k, "other.txt", 0, []byte("abcdef"))
		before, _ := c.GetFolder(context.Background(), f.ID)
		for range 2 { // and again, as after a restart
			got, err := runImport(t, c, f, k, []importFile{{path: "same.txt", data: "abcdef"}, {path: "other.txt", data: "ABCDEF"}, {path: "short.txt", data: "x"}, {path: "other.txt/child", data: "x"}})
			if err != nil {
				t.Fatal(err)
			}
			if got["same.txt"].State != ImportAlready || got["other.txt"].Reason != importReasonDifferent || got["other.txt/child"].Reason != importReasonUnderFile {
				t.Fatal(got)
			}
		}
		tree := exportTree(t, c, f, k)
		if tree["other.txt"] != "600 abcdef" {
			t.Fatalf("overwrote a live file: %q", tree["other.txt"])
		}
		after, _ := c.GetFolder(context.Background(), f.ID)
		if after.Version != before.Version+1 { // only short.txt's commit
			t.Fatalf("version %d → %d", before.Version, after.Version)
		}
	})
}

func TestImportFolderRefusesFileDirectoryClashesAndBadNames(t *testing.T) {
	eachTransport(t, func(t *testing.T, s *Server, c Client) {
		f, k := folderFor(t, c, Limits{})
		put(t, c, f, k, "live", 0, []byte("file"))
		bad := []string{"", "/abs", "a/../b", "./a", "a/", "a\\b", "a:b", "nul.txt", "COM1", "x/.drivesync-state", "end.", "end ", "q?", "a//b", "tab\tname", string([]byte{0xff}), strings.Repeat("n", 256)}
		files := []importFile{
			{path: "live/child", data: "x"},
			{path: "live", dir: true},
			{path: "planned", data: "file"},
			{path: "planned/child", data: "x"},
			{path: "planned", dir: true},
			{path: "dir", dir: true},
			{path: "dir", data: "file"},
		}
		for _, b := range bad {
			files = append(files, importFile{path: b, data: "x"})
		}
		got := importResults{}
		twice := map[string][]string{}
		err := ImportFolder(context.Background(), c, f.ID, k, importSession, entriesOf(files), func(p string, o ImportOutcome) error {
			if p == "planned" || p == "dir" {
				twice[p] = append(twice[p], o.State+":"+o.Reason)
				sort.Strings(twice[p])
				return nil
			}
			got[p] = o
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range []string{"planned", "dir"} {
			if fmt.Sprint(twice[p]) != fmt.Sprint([]string{"imported:", "rejected:" + importReasonOccupied}) {
				t.Fatal(p, twice[p])
			}
		}
		want := map[string]string{
			"live/child":    "rejected:" + importReasonUnderFile,
			"live":          "rejected:" + importReasonOccupied,
			"planned":       "imported",
			"planned/child": "rejected:" + importReasonUnderFile,
			"dir":           "imported",
		}
		for p, w := range want {
			if p == "planned" || p == "dir" {
				continue
			}
			if o := got[p]; o.State+":"+o.Reason != w {
				t.Fatalf("%q = %+v", p, o)
			}
		}
		for _, b := range bad {
			if o := got[b]; o.Reason != importReasonName {
				t.Fatalf("%q = %+v", b, o)
			}
		}
		tree := exportTree(t, c, f, k)
		if tree["planned"] != "644 file" || tree["dir"] != "dir 755" || len(tree) != 3 {
			t.Fatal(tree)
		}
	})
}

func TestImportFolderRecoversLostResponses(t *testing.T) {
	eachTransport(t, func(t *testing.T, s *Server, c Client) {
		f, k := folderFor(t, c, Limits{})
		files := []importFile{{path: "one", data: "1"}, {path: "two", data: "2"}}
		// A lost Reserve: the rerun reserves again in the same session, and no Busy.
		fault := &importFault{Client: c, loseReserve: 1}
		if _, err := runImport(t, fault, f, k, files); !errors.Is(err, errLost) {
			t.Fatal(err)
		}
		sleeps := 0
		importSleep = func(context.Context, time.Duration) error { sleeps++; return nil }
		defer func() { importSleep = defaultImportSleep }()
		got, err := runImport(t, c, f, k, files)
		if err != nil || sleeps != 0 {
			t.Fatal(got, err, sleeps)
		}
		wantStates(t, got, map[string]string{"one": ImportImported, "two": ImportImported})

		// A crash between Upload and Commit: the rerun writes it.
		fault = &importFault{Client: c, failUploadNth: 1}
		if _, err := runImport(t, fault, f, k, []importFile{{path: "three", data: "3"}}); !errors.Is(err, errLost) {
			t.Fatal(err)
		}
		got, err = runImport(t, c, f, k, []importFile{{path: "three", data: "3"}})
		if err != nil || sleeps != 0 {
			t.Fatal(got, err)
		}
		wantStates(t, got, map[string]string{"three": ImportImported})

		// A lost Commit response: no result for it, and the rerun adopts it.
		fault = &importFault{Client: c, loseCommit: 1}
		got, err = runImport(t, fault, f, k, []importFile{{path: "four", data: "4"}})
		if !errors.Is(err, errLost) || len(got) != 0 {
			t.Fatal(got, err)
		}
		got, err = runImport(t, c, f, k, []importFile{{path: "four", data: "4"}})
		if err != nil {
			t.Fatal(err)
		}
		wantStates(t, got, map[string]string{"four": ImportAlready})

		// A retrying transport sends the Commit twice: our BlobID at the path means it landed.
		fault = &importFault{Client: c, repeatCommit: 1}
		got, err = runImport(t, fault, f, k, []importFile{{path: "five", data: "5"}, {path: "six", data: "6"}})
		if err != nil {
			t.Fatal(err)
		}
		wantStates(t, got, map[string]string{"five": ImportImported, "six": ImportImported})
	})
}

var defaultImportSleep = importSleep

func TestImportFolderReservesAnExpiredTicketOnce(t *testing.T) {
	eachTransport(t, func(t *testing.T, s *Server, c Client) {
		var mu sync.Mutex
		now := time.Now()
		s.Now = func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
		advance := func() { mu.Lock(); now = now.Add(time.Hour); mu.Unlock() }
		f, k := folderFor(t, c, Limits{})
		fault := &importFault{Client: c, expireCommit: 1, advance: advance}
		got, err := runImport(t, fault, f, k, []importFile{{path: "late", data: "x"}})
		if err != nil {
			t.Fatal(err)
		}
		wantStates(t, got, map[string]string{"late": ImportImported})
		fault = &importFault{Client: c, expireCommit: 2, advance: advance}
		got, err = runImport(t, fault, f, k, []importFile{{path: "later", data: "x"}})
		if err != nil {
			t.Fatal(err)
		}
		wantStates(t, got, map[string]string{"later": "rejected:" + importReasonExpiring})
		if tree := exportTree(t, c, f, k); len(tree) != 1 {
			t.Fatal(tree)
		}
	})
}

func TestImportFolderWaitsOnceForAnotherSession(t *testing.T) {
	eachTransport(t, func(t *testing.T, s *Server, c Client) {
		f, k := folderFor(t, c, Limits{})
		pid, _ := PathID(k, f.ID, "held")
		if _, err := c.Reserve(context.Background(), f.ID, UploadRequest{SessionID: strings.Repeat("f", 32), PathID: pid, SealedSize: SealedSize(1)}); err != nil {
			t.Fatal(err)
		}
		sleeps := 0
		importSleep = func(_ context.Context, d time.Duration) error {
			if d != ImportBusyWait {
				t.Fatal(d)
			}
			sleeps++
			return nil
		}
		defer func() { importSleep = defaultImportSleep }()
		got, err := runImport(t, c, f, k, []importFile{{path: "held", data: "x"}, {path: "free", data: "y"}})
		if err != nil || sleeps != 1 {
			t.Fatal(got, err, sleeps)
		}
		wantStates(t, got, map[string]string{"held": "rejected:" + importReasonBusy, "free": ImportImported})
	})
}

func TestImportFolderLimits(t *testing.T) {
	eachTransport(t, func(t *testing.T, s *Server, c Client) {
		f, k := folderFor(t, c, Limits{MaxFileBytes: SealedSize(10)})
		got, err := runImport(t, c, f, k, []importFile{{path: "small", data: "x"}, {path: "large", data: strings.Repeat("l", 11)}, {path: "after", data: "y"}})
		if err != nil {
			t.Fatal(err)
		}
		wantStates(t, got, map[string]string{"small": ImportImported, "large": "rejected:" + importReasonFileLimit, "after": ImportImported})

		s.Quotas = QuotaFunc(func(context.Context, Principal) (Quota, error) { return Quota{MaxTotalBytes: 2000}, nil })
		g, k2 := folderFor(t, c, Limits{})
		got, err = runImport(t, c, g, k2, []importFile{{path: "fits", data: "x"}, {path: "too big", data: strings.Repeat("b", 4000)}})
		var limit *LimitError
		if !errors.As(err, &limit) || limit.Limit != "owner bytes" {
			t.Fatal(got, err)
		}
	})
}

func TestImportFolderRefusesAWrongKey(t *testing.T) {
	eachTransport(t, func(t *testing.T, s *Server, c Client) {
		f, _ := folderFor(t, c, Limits{})
		got, err := runImport(t, c, f, NewFolderKey(), []importFile{{path: "x", data: "x"}})
		if !errors.Is(err, ErrKey) || len(got) != 0 {
			t.Fatal(got, err)
		}
	})
}

type importStream struct {
	r     io.Reader
	final []byte // bytes returned by the read after r's end
	err   error  // the final read's error instead of EOF
}

func (s *importStream) Read(p []byte) (int, error) {
	n, err := s.r.Read(p)
	if err == io.EOF {
		if len(s.final) > 0 {
			n = copy(p, s.final)
			s.final = nil
			return n, nil
		}
		if s.err != nil {
			return 0, s.err
		}
	}
	return n, err
}
func (s *importStream) Close() error { return nil }

func TestImportFolderRejectsStreamsThatDontMatch(t *testing.T) {
	eachTransport(t, func(t *testing.T, s *Server, c Client) {
		f, k := folderFor(t, c, Limits{})
		put(t, c, f, k, "live", 0, []byte("abc"))
		before, _ := c.GetFolder(context.Background(), f.ID)
		changed := errors.New("changed")
		open := func(data string, final []byte, err error) func(context.Context) (io.ReadCloser, error) {
			return func(context.Context) (io.ReadCloser, error) {
				return &importStream{r: strings.NewReader(data), final: final, err: err}, nil
			}
		}
		got, err := runImport(t, c, f, k, []importFile{
			{path: "long", data: "abc", open: open("abc", []byte("d"), nil)},
			{path: "short", data: "abc", size: 4},
			{path: "changed", data: "abc", open: open("abc", nil, changed)},
			{path: "live", data: "abc", open: open("abc", nil, changed)},
		})
		if err != nil {
			t.Fatal(err)
		}
		bytesReason := "rejected:" + importReasonBytes
		wantStates(t, got, map[string]string{"long": bytesReason, "short": bytesReason, "changed": bytesReason, "live": bytesReason})
		if after, _ := c.GetFolder(context.Background(), f.ID); after.Version != before.Version {
			t.Fatal("committed a stream that didn't match")
		}
	})
}

func TestImportFolderStopsOnAResultErrorAndAResumeFinishes(t *testing.T) {
	eachTransport(t, func(t *testing.T, s *Server, c Client) {
		f, k := folderFor(t, c, Limits{})
		files := []importFile{{path: "bad name.", data: "x"}, {path: "one", data: "1"}, {path: "two", data: "2"}}
		stop := errors.New("stop")
		calls := 0
		err := ImportFolder(context.Background(), c, f.ID, k, importSession, entriesOf(files), func(string, ImportOutcome) error {
			calls++
			return stop
		})
		if !errors.Is(err, stop) || calls != 1 {
			t.Fatal(err, calls)
		}
		got, err := runImport(t, c, f, k, files)
		if err != nil {
			t.Fatal(err)
		}
		wantStates(t, got, map[string]string{"bad name.": "rejected:" + importReasonName, "one": ImportImported, "two": ImportImported})
	})
}

func TestImportFolderReportsOnlyFinalOutcomes(t *testing.T) {
	eachTransport(t, func(t *testing.T, s *Server, c Client) {
		f, k := folderFor(t, c, Limits{})
		fault := &importFault{Client: c}
		var order []string
		err := ImportFolder(context.Background(), fault, f.ID, k, importSession, entriesOf([]importFile{{path: "a", data: "1"}, {path: "b", data: "2"}}), func(p string, o ImportOutcome) error {
			if fault.commits == 0 {
				t.Fatalf("result for %q before its commit", p)
			}
			order = append(order, p)
			return nil
		})
		if err != nil || len(order) != 2 {
			t.Fatal(err, order)
		}
	})
}

func TestPreparedFolderCreation(t *testing.T) {
	eachTransport(t, func(t *testing.T, s *Server, c Client) {
		ctx := context.Background()
		ch, err := c.PrepareFolder(ctx)
		if err != nil {
			t.Fatal(err)
		}
		k := NewFolderKey()
		other, _ := c.PrepareFolder(ctx)
		if _, err := c.CreateFolder(ctx, FolderSpec{ID: ch.ID, CreationProof: ch.Proof, Name: "x", KeyCheck: KeyCheck(k, other.ID)}); !errors.Is(err, ErrInvalid) {
			t.Fatal(err)
		}
		if _, err := c.CreateFolder(ctx, FolderSpec{ID: ch.ID, CreationProof: ch.Proof, Name: "x", KeyCheck: KeyCheck(k, ch.ID)}); err != nil {
			t.Fatal(err)
		}
		if _, err := c.CreateFolder(ctx, FolderSpec{ID: ch.ID, CreationProof: ch.Proof, Name: "y", KeyCheck: KeyCheck(k, ch.ID)}); !errors.Is(err, ErrConflict) {
			t.Fatal(err)
		}
		s.Now = func() time.Time { return time.Now().Add(6 * time.Minute) }
		if _, err := c.CreateFolder(ctx, FolderSpec{ID: other.ID, CreationProof: other.Proof, Name: "z", KeyCheck: KeyCheck(k, other.ID)}); !errors.Is(err, ErrInvalid) {
			t.Fatal(err)
		}
	})
}

// An import stopped by a refused commit leaves no path held: every ticket
// it reserved and didn't commit is retired, including entries a quota split
// never reached and one uploaded while an older batch's flush failed, so
// another session reserves them at once.
func TestImportFolderReleasesEveryUncommittedTicket(t *testing.T) {
	for name, tc := range map[string]struct {
		refuse int
		near   bool
	}{
		"a quota split stops at its first entry": {refuse: 2},
		"an older batch's flush fails":           {refuse: 1, near: true},
	} {
		t.Run(name, func(t *testing.T) {
			eachTransport(t, func(t *testing.T, s *Server, c Client) {
				f, k := folderFor(t, c, Limits{})
				if tc.near {
					// The first ticket is about to expire when the second is queued.
					importNow = func() time.Time { return time.Now().Add(24 * time.Hour) }
					defer func() { importNow = time.Now }()
				}
				fault := &importFault{Client: c, refuseCommits: tc.refuse}
				got, err := runImport(t, fault, f, k, []importFile{{path: "a", data: "x"}, {path: "b", data: "y"}, {path: "c", data: "z"}})
				if !errors.Is(err, ErrQuota) {
					t.Fatal(got, err)
				}
				for _, path := range []string{"a", "b", "c"} {
					pid, _ := PathID(k, f.ID, path)
					if _, err := c.Reserve(context.Background(), f.ID, UploadRequest{SessionID: strings.Repeat("f", 32), PathID: pid, SealedSize: SealedSize(1)}); err != nil {
						t.Fatalf("%s stayed held: %v", path, err)
					}
				}
			})
		})
	}
	// The server refuses a batch it can't commit: it rolled back, so its
	// tickets are this import's to cancel, never left in doubt.
	t.Run("the server refuses the commit", func(t *testing.T) {
		eachTransport(t, func(t *testing.T, s *Server, c Client) {
			f, k := folderFor(t, c, Limits{})
			fault := &importFault{Client: c, invalidCommit: 1}
			got, err := runImport(t, fault, f, k, []importFile{{path: "a", data: "x"}, {path: "b", data: "y"}})
			if !errors.Is(err, ErrInvalid) {
				t.Fatal(got, err)
			}
			for _, path := range []string{"a", "b"} {
				pid, _ := PathID(k, f.ID, path)
				if _, err := c.Reserve(context.Background(), f.ID, UploadRequest{SessionID: strings.Repeat("f", 32), PathID: pid, SealedSize: SealedSize(1)}); err != nil {
					t.Fatalf("%s stayed held: %v", path, err)
				}
			}
		})
	})
	// A conflicting path whose cancel fails is still cancelled before the import
	// returns.
	t.Run("a conflict's cancel fails", func(t *testing.T) {
		eachTransport(t, func(t *testing.T, s *Server, c Client) {
			f, k := folderFor(t, c, Limits{})
			pid, _ := PathID(k, f.ID, "a")
			fault := &importFault{Client: c, conflictPath: pid, failCancels: 1}
			got, err := runImport(t, fault, f, k, []importFile{{path: "a", data: "x"}, {path: "b", data: "y"}})
			if err != nil || got["a"].State != ImportRejected || got["b"].State != ImportImported {
				t.Fatal(got, err)
			}
			if _, err := c.Reserve(context.Background(), f.ID, UploadRequest{SessionID: strings.Repeat("f", 32), PathID: pid, SealedSize: SealedSize(1)}); err != nil {
				t.Fatalf("a stayed held: %v", err)
			}
		})
	})
	// An expired entry's second ticket is released when its own commit fails.
	t.Run("a rewrite's commit fails", func(t *testing.T) {
		eachTransport(t, func(t *testing.T, s *Server, c Client) {
			var mu sync.Mutex
			now := time.Now()
			s.Now = func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
			advance := func() { mu.Lock(); now = now.Add(time.Hour); mu.Unlock() }
			f, k := folderFor(t, c, Limits{})
			fault := &importFault{Client: c, expireCommit: 1, advance: advance, refuseNth: 2}
			got, err := runImport(t, fault, f, k, []importFile{{path: "late", data: "x"}})
			if !errors.Is(err, ErrQuota) {
				t.Fatal(got, err)
			}
			pid, _ := PathID(k, f.ID, "late")
			if _, err := c.Reserve(context.Background(), f.ID, UploadRequest{SessionID: strings.Repeat("f", 32), PathID: pid, SealedSize: SealedSize(1)}); err != nil {
				t.Fatalf("the rewrite stayed held: %v", err)
			}
		})
	})
}

// A reply that arrives unreadable, such as a proxy's error page, is no verdict:
// the commit may have landed, so it is never mistaken for a refusal.
func TestAnUnreadableReplyIsNoRefusal(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = io.WriteString(w, "<html>bad gateway</html>")
	}))
	defer srv.Close()
	_, err := (&HTTPClient{BaseURL: srv.URL}).Commit(context.Background(), "f", nil)
	if err == nil || commitRefused(err) {
		t.Fatal(err)
	}
}
