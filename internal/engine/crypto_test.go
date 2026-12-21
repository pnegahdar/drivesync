package engine

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"github.com/zeebo/blake3"
	"io"
	"strings"
	"testing"
)

func hashBytes(b []byte) string { s := blake3.Sum256(b); return fmt.Sprintf("%x", s[:]) }
func TestCryptoIntegrity(t *testing.T) {
	k := NewFolderKey()
	f, b := randomID(), randomID()
	pid, _ := PathID(k, f, "file")
	data := bytes.Repeat([]byte("x"), ChunkSize*2+19)
	var sealed bytes.Buffer
	if e := SealContent(&sealed, bytes.NewReader(data), k, f, b, pid); e != nil {
		t.Fatal(e)
	}
	orig := sealed.Bytes()
	if int64(len(orig)) != SealedSize(int64(len(data))) {
		t.Fatal("size")
	}
	var out bytes.Buffer
	if e := OpenContent(&out, bytes.NewReader(orig), k, f, b, pid); e != nil || !bytes.Equal(out.Bytes(), data) {
		t.Fatal(e)
	}
	firstEnd := 20 + 5 + int(binary.BigEndian.Uint32(orig[20:24]))
	secondEnd := firstEnd + 5 + int(binary.BigEndian.Uint32(orig[firstEnd:firstEnd+4]))
	reordered := append([]byte(nil), orig[:20]...)
	reordered = append(reordered, orig[firstEnd:secondEnd]...)
	reordered = append(reordered, orig[20:firstEnd]...)
	reordered = append(reordered, orig[secondEnd:]...)
	tamper := append([]byte(nil), orig...)
	tamper[30] ^= 1
	for name, blob := range map[string][]byte{"tampered": tamper, "truncated": orig[:len(orig)-21], "reordered": reordered, "extended": append(append([]byte(nil), orig...), 0)} {
		t.Run(name, func(t *testing.T) {
			expected := ErrIntegrity
			if name == "truncated" {
				expected = io.ErrUnexpectedEOF
			}
			if e := OpenContent(&bytes.Buffer{}, bytes.NewReader(blob), k, f, b, pid); !errors.Is(e, expected) {
				t.Fatal(e)
			}
		})
	}
	for _, args := range []struct {
		k       FolderKey
		f, b, p string
	}{{NewFolderKey(), f, b, pid}, {k, randomID(), b, pid}, {k, f, randomID(), pid}, {k, f, b, strings.Repeat("a", 64)}} {
		if e := OpenContent(&bytes.Buffer{}, bytes.NewReader(orig), args.k, args.f, args.b, args.p); e != ErrIntegrity {
			t.Fatal(e)
		}
	}
	if CheckKey(NewFolderKey(), KeyCheck(k, randomID())) != ErrKey {
		t.Fatal("key check")
	}
	m := FileMetadata{Path: "file", BlobID: b, Size: int64(len(data)), Mode: 0600, Hash: hashBytes(data)}
	meta, e := SealMetadata(k, f, pid, m)
	if e != nil {
		t.Fatal(e)
	}
	row := Row{FolderID: f, PathID: pid, BlobID: b, Metadata: meta}
	if _, e = OpenMetadata(k, f, row); e != nil {
		t.Fatal(e)
	}
	for _, bad := range []Row{{FolderID: randomID(), PathID: pid, BlobID: b, Metadata: meta}, {FolderID: f, PathID: strings.Repeat("b", 64), BlobID: b, Metadata: meta}, {FolderID: f, PathID: pid, BlobID: randomID(), Metadata: meta}, {FolderID: f, PathID: pid, BlobID: b, Metadata: meta[:len(meta)-1]}} {
		if _, e = OpenMetadata(k, f, bad); e != ErrIntegrity {
			t.Fatal(e)
		}
	}
	if _, e = OpenMetadata(NewFolderKey(), f, row); e != ErrIntegrity {
		t.Fatal(e)
	}
}
func TestPaths(t *testing.T) {
	for _, p := range []string{"../x", "a/../x", "/abs", "a//b", "C:\\x", "x\x00y", "CON.txt", "a/NUL", "foo.", "a/./b", ".drivesyncignore", "a\\b", "a:stream", "<bad>"} {
		if _, e := NormalizePath(p); e == nil {
			t.Errorf("accepted %q", p)
		}
	}
	for _, p := range []string{"a", "a/b.txt", "é/你好.md"} {
		if n, e := NormalizePath(p); e != nil || n != p {
			t.Errorf("%q: %v", p, e)
		}
	}
}

func TestMetadataAEADCrossFolder(t *testing.T) {
	k := NewFolderKey()
	a, b := randomID(), randomID()
	pid, _ := PathID(k, a, "file")
	blob := randomID()
	meta, e := SealMetadata(k, a, pid, FileMetadata{Path: "file", BlobID: blob, Mode: 0600})
	if e != nil {
		t.Fatal(e)
	}
	if _, e = OpenMetadata(k, b, Row{FolderID: b, PathID: pid, BlobID: blob, Metadata: meta}); e != ErrIntegrity {
		t.Fatal(e)
	}
}

func TestRepeatedBlobIDsUseIndependentStreamKeys(t *testing.T) {
	key := NewFolderKey()
	folder, blob := randomID(), randomID()
	pid, _ := PathID(key, folder, "file")
	var a, b bytes.Buffer
	if e := SealContent(&a, bytes.NewBufferString("one"), key, folder, blob, pid); e != nil {
		t.Fatal(e)
	}
	if e := SealContent(&b, bytes.NewBufferString("two"), key, folder, blob, pid); e != nil {
		t.Fatal(e)
	}
	if bytes.Equal(a.Bytes()[:20], b.Bytes()[:20]) {
		t.Fatal("reused stream salt")
	}
	swapped := append([]byte(nil), a.Bytes()...)
	copy(swapped[:20], b.Bytes()[:20])
	if e := OpenContent(&bytes.Buffer{}, bytes.NewReader(swapped), key, folder, blob, pid); e != ErrIntegrity {
		t.Fatal(e)
	}
}

func TestContentV057Fixtures(t *testing.T) {
	key := FolderKey{1, 2, 3}
	folder, blob := strings.Repeat("a", 32), strings.Repeat("b", 32)
	const pathID = "ac6803dcb84278f4d6508b0f7c2d006d12a8b5744abdc998e54dd26dd482ed7c"
	if got, err := PathID(key, folder, "Résumé.txt"); got != pathID || err != nil {
		t.Fatal(got, err)
	}
	header := append([]byte{'D', 'S', 'C', 1}, bytes.Repeat([]byte{0x37}, 16)...)
	// SHA-256 digests of the complete v0.5.7 streams with this fixed salt.
	for n, want := range map[int]string{
		0:                "3ff21ef6066c8c7b3383f6c7bdb29582c8de6c398b4c36f7eff5187337c178a3",
		1:                "6f1374b79649814fb14c4e8c69476bab754a7bb7300042d9db01345cb1e69111",
		ChunkSize:        "a7c8a308f336e52e138e3e73185dbd5ece48dc23e48c40249d3728245e978fe4",
		ChunkSize*2 + 17: "614152699da31df0ac25281c7584b074f7117a783e5a217936abe798133c6d1f",
	} {
		data := bytes.Repeat([]byte("a"), n)
		var sealed, opened bytes.Buffer
		if err := sealContent(&sealed, bytes.NewReader(data), key, folder, blob, pathID, header); err != nil {
			t.Fatal(err)
		}
		if got := fmt.Sprintf("%x", sha256.Sum256(sealed.Bytes())); got != want {
			t.Fatalf("%d bytes: SHA-256 %s, want %s", n, got, want)
		}
		if err := OpenContent(&opened, &sealed, key, folder, blob, pathID); err != nil || !bytes.Equal(data, opened.Bytes()) {
			t.Fatalf("%d bytes: %v", n, err)
		}
	}
	const fixture = "47474747474747474747474790005a7421ac7c9808d66ea11a7e997a9d32298d5f00500df876f570482dca738fbec4e2373171597370e1c273951da0223791906c57b24e7abef107a96022d5cc1948b3f45d096fde2930750d546d41175097c9cfe4f0746a9b2402e6d8db49bd28487c3b286692d64cb1cd4e1996349629983dd901bd5372eb2cdf1c958d78dd0822e8977c9362919f"
	want := FileMetadata{Path: "Résumé.txt", BlobID: blob, Size: 3, Mode: 0600, Hash: "fixture"}
	metadata, err := hex.DecodeString(fixture)
	if err != nil {
		t.Fatal(err)
	}
	got, err := OpenMetadata(key, folder, Row{FolderID: folder, PathID: pathID, BlobID: blob, Metadata: metadata})
	if err != nil || got != want {
		t.Fatal(got, err)
	}
	for _, m := range []FileMetadata{want, {Path: "a&b/quoted", Mode: 0600}, {Path: "tree", BlobID: blob, Directory: true, Hash: "directory"}} {
		pid, err := PathID(key, folder, m.Path)
		if err != nil {
			t.Fatal(err)
		}
		sealed, err := SealMetadata(key, folder, pid, m)
		n, sizeErr := sealedMetadataSize(m)
		if err != nil || sizeErr != nil || n != int64(len(sealed)) {
			t.Fatalf("metadata size %d, sealed %d: %v %v", n, len(sealed), err, sizeErr)
		}
	}
}

func TestOpenContentAllocationBudget(t *testing.T) {
	key := FolderKey{1, 2, 3}
	folder, blob := strings.Repeat("a", 32), strings.Repeat("b", 32)
	pid, _ := PathID(key, folder, "Résumé.txt")
	var sealed bytes.Buffer
	if err := SealContent(&sealed, bytes.NewReader(bytes.Repeat([]byte("x"), 1<<20)), key, folder, blob, pid); err != nil {
		t.Fatal(err)
	}
	r := bytes.NewReader(nil)
	allocs := testing.AllocsPerRun(30, func() {
		r.Reset(sealed.Bytes())
		if err := OpenContent(io.Discard, r, key, folder, blob, pid); err != nil {
			t.Fatal(err)
		}
	})
	t.Logf("OpenContent 1 MiB: %.0f allocations", allocs)
	if allocs > 8 {
		t.Fatalf("budget is 8 allocations, got %.0f", allocs)
	}
}
