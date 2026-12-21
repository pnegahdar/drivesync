package engine

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"path"
	"strconv"
	"strings"
	"unicode/utf8"
)

type FolderKey [32]byte

func NewFolderKey() FolderKey {
	var k FolderKey
	if _, e := rand.Read(k[:]); e != nil {
		panic(e)
	}
	return k
}
func KeyCheck(k FolderKey, folder string) []byte {
	// The prefix contains the authority-issued folder ID and a random salt.
	check := make([]byte, 32)
	if _, e := rand.Read(check); e != nil {
		panic(e)
	}
	id, e := hex.DecodeString(folder)
	if e != nil || len(id) != 16 {
		panic("invalid key-check folder ID")
	}
	copy(check[:16], id)
	return append(check, keyCheckMAC(k, check)...)
}
func keyCheckMAC(k FolderKey, prefix []byte) []byte {
	h := hmac.New(sha256.New, k[:])
	h.Write([]byte("drivesync/v1/key-check"))
	h.Write(prefix)
	return h.Sum(nil)
}
func CheckKey(k FolderKey, check []byte) error {
	if k == (FolderKey{}) || len(check) != 64 || !hmac.Equal(keyCheckMAC(k, check[:32]), check[32:]) {
		return ErrKey
	}
	return nil
}
func subkey(k FolderKey, purpose, folder string) []byte {
	b, e := hkdf.Key(sha256.New, k[:], []byte(folder), "drivesync/v1/"+purpose, 32)
	if e != nil {
		panic(e)
	}
	return b
}
func aead(k []byte) cipher.AEAD {
	b, e := aes.NewCipher(k)
	if e != nil {
		panic(e)
	}
	a, e := cipher.NewGCM(b)
	if e != nil {
		panic(e)
	}
	return a
}

// NormalizePath accepts portable, relative UTF-8 paths. It rejects rather than cleans traversal.
func NormalizePath(s string) (string, error) {
	if s == "" || !utf8.ValidString(s) || len(s) > 4096 || strings.ContainsAny(s, "\\\x00:") || strings.HasPrefix(s, "/") {
		return "", ErrInvalid
	}
	for _, part := range strings.Split(s, "/") {
		if part == "" || part == "." || part == ".." || len(part) > 255 || strings.HasSuffix(part, ".") || strings.HasSuffix(part, " ") {
			return "", ErrInvalid
		}
		base := strings.ToUpper(strings.SplitN(part, ".", 2)[0])
		if base == "CON" || base == "PRN" || base == "AUX" || base == "NUL" || strings.HasPrefix(strings.ToLower(part), ".drivesync") {
			return "", ErrInvalid
		}
		if len(base) == 4 && (strings.HasPrefix(base, "COM") || strings.HasPrefix(base, "LPT")) && base[3] >= '0' && base[3] <= '9' {
			return "", ErrInvalid
		}
		for _, c := range part {
			if c < 32 || c == 127 || strings.ContainsRune("<>\"|?*", c) {
				return "", ErrInvalid
			}
		}
	}
	if path.Clean(s) != s {
		return "", ErrInvalid
	}
	return s, nil
}

type folderCrypto struct {
	key      FolderKey
	folder   string
	pathKey  []byte
	metadata cipher.AEAD
}

func newFolderCrypto(k FolderKey, folder string) folderCrypto {
	return folderCrypto{k, folder, subkey(k, "path", folder), aead(subkey(k, "metadata", folder))}
}

func PathID(k FolderKey, folder, p string) (string, error) {
	return pathID(subkey(k, "path", folder), p)
}

func (c folderCrypto) pathID(p string) (string, error) {
	return pathID(c.pathKey, p)
}

func pathID(key []byte, p string) (string, error) {
	n, e := NormalizePath(p)
	if e != nil {
		return "", e
	}
	h := hmac.New(sha256.New, key)
	h.Write([]byte(n))
	return hex.EncodeToString(h.Sum(nil)), nil
}

type FileMetadata struct {
	Path, BlobID string
	Size         int64
	Mode         uint32
	Directory    bool
	Hash         string
}

func sealedMetadataSize(m FileMetadata) (int64, error) {
	data, err := json.Marshal(m)
	return int64(len(data)) + 28, err // 12-byte GCM nonce and 16-byte tag
}

func SealMetadata(k FolderKey, folder, pid string, m FileMetadata) ([]byte, error) {
	return newFolderCrypto(k, folder).sealMetadata(pid, m)
}

func (c folderCrypto) sealMetadata(pid string, m FileMetadata) ([]byte, error) {
	id, e := c.pathID(m.Path)
	if e != nil {
		return nil, e
	}
	if id != pid {
		return nil, ErrInvalid
	}
	b, e := json.Marshal(m)
	if e != nil {
		return nil, e
	}
	a := c.metadata
	nonce := make([]byte, a.NonceSize())
	if _, e = rand.Read(nonce); e != nil {
		return nil, e
	}
	return a.Seal(nonce, nonce, b, []byte(c.folder+"/"+pid)), nil
}
func OpenMetadata(k FolderKey, folder string, row Row) (FileMetadata, error) {
	return newFolderCrypto(k, folder).openMetadata(row)
}

func (c folderCrypto) openMetadata(row Row) (FileMetadata, error) {
	var m FileMetadata
	a := c.metadata
	if row.FolderID != c.folder || len(row.Metadata) < a.NonceSize() {
		return m, ErrIntegrity
	}
	nonce := row.Metadata[:a.NonceSize()]
	b, e := a.Open(nil, nonce, row.Metadata[a.NonceSize():], []byte(c.folder+"/"+row.PathID))
	if e != nil {
		return m, ErrIntegrity
	}
	if json.Unmarshal(b, &m) != nil {
		return m, ErrIntegrity
	}
	id, e := c.pathID(m.Path)
	if e != nil || id != row.PathID || (m.BlobID != row.BlobID && !(row.Deleted && row.BlobID == "")) || m.Size < 0 || m.Mode & ^uint32(0777) != 0 {
		return m, ErrIntegrity
	}
	return m, nil
}

const ChunkSize = 64 * 1024

// SealedSize includes the authenticated final empty chunk, even for an empty file.
func SealedSize(n int64) int64 {
	if n < 0 || n > (1<<62) {
		return -1
	}
	return 20 + n + ((n+ChunkSize-1)/ChunkSize)*21 + 21
}

const contentKeyInfo = "drivesync/v1/content/"

// Content keys use RFC 5869 with SHA-256 and request exactly one hash-sized
// block. The inputs have fixed bounds after folder, blob and path validation.
// Keep the two short HMAC inputs on the stack for each new stream.
func contentAEAD(k FolderKey, folder, blob, pid string, header []byte) cipher.AEAD {
	var info [len(contentKeyInfo) + 32 + 1 + 64]byte
	n := copy(info[:], contentKeyInfo)
	n += copy(info[n:], blob)
	info[n] = '/'
	n++
	n += copy(info[n:], pid)
	var folderSalt, streamSalt [32]byte
	copy(folderSalt[:], folder)
	copy(streamSalt[:], header[4:])
	base := hkdfContentKey(k, folderSalt, info[:n])
	key := hkdfContentKey(base, streamSalt, []byte("drivesync/v1/content-stream"))
	return aead(key[:])
}

func hkdfContentKey(secret, salt [32]byte, info []byte) [32]byte {
	prk := contentHMAC(salt, secret[:])
	var block [len(contentKeyInfo) + 32 + 1 + 64 + 1]byte
	copy(block[:], info)
	block[len(info)] = 1
	return contentHMAC(prk, block[:len(info)+1])
}

// contentHMAC is RFC 2104 HMAC-SHA256 for the short keys and messages used
// above. A 16-byte salt and its zero-padded 32-byte form have the same HMAC pad.
func contentHMAC(key [32]byte, message []byte) [32]byte {
	var inner [sha256.BlockSize + len(contentKeyInfo) + 32 + 1 + 64 + 1]byte
	var outer [sha256.BlockSize + sha256.Size]byte
	copy(inner[:], key[:])
	copy(outer[:], key[:])
	for i := range sha256.BlockSize {
		inner[i] ^= 0x36
		outer[i] ^= 0x5c
	}
	copy(inner[sha256.BlockSize:], message)
	digest := sha256.Sum256(inner[:sha256.BlockSize+len(message)])
	copy(outer[sha256.BlockSize:], digest[:])
	return sha256.Sum256(outer[:])
}

// chunkBinding reuses the nonce and associated-data storage for one stream.
type chunkBinding struct {
	header []byte
	aad    []byte
	prefix int
	nonce  [12]byte
}

func newChunkBinding(folder, blob, pid string, header []byte) chunkBinding {
	prefix := folder + "/" + blob + "/" + pid + "/"
	aad := make([]byte, len(prefix), len(prefix)+20+3+len(header))
	copy(aad, prefix)
	b := chunkBinding{header: header, aad: aad, prefix: len(prefix)}
	copy(b.nonce[:4], header[4:8])
	return b
}

func (b *chunkBinding) next(index uint64, final byte) ([]byte, []byte) {
	binary.BigEndian.PutUint64(b.nonce[4:], index)
	aad := strconv.AppendUint(b.aad[:b.prefix], index, 10)
	aad = append(aad, '/', '0'+final, '/')
	return b.nonce[:], append(aad, b.header...)
}

func SealContent(w io.Writer, r io.Reader, k FolderKey, folder, blob, pid string) error {
	if !validID(folder) || !validID(blob) || !validPathID(pid) {
		return ErrInvalid
	}
	header := make([]byte, 20)
	copy(header, []byte{'D', 'S', 'C', 1})
	if _, e := rand.Read(header[4:]); e != nil {
		return e
	}
	return sealContent(w, r, k, folder, blob, pid, header)
}

func sealContent(w io.Writer, r io.Reader, k FolderKey, folder, blob, pid string, header []byte) error {
	a := contentAEAD(k, folder, blob, pid, header)
	if e := writeAll(w, header); e != nil {
		return e
	}
	binding := newChunkBinding(folder, blob, pid, header)
	frame := make([]byte, 5+ChunkSize+16)
	var idx uint64
	for {
		n, e := io.ReadFull(r, frame[5:5+ChunkSize])
		if e != nil && e != io.EOF && e != io.ErrUnexpectedEOF {
			return e
		}
		if n > 0 {
			if err := writeChunk(w, a, &binding, frame, idx, 0, n); err != nil {
				return err
			}
			idx++
		}
		if e != nil {
			return writeChunk(w, a, &binding, frame, idx, 1, 0)
		}
	}
}

func writeChunk(w io.Writer, a cipher.AEAD, binding *chunkBinding, frame []byte, idx uint64, final byte, n int) error {
	nonce, aad := binding.next(idx, final)
	binary.BigEndian.PutUint32(frame, uint32(n+a.Overhead()))
	frame[4] = final
	return writeAll(w, a.Seal(frame[:5], nonce, frame[5:5+n], aad))
}

// OpenContent only promises integrity on successful return. Callers must stage output before publishing it.
func OpenContent(w io.Writer, r io.Reader, k FolderKey, folder, blob, pid string) error {
	if !validID(folder) || !validID(blob) || !validPathID(pid) {
		return ErrIntegrity
	}
	header := make([]byte, 20)
	if _, e := io.ReadFull(r, header); e != nil {
		return contentReadError(e)
	}
	if !bytes.Equal(header[:4], []byte{'D', 'S', 'C', 1}) {
		return ErrIntegrity
	}
	a := contentAEAD(k, folder, blob, pid, header)
	binding := newChunkBinding(folder, blob, pid, header)
	buf := make([]byte, 5+ChunkSize+16)
	frame := buf[:5]
	var idx uint64
	for {
		if _, e := io.ReadFull(r, frame); e != nil {
			return contentReadError(e)
		}
		n := binary.BigEndian.Uint32(frame)
		final := frame[4]
		if n < 16 || n > ChunkSize+16 || final > 1 || (final == 1 && n != 16) || (final == 0 && n == 16) {
			return ErrIntegrity
		}
		sealed := buf[5 : 5+n]
		if _, e := io.ReadFull(r, sealed); e != nil {
			return contentReadError(e)
		}
		nonce, aad := binding.next(idx, final)
		p, e := a.Open(sealed[:0], nonce, sealed, aad)
		if e != nil {
			return ErrIntegrity
		}
		if final == 1 {
			for empty := 0; empty < 100; empty++ {
				n, e := r.Read(buf[:1])
				if n != 0 {
					return ErrIntegrity
				}
				if e == io.EOF {
					return nil
				}
				if e != nil {
					return e
				}
			}
			return io.ErrNoProgress
		}
		if e = writeAll(w, p); e != nil {
			return e
		}
		idx++
	}
}

func writeAll(w io.Writer, p []byte) error {
	n, e := w.Write(p)
	if e != nil {
		return e
	}
	if n != len(p) {
		return io.ErrShortWrite
	}
	return nil
}

func contentReadError(e error) error {
	if errors.Is(e, io.EOF) || errors.Is(e, io.ErrUnexpectedEOF) {
		return &incompleteContent{io.ErrUnexpectedEOF}
	}
	return e
}

type incompleteContent struct{ error }

func (e *incompleteContent) Unwrap() error { return e.error }
