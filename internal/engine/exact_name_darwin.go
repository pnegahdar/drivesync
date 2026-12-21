//go:build darwin

package engine

import (
	"bytes"
	"encoding/binary"
	"os"
	"strings"
	"sync"
	"unsafe"

	"github.com/ebitengine/purego"
)

type nameAttribute struct {
	bitmapCount, reserved                 uint16
	common, volume, directory, file, fork uint32
}

var darwinName struct {
	once sync.Once
	get  func(int32, string, *nameAttribute, unsafe.Pointer, uintptr, uint64) int32
}

func diskName(dir *os.File, local string) (string, bool) {
	darwinName.once.Do(func() {
		lib, err := purego.Dlopen("/usr/lib/libSystem.B.dylib", purego.RTLD_LAZY|purego.RTLD_LOCAL)
		if err != nil {
			return
		}
		sym, err := purego.Dlsym(lib, "getattrlistat")
		if err == nil {
			purego.RegisterFunc(&darwinName.get, sym)
		}
	})
	if darwinName.get == nil {
		return "", false
	}
	attrs := nameAttribute{bitmapCount: 5, common: 1} // ATTR_CMN_NAME
	var buf [1024]byte
	const noFollow = 0x1
	const noFollowAny = 0x800
	if darwinName.get(int32(dir.Fd()), local, &attrs, unsafe.Pointer(&buf[0]), uintptr(len(buf)), noFollow|noFollowAny) != 0 {
		return "", false
	}
	total := int(binary.NativeEndian.Uint32(buf[0:4]))
	start := 4 + int(int32(binary.NativeEndian.Uint32(buf[4:8])))
	n := int(binary.NativeEndian.Uint32(buf[8:12]))
	if total > len(buf) || start < 12 || start >= total || n < 1 || n > total-start || buf[start+n-1] != 0 {
		return "", false
	}
	name := buf[start : start+n-1]
	if bytes.IndexByte(name, 0) >= 0 {
		return "", false
	}
	return string(name), true
}

func exactDiskPath(root *os.Root, local string) (exact, known bool) {
	dir, err := root.Open(".")
	if err != nil {
		return false, false
	}
	defer dir.Close()
	prefix := ""
	for part := range strings.SplitSeq(local, "/") {
		prefix = pathJoin(prefix, part)
		name, ok := diskName(dir, prefix)
		if !ok {
			return false, false
		}
		if name != part {
			return false, true
		}
	}
	return true, true
}

// APFS can accept a different Unicode spelling even on a case-sensitive
// volume. Use the stored name for every positive check.
func rootLookupExact(*os.Root) bool { return false }
