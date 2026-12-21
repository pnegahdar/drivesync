//go:build linux

package engine

import (
	"os"

	"golang.org/x/sys/unix"
)

func exactDiskPath(*os.Root, string) (exact, known bool) {
	return false, false
}

func rootLookupExact(root *os.Root) bool {
	dir, err := root.Open(".")
	if err != nil {
		return false
	}
	defer dir.Close()
	var fs unix.Statfs_t
	if unix.Fstatfs(int(dir.Fd()), &fs) != nil {
		return false
	}
	// On these filesystems the uppercase-marker probe establishes byte-exact
	// lookup in this directory. A child on the same device can enable its own
	// casefold flag, so this guarantee applies only to direct children.
	return uint32(fs.Type) == unix.EXT4_SUPER_MAGIC || uint32(fs.Type) == unix.F2FS_SUPER_MAGIC
}
