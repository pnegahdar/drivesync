//go:build !darwin && !linux

package engine

import "os"

func exactDiskPath(*os.Root, string) (exact, known bool) {
	return false, false
}

func rootLookupExact(*os.Root) bool { return false }
