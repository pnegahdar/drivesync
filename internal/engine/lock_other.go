//go:build !darwin && !linux

package engine

import (
	"errors"
	"os"
)

type lockFile struct{ *os.File }

func lockState(path string) (*lockFile, error) {
	return nil, errors.New("replica file locking requires Linux or macOS")
}

func openLocalRoot(root *os.Root, p string) (*os.File, error) { return root.Open(p) }

func attachmentAdmission(dir string) (func(), error) {
	return nil, errors.New("replica locking requires Linux or macOS")
}

func lockExclusive(f *os.File) (*lockFile, error) { return &lockFile{f}, nil }
