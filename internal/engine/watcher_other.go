//go:build !darwin && !linux

package engine

import "context"

func watchDirectory(ctx context.Context, dir string, changed func([]watchedPath), failed func()) (func(), string, error) {
	return func() {}, "polling", nil
}
