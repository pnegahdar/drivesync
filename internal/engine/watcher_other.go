//go:build !darwin && !linux

package engine

import "context"

func watchRoot(ctx context.Context, dir string, changed func([]watchedPath), failed func(error)) (func(), string, error) {
	return watchDirectory(ctx, dir, changed, func() {
		if failed != nil {
			failed(nil)
		}
	})
}

func watchDirectory(ctx context.Context, dir string, changed func([]watchedPath), failed func()) (func(), string, error) {
	return func() {}, "polling", nil
}
