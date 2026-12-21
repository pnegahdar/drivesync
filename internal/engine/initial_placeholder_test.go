package engine

import (
	"errors"
	"os"
	"testing"
)

func TestInitialPlaceholderLastPage(t *testing.T) {
	for _, failure := range []string{"apply", "flush"} {
		t.Run(failure, func(t *testing.T) {
			srv, _ := testServer(t)
			c := srv.Client(owner)
			f, k := folderFor(t, c, Limits{})
			row := putRemote(t, c, f, k, "parent/file", 0, []byte("data"), 0600)
			r := lazyReplica(t, c, f, k)
			if failure == "apply" {
				defer os.Chmod(r.dir, 0700)
				if err := os.Chmod(r.dir, 0500); err != nil {
					t.Fatal(err)
				}
			} else {
				orig := syncDirectoryFile
				defer func() { syncDirectoryFile = orig }()
				syncDirectoryFile = func(*os.File) error { return errors.New("failed barrier") }
			}
			stream := newPullStream(r, nil)
			stream.deferOnDemand = true
			err := stream.page(syncCtx, Delta{Rows: []Row{row}, Version: row.Version}, nil)
			if failure == "apply" {
				if stream.firstError == nil || len(r.index) != 0 || indexRowCount(t, r) != 0 {
					t.Fatal(err, stream.firstError, r.index, indexRowCount(t, r))
				}
			} else if !errors.Is(err, errPullIndex) || !r.index["parent/file"].RemoteOnly || indexRowCount(t, r) != 1 || r.Status().Placeholders != 1 {
				t.Fatal(err, r.index, r.Status())
			}
		})
	}
}
