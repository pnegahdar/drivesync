package engine

import (
	"maps"
	"os"
	"path/filepath"
	"testing"
)

// Edits that land while a pass runs, after its scan read their folders, and
// edits that keep a file's size within the same second, reach the authority
// by the folders their events name.
func TestEditDuringPassIsRead(t *testing.T) {
	client, f, k, dir := quietTree(t)
	writeTreeFile(t, filepath.Join(dir, "top.md"), "aaaa")
	r := attachClocked(t, client(owner), f, k, dir)
	r.settle()
	writeTreeFile(t, filepath.Join(dir, "warm.md"), "warm")
	r.settleAll()
	scans := r.scans.Load()
	// The pass this edit brings commits after its scan; the hook edits then.
	r.c.on("commit", func() error {
		for _, p := range []string{"top.md", "dir1/sub/file1"} {
			if e := os.WriteFile(filepath.Join(dir, p), []byte("bbbb"), 0o600); e != nil {
				return e
			}
		}
		return nil
	})
	writeTreeFile(t, filepath.Join(dir, "dir2/sub/trigger.md"), "go")
	r.settleAll()
	if got := readLocal(t, dir, "top.md"); got != "bbbb" {
		t.Fatalf("the hook never edited: %q", got)
	}
	if want, got := localFiles(t, dir), remoteFiles(t, client(owner), f, k); !maps.Equal(want, got) {
		t.Fatalf("authority holds\n%v\nnot\n%v", got, want)
	}
	// Same size, same second.
	for _, p := range []string{"top.md", "dir1/sub/file1"} {
		if e := os.WriteFile(filepath.Join(dir, p), []byte("cccc"), 0o600); e != nil {
			t.Fatal(e)
		}
	}
	r.settleAll()
	if want, got := localFiles(t, dir), remoteFiles(t, client(owner), f, k); !maps.Equal(want, got) {
		t.Fatalf("authority holds\n%v\nnot\n%v", got, want)
	}
	if got := r.scans.Load() - scans; got != 0 {
		t.Fatalf("%d whole scans", got)
	}
}
