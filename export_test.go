package drivesync

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestExportFolderReadsAuthorityWithoutReplica(t *testing.T) {
	ctx := t.Context()
	server := apiServer(t, ServerOptions{})
	owner := Principal{"tenant", "owner"}
	client := server.Client(owner)
	key := NewFolderKey()
	folder, err := client.CreateFolder(ctx, FolderSpec{Name: "records"}, key)
	if err != nil {
		t.Fatal(err)
	}
	writer := apiReplica(t, client, folder, key, "writer", true)
	exported := strings.Repeat("authority data\n", 12000)
	apiWrite(t, writer, "record.txt", exported)
	for i := range 513 {
		if err := os.Mkdir(filepath.Join(writer.dir, fmt.Sprintf("empty-%03d", i)), 0700); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	apiWrite(t, writer, "record.txt", "unsynced edit")
	host := httptest.NewServer(server.Handler(func(r *http.Request) (Principal, error) {
		if r.Header.Get("Authorization") != "owner" {
			return Principal{}, ErrDenied
		}
		return owner, nil
	}))
	defer host.Close()
	for name, reader := range map[string]*Client{
		"in-process": client,
		"http":       NewHTTPClient(host.URL, http.Header{"Authorization": {"owner"}}),
	} {
		t.Run(name, func(t *testing.T) {
			var contents bytes.Buffer
			dirs := 0
			err := reader.ExportFolder(ctx, folder.ID, key, func(entry ExportEntry, writeTo func(io.Writer) error) error {
				if entry.Directory {
					dirs++
					if writeTo != nil {
						t.Fatalf("directory %q has a file stream", entry.Path)
					}
					return nil
				}
				if entry.Path != "record.txt" || entry.Size != int64(len(exported)) {
					t.Fatal(entry)
				}
				return writeTo(&contents)
			})
			if err != nil || dirs != 513 || contents.String() != exported {
				t.Fatalf("export returned %d directories, %d bytes, %v", dirs, contents.Len(), err)
			}
			err = reader.ExportFolder(ctx, folder.ID, NewFolderKey(), func(ExportEntry, func(io.Writer) error) error {
				t.Fatal("appeared to open a file with the wrong key")
				return nil
			})
			if !errors.Is(err, ErrKey) {
				t.Fatal(err)
			}
		})
	}
}
