package drivesync

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestPublicImportFolderAndPreparedCreation(t *testing.T) {
	ctx := t.Context()
	server := apiServer(t, ServerOptions{})
	owner := Principal{"tenant", "owner"}
	host := httptest.NewServer(server.Handler(func(r *http.Request) (Principal, error) { return owner, nil }))
	defer host.Close()
	for name, client := range map[string]*Client{"in-process": server.Client(owner), "http": NewHTTPClient(host.URL, nil)} {
		t.Run(name, func(t *testing.T) {
			ch, err := client.PrepareFolder(ctx)
			if err != nil || len(ch.Proof) != 40 || time.Until(ch.Expires) < 4*time.Minute {
				t.Fatal(ch, err)
			}
			key := NewFolderKey()
			folder, err := client.CreatePreparedFolder(ctx, ch, FolderSpec{Name: "imported-" + name}, KeyCheck(key, ch.ID))
			if err != nil || folder.ID != ch.ID || folder.Role != Owner {
				t.Fatal(folder, err)
			}
			if _, err := client.CreatePreparedFolder(ctx, ch, FolderSpec{Name: "again-" + name}, KeyCheck(key, ch.ID)); !errors.Is(err, ErrConflict) {
				t.Fatal(err)
			}
			if err := client.VerifyKey(ctx, ch.ID, key); err != nil {
				t.Fatal(err)
			}
			if err := client.VerifyKey(ctx, ch.ID, NewFolderKey()); !errors.Is(err, ErrKey) {
				t.Fatal(err)
			}
			entries := []ImportEntry{
				{Path: "docs", Directory: true},
				{Path: "docs/run.sh", Size: 3, Mode: 0755, Open: func(context.Context) (io.ReadCloser, error) { return io.NopCloser(strings.NewReader("sh\n")), nil }},
			}
			got := map[string]string{}
			i := 0
			err = client.ImportFolder(ctx, ch.ID, key, strings.Repeat("a", 32), func(context.Context) (ImportEntry, bool, error) {
				if i == len(entries) {
					return ImportEntry{}, false, nil
				}
				i++
				return entries[i-1], true, nil
			}, func(p string, o ImportOutcome) error { got[p] = o.State; return nil })
			if err != nil || got["docs"] != "imported" || got["docs/run.sh"] != "imported" {
				t.Fatal(got, err)
			}
			var exported bytes.Buffer
			modes := map[string]uint32{}
			err = client.ExportFolder(ctx, ch.ID, key, func(e ExportEntry, write func(io.Writer) error) error {
				modes[e.Path] = e.Mode
				if write != nil {
					return write(&exported)
				}
				return nil
			})
			if err != nil || exported.String() != "sh\n" || modes["docs/run.sh"] != 0755 || modes["docs"] != 0755 {
				t.Fatal(err, exported.String(), modes)
			}
		})
	}
}
