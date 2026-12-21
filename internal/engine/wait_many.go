package engine

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"
)

const maxWaitFolders = 256

// A policy error must fail the multiplexed wait without triggering a legacy
// retry that has no multiplexed access check.
type folderAccessError struct{ error }

func (e folderAccessError) Unwrap() error { return e.error }

type FolderWait struct {
	Folder string
	After  uint64
}

type FolderVersion struct {
	Folder  string
	Version uint64
	Error   *wireError `json:",omitempty"`
}

func (s *Server) WaitMany(ctx context.Context, p Principal, waits []FolderWait) ([]FolderVersion, error) {
	return s.waitMany(ctx, nil, p, waits)
}

// final permits HTTP to check access once more after the long poll expires.
func (s *Server) waitMany(ctx, final context.Context, p Principal, waits []FolderWait) ([]FolderVersion, error) {
	if !p.valid() {
		return nil, ErrDenied
	}
	if len(waits) == 0 || len(waits) > maxWaitFolders {
		return nil, ErrInvalid
	}
	seen := make(map[string]bool, len(waits))
	ids := make([]string, 0, len(waits))
	for _, wait := range waits {
		if !validID(wait.Folder) || seen[wait.Folder] {
			return nil, ErrInvalid
		}
		seen[wait.Folder] = true
		ids = append(ids, wait.Folder)
	}
	sub := &multiWait{wake: make(chan struct{}, 1)}
	release, err := s.wakes.acquireFolders(p, waits, sub)
	if err != nil {
		return nil, err
	}
	defer release()
	checkIDs, checkWaits := ids, waits
	for {
		out, err := s.waitVersions(ctx, p, checkIDs, checkWaits)
		if ctx.Err() == nil && (err != nil || len(out) != 0) {
			return out, err
		}
		select {
		case <-sub.wake:
			if ctx.Err() == nil {
				woken, all := sub.take()
				if all {
					checkIDs, checkWaits = ids, waits
				} else {
					checkIDs = make([]string, 0, len(woken))
					checkWaits = make([]FolderWait, 0, len(woken))
					for _, wait := range waits {
						if _, ok := woken[wait.Folder]; ok {
							checkIDs = append(checkIDs, wait.Folder)
							checkWaits = append(checkWaits, wait)
						}
					}
				}
				continue
			}
		case <-ctx.Done():
		}
		if final != nil && final.Err() == nil && errors.Is(ctx.Err(), context.DeadlineExceeded) {
			check, cancel := context.WithTimeout(final, 5*time.Second)
			defer cancel()
			return s.waitVersions(check, p, ids, waits)
		}
		return nil, ctx.Err()
	}
}

func (s *Server) waitVersions(ctx context.Context, p Principal, ids []string, waits []FolderWait) ([]FolderVersion, error) {
	var allowed map[string]bool
	if s.FolderAccess != nil {
		var err error
		allowed, err = s.FolderAccess(ctx, p, ids)
		if err != nil {
			return nil, folderAccessError{err}
		}
	}
	versions := make(map[string]uint64, len(ids))
	if store, ok := s.Meta.(interface {
		folderVersions(context.Context, Principal, []string) (map[string]uint64, error)
	}); ok {
		var err error
		versions, err = store.folderVersions(ctx, p, ids)
		if err != nil {
			return nil, err
		}
	} else {
		for _, id := range ids {
			version, err := s.folderVersion(ctx, p, id)
			if errors.Is(err, ErrDenied) {
				continue
			}
			if err != nil {
				return nil, err
			}
			versions[id] = version
		}
	}
	var out []FolderVersion
	for _, wait := range waits {
		version, ok := versions[wait.Folder]
		v := FolderVersion{Folder: wait.Folder}
		switch {
		case !ok || s.FolderAccess != nil && !allowed[wait.Folder]:
			v.Error = encodeError(ErrDenied)
		case wait.After > version:
			v.Error = encodeError(ErrInvalid)
		case version > wait.After:
			v.Version = version
		default:
			continue
		}
		out = append(out, v)
	}
	return out, nil
}

func (s *PostgresMetaStore) folderVersions(ctx context.Context, p Principal, ids []string) (map[string]uint64, error) {
	tx, err := s.readTx(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, `SELECT g.folder, convert_from(f.data,'UTF8')::jsonb #>> '{Folder,Version}', g.data FROM `+s.tbl("grants")+` g JOIN `+s.tbl("folders")+` f ON f.id=g.folder WHERE g.principal=$1 AND g.folder=ANY($2) AND f.live<>0`, principalKey(p), ids)
	return readFolderVersions(rows, err, func(data []byte) (uint64, bool, error) {
		if len(data) == 0 {
			return 0, true, nil // older records may omit the initial version
		}
		version, err := strconv.ParseUint(string(data), 10, 64)
		return version, true, err
	})
}

func (s *SQLiteMetaStore) folderVersions(ctx context.Context, p Principal, ids []string) (map[string]uint64, error) {
	args := make([]any, 1, len(ids)+1)
	args[0] = principalKey(p)
	for _, id := range ids {
		args = append(args, id)
	}
	in := strings.TrimSuffix(strings.Repeat("?,", len(ids)), ",")
	rows, err := s.reads.QueryContext(ctx, `SELECT g.folder, f.data, g.data FROM grants g JOIN folders f ON f.id=g.folder WHERE g.principal=? AND g.folder IN (`+in+`)`, args...)
	return readFolderVersions(rows, err, func(data []byte) (uint64, bool, error) {
		var folder struct {
			Deleted bool
			Folder  struct{ Version uint64 }
		}
		err := json.Unmarshal(data, &folder)
		return folder.Folder.Version, !folder.Deleted, err
	})
}

func readFolderVersions(rows *sql.Rows, err error, decode func([]byte) (uint64, bool, error)) (map[string]uint64, error) {
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	versions := map[string]uint64{}
	for rows.Next() {
		var id string
		var folderData, roleData []byte
		if err := rows.Scan(&id, &folderData, &roleData); err != nil {
			return nil, err
		}
		version, live, err := decode(folderData)
		if err != nil {
			return nil, err
		}
		var role Role
		if err := json.Unmarshal(roleData, &role); err != nil {
			return nil, err
		}
		if live && (role == Owner || role == Writer || role == Reader) {
			versions[id] = version
		}
	}
	return versions, rows.Err()
}
