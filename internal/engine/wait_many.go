package engine

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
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
	entryGen := s.wakes.generation()
	out, err := s.waitVersions(ctx, p, ids, waits)
	if err != nil || len(out) != 0 {
		return out, err
	}
	// The poll budget starts after the mandatory authorization and version read.
	ctx, cancel := context.WithTimeout(ctx, s.waitDeadline)
	defer cancel()
	for {
		select {
		case <-sub.wake:
			if ctx.Err() != nil {
				break
			}
			woken := sub.take()
			var recheckIDs []string
			var recheckWaits []FolderWait
			for _, wait := range waits {
				if v, ok := woken[wait.Folder]; ok && v == 0 {
					recheckIDs = append(recheckIDs, wait.Folder)
					recheckWaits = append(recheckWaits, wait)
				}
			}
			var rechecked map[string]FolderVersion
			if len(recheckIDs) > 0 {
				checked, err := s.waitVersions(ctx, p, recheckIDs, recheckWaits)
				if err != nil {
					if ctx.Err() == nil {
						return nil, err
					}
					break
				}
				rechecked = make(map[string]FolderVersion, len(checked))
				for _, fv := range checked {
					rechecked[fv.Folder] = fv
				}
			}
			out = nil
			for _, wait := range waits {
				v, ok := woken[wait.Folder]
				if !ok {
					continue
				}
				if v == 0 {
					if fv, changed := rechecked[wait.Folder]; changed {
						out = append(out, fv)
					}
				} else if v > wait.After {
					out = append(out, FolderVersion{Folder: wait.Folder, Version: v})
				}
			}
			if ctx.Err() == nil && len(out) != 0 {
				return out, nil
			}
			continue
		case <-ctx.Done():
		}
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			if s.wakes.generation() == entryGen {
				return nil, nil
			}
			check, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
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
	s.wakes.noteVersions(versions)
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
	rows, err := s.db.QueryContext(ctx, `SELECT g.folder, COALESCE(f.version, 0), g.data FROM `+s.tbl("grants")+` g JOIN `+s.tbl("folders")+` f ON f.id=g.folder WHERE g.principal=$1 AND g.folder=ANY($2) AND f.live<>0`, principalKey(p), ids)
	return readFolderVersions(rows, err)
}

func (s *SQLiteMetaStore) folderVersions(ctx context.Context, p Principal, ids []string) (map[string]uint64, error) {
	args := make([]any, 1, len(ids)+1)
	args[0] = principalKey(p)
	for _, id := range ids {
		args = append(args, id)
	}
	in := strings.TrimSuffix(strings.Repeat("?,", len(ids)), ",")
	rows, err := s.reads.QueryContext(ctx, `SELECT g.folder, COALESCE(f.version, 0), g.data FROM grants g JOIN folders f ON f.id=g.folder WHERE g.principal=? AND g.folder IN (`+in+`) AND f.live<>0`, args...)
	return readFolderVersions(rows, err)
}

func readFolderVersions(rows *sql.Rows, err error) (map[string]uint64, error) {
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	versions := map[string]uint64{}
	for rows.Next() {
		var id string
		var version uint64
		var roleData []byte
		if err := rows.Scan(&id, &version, &roleData); err != nil {
			return nil, err
		}
		var role Role
		if err := json.Unmarshal(roleData, &role); err != nil {
			return nil, err
		}
		if role == Owner || role == Writer || role == Reader {
			versions[id] = version
		}
	}
	return versions, rows.Err()
}
