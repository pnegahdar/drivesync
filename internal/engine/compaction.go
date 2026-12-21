package engine

import (
	"context"
	"errors"
)

// CompactTombstones retires old empty tombstones a page at a time.
func (s *Server) CompactTombstones(ctx context.Context) error {
	if s.TombstoneTTL <= 0 {
		return nil
	}
	return s.runMaintenance(ctx, s.compactTombstones)
}

func (s *Server) compactTombstones(ctx context.Context) error {
	if s.TombstoneTTL <= 0 {
		return nil
	}
	phase, cancel := s.phase(ctx)
	defer cancel()
	cutoff := s.now().Add(-s.TombstoneTTL).UnixNano()
	var failed failures
	e := sweep(phase, &s.cursors.compactable,
		func(after, until tombstoneKey) ([]tombstone, error) {
			return s.Meta.tombstonePage(phase, after, until, cutoff, maintenanceBatch)
		},
		func(t tombstone) tombstoneKey { return t.tombstoneKey },
		func(page []tombstone) error {
			candidates := map[string][]string{}
			for _, t := range page {
				candidates[t.folder] = append(candidates[t.folder], t.path)
			}
			for folder, paths := range candidates {
				if phase.Err() != nil {
					return errPhaseOver
				}
				e := s.compact(phase, folder, paths, cutoff)
				if e != nil && phase.Err() != nil {
					return e
				}
				if e != nil {
					failed.add(e)
					continue
				}
				s.notify(folder)
			}
			return nil
		})
	if !errors.Is(e, errPhaseOver) {
		failed.add(e)
	}
	return failed.join()
}

func (s *Server) compact(ctx context.Context, folder string, paths []string, cutoff int64) error {
	return s.Meta.Transaction(maintenanceScope(ctx, folder, paths, []string{}, []string{}), func(m *Metadata) error {
		f, ok := m.Folders[folder]
		if !ok || f.Deleted {
			return nil
		}
		changed := false
		for pid, row := range m.Files[folder] {
			if row.Deleted && row.BlobID == "" && row.DeletedAt > 0 && row.DeletedAt < cutoff {
				delete(m.Files[folder], pid)
				f.Folder.Horizon = max(f.Folder.Horizon, row.Version)
				changed = true
			}
		}
		if changed {
			f.Folder.Version++
			m.Folders[folder] = f
		}
		return nil
	})
}
