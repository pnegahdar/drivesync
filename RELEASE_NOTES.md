# drivesync v0.5.9

## Upgrade

SQLite upgrades the authority schema to v3 when the database opens. Postgres
upgrades existing authorities to v2 at open, then backfills the files table
and builds its native indexes during `Server.Run`. In the authority's schema,
check that `settings` has a `schema` value of `3` and that
`SELECT count(*) FROM files WHERE version IS NULL` returns zero. Later v3
starts skip DDL.

Replicas upgrade their local SQLite index automatically. **Downgrading a
replica index to v0.5.8 or earlier is unsupported.** Once v0.5.9 writes a file
signature, older releases reject that record. The authority wire protocol
remains compatible with older clients. During a mixed-version Postgres
rollout, v0.5.8 waiters may pick up a content change at their next poll
deadline, up to 25 seconds later.

## Authority

- Shared-folder writes skip the owner accounting lock when the allocation is
  unchanged. Quota lookups run outside metadata transactions. Blob size
  checks, quota lookups, and blob deletes have separate worker pools.
- Versioned change notifications let waiting replicas learn a newer version
  directly. Postgres reconnects reconcile watched folders together.
- Maintenance reads tickets and garbage by due time. Compaction advances the
  tombstone horizon without advancing the content version. Snapshot state
  lives with the folder record.

## Replica

- The replica keeps file signatures in its persistent index so it can reuse
  authenticated hashes across restarts. It prunes obsolete tombstones as the
  authority advances the horizon. It processes change feeds and packed
  snapshots a page at a time.
- Uploads can run in parallel with `Options.Uploads` (default eight). Rename
  pairs still commit atomically. Full-mode pulls create directories from
  authenticated metadata and sync the parents of newly created directories.
- On-demand replicas maintain per-directory counts for placeholders and
  guides. Linux inotify reports path events and falls back to polling if it
  reaches the system watch limit. Periodic full rescans remain enabled on
  Linux.
