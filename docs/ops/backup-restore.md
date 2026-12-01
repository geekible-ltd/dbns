# Backup & restore

Physical backups copy the checkpointed data files plus WAL segments —
restoring replays WAL for point-in-time recovery. Logical per-collection
JSON dumps are also available.

## Scheduled backups (`backup:` config section)

```yaml
backup:
  enabled: true
  dir: /var/backups/ndb            # REQUIRED; must differ from storage.path
  full_interval_seconds: 86400     # default 24h
  incremental_interval_seconds: 3600
  retain_full: 7                   # keep newest 7 full chains
  sealed: false                    # true = encrypt payloads (needs NDB_BACKUP_KEY)
```

- The scheduler resumes the newest chain on restart — no chain forking.
- Each run is audited (`audit.dbns`) on success *and* failure.
- Retention deletes the oldest full + its incrementals as one unit
  (an incremental without its base is unrestorable).
- `sealed: true` requires `NDB_BACKUP_KEY` at boot — the server refuses
  to start without it rather than writing an unsealed archive.

## Manual backup (REST, `BACKUP` action required)

```sh
# Full or incremental — server decides from chain state
curl -X POST /api/v1/admin/backup -d '{"dir": "/backups/ndb"}'

# Verify an archive: dry-run restore + recover + catalog scan
curl -X POST /api/v1/admin/backup/verify -d '{"dir": "/backups/ndb/<stamp>"}'

# Logical collection dump (JSON — schema + index defs + docs)
curl -X POST /api/v1/admin/backup/collection \
  -d '{"db": "app", "collection": "users", "dir": "/backups/coll"}'

# Restore a collection dump into a running server
curl -X POST /api/v1/admin/restore/collection \
  -d '{"db": "app", "collection": "users", "dir": "/backups/coll"}'
```

## Restore a node

```sh
# Apply a backup chain into storage.path before boot:
ndb-server --config ndb.yaml --restore /backups/ndb/<stamp-or-chain-tip>

# Point-in-time: replay WAL only up to this LSN
ndb-server --config ndb.yaml --restore <dir> --restore-lsn <lsn>
```

- `--restore` is repeatable — chain members apply in order.
- Restore runs **before** listeners start; the node then boots normally.
- WAL tip LSN is stored in each manifest — pick the boundary from the
  backup you want to truncate at.

## Sealed archives

Payloads are encrypted under a backup key (`NDB_BACKUP_KEY`, env var)
via the same envelope wrapping as data-at-rest keys. A sealed archive
cannot be read without the key — keep it in the same secrets system as
`NDB_MASTER_KEY` but as a *separate* key (backup compromise should not
expose live data keys).

## Validity gate

`verify_dir` performs a dry-run restore into scratch space, runs the
full WAL recovery path, and scans the catalog — catches torn copies,
missing segments, and unsealable archives without touching live data.
Run it after every backup you intend to keep.
