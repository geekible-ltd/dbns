# Index operations

## Online builds (§8.1)

Index creation returns immediately — registration commits the
definition plus a persisted `building` mark, and a background driver
backfills in ~256-document chunks, each chunk its own transaction.
Live reads/writes interleave with the build; writers maintain all
definitions uniformly, so documents written during the build are
indexed once (never missed, never double-applied).

```sh
# Create — 202 Accepted while building
curl -X POST /api/v1/collections/app/users/indexes \
  -d '{"name":"by_age","kind":"secondary","fields":["age"]}'

# Text / vector
-d '{"name":"body_txt","kind":"text","fields":[{"field":"body","weight":1.0}]}'
-d '{"name":"emb_idx","kind":"vector","field":"emb","dims":64,"metric":"cosine"}'

# Status
curl /api/v1/collections/app/users/indexes/by_age
# → {"status":"building"|"ready"|"failed","docs_done":n,"error":?}

curl /api/v1/collections/app/users/indexes        # all indexes + status
```

- The planner and by-name reads (`lookup`, `search_text`,
  `search_vector`) **exclude building indexes** — a partial index can
  never serve rows. Queries fall back to scans until ready.
- Builds resume after restart from the persisted mark (the driver
  rescans from the beginning — skip-checks make re-entry idempotent).
- Dropping the collection mid-build cancels the build cleanly.

## Failure modes

| Outcome | Meaning |
|---|---|
| `status: ready` | Build finished; planner may now select the index. `docs_done` = final count |
| `status: building` | Driver working; `docs_done` advances per chunk |
| `status: failed` | Unrecoverable — the def was dropped (unique-violation abandon) or the error is persistent |
| unique violation during build | Index **abandoned** — def + mark removed, progress records the error. A half-built unique index can never be honest, so it is never marked ready |

Transient errors retry on the next driver pass (2s tick). `attempts`
and `last_error` on the status endpoint show retry state.

## Admin operations

```sh
curl -X DELETE /api/v1/collections/app/users/indexes/by_age       # drop
curl -X POST   /api/v1/collections/app/users/indexes/by_age/rebuild  # synchronous rebuild
curl /api/v1/collections/app/users/indexes/by_age/validate        # consistency check
```

- Rebuild while a build is in-flight is rejected — wait or drop.
- `compact_text_index` (REST: rebuild on a text def) rewrites posting
  chains to reclaim space after churn.

## Limits worth knowing

- **Secondary-index key size**: index keys cap at 512 bytes — a string
  value that pushes a composite key past the limit fails the *insert*
  (Mongo-style rejection). Keep indexed strings short or hash them
  application-side.
- **Text tokens**: individual tokens longer than the key budget are
  skipped (never indexed, never fail the document) — see monitoring
  runbook for the skip metric gap.
- Building indexes don't count toward `list_indexes` query usability —
  `status` field is the truth.
