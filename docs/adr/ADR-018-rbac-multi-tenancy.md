# ADR-018 — Tenancy model, RBAC and the security record store

- **Status**: Accepted (core model; serving-path enforcement is P10-W2)
- **Date**: Phase 10
- **Spec references**: §17.1 (multi-tenancy), §17.2 (access control),
  §17.3 (authentication), §14.6 (catalog)

## Context

Phase 10 needs multi-tenancy (`cluster → tenants → databases →
collections`, independent permissions + resource limits, isolation in
queries *and* search-index access) and RBAC evaluated **before** query
execution — covering db-, collection-, operation- and field-level
permissions, enforced through aggregation and search pipelines.

## Decision

- **Records live in the system catalog B+Tree** under `sec:` keys:
  `sec:t:`/`sec:u:`/`sec:r:`/`sec:db:`/`sec:k:` — tenant, user, role,
  db→tenant ownership, api-key-hash→user index. Directory writes ride
  the caller's transaction, so a `create_user` + role grant commits
  atomically with whatever admin op prompted it; records are MVCC'd,
  journaled and crash-recovered for free (same argument as ADR-021's
  catalog). No separate security database file.
- **Action bitmask, not operation enums**: `READ|INSERT|UPDATE|DELETE|
  FIND|SEARCH|CREATE/DROP_COLLECTION|INDEX/DB/USER_ADMIN|BACKUP|ADMIN`.
  A `Privilege{resource, actions, field_rules}` grants a mask on a
  `ResourcePattern` (`Cluster`, `TenantDbs`, `Database`, `Collection`).
  Collection patterns require an explicit collection — db-scoped
  privileges intentionally don't cascade to "all collections" claims
  at the type level; `Database` covers every collection in the db.
- **Field-level restrictions are verdict metadata, not rewrite**:
  `authorize` returns merged `FieldRules{deny,mask}` the executor
  applies at projection time — deny strips, mask nulls. The query
  pipeline isn't rewritten per-principal; the projection is.
- **Denied is an error, not a boolean**: `authorize` returns
  `Err(Security)` on failure — a caller that ignores the return value
  still fails closed.
- **Builtin roles are cluster-global**: `admin`/`readWrite`/`read` live
  in the `_ndb` tenant with `TenantDbs("")` scope — the empty tenant is
  a wildcard resolved to *the principal's own tenant* at check time,
  so one builtin definition covers all tenants without per-tenant
  duplication.
- **Passwords are argon2id PHC strings** (self-describing params for
  future cost upgrades); unknown users verify against a fixed dummy
  hash so auth latency doesn't enumerate accounts.
- **API keys store only `sha256(key)`** + a `sec:k:` index; the raw key
  is shown once at issue. Key lookup is hash-index equality, not a
  scan.
- **Cross-tenant isolation is scope resolution**: `TenantDbs(t)`
  matches a db iff `sec:db:{db}` records owner `t`. Un-owned databases
  match no tenant scope — only `Cluster` or `Database`-scoped
  privileges reach them.

## Alternatives considered

- **A separate security database file** — rejected: another persistence
  boundary to recover/encrypt/backup; catalog records get all of that
  for free.
- **Policy language ( Cedar / OPA-style )** — rejected: overkill for the
  spec's resource×action×fields model; a pattern match is easier to
  audit and to explain in `EXPLAIN`.
- **Per-request permission precomputation into the plan** — deferred:
  fine-grained per-collection evaluation happens at authorize-call
  sites today; caching verdicts per (principal, query shape) is a
  later optimisation.

## Consequences

- `Directory` is engine-local — on a cluster, `sec:` records replicate
  only once the directory is routed through the meta raft group
  (tracked as a W2/W3 follow-up; auth on remote nodes would otherwise
  see stale membership).
- Suspended tenant/user fails closed at `authorize` *and* at
  authenticate, so suspension takes effect on existing sessions only
  once session caching exists (W2 decision).
- Tenant `limits` are stored but not yet enforced — accounting hooks
  land with the quota work.

## Risks

- Field-rule merge across roles unions deny+mask — most restrictive
  wins; a role granting "full read" can't override another's deny on
  the same scope (deliberate: deny wins).
- `sec:` keyspace shares the catalog tree — a future record-format
  bump keys off the per-record `format_version` field.
