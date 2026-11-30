# ADR-008 — Raft-based replication

- **Status**: Accepted
- **Date**: Phase 9 (P9-W1)
- **Spec references**: §4.1–4.2 (consensus + replicated state machine),
  §4.4 (cluster metadata), §21 (tech stack: OpenRaft)

## Context

Distribution (Phase 9) needs consensus: a cluster-metadata group first
(P9-W2), then one raft group per virtual shard (P9-W3/W4). Every group
must persist its log, vote and applied state through NDB's own storage
engine — spec §3.1 forbids an external store — and serve both in-process
(single-node/embedded/tests) and multi-node deployments.

## Decision

- **OpenRaft 0.10** (`openraft` crate, `serde` feature) as the consensus
  implementation. The spec blesses "an established Rust consensus
  implementation ... such as OpenRaft"; we own the state machine, log
  persistence, snapshots and transport.
- **`ndb-raft`** crate wraps it: `NdbTypes` type config
  (`D = SmCommand`, `R = SmResponse`, `Node = BasicNode`, `NodeId = u64`).
- **Log storage adapter** (`NdbLogStore` implementing `RaftLogStorage` +
  `RaftLogReader`) keeps the raft log, saved vote and last-purged marker
  in **dedicated B+Trees inside the node's own engine** — one root set
  per group, allocated via `TxnManager`'s internal-tree space. Appends go
  through the journal/WAL path, so raft IO inherits the engine's crash
  semantics; `IOFlushed` is signalled after the write txn commits.
- **State machine** (`KvsMachine` implementing `RaftStateMachine`) is a
  small replicated KV in another dedicated tree: `SmCommand::Put/Delete`
  applied per entry stream, applied log-id + membership persisted with
  the data, `ApplyResponder::send` invoked per entry. Snapshot builder/
  install serialize the whole KV through `Cursor<Vec<u8>>`.
- **Two transports** behind `RaftNetworkFactory`/`RaftNetworkV2`:
  `MemRouter` (in-process handle dispatch — tests and embedded mode) and
  a TCP transport (`TcpNetworkFactory`/`TcpNet` client + `serve_tcp`
  accept loop): length-prefixed bincode frames, one request-response per
  connection, `AppendResult` marshalled as `StreamAppendResult`.
- **`RaftNode::open_mem`** is the per-group bootstrap: opens both stores
  over a shared `Arc<TxnManager>`/`Arc<BufferPool>`, spawns `Raft::new`,
  registers with the router.

## Consequences

- Raft durability **is** engine durability: vote/log/applied survive
  restart through WAL redo (proven by the restart test) with no separate
  raft WAL to keep consistent — §4.2's commit-index↔WAL coordination
  starts from a single durability layer.
- Per-shard groups (W4) can co-locate many groups on one engine; each is
  an isolated tree set sharing pool + WAL.
- TCP wire format is intentionally minimal (v1); TLS, compression and
  streaming-append come with production hardening (Phase 11).

## Risks

- openraft 0.10 is a recent major release — API churn risk is accepted
  (upgrade guide vendored); the adapter boundary keeps it replaceable.
- One-connection-per-RPC TCP is simple but not the eventual high-volume
  path; `stream_append` falls back to sequential requests until the
  transport grows pipelining.
- Snapshots serialize the SM into memory (`Cursor<Vec<u8>>`) — fine for
  the metadata KV; per-shard SMs (W4) will need chunked/streamed
  snapshot data.
