//! Raft type configuration for NDB consensus groups (spec §4.2).

use std::fmt;

use openraft::impls::BasicNode;
use serde::{Deserialize, Serialize};

/// Raft node ids are u64s assigned by the cluster metadata (§4.4).
pub type NodeId = u64;

/// Node descriptor — `addr` is the raft transport endpoint (`host:port`).
pub type Node = BasicNode;

/// Application payload for NDB raft groups.
///
/// The substrate is payload-agnostic: the cluster-metadata group (P9-W2)
/// uses [`SmCommand`] to replicate a small KV state machine, and per-shard
/// groups (P9-W4) will carry higher-level write ops encoded in `value`.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub enum SmCommand {
    /// Set `key` to `value` in the replicated state machine.
    Put { key: Vec<u8>, value: Vec<u8> },
    /// Remove `key` from the replicated state machine.
    Delete { key: Vec<u8> },
    /// Compare-and-swap: set `key` to `value` only if its current value
    /// equals `expected` (`None` = key must be absent). Atomic metadata
    /// mutations (cluster membership, shard placement) run through CAS so
    /// two racing admins can't overwrite each other's edits.
    Cas {
        key: Vec<u8>,
        expected: Option<Vec<u8>>,
        value: Vec<u8>,
    },
    /// Upsert a document into the shard's collection (P9-W4). `doc` is
    /// the serde_json encoding of the field map — the state machine
    /// re-encodes through its own field dictionary, so the command is
    /// dictionary-agnostic and identical on every replica.
    ///
    /// `doc_id == 0` assigns `tag_doc_id(vshard, entry_log_index)` — the
    /// log index doubles as the per-shard sequence, so allocation needs
    /// no allocator and survives leader changes. A non-zero `doc_id` is
    /// preserved verbatim (idempotent replay, shard transfer).
    DocPut { doc_id: u64, doc: Vec<u8> },
    /// Remove the document under `doc_id` (a tagged id — self-routing
    /// via [`doc_id_vshard`]).
    DocDelete { doc_id: u64 },
}

impl fmt::Display for SmCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Put { key, .. } => write!(f, "put({})", String::from_utf8_lossy(key)),
            Self::Delete { key } => write!(f, "del({})", String::from_utf8_lossy(key)),
            Self::Cas { key, .. } => write!(f, "cas({})", String::from_utf8_lossy(key)),
            Self::DocPut { doc_id, .. } => write!(f, "doc_put({doc_id})"),
            Self::DocDelete { doc_id } => write!(f, "doc_del({doc_id})"),
        }
    }
}

/// Tagged doc ids (§4.2): the top 16 bits hold the vshard so an id
/// routes back to its shard; the low 48 bits are the apply entry's raft
/// log index — unique, monotone in commit order, replica-identical.
pub const VSHARD_ID_SHIFT: u32 = 48;

/// `doc_id = (vshard << 48) | log_index`.
pub fn tag_doc_id(vshard: u32, log_index: u64) -> u64 {
    ((vshard as u64) << VSHARD_ID_SHIFT) | (log_index & ((1u64 << VSHARD_ID_SHIFT) - 1))
}

/// The vshard that owns `doc_id`.
pub fn doc_id_vshard(doc_id: u64) -> u32 {
    (doc_id >> VSHARD_ID_SHIFT) as u32
}

/// What a committed [`SmCommand`] yields to its client.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct SmResponse {
    /// Log index the entry was applied at.
    pub last_applied: u64,
    /// False when a `Cas` precondition mismatched — the entry is consumed
    /// (the log position still advances) but the store is untouched and
    /// the caller should retry with fresh state.
    pub applied: bool,
    /// The key's value at apply time — the overwritten value on success,
    /// the conflicting current value on a failed CAS.
    pub previous: Option<Vec<u8>>,
}

impl fmt::Display for SmResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "applied@{}", self.last_applied)
    }
}

openraft::declare_raft_types!(
    /// Openraft type configuration for an NDB group.
    #[derive(Serialize, Deserialize)]
    pub NdbTypes: D = SmCommand, R = SmResponse, Node = BasicNode
);

impl fmt::Display for NdbTypes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("NdbTypes")
    }
}

/// A live NDB raft group handle (state machine type is part of it).
pub type NdbRaft<P> = openraft::Raft<NdbTypes, crate::sm::KvsMachine<P>>;

/// `bincode` helpers shared by the store + TCP transport.
pub fn to_bytes<T: Serialize>(v: &T) -> std::io::Result<Vec<u8>> {
    bincode::serialize(v).map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
}

pub fn from_bytes<T: serde::de::DeserializeOwned>(b: &[u8]) -> std::io::Result<T> {
    bincode::deserialize(b).map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
}
