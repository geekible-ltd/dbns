//! `ndb-raft` — Raft consensus substrate for NDB distribution (spec §4.2,
//! P9-W1).
//!
//! Openraft 0.10 provides the protocol; this crate owns the three things
//! the spec leaves to us:
//!
//! - [`store::NdbLogStore`] — [`RaftLogStorage`] over a journaled B+Tree, so
//!   raft log/vote/commit-index durability rides the same WAL as user data.
//! - [`sm::KvsMachine`] — [`RaftStateMachine`]: a journaled KV map that the
//!   cluster-metadata group (P9-W2) builds on.
//! - [`net`] — in-process + TCP [`RaftNetworkFactory`] implementations.
//!
//! Per spec §4.2, the raft log is the authoritative ordering layer; the
//! local WAL remains the page-durability layer. Commit-index ↔ WAL
//! coordination lands in P9-W4 (replicated write path).

pub mod net;
pub mod sm;
pub mod store;
pub mod types;

use std::sync::Arc;

use ndb_buffer::BufferPool;
use ndb_page::PageIo;
use ndb_transaction::TxnManager;
use openraft::{Config, Raft};

pub use net::{serve_tcp, MemNetworkFactory, MemRouter, TcpNetworkFactory};
pub use sm::KvsMachine;
pub use store::NdbLogStore;
pub use types::{
    doc_id_vshard, tag_doc_id, NdbRaft, NdbTypes, Node, NodeId, SmCommand, SmResponse,
};

/// A raft group hosted on this node: log store + state machine + the
/// openraft [`Raft`] handle, all rooted in one engine's TxnManager/pool.
pub struct RaftNode<P: PageIo + Send + Sync + 'static> {
    pub raft: NdbRaft<P>,
    pub log_store: NdbLogStore<P>,
    pub state_machine: KvsMachine<P>,
}

impl<P: PageIo + Send + Sync + 'static> RaftNode<P> {
    /// Opens (or creates) raft group `group` for `node_id` over the
    /// engine's persistence, using the in-process transport.
    pub async fn open_mem(
        node_id: NodeId,
        group: &str,
        txns: Arc<TxnManager<P>>,
        pool: &Arc<BufferPool<P>>,
        router: Arc<MemRouter<P>>,
        config: Arc<Config>,
    ) -> Result<Self, openraft::error::Fatal<NdbTypes>> {
        let log_store = NdbLogStore::open(Arc::clone(&txns), pool, group).map_err(fatal_storage)?;
        let state_machine = KvsMachine::open(txns, pool, group).map_err(fatal_storage)?;
        Self::spawn(
            node_id,
            group,
            Arc::clone(&router),
            config,
            MemNetworkFactory::new(Arc::clone(&router), group),
            log_store,
            state_machine,
        )
        .await
    }

    /// Like [`RaftNode::open_mem`] but over the TCP transport — peers are
    /// reached by dialling `Node.addr`; `router` is still the local
    /// registry [`serve_tcp`] demultiplexes inbound RPCs through.
    pub async fn open_tcp(
        node_id: NodeId,
        group: &str,
        txns: Arc<TxnManager<P>>,
        pool: &Arc<BufferPool<P>>,
        router: Arc<MemRouter<P>>,
        config: Arc<Config>,
    ) -> Result<Self, openraft::error::Fatal<NdbTypes>> {
        let log_store = NdbLogStore::open(Arc::clone(&txns), pool, group).map_err(fatal_storage)?;
        let state_machine = KvsMachine::open(txns, pool, group).map_err(fatal_storage)?;
        Self::spawn(
            node_id,
            group,
            Arc::clone(&router),
            config,
            TcpNetworkFactory::<P>::new(node_id, group),
            log_store,
            state_machine,
        )
        .await
    }

    /// Like [`RaftNode::open_mem`], but binds the state machine to shard
    /// `vshard` of `db/collection` (P9-W4) — `Doc*` commands apply into
    /// the shard's catalog collection via `engine`.
    #[allow(clippy::too_many_arguments)]
    pub async fn open_shard_mem(
        node_id: NodeId,
        group: &str,
        engine: Arc<ndb_index::Engine<P>>,
        db: &str,
        collection: &str,
        vshard: u32,
        router: Arc<MemRouter<P>>,
        config: Arc<Config>,
    ) -> Result<Self, openraft::error::Fatal<NdbTypes>> {
        let (log_store, state_machine) =
            Self::shard_stores(node_id, group, engine, db, collection, vshard)?;
        Self::spawn(
            node_id,
            group,
            Arc::clone(&router),
            config,
            MemNetworkFactory::new(Arc::clone(&router), group),
            log_store,
            state_machine,
        )
        .await
    }

    /// TCP variant of [`RaftNode::open_shard_mem`] (P9-W9 — real nodes).
    #[allow(clippy::too_many_arguments)]
    pub async fn open_shard_tcp(
        node_id: NodeId,
        group: &str,
        engine: Arc<ndb_index::Engine<P>>,
        db: &str,
        collection: &str,
        vshard: u32,
        router: Arc<MemRouter<P>>,
        config: Arc<Config>,
    ) -> Result<Self, openraft::error::Fatal<NdbTypes>> {
        let (log_store, state_machine) =
            Self::shard_stores(node_id, group, engine, db, collection, vshard)?;
        Self::spawn(
            node_id,
            group,
            Arc::clone(&router),
            config,
            TcpNetworkFactory::<P>::new(node_id, group),
            log_store,
            state_machine,
        )
        .await
    }

    fn shard_stores(
        _node_id: NodeId,
        group: &str,
        engine: Arc<ndb_index::Engine<P>>,
        db: &str,
        collection: &str,
        vshard: u32,
    ) -> Result<(NdbLogStore<P>, KvsMachine<P>), openraft::error::Fatal<NdbTypes>> {
        let txns = engine.txns_arc();
        let pool = Arc::clone(engine.pool());
        let log_store =
            NdbLogStore::open(Arc::clone(&txns), &pool, group).map_err(fatal_storage)?;
        let state_machine =
            KvsMachine::open_shard(engine, db, collection, vshard, txns, &pool, group)
                .map_err(fatal_storage)?;
        Ok((log_store, state_machine))
    }

    async fn spawn<N>(
        node_id: NodeId,
        group: &str,
        router: Arc<MemRouter<P>>,
        config: Arc<Config>,
        network: N,
        log_store: NdbLogStore<P>,
        state_machine: KvsMachine<P>,
    ) -> Result<Self, openraft::error::Fatal<NdbTypes>>
    where
        N: openraft::RaftNetworkFactory<NdbTypes> + Send + 'static,
        N::Network:
            openraft::network::NetSnapshot<NdbTypes, SnapshotData = std::io::Cursor<Vec<u8>>>,
    {
        let raft = Raft::new(
            node_id,
            config,
            network,
            log_store.clone(),
            state_machine.clone(),
        )
        .await?;
        router.register(group, node_id, raft.clone()).await;
        Ok(Self {
            raft,
            log_store,
            state_machine,
        })
    }
}

fn fatal_storage(e: ndb_common::Error) -> openraft::error::Fatal<NdbTypes> {
    openraft::error::Fatal::StorageError(openraft::StorageError::from_io_error(
        openraft::ErrorSubject::Store,
        openraft::ErrorVerb::Write,
        std::io::Error::other(e.to_string()),
    ))
}
