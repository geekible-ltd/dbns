//! `ndb-security` — tenants, users, roles, RBAC (spec §17.1–17.3).
//!
//! - [`model`] — the serde record types (`Tenant`, `User`, `RoleDef`,
//!   `Privilege`, `FieldRules`, `Principal`).
//! - [`store`] — [`Directory`], the record store persisted under
//!   `sec:` keys in the system catalog (atomic with the caller's
//!   transaction) + password/API-key authentication.
//! - [`authz`] — privilege evaluation: role-union `authorize`
//!   returning field rules, before query execution.
//!
//! Phase-10 note: the directory is engine-local today; replicating
//! `sec:` records through the cluster meta group is the follow-up
//! once auth needs to be consistent across nodes.

pub mod authz;
pub mod fields;
pub mod model;
pub mod sessions;
pub mod store;

pub use authz::Access;
pub use fields::{apply_field_rules, apply_to_json_str};
pub use model::*;
pub use sessions::{SessionStore, DEFAULT_SESSION_TTL};
pub use store::{Directory, DEFAULT_TENANT, GLOBAL_TENANT};

/// The shared authentication surface — one `Arc<Security>` held by
/// both listeners so a session minted on REST authenticates gRPC too
/// (spec §17.3). `Option<Arc<Security>>` on the server states:
/// `None` = open access (`security.authentication_enabled: false`).
pub struct Security {
    pub sessions: SessionStore,
}

impl Security {
    pub fn new() -> Self {
        Self {
            sessions: SessionStore::new(DEFAULT_SESSION_TTL),
        }
    }

    /// Resolve a `Bearer` token → principal: session lookup first,
    /// then the api-key index. `Ok(None)` = unknown credential.
    pub fn authenticate_bearer<P: ndb_page::PageIo>(
        &self,
        engine: &ndb_index::Engine<P>,
        token: &str,
    ) -> ndb_common::Result<Option<Principal>> {
        if let Some(p) = self.sessions.resolve(token) {
            return Ok(Some(p));
        }
        let dir = Directory::new(engine);
        let txn = dir.read_txn()?;
        dir.authenticate_api_key(&txn, token)
    }
}

impl Default for Security {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use ndb_buffer::BufferPool;
    use ndb_index::Engine;
    use ndb_page::manager::{PageIo, PageManager};
    use ndb_wal::Wal;
    use tempfile::TempDir;

    use super::*;

    #[derive(Clone, Default)]
    struct MemIo {
        data: Arc<Mutex<Vec<u8>>>,
    }
    impl PageIo for MemIo {
        fn read_at(&mut self, off: u64, buf: &mut [u8]) -> ndb_common::Result<()> {
            let d = self.data.lock().unwrap();
            buf.copy_from_slice(&d[off as usize..off as usize + buf.len()]);
            Ok(())
        }
        fn write_at(&mut self, off: u64, data: &[u8]) -> ndb_common::Result<()> {
            let mut d = self.data.lock().unwrap();
            let end = off as usize + data.len();
            if d.len() < end {
                d.resize(end, 0);
            }
            d[off as usize..end].copy_from_slice(data);
            Ok(())
        }
        fn len(&mut self) -> ndb_common::Result<u64> {
            Ok(self.data.lock().unwrap().len() as u64)
        }
        fn set_len(&mut self, len: u64) -> ndb_common::Result<()> {
            self.data.lock().unwrap().resize(len as usize, 0);
            Ok(())
        }
        fn sync(&mut self) -> ndb_common::Result<()> {
            Ok(())
        }
    }

    struct Env {
        engine: Engine<MemIo>,
        _tmp: TempDir,
    }

    fn env() -> Env {
        let tmp = TempDir::new().unwrap();
        let pm = PageManager::create(MemIo::default(), 4096, 8).unwrap();
        let pool = Arc::new(BufferPool::new(pm, 512 * 4096));
        let (wal, _) = Wal::open(&tmp.path().join("wal"), 0).unwrap();
        let engine = Engine::create(
            pool,
            Arc::new(wal),
            ndb_transaction::TxnConfig::default(),
        )
        .unwrap();
        let env = Env {
            engine,
            _tmp: tmp,
        };
        let dir = env.dir();
        let mut txn = env.engine.txns().begin_write().unwrap();
        dir.bootstrap(&mut txn).unwrap();
        txn.commit().unwrap();
        env
    }

    impl Env {
        fn dir(&self) -> Directory<'_, MemIo> {
            Directory::new(&self.engine)
        }
    }

    fn principal(name: &str, tenant: &str, roles: &[&str]) -> Principal {
        Principal {
            name: name.into(),
            tenant: tenant.into(),
            roles: roles.iter().map(|s| s.to_string()).collect(),
        }
    }

    #[test]
    fn bootstrap_seeds_default_tenant_and_builtin_roles() {
        let env = env();
        let dir = env.dir();
        let txn = env.engine.txns().begin().unwrap();
        assert!(dir.get_tenant(&txn, DEFAULT_TENANT).unwrap().is_some());
        for r in ["admin", "readWrite", "read"] {
            assert!(dir.get_role(&txn, r).unwrap().is_some(), "role {r}");
        }
        // Builtin roles can't be deleted.
        let mut txn = env.engine.txns().begin_write().unwrap();
        assert!(dir.delete_role(&mut txn, "admin").is_err());
    }

    #[test]
    fn password_and_api_key_authentication() {
        let env = env();
        let dir = env.dir();
        let mut txn = env.engine.txns().begin_write().unwrap();
        dir.create_user(&mut txn, "alice", "default", Some("s3cret"), vec!["readWrite".into()])
            .unwrap();
        let key = dir.issue_api_key(&mut txn, "alice", "ci").unwrap();
        txn.commit().unwrap();

        let txn = env.engine.txns().begin().unwrap();
        let p = dir.authenticate_password(&txn, "alice", "s3cret").unwrap();
        assert_eq!(p.unwrap().name, "alice");
        assert!(dir.authenticate_password(&txn, "alice", "wrong").unwrap().is_none());
        assert!(dir.authenticate_password(&txn, "nobody", "x").unwrap().is_none());

        let p = dir.authenticate_api_key(&txn, &key).unwrap().unwrap();
        assert_eq!(p.name, "alice");
        assert!(dir.authenticate_api_key(&txn, "ndb_bad").unwrap().is_none());
    }

    #[test]
    fn revocation_and_suspension_block_auth() {
        let env = env();
        let dir = env.dir();
        let mut txn = env.engine.txns().begin_write().unwrap();
        dir.create_user(&mut txn, "bob", "default", None, vec!["read".into()])
            .unwrap();
        let key = dir.issue_api_key(&mut txn, "bob", "svc").unwrap();
        txn.commit().unwrap();

        // Revoke the key → auth fails.
        let mut txn = env.engine.txns().begin_write().unwrap();
        dir.revoke_api_key(&mut txn, "bob", "0").unwrap();
        txn.commit().unwrap();
        let txn = env.engine.txns().begin().unwrap();
        assert!(dir.authenticate_api_key(&txn, &key).unwrap().is_none());

        // Suspend the user → everything fails.
        let mut txn = env.engine.txns().begin_write().unwrap();
        let mut u = dir.get_user(&txn, "bob").unwrap().unwrap();
        u.state = RecordState::Suspended;
        dir.put_user(&mut txn, &u).unwrap();
        txn.commit().unwrap();
        let txn = env.engine.txns().begin().unwrap();
        let p = principal("bob", "default", &["read"]);
        assert!(dir.authorize(&txn, &p, Action::READ, "app", Some("docs")).is_err());
    }

    #[test]
    fn rbac_database_and_collection_scope() {
        let env = env();
        let dir = env.dir();
        let mut txn = env.engine.txns().begin_write().unwrap();
        // Tenant "acme" owns db "app"; "other" owns db "secret".
        dir.put_tenant(
            &mut txn,
            &Tenant {
                name: "acme".into(),
                limits: TenantLimits::default(),
                state: RecordState::Active,
                format_version: SECURITY_FORMAT_VERSION,
            },
        )
        .unwrap();
        dir.create_user(&mut txn, "worker", "acme", None, vec!["readWrite".into()])
            .unwrap();
        dir.set_db_owner(&mut txn, "app", "acme").unwrap();
        dir.set_db_owner(&mut txn, "secret", "other").unwrap();
        txn.commit().unwrap();

        let txn = env.engine.txns().begin().unwrap();
        let w = principal("worker", "acme", &["readWrite"]);
        // Own tenant's db: read + write allowed.
        dir.authorize(&txn, &w, Action::READ, "app", Some("docs")).unwrap();
        dir.authorize(&txn, &w, Action::INSERT, "app", Some("docs")).unwrap();
        // Not admin ops: db_admin, user_admin denied.
        assert!(dir.authorize(&txn, &w, Action::DB_ADMIN, "app", None).is_err());
        assert!(dir.authorize(&txn, &w, Action::USER_ADMIN, "_ndb", None).is_err());
        // Cross-tenant denied (spec §17.1 isolation).
        assert!(dir.authorize(&txn, &w, Action::READ, "secret", Some("x")).is_err());

        // Admin role covers the cluster.
        let a = principal("root", "_ndb", &["admin"]);
        let mut txn2 = env.engine.txns().begin_write().unwrap();
        dir.create_user(&mut txn2, "root", "_ndb", None, vec!["admin".into()])
            .unwrap();
        txn2.commit().unwrap();
        let txn = env.engine.txns().begin().unwrap();
        dir.authorize(&txn, &a, Action::ADMIN, "secret", None).unwrap();
        dir.authorize(&txn, &a, Action::USER_ADMIN, "_ndb", None).unwrap();
    }

    #[test]
    fn field_level_restrictions_merge() {
        let env = env();
        let dir = env.dir();
        let mut txn = env.engine.txns().begin_write().unwrap();
        dir.put_role(
            &mut txn,
            &RoleDef {
                name: "reports".into(),
                tenant: "default".into(),
                privileges: vec![Privilege {
                    resource: ResourcePattern::Database("app".into()),
                    actions: Action::READ_ONLY.0,
                    field_rules: Some(FieldRules {
                        deny: vec!["ssn".into()],
                        mask: vec!["salary".into()],
                    }),
                }],
                builtin: false,
                format_version: SECURITY_FORMAT_VERSION,
            },
        )
        .unwrap();
        dir.create_user(&mut txn, "ana", "default", None, vec!["reports".into()])
            .unwrap();
        txn.commit().unwrap();

        let txn = env.engine.txns().begin().unwrap();
        let p = principal("ana", "default", &["reports"]);
        let acc = dir.authorize(&txn, &p, Action::READ, "app", Some("emps")).unwrap();
        assert_eq!(acc.field_rules.deny, vec!["ssn"]);
        assert_eq!(acc.field_rules.mask, vec!["salary"]);
        // Write still denied — field rules don't widen actions.
        assert!(dir.authorize(&txn, &p, Action::UPDATE, "app", Some("emps")).is_err());
    }

    #[test]
    fn directory_records_are_transactional() {
        let env = env();
        let dir = env.dir();
        // Uncommitted write is invisible to a second txn.
        let mut w = env.engine.txns().begin_write().unwrap();
        dir.create_user(&mut w, "ghost", "default", None, vec![]).unwrap();
        let r = env.engine.txns().begin().unwrap();
        assert!(dir.get_user(&r, "ghost").unwrap().is_none());
        drop(r);
        w.commit().unwrap();
        let r = env.engine.txns().begin().unwrap();
        assert!(dir.get_user(&r, "ghost").unwrap().is_some());
    }
}
