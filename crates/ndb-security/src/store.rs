//! `Directory` — the security store, persisted as records in the
//! system catalog B+Tree under `sec:` keys (spec §17).
//!
//! Storage layout (values are bincode):
//!   `sec:t:{tenant}`            → Tenant
//!   `sec:u:{user}`              → User
//!   `sec:r:{role}`              → RoleDef
//!   `sec:db:{database}`         → owning tenant name (utf8)
//!   `sec:k:{sha256(api key)}`   → owning user name (utf8)
//!
//! Writes go through the caller's transaction — the same commit that
//! carries the admin operation, so directory edits are atomic with
//! whatever prompted them.

use rand_core::{OsRng, RngCore};
use argon2::password_hash::{PasswordHash, PasswordHasher, PasswordVerifier, SaltString};
use argon2::Argon2;
use ndb_common::{Error, Result};
use ndb_index::Engine;
use ndb_page::PageIo;
use ndb_transaction::Transaction;
use serde::{de::DeserializeOwned, Serialize};
use sha2::{Digest, Sha256};

use crate::model::*;

fn sec_err(msg: impl std::fmt::Display) -> Error {
    Error::Security(msg.to_string())
}

fn enc<T: Serialize>(v: &T) -> Result<Vec<u8>> {
    bincode::serialize(v).map_err(|e| sec_err(format!("encode: {e}")))
}

fn dec<T: DeserializeOwned>(b: &[u8]) -> Result<T> {
    bincode::deserialize(b).map_err(|e| sec_err(format!("corrupt security record: {e}")))
}

fn tenant_key(t: &str) -> Vec<u8> {
    format!("sec:t:{t}").into_bytes()
}
fn user_key(u: &str) -> Vec<u8> {
    format!("sec:u:{u}").into_bytes()
}
fn role_key(r: &str) -> Vec<u8> {
    format!("sec:r:{r}").into_bytes()
}
fn db_key(d: &str) -> Vec<u8> {
    format!("sec:db:{d}").into_bytes()
}
fn api_key_index(hash: &str) -> Vec<u8> {
    format!("sec:k:{hash}").into_bytes()
}

/// The `tenant` value that marks cluster-global builtins.
pub const GLOBAL_TENANT: &str = "_ndb";
/// The tenant every un-tenanted database/user lands in.
pub const DEFAULT_TENANT: &str = "default";

/// Security record directory over an [`Engine`].
pub struct Directory<'e, P: PageIo> {
    engine: &'e Engine<P>,
}

impl<'e, P: PageIo> Directory<'e, P> {
    pub fn new(engine: &'e Engine<P>) -> Self {
        Self { engine }
    }

    /// Open a read snapshot — for callers (auth middleware) that don't
    /// already hold a transaction.
    pub fn read_txn(&self) -> Result<Transaction<'_, P>> {
        self.engine.txns().begin()
    }

    /// Seed the global + default tenants and builtin roles —
    /// idempotent; call at server boot (and on first use).
    pub fn bootstrap(&self, txn: &mut Transaction<'_, P>) -> Result<()> {
        for name in [GLOBAL_TENANT, DEFAULT_TENANT] {
            if self.get_tenant(txn, name)?.is_none() {
                self.put_tenant(
                    txn,
                    &Tenant {
                        name: name.into(),
                        limits: TenantLimits::default(),
                        state: RecordState::Active,
                        format_version: SECURITY_FORMAT_VERSION,
                    },
                )?;
            }
        }
        for role in builtin_roles() {
            if self.get_role(txn, &role.name)?.is_none() {
                self.put_role(txn, &role)?;
            }
        }
        Ok(())
    }

    // ── tenants ─────────────────────────────────────────────────────

    pub fn get_tenant(&self, txn: &Transaction<'_, P>, name: &str) -> Result<Option<Tenant>> {
        txn.get(&tenant_key(name))?.map(|b| dec(&b)).transpose()
    }

    pub fn put_tenant(&self, txn: &mut Transaction<'_, P>, t: &Tenant) -> Result<()> {
        valid_record_name(&t.name)?;
        txn.insert(&tenant_key(&t.name), &enc(t)?)
    }

    pub fn delete_tenant(&self, txn: &mut Transaction<'_, P>, name: &str) -> Result<()> {
        if name == DEFAULT_TENANT || name == GLOBAL_TENANT {
            return Err(sec_err(format!("cannot delete builtin tenant '{name}'")));
        }
        txn.delete(&tenant_key(name))?;
        Ok(())
    }

    pub fn list_tenants(&self, txn: &Transaction<'_, P>) -> Result<Vec<String>> {
        self.list_prefixed(txn, "sec:t:")
    }

    // ── users ───────────────────────────────────────────────────────

    pub fn get_user(&self, txn: &Transaction<'_, P>, name: &str) -> Result<Option<User>> {
        txn.get(&user_key(name))?.map(|b| dec(&b)).transpose()
    }

    pub fn put_user(&self, txn: &mut Transaction<'_, P>, u: &User) -> Result<()> {
        valid_record_name(&u.name)?;
        if self.get_tenant(txn, &u.tenant)?.is_none() {
            return Err(sec_err(format!("unknown tenant '{}'", u.tenant)));
        }
        txn.insert(&user_key(&u.name), &enc(u)?)
    }

    pub fn delete_user(&self, txn: &mut Transaction<'_, P>, name: &str) -> Result<()> {
        // Drop the api-key index entries first so orphans can't auth.
        if let Some(u) = self.get_user(txn, name)? {
            for k in &u.api_keys {
                txn.delete(&api_key_index(&k.hash))?;
            }
        }
        txn.delete(&user_key(name))?;
        Ok(())
    }

    pub fn list_users(&self, txn: &Transaction<'_, P>) -> Result<Vec<String>> {
        self.list_prefixed(txn, "sec:u:")
    }

    /// Create a user — hashes `password` with argon2id; `None` password
    /// disables password login (api-key/service accounts).
    pub fn create_user(
        &self,
        txn: &mut Transaction<'_, P>,
        name: &str,
        tenant: &str,
        password: Option<&str>,
        roles: Vec<String>,
    ) -> Result<()> {
        if self.get_user(txn, name)?.is_some() {
            return Err(sec_err(format!("user '{name}' already exists")));
        }
        for r in &roles {
            if self.get_role(txn, r)?.is_none() {
                return Err(sec_err(format!("unknown role '{r}'")));
            }
        }
        self.put_user(
            txn,
            &User {
                name: name.into(),
                tenant: tenant.into(),
                password_hash: password.map(hash_password).transpose()?,
                api_keys: vec![],
                roles,
                state: RecordState::Active,
                format_version: SECURITY_FORMAT_VERSION,
            },
        )
    }

    // ── roles ───────────────────────────────────────────────────────

    pub fn get_role(&self, txn: &Transaction<'_, P>, name: &str) -> Result<Option<RoleDef>> {
        txn.get(&role_key(name))?.map(|b| dec(&b)).transpose()
    }

    pub fn put_role(&self, txn: &mut Transaction<'_, P>, r: &RoleDef) -> Result<()> {
        valid_record_name(&r.name)?;
        txn.insert(&role_key(&r.name), &enc(r)?)
    }

    pub fn delete_role(&self, txn: &mut Transaction<'_, P>, name: &str) -> Result<()> {
        if let Some(r) = self.get_role(txn, name)?
            && r.builtin {
                return Err(sec_err(format!("cannot delete builtin role '{name}'")));
            }
        txn.delete(&role_key(name))?;
        Ok(())
    }

    pub fn list_roles(&self, txn: &Transaction<'_, P>) -> Result<Vec<String>> {
        self.list_prefixed(txn, "sec:r:")
    }

    // ── database ownership ──────────────────────────────────────────

    /// Record `tenant` as the owner of `db` — called on database
    /// creation so resource checks can resolve tenant scope.
    pub fn set_db_owner(&self, txn: &mut Transaction<'_, P>, db: &str, tenant: &str) -> Result<()> {
        txn.insert(&db_key(db), tenant.as_bytes())
    }

    pub fn db_owner(&self, txn: &Transaction<'_, P>, db: &str) -> Result<Option<String>> {
        Ok(txn
            .get(&db_key(db))?
            .map(|b| String::from_utf8_lossy(&b).into_owned()))
    }

    pub fn remove_db_owner(&self, txn: &mut Transaction<'_, P>, db: &str) -> Result<()> {
        txn.delete(&db_key(db))?;
        Ok(())
    }

    // ── api keys ────────────────────────────────────────────────────

    /// Mint an api key for `user` — returns the raw key (shown once).
    /// The record keeps only `sha256(key)` plus a `sec:k:` index.
    pub fn issue_api_key(
        &self,
        txn: &mut Transaction<'_, P>,
        user: &str,
        label: &str,
    ) -> Result<String> {
        let mut u = self
            .get_user(txn, user)?
            .ok_or_else(|| sec_err(format!("unknown user '{user}'")))?;
        let mut raw = [0u8; 24];
        OsRng.fill_bytes(&mut raw);
        let raw_key = format!("ndb_{}", hex(&raw));
        let hash = hex(&Sha256::digest(raw_key.as_bytes()));
        let id = u.api_keys.len().to_string();
        u.api_keys.push(ApiKey {
            id: id.clone(),
            hash: hash.clone(),
            label: label.into(),
            created_unix: unix_now(),
        });
        self.put_user(txn, &u)?;
        txn.insert(&api_key_index(&hash), user.as_bytes())?;
        Ok(raw_key)
    }

    /// Revoke by key id — clears the record and its index entry.
    pub fn revoke_api_key(
        &self,
        txn: &mut Transaction<'_, P>,
        user: &str,
        key_id: &str,
    ) -> Result<()> {
        let mut u = self
            .get_user(txn, user)?
            .ok_or_else(|| sec_err(format!("unknown user '{user}'")))?;
        if let Some(pos) = u.api_keys.iter().position(|k| k.id == key_id) {
            let k = u.api_keys.remove(pos);
            txn.delete(&api_key_index(&k.hash))?;
            self.put_user(txn, &u)?;
        }
        Ok(())
    }

    // ── authentication (§17.3) ──────────────────────────────────────

    /// Username/password → principal. `None` = bad credentials or
    /// suspended. Timing-safe verify always runs (no user-enum oracle
    /// beyond "suspended after verify").
    pub fn authenticate_password(
        &self,
        txn: &Transaction<'_, P>,
        name: &str,
        password: &str,
    ) -> Result<Option<Principal>> {
        let Some(u) = self.get_user(txn, name)? else {
            // Verify against a throwaway hash so missing users cost the
            // same work as real ones.
            let _ = verify_password(DUMMY_HASH, password);
            return Ok(None);
        };
        let Some(hash) = &u.password_hash else {
            return Ok(None);
        };
        if !verify_password(hash, password) || u.state != RecordState::Active {
            return Ok(None);
        }
        Ok(Some(Principal {
            name: u.name,
            tenant: u.tenant,
            roles: u.roles,
        }))
    }

    /// Raw api key → principal (constant-time hash index lookup).
    pub fn authenticate_api_key(
        &self,
        txn: &Transaction<'_, P>,
        raw_key: &str,
    ) -> Result<Option<Principal>> {
        let hash = hex(&Sha256::digest(raw_key.as_bytes()));
        let Some(owner) = txn.get(&api_key_index(&hash))? else {
            return Ok(None);
        };
        let name = String::from_utf8_lossy(&owner).into_owned();
        match self.get_user(txn, &name)? {
            Some(u) if u.state == RecordState::Active => Ok(Some(Principal {
                name: u.name,
                tenant: u.tenant,
                roles: u.roles,
            })),
            _ => Ok(None),
        }
    }

    fn list_prefixed(&self, txn: &Transaction<'_, P>, prefix: &str) -> Result<Vec<String>> {
        Ok(txn
            .scan()?
            .into_iter()
            .filter_map(|(k, _)| {
                k.strip_prefix(prefix.as_bytes())
                    .map(|rest| String::from_utf8_lossy(rest).into_owned())
            })
            .collect())
    }
}

/// argon2id PHC string — ~64 bytes, self-describing (params included).
fn hash_password(pw: &str) -> Result<String> {
    let salt = SaltString::generate(&mut OsRng);
    Argon2::default()
        .hash_password(pw.as_bytes(), &salt)
        .map(|h| h.to_string())
        .map_err(|e| sec_err(format!("hash: {e}")))
}

fn verify_password(hash: &str, pw: &str) -> bool {
    let Ok(parsed) = PasswordHash::new(hash) else {
        return false;
    };
    Argon2::default()
        .verify_password(pw.as_bytes(), &parsed)
        .is_ok()
}

/// A fixed argon2 hash used to equalise timing for unknown users.
const DUMMY_HASH: &str =
    "$argon2id$v=19$m=65536,t=3,p=4$AAAAAAAAAAAAAAAAAAAAAA$\
     AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

/// Seeded roles — cluster-global (`_ndb` tenant).
fn builtin_roles() -> Vec<RoleDef> {
    let v = SECURITY_FORMAT_VERSION;
    let g = GLOBAL_TENANT.to_string();
    vec![
        RoleDef {
            name: "admin".into(),
            tenant: g.clone(),
            privileges: vec![Privilege {
                resource: ResourcePattern::Cluster,
                actions: Action::ALL.0,
                field_rules: None,
            }],
            builtin: true,
            format_version: v,
        },
        RoleDef {
            name: "readWrite".into(),
            tenant: g.clone(),
            privileges: vec![Privilege {
                // Own tenant's databases only — resolved at check time.
                resource: ResourcePattern::TenantDbs(String::new()),
                actions: Action::DATA_ALL.0,
                field_rules: None,
            }],
            builtin: true,
            format_version: v,
        },
        RoleDef {
            name: "read".into(),
            tenant: g,
            privileges: vec![Privilege {
                resource: ResourcePattern::TenantDbs(String::new()),
                actions: Action::READ_ONLY.0,
                field_rules: None,
            }],
            builtin: true,
            format_version: v,
        },
    ]
}

fn valid_record_name(n: &str) -> Result<()> {
    if n.is_empty() || n.len() > 64 || n.contains(':') || n.contains('/') {
        return Err(sec_err(format!("invalid security record name '{n}'")));
    }
    Ok(())
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}
