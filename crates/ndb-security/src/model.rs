//! Tenant / user / role / privilege model (spec §17.1–17.2).
//!
//! The hierarchy is `cluster → tenants → databases → collections`.
//! Users and roles belong to a tenant; databases carry an owning
//! tenant (`sec:db:` records) so cross-tenant access is denied unless
//! a privilege explicitly covers another tenant's databases or the
//! whole cluster.

use serde::{Deserialize, Serialize};

/// Record format version — every persisted record carries one.
pub const SECURITY_FORMAT_VERSION: u32 = 1;

/// Lifecycle state shared by users, roles and tenants.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RecordState {
    Active,
    /// Disabled — authentication and authorisation both fail.
    Suspended,
}

/// Operation-level permission bits (spec §17.2 "operation-level
/// permissions"). A privilege grants a subset on a resource scope.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Action(pub u32);

impl Action {
    pub const READ: Self = Self(1 << 0);
    pub const INSERT: Self = Self(1 << 1);
    pub const UPDATE: Self = Self(1 << 2);
    pub const DELETE: Self = Self(1 << 3);
    pub const FIND: Self = Self(1 << 4);
    pub const SEARCH: Self = Self(1 << 5);
    pub const CREATE_COLLECTION: Self = Self(1 << 6);
    pub const DROP_COLLECTION: Self = Self(1 << 7);
    pub const INDEX_ADMIN: Self = Self(1 << 8);
    /// create/drop databases.
    pub const DB_ADMIN: Self = Self(1 << 9);
    /// user/role/tenant administration.
    pub const USER_ADMIN: Self = Self(1 << 10);
    /// backup/restore + snapshot operations.
    pub const BACKUP: Self = Self(1 << 11);
    /// cluster admin, metrics, configuration — god bit.
    pub const ADMIN: Self = Self(1 << 12);

    pub const ALL: Self = Self((1 << 13) - 1);
    /// Everything except ADMIN/USER_ADMIN/BACKUP — the app-facing set.
    pub const DATA_ALL: Self = Self((1 << 9) - 1);
    /// Read-only: reads, finds, searches.
    pub const READ_ONLY: Self = Self(Self::READ.0 | Self::FIND.0 | Self::SEARCH.0);

    pub fn contains(self, other: Self) -> bool {
        self.0 & other.0 == other.0
    }

    /// Stable name for audit records / logs — single-bit actions only;
    /// composite masks format as `bits:<hex>`.
    pub fn name(self) -> &'static str {
        match self.0 {
            x if x == Self::READ.0 => "read",
            x if x == Self::INSERT.0 => "insert",
            x if x == Self::UPDATE.0 => "update",
            x if x == Self::DELETE.0 => "delete",
            x if x == Self::FIND.0 => "find",
            x if x == Self::SEARCH.0 => "search",
            x if x == Self::CREATE_COLLECTION.0 => "create_collection",
            x if x == Self::DROP_COLLECTION.0 => "drop_collection",
            x if x == Self::INDEX_ADMIN.0 => "index_admin",
            x if x == Self::DB_ADMIN.0 => "db_admin",
            x if x == Self::USER_ADMIN.0 => "user_admin",
            x if x == Self::BACKUP.0 => "backup",
            x if x == Self::ADMIN.0 => "admin",
            _ => "other",
        }
    }
}

/// The scope a [`Privilege`] applies to (spec §17.2 "database-level",
/// "collection-level" access).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ResourcePattern {
    /// Whole cluster — every database of every tenant.
    Cluster,
    /// All databases owned by a tenant (`{tenant}/*`).
    TenantDbs(String),
    /// One named database and all its collections.
    Database(String),
    /// One named collection.
    Collection { db: String, coll: String },
}

/// Does `scope` cover `(db, coll)` given `owner_of` (db → tenant)?
pub fn covers(
    scope: &ResourcePattern,
    db: &str,
    coll: Option<&str>,
    owner_of: &impl Fn(&str) -> Option<String>,
) -> bool {
    match scope {
        ResourcePattern::Cluster => true,
        ResourcePattern::TenantDbs(t) => owner_of(db).as_deref() == Some(t.as_str()),
        ResourcePattern::Database(d) => d == db,
        ResourcePattern::Collection { db: d, coll: c } => {
            d == db && coll.is_some_and(|c2| c2 == c)
        }
    }
}

/// Field-level restrictions (spec §17.2 "field-level restrictions").
/// `deny` fields are stripped from returned documents; `mask` fields
/// are returned as `null`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FieldRules {
    #[serde(default)]
    pub deny: Vec<String>,
    #[serde(default)]
    pub mask: Vec<String>,
}

/// One granted privilege: `actions` on `resource`, optionally with
/// field-level restrictions applied to returned documents.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Privilege {
    pub resource: ResourcePattern,
    pub actions: u32,
    #[serde(default)]
    pub field_rules: Option<FieldRules>,
}

/// A named role — per-tenant; `tenant == "_ndb"` marks global
/// builtins usable by any tenant's users.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoleDef {
    pub name: String,
    pub tenant: String,
    pub privileges: Vec<Privilege>,
    /// Seeded roles — cannot be dropped or renamed.
    pub builtin: bool,
    pub format_version: u32,
}

/// Tenant-configurable resource limits (spec §17.1). `0` = unlimited.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TenantLimits {
    #[serde(default)]
    pub max_databases: u32,
    #[serde(default)]
    pub max_collections: u32,
    #[serde(default)]
    pub max_documents: u64,
    /// Read+write ops per second across the tenant's principals.
    #[serde(default)]
    pub max_qps: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Tenant {
    pub name: String,
    #[serde(default)]
    pub limits: TenantLimits,
    pub state: RecordState,
    pub format_version: u32,
}

/// An API key record — only the SHA-256 hash persists; the raw key is
/// shown once at issue time.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApiKey {
    pub id: String,
    pub hash: String,
    pub label: String,
    pub created_unix: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct User {
    pub name: String,
    pub tenant: String,
    /// argon2id PHC string; `None` disables password login.
    pub password_hash: Option<String>,
    #[serde(default)]
    pub api_keys: Vec<ApiKey>,
    #[serde(default)]
    pub roles: Vec<String>,
    pub state: RecordState,
    pub format_version: u32,
}

/// Who a request is acting as — the resolved authentication result.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Principal {
    pub name: String,
    pub tenant: String,
    pub roles: Vec<String>,
}
