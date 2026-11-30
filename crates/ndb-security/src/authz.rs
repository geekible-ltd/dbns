//! Authorisation (spec §17.2): privileges on a principal's roles are
//! unioned; an action passes when any covering privilege grants it.
//! Field-level rules from the granting privilege travel back in
//! [`Access`] so the executor can strip/mask fields on projection.
//!
//! Evaluation happens **before** query execution — callers gate the
//! operation, not the result stream.

use ndb_common::{Error, Result};
use ndb_page::PageIo;
use ndb_transaction::Transaction;

use crate::model::*;
use crate::store::Directory;

fn denied(msg: impl std::fmt::Display) -> Error {
    Error::Security(msg.to_string())
}

/// Authorisation verdict plus the field rules the executor must
/// apply to returned documents (strip `deny`, null `mask`).
#[derive(Clone, Debug, Default)]
pub struct Access {
    pub field_rules: FieldRules,
}

impl<'e, P: PageIo> Directory<'e, P> {
    /// Is `principal` allowed `action` on `(db, coll)`? Returns the
    /// merged field rules when yes; [`Error::Security`] when denied —
    /// a denied check is an error, not a false verdict, so callers
    /// can't forget to enforce.
    pub fn authorize(
        &self,
        txn: &Transaction<'_, P>,
        principal: &Principal,
        action: Action,
        db: &str,
        coll: Option<&str>,
    ) -> Result<Access> {
        let user = self
            .get_user(txn, &principal.name)?
            .ok_or_else(|| denied(format!("unknown principal '{}'", principal.name)))?;
        if user.state != RecordState::Active {
            return Err(denied(format!("user '{}' is suspended", principal.name)));
        }
        // A suspended tenant freezes all of its members.
        if let Some(t) = self.get_tenant(txn, &principal.tenant)?
            && t.state != RecordState::Active {
                return Err(denied(format!("tenant '{}' is suspended", principal.tenant)));
            }
        let owner_of = |d: &str| self.db_owner(txn, d).ok().flatten();

        let mut merged = FieldRules::default();
        let mut granted = false;
        for role_name in &user.roles {
            let Some(role) = self.get_role(txn, role_name)? else {
                continue;
            };
            for priv_ in &role.privileges {
                let scope = match &priv_.resource {
                    // Builtin role wildcard: the principal's own tenant.
                    ResourcePattern::TenantDbs(t) if t.is_empty() => {
                        ResourcePattern::TenantDbs(principal.tenant.clone())
                    }
                    other => other.clone(),
                };
                if !covers(&scope, db, coll, &owner_of) {
                    continue;
                }
                let act = Action(priv_.actions);
                if act.contains(action) || act.contains(Action::ADMIN) {
                    granted = true;
                    if let Some(fr) = &priv_.field_rules {
                        merged.deny.extend(fr.deny.iter().cloned());
                        merged.mask.extend(fr.mask.iter().cloned());
                    }
                }
            }
        }
        if !granted {
            return Err(denied(format!(
                "user '{}' may not {:?} on {}{}{}",
                principal.name,
                action,
                db,
                coll.map(|c| format!("/{c}")).unwrap_or_default(),
                owner_of(db)
                    .map(|t| format!(" (tenant {t})"))
                    .unwrap_or_default(),
            )));
        }
        merged.deny.sort();
        merged.deny.dedup();
        merged.mask.sort();
        merged.mask.dedup();
        Ok(Access {
            field_rules: merged,
        })
    }

    /// Tenant-admin check — may `principal` manage security records?
    /// Cluster `ADMIN` or `USER_ADMIN` on the cluster scope.
    pub fn may_admin(
        &self,
        txn: &Transaction<'_, P>,
        principal: &Principal,
        action: Action,
    ) -> Result<()> {
        self.authorize(txn, principal, action, "_ndb", None)?;
        Ok(())
    }
}
