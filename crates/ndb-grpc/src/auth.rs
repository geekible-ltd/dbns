//! gRPC authentication + authorisation (spec §16.4, §17.2–17.3).
//!
//! [`Authz`] is a tonic [`Interceptor`] wrapped per-service by
//! `ndb-server`: it resolves `authorization: Bearer <token>` to a
//! [`Principal`] via the shared [`Security`] (session → api-key) and
//! stashes it in request extensions. Per-RPC authorisation happens in
//! the service methods via `ServerState::gate` — request bodies carry
//! `database`/`collection` the interceptor can't see.
//!
//! `security: None` (auth disabled) injects an open principal and
//! `gate` short-circuits — same model as REST.

use std::sync::Arc;

use ndb_page::PageIo;
use ndb_security::{Access, Action, Directory, Principal, GLOBAL_TENANT};
use tonic::service::Interceptor;
use tonic::{Request, Status};

use crate::ServerState;

/// Synthetic principal for open mode — `gate` never evaluates it.
fn open_principal() -> Principal {
    Principal {
        name: "_open".into(),
        tenant: GLOBAL_TENANT.into(),
        roles: vec![],
    }
}

/// Per-service auth interceptor — cloneable handle on server state.
/// Manual `Clone`: derive would demand `P: Clone` (storage backends
/// aren't); only the `Arc` is cloned.
pub struct Authz<P: PageIo + Send + Sync + 'static>(pub Arc<ServerState<P>>);

impl<P: PageIo + Send + Sync + 'static> Clone for Authz<P> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<P: PageIo + Send + Sync + 'static> Interceptor for Authz<P> {
    fn call(&mut self, mut req: Request<()>) -> Result<Request<()>, Status> {
        let Some(sec) = &self.0.security else {
            req.extensions_mut().insert(open_principal());
            return Ok(req);
        };
        // Credential order: explicit bearer token, then the TLS
        // client-cert CN (mTLS identity, §17.4).
        let token = req
            .metadata()
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .map(str::to_string);
        let p = match token {
            Some(t) => sec
                .authenticate_bearer(&self.0.engine, &t)
                .map_err(|e| Status::internal(format!("auth: {e}")))?
                .ok_or_else(|| Status::unauthenticated("invalid token"))?,
            None => self
                .principal_from_client_cert(&req)
                .ok_or_else(|| Status::unauthenticated("no credential"))?,
        };
        req.extensions_mut().insert(p);
        Ok(req)
    }
}

impl<P: PageIo + Send + Sync + 'static> Authz<P> {
    /// Leaf client-cert CN → user record → principal (mTLS hook).
    /// `None` when the connection presents no usable cert or the CN
    /// names no active user — certificate auth never fails open.
    fn principal_from_client_cert(&self, req: &Request<()>) -> Option<Principal> {
        let leaf = req.peer_certs()?.first()?.clone();
        let (_, cert) = x509_parser::parse_x509_certificate(&leaf).ok()?;
        let cn = cert
            .subject()
            .iter_common_name()
            .next()
            .and_then(|a| a.as_str().ok())?
            .to_string();
        let dir = Directory::new(&self.0.engine);
        let txn = dir.read_txn().ok()?;
        let u = dir.get_user(&txn, &cn).ok()??;
        (u.state == ndb_security::RecordState::Active).then_some(Principal {
            name: u.name,
            tenant: u.tenant,
            roles: u.roles,
        })
    }
}

impl<P: PageIo + Send + Sync + 'static> ServerState<P> {
    /// The interceptor-resolved principal for this request.
    #[allow(clippy::result_large_err)]
    pub(crate) fn principal<T>(r: &Request<T>) -> Result<Principal, Status> {
        r.extensions()
            .get::<Principal>()
            .cloned()
            .ok_or_else(|| Status::internal("auth extension missing"))
    }

    /// Per-RPC §17.2 gate — denied is [`Status::permission_denied`].
    /// Open mode always grants with empty field rules.
    #[allow(clippy::result_large_err)]
    pub(crate) fn gate(
        &self,
        principal: &Principal,
        action: Action,
        db: &str,
        coll: Option<&str>,
    ) -> Result<Access, Status> {
        match &self.security {
            None => Ok(Access::default()),
            Some(_) => {
                let dir = Directory::new(&self.engine);
                let txn = dir
                    .read_txn()
                    .map_err(|e| Status::internal(format!("auth txn: {e}")))?;
                dir.authorize(&txn, principal, action, db, coll)
                    .map_err(|e| Status::permission_denied(e.to_string()))
            }
        }
    }
}
