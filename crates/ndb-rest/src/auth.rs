//! Authentication middleware (spec §15.7, §17.3).
//!
//! `AppState::security` drives behaviour:
//! - `None` (auth disabled): every request gets the [`OPEN_PRINCIPAL`]
//!   and `gate` calls short-circuit — local/development mode per §15.8.
//! - `Some`: `Authorization: Bearer <token>` resolves session tokens
//!   first, then API keys (hash index), via `ndb_security`. The
//!   resulting [`Principal`] travels to handlers in request extensions;
//!   per-route authorisation happens in `AppState::gate`.
//!
//! Unauthenticated paths: `/api/v1/{health,ready,auth/login}`.

use axum::extract::{Request, State};
use axum::http::{StatusCode, header::AUTHORIZATION};
use axum::middleware::Next;
use axum::response::Response;
use ndb_audit::{AuditKind, AuditOutcome};
use ndb_page::PageIo;
use ndb_security::{Principal, GLOBAL_TENANT};
use std::sync::Arc;

use crate::AppState;

/// Synthetic principal used when authentication is disabled — `gate`
/// never evaluates it (open mode short-circuits).
pub fn open_principal() -> Principal {
    Principal {
        name: "_open".into(),
        tenant: GLOBAL_TENANT.into(),
        roles: vec![],
    }
}

/// Paths exempt from authentication (probes + login). The middleware
/// runs inside the `/api/v1` nest — axum strips the nest prefix, so
/// these are the inner paths.
const UNAUTHENTICATED: &[&str] = &["/health", "/ready", "/auth/login"];

/// Axum middleware: resolve the Bearer token to a [`Principal`] and
/// stash it in request extensions. 401 when auth is on and the token
/// is missing/unknown — authorization itself is per-handler.
pub async fn auth_middleware<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    mut req: Request,
    next: Next,
) -> Result<Response, StatusCode> {
    let Some(sec) = &st.security else {
        req.extensions_mut().insert(open_principal());
        return Ok(next.run(req).await);
    };
    if UNAUTHENTICATED.contains(&req.uri().path()) {
        return Ok(next.run(req).await);
    }
    let Some(token) = req
        .headers()
        .get(AUTHORIZATION)
        .and_then(|h| h.to_str().ok())
        .and_then(|h| h.strip_prefix("Bearer "))
    else {
        metrics::counter!("ndb_authn_failures_total", "reason" => "missing_credential")
            .increment(1);
        st.audit(
            AuditKind::Authentication,
            AuditOutcome::Failure,
            None,
            req.uri().path(),
            "missing credential",
        );
        return Err(StatusCode::UNAUTHORIZED);
    };
    let principal = match sec.authenticate_bearer(&st.engine, token) {
        Ok(Some(p)) => p,
        Ok(None) => {
            metrics::counter!("ndb_authn_failures_total", "reason" => "bad_token")
                .increment(1);
            st.audit(
                AuditKind::Authentication,
                AuditOutcome::Failure,
                None,
                req.uri().path(),
                "unknown bearer token",
            );
            return Err(StatusCode::UNAUTHORIZED);
        }
        Err(_) => return Err(StatusCode::INTERNAL_SERVER_ERROR),
    };
    req.extensions_mut().insert(principal);
    Ok(next.run(req).await)
}
