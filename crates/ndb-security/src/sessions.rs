//! Session tokens (spec §17.3) — in-memory, TTL'd, node-local.
//!
//! A session is a `Principal` minted by a successful password login.
//! Tokens are `ndb_s_` + 24 random bytes; resolution is a hashmap hit,
//! expiry is lazy (checked and swept on access — no background task).
//! Sessions do NOT survive restart and are not replicated — on a
//! cluster each node holds its own; API keys are the stable
//! cross-node credential until session replication lands.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use rand_core::{OsRng, RngCore};

use crate::model::Principal;

/// Default session lifetime — 24 hours.
pub const DEFAULT_SESSION_TTL: Duration = Duration::from_secs(24 * 3600);

struct Session {
    principal: Principal,
    expires: Instant,
}

/// Minted session tokens — share one `Arc` across REST + gRPC so a
/// login on either protocol authenticates both.
pub struct SessionStore {
    inner: Mutex<HashMap<String, Session>>,
    ttl: Duration,
}

impl SessionStore {
    pub fn new(ttl: Duration) -> Self {
        Self {
            inner: Mutex::new(HashMap::new()),
            ttl,
        }
    }

    /// Mint a token for `principal`.
    pub fn issue(&self, principal: Principal) -> String {
        let mut raw = [0u8; 24];
        OsRng.fill_bytes(&mut raw);
        let token = format!(
            "ndb_s_{}",
            raw.iter().map(|b| format!("{b:02x}")).collect::<String>()
        );
        let mut g = self.inner.lock().unwrap();
        self.sweep(&mut g);
        g.insert(
            token.clone(),
            Session {
                principal,
                expires: Instant::now() + self.ttl,
            },
        );
        token
    }

    /// Token → principal; `None` for unknown or expired.
    pub fn resolve(&self, token: &str) -> Option<Principal> {
        let mut g = self.inner.lock().unwrap();
        match g.get(token) {
            Some(s) if s.expires > Instant::now() => Some(s.principal.clone()),
            Some(_) => {
                g.remove(token);
                None
            }
            None => {
                self.sweep(&mut g);
                None
            }
        }
    }

    /// Drop a session (logout) — returns whether it existed.
    pub fn revoke(&self, token: &str) -> bool {
        self.inner.lock().unwrap().remove(token).is_some()
    }

    /// Drop every expired entry — called on writes, O(live set).
    fn sweep(&self, g: &mut HashMap<String, Session>) {
        let now = Instant::now();
        g.retain(|_, s| s.expires > now);
    }
}
