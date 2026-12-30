//! An authorizer with role presets, tenant prefixes and step-up authentication for irreversible
//! actions.
//!
//! ```ignore
//! let config = config.authorizer(Policy::new(members));
//! client.for_principal(user_id, attributes).delete(key, None).await?;
//! ```
//!
//! Your application replaces the [`Directory`] with a lookup in its own users. It is asked at every
//! decision, so a role that was taken away counts at once, also between `presign_put` and
//! `complete_upload`. For an irreversible action pass the time in ms at which the user last proved a
//! second factor as the attribute [`STRONG_AUTH_AT`], from your session and never from the request.

use crate::{Clock, system_clock};
use bucketweave::ports::{AccessRequest, Authorizer, BoxFuture};
use std::time::Duration;

/// The attribute with the time of the last strong login, in ms.
pub const STRONG_AUTH_AT: &str = "strong_auth_at";
/// How long a strong login counts.
pub const STEP_UP: Duration = Duration::from_secs(300);

const VIEW: &[&str] = &["read", "list", "presign-read"];
const CHANGE: &[&str] = &["write", "delete", "presign-write", "complete", "abort", "copy-source", "copy-destination"];
const OPERATE: &[&str] = &["version-read", "maintain", "export", "audit"];
/// These need a strong login that is not old.
pub const IRREVERSIBLE: &[&str] = &["permanent-delete", "bypass-retention", "admin"];

/// The presets.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Viewer,
    Developer,
    Operator,
    Administrator,
}

impl Role {
    pub fn may(self, action: &str) -> bool {
        let sets: &[&[&str]] = match self {
            Role::Viewer => &[VIEW],
            Role::Developer => &[VIEW, CHANGE, &["version-read"]],
            Role::Operator => &[VIEW, OPERATE],
            Role::Administrator => &[VIEW, CHANGE, OPERATE, IRREVERSIBLE, &["version-delete"]],
        };
        sets.iter().any(|set| set.contains(&action))
    }
}

/// What your directory knows about a user.
#[derive(Clone, Debug)]
pub struct Member {
    pub role: Role,
    /// Allows only keys below `<tenant>/`. `None`: platform staff, with every key and the calls that
    /// have no key.
    pub tenant: Option<String>,
}

/// Your users.
pub trait Directory: Send + Sync {
    fn member<'a>(&'a self, principal: &'a str) -> BoxFuture<'a, Option<Member>>;
}

/// Decides by role.
pub struct Policy<D> {
    members: D,
    now: Clock,
}

impl<D: Directory> Policy<D> {
    pub fn new(members: D) -> Self {
        Policy { members, now: system_clock() }
    }

    pub fn with_clock(mut self, now: Clock) -> Self {
        self.now = now;
        self
    }

    fn is_recent(&self, request: &AccessRequest) -> bool {
        let proved = request.attributes.get(STRONG_AUTH_AT).and_then(|at| at.parse::<i64>().ok());
        proved.is_some_and(|at| (0..=STEP_UP.as_millis() as i64).contains(&(self.now)().saturating_sub(at)))
    }
}

impl<D: Directory> Authorizer for Policy<D> {
    fn allow<'a>(&'a self, request: &'a AccessRequest) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            let Some(member) = self.members.member(&request.principal).await else {
                return false;
            };
            if let Some(tenant) = &member.tenant {
                let own = |key: &str| key.strip_prefix(tenant.as_str()).is_some_and(|rest| rest.starts_with('/'));
                let scope = request.key.as_deref().or(request.prefix.as_deref());
                if !scope.is_some_and(own) || !request.target_key.as_deref().is_none_or(own) {
                    return false;
                }
            }
            member.role.may(request.action) && (!IRREVERSIBLE.contains(&request.action) || self.is_recent(request))
        })
    }
}
