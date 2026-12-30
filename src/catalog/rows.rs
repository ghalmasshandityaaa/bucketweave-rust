//! The rows of `bucketweave_routes` and `bucketweave_transfers`.

use super::db::{Arg, Row, key};
use crate::domain::limits::{Charge, charges_text, parse_charges};
use crate::domain::state::{Kind, State};

/// Where a logical key lives.
#[derive(Clone, Debug)]
pub(crate) struct Route {
    pub namespace: String,
    pub key: String,
    pub live: bool,
    pub revision: i64,
    pub generation: String,
    pub provider_id: String,
    pub target_fp: String,
    pub physical_key: String,
    pub provider_version: Option<String>,
    /// `managed` or `external`; the bytes of an external object are never deleted.
    pub managed: bool,
    pub size: i64,
    pub stored_size: i64,
    pub sha256: Option<String>,
    pub etag: Option<String>,
    pub content_type: String,
    pub metadata: String,
    pub tags: String,
    pub transform: Option<String>,
    pub copies: i64,
    pub policy_revision: String,
    pub created_at: i64,
    pub updated_at: i64,
}

pub(crate) const ROUTE_COLUMNS: &str = "namespace, logical_key, state, revision, generation, \
    provider_id, target_fp, physical_key, provider_version, ownership, size, stored_size, sha256, \
    etag, content_type, metadata, tags, transform, copies, policy_revision, created_at, updated_at";

impl Route {
    /// Empty in a tombstone, which owns nothing.
    pub(crate) fn ownership(&self) -> &'static str {
        match (self.live, self.managed) {
            (false, _) => "",
            (true, true) => "managed",
            (true, false) => "external",
        }
    }

    pub(crate) fn args(&self) -> [Arg<'_>; 22] {
        [
            key(&self.namespace),
            key(&self.key),
            if self.live { "live" } else { "deleted" }.into(),
            self.revision.into(),
            (&self.generation).into(),
            (&self.provider_id).into(),
            (&self.target_fp).into(),
            key(&self.physical_key),
            (&self.provider_version).into(),
            self.ownership().into(),
            self.size.into(),
            self.stored_size.into(),
            (&self.sha256).into(),
            (&self.etag).into(),
            (&self.content_type).into(),
            (&self.metadata).into(),
            (&self.tags).into(),
            (&self.transform).into(),
            self.copies.into(),
            (&self.policy_revision).into(),
            self.created_at.into(),
            self.updated_at.into(),
        ]
    }

    pub(crate) fn read(row: &Row) -> sqlx::Result<Route> {
        Ok(Route {
            namespace: row.text(0)?,
            key: row.text(1)?,
            live: row.text(2)? == "live",
            revision: row.int(3)?,
            generation: row.text(4)?,
            provider_id: row.text(5)?,
            target_fp: row.text(6)?,
            physical_key: row.text(7)?,
            provider_version: row.opt_text(8)?,
            managed: row.text(9)? != "external",
            size: row.int(10)?,
            stored_size: row.int(11)?,
            sha256: row.opt_text(12)?,
            etag: row.opt_text(13)?,
            content_type: row.text(14)?,
            metadata: row.text(15)?,
            tags: row.text(16)?,
            transform: row.opt_text(17)?,
            copies: row.int(18)?,
            policy_revision: row.text(19)?,
            created_at: row.int(20)?,
            updated_at: row.int(21)?,
        })
    }
}

/// A durable intent for bytes that may exist upstream.
#[derive(Clone, Debug)]
pub(crate) struct Transfer {
    pub id: String,
    pub namespace: String,
    pub key: String,
    pub kind: Kind,
    pub state: State,
    pub generation: String,
    pub base_revision: i64,
    pub provider_id: String,
    pub target_fp: String,
    pub physical_key: String,
    pub staging_key: Option<String>,
    pub provider_version: Option<String>,
    pub remote_upload_id: Option<String>,
    pub part_size: Option<i64>,
    pub size: i64,
    pub stored_size: i64,
    pub sha256: Option<String>,
    pub etag: Option<String>,
    pub content_type: String,
    pub metadata: String,
    pub tags: String,
    pub transform: Option<String>,
    pub caller_scope: Option<String>,
    pub idem_key: Option<String>,
    pub idem_fp: Option<String>,
    pub charges: Vec<Charge>,
    pub attempt: i64,
    pub lease_owner: Option<String>,
    pub lease_until: i64,
    pub fence: i64,
    pub expires_at: Option<i64>,
    pub next_at: i64,
    pub final_after: Option<i64>,
    pub last_error: Option<String>,
    pub result: Option<String>,
    pub policy_revision: String,
    pub created_at: i64,
    pub updated_at: i64,
}

pub(crate) const TRANSFER_COLUMNS: [&str; 38] = [
    "id",
    "namespace",
    "logical_key",
    "kind",
    "state",
    "generation",
    "base_revision",
    "provider_id",
    "target_fp",
    "physical_key",
    "staging_key",
    "provider_version",
    "remote_upload_id",
    "part_size",
    "size",
    "stored_size",
    "sha256",
    "etag",
    "content_type",
    "metadata",
    "tags",
    "transform",
    "caller_scope",
    "idem_key",
    "idem_fp",
    "charges",
    "attempt",
    "lease_owner",
    "lease_until",
    "fence",
    "expires_at",
    "next_at",
    "final_after",
    "last_error",
    "result",
    "policy_revision",
    "created_at",
    "updated_at",
];

impl Transfer {
    pub(crate) fn charges_text(&self) -> String {
        charges_text(&self.charges)
    }

    /// In the order of [`TRANSFER_COLUMNS`]. `charges` is [`Transfer::charges_text`].
    pub(crate) fn args<'a>(&'a self, charges: &'a str) -> [Arg<'a>; 38] {
        [
            (&self.id).into(),
            key(&self.namespace),
            key(&self.key),
            self.kind.as_str().into(),
            self.state.as_str().into(),
            (&self.generation).into(),
            self.base_revision.into(),
            (&self.provider_id).into(),
            (&self.target_fp).into(),
            key(&self.physical_key),
            Arg::Key(self.staging_key.as_deref()),
            (&self.provider_version).into(),
            (&self.remote_upload_id).into(),
            self.part_size.into(),
            self.size.into(),
            self.stored_size.into(),
            (&self.sha256).into(),
            (&self.etag).into(),
            (&self.content_type).into(),
            (&self.metadata).into(),
            (&self.tags).into(),
            (&self.transform).into(),
            (&self.caller_scope).into(),
            (&self.idem_key).into(),
            (&self.idem_fp).into(),
            charges.into(),
            self.attempt.into(),
            (&self.lease_owner).into(),
            self.lease_until.into(),
            self.fence.into(),
            self.expires_at.into(),
            self.next_at.into(),
            self.final_after.into(),
            (&self.last_error).into(),
            (&self.result).into(),
            (&self.policy_revision).into(),
            self.created_at.into(),
            self.updated_at.into(),
        ]
    }

    pub(crate) fn read(row: &Row) -> sqlx::Result<Transfer> {
        let bad = |column: &str| sqlx::Error::ColumnDecode { index: column.to_owned(), source: "unknown value".into() };
        Ok(Transfer {
            id: row.text(0)?,
            namespace: row.text(1)?,
            key: row.text(2)?,
            kind: Kind::parse(&row.text(3)?).ok_or_else(|| bad("kind"))?,
            state: State::parse(&row.text(4)?).ok_or_else(|| bad("state"))?,
            generation: row.text(5)?,
            base_revision: row.int(6)?,
            provider_id: row.text(7)?,
            target_fp: row.text(8)?,
            physical_key: row.text(9)?,
            staging_key: row.opt_text(10)?,
            provider_version: row.opt_text(11)?,
            remote_upload_id: row.opt_text(12)?,
            part_size: row.opt_int(13)?,
            size: row.int(14)?,
            stored_size: row.int(15)?,
            sha256: row.opt_text(16)?,
            etag: row.opt_text(17)?,
            content_type: row.text(18)?,
            metadata: row.text(19)?,
            tags: row.text(20)?,
            transform: row.opt_text(21)?,
            caller_scope: row.opt_text(22)?,
            idem_key: row.opt_text(23)?,
            idem_fp: row.opt_text(24)?,
            charges: parse_charges(&row.text(25)?).ok_or_else(|| bad("charges"))?,
            attempt: row.int(26)?,
            lease_owner: row.opt_text(27)?,
            lease_until: row.int(28)?,
            fence: row.int(29)?,
            expires_at: row.opt_int(30)?,
            next_at: row.int(31)?,
            final_after: row.opt_int(32)?,
            last_error: row.opt_text(33)?,
            result: row.opt_text(34)?,
            policy_revision: row.text(35)?,
            created_at: row.int(36)?,
            updated_at: row.int(37)?,
        })
    }
}
