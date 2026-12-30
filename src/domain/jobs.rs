//! Names of work that is done in steps (EXTENSIONS section 6).

use super::json::sha256_hex;

/// So many failures in a row end a job.
pub(crate) const GIVE_UP_AFTER: i64 = 10;

/// What a job is about. Two open jobs of a namespace never have the same one.
#[derive(Clone, Copy, Debug)]
pub(crate) enum JobKey<'a> {
    /// A generation that has too few copies.
    Repair(&'a str),
    Backfill,
    /// Fingerprint of the target.
    Drain(&'a str),
    MovePrefix {
        from: &'a str,
        to: &'a str,
    },
    Sync(&'a str),
    Lifecycle(&'a str),
    Scrub,
    Import {
        target_fp: &'a str,
        prefix: &'a str,
    },
}

impl JobKey<'_> {
    pub(crate) fn kind(&self) -> &'static str {
        match self {
            JobKey::Repair(_) => "repair",
            JobKey::Backfill => "backfill",
            JobKey::Drain(_) => "drain",
            JobKey::MovePrefix { .. } => "move-prefix",
            JobKey::Sync(_) => "sync",
            JobKey::Lifecycle(_) => "lifecycle",
            JobKey::Scrub => "scrub",
            JobKey::Import { .. } => "import",
        }
    }

    pub(crate) fn dedupe_key(&self) -> String {
        match self {
            JobKey::Backfill | JobKey::Scrub => self.kind().to_owned(),
            JobKey::Repair(name) | JobKey::Drain(name) | JobKey::Sync(name) | JobKey::Lifecycle(name) => {
                format!("{}:{name}", self.kind())
            }
            JobKey::MovePrefix { from, to } => format!("move:{}", sha256_hex(format!("{from}\n{to}"))),
            JobKey::Import { target_fp, prefix } => {
                format!("import:{}", sha256_hex(format!("{target_fp}\n{prefix}")))
            }
        }
    }
}
