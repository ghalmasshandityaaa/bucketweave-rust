//! Checks when a client opens or gets a new configuration (SPEC section 5.4).

use crate::catalog::{Db, Fail, Reads, Tx, args, key, transact};
use crate::domain::config::{Snapshot, Target};
use crate::domain::json::{canonical, sha256_hex};
use crate::domain::limits::limits_value;
use crate::engine::{PLACE, SHARED, scope_row};
use crate::error::{Code, Error, Result};
use std::collections::BTreeMap;

/// What a row that is compared at open stands for.
enum Meaning<'a> {
    /// The limits of a billing group.
    Group(&'a Target),
    /// The bucket of a target. Never compared, because the fingerprint in the name says it too.
    Place(&'a Target),
    /// The billing group of a target.
    Scope(&'a Target),
    /// The target of a provider id.
    Id(&'a Target),
}

/// The rows by namespace and name, with the position of the provider.
type Records<'a> = BTreeMap<(&'a str, String), (usize, Meaning<'a>)>;

/// Every engine locks these rows one by one in this order, so that clients that open a new database
/// together do not wait for each other in a circle.
fn records(snap: &Snapshot) -> Records<'_> {
    let namespace = snap.namespace.as_str();
    let enabled = snap.targets.iter().enumerate().filter(|(_, target)| target.is_enabled());
    enabled
        .flat_map(|(index, target)| {
            [
                ((SHARED, format!("meta:group:{}", target.group)), (index, Meaning::Group(target))),
                ((SHARED, format!("{PLACE}{}", target.fp)), (index, Meaning::Place(target))),
                ((namespace, scope_row(&target.fp)), (index, Meaning::Scope(target))),
                ((namespace, format!("meta:target:{}", target.id)), (index, Meaning::Id(target))),
            ]
        })
        .collect()
}

#[cfg(test)]
pub(crate) fn lock_order(snap: &Snapshot) -> Vec<(&str, String)> {
    records(snap).into_keys().collect()
}

/// Records what every provider id and billing group means, or compares it with the record.
pub(crate) async fn check_records(db: &Db, snap: &Snapshot, adopt_policy: bool, now: i64) -> Result<()> {
    let records = records(snap);
    if records.is_empty() {
        return Ok(());
    }
    transact!(db, tx => {
        for ((namespace, name), (index, meaning)) in &records {
            let known = tx.lock_cursor(namespace, name, now).await?;
            let hash;
            let value = match meaning {
                Meaning::Group(target) => {
                    hash = sha256_hex(canonical(&limits_value(&target.limits)));
                    &hash
                }
                Meaning::Place(target) => &target.place,
                Meaning::Scope(target) => &target.group,
                Meaning::Id(target) => &target.fp,
            };
            if known == *value {
                continue;
            }
            let refused = match meaning {
                _ if known.is_empty() => None,
                Meaning::Place(_) => None,
                Meaning::Group(_) => (!adopt_policy).then_some((Code::PolicyConflict, "limits")),
                // What is stored there counts for the old group, and would be released from the new one.
                Meaning::Scope(target) => {
                    is_in_use(&mut tx, namespace, &target.fp).await?.then_some((Code::ConfigConflict, "billingGroup"))
                }
                Meaning::Id(_) => Some((Code::ConfigConflict, "id")),
            };
            if let Some((code, field)) = refused {
                return Err(Error::detail(code, format!("providers[{index}].{field}")).into());
            }
            tx.put_cursor(namespace, name, value, now).await?;
        }
        Ok(())
    })?;
    Ok(())
}

/// Whether anything in the namespace refers to the target.
async fn is_in_use(tx: &mut Tx, namespace: &str, target_fp: &str) -> std::result::Result<bool, Fail> {
    let features = tx.features(namespace).await?;
    let mut sql = "SELECT 1 FROM bucketweave_routes WHERE namespace = ? AND target_fp = ? AND state = 'live' \
                   UNION SELECT 1 FROM bucketweave_transfers WHERE namespace = ? AND target_fp = ? AND state IN \
                   ('reserved', 'transmitting', 'issued', 'verifying', 'uncertain', 'pending')"
        .to_owned();
    let mut args = args![key(namespace), target_fp, key(namespace), target_fp].to_vec();
    for table in ["versions", "replicas"] {
        if features.has(table) {
            sql += &format!(" UNION SELECT 1 FROM bucketweave_{table} WHERE namespace = ? AND target_fp = ?");
            args.extend(args![key(namespace), target_fp]);
        }
    }
    Ok(!tx.query(&sql, &args).await?.is_empty())
}
