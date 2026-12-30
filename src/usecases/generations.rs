//! What becomes of a stored generation: replaced, kept as a version, copied, removed
//! (EXTENSIONS section 2).
//!
//! Every path that gives up published bytes goes through [`Engine::discard`] or
//! [`Engine::drop_copy`], and every path that makes a generation current through
//! [`Engine::install`].

use super::jobs::NewJob;
use super::publish::{Doomed, TERMINAL_KEEP_MS};
use crate::catalog::{Fail, Features, History, Ledger, Reads, Replica, Route, Transfer, Tx, Version, records};
use crate::domain::jobs::JobKey;
use crate::domain::limits::{charges_text, occupancy};
use crate::domain::state::State;
use crate::engine::{Engine, Live};
use crate::error::{Code, Error};
use serde_json::json;

type Attempt<T> = std::result::Result<T, Fail>;

/// A stored generation of a key: current, or an older version.
#[derive(Clone, Debug)]
pub(crate) struct Generation {
    /// The route, when this is the current generation.
    pub route: Option<Route>,
    /// Its row in the versions, when it has one.
    pub version: Option<Version>,
    /// What describes it: the route, else the version.
    pub holder: Version,
    /// All copies in the order they are read. A generation without rows of its own has the one
    /// that its holder describes.
    pub copies: Vec<Replica>,
    /// Revision of the route of the key, which can be at another generation or deleted.
    pub latest: Option<i64>,
}

impl Generation {
    pub(crate) fn healthy(&self) -> impl Iterator<Item = &Replica> {
        self.copies.iter().filter(|copy| copy.is_healthy())
    }

    /// Fails with `RETENTION` when nothing may delete the bytes.
    pub(crate) fn check_removable(&self, now: i64) -> crate::Result<()> {
        check_removable(self.version.as_ref(), now)
    }
}

pub(crate) fn check_removable(version: Option<&Version>, now: i64) -> crate::Result<()> {
    match version {
        Some(version) if version.is_protected(now) => {
            Err(Error::detail(Code::Retention, "the generation is under retention or legal hold"))
        }
        _ => Ok(()),
    }
}

/// The row for the copy that a route or a version describes.
pub(crate) async fn copy_of(on: &mut impl Reads, live: &Live, holder: &Version, now: i64) -> Attempt<Replica> {
    let scope = live.scope(on, &holder.namespace, &holder.provider_id, &holder.target_fp).await?;
    Ok(Replica {
        namespace: holder.namespace.clone(),
        generation: holder.generation.clone(),
        target_fp: holder.target_fp.clone(),
        provider_id: holder.provider_id.clone(),
        logical_key: holder.logical_key.clone(),
        physical_key: holder.physical_key.clone(),
        provider_version: holder.provider_version.clone(),
        ownership: holder.ownership.clone(),
        state: records::HEALTHY.to_owned(),
        stored_size: holder.stored_size,
        etag: holder.etag.clone(),
        transfer_id: None,
        charges: charges_text(&occupancy(&scope, holder.stored_size)),
        verified_at: None,
        last_error: None,
        created_at: now,
        updated_at: now,
    })
}

/// The primary first, then the base order of the providers.
pub(crate) fn sort_copies(live: &Live, primary_fp: &str, copies: &mut [Replica]) {
    copies.sort_by_cached_key(|copy| {
        let target = live.snap.recorded(&copy.provider_id, &copy.target_fp);
        let place = target.map(|target| (target.priority, target.ordinal));
        (copy.target_fp != primary_fp, place.is_none(), place, copy.provider_id.clone())
    });
}

/// A generation of a key, the current one for `None`. In a transaction the route is locked, which
/// guards everything about the key.
pub(crate) async fn find_generation(
    on: &mut impl Reads,
    live: &Live,
    features: &Features,
    key: &str,
    generation: Option<&str>,
    now: i64,
) -> Attempt<Option<Generation>> {
    let route = records::route(on, &live.snap.namespace, key).await?;
    generation_of(on, live, features, route, key, generation, now).await
}

/// The same for a route that was read already.
pub(crate) async fn generation_of(
    on: &mut impl Reads,
    live: &Live,
    features: &Features,
    route: Option<Route>,
    key: &str,
    generation: Option<&str>,
    now: i64,
) -> Attempt<Option<Generation>> {
    let namespace = &live.snap.namespace;
    let latest = route.as_ref().map(|route| route.revision);
    let route = route.filter(|route| route.live && generation.is_none_or(|wanted| wanted == route.generation));
    let Some(wanted) = generation.or(route.as_ref().map(|route| route.generation.as_str())) else {
        return Ok(None);
    };
    let version = match features.has("versions") {
        true => records::version(on, namespace, wanted).await?,
        false => None,
    };
    let version = version.filter(|version| version.logical_key == key && !version.is_marker());
    let Some(holder) = route.as_ref().map(Version::of).or_else(|| version.clone()) else {
        return Ok(None);
    };
    let mut copies = match features.has("replicas") {
        true => records::copies(on, namespace, wanted).await?,
        false => Vec::new(),
    };
    if copies.iter().all(|copy| copy.state == records::WRITING) {
        copies.push(copy_of(on, live, &holder, now).await?);
    }
    sort_copies(live, &holder.target_fp, &mut copies);
    Ok(Some(Generation { route, version, holder, copies, latest }))
}

impl Engine {
    /// Hands every copy of a generation that nothing refers to any more to a cleanup row. The
    /// caller has checked the retention, and removes the row that referred to it.
    pub(crate) async fn discard(
        &self,
        tx: &mut Tx,
        live: &Live,
        features: &Features,
        holder: &Version,
        ledger: &mut Ledger,
        now: i64,
    ) -> Attempt<Vec<Transfer>> {
        let mut copies = Vec::new();
        if features.has("replicas") {
            copies = records::copies(tx, &holder.namespace, &holder.generation).await?;
            // A copy that is being written belongs to its transfer, which will find it out.
            copies.retain(|copy| copy.state != records::WRITING);
            for copy in &copies {
                tx.remove_row(copy).await?;
            }
        }
        if copies.is_empty() {
            copies.push(copy_of(tx, live, holder, now).await?);
        }
        let mut cleanups = Vec::with_capacity(copies.len());
        for copy in &copies {
            cleanups.push(self.drop_copy(tx, holder, copy, now, ledger, now).await?);
        }
        Ok(cleanups)
    }

    /// Stores the cleanup row of one published copy. Its row in the replicas is removed by the
    /// caller. Adopted bytes are not ours to delete, but they stop counting at once.
    pub(crate) async fn drop_copy(
        &self,
        tx: &mut Tx,
        holder: &Version,
        copy: &Replica,
        next_at: i64,
        ledger: &mut Ledger,
        now: i64,
    ) -> Attempt<Transfer> {
        let mut row = Doomed {
            namespace: &copy.namespace,
            key: &copy.logical_key,
            generation: &copy.generation,
            provider_id: &copy.provider_id,
            target_fp: &copy.target_fp,
            physical_key: &copy.physical_key,
            version: copy.provider_version.as_deref(),
            size: copy.stored_size,
            policy_revision: &holder.policy_revision,
            final_after: None,
            charges: copy.held()?,
        }
        .row(now);
        row.next_at = next_at;
        if copy.ownership == "external" {
            ledger.release(&row.charges);
            row.charges.clear();
            row.state = State::Done;
            row.next_at = now + TERMINAL_KEEP_MS;
        }
        tx.insert_transfer(&row).await?;
        Ok(row)
    }

    /// The live generation of `route` is replaced or deleted. Without cleanup rows it stays as a
    /// version.
    pub(crate) async fn retire(
        &self,
        tx: &mut Tx,
        live: &Live,
        features: &Features,
        route: &Route,
        ledger: &mut Ledger,
        now: i64,
    ) -> Attempt<Vec<Transfer>> {
        if features.has("versions") {
            if tx.end_current(&route.namespace, &route.key, now).await? {
                return Ok(Vec::new());
            }
            if features.history == History::Enabled {
                let row = Version { noncurrent_at: Some(now), updated_at: now, ..Version::row_of(route) };
                tx.insert_row(&row).await?;
                return Ok(Vec::new());
            }
        }
        self.discard(tx, live, features, &Version::of(route), ledger, now).await
    }

    /// Makes `route` the current state of its key, and retires what `previous` held. The caller
    /// has locked the route. `copies` are the healthy ones when there are several. Returns the
    /// cleanup rows of the previous generation, or `None` when somebody else changed the route.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn install(
        &self,
        tx: &mut Tx,
        live: &Live,
        features: &Features,
        route: &Route,
        previous: Option<&Route>,
        copies: &[Replica],
        ledger: &mut Ledger,
        now: i64,
    ) -> Attempt<Option<Vec<Transfer>>> {
        let saved = match previous {
            Some(previous) => tx.update_route(route, previous.revision).await?,
            // Two first writers: the row of the other one is already there.
            None => tx.insert_route(route).await?,
        };
        if !saved {
            return Ok(None);
        }
        let cleanups = match previous {
            Some(previous) if previous.live => self.retire(tx, live, features, previous, ledger, now).await?,
            _ => {
                if features.has("versions") {
                    // The marker of the delete is not current any more.
                    tx.end_current(&route.namespace, &route.key, now).await?;
                }
                Vec::new()
            }
        };
        let row = Version::of(route);
        if features.has("replicas") {
            for copy in copies {
                tx.put_row(copy).await?;
            }
            if copies.is_empty() {
                let only = copy_of(tx, live, &row, now).await?;
                tx.put_row(&only).await?;
            }
        }
        if features.history == History::Enabled {
            tx.insert_row(&Version { created_at: now, ..row }).await?;
        }
        Ok(Some(cleanups))
    }

    /// After its copies changed: the route and the version name a healthy copy, and the route
    /// counts them. With no healthy copy left they stay as they are, and the route counts zero.
    pub(crate) async fn repoint(
        &self,
        tx: &mut Tx,
        live: &Live,
        found: Generation,
        mut copies: Vec<Replica>,
        now: i64,
    ) -> Attempt<Generation> {
        let Generation { mut route, mut version, mut holder, mut latest, .. } = found;
        sort_copies(live, &holder.target_fp, &mut copies);
        let healthy = copies.iter().filter(|copy| copy.is_healthy()).count() as i64;
        let first = copies.iter().find(|copy| copy.is_healthy());
        if let Some(route) = &mut route {
            let before = route.revision;
            if let Some(copy) = first {
                route.provider_id.clone_from(&copy.provider_id);
                route.target_fp.clone_from(&copy.target_fp);
                route.physical_key.clone_from(&copy.physical_key);
                route.provider_version.clone_from(&copy.provider_version);
                route.managed = copy.ownership != "external";
                route.etag.clone_from(&copy.etag);
            }
            route.copies = healthy;
            route.revision += 1;
            route.updated_at = now;
            if !tx.update_route(route, before).await? {
                return Err(Error::new(Code::Conflict).into());
            }
            latest = Some(route.revision);
        }
        if let Some(version) = &mut version
            && let Some(copy) = first.filter(|copy| copy.target_fp != version.target_fp)
        {
            version.provider_id.clone_from(&copy.provider_id);
            version.target_fp.clone_from(&copy.target_fp);
            version.physical_key.clone_from(&copy.physical_key);
            version.provider_version.clone_from(&copy.provider_version);
            version.ownership.clone_from(&copy.ownership);
            version.etag.clone_from(&copy.etag);
            version.updated_at = now;
            tx.save_row(version).await?;
        }
        if let Some(current) = route.as_ref().map(Version::of).or_else(|| version.clone()) {
            holder = current;
        }
        Ok(Generation { route, version, holder, copies, latest })
    }

    /// Stores a repair job in this transaction, where jobs are on: a read or a check must not
    /// turn them on.
    pub(crate) async fn want_copies(
        &self,
        tx: &mut Tx,
        features: &Features,
        holder: &Version,
        copies: usize,
        now: i64,
    ) -> Attempt<()> {
        if features.has("jobs") {
            let job = NewJob {
                logical_key: Some(&holder.logical_key),
                generation: Some(&holder.generation),
                ..NewJob::new(JobKey::Repair(&holder.generation), json!({ "copies": copies.to_string() }))
            };
            self.add_job(tx, &holder.namespace, &job, now).await?;
        }
        Ok(())
    }
}
