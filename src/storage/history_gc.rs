//! Durable, restartable physical history collection. Only exact references from
//! verified checkpoints/archive commits can become deletion candidates.
use super::{objects::ObjectStore, recovery};
use crate::formats::{
    journal::{ArchiveCommit, Namespace, MAX_COMMIT_BYTES},
    page_base::PageIndex,
    recovery::{RecoveryRoot, RecoveryState, MAX_CHECKPOINT},
};
use crate::model::{
    objects::{digest, ObjectRef},
    protocol::WalIdentityV1,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
const CONTROL: &str = "maintenance/history-gc/control-v1";
const MAX_CONTROL: usize = 1024 * 1024;
const MAX_PLAN: usize = 64 * 1024 * 1024;
const MAX_OBJECTS: usize = 200_000;
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Borrow {
    pub nonce: [u8; 16],
    pub source: Namespace,
    pub target: Namespace,
    pub expires: i64,
    pub cutoff: i64,
    pub root: Option<ObjectRef>,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct Control {
    regions: BTreeMap<String, Progress>,
    generation: u64,
    borrowers: BTreeMap<String, Borrow>,
    pending: Option<ObjectRef>,
    deleted: usize,
    deleting: bool,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct Progress {
    archive_revision: u64,
    deferred: Option<ObjectRef>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Floor {
    pub identity: WalIdentityV1,
    pub lsn: u64,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Plan {
    pub namespace: Namespace,
    pub root: ObjectRef,
    pub anchor: ObjectRef,
    pub floors: Vec<Floor>,
    pub objects: Vec<ObjectRef>,
    pub deferred: Vec<ObjectRef>,
    pub archive_revision: u64,
}
fn control(store: &dyn ObjectStore) -> Result<(Option<Vec<u8>>, Control), String> {
    let bytes = store.read_optional(CONTROL, MAX_CONTROL)?;
    let state = bytes
        .as_deref()
        .map(serde_json::from_slice)
        .transpose()
        .map_err(|e| e.to_string())?
        .unwrap_or_default();
    Ok((bytes, state))
}
fn save(store: &dyn ObjectStore, old: Option<&[u8]>, mut state: Control) -> Result<(), String> {
    state.generation = state
        .generation
        .checked_add(1)
        .ok_or("GC control generation overflow")?;
    let bytes = serde_json::to_vec(&state).map_err(|e| e.to_string())?;
    if bytes.len() > MAX_CONTROL {
        return Err("GC borrower metadata quota exhausted".into());
    }
    if !store.compare_and_swap(CONTROL, old, &bytes)? {
        return Err("GC control CAS conflict; retry".into());
    }
    Ok(())
}
pub struct BorrowGuard<'a> {
    store: &'a dyn ObjectStore,
    target: String,
    nonce: [u8; 16],
}
impl Drop for BorrowGuard<'_> {
    fn drop(&mut self) {
        // A failed restore must not hold up unrelated GC for an hour. Never
        // remove a completed dependency pin or another reservation's identity.
        if let Ok((bytes, mut c)) = control(self.store) {
            if c.borrowers
                .get(&self.target)
                .is_some_and(|b| b.root.is_none() && b.nonce == self.nonce)
            {
                c.borrowers.remove(&self.target);
                let _ = save(self.store, bytes.as_deref(), c);
            }
        }
    }
}
/// A bounded construction reservation excludes GC until the target's immutable
/// dependency root is registered. Expiry can abort restoration, never authorize
/// a late publisher to expose already-collected objects.
pub fn begin_borrow<'a>(
    store: &'a dyn ObjectStore,
    source: &Namespace,
    target: &Namespace,
    now: i64,
    retention_secs: u64,
) -> Result<BorrowGuard<'a>, String> {
    let (bytes, mut c) = control(store)?;
    if c.pending.is_some() {
        return Err("history GC is pending; retry restoration".into());
    }
    c.borrowers
        .retain(|_, b| b.root.is_some() || now < b.expires);
    let nonce = crate::model::request::new_key(now)?;
    let key = target.prefix()?;
    if c.borrowers.contains_key(&key) {
        return Err("restore namespace already reserved".into());
    }
    if c.borrowers.len() >= 1024 {
        return Err("durable restore dependency quota exhausted".into());
    }
    c.borrowers.insert(
        key.clone(),
        Borrow {
            nonce,
            source: source.clone(),
            target: target.clone(),
            expires: now.saturating_add(3_600_000_000),
            cutoff: now.saturating_sub((retention_secs * 1_000_000) as i64),
            root: None,
        },
    );
    save(store, bytes.as_deref(), c)?;
    Ok(BorrowGuard {
        store,
        target: key,
        nonce,
    })
}
pub fn finish_borrow(
    store: &dyn ObjectStore,
    source: &Namespace,
    root: &RecoveryRoot,
    now: i64,
    reservation: &BorrowGuard<'_>,
) -> Result<(), String> {
    // Register immutable root before its public pointer. An interrupted publish
    // leaves a conservative durable pin that can be inspected/retried.
    let reference = root.reference()?;
    store.put_immutable(&reference.key, &root.encode()?)?;
    let (bytes, mut c) = control(store)?;
    if c.pending.is_some() {
        return Err("GC fenced expired restoration".into());
    }
    let b = c
        .borrowers
        .get_mut(&root.namespace.prefix()?)
        .ok_or("restore reservation expired")?;
    if b.nonce != reservation.nonce
        || reservation.target != root.namespace.prefix()?
        || b.source != *source
        || b.target != root.namespace
        || b.root.is_some()
        || now >= b.expires
    {
        return Err("restore reservation is no longer publishable".into());
    }
    b.root = Some(reference);
    save(store, bytes.as_deref(), c)
}
fn add(objects: &mut BTreeMap<String, ObjectRef>, reference: &ObjectRef) -> Result<(), String> {
    if reference.key.len() > 1024
        || reference
            .key
            .split('/')
            .any(|p| p.is_empty() || p == "." || p == "..")
        || reference.size == 0
        || reference.digest == [0; 32]
    {
        return Err("invalid GC object reference".into());
    }
    if let Some(previous) = objects.insert(reference.key.clone(), reference.clone()) {
        if previous != *reference {
            return Err("GC object identity conflict".into());
        }
    }
    if objects.len() > MAX_OBJECTS {
        return Err("GC graph exceeds metadata work quota".into());
    }
    Ok(())
}
fn base_objects(
    store: &dyn ObjectStore,
    base: &crate::formats::page_base::InstalledBase,
    objects: &mut BTreeMap<String, ObjectRef>,
) -> Result<(), String> {
    add(objects, &base.reference)?;
    let manifest = base.manifest()?;
    for index in manifest.indexes {
        add(objects, &index.object)?;
        let bytes = recovery::read_reference(store, &index.object, MAX_CHECKPOINT)?;
        for chunk in PageIndex::decode(&bytes, &manifest.identity, index.pages)?.chunks {
            add(objects, &chunk.bundle)?;
        }
    }
    Ok(())
}
fn live_state_objects(
    store: &dyn ObjectStore,
    state: &RecoveryState,
    floors: &BTreeMap<crate::model::protocol::StreamKeyV1, u64>,
    objects: &mut BTreeMap<String, ObjectRef>,
) -> Result<(), String> {
    for (key, stream) in &state.streams {
        // Restored roots preserve the state at their cut. Every retained view
        // needs a Base no later than its floor and all subsequent WAL extents.
        let cut = stream
            .head
            .retention
            .gc_floor
            .max(*floors.get(key).unwrap_or(&0))
            .min(stream.head.commit_lsn);
        let base = stream
            .bases
            .iter()
            .rev()
            .find(|b| b.manifest().is_ok_and(|m| m.position.lsn <= cut));
        let floor = base
            .map(|b| b.manifest().map(|m| m.position.lsn))
            .transpose()?
            .unwrap_or(0);
        for b in &stream.bases {
            if b.manifest()?.position.lsn >= floor {
                base_objects(store, b, objects)?;
            }
        }
        for e in &stream.extents {
            if e.last_lsn > floor {
                add(objects, &e.segment)?;
            }
        }
    }
    Ok(())
}
fn archived(
    store: &dyn ObjectStore,
    namespace: &Namespace,
    revision: u64,
) -> Result<Option<(ObjectRef, ArchiveCommit)>, String> {
    let key = namespace.commit_key(revision)?;
    let Some(bytes) = store.read_optional(&key, MAX_COMMIT_BYTES)? else {
        return Ok(None);
    };
    let commit = ArchiveCommit::decode(&bytes)?;
    if commit.namespace != *namespace || commit.revision != revision {
        return Err("foreign GC archive commit".into());
    }
    Ok(Some((
        ObjectRef {
            key,
            size: bytes.len() as u64,
            digest: digest(&bytes),
        },
        commit,
    )))
}
fn protect_borrow(
    store: &dyn ObjectStore,
    b: &Borrow,
    protected: &mut BTreeMap<String, ObjectRef>,
) -> Result<(), String> {
    let mut root =
        recovery::read_root(store, b.root.as_ref().ok_or("restore still constructing")?)?;
    let horizon = root.cursor.revision;
    let floors = recovery::checkpoint(store, &root)?
        .streams
        .into_iter()
        .map(|(k, s)| (k, s.head.retention.gc_floor))
        .collect();
    let mut visited = BTreeSet::new();
    let mut ranges = BTreeMap::<String, (Namespace, u64, u64)>::new();
    loop {
        let reference = root.reference()?;
        if !visited.insert(reference.key.clone()) {
            return Err("cyclic recovery lineage".into());
        }
        add(protected, &reference)?;
        add(protected, &root.checkpoint)?;
        let state = recovery::checkpoint(store, &root)?;
        live_state_objects(store, &state, &floors, protected)?;
        ranges
            .entry(root.namespace.prefix()?)
            .and_modify(|(_, lo, hi)| {
                *lo = (*lo).min(root.cursor.revision);
                *hi = (*hi).max(root.cursor.revision);
            })
            .or_insert((
                root.namespace.clone(),
                root.cursor.revision,
                root.cursor.revision,
            ));
        if root.cursor.time <= b.cutoff {
            break;
        }
        let Some(previous) = root.previous else { break };
        if store
            .read_optional(&previous.key, crate::formats::recovery::MAX_ROOT)?
            .is_none()
        {
            break;
        }
        root = recovery::read_root(store, &previous)?;
    }
    if let Some((_, _, hi)) = ranges.get_mut(&b.source.prefix()?) {
        *hi = (*hi).max(horizon);
    }
    for (_, (namespace, lo, hi)) in ranges {
        for revision in lo.saturating_add(1)..=hi {
            let (reference, commit) =
                archived(store, &namespace, revision)?.ok_or("borrowed PITR archive is missing")?;
            add(protected, &reference)?;
            add(protected, &commit.segment)?;
        }
    }
    Ok(())
}
fn add_retired_state(
    store: &dyn ObjectStore,
    state: &RecoveryState,
    floors: &BTreeMap<crate::model::protocol::StreamKeyV1, u64>,
    candidates: &mut BTreeMap<String, ObjectRef>,
) -> Result<(), String> {
    for (key, stream) in &state.streams {
        let floor = *floors.get(key).unwrap_or(&0);
        for base in &stream.bases {
            if base.manifest()?.position.lsn < floor && store.exists(&base.reference.key)? {
                base_objects(store, base, candidates)?;
            }
        }
        for extent in &stream.extents {
            if extent.last_lsn <= floor && store.exists(&extent.segment.key)? {
                add(candidates, &extent.segment)?;
            }
        }
    }
    Ok(())
}
/// Select a materialized base already present at the oldest retained PITR root.
/// A Base installed later at an old LSN is insufficient for historical replay.
pub fn prepare(
    store: &dyn ObjectStore,
    namespace: &Namespace,
    now: i64,
    retention_secs: u64,
) -> Result<Option<Plan>, String> {
    if !(60..=crate::formats::recovery::DEFAULT_RETENTION_SECS).contains(&retention_secs) {
        return Err("invalid GC retention window".into());
    }
    let (control_bytes, mut c) = control(store)?;
    if let Some(reference) = &c.pending {
        let plan: Plan =
            serde_json::from_slice(&recovery::read_reference(store, reference, MAX_PLAN)?)
                .map_err(|e| e.to_string())?;
        return if plan.namespace == *namespace {
            Ok(Some(plan))
        } else {
            Err("another Region has pending GC".into())
        };
    }
    c.borrowers
        .retain(|_, b| b.root.is_some() || now < b.expires);
    if c.borrowers.values().any(|b| b.root.is_none()) {
        return Err("restoration is registering dependencies".into());
    }
    let Some(latest) = recovery::current_root(store, namespace)? else {
        return Ok(None);
    };
    let current = recovery::checkpoint(store, &latest)?;
    let cutoff = now.saturating_sub((retention_secs * 1_000_000) as i64);
    let mut anchor = latest.clone();
    while anchor.cursor.time > cutoff {
        let Some(previous) = &anchor.previous else {
            return Ok(None);
        };
        let parent = recovery::read_root(store, previous)?;
        if parent.namespace != *namespace {
            return Ok(None);
        };
        if parent.generation >= anchor.generation {
            return Err("invalid GC root chain".into());
        }
        anchor = parent;
    }
    let historical = recovery::checkpoint(store, &anchor)?;
    let mut floors = Vec::new();
    let mut protected = BTreeMap::new();
    let mut candidates = BTreeMap::new();
    let progress = c
        .regions
        .get(&namespace.prefix()?)
        .cloned()
        .unwrap_or_default();
    if let Some(reference) = &progress.deferred {
        let deferred: Vec<ObjectRef> =
            serde_json::from_slice(&recovery::read_reference(store, reference, MAX_PLAN)?)
                .map_err(|e| e.to_string())?;
        for object in deferred {
            add(&mut candidates, &object)?;
        }
    }

    for (key, stream) in &current.streams {
        let Some(old) = historical.streams.get(key) else {
            continue;
        };
        let max_floor = stream.head.retention.floor(stream.head.commit_lsn);
        let floor = old
            .bases
            .iter()
            .rev()
            .find_map(|b| {
                b.manifest()
                    .ok()
                    .filter(|m| m.position.lsn <= max_floor)
                    .map(|m| m.position.lsn)
            })
            .unwrap_or(0);
        let floor = floor.max(stream.head.retention.gc_floor);
        floors.push(Floor {
            identity: stream.head.identity.clone(),
            lsn: floor,
        });
        for base in &stream.bases {
            let lsn = base.manifest()?.position.lsn;
            if lsn < stream.head.retention.gc_floor && !store.exists(&base.reference.key)? {
                continue;
            }
            base_objects(
                store,
                base,
                if lsn < floor {
                    &mut candidates
                } else {
                    &mut protected
                },
            )?;
        }
        for extent in &stream.extents {
            if extent.last_lsn > floor {
                add(&mut protected, &extent.segment)?;
            } else if extent.last_lsn > stream.head.retention.gc_floor
                || store.exists(&extent.segment.key)?
            {
                add(&mut candidates, &extent.segment)?;
            }
        }
    }
    let floor_map = floors
        .iter()
        .map(|f| {
            (
                crate::model::protocol::StreamKeyV1::from(&f.identity),
                f.lsn,
            )
        })
        .collect::<BTreeMap<_, _>>();
    add_retired_state(store, &historical, &floor_map, &mut candidates)?;
    // Metadata-only segments are also collectible before the PITR anchor.
    for revision in progress.archive_revision.saturating_add(1)..=anchor.cursor.revision {
        if let Some((reference, commit)) = archived(store, namespace, revision)? {
            add(&mut candidates, &reference)?;
            add(&mut candidates, &commit.segment)?;
        }
    }
    let mut previous = anchor.previous.clone();
    while let Some(reference) = previous {
        if store
            .read_optional(&reference.key, crate::formats::recovery::MAX_ROOT)?
            .is_none()
        {
            break;
        }
        let root = recovery::read_root(store, &reference)?;
        if root.namespace != *namespace {
            break;
        }
        add(&mut candidates, &reference)?;
        add(&mut candidates, &root.checkpoint)?;
        add_retired_state(
            store,
            &recovery::checkpoint(store, &root)?,
            &floor_map,
            &mut candidates,
        )?;
        previous = root.previous;
    }
    for b in c.borrowers.values() {
        protect_borrow(store, b, &mut protected)?;
    }
    let (deferred, objects): (Vec<_>, Vec<_>) = candidates
        .into_iter()
        .map(|(_, r)| r)
        .partition(|r| protected.contains_key(&r.key));
    if objects.is_empty() && anchor.cursor.revision <= progress.archive_revision {
        return Ok(None);
    }
    let plan = Plan {
        namespace: namespace.clone(),
        root: latest.reference()?,
        anchor: anchor.reference()?,
        floors,
        objects,
        deferred,
        archive_revision: anchor.cursor.revision,
    };
    let bytes = serde_json::to_vec(&plan).map_err(|e| e.to_string())?;
    if bytes.len() > MAX_PLAN {
        return Err("GC plan exceeds work quota".into());
    }
    let reference = ObjectRef {
        key: format!(
            "maintenance/history-gc/plan-{}",
            hex::encode(digest(&bytes))
        ),
        size: bytes.len() as u64,
        digest: digest(&bytes),
    };
    store.put_immutable(&reference.key, &bytes)?;
    c.pending = Some(reference);
    c.deleted = 0;
    c.deleting = false;
    save(store, control_bytes.as_deref(), c)?;
    Ok(Some(plan))
}
/// The caller must first replicate every floor, archive those changes and
/// publish a RecoveryRoot containing them. Recheck the remote recovery proof
/// here so a local crash/retry cannot bypass that ordering.
pub fn collect(
    store: &dyn ObjectStore,
    plan: &Plan,
    max_objects: usize,
) -> Result<(usize, bool), String> {
    let (bytes, mut c) = control(store)?;
    let encoded = serde_json::to_vec(plan).map_err(|e| e.to_string())?;
    let reference = c.pending.as_ref().ok_or("no durable GC decision")?;
    if reference.digest != digest(&encoded) {
        return Err("GC decision changed".into());
    }
    let root = recovery::current_root(store, &plan.namespace)?.ok_or("GC has no recovery proof")?;
    let state = recovery::checkpoint(store, &root)?;
    for floor in &plan.floors {
        let stream = state
            .streams
            .get(&crate::model::protocol::StreamKeyV1::from(&floor.identity))
            .ok_or("GC proof stream missing")?;
        if stream.head.retention.gc_floor < floor.lsn {
            return Err("GC floor is not durably recoverable".into());
        }
    }
    if c.deleted > plan.objects.len() || max_objects == 0 {
        return Err("invalid GC progress/batch".into());
    }
    let end = c
        .deleted
        .saturating_add(max_objects)
        .min(plan.objects.len());
    if !c.deleting {
        c.deleting = true;
        save(store, bytes.as_deref(), c)?;
        return collect(store, plan, max_objects);
    }
    for object in &plan.objects[c.deleted..end] {
        store.delete(&object.key)?;
        crate::support::failpoint::crash("history-gc-after-delete");
    }
    let removed = end - c.deleted;
    c.deleted = end;
    let complete = end == plan.objects.len();
    if complete {
        let deferred = if plan.deferred.is_empty() {
            None
        } else {
            let data = serde_json::to_vec(&plan.deferred).map_err(|e| e.to_string())?;
            let reference = ObjectRef {
                key: format!(
                    "maintenance/history-gc/deferred-{}",
                    hex::encode(digest(&data))
                ),
                size: data.len() as u64,
                digest: digest(&data),
            };
            store.put_immutable(&reference.key, &data)?;
            Some(reference)
        };
        let previous = c
            .regions
            .get(&plan.namespace.prefix()?)
            .map_or(0, |p| p.archive_revision);
        c.regions.insert(
            plan.namespace.prefix()?,
            Progress {
                archive_revision: previous.max(plan.archive_revision),
                deferred,
            },
        );
        c.pending = None;
        c.deleted = 0;
        c.deleting = false;
    }
    save(store, bytes.as_deref(), c)?;
    Ok((removed, complete))
}

/// Cancel only before physical deletion was enabled. Floors may already have
/// advanced; the next plan still discovers extant old references, so a rejected
/// concurrent pin cannot strand garbage or block all future restores.
pub fn abort_uncollected(store: &dyn ObjectStore, plan: &Plan) -> Result<(), String> {
    let (bytes, mut c) = control(store)?;
    let hash = digest(&serde_json::to_vec(plan).map_err(|e| e.to_string())?);
    if c.deleting || c.deleted != 0 || c.pending.as_ref().is_none_or(|r| r.digest != hash) {
        return Err("cannot cancel an active or different GC deletion".into());
    }
    c.pending = None;
    save(store, bytes.as_deref(), c)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn expired_restore_cannot_consume_or_cancel_a_new_reservation() {
        let store = crate::storage::objects::TestStore::default();
        let source = Namespace {
            cluster_id: "source".into(),
            region_id: 1,
            incarnation: 1,
        };
        let target = Namespace {
            cluster_id: "target".into(),
            ..source.clone()
        };
        let old = begin_borrow(&store, &source, &target, 10, 60).unwrap();
        let new = begin_borrow(&store, &source, &target, 3_600_000_011, 60).unwrap();
        assert_ne!(old.nonce, new.nonce);
        drop(old);
        assert_eq!(
            control(&store).unwrap().1.borrowers[&target.prefix().unwrap()].nonce,
            new.nonce
        );
        drop(new);
        assert!(control(&store).unwrap().1.borrowers.is_empty());
    }
}
