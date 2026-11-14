//! GC authority is Raft; object deletion requires a published recovery proof.
use super::*;
pub(super) fn collect_history(
    service: &KeeperService,
    handle: &Handle,
    namespace: &crate::formats::journal::Namespace,
    store: &dyn crate::storage::objects::ObjectStore,
    now: i64,
    retention_secs: u64,
) -> Result<(usize, bool), String> {
    let region = service
        .region(namespace.region_id)
        .map_err(|e| e.to_string())?;
    if namespace.cluster_id != service.cluster_id || namespace.incarnation != region.incarnation {
        return Err("GC namespace does not belong to Keeper".into());
    }
    handle
        .block_on(region.linearizable_region())
        .map_err(|e| e.to_string())?;
    recovery::update_recovery_root(&region, handle, store, namespace, true)?;
    let Some(plan) = crate::storage::history_gc::prepare(store, namespace, now, retention_secs)?
    else {
        return Ok((0, true));
    };
    let advance = (|| -> Result<(), String> {
        for floor in &plan.floors {
            match handle
                .block_on(region.write_region(RaftAppRequest::AdvanceGc {
                    identity: floor.identity.clone(),
                    floor: floor.lsn,
                }))
                .map_err(|e| e.to_string())?
            {
                RaftAppResponse::ReadView(result) => result.map_err(|e| e.to_string())?,
                other => return Err(format!("unexpected GC floor response: {other:?}")),
            }
        }
        Ok(())
    })();
    if let Err(error) = advance {
        let _ = crate::storage::history_gc::abort_uncollected(store, &plan);
        return Err(error);
    }
    crate::support::failpoint::crash("history-gc-after-floor");
    let seq = handle
        .block_on(region.region_state.journal_state())?
        .region_seq;
    for _ in 0..16 {
        if handle
            .block_on(region.region_state.journal_state())?
            .archived_seq
            >= seq
        {
            break;
        }
        archive_region(
            service,
            handle,
            namespace.clone(),
            store,
            archive::ArchiveMode::One,
        )?;
    }
    recovery::update_recovery_root(&region, handle, store, namespace, true)?;
    crate::support::failpoint::crash("history-gc-after-recovery-root");
    crate::storage::history_gc::collect(store, &plan, 16)
}
