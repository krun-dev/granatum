//! Local compaction orchestration over fixed inputs and authoritative Raft plans.
use super::*;
struct LocalPageSource {
    region: Arc<RegionService>,
    handle: Handle,
    reader: Arc<crate::storage::reader::ArchiveReader>,
    dirty_chunks: std::collections::BTreeSet<u32>,
    truncate_from: u32,
    cancel: Option<WorkerSignal>,
}
impl crate::model::compaction::CompactionPageSource for LocalPageSource {
    fn dirty(&self, first: u32, end: u32) -> bool {
        end > self.truncate_from
            || self
                .dirty_chunks
                .range(
                    (first - 1) / crate::formats::page_base::CHUNK_PAGES
                        ..=(end - 2) / crate::formats::page_base::CHUNK_PAGES,
                )
                .next()
                .is_some()
    }
    fn read_page(
        &self,
        plan: &crate::model::compaction::CompactionPlan,
        page: u32,
        output: &mut [u8; 4096],
    ) -> Result<(), String> {
        output.copy_from_slice(&self.read_pages(plan, page, 1)?);
        Ok(())
    }
    fn read_pages(
        &self,
        plan: &crate::model::compaction::CompactionPlan,
        first: u32,
        count: u32,
    ) -> Result<Vec<u8>, String> {
        Ok(self.read_versioned_pages(plan, first, count)?.0)
    }
    fn read_versioned_pages(
        &self,
        plan: &crate::model::compaction::CompactionPlan,
        first: u32,
        count: u32,
    ) -> Result<(Vec<u8>, Vec<u64>), String> {
        let _timing =
            crate::support::timing::Timer::start(crate::support::timing::Phase::CompactionSource);
        if self
            .cancel
            .as_ref()
            .is_some_and(|s| *s.0.lock().unwrap_or_else(|e| e.into_inner()))
        {
            return Err("compaction cancelled".into());
        }
        let pages = (first..first + count).collect::<Vec<_>>();
        let mut resolved = Vec::with_capacity(pages.len());
        // Four bounded independent reads overlap object-store latency. Each
        // plan retains its exact LSN and the same cancellation/read-pin rules.
        for wave in pages.chunks(crate::keeper::client::MAX_REGION_READ_PAGES * 4) {
            let values = std::thread::scope(|scope| {
                let workers = wave
                    .chunks(crate::keeper::client::MAX_REGION_READ_PAGES)
                    .map(|batch| {
                        scope.spawn(move || {
                            let read = self
                                .handle
                                .block_on(self.region.region_state.page_read_plan(
                                    &plan.identity,
                                    batch,
                                    0,
                                    plan.target.lsn,
                                ))
                                .map_err(|e| e.to_string())?;
                            self.reader.resolve_cancellable(read, || {
                                self.cancel
                                    .as_ref()
                                    .is_some_and(|s| *s.0.lock().unwrap_or_else(|e| e.into_inner()))
                            })
                        })
                    })
                    .collect::<Vec<_>>();
                workers
                    .into_iter()
                    .map(|w| {
                        w.join()
                            .map_err(|_| "compaction read worker panicked".to_string())?
                    })
                    .collect::<Result<Vec<_>, String>>()
            })?;
            for batch in values {
                resolved.extend(batch);
            }
        }
        let mut result = Vec::with_capacity(count as usize * 4096);
        let mut versions = Vec::with_capacity(count as usize);
        for (page, value) in pages.into_iter().zip(resolved) {
            versions.push(match &value {
                PageLookup::Found { source_lsn, .. } => *source_lsn,
                _ => plan.target.lsn,
            });
            let bytes = match value {
                PageLookup::Found { page, .. } => page,
                PageLookup::PageAbsent => vec![0; 4096],
                PageLookup::NotInTail if page == 1 => {
                    crate::model::sqlite_image::empty_sqlite_page()
                }
                PageLookup::NotInTail => vec![0; 4096],
            };
            if bytes.len() != 4096 {
                return Err("compaction page size mismatch".into());
            }
            result.extend_from_slice(&bytes);
        }
        Ok((result, versions))
    }
}

pub(super) fn compact_database(
    service: &KeeperService,
    handle: &Handle,
    identity: &WalIdentityV1,
    store: Arc<dyn crate::storage::objects::ObjectStore>,
    cancel: Option<WorkerSignal>,
) -> Result<Option<CompactionResult>, String> {
    let region = service
        .region(identity.storage_shard_id)
        .map_err(|e| e.to_string())?;
    region
        .compaction_status
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .attempts += 1;
    let result = compact_database_inner(service, handle, identity, store, cancel);
    let mut status = region
        .compaction_status
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    match &result {
        Ok(value) => {
            status.installed += u64::from(value.is_some());
            status.last_error = None;
        }
        Err(error) => {
            status.failures += 1;
            status.last_error = Some(error.clone());
        }
    }
    result
}

fn compact_database_inner(
    service: &KeeperService,
    handle: &Handle,
    identity: &WalIdentityV1,
    store: Arc<dyn crate::storage::objects::ObjectStore>,
    cancel: Option<WorkerSignal>,
) -> Result<Option<CompactionResult>, String> {
    use crate::model::compaction::{CompactionExecutor, CompactionPlan, CompactionTask};
    let region = service
        .region(identity.storage_shard_id)
        .map_err(|e| e.to_string())?;
    let _guard = region
        .compaction_lock
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    handle
        .block_on(region.linearizable_region())
        .map_err(|e| e.to_string())?;
    let reader = service
        .archive_reader
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
        .ok_or("compaction page reader is not configured")?;
    let mut retries = 0;
    let (plan, previous) = loop {
        let context = handle.block_on(region.region_state.compaction_context(identity))?;
        let previous = context
            .previous
            .as_ref()
            .map(|b| b.manifest())
            .transpose()?;
        let plan = if let Some(pending) = context.pending {
            pending
        } else {
            if context.target.lsn <= context.expected_base.lsn {
                return Ok(None);
            }
            let namespace = crate::formats::journal::Namespace {
                cluster_id: service.cluster_id.clone(),
                region_id: identity.storage_shard_id,
                incarnation: identity.shard_incarnation,
            };
            let key = namespace.commit_key(context.journal.archive_revision)?;
            let bytes = store
                .read_optional(&key, crate::formats::journal::MAX_COMMIT_BYTES)?
                .ok_or("compaction archive anchor is missing")?;
            if crate::model::objects::digest(&bytes) != context.journal.archive_commit_digest {
                return Err("compaction archive anchor differs from Raft".into());
            }
            let mut inputs = vec![crate::model::objects::ObjectRef {
                key,
                size: bytes.len() as u64,
                digest: context.journal.archive_commit_digest,
            }];
            if let Some(base) = &context.previous {
                inputs.push(base.reference.clone());
            }
            let mut plan_id = [0; 16];
            std::io::Read::read_exact(
                &mut std::fs::File::open("/dev/urandom").map_err(|e| e.to_string())?,
                &mut plan_id,
            )
            .map_err(|e| e.to_string())?;
            let mut plan = CompactionPlan {
                plan_id,
                identity: identity.clone(),
                timeline_epoch: handle
                    .block_on(region.region_state.region_view(identity))
                    .map_err(|e| e.to_string())?
                    .writer_epoch,
                expected_base: context.expected_base,
                target: context.target,
                archived_lsn: context.target.lsn,
                archive_revision: context.journal.archive_revision,
                archive_commit_digest: context.journal.archive_commit_digest,
                logical_page_count: context.logical_page_count,
                inputs,
                tasks: Vec::new(),
            };
            let root = plan.input_root()?;
            let mut first = 1;
            while first <= plan.logical_page_count {
                let end = (first + crate::formats::page_base::TASK_PAGES)
                    .min(plan.logical_page_count + 1);
                let mut value = plan.plan_id.to_vec();
                value.extend_from_slice(&first.to_be_bytes());
                let hash = crate::model::objects::digest(&value);
                plan.tasks.push(CompactionTask {
                    output_id: hash[..16].try_into().unwrap(),
                    pages: crate::model::compaction::PageRange {
                        first,
                        end_exclusive: end,
                    },
                    input_root: root,
                });
                first = end;
            }
            plan.validate()?;
            match handle
                .block_on(
                    region.write_region(RaftAppRequest::PlanCompaction { plan: plan.clone() }),
                )
                .map_err(|e| e.to_string())?
            {
                RaftAppResponse::Compaction(Ok(_)) => {}
                RaftAppResponse::Compaction(Err(RpcError::Rejected(reason)))
                    if reason == "compaction plan has a stale input cut/base/epoch"
                        && retries < 8 =>
                {
                    // Explicit rejection proves this plan was not installed.
                    // Archival may advance during the remote anchor read; take
                    // a fresh authoritative context without retrying ambiguity.
                    retries += 1;
                    continue;
                }
                other => return Err(format!("compaction plan rejected: {other:?}")),
            }
            plan
        };
        break (plan, previous);
    };
    crate::support::failpoint::crash("compaction-after-plan");
    // The confirmed ArchiveCommit anchor pins its entire immutable prefix.
    // GC retains the installed input base and all page history above its cut.
    let mut read = handle
        .block_on(region.region_state.page_read_plan(
            identity,
            &[1],
            plan.expected_base.lsn,
            plan.target.lsn,
        ))
        .map_err(|e| e.to_string())?;
    let mut dirty_chunks = std::collections::BTreeSet::new();
    let mut truncate_from = u32::MAX;
    while let Some(cursor) = read.archive_cursor.as_mut() {
        let extents = cursor.next_batch()?;
        if extents.is_empty() {
            break;
        }
        for extent in extents {
            if cancel
                .as_ref()
                .is_some_and(|s| *s.0.lock().unwrap_or_else(|e| e.into_inner()))
            {
                return Err("compaction cancelled".into());
            }
            let index = reader.index(&extent, identity)?;
            for tx in index
                .transactions
                .iter()
                .filter(|tx| tx.lsn > plan.expected_base.lsn && tx.lsn <= plan.target.lsn)
            {
                truncate_from = truncate_from.min(tx.db_size.saturating_add(1));
                for frame in &tx.frames {
                    dirty_chunks
                        .insert((frame.page_no - 1) / crate::formats::page_base::CHUNK_PAGES);
                }
            }
        }
    }
    drop(read);
    let reader = Arc::new(reader.for_compaction());
    let _timing = crate::support::timing::Timer::start(crate::support::timing::Phase::Compaction);
    let source = LocalPageSource {
        region: region.clone(),
        handle: handle.clone(),
        reader: reader.clone(),
        dirty_chunks,
        truncate_from,
        cancel: cancel.clone(),
    };
    let executor = crate::storage::compaction::LocalExecutor {
        reader: &reader.bases,
        previous: previous.clone(),
    };
    let output = crate::storage::compaction::OutputStore {
        store: store.clone(),
        identity: identity.clone(),
    };
    let mut outputs = Vec::with_capacity(plan.tasks.len());
    for task in &plan.tasks {
        if cancel
            .as_ref()
            .is_some_and(|s| *s.0.lock().unwrap_or_else(|e| e.into_inner()))
        {
            return Err("compaction cancelled".into());
        }
        outputs.push(executor.execute(&plan, task, &source, &output)?);
        crate::support::failpoint::crash("compaction-after-output");
    }
    let (request, manifest) = crate::storage::compaction::finalize(&plan, outputs, store.as_ref())?;
    let remote = store
        .read_optional(
            &request.manifest.key,
            crate::model::compaction::MAX_MANIFEST_BYTES as usize,
        )?
        .ok_or("uploaded BaseManifest is missing")?;
    if remote != manifest {
        return Err("uploaded BaseManifest differs from finalized bytes".into());
    }
    crate::storage::compaction::verify(
        &plan,
        &request,
        &manifest,
        &reader.bases,
        previous.as_ref(),
    )?;
    crate::support::failpoint::crash("compaction-before-install");
    match handle
        .block_on(region.write_region(RaftAppRequest::InstallBase {
            request: request.clone(),
            manifest_bytes: manifest,
        }))
        .map_err(|e| e.to_string())?
    {
        RaftAppResponse::Compaction(Ok(_)) => {}
        other => return Err(format!("compaction install rejected: {other:?}")),
    }
    crate::support::failpoint::crash("compaction-after-install");
    Ok(Some(CompactionResult {
        base_lsn: plan.target.lsn,
        manifest: request.manifest,
        tasks: plan.tasks.len(),
    }))
}
