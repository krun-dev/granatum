use crate::formats::page_base::*;
use crate::model::compaction::*;
use crate::model::objects::{digest, ObjectRef};
use crate::model::protocol::WalIdentityV1;
use crate::storage::base_reader::BaseReader;
use crate::storage::objects::ObjectStore;
use std::sync::Arc;
type PendingChunk = (u32, u32, u64, u32, [u8; 16], Vec<u64>);
type PendingUpload<'a> = (
    std::thread::ScopedJoinHandle<'a, Result<ObjectRef, String>>,
    Vec<PendingChunk>,
);
fn finish_upload(
    upload: Option<PendingUpload<'_>>,
    chunks: &mut Vec<ChunkRef>,
) -> Result<(), String> {
    if let Some((worker, entries)) = upload {
        let object = worker
            .join()
            .map_err(|_| "compaction upload worker panicked")??;
        for (first, count, offset, length, checksum, source_lsns) in entries {
            chunks.push(ChunkRef {
                first,
                count,
                offset,
                length,
                checksum,
                bundle: object.clone(),
                source_lsns,
            });
        }
    }
    Ok(())
}
pub struct LocalExecutor<'a> {
    pub reader: &'a BaseReader,
    pub previous: Option<BaseManifest>,
}
impl LocalExecutor<'_> {
    pub fn execute(
        &self,
        plan: &CompactionPlan,
        task: &CompactionTask,
        source: &dyn CompactionPageSource,
        output: &dyn CompactionOutputStore,
    ) -> Result<TaskOutput, String> {
        std::thread::scope(|scope| {
            plan.validate()?;
            if !plan.tasks.contains(task) {
                return Err("executor received an unregistered task".into());
            }
            let mut chunks = Vec::new();
            let mut pending = Vec::new();
            let mut bundle = bundle_header(&plan.identity, task.output_id);
            let mut upload = None;
            let mut flush = |bundle: &mut Vec<u8>,
                             pending: &mut Vec<PendingChunk>,
                             chunks: &mut Vec<ChunkRef>|
             -> Result<(), String> {
                if pending.is_empty() {
                    return Ok(());
                }
                finish_upload(upload.take(), chunks)?;
                let bytes =
                    std::mem::replace(bundle, bundle_header(&plan.identity, task.output_id));
                let entries = std::mem::take(pending);
                upload = Some((
                    scope.spawn(move || output.put(task, "bundle", &bytes)),
                    entries,
                ));
                Ok(())
            };
            let mut first = task.pages.first;
            let mut input: Option<(u32, Vec<u8>, Vec<u64>)> = None;
            while first < task.pages.end_exclusive {
                let count = CHUNK_PAGES.min(task.pages.end_exclusive - first);
                let reusable = self
                    .previous
                    .as_ref()
                    .filter(|old| {
                        first + count - 1 <= old.logical_page_count
                            && !source.dirty(first, first + count)
                    })
                    .map(|old| self.reader.chunk(old, first))
                    .transpose()?
                    .filter(|c| c.first == first && c.count == count);
                if let Some(chunk) = reusable {
                    chunks.push(chunk);
                } else {
                    if !input.as_ref().is_some_and(|(start, bytes, _)| {
                        first >= *start
                            && (first - start + count) as usize * PAGE_BYTES <= bytes.len()
                    }) {
                        // Verification blocks are small; source reconstruction still
                        // batches up to 256 pages, stopping before reusable clean blocks.
                        let mut read_end = first + count;
                        while read_end < task.pages.end_exclusive && read_end - first < 256 {
                            let next_end = (read_end + CHUNK_PAGES).min(task.pages.end_exclusive);
                            if self.previous.as_ref().is_some_and(|old| {
                                next_end - 1 <= old.logical_page_count
                                    && !source.dirty(read_end, next_end)
                            }) {
                                break;
                            }
                            read_end = next_end;
                        }
                        let (bytes, versions) =
                            source.read_versioned_pages(plan, first, read_end - first)?;
                        if versions.len() != (read_end - first) as usize
                            || versions.iter().any(|lsn| *lsn > plan.target.lsn)
                        {
                            return Err("invalid source page versions".into());
                        }
                        if bytes.len() != (read_end - first) as usize * PAGE_BYTES {
                            return Err("compactor PageSource returned a short input batch".into());
                        }
                        input = Some((first, bytes, versions));
                    }
                    let (start, bytes, versions) = input.as_ref().unwrap();
                    let offset = (first - start) as usize * PAGE_BYTES;
                    let bytes = &bytes[offset..offset + count as usize * PAGE_BYTES];
                    if bytes.len() != count as usize * PAGE_BYTES {
                        return Err("compactor PageSource returned a short chunk".into());
                    }
                    let mut encoded = crate::model::codec::Writer(Vec::new());
                    for page in bytes.as_chunks::<PAGE_BYTES>().0 {
                        encoded.blob(&crate::model::page_codec::encode(page, None)?)?;
                    }
                    let bytes = encoded.0.as_slice();
                    if bundle.len() + bytes.len() > BUNDLE_TARGET + HEADER_BYTES {
                        flush(&mut bundle, &mut pending, &mut chunks)?;
                    }
                    pending.push((
                        first,
                        count,
                        bundle.len() as u64,
                        bytes.len() as u32,
                        crate::model::objects::checksum(bytes),
                        versions[(first - start) as usize..(first - start + count) as usize]
                            .to_vec(),
                    ));
                    bundle.extend_from_slice(bytes);
                }
                first += count;
            }
            flush(&mut bundle, &mut pending, &mut chunks)?;
            drop(flush);
            finish_upload(upload.take(), &mut chunks)?;
            chunks.sort_by_key(|c| c.first);
            let index = PageIndex {
                tenant_id: plan.identity.tenant_id.clone(),
                db_id: plan.identity.db_id.clone(),
                pages: task.pages,
                chunks,
            };
            let bytes = index.encode()?;
            PageIndex::decode(&bytes, &plan.identity, task.pages)?;
            Ok(TaskOutput {
                output_id: task.output_id,
                pages: task.pages,
                input_root: task.input_root,
                page_index: output.put(task, "index", &bytes)?,
            })
        })
    }
}

pub struct OutputStore {
    pub store: Arc<dyn ObjectStore>,
    pub identity: WalIdentityV1,
}
impl CompactionOutputStore for OutputStore {
    fn put(&self, task: &CompactionTask, name: &str, bytes: &[u8]) -> Result<ObjectRef, String> {
        let _timing =
            crate::support::timing::Timer::start(crate::support::timing::Phase::CompactionUpload);
        if !matches!(name, "index" | "bundle") {
            return Err("invalid compaction output role".into());
        }
        let hash = digest(bytes);
        let key = format!(
            "{}{name}-{}",
            output_prefix(&self.identity, task.output_id),
            hex::encode(hash)
        );
        self.store.put_immutable(&key, bytes)?;
        Ok(ObjectRef {
            key,
            size: bytes.len() as u64,
            digest: hash,
        })
    }
}

pub fn finalize(
    plan: &CompactionPlan,
    outputs: Vec<TaskOutput>,
    store: &dyn ObjectStore,
) -> Result<(InstallBaseRequest, Vec<u8>), String> {
    let manifest = BaseManifest {
        identity: plan.identity.clone(),
        timeline_epoch: plan.timeline_epoch,
        plan_id: plan.plan_id,
        position: plan.target,
        logical_page_count: plan.logical_page_count,
        indexes: outputs
            .iter()
            .map(|o| IndexRef {
                pages: o.pages,
                object: o.page_index.clone(),
            })
            .collect(),
    };
    let bytes = manifest.encode()?;
    BaseManifest::decode(&bytes)?;
    let hash = digest(&bytes);
    let key = format!(
        "{}manifest-{}",
        output_prefix(&plan.identity, plan.plan_id),
        hex::encode(hash)
    );
    let request = InstallBaseRequest {
        plan_id: plan.plan_id,
        identity: plan.identity.clone(),
        timeline_epoch: plan.timeline_epoch,
        expected_base: plan.expected_base,
        target: plan.target,
        logical_page_count: plan.logical_page_count,
        manifest: ObjectRef {
            key,
            size: bytes.len() as u64,
            digest: hash,
        },
        outputs,
    };
    request.validate(plan, plan.expected_base, plan.archived_lsn)?;
    store.put_immutable(&request.manifest.key, &bytes)?;
    Ok((request, bytes))
}

pub fn verify(
    plan: &CompactionPlan,
    request: &InstallBaseRequest,
    bytes: &[u8],
    reader: &BaseReader,
    previous: Option<&BaseManifest>,
) -> Result<(), String> {
    verify_cancellable(plan, request, bytes, reader, previous, || false)
}
pub fn verify_cancellable(
    plan: &CompactionPlan,
    request: &InstallBaseRequest,
    bytes: &[u8],
    reader: &BaseReader,
    previous: Option<&BaseManifest>,
    cancelled: impl Fn() -> bool,
) -> Result<(), String> {
    request.validate(plan, plan.expected_base, plan.archived_lsn)?;
    let installed = InstalledBase {
        reference: request.manifest.clone(),
        bytes: bytes.to_vec(),
    };
    let manifest = installed.manifest()?;
    if manifest.identity != plan.identity
        || manifest.plan_id != plan.plan_id
        || manifest.position != plan.target
        || manifest.timeline_epoch != plan.timeline_epoch
        || manifest.logical_page_count != plan.logical_page_count
        || manifest.indexes.len() != plan.tasks.len()
        || !manifest
            .indexes
            .iter()
            .zip(&request.outputs)
            .all(|(entry, output)| entry.pages == output.pages && entry.object == output.page_index)
    {
        return Err("compaction manifest does not match plan".into());
    }
    let mut checked = std::collections::BTreeSet::new();
    for (entry, task) in manifest.indexes.iter().zip(&plan.tasks) {
        if cancelled() {
            return Err("compaction verification cancelled".into());
        }
        if !entry
            .object
            .key
            .starts_with(&output_prefix(&plan.identity, task.output_id))
        {
            return Err("Page Index is outside task namespace".into());
        }
        let index = reader.index(&manifest, entry)?;
        for chunk in &index.chunks {
            if chunk.source_lsns.iter().any(|lsn| *lsn > plan.target.lsn) {
                return Err("Page Index source version is after compaction cut".into());
            }
            if chunk
                .bundle
                .key
                .starts_with(&output_prefix(&plan.identity, task.output_id))
            {
                if checked.insert(chunk.bundle.key.clone()) {
                    if cancelled() {
                        return Err("compaction verification cancelled".into());
                    }
                    let expected = bundle_header(&plan.identity, task.output_id);
                    let header = reader.store.read_range(
                        &chunk.bundle.key,
                        chunk.bundle.size,
                        0,
                        HEADER_BYTES as u64,
                    )?;
                    if header != expected {
                        return Err("Page Bundle belongs to another task/database".into());
                    }
                }
            } else {
                let old = previous.ok_or("new base reuses a chunk without a previous base")?;
                if reader.chunk(old, chunk.first)? != *chunk {
                    return Err("reused chunk differs from pinned previous base".into());
                }
            }
        }
    }
    Ok(())
}
