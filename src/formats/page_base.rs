//! Immutable, independently readable chunks, bundled uploads, and self-contained bases.
use crate::model::codec::{Reader, Writer};
use crate::model::compaction::*;
use crate::model::objects::{digest, ObjectRef};
use crate::model::protocol::{StreamKeyV1, WalIdentityV1};

pub const CHUNK_PAGES: u32 = 16;
pub const TASK_PAGES: u32 = 65_536;
pub(crate) const BUNDLE_TARGET: usize = 64 * 1024 * 1024;
pub(crate) const HEADER_BYTES: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct InstalledBase {
    pub reference: ObjectRef,
    pub bytes: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkRef {
    pub first: u32,
    pub count: u32,
    pub bundle: ObjectRef,
    pub offset: u64,
    pub length: u32,
    /// Transport-error detection over the chunk bytes (16-byte XXH3).
    pub checksum: [u8; 16],
    /// Last committed modification of each page, preserved through compaction.
    pub source_lsns: Vec<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PageIndex {
    pub tenant_id: String,
    pub db_id: String,
    pub pages: PageRange,
    pub chunks: Vec<ChunkRef>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexRef {
    pub pages: PageRange,
    pub object: ObjectRef,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BaseManifest {
    pub identity: WalIdentityV1,
    pub timeline_epoch: u64,
    pub plan_id: [u8; 16],
    pub position: Position,
    pub logical_page_count: u32,
    pub indexes: Vec<IndexRef>,
}

fn reference(w: &mut Writer, value: &ObjectRef) -> Result<(), String> {
    w.text(&value.key)?;
    w.u64(value.size);
    w.raw(&value.digest);
    Ok(())
}
fn read_reference(r: &mut Reader<'_>, max: u64) -> Result<ObjectRef, String> {
    let result = ObjectRef {
        key: r.text(1024)?,
        size: r.u64()?,
        digest: r.array()?,
    };
    if result.size == 0
        || result.size > max
        || result.digest == [0; 32]
        || result
            .key
            .split('/')
            .any(|p| p.is_empty() || p == "." || p == "..")
    {
        return Err("invalid Page Base object reference".into());
    }
    Ok(result)
}
fn range(w: &mut Writer, pages: PageRange) {
    w.u32(pages.first);
    w.u32(pages.end_exclusive);
}
fn read_range(r: &mut Reader<'_>) -> Result<PageRange, String> {
    let result = PageRange {
        first: r.u32()?,
        end_exclusive: r.u32()?,
    };
    if result.first == 0 || result.end_exclusive <= result.first {
        return Err("invalid Page Base range".into());
    }
    Ok(result)
}

impl ChunkRef {
    pub fn blocks<'a>(
        &self,
        bytes: &'a [u8],
    ) -> Result<Vec<crate::model::page_codec::PageBlock<'a>>, String> {
        if bytes.len() != self.length as usize
            || crate::model::objects::checksum(bytes) != self.checksum
        {
            return Err("Page Bundle chunk size/digest mismatch".into());
        }
        let mut cursor = Reader::new(bytes);
        let mut blocks = Vec::with_capacity(self.count as usize);
        for _ in 0..self.count {
            let block = crate::model::page_codec::PageBlock::parse(
                cursor.blob(PAGE_BYTES + crate::model::page_codec::HEADER_BYTES)?,
            )?;
            if block.page_size != PAGE_BYTES || block.base_seq != 0 {
                return Err("Page Base requires complete page images".into());
            }
            blocks.push(block);
        }
        cursor.finish()?;
        Ok(blocks)
    }
}

impl PageIndex {
    pub fn encode(&self) -> Result<Vec<u8>, String> {
        let mut w = Writer::versioned(b"GRINDEX1", 5);
        w.text(&self.tenant_id)?;
        w.text(&self.db_id)?;
        range(&mut w, self.pages);
        w.u32(self.chunks.len() as u32);
        for chunk in &self.chunks {
            w.u32(chunk.first);
            w.u32(chunk.count);
            reference(&mut w, &chunk.bundle)?;
            w.u64(chunk.offset);
            w.u32(chunk.length);
            w.raw(&chunk.checksum);
            if chunk.source_lsns.len() != chunk.count as usize {
                return Err("page version table length mismatch".into());
            }
            for lsn in &chunk.source_lsns {
                w.u64(*lsn);
            }
        }
        if w.0.len() > MAX_INDEX_BYTES as usize {
            return Err("Page Index exceeds limit".into());
        }
        Ok(w.0)
    }
    pub fn decode(
        bytes: &[u8],
        identity: &WalIdentityV1,
        pages: PageRange,
    ) -> Result<Self, String> {
        let mut r = Reader::versioned(bytes, b"GRINDEX1", MAX_INDEX_BYTES as usize, 5)?;
        let tenant_id = r.text(128)?;
        let db_id = r.text(128)?;
        let actual = read_range(&mut r)?;
        let count = r.u32()? as usize;
        if tenant_id != identity.tenant_id
            || db_id != identity.db_id
            || actual != pages
            || count == 0
            || count > (TASK_PAGES / CHUNK_PAGES) as usize
        {
            return Err("Page Index identity/range/count mismatch".into());
        }
        let mut chunks = Vec::with_capacity(count);
        let mut next = pages.first;
        for _ in 0..count {
            let first = r.u32()?;
            let count = r.u32()?;
            let bundle = read_reference(&mut r, (BUNDLE_TARGET + HEADER_BYTES) as u64)?;
            let offset = r.u64()?;
            let length = r.u32()?;
            let checksum = r.array()?;
            let end = first.checked_add(count).ok_or("chunk page overflow")?;
            if first != next
                || (first - 1) % CHUNK_PAGES != 0
                || count == 0
                || count > CHUNK_PAGES
                || end > pages.end_exclusive
                || (count < CHUNK_PAGES && end != pages.end_exclusive)
                || length == 0
                || length as usize
                    > count as usize * (PAGE_BYTES + crate::model::page_codec::HEADER_BYTES + 4)
                || checksum == [0; 16]
                || offset < HEADER_BYTES as u64
                || offset
                    .checked_add(u64::from(length))
                    .is_none_or(|end| end > bundle.size)
            {
                return Err("invalid Page Index chunk geometry".into());
            }
            let source_lsns = (0..count).map(|_| r.u64()).collect::<Result<Vec<_>, _>>()?;
            next = end;
            chunks.push(ChunkRef {
                first,
                count,
                bundle,
                offset,
                length,
                checksum,
                source_lsns,
            });
        }
        r.finish()?;
        if next != pages.end_exclusive {
            return Err("Page Index coverage is incomplete".into());
        }
        Ok(Self {
            tenant_id,
            db_id,
            pages,
            chunks,
        })
    }
}

impl BaseManifest {
    pub fn encode(&self) -> Result<Vec<u8>, String> {
        let mut w = Writer::versioned(b"GRBASE01", 4);
        w.identity(&self.identity)?;
        w.u64(self.timeline_epoch);
        w.raw(&self.plan_id);
        w.u64(self.position.lsn);
        w.raw(&self.position.digest);
        w.u32(PAGE_BYTES as u32);
        w.u32(self.logical_page_count);
        w.u32(self.indexes.len() as u32);
        for index in &self.indexes {
            range(&mut w, index.pages);
            reference(&mut w, &index.object)?;
        }
        if w.0.len() > MAX_MANIFEST_BYTES as usize {
            return Err("BaseManifest exceeds limit".into());
        }
        Ok(w.0)
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        let mut r = Reader::versioned(bytes, b"GRBASE01", MAX_MANIFEST_BYTES as usize, 4)?;
        let identity = r.identity()?;
        let timeline_epoch = r.u64()?;
        let plan_id = r.array()?;
        let position = Position {
            lsn: r.u64()?,
            digest: r.array()?,
        };
        let page_size = r.u32()?;
        let logical_page_count = r.u32()?;
        let count = r.u32()? as usize;
        crate::model::protocol::validate_logical_database_size(page_size, logical_page_count)?;
        if page_size != PAGE_BYTES as u32
            || position.lsn == 0
            || position.digest == [0; 32]
            || timeline_epoch == 0
            || plan_id == [0; 16]
            || count == 0
            || count > MAX_TASKS
        {
            return Err("invalid BaseManifest identity/position/geometry".into());
        }
        let mut indexes = Vec::with_capacity(count);
        let mut next = 1;
        for _ in 0..count {
            let pages = read_range(&mut r)?;
            let object = read_reference(&mut r, MAX_INDEX_BYTES)?;
            if pages.first != next
                || pages.end_exclusive - pages.first > TASK_PAGES
                || (pages.first - 1) % CHUNK_PAGES != 0
            {
                return Err("BaseManifest coverage conflict".into());
            }
            next = pages.end_exclusive;
            indexes.push(IndexRef { pages, object });
        }
        r.finish()?;
        if next
            != logical_page_count
                .checked_add(1)
                .ok_or("base page overflow")?
        {
            return Err("BaseManifest coverage incomplete".into());
        }
        Ok(Self {
            identity,
            timeline_epoch,
            plan_id,
            position,
            logical_page_count,
            indexes,
        })
    }
}

impl InstalledBase {
    pub fn manifest(&self) -> Result<BaseManifest, String> {
        if self.reference.size != self.bytes.len() as u64
            || self.reference.digest != digest(&self.bytes)
        {
            return Err("installed BaseManifest size/digest mismatch".into());
        }
        BaseManifest::decode(&self.bytes)
    }
}

pub fn output_prefix(identity: &WalIdentityV1, output_id: [u8; 16]) -> String {
    format!(
        "page-bases/{}/{}/",
        hex::encode(StreamKeyV1::from(identity).digest()),
        hex::encode(output_id)
    )
}
pub(crate) fn bundle_header(identity: &WalIdentityV1, output_id: [u8; 16]) -> Vec<u8> {
    let mut w = Writer::versioned(b"GRBUND01", 4);
    w.raw(&output_id);
    let mut db = Writer(Vec::new());
    db.text(&identity.tenant_id).unwrap();
    db.text(&identity.db_id).unwrap();
    w.raw(&digest(&db.0));
    w.u32(PAGE_BYTES as u32);
    w.0
}

#[cfg(test)]
mod tests;
