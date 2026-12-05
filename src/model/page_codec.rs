//! One page representation for commit transport, Raft, Journal and page reads.
//! A delta names one complete page image. Decoders never follow another delta.
use crate::model::objects::{checksum, Fingerprint};

fn encoding_checksum(header: &[u8], data: &[u8]) -> [u8; 16] {
    let mut hash = Fingerprint::new();
    hash.update(b"granatum-page-block-1\0");
    hash.update(header);
    hash.update(data);
    hash.finalize()[..16].try_into().unwrap()
}

pub const ANCHOR_SPAN: u64 = 1024;
pub const MAX_ANCHOR_TXN_BYTES: usize = 64 * 1024;
pub const BASE_EXPIRED: &str = "page delta base expired";
pub const HEADER_BYTES: usize = 48;
pub const MAX_PAGE_BYTES: usize = 65_536;

/// Optional per-writer dictionaries. A cold/restarted writer always emits an
/// image; these bytes are never the only durable copy of any page.
#[derive(Debug, Default)]
pub(crate) struct Encoder {
    window: u64,
    pages: std::collections::BTreeMap<u32, (u64, Vec<u8>)>,
}
impl Encoder {
    pub fn clear(&mut self) {
        self.pages.clear();
    }
    pub fn advance(&mut self, lsn: u64) {
        let window = lsn / 32;
        if window != self.window {
            self.clear();
            self.window = window;
        }
    }
    pub fn pages(&self) -> &std::collections::BTreeMap<u32, (u64, Vec<u8>)> {
        &self.pages
    }
    pub fn admit<P: AsRef<[u8]>>(
        &mut self,
        record: &crate::model::protocol::WalTxnRecordV1<P>,
        encoded: &[u8],
        seq: u64,
    ) -> Result<(), String> {
        self.pages
            .retain(|page, _| *page <= record.db_size_after_commit);
        if seq == 0 || record.frames.len() * record.page_size as usize > MAX_ANCHOR_TXN_BYTES {
            return Ok(());
        }
        let locations = crate::model::protocol::encoded_pages(encoded)?;
        let mut final_pages = std::collections::BTreeMap::new();
        for (frame, location) in record.frames.iter().zip(locations) {
            final_pages.insert(frame.page_no, (frame, location));
        }
        for (frame, location) in final_pages.into_values() {
            if frame.page_no > record.db_size_after_commit {
                continue;
            }
            let block = PageBlock::parse(
                &encoded
                    [location.offset as usize..location.offset as usize + location.length as usize],
            )?;
            if block.base_seq == 0
                && (self.pages.contains_key(&frame.page_no)
                    || (self.pages.len() + 1) * record.page_size as usize <= MAX_ANCHOR_TXN_BYTES)
            {
                self.pages
                    .insert(frame.page_no, (seq, frame.page_bytes.as_ref().to_vec()));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug)]
pub struct PageBlock<'a> {
    bytes: &'a [u8],
    pub page_size: usize,
    pub base_seq: u64,
    pub digest: [u8; 16],
}

impl<'a> PageBlock<'a> {
    pub fn parse(bytes: &'a [u8]) -> Result<Self, String> {
        if bytes.len() < HEADER_BYTES {
            return Err("truncated page block".into());
        }
        let page_size = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
        let stored = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
        let base_seq = u64::from_le_bytes(bytes[8..16].try_into().unwrap());
        if !(512..=MAX_PAGE_BYTES).contains(&page_size)
            || !page_size.is_power_of_two()
            || stored == 0
            || stored > page_size
            || bytes.len() != HEADER_BYTES + stored
            || (base_seq != 0 && stored == page_size)
        {
            return Err("invalid page block geometry".into());
        }
        let digest = bytes[16..32].try_into().unwrap();
        // Bind the representation as well as the reconstructed image. This
        // permits metadata-only archive indexing without re-decoding pages.
        if encoding_checksum(&bytes[..32], &bytes[HEADER_BYTES..]) != bytes[32..48] {
            return Err("page block encoding checksum mismatch".into());
        }
        Ok(Self {
            bytes,
            page_size,
            base_seq,
            digest,
        })
    }

    pub fn bytes(&self) -> &'a [u8] {
        self.bytes
    }

    pub fn decode(&self, base: Option<&[u8]>) -> Result<Vec<u8>, String> {
        let data = &self.bytes[HEADER_BYTES..];
        let mut page = vec![0; self.page_size];
        let size = if self.base_seq != 0 {
            let base = base
                .filter(|b| b.len() == self.page_size)
                .ok_or("page delta requires its complete base image")?;
            let size = lz4_flex::block::decompress_into(data, &mut page)
                .map_err(|e| format!("decode page delta: {e}"))?;
            xor_in_place(&mut page, base);
            size
        } else if data.len() == self.page_size {
            page.copy_from_slice(data);
            page.len()
        } else {
            lz4_flex::block::decompress_into(data, &mut page)
                .map_err(|e| format!("decode page image: {e}"))?
        };
        if size != self.page_size || checksum(&page) != self.digest {
            return Err("reconstructed page checksum/size mismatch".into());
        }
        Ok(page)
    }

    pub fn decode_image(&self) -> Result<Vec<u8>, String> {
        if self.base_seq != 0 {
            return Err("a page delta cannot be used as a base image".into());
        }
        self.decode(None)
    }
}

#[inline]
fn xor_in_place(dst: &mut [u8], src: &[u8]) {
    let (dst_chunks, dst_rem) = dst.as_chunks_mut::<8>();
    let (src_chunks, src_rem) = src.as_chunks::<8>();
    for (d, s) in dst_chunks.iter_mut().zip(src_chunks.iter()) {
        let v = u64::from_ne_bytes(*d) ^ u64::from_ne_bytes(*s);
        *d = v.to_ne_bytes();
    }
    for (d, s) in dst_rem.iter_mut().zip(src_rem.iter()) {
        *d ^= *s;
    }
}

#[inline]
fn xor_into(dst: &mut [u8], a: &[u8], b: &[u8]) {
    let (dst_chunks, dst_rem) = dst.as_chunks_mut::<8>();
    let (a_chunks, a_rem) = a.as_chunks::<8>();
    let (b_chunks, b_rem) = b.as_chunks::<8>();
    for ((d, x), y) in dst_chunks
        .iter_mut()
        .zip(a_chunks.iter())
        .zip(b_chunks.iter())
    {
        let v = u64::from_ne_bytes(*x) ^ u64::from_ne_bytes(*y);
        *d = v.to_ne_bytes();
    }
    for ((d, x), y) in dst_rem.iter_mut().zip(a_rem.iter()).zip(b_rem.iter()) {
        *d = *x ^ *y;
    }
}

pub fn encode(page: &[u8], base: Option<(u64, &[u8])>) -> Result<Vec<u8>, String> {
    if !(512..=MAX_PAGE_BYTES).contains(&page.len()) || !page.len().is_power_of_two() {
        return Err("invalid page image size".into());
    }
    let mut base_seq = 0u64;
    let delta_candidate = if let Some((lsn, image)) = base {
        if lsn == 0 || image.len() != page.len() {
            return Err("invalid page delta base".into());
        }
        let delta = if page.len() <= 4096 {
            let mut xor = [0u8; 4096];
            let slice = &mut xor[..page.len()];
            xor_into(slice, page, image);
            lz4_flex::block::compress(slice)
        } else {
            let mut xor = vec![0u8; page.len()];
            xor_into(&mut xor, page, image);
            lz4_flex::block::compress(&xor)
        };
        // Fast path: when delta compresses to <= 50% of the page (the common
        // case for row updates), skip the second full-page LZ4 compression pass.
        if delta.len() <= page.len() / 2 {
            base_seq = lsn;
            return Ok(finish_block(page, &delta, base_seq));
        }
        Some((lsn, delta))
    } else {
        None
    };
    let full = lz4_flex::block::compress(page);
    let mut stored: &[u8] = if full.len() < page.len() { &full } else { page };
    if let Some((lsn, ref delta)) = delta_candidate {
        if delta.len() < stored.len() {
            stored = delta;
            base_seq = lsn;
        }
    }
    Ok(finish_block(page, stored, base_seq))
}

fn finish_block(page: &[u8], stored: &[u8], base_seq: u64) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(HEADER_BYTES + stored.len());
    bytes.extend_from_slice(&(page.len() as u32).to_le_bytes());
    bytes.extend_from_slice(&(stored.len() as u32).to_le_bytes());
    bytes.extend_from_slice(&base_seq.to_le_bytes());
    bytes.extend_from_slice(&checksum(page));
    bytes.extend_from_slice(&encoding_checksum(&bytes, stored));
    bytes.extend_from_slice(stored);
    bytes
}

#[cfg(test)]
mod tests {
    use super::*;

    fn noise(size: usize, mut seed: u64) -> Vec<u8> {
        (0..size)
            .map(|_| {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                seed as u8
            })
            .collect()
    }

    #[test]
    fn independent_images_and_single_level_deltas_roundtrip() {
        for size in [512, 4096, 65_536] {
            let base = noise(size, 37);
            let mut page = base.clone();
            page[size / 2] ^= 0x45;
            let image = encode(&base, None).unwrap();
            let restored = PageBlock::parse(&image).unwrap().decode_image().unwrap();
            let delta = encode(&page, Some((12, &base))).unwrap();
            let delta = PageBlock::parse(&delta).unwrap();
            assert_eq!(delta.base_seq, 12);
            assert!(delta.bytes().len() < size / 2);
            assert_eq!(delta.decode(Some(&restored)).unwrap(), page);
            assert!(delta.decode_image().is_err());
            assert!(delta.decode(None).is_err());
            assert!(delta.decode(Some(&vec![0; size])).is_err());
        }
    }

    #[test]
    fn incompressible_replacement_uses_bounded_full_image() {
        let base = noise(4096, 37);
        let replacement = noise(4096, 1927);
        let bytes = encode(&replacement, Some((7, &base))).unwrap();
        let block = PageBlock::parse(&bytes).unwrap();
        assert_eq!(block.base_seq, 0);
        assert_eq!(bytes.len(), HEADER_BYTES + replacement.len());
        assert_eq!(block.decode_image().unwrap(), replacement);
    }

    #[test]
    fn corrupt_payload_metadata_and_output_size_are_rejected() {
        let bytes = encode(&vec![3; 4096], None).unwrap();
        for offset in [0, 4, 8, 16, 32, HEADER_BYTES] {
            let mut bad = bytes.clone();
            bad[offset] ^= 0x80;
            assert!(PageBlock::parse(&bad).is_err());
        }
        for size in [0, 1, HEADER_BYTES - 1, bytes.len() - 1] {
            assert!(PageBlock::parse(&bytes[..size]).is_err());
        }
    }
}
