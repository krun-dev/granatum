//! Independently verifiable complete pages, shared by commit transport, Raft,
//! Journal and Page Base. Reading a page never depends on another page version.
use crate::model::objects::{checksum, Fingerprint};

pub const HEADER_BYTES: usize = 40;
pub const MAX_PAGE_BYTES: usize = 65_536;

fn encoding_checksum(header: &[u8], data: &[u8]) -> [u8; 16] {
    let mut hash = Fingerprint::new();
    hash.update(b"granatum-page-block-1\0");
    hash.update(header);
    hash.update(data);
    hash.finalize()[..16].try_into().unwrap()
}

#[derive(Clone, Copy, Debug)]
pub struct PageBlock<'a> {
    bytes: &'a [u8],
    pub page_size: usize,
    pub digest: [u8; 16],
}

impl<'a> PageBlock<'a> {
    pub fn parse(bytes: &'a [u8]) -> Result<Self, String> {
        if bytes.len() < HEADER_BYTES {
            return Err("truncated page block".into());
        }
        let page_size = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
        let stored = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
        if !(512..=MAX_PAGE_BYTES).contains(&page_size)
            || !page_size.is_power_of_two()
            || stored == 0
            || stored > page_size
            || bytes.len() != HEADER_BYTES + stored
        {
            return Err("invalid page block geometry".into());
        }
        // Bind both representation and decoded identity. Indexing immutable
        // records can use their checked page digests without decompressing them.
        if encoding_checksum(&bytes[..24], &bytes[HEADER_BYTES..]) != bytes[24..40] {
            return Err("page block encoding checksum mismatch".into());
        }
        Ok(Self {
            bytes,
            page_size,
            digest: bytes[8..24].try_into().unwrap(),
        })
    }

    pub fn decode(&self) -> Result<Vec<u8>, String> {
        let data = &self.bytes[HEADER_BYTES..];
        let mut page = vec![0; self.page_size];
        let size = if data.len() == self.page_size {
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
}

pub fn encode(page: &[u8]) -> Result<Vec<u8>, String> {
    if !(512..=MAX_PAGE_BYTES).contains(&page.len()) || !page.len().is_power_of_two() {
        return Err("invalid page image size".into());
    }
    let compressed = lz4_flex::block::compress(page);
    let stored = if compressed.len() < page.len() {
        &compressed
    } else {
        page
    };
    let mut bytes = Vec::with_capacity(HEADER_BYTES + stored.len());
    bytes.extend_from_slice(&(page.len() as u32).to_le_bytes());
    bytes.extend_from_slice(&(stored.len() as u32).to_le_bytes());
    bytes.extend_from_slice(&checksum(page));
    bytes.extend_from_slice(&encoding_checksum(&bytes, stored));
    bytes.extend_from_slice(stored);
    Ok(bytes)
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
    fn complete_compressed_and_raw_pages_roundtrip_without_other_versions() {
        for size in [512, 4096, 65_536] {
            for (page, compressible) in [(vec![3; size], true), (noise(size, 37), false)] {
                let encoded = encode(&page).unwrap();
                let block = PageBlock::parse(&encoded).unwrap();
                assert_eq!(block.decode().unwrap(), page);
                assert!(encoded.len() <= HEADER_BYTES + size);
                assert_eq!(encoded.len() < HEADER_BYTES + size, compressible);
            }
        }
    }

    #[test]
    fn corrupt_payload_metadata_and_output_size_are_rejected() {
        let bytes = encode(&vec![3; 4096]).unwrap();
        for offset in [0, 4, 8, 24, HEADER_BYTES] {
            let mut bad = bytes.clone();
            bad[offset] ^= 0x80;
            assert!(PageBlock::parse(&bad).is_err());
        }
        for size in [0, 1, HEADER_BYTES - 1, bytes.len() - 1] {
            assert!(PageBlock::parse(&bytes[..size]).is_err());
        }
        // A valid representation checksum cannot authorize an incorrect decoded
        // size or image identity. Decode into a bounded page-sized buffer only.
        let mut bad = bytes.clone();
        bad[..4].copy_from_slice(&512u32.to_le_bytes());
        let digest = encoding_checksum(&bad[..24], &bad[HEADER_BYTES..]);
        bad[24..40].copy_from_slice(&digest);
        assert!(PageBlock::parse(&bad).unwrap().decode().is_err());
    }
}
