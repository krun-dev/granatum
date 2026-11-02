const SQLITE_PAGE_SIZE: usize = 4096;
pub(crate) fn empty_sqlite_page() -> Vec<u8> {
    let mut page = vec![0_u8; SQLITE_PAGE_SIZE];
    page[..16].copy_from_slice(b"SQLite format 3\0");
    page[16..18].copy_from_slice(&(SQLITE_PAGE_SIZE as u16).to_be_bytes());
    page[18] = 2; // WAL write version.
    page[19] = 2; // WAL read version.
    page[20] = 0;
    page[21] = 64;
    page[22] = 32;
    page[23] = 32;
    page[24..28].copy_from_slice(&1_u32.to_be_bytes());
    page[28..32].copy_from_slice(&1_u32.to_be_bytes());
    page[56..60].copy_from_slice(&1_u32.to_be_bytes()); // UTF-8.
    page[92..96].copy_from_slice(&1_u32.to_be_bytes());
    page[96..100].copy_from_slice(&3_054_000_u32.to_be_bytes());
    page[100] = 13; // Empty table b-tree leaf.
    page[105..107].copy_from_slice(&(SQLITE_PAGE_SIZE as u16).to_be_bytes());
    page
}
