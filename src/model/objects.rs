use sha2::{Digest, Sha256};
pub fn digest(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ObjectRef {
    pub key: String,
    pub size: u64,
    pub digest: [u8; 32],
}
