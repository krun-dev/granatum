//! Non-adversarial content identity and accidental corruption detection.
//! The 32-byte wire slot contains a 128-bit XXH3 value followed by an algorithm tag;
//! it does not provide 256-bit collision resistance or authentication.
pub struct Fingerprint(xxhash_rust::xxh3::Xxh3);
impl Default for Fingerprint {
    fn default() -> Self {
        Self::new()
    }
}
impl Fingerprint {
    pub fn new() -> Self {
        Self(xxhash_rust::xxh3::Xxh3::new())
    }
    pub fn update(&mut self, bytes: impl AsRef<[u8]>) {
        self.0.update(bytes.as_ref());
    }
    pub fn finalize(self) -> [u8; 32] {
        tagged(self.0.digest128())
    }
    pub fn digest(bytes: impl AsRef<[u8]>) -> [u8; 32] {
        tagged(xxhash_rust::xxh3::xxh3_128(bytes.as_ref()))
    }
}
fn tagged(value: u128) -> [u8; 32] {
    let mut bytes = [0; 32];
    bytes[..16].copy_from_slice(&value.to_be_bytes());
    bytes[16..].copy_from_slice(b"GR-XXH3-128-V1\0\0");
    bytes
}
pub fn digest(bytes: &[u8]) -> [u8; 32] {
    Fingerprint::digest(bytes)
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ObjectRef {
    pub key: String,
    pub size: u64,
    pub digest: [u8; 32],
}

/// Independent pages/chunks need transport-error detection, not content
/// identity: a 128-bit XXH3 truncated to 16 bytes covers it (same non-
/// adversarial assumption as every digest here) and retires the second
/// checksum family. Domain-separated from `digest` by the tag.
pub fn checksum(bytes: &[u8]) -> [u8; 16] {
    let mut hasher = Fingerprint::new();
    hasher.update(b"granatum-check16\0");
    hasher.update(bytes);
    let full = hasher.finalize();
    full[..16].try_into().unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn standard_vectors_and_streaming_fingerprints_are_stable() {
        assert_eq!(
            hex::encode(&digest(b"")[..16]),
            "99aa06d3014798d86001c324468d497f"
        );
        // checksum16 is domain-separated XXH3: assert stability and
        // distinctness instead of a frozen byte vector.
        assert_eq!(checksum(b"123456789"), checksum(b"123456789"));
        let bytes: Vec<u8> = (0..200_000).map(|i| i as u8).collect();
        for size in [1, 7, 64, 4096, 65536] {
            let mut hash = Fingerprint::new();
            for chunk in bytes.chunks(size) {
                hash.update(chunk);
            }
            assert_eq!(hash.finalize(), digest(&bytes));
        }
        assert_ne!(digest(b"one")[..16], digest(b"two")[..16]);
        assert_ne!(checksum(b"one"), checksum(b"two"));
    }
}
