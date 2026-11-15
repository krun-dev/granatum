//! Snapshot rows are byte strings, not sequences of individually serialized u8s.
//! This preserves the bincode representation while allowing bulk copies.
use serde::ser::SerializeSeq;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
pub(super) type Rows = Vec<(Vec<u8>, Vec<u8>)>;
pub(super) fn serialize<S: Serializer>(
    rows: &[(Vec<u8>, Vec<u8>)],
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let mut seq = serializer.serialize_seq(Some(rows.len()))?;
    for (key, value) in rows {
        seq.serialize_element(&(serde_bytes::Bytes::new(key), serde_bytes::Bytes::new(value)))?;
    }
    seq.end()
}
pub(super) fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Rows, D::Error> {
    Vec::<(serde_bytes::ByteBuf, serde_bytes::ByteBuf)>::deserialize(deserializer).map(|rows| {
        rows.into_iter()
            .map(|(k, v)| (k.into_vec(), v.into_vec()))
            .collect()
    })
}
pub(super) struct Borrowed<'a>(pub &'a [(Vec<u8>, Vec<u8>)]);
impl Serialize for Borrowed<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serialize(self.0, serializer)
    }
}
#[derive(Deserialize)]
pub(super) struct Owned(#[serde(deserialize_with = "deserialize")] pub Rows);

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn bulk_byte_strings_preserve_the_checked_snapshot_wire_representation() {
        let rows = vec![(vec![], vec![]), (vec![0, 1, 255], vec![42; 1024 * 1024])];
        let encoded = bincode::serialize(&Borrowed(&rows)).unwrap();
        assert_eq!(encoded, bincode::serialize(&rows).unwrap());
        assert_eq!(bincode::deserialize::<Owned>(&encoded).unwrap().0, rows);
    }
}
