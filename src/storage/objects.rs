pub trait ObjectStore: Send + Sync {
    fn read_range(
        &self,
        key: &str,
        object_size: u64,
        offset: u64,
        length: u64,
    ) -> Result<Vec<u8>, String>;
    fn put_immutable(&self, key: &str, bytes: &[u8]) -> Result<(), String>;
    fn read_optional(&self, key: &str, limit: usize) -> Result<Option<Vec<u8>>, String>;
}

#[cfg(test)]
use std::collections::BTreeMap;
#[cfg(test)]
#[derive(Clone, Default)]
pub(crate) struct TestStore(pub std::sync::Arc<std::sync::Mutex<BTreeMap<String, Vec<u8>>>>);

#[cfg(test)]
impl ObjectStore for TestStore {
    fn read_range(
        &self,
        key: &str,
        object_size: u64,
        offset: u64,
        length: u64,
    ) -> Result<Vec<u8>, String> {
        let objects = self.0.lock().unwrap();
        let bytes = objects.get(key).ok_or("missing test object")?;
        if bytes.len() as u64 != object_size {
            return Err("test object size mismatch".into());
        }
        Ok(bytes
            .get(offset as usize..(offset + length) as usize)
            .ok_or("invalid test range")?
            .to_vec())
    }
    fn put_immutable(&self, key: &str, bytes: &[u8]) -> Result<(), String> {
        let mut objects = self.0.lock().unwrap();
        match objects.get(key) {
            Some(existing) if existing != bytes => Err("immutable object collision".into()),
            Some(_) => Ok(()),
            None => {
                objects.insert(key.to_string(), bytes.to_vec());
                Ok(())
            }
        }
    }
    fn read_optional(&self, key: &str, limit: usize) -> Result<Option<Vec<u8>>, String> {
        let result = self.0.lock().unwrap().get(key).cloned();
        if result.as_ref().is_some_and(|bytes| bytes.len() > limit) {
            return Err("test store response exceeds limit".into());
        }
        Ok(result)
    }
}
