pub trait ObjectStore: Send + Sync {
    fn exists(&self, key: &str) -> Result<bool, String> {
        self.read_optional(key, crate::formats::journal::MAX_SEGMENT_BYTES)
            .map(|v| v.is_some())
    }
    /// Idempotent deletion of an exact key selected by a durable GC plan.
    fn delete(&self, _key: &str) -> Result<(), String> {
        Err("object deletion is unsupported".into())
    }
    /// Stream one immutable range in order. Consumers may use independently
    /// verified blocks before EOF; an error must never imply full residency.
    /// Implementations must not replay bytes on an internal retry.
    fn stream_range(
        &self,
        key: &str,
        object_size: u64,
        offset: u64,
        length: u64,
        consume: &mut dyn FnMut(&[u8]) -> Result<(), String>,
    ) -> Result<(), String> {
        let bytes = self.read_range(key, object_size, offset, length)?;
        if bytes.len() as u64 != length {
            return Err("short streamed range".into());
        }
        consume(&bytes)
    }
    /// Stable physical namespace, excluding credentials. Unknown stores opt out
    /// of persistent caching unless their caller supplies an explicit namespace.
    fn cache_namespace(&self) -> Option<String> {
        None
    }

    fn read_immutable(&self, object: &crate::model::objects::ObjectRef) -> Result<Vec<u8>, String> {
        self.read_range(&object.key, object.size, 0, object.size)
    }
    /// Stream one whole immutable object in order. Unlike `stream_range` this
    /// carries no small-range budget: it exists for whole-object downloads
    /// where consumers may use independently verified blocks before EOF.
    fn stream_immutable(
        &self,
        object: &crate::model::objects::ObjectRef,
        consume: &mut dyn FnMut(&[u8]) -> Result<(), String>,
    ) -> Result<(), String> {
        let bytes = self.read_immutable(object)?;
        consume(&bytes)
    }
    /// 原子比较完整的小指针；S3 实现使用 ETag + If-Match。
    fn compare_and_swap(
        &self,
        _key: &str,
        _expected: Option<&[u8]>,
        _bytes: &[u8],
    ) -> Result<bool, String> {
        Err("conditional pointer writes are unsupported".into())
    }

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
    fn cache_namespace(&self) -> Option<String> {
        Some(format!("test-store:{:p}", std::sync::Arc::as_ptr(&self.0)))
    }
    fn exists(&self, key: &str) -> Result<bool, String> {
        Ok(self.0.lock().unwrap().contains_key(key))
    }
    fn delete(&self, key: &str) -> Result<(), String> {
        self.0.lock().unwrap().remove(key);
        Ok(())
    }
    fn compare_and_swap(
        &self,
        key: &str,
        expected: Option<&[u8]>,
        bytes: &[u8],
    ) -> Result<bool, String> {
        let mut objects = self.0.lock().unwrap();
        if objects.get(key).map(Vec::as_slice) != expected {
            return Ok(false);
        }
        objects.insert(key.to_owned(), bytes.to_vec());
        Ok(true)
    }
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
