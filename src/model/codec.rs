use super::protocol::WalIdentityV1;
pub(crate) struct Writer(pub(crate) Vec<u8>);
impl Writer {
    pub(crate) fn versioned(magic: &[u8; 8], version: u32) -> Self {
        let mut w = Self(magic.to_vec());
        w.u32(version);
        w
    }
    pub(crate) fn raw(&mut self, bytes: &[u8]) {
        self.0.extend_from_slice(bytes);
    }
    pub(crate) fn u32(&mut self, value: u32) {
        self.raw(&value.to_be_bytes());
    }
    pub(crate) fn u64(&mut self, value: u64) {
        self.raw(&value.to_be_bytes());
    }
    pub(crate) fn blob(&mut self, bytes: &[u8]) -> Result<(), String> {
        self.u32(u32::try_from(bytes.len()).map_err(|_| "journal field too long")?);
        self.raw(bytes);
        Ok(())
    }
    pub(crate) fn text(&mut self, value: &str) -> Result<(), String> {
        self.blob(value.as_bytes())
    }
    pub(crate) fn identity(&mut self, id: &WalIdentityV1) -> Result<(), String> {
        id.validate()?;
        self.text(&id.tenant_id)?;
        self.text(&id.db_id)?;
        self.text(&id.timeline_id)?;
        self.u64(id.storage_shard_id);
        self.u64(id.shard_incarnation);
        self.u64(id.placement_epoch);
        Ok(())
    }
}
pub(crate) struct Reader<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> Reader<'a> {
    pub(crate) fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    pub(crate) fn position(&self) -> usize {
        self.offset
    }

    pub(crate) fn versioned(
        bytes: &'a [u8],
        magic: &[u8; 8],
        limit: usize,
        version: u32,
    ) -> Result<Self, String> {
        if bytes.len() > limit {
            return Err("journal object exceeds limit".into());
        }
        let mut r = Self::new(bytes);
        if r.take(8)? != magic || r.u32()? != version {
            return Err("unsupported journal object format".into());
        }
        Ok(r)
    }
    pub(crate) fn take(&mut self, len: usize) -> Result<&'a [u8], String> {
        let end = self
            .offset
            .checked_add(len)
            .ok_or("journal offset overflow")?;
        let bytes = self
            .bytes
            .get(self.offset..end)
            .ok_or("truncated journal object")?;
        self.offset = end;
        Ok(bytes)
    }
    pub(crate) fn array<const N: usize>(&mut self) -> Result<[u8; N], String> {
        Ok(self.take(N)?.try_into().unwrap())
    }
    pub(crate) fn u32(&mut self) -> Result<u32, String> {
        Ok(u32::from_be_bytes(self.array()?))
    }
    pub(crate) fn u64(&mut self) -> Result<u64, String> {
        Ok(u64::from_be_bytes(self.array()?))
    }
    pub(crate) fn blob(&mut self, max: usize) -> Result<&'a [u8], String> {
        let len = self.u32()? as usize;
        if len > max {
            return Err("journal field exceeds limit".into());
        }
        self.take(len)
    }
    pub(crate) fn text(&mut self, max: usize) -> Result<String, String> {
        String::from_utf8(self.blob(max)?.to_vec())
            .map_err(|_| "journal string is not UTF-8".into())
    }
    pub(crate) fn identity(&mut self) -> Result<WalIdentityV1, String> {
        let id = WalIdentityV1 {
            tenant_id: self.text(255)?,
            db_id: self.text(255)?,
            timeline_id: self.text(255)?,
            storage_shard_id: self.u64()?,
            shard_incarnation: self.u64()?,
            placement_epoch: self.u64()?,
        };
        id.validate()?;
        Ok(id)
    }
    pub(crate) fn finish(&self) -> Result<(), String> {
        if self.offset != self.bytes.len() {
            Err("journal object has trailing bytes".into())
        } else {
            Ok(())
        }
    }
}
