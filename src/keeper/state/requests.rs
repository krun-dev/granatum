//! 客户端请求回执与事务在同一个 Raft apply 原子更新内生效。
use super::*;
use crate::model::request::{MAX_RECEIPTS, MAX_RECEIPT_BYTES};

pub(super) fn validate_receipt_rows(
    state: &ReceiptState,
    rows: &[(Vec<u8>, Vec<u8>)],
) -> Result<(), String> {
    let mut bytes = 0u64;
    let mut previous: Option<&[u8]> = None;
    for (key, value) in rows {
        let receipt = RequestReceipt::decode(value)?;
        if stream_request_key(&receipt.stream, receipt.token.id)? != *key
            || receipt.token.expires_at()? <= state.expiry_cutoff
            || previous.is_some_and(|p| p >= key.as_slice())
        {
            return Err("invalid client receipt snapshot".into());
        }
        previous = Some(key);
        bytes += value.len() as u64;
    }
    if state.count != rows.len() as u64
        || state.bytes != bytes
        || bytes > MAX_RECEIPT_BYTES
        || state.count > MAX_RECEIPTS
    {
        return Err("client receipt accounting mismatch".into());
    }
    Ok(())
}

impl PersistentStateMachine {
    fn client_receipt(
        store: &MemStore,
        changes: &StateChanges,
        stream: &StreamKeyV1,
        id: [u8; 16],
    ) -> Result<Option<RequestReceipt>, String> {
        let key = stream_request_key(stream, id)?;
        if let Some(value) = changes.client_receipts.get(&key) {
            return value
                .as_ref()
                .map(|v| RequestReceipt::decode(v))
                .transpose();
        }
        store
            .client_receipts
            .get(&key)
            .map(|v| RequestReceipt::decode(v))
            .transpose()
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn check_client_request(
        &self,
        store: &MemStore,
        region: &RegionState,
        changes: &StateChanges,
        stream: &StreamKeyV1,
        token: &RequestToken,
        now: i64,
        allow_existing: bool,
    ) -> Result<Option<RequestReceipt>, String> {
        token.validate_at(now, region.requests.expiry_cutoff)?;
        if let Some(receipt) = Self::client_receipt(store, changes, stream, token.id)? {
            if receipt.token != *token {
                return Err("IdempotencyConflict".into());
            }
            if !allow_existing {
                return Err("IdempotencyAlreadyCompleted".into());
            }
            return Ok(Some(receipt));
        }
        if region.requests.count >= MAX_RECEIPTS
            || region.requests.bytes.saturating_add(8192) > MAX_RECEIPT_BYTES
        {
            return Err("IdempotencyCapacityExceeded".into());
        }
        Ok(None)
    }

    pub(super) fn insert_client_receipt(
        region: &mut RegionState,
        changes: &mut StateChanges,
        receipt: RequestReceipt,
    ) -> Result<(), String> {
        let bytes = receipt.encode()?;
        let key = stream_request_key(&receipt.stream, receipt.token.id)?;
        region.requests.count += 1;
        region.requests.bytes += bytes.len() as u64;
        changes.client_receipts.insert(key, Some(bytes));
        Ok(())
    }

    pub async fn request_expiry_due(
        &self,
        identity: &WalIdentityV1,
        now: i64,
    ) -> Result<bool, RpcError> {
        let state = self.state.read().await;
        let GroupState::Region(region) = &state.group else {
            return Err(RpcError::Protocol("request check requires Region".into()));
        };
        if now.saturating_sub(region.requests.expiry_cutoff) < 60_000_000 {
            return Ok(false);
        }
        // Expiry is region-wide, but the journal entry needs a valid stream.
        // Never propose a write that a cold or stale route cannot apply.
        Self::request_stream(&self.database.read(), region, identity)?;
        Ok(true)
    }

    fn request_stream(
        store: &MemStore,
        region: &RegionState,
        identity: &WalIdentityV1,
    ) -> Result<StreamKeyV1, RpcError> {
        let stream = Self::validate_region_identity(region, identity)?;
        let head = store.heads.get(&stream).ok_or(RpcError::StreamNotFound)?;
        validate_stream_placement(head, identity)?;
        Ok(stream)
    }

    pub async fn check_request(
        &self,
        identity: &WalIdentityV1,
        token: &RequestToken,
        now: i64,
    ) -> Result<Option<RequestReceipt>, RpcError> {
        let state = self.state.read().await;
        let GroupState::Region(region) = &state.group else {
            return Err(RpcError::Protocol("request check requires Region".into()));
        };
        let store = self.database.read();
        let stream = Self::request_stream(&store, region, identity)?;
        self.check_client_request(
            &store,
            region,
            &StateChanges::default(),
            &stream,
            token,
            now,
            true,
        )
        .map_err(RpcError::Rejected)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn complete_client_request(
        &self,
        store: &MemStore,
        region: &mut RegionState,
        changes: &mut StateChanges,
        identity: &WalIdentityV1,
        token: RequestToken,
        now: i64,
        error: Option<String>,
    ) -> ApplyResult<Option<RequestReceipt>> {
        let stream = Self::validate_region_identity(region, identity)?;
        let head = self.current_head_for_apply(store, changes, &stream)?;
        validate_stream_placement(&head, identity)?;
        if let Some(receipt) = self
            .check_client_request(store, region, changes, &stream, &token, now, true)
            .map_err(RpcError::Rejected)?
        {
            return Ok(Some(receipt));
        }
        let mut receipt = crate::model::request::receipt_for(
            identity,
            token,
            region.journal.region_seq + 1,
            head.commit_lsn,
            head.commit_digest,
            head.writer_epoch,
            false,
        );
        receipt.error = error;
        let bytes = receipt.encode().map_err(RpcError::Protocol)?;
        append_journal_event(
            region,
            changes,
            EventPayload::RequestCompleted {
                identity: identity.clone(),
                receipt: bytes,
                now,
            },
        )?;
        Self::insert_client_receipt(region, changes, receipt.clone())
            .map_err(RpcError::Protocol)?;
        Ok(Some(receipt))
    }

    pub(super) fn expire_client_requests(
        &self,
        store: &MemStore,
        region: &mut RegionState,
        changes: &mut StateChanges,
        identity: &WalIdentityV1,
        cutoff: i64,
    ) -> ApplyResult<Option<RequestReceipt>> {
        let stream = Self::validate_region_identity(region, identity)?;
        if cutoff <= region.requests.expiry_cutoff {
            return Ok(None);
        }
        let head = self.current_head_for_apply(store, changes, &stream)?;
        validate_stream_placement(&head, identity)?;
        let mut rows = store.client_receipts.clone();
        for (k, v) in &changes.client_receipts {
            if let Some(v) = v {
                rows.insert(k.clone(), v.clone());
            } else {
                rows.remove(k);
            }
        }
        let mut expired = Vec::new();
        for (k, v) in rows {
            if RequestReceipt::decode(&v)
                .map_err(RpcError::Protocol)?
                .token
                .expires_at()
                .map_err(RpcError::Protocol)?
                <= cutoff
            {
                expired.push((k, v.len() as u64));
            }
        }
        append_journal_event(
            region,
            changes,
            EventPayload::ReceiptExpiryAdvanced {
                identity: identity.clone(),
                cutoff,
                head_lsn: head.commit_lsn,
                head_digest: head.commit_digest,
            },
        )?;
        for (k, size) in expired {
            changes.client_receipts.insert(k, None);
            region.requests.count -= 1;
            region.requests.bytes -= size;
        }
        region.requests.expiry_cutoff = cutoff;
        Ok(None)
    }
}
