//! 客户端请求回执与事务在同一个 Raft apply/redb 事务内落盘。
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
        &self,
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
        let txn = self.database.begin_read().map_err(|e| e.to_string())?;
        let table = txn
            .open_table(CLIENT_RECEIPT_TABLE)
            .map_err(|e| e.to_string())?;
        table
            .get(key.as_slice())
            .map_err(|e| e.to_string())?
            .map(|v| RequestReceipt::decode(v.value()))
            .transpose()
    }
    pub(super) fn check_client_request(
        &self,
        region: &RegionState,
        changes: &StateChanges,
        stream: &StreamKeyV1,
        token: &RequestToken,
        now: i64,
        allow_existing: bool,
    ) -> Result<Option<RequestReceipt>, String> {
        token.validate_at(now, region.requests.expiry_cutoff)?;
        if let Some(receipt) = self.client_receipt(changes, stream, token.id)? {
            if receipt.token != *token {
                return Err("IdempotencyConflict".into());
            }
            if !allow_existing {
                return Err("IdempotencyAlreadyCompleted".into());
            }
            return Ok(Some(receipt));
        }
        // Reserve the maximum canonical receipt size before SQL; apply checks again.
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
    pub async fn request_expiry_due(&self, now: i64) -> bool {
        let state = self.state.read().await;
        matches!(&state.group,GroupState::Region(r) if now.saturating_sub(r.requests.expiry_cutoff)>=60_000_000)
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
        let stream = Self::validate_region_identity(region, identity)?;
        let head = self.load_head(&stream)?.ok_or(RpcError::StreamNotFound)?;
        validate_stream_placement(&head, identity)?;
        self.check_client_request(region, &StateChanges::default(), &stream, token, now, true)
            .map_err(RpcError::Rejected)
    }
    #[allow(clippy::too_many_arguments)]
    pub(super) fn complete_client_request(
        &self,
        region: &mut RegionState,
        changes: &mut StateChanges,
        identity: &WalIdentityV1,
        token: RequestToken,
        now: i64,
        error: Option<String>,
        log_id: LogId<NodeId>,
    ) -> ApplyResult<Option<RequestReceipt>> {
        let stream = Self::validate_region_identity(region, identity)?;
        let head = self.current_head_for_apply(changes, &stream, log_id)?;
        validate_stream_placement(&head, identity)?;
        if let Some(receipt) = self
            .check_client_request(region, changes, &stream, &token, now, true)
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
        region: &mut RegionState,
        changes: &mut StateChanges,
        identity: &WalIdentityV1,
        cutoff: i64,
    ) -> ApplyResult<Option<RequestReceipt>> {
        let stream = Self::validate_region_identity(region, identity)?;
        if cutoff <= region.requests.expiry_cutoff {
            return Ok(None);
        }
        let head = self.load_head(&stream)?.ok_or(RpcError::StreamNotFound)?;
        validate_stream_placement(&head, identity)?;
        let txn = self
            .database
            .begin_read()
            .map_err(|e| RpcError::Protocol(e.to_string()))?;
        let table = txn
            .open_table(CLIENT_RECEIPT_TABLE)
            .map_err(|e| RpcError::Protocol(e.to_string()))?;
        let mut rows = BTreeMap::new();
        for row in table
            .iter()
            .map_err(|e| RpcError::Protocol(e.to_string()))?
        {
            let (k, v) = row.map_err(|e| RpcError::Protocol(e.to_string()))?;
            rows.insert(k.value().to_vec(), v.value().to_vec());
        }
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
