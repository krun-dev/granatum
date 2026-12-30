//! Connection authentication and tenant authorization for Keeper RPC.
use super::{RpcError, RpcRequest};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use hmac::{Hmac, KeyInit, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::time::{SystemTime, UNIX_EPOCH};
use subtle::ConstantTimeEq;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RpcTokenClaims<S = RpcAuthScope> {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kid: Option<String>,
    pub scope: S,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exp: Option<u64>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", content = "tenant_id", rename_all = "snake_case")]
pub enum RpcAuthScope {
    Cluster,
    Tenant(String),
}

#[derive(Clone)]
pub struct RpcAuthKeys(Vec<(String, Vec<u8>)>);
impl std::fmt::Debug for RpcAuthKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RpcAuthKeys")
            .field("key_count", &self.0.len())
            .finish()
    }
}
impl RpcAuthKeys {
    pub fn parse(value: &str) -> Result<Option<Self>, String> {
        if value.is_empty() {
            return Ok(None);
        }
        let mut keys = Vec::new();
        for entry in value.split(',') {
            let (kid, secret) = match entry.split_once(':') {
                Some((kid, secret)) => (kid, secret),
                None if !value.contains(',') => ("default", entry),
                None => return Err("invalid RPC auth key entry".into()),
            };
            if kid.is_empty() || secret.is_empty() || keys.iter().any(|(id, _)| id == kid) {
                return Err("empty or duplicate RPC auth key".into());
            }
            keys.push((kid.to_owned(), secret.as_bytes().to_vec()));
        }
        Ok(Some(Self(keys)))
    }
    pub fn from_env() -> Result<Option<Self>, String> {
        match std::env::var("GRANATUM_KEEPER_RPC_AUTH_KEYS") {
            Ok(value) => Self::parse(&value),
            Err(std::env::VarError::NotPresent) => Ok(None),
            Err(e) => Err(format!("read RPC auth keys: {e}")),
        }
    }
    pub fn mint(&self, scope: RpcAuthScope, ttl_secs: Option<u64>) -> Result<String, String> {
        self.mint_scoped(scope, ttl_secs)
    }
    pub(crate) fn mint_scoped<S: Serialize>(
        &self,
        scope: S,
        ttl_secs: Option<u64>,
    ) -> Result<String, String> {
        let exp = ttl_secs
            .map(|ttl| {
                now_secs()?
                    .checked_add(ttl)
                    .ok_or_else(|| "token expiration overflow".to_string())
            })
            .transpose()?;
        let claims = RpcTokenClaims {
            kid: Some(self.0[0].0.clone()),
            scope,
            exp,
        };
        let payload =
            URL_SAFE_NO_PAD.encode(serde_json::to_vec(&claims).map_err(|e| e.to_string())?);
        let signed = format!("v1.{payload}");
        let mut mac =
            <Hmac<Sha256> as KeyInit>::new_from_slice(&self.0[0].1).map_err(|e| e.to_string())?;
        mac.update(signed.as_bytes());
        Ok(format!(
            "{signed}.{}",
            URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes())
        ))
    }
    pub fn verify(&self, token: &str, now_secs: u64) -> Result<RpcAuthScope, String> {
        self.verify_claims(token, now_secs)
            .map(|claims| claims.scope)
    }
    pub(crate) fn verify_claims<S: serde::de::DeserializeOwned>(
        &self,
        token: &str,
        now_secs: u64,
    ) -> Result<RpcTokenClaims<S>, String> {
        let mut parts = token.split('.');
        let (Some("v1"), Some(payload), Some(signature), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err("invalid token".into());
        };
        let claims: RpcTokenClaims<S> = serde_json::from_slice(
            &URL_SAFE_NO_PAD
                .decode(payload)
                .map_err(|_| "invalid token")?,
        )
        .map_err(|_| "invalid token")?;
        let sig = URL_SAFE_NO_PAD
            .decode(signature)
            .map_err(|_| "invalid token")?;
        let signed = format!("v1.{payload}");
        let mut valid = false;
        for (kid, secret) in &self.0 {
            if claims.kid.as_ref().is_some_and(|id| id != kid) {
                continue;
            }
            let mut mac =
                <Hmac<Sha256> as KeyInit>::new_from_slice(secret).map_err(|e| e.to_string())?;
            mac.update(signed.as_bytes());
            valid |= bool::from(mac.finalize().into_bytes().as_slice().ct_eq(&sig));
        }
        if !valid || claims.exp.is_some_and(|exp| now_secs >= exp) {
            return Err("invalid or expired token".into());
        }
        Ok(claims)
    }
}
pub fn now_secs() -> Result<u64, String> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .map_err(|e| e.to_string())
}

pub struct RpcAuthClient;
impl RpcAuthClient {
    pub fn from_env() -> Result<Option<String>, String> {
        match std::env::var("GRANATUM_KEEPER_RPC_AUTH_TOKEN") {
            Ok(token) => Ok(Some(token)),
            Err(std::env::VarError::NotPresent) => RpcAuthKeys::from_env()?
                .map(|keys| keys.mint(RpcAuthScope::Cluster, None))
                .transpose(),
            Err(e) => Err(format!("read RPC auth token: {e}")),
        }
    }
}
pub fn authorize<C>(scope: &RpcAuthScope, request: &RpcRequest<C>) -> Result<(), RpcError> {
    let allowed = match scope {
        RpcAuthScope::Cluster => true,
        RpcAuthScope::Tenant(tid) => match request {
            RpcRequest::GetClusterMap { .. } => true,
            RpcRequest::Hello { .. }
            | RpcRequest::Authenticate { .. }
            | RpcRequest::RaftPeer { .. }
            | RpcRequest::RaftAdmin { .. }
            | RpcRequest::Diagnostic { .. } => false,
            RpcRequest::RenewWriterSessions { sessions, .. } => {
                sessions.iter().all(|s| s.identity.tenant_id == *tid)
            }
            RpcRequest::AppendCommit { identity, .. }
            | RpcRequest::GetCommitStatus { identity, .. }
            | RpcRequest::ReadPages { identity, .. }
            | RpcRequest::RegionView { identity }
            | RpcRequest::WriterSession { identity, .. }
            | RpcRequest::RetainView { identity, .. }
            | RpcRequest::RotateWalSession { identity, .. }
            | RpcRequest::Metrics { identity }
            | RpcRequest::InitializeBase { identity }
            | RpcRequest::CheckRequest { identity, .. }
            | RpcRequest::CompleteRequest { identity, .. }
            | RpcRequest::ExpireRequests { identity } => identity.tenant_id == *tid,
        },
    };
    if allowed {
        Ok(())
    } else {
        Err(RpcError::Rejected("RPC authorization denied".into()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn tokens_roundtrip_rotation_tampering_and_expiration() {
        let old = RpcAuthKeys::parse("old:secret1").unwrap().unwrap();
        let rotated = RpcAuthKeys::parse("new:secret2,old:secret1")
            .unwrap()
            .unwrap();
        let token = old.mint(RpcAuthScope::Tenant("a".into()), None).unwrap();
        assert_eq!(
            rotated.verify(&token, 0).unwrap(),
            RpcAuthScope::Tenant("a".into())
        );
        assert!(old
            .verify(&rotated.mint(RpcAuthScope::Cluster, None).unwrap(), 0)
            .is_err());
        let mut parts: Vec<_> = token.split('.').collect();
        parts[2] = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
        assert!(rotated.verify(&parts.join("."), 0).is_err());
        let expired = old.mint(RpcAuthScope::Cluster, Some(0)).unwrap();
        assert!(old.verify(&expired, now_secs().unwrap()).is_err());
        // Legacy claims without a key ID try every configured key.
        let claims = RpcTokenClaims {
            kid: None,
            scope: RpcAuthScope::Cluster,
            exp: Some(100),
        };
        let payload = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&claims).unwrap());
        let signed = format!("v1.{payload}");
        let mut mac = <Hmac<Sha256> as KeyInit>::new_from_slice(b"secret1").unwrap();
        mac.update(signed.as_bytes());
        let token = format!(
            "{signed}.{}",
            URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes())
        );
        assert_eq!(rotated.verify(&token, 99).unwrap(), RpcAuthScope::Cluster);
        assert!(rotated.verify(&token, 100).is_err());
    }
    #[test]
    fn invalid_key_configs_are_rejected() {
        assert!(RpcAuthKeys::parse("").unwrap().is_none());
        for config in ["k:", ":secret", "k:a,k:b", "a,b", "k:a,"] {
            assert!(RpcAuthKeys::parse(config).is_err(), "{config}");
        }
        assert!(RpcAuthKeys::parse("secret").unwrap().is_some());
    }
}
