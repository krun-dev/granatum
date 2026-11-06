//! Durable retention is separate from cache residency. An entry protects every
//! cut at/above its floor until explicit release; leases bound who may use it.
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
pub const MAX_READ_VIEWS: usize = 64;
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct RetainedView {
    pub owner: [u8; 32],
    pub floor_lsn: u64,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Retention {
    pub gc_floor: u64,
    pub views: BTreeMap<[u8; 32], RetainedView>,
}
impl Retention {
    pub fn pin(
        &mut self,
        token: [u8; 32],
        owner: [u8; 32],
        floor: u64,
        head: u64,
    ) -> Result<(), String> {
        if token == [0; 32] || floor < self.gc_floor || floor > head {
            return Err("invalid or collected ReadView cut".into());
        }
        let view = RetainedView {
            owner,
            floor_lsn: floor,
        };
        if let Some(existing) = self.views.get(&token) {
            return if existing == &view {
                Ok(())
            } else {
                Err("ReadView token was reused for another cut".into())
            };
        }
        if self.views.len() >= MAX_READ_VIEWS {
            return Err("durable ReadView quota exhausted".into());
        }
        self.views.insert(token, view);
        Ok(())
    }
    pub fn release(&mut self, token: [u8; 32], owner: [u8; 32]) -> Result<(), String> {
        if self
            .views
            .get(&token)
            .is_some_and(|view| view.owner != owner)
        {
            return Err("ReadView owner mismatch".into());
        }
        self.views.remove(&token);
        Ok(())
    }
    pub fn permits(&self, token: &[u8; 32], cut: u64) -> bool {
        cut >= self.gc_floor
            && self
                .views
                .get(token)
                .is_some_and(|view| view.floor_lsn <= cut)
    }
    pub fn floor(&self, head: u64) -> u64 {
        self.views
            .values()
            .map(|v| v.floor_lsn)
            .min()
            .unwrap_or(head)
    }
    pub fn advance_gc(&mut self, floor: u64, head: u64) -> Result<(), String> {
        if floor < self.gc_floor || floor > self.floor(head) {
            return Err("GC would cross a retained ReadView".into());
        }
        self.gc_floor = floor;
        Ok(())
    }
    pub fn validate(&self, head: u64) -> Result<(), String> {
        if self.gc_floor > head
            || self.views.len() > MAX_READ_VIEWS
            || self
                .views
                .iter()
                .any(|(id, v)| *id == [0; 32] || v.floor_lsn < self.gc_floor || v.floor_lsn > head)
        {
            Err("invalid durable ReadView retention state".into())
        } else {
            Ok(())
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn gc_floor_is_monotonic_and_cannot_cross_live_or_rebound_tokens() {
        let mut r = Retention::default();
        r.pin([1; 32], [9; 32], 10, 20).unwrap();
        assert!(r.pin([1; 32], [9; 32], 11, 20).is_err());
        r.pin([2; 32], [8; 32], 15, 20).unwrap();
        assert!(r.advance_gc(11, 20).is_err());
        r.advance_gc(10, 20).unwrap();
        assert!(r.release([1; 32], [8; 32]).is_err());
        r.release([1; 32], [9; 32]).unwrap();
        r.advance_gc(15, 20).unwrap();
        assert!(r.pin([3; 32], [9; 32], 14, 20).is_err());
        assert!(r.advance_gc(14, 20).is_err());
        assert!(!r.permits(&[1; 32], 16));
        assert!(r.permits(&[2; 32], 20));
    }
}
