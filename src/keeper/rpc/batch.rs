//! One sender per destination/Region drains waiting commits without a batching timer.
use super::*;
use std::collections::{hash_map::Entry, HashMap, VecDeque};
use std::sync::{mpsc, Mutex};

pub(crate) const MAX_ITEMS: usize = 32;
pub(crate) const MAX_ITEM_BYTES: usize = 64 * 1024;
type Reply = Result<CommitReceipt, RpcError>;

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct Destination {
    endpoint: String,
    region: u64,
    incarnation: u64,
    placement: u64,
}

#[derive(Debug)]
struct Pending {
    request: AppendCommitRequest,
    wake: mpsc::Sender<Turn>,
}

#[derive(Debug)]
enum Turn {
    Complete(Reply),
    Send(Vec<Pending>),
}

#[derive(Default, Debug)]
pub(super) struct CommitBatcher {
    active: Mutex<HashMap<Destination, VecDeque<Pending>>>,
}

impl CommitBatcher {
    pub(super) fn append(
        &self,
        client: &RpcClient,
        endpoint: &str,
        identity: WalIdentityV1,
        request: &AppendCommitRequest,
    ) -> Reply {
        let destination = Destination {
            endpoint: endpoint.to_owned(),
            region: request.region_id,
            incarnation: identity.shard_incarnation,
            placement: request.placement_epoch,
        };
        let wait = {
            let mut active = self.active.lock().unwrap_or_else(|e| e.into_inner());
            match active.entry(destination.clone()) {
                Entry::Vacant(entry) => {
                    entry.insert(VecDeque::new());
                    None
                }
                Entry::Occupied(mut entry) if entry.get().len() < MAX_ITEMS * 2 => {
                    let (wake, wait) = mpsc::channel();
                    entry.get_mut().push_back(Pending {
                        request: request.clone(),
                        wake,
                    });
                    Some(wait)
                }
                Entry::Occupied(_) => {
                    drop(active);
                    return client.append_single(endpoint, identity, request);
                }
            }
        };
        let followers = match wait {
            None => Vec::new(),
            Some(wait) => match wait.recv() {
                Ok(Turn::Complete(reply)) => return reply,
                Ok(Turn::Send(followers)) => followers,
                Err(_) => {
                    return Err(RpcError::OutcomeUnknown(
                        "commit sender dropped its reply".into(),
                    ))
                }
            },
        };
        let own = if followers.is_empty() {
            client.append_single(endpoint, identity, request)
        } else {
            let mut requests = Vec::with_capacity(1 + followers.len());
            requests.push(request);
            requests.extend(followers.iter().map(|p| &p.request));
            let count = requests.len();
            crate::support::timing::events(crate::support::timing::Phase::CommitRpc, 1);
            crate::support::timing::events(crate::support::timing::Phase::CommitRpcItems, count);
            let response = client.call_ref(
                endpoint,
                &RpcRequest::AppendCommits {
                    region_id: destination.region,
                    incarnation: destination.incarnation,
                    placement_epoch: destination.placement,
                    requests,
                },
            );
            let replies = match response {
                Ok(RpcResponse::CommitReceipts(replies)) if replies.len() == count => replies,
                Ok(_) => vec![
                    Err(RpcError::OutcomeUnknown(
                        "invalid batch receipt envelope".into()
                    ));
                    count
                ],
                Err(error) => vec![Err(error); count],
            };
            let mut replies = replies.into_iter();
            let own = replies.next().expect("nonempty batch");
            for (follower, reply) in followers.into_iter().zip(replies) {
                let _ = follower.wake.send(Turn::Complete(reply));
            }
            own
        };
        // Hand the next batch to a waiting SQL thread. A completed transaction
        // never waits for another network round trip on behalf of other callers.
        let mut active = self.active.lock().unwrap_or_else(|e| e.into_inner());
        let queue = active.get_mut(&destination).expect("active sender");
        if let Some(next) = queue.pop_front() {
            let followers = queue.drain(..queue.len().min(MAX_ITEMS - 1)).collect();
            next.wake
                .send(Turn::Send(followers))
                .expect("queued caller waits for its turn");
        } else {
            active.remove(&destination);
        }
        own
    }
}
