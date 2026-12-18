//! Which owner streams have caught up, per peer name and in the order they opened.
use super::{Inner, Node, names};
use iroh::endpoint::Connection;
use std::{collections::BTreeMap, sync::atomic::AtomicBool, time::Duration};

pub(super) struct OwnerLink {
    pub conn: Connection,
    pub recovery_attempted: AtomicBool,
}

pub(super) type Subscriptions<T = OwnerLink> = BTreeMap<String, BTreeMap<u64, T>>;

pub(super) fn latest<T>(links: &BTreeMap<u64, T>) -> Option<&T> {
    links.values().next_back()
}

pub(super) fn newest<T>(live: &Subscriptions<T>, name: &str) -> Option<u64> {
    live.get(name)?.keys().next_back().copied()
}

// Returns the edit's result and whether the owner's newest subscription moved.
fn relist<T, R>(
    live: &mut Subscriptions<T>,
    name: &str,
    edit: impl FnOnce(&mut Subscriptions<T>) -> R,
) -> (R, bool) {
    let before = newest(live, name);
    let out = edit(live);
    (out, newest(live, name) != before)
}

/// Returns whether the peer had no subscription before.
pub(super) fn list_peer<T>(live: &mut Subscriptions<T>, name: &str, id: u64, link: T) -> bool {
    let links = live.entry(name.into()).or_default();
    let first = links.is_empty();
    links.entry(id).or_insert(link);
    first
}

/// Returns whether the subscription was listed.
pub(super) fn unlist_peer<T>(live: &mut Subscriptions<T>, name: &str, id: u64) -> bool {
    let Some(links) = live.get_mut(name) else {
        return false;
    };
    let removed = links.remove(&id).is_some();
    if links.is_empty() {
        live.remove(name);
    }
    removed
}

/// Drop every subscription of the peers `keep` rejects. Returns whether any went.
pub(super) fn keep_peers<T>(live: &mut Subscriptions<T>, keep: impl Fn(&str) -> bool) -> bool {
    let before = live.len();
    live.retain(|name, _| keep(name));
    before != live.len()
}

impl Inner {
    /// `edit` returns whether to wake those waiting on the table itself.
    pub(super) fn edit_live(&self, name: &str, edit: impl FnOnce(&mut Subscriptions) -> bool) {
        self.live.send_if_modified(|live| {
            let (notify, moved) = relist(live, name, edit);
            if moved {
                self.updates.send_modify(|rev| *rev += 1);
            }
            notify
        });
    }
}

impl Node {
    /// Peers with a caught-up subscription, once they differ from `previous`.
    pub async fn peers(&self, previous: Option<Vec<String>>) -> Vec<String> {
        names(&self.0.live, previous).await
    }
    /// Iroh's current selected path estimate. No extra probes or sample history.
    pub fn rtts(&self) -> BTreeMap<String, Duration> {
        self.0
            .live
            .borrow()
            .iter()
            .filter_map(|(name, conn)| {
                let rtt = conn.values().rev().find_map(|link| {
                    link.conn
                        .paths()
                        .iter()
                        .find(|p| p.is_selected())
                        .map(|p| p.rtt())
                })?;
                Some((name.clone(), rtt))
            })
            .collect()
    }
}

#[cfg(test)]
mod models;
