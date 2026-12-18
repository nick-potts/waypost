use super::{Inner, Node, current, replication};
use crate::{ALPN, direct};
use anyhow::{Context, Result};
use iroh::{
    Endpoint, EndpointId,
    endpoint::{ConnectOptions, Connection},
    protocol::{AcceptError, ProtocolHandler},
};
use std::{
    collections::BTreeMap,
    net::SocketAddr,
    sync::{Arc, Weak, atomic::AtomicBool},
    time::Duration,
};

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

pub(super) fn list_peer<T>(live: &mut Subscriptions<T>, name: &str, id: u64, link: T) -> bool {
    let links = live.entry(name.into()).or_default();
    let first = links.is_empty();
    links.entry(id).or_insert(link);
    first
}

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

#[derive(Debug)]
struct Handler(Weak<Inner>);

impl ProtocolHandler for Handler {
    async fn accept(&self, conn: Connection) -> Result<(), AcceptError> {
        if let Ok(guard) = admit_link(&self.0, &conn, None) {
            serve(self.0.clone(), conn, guard).await;
        } else {
            conn.close(0u8.into(), b"not a member");
        }
        Ok(())
    }
}

pub(super) struct TrackedLink {
    owner: Weak<Inner>,
    link: Connection,
}

impl Drop for TrackedLink {
    fn drop(&mut self) {
        self.link.close(0u8.into(), b"closed");
        if let Some(inner) = self.owner.upgrade() {
            inner
                .connections
                .lock()
                .unwrap()
                .remove(&self.link.stable_id());
        }
    }
}

impl Inner {
    // Holding the live lock while bumping the revision keeps `watch_key`'s
    // snapshot atomic.
    pub(super) fn edit_live(&self, name: &str, edit: impl FnOnce(&mut Subscriptions) -> bool) {
        self.live.send_if_modified(|live| {
            let (notify, moved) = relist(live, name, edit);
            if moved {
                self.updates.send_modify(|rev| *rev += 1);
            }
            notify
        });
    }

    pub(super) fn tracks(&self, link: &Connection) -> bool {
        self.connections
            .lock()
            .unwrap()
            .contains_key(&link.stable_id())
    }
}

pub(super) fn admit_link(
    weak: &Weak<Inner>,
    conn: &Connection,
    expected: Option<(&str, (EndpointId, SocketAddr))>,
) -> Result<Option<TrackedLink>> {
    let inner = current(weak)?;
    let roster = inner.members.borrow();
    if let Some((name, entry)) = expected {
        anyhow::ensure!(roster.get(name) == Some(&entry), "removed");
    } else if !roster.values().any(|(id, _)| *id == conn.remote_id()) {
        anyhow::ensure!(inner.server.is_some(), "not a member");
        return Ok(None);
    }
    inner
        .connections
        .lock()
        .unwrap()
        .insert(conn.stable_id(), conn.clone());
    Ok(Some(TrackedLink {
        owner: weak.clone(),
        link: conn.clone(),
    }))
}

// Either end of an owner link can open streams on it, such as a directory
// push from the machine that accepted our dial.
pub(super) async fn serve(weak: Weak<Inner>, conn: Connection, guard: Option<TrackedLink>) {
    let peer = conn.remote_id();
    let owner = guard.is_some();
    while let Ok((tx, mut rx)) = conn.accept_bi().await {
        let weak = weak.clone();
        let link = conn.clone();

        tokio::spawn(async move {
            let mut op = [0];
            if rx.read_exact(&mut op).await.is_err() {
                return;
            }
            if owner && op == [replication::SUBSCRIBE] {
                let _ = replication::sync(&weak, peer, link, tx, rx).await;
            } else if let Some(server) = weak.upgrade().and_then(|n| n.server.clone()) {
                let _ = server.handle(op, peer, tx, rx).await;
            }
        });
    }
}

impl Node {
    pub fn protocol(&self) -> impl ProtocolHandler + use<> {
        Handler(Arc::downgrade(&self.0))
    }

    /// Open an authenticated application stream on a live machine link.
    pub async fn dial_peer(&self, name: &str, app: tokio::net::UnixStream) -> Result<()> {
        let server = self
            .0
            .server
            .as_ref()
            .context("application manages members")?;
        let conn = self
            .0
            .live
            .borrow()
            .get(name)
            .and_then(latest)
            .map(|link| link.conn.clone())
            .context("peer is offline")?;
        let (mut tx, rx) = conn.open_bi().await?;
        tx.write_all(&[5]).await?;
        server
            .peer(conn.remote_id(), tx, rx, Some((name, app)))
            .await
    }

    pub async fn peers(&self, previous: Option<Vec<String>>) -> Vec<String> {
        let mut rx = self.0.live.subscribe();
        loop {
            let names = rx.borrow_and_update().keys().cloned().collect();
            if previous.as_ref() != Some(&names) {
                return names;
            }
            rx.changed().await.unwrap();
        }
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

pub(super) async fn dial(
    weak: &Weak<Inner>,
    ep: &Endpoint,
    id: EndpointId,
    addr: SocketAddr,
) -> Result<Connection> {
    // Negotiate the owner link timeout without changing an attached
    // endpoint's idle policy for application protocols.
    let opts = ConnectOptions::new().with_transport_config(direct::transport()?);
    let relay = current(weak)?.server.as_ref().and_then(|s| s.relay());
    let conn = tokio::time::timeout(Duration::from_secs(2), async {
        let dial = ep
            .connect_with_opts(direct::target(id, addr, relay), ALPN, opts)
            .await?;
        Ok::<_, anyhow::Error>(dial.await?)
    })
    .await
    .context("owner dial timed out")??;
    Ok(conn)
}

#[cfg(test)]
mod tests {
    use super::*;
    use stateright::{Checker, Model, Property};

    #[derive(Debug, Clone, Copy, Hash, Eq, PartialEq, Default)]
    enum Binding {
        #[default]
        Original,
        Removed,
        Replaced,
        Restored,
    }

    #[derive(Debug, Clone, Hash, Eq, PartialEq, Default)]
    struct State {
        live: Subscriptions<usize>,
        opened: [Option<Binding>; 2],
        writing: Option<Binding>,
        stale_commit: bool,
        batches: [u8; 2],
        closed: [bool; 2],
        late: bool,
        binding: Binding,
        listed_under: [Option<Binding>; 2],
    }

    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Event {
        Open(usize),
        BeginWrite(usize),
        Commit,
        Batch(usize),
        Close(usize),
        Set(Binding),
    }

    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Overlap {
        Correct,
        LastBatchWins,
        LiveOnly,
        UnlockBeforeSave,
        StaleKey,
    }

    impl Model for Overlap {
        type State = State;
        type Action = Event;

        fn init_states(&self) -> Vec<State> {
            vec![State::default()]
        }

        fn actions(&self, s: &State, out: &mut Vec<Event>) {
            if s.writing.is_some() {
                out.push(Event::Commit);
                if *self != Self::UnlockBeforeSave {
                    return;
                }
            }
            match s.binding {
                Binding::Original => {
                    out.extend([Event::Set(Binding::Removed), Event::Set(Binding::Replaced)])
                }
                Binding::Removed | Binding::Replaced => out.push(Event::Set(Binding::Restored)),
                Binding::Restored => (),
            }
            for i in 0..2 {
                if s.opened[i].is_none() {
                    if matches!(s.binding, Binding::Original | Binding::Restored) {
                        out.push(Event::Open(i));
                    }
                    continue;
                }
                if !s.closed[i] && s.writing.is_none() && s.opened[i] == Some(s.binding) {
                    out.push(Event::BeginWrite(i));
                }
                if !s.closed[i] && s.batches[i] < 2 {
                    out.push(Event::Batch(i));
                }
                out.push(Event::Close(i));
            }
        }

        fn next_state(&self, state: &State, event: Event) -> Option<State> {
            let mut s = state.clone();
            match event {
                Event::BeginWrite(i) => s.writing = s.opened[i],
                Event::Commit => s.stale_commit |= s.writing.take() != Some(s.binding),
                Event::Open(i) => s.opened[i] = Some(s.binding),
                Event::Set(binding) => {
                    for i in 0..2 {
                        if s.opened[i].is_some() && (*self != Self::LiveOnly || s.batches[i] > 0) {
                            s.closed[i] = true;
                        }
                    }
                    s.binding = binding;
                    if *self != Self::StaleKey || binding != Binding::Replaced {
                        s.live.remove("b");
                    }
                }
                Event::Batch(i) => {
                    if matches!(s.binding, Binding::Removed | Binding::Replaced) {
                        s.closed[i] = true;
                        unlist_peer(&mut s.live, "b", i as u64);
                        return Some(s);
                    }
                    s.listed_under[i] = Some(s.binding);
                    s.late = i == 0 && s.batches[0] > 0 && s.batches[1] > 0 && !s.closed[1];
                    s.batches[i] += 1;
                    if *self == Self::LastBatchWins {
                        s.live.clear();
                    }
                    list_peer(&mut s.live, "b", i as u64, i);
                }
                Event::Close(i) => {
                    s.closed[i] = true;
                    unlist_peer(&mut s.live, "b", i as u64);
                }
            }
            Some(s)
        }

        fn properties(&self) -> Vec<Property<Self>> {
            vec![
                Property::<Self>::always("no stale commit", |_, s| !s.stale_commit),
                Property::<Self>::always("never list an old link after re-admission", |_, s| {
                    (0..2).all(|i| {
                        s.listed_under[i].is_none()
                            || s.closed[i]
                            || s.opened[i] == s.listed_under[i]
                    })
                }),
                Property::<Self>::always("latest survivor", |_, s| {
                    let expected = (0..2)
                        .rev()
                        .find(|&i| s.listed_under[i] == Some(s.binding) && !s.closed[i]);
                    s.live.contains_key("b") == expected.is_some()
                        && s.live.get("b").and_then(latest).copied() == expected
                }),
                Property::<Self>::sometimes("survivor after late FIN", |_, s| {
                    s.binding == Binding::Original
                        && s.late
                        && s.closed[0]
                        && !s.closed[1]
                        && s.batches[1] == 1
                }),
                Property::<Self>::sometimes("listed after re-admission", |_, s| {
                    s.binding == Binding::Restored && s.live.contains_key("b")
                }),
            ]
        }
    }

    #[test]
    fn subscription_ordering() {
        for model in [
            Overlap::Correct,
            Overlap::LastBatchWins,
            Overlap::LiveOnly,
            Overlap::UnlockBeforeSave,
            Overlap::StaleKey,
        ] {
            let check = model.checker().threads(1).spawn_bfs().join();
            eprintln!(
                "{model:?} unique={} depth={}",
                check.unique_state_count(),
                check.max_depth()
            );
            for property in [
                "no stale commit",
                "never list an old link after re-admission",
                "latest survivor",
                "survivor after late FIN",
                "listed after re-admission",
            ] {
                let trace = check.discovery(property).map(|p| p.into_actions());
                eprintln!("{property} {trace:?}");
                assert_eq!(
                    trace.is_some(),
                    match property {
                        "no stale commit" => model == Overlap::UnlockBeforeSave,
                        "never list an old link after re-admission" => model == Overlap::LiveOnly,
                        "latest survivor" =>
                            matches!(model, Overlap::LastBatchWins | Overlap::StaleKey),
                        _ => true,
                    }
                );
            }
        }
    }
}

#[cfg(test)]
mod follower {
    use super::*;
    use stateright::{Checker, Model, Property};

    const HEALTHY: u64 = 1;
    const PATHLESS: u64 = 2;

    #[derive(Clone, Debug, Eq, Hash, PartialEq)]
    struct State {
        live: Subscriptions<bool>,
        ready: bool,
        attempts: u8,
    }

    #[derive(Clone, Debug, PartialEq)]
    enum Event {
        Batch,
        HealthyFin,
        OtherPeerChanged,
        Follow,
    }

    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Follower {
        Correct,
        NotifyOnlyWhenEmpty,
        ReplaceOnBatch,
    }

    impl Model for Follower {
        type State = State;
        type Action = Event;

        fn init_states(&self) -> Vec<State> {
            let mut live = Subscriptions::new();
            list_peer(&mut live, "b", HEALTHY, false);
            vec![State {
                live,
                ready: true,
                attempts: 0,
            }]
        }

        fn actions(&self, s: &State, out: &mut Vec<Event>) {
            if s.attempts == 2 {
                return;
            }
            out.extend([Event::Batch, Event::OtherPeerChanged]);
            if s.live["b"].len() == 2 {
                out.push(Event::HealthyFin);
            }
            if s.ready {
                out.push(Event::Follow);
            }
        }

        fn next_state(&self, state: &State, event: Event) -> Option<State> {
            let mut s = state.clone();
            match event {
                Event::Batch => {
                    s.ready |= list_peer(&mut s.live, "b", PATHLESS, false);
                    if *self == Self::ReplaceOnBatch {
                        s.live.get_mut("b").unwrap().insert(PATHLESS, false);
                    }
                }
                Event::OtherPeerChanged => s.ready = true,
                Event::HealthyFin => {
                    let removed = unlist_peer(&mut s.live, "b", HEALTHY);
                    s.ready |= removed && (*self != Self::NotifyOnlyWhenEmpty || s.live.is_empty());
                }
                Event::Follow => {
                    s.ready = false;
                    let links = s.live.get_mut("b").unwrap();
                    if !links.contains_key(&HEALTHY)
                        && !std::mem::replace(links.get_mut(&PATHLESS).unwrap(), true)
                    {
                        s.attempts += 1;
                        s.ready = true;
                    }
                }
            }
            Some(s)
        }

        fn properties(&self) -> Vec<Property<Self>> {
            vec![
                Property::<Self>::always("wake for survivor", |_, s| {
                    if s.live["b"].contains_key(&HEALTHY) {
                        s.attempts == 0
                    } else {
                        s.ready || s.attempts > 0
                    }
                }),
                Property::<Self>::always("at most once", |_, s| s.attempts <= 1),
                Property::<Self>::sometimes("attempt then sleep", |_, s| {
                    !s.live["b"].contains_key(&HEALTHY) && s.attempts == 1 && !s.ready
                }),
            ]
        }
    }

    #[test]
    fn pathless_survivor() {
        for model in [
            Follower::Correct,
            Follower::NotifyOnlyWhenEmpty,
            Follower::ReplaceOnBatch,
        ] {
            let check = model.checker().threads(1).spawn_bfs().join();
            for (property, expected) in [
                ("wake for survivor", model == Follower::NotifyOnlyWhenEmpty),
                ("at most once", model == Follower::ReplaceOnBatch),
                ("attempt then sleep", true),
            ] {
                let trace = check.discovery(property).map(|p| p.into_actions());
                eprintln!("{model:?} {property} {trace:?}");
                assert_eq!(trace.is_some(), expected);
            }
        }
    }
}

#[cfg(test)]
mod wake {
    use super::*;
    use stateright::{Checker, Model, Property};

    #[derive(Clone, Debug, Default, Eq, Hash, PartialEq)]
    struct State {
        live: Subscriptions<()>,
        opened: u64,
        rev: u8,
        read: Option<(u8, Option<u64>)>,
        quiet_late_close: bool,
    }

    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Event {
        CatchUp,
        Close(u64),
        Read,
    }

    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Wake {
        Correct,
        PeerListOnly,
        Never,
    }

    impl Model for Wake {
        type State = State;
        type Action = Event;

        fn init_states(&self) -> Vec<State> {
            vec![State::default()]
        }

        fn actions(&self, s: &State, out: &mut Vec<Event>) {
            if s.opened < 3 {
                out.push(Event::CatchUp);
            }
            if let Some(links) = s.live.get("b") {
                out.extend(links.keys().map(|&id| Event::Close(id)));
            }
            out.push(Event::Read);
        }

        fn next_state(&self, state: &State, event: Event) -> Option<State> {
            let mut s = state.clone();
            let (notify, moved) = match event {
                Event::Read => {
                    s.read = Some((s.rev, newest(&s.live, "b")));
                    return Some(s);
                }
                Event::CatchUp => {
                    s.opened += 1;
                    relist(&mut s.live, "b", |live| list_peer(live, "b", s.opened, ()))
                }
                Event::Close(id) => relist(&mut s.live, "b", |live| unlist_peer(live, "b", id)),
            };
            let bump = match self {
                Self::Correct => moved,
                Self::PeerListOnly => notify,
                Self::Never => false,
            };
            s.rev += u8::from(bump);
            s.quiet_late_close |= matches!(event, Event::Close(_)) && !bump;
            Some(s)
        }

        // Stateright 0.31 keeps the last counterexample while any property is
        // pending, so only the correct model checks the reachability property.
        fn properties(&self) -> Vec<Property<Self>> {
            let mut out = vec![Property::<Self>::always(
                "current revision names the newest",
                |_, s| {
                    s.read
                        .is_none_or(|(rev, seen)| rev != s.rev || seen == newest(&s.live, "b"))
                },
            )];
            if *self == Self::Correct {
                out.push(Property::<Self>::sometimes(
                    "late close stays quiet",
                    |_, s| s.quiet_late_close,
                ));
            }
            out
        }
    }

    #[test]
    fn newest_subscription_wakes_watchers() {
        use Event::*;
        for (model, stale) in [
            (Wake::Correct, None),
            (Wake::PeerListOnly, Some(vec![CatchUp, Read, CatchUp])),
            (Wake::Never, Some(vec![Read, CatchUp])),
        ] {
            let check = model.checker().threads(1).spawn_bfs().join();
            let trace = |p| check.discovery(p).map(|p| p.into_actions());
            let found = trace("current revision names the newest");
            eprintln!(
                "{model:?} unique={} stale={found:?}",
                check.unique_state_count()
            );
            assert_eq!(found, stale);
            if model == Wake::Correct {
                assert!(trace("late close stays quiet").is_some());
            }
        }
    }
}
