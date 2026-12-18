//! Interleavings of catching up, closing and re-pinning, checked exhaustively
//! against the table edits above. Each wrong variant must break its property.
use super::{Subscriptions, keep_peers, latest, list_peer, newest, relist, unlist_peer};

mod overlap {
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
        opened: [bool; 2],
        batches: [u8; 2],
        closed: [bool; 2],
        late: bool,
        binding: Binding,
        listed_under: [Option<Binding>; 2],
    }

    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Event {
        Open(usize),
        Batch(usize),
        Close(usize),
        Set(Binding),
    }

    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Overlap {
        Correct,
        LastBatchWins,
        StaleKey,
    }

    impl Model for Overlap {
        type State = State;
        type Action = Event;

        fn init_states(&self) -> Vec<State> {
            vec![State::default()]
        }

        fn actions(&self, s: &State, out: &mut Vec<Event>) {
            match s.binding {
                Binding::Original => {
                    out.extend([Event::Set(Binding::Removed), Event::Set(Binding::Replaced)])
                }
                Binding::Removed | Binding::Replaced => out.push(Event::Set(Binding::Restored)),
                Binding::Restored => (),
            }
            for i in 0..2 {
                if !s.opened[i] {
                    if matches!(s.binding, Binding::Original | Binding::Restored) {
                        out.push(Event::Open(i));
                    }
                    continue;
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
                Event::Open(i) => s.opened[i] = true,
                Event::Set(binding) => {
                    s.closed = s.opened;
                    s.binding = binding;
                    if *self != Self::StaleKey || binding != Binding::Replaced {
                        keep_peers(&mut s.live, |_| false);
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
        for model in [Overlap::Correct, Overlap::LastBatchWins, Overlap::StaleKey] {
            let check = model.checker().threads(1).spawn_bfs().join();
            let found = |property| check.discovery(property).is_some();
            assert_eq!(
                found("latest survivor"),
                model != Overlap::Correct,
                "{model:?}"
            );
            assert!(found("survivor after late FIN"), "{model:?}");
            assert!(found("listed after re-admission"), "{model:?}");
        }
    }
}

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
