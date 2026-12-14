use stateright::{Checker, Model, Property};

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
enum Binding {
    Original,
    SameNameReplacement,
    Withdrawn,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct Version {
    owner: Binding,
    restarted: bool,
    arrival: u8,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
enum Read {
    Scan,
    Empty,
    Waiting,
    Snapshot(Version),
    Delta(Version),
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct State {
    source: Version,
    cursor: Option<Version>,
    visible: Option<Version>,
    read: Read,
    interrupted: Option<Fault>,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
enum Fault {
    ServerRestart,
    Restart,
    LostFinalDelta,
    OtherDrop,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
enum Action {
    ServerRestart,
    Edit,
    Replace,
    Withdraw,
    Scan,
    Wait,
    Complete,
    DropFrame,
    Restart,
}

#[derive(Debug, PartialEq)]
enum Watch {
    Correct,
    AdvanceEarly,
    ArmLate,
    NamesOnly,
    ReuseCursor,
}

const COMPLETE: &str = "resume only from completed frames";
const CURRENT: &str = "never sleep with a gap or stale owner";

impl Model for Watch {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        vec![State {
            source: Version {
                owner: Binding::Original,
                restarted: false,
                arrival: 0,
            },
            cursor: None,
            visible: None,
            read: Read::Scan,
            interrupted: None,
        }]
    }

    fn actions(&self, s: &State, out: &mut Vec<Action>) {
        use Action::*;
        if s.source.arrival < 2 && s.source.owner != Binding::Withdrawn {
            out.push(Edit);
        }
        if s.source.owner == Binding::Original {
            out.extend([Replace, Withdraw]);
        }
        if s.interrupted.is_none() && s.cursor.is_some() {
            out.extend([Restart, ServerRestart]);
        }
        match s.read {
            Read::Scan => out.push(Scan),
            Read::Empty => out.push(Wait),
            Read::Waiting => (),
            Read::Snapshot(_) | Read::Delta(_) => {
                out.push(Complete);
                if s.interrupted.is_none() {
                    out.push(DropFrame);
                }
            }
        }
    }

    fn next_state(&self, s: &State, action: Action) -> Option<State> {
        use Action::*;
        let mut next = *s;
        match action {
            Edit => next.source.arrival += 1,
            Replace => next.source.owner = Binding::SameNameReplacement,
            Withdraw => next.source.owner = Binding::Withdrawn,
            ServerRestart => {
                next.read = Read::Scan;
                next.source.restarted = true;
                next.interrupted = Some(Fault::ServerRestart);
            }
            Restart => {
                next.cursor = None;
                next.visible = None;
                next.read = Read::Scan;
                next.interrupted = Some(Fault::Restart);
            }
            Scan => {
                let same_name =
                    *self == Watch::NamesOnly && s.source.owner == Binding::SameNameReplacement;
                next.read = match s.cursor {
                    None => Read::Snapshot(s.source),
                    Some(c) if c.restarted != s.source.restarted && *self != Watch::ReuseCursor => {
                        Read::Snapshot(s.source)
                    }
                    Some(c) if c.owner != s.source.owner && !same_name => Read::Snapshot(s.source),
                    Some(c) if c.arrival < s.source.arrival => Read::Delta(s.source),
                    _ => Read::Empty,
                };
            }
            Wait => next.read = Read::Waiting,
            Complete | DropFrame => {
                let (Read::Snapshot(frame) | Read::Delta(frame)) = s.read else {
                    unreachable!()
                };
                if action == Complete
                    || (*self == Watch::AdvanceEarly && matches!(s.read, Read::Delta(_)))
                {
                    next.cursor = Some(frame);
                }
                if action == Complete {
                    next.visible = Some(frame);
                } else {
                    next.interrupted = Some(match s.read {
                        Read::Delta(v) if v.arrival == 2 => Fault::LostFinalDelta,
                        _ => Fault::OtherDrop,
                    });
                }
                next.read = Read::Scan;
            }
        }
        if next.source != s.source
            && (s.read == Read::Waiting || (s.read == Read::Empty && *self != Watch::ArmLate))
        {
            next.read = Read::Scan;
        }
        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always("delta stays within its binding", |_, s: &State| {
                match s.read {
                    Read::Delta(v) => s
                        .visible
                        .is_some_and(|old| old.owner == v.owner && old.restarted == v.restarted),
                    _ => true,
                }
            }),
            Property::always(COMPLETE, |_, s: &State| s.cursor == s.visible),
            Property::always(CURRENT, |_, s: &State| {
                s.read != Read::Waiting || s.visible == Some(s.source)
            }),
            Property::sometimes("recovered final delta", |_, s: &State| {
                s.interrupted == Some(Fault::LostFinalDelta)
                    && s.source.owner == Binding::Original
                    && s.read == Read::Waiting
                    && s.visible == Some(s.source)
            }),
            Property::sometimes("server restart resync", |_, s: &State| {
                s.source.restarted
                    && s.visible.is_some_and(|v| {
                        !v.restarted && v.owner == s.source.owner && v.arrival == s.source.arrival
                    })
                    && s.read == Read::Snapshot(s.source)
            }),
            Property::sometimes("same name resync", |_, s: &State| {
                s.source.owner == Binding::SameNameReplacement
                    && s.visible.is_some_and(|v| {
                        v.owner == Binding::Original && v.arrival == s.source.arrival
                    })
                    && s.read == Read::Snapshot(s.source)
            }),
        ]
    }
}

#[test]
fn watch_gap() {
    for watch in [
        Watch::Correct,
        Watch::AdvanceEarly,
        Watch::ArmLate,
        Watch::NamesOnly,
        Watch::ReuseCursor,
    ] {
        let expected = match watch {
            Watch::Correct => None,
            Watch::AdvanceEarly => Some(COMPLETE),
            Watch::ArmLate | Watch::NamesOnly | Watch::ReuseCursor => Some(CURRENT),
        };
        eprintln!("{watch:?}");
        let check = watch.checker().spawn_bfs().join();
        eprintln!(
            "{} states, max depth {}",
            check.unique_state_count(),
            check.max_depth()
        );
        if let Some(name) = expected {
            assert!(check.discovery(name).is_some(), "{name}");
            assert!(check.discovery(CURRENT).is_some());
        } else {
            check.assert_properties();
        }
    }
}
