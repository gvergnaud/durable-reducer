//! An exhaustive model check of leases, fencing tokens, handover and the
//! commit fence: every interleaving of 2 nodes, 3 workers and 2 entities, up
//! to a few elections and leases, by breadth-first search over the states.
//!
//! The model is the protocol, not the code: a shared log (the database) that
//! fences appends by position; nodes that win an election by appending an
//! epoch record, then rebuild their view from the log with no live lease;
//! leases granted by the node that believes it leads, with a token
//! (epoch, counter), that expire at any time (time is free); workers that
//! commit with their token and base version, through any node that believes
//! it leads, and crash.
//!
//! Guarantees checked in every state:
//! - exclusive ownership: a commit lands only for the token that holds the
//!   entity's lease at the node that really leads (whose epoch is the log's
//!   last): never two owners commit, even one after its lease is gone;
//! - no acknowledged commit is lost: each one stays in the log, through any
//!   number of handovers;
//! - versions: each entity's commits in the log are versions 1, 2, 3...
//!
//! Each guard of the protocol, removed alone (the log's fence, the token
//! check), yields a counterexample: the shortest path to it is printed.

use std::collections::VecDeque;

const NODES: usize = 2;
const WORKERS: usize = 3;
const ENTITIES: usize = 2;
/// Elections and leases granted per node and epoch: they bound the state space.
const MAX_EPOCH: u8 = 3;
const MAX_LEASES: u8 = 2;
const MAX_VERSION: u8 = 2;

type Token = (u8, u8); // (epoch, counter)

#[derive(Clone, Copy, Hash, PartialEq, Eq, Debug)]
enum Entry {
    Epoch(u8),
    Commit { entity: u8, token: Token, version: u8 },
}

#[derive(Clone, Hash, PartialEq, Eq, Debug)]
struct Node {
    /// The epoch it believes it leads in; `None`: a follower.
    leading: Option<u8>,
    /// How much of the log it has applied (its next append's position).
    applied: u8,
    versions: [u8; ENTITIES],
    leases: [Option<Token>; ENTITIES],
    counter: u8,
}

#[derive(Clone, Hash, PartialEq, Eq, PartialOrd, Ord, Debug)]
struct Worker {
    /// (entity, token, base version) it believes it owns.
    owns: Option<(u8, Token, u8)>,
}

#[derive(Clone, Hash, PartialEq, Eq, Debug)]
struct State {
    log: Vec<Entry>,
    nodes: [Node; NODES],
    /// Workers are interchangeable: kept sorted, so states that differ only
    /// by which worker is which count once.
    workers: [Worker; WORKERS],
}

#[derive(Clone, Copy, Default)]
struct Mutants {
    no_fence: bool,
    no_token_check: bool,
}

fn last_epoch(log: &[Entry]) -> u8 {
    log.iter()
        .rev()
        .find_map(|e| match e {
            Entry::Epoch(n) => Some(*n),
            _ => None,
        })
        .unwrap_or(0)
}

fn versions_of(log: &[Entry]) -> [u8; ENTITIES] {
    let mut v = [0; ENTITIES];
    for e in log {
        if let Entry::Commit { entity, version, .. } = e {
            v[*entity as usize] = *version;
        }
    }
    v
}

fn initial() -> State {
    let node = Node {
        leading: None,
        applied: 0,
        versions: [0; ENTITIES],
        leases: [None; ENTITIES],
        counter: 0,
    };
    State {
        log: vec![],
        nodes: [node.clone(), node],
        workers: std::array::from_fn(|_| Worker { owns: None }),
    }
}

/// Every state one step away, with the step's name; `Err` when a step breaks
/// a guarantee.
fn next(s: &State, m: Mutants) -> Result<Vec<(String, State)>, (String, String)> {
    let mut out = Vec::new();
    let leader_epoch = last_epoch(&s.log);
    for n in 0..NODES {
        // An election: the node appends the next epoch at the log's end, then
        // rebuilds its view from the log, with no lease.
        if leader_epoch < MAX_EPOCH {
            let mut t = s.clone();
            t.log.push(Entry::Epoch(leader_epoch + 1));
            t.nodes[n] = Node {
                leading: Some(leader_epoch + 1),
                applied: t.log.len() as u8,
                versions: versions_of(&t.log),
                leases: [None; ENTITIES],
                counter: 0,
            };
            out.push((format!("n{n} elected epoch {}", leader_epoch + 1), t));
        }
        let Some(epoch) = s.nodes[n].leading else {
            continue;
        };
        for e in 0..ENTITIES {
            // A lease expires (any time: clocks are free).
            if s.nodes[n].leases[e].is_some() {
                let mut t = s.clone();
                t.nodes[n].leases[e] = None;
                out.push((format!("n{n}: lease on e{e} expires"), t));
            }
            // A lease granted to an idle worker.
            if s.nodes[n].leases[e].is_none() && s.nodes[n].counter < MAX_LEASES {
                for w in 0..WORKERS {
                    if s.workers[w].owns.is_some() {
                        continue;
                    }
                    let mut t = s.clone();
                    t.nodes[n].counter += 1;
                    let token = (epoch, t.nodes[n].counter);
                    t.nodes[n].leases[e] = Some(token);
                    t.workers[w].owns = Some((e as u8, token, t.nodes[n].versions[e]));
                    out.push((format!("n{n} grants e{e} to w{w} with {token:?}"), t));
                }
            }
        }
    }
    for w in 0..WORKERS {
        let Some((e, token, base)) = s.workers[w].owns else {
            continue;
        };
        // The worker crashes, or lets the lease go from its side.
        let mut t = s.clone();
        t.workers[w].owns = None;
        out.push((format!("w{w} crashes"), t));
        if base >= MAX_VERSION {
            continue;
        }
        // It commits through any node that believes it leads.
        for n in 0..NODES {
            let node = &s.nodes[n];
            if node.leading.is_none() {
                continue;
            }
            let ei = e as usize;
            if node.leases[ei] != Some(token) && !m.no_token_check {
                continue; // refused: stale lease
            }
            if node.versions[ei] != base {
                continue; // refused: version conflict
            }
            let mut t = s.clone();
            let version = base + 1;
            let entry = Entry::Commit { entity: e, token, version };
            if (node.applied as usize) != s.log.len() {
                if !m.no_fence {
                    // Fenced: the log moved on (an election); this node steps down.
                    t.nodes[n].leading = None;
                    out.push((format!("w{w} commits e{e} v{version} at n{n}: fenced, n{n} steps down"), t));
                    continue;
                }
                // Without the fence, the append lands at the node's own position, over what is there:
                // every commit in the log was acknowledged, so overwriting one loses it.
                let step = format!("w{w} commits e{e} v{version} at n{n}, over the log's tail");
                if let Some(lost) = s.log[node.applied as usize..].iter().find(|x| matches!(x, Entry::Commit { .. })) {
                    return Err((step, format!("the acknowledged {lost:?} is lost")));
                }
                t.log.truncate(node.applied as usize);
            }
            t.log.push(entry);
            t.nodes[n].applied = t.log.len() as u8;
            t.nodes[n].versions[ei] = version;
            t.workers[w].owns = Some((e, token, version));
            let step = format!("w{w} commits e{e} v{version} with {token:?} at n{n}");
            // Exclusive ownership: the token holds the lease at the node that really leads.
            let real = (0..NODES).find(|&k| s.nodes[k].leading == Some(last_epoch(&s.log)));
            let owner = real.and_then(|k| s.nodes[k].leases[ei]);
            if owner != Some(token) {
                return Err((step, format!("{token:?} committed e{e} without its lease (the real owner: {owner:?})")));
            }
            out.push((step, t));
        }
    }
    Ok(out)
}

fn check(s: &State) -> Result<(), String> {
    let mut next = [1u8; ENTITIES];
    for entry in &s.log {
        if let Entry::Commit { entity, version, .. } = entry {
            let want = &mut next[*entity as usize];
            if *version != *want {
                return Err(format!("e{entity}: version {version} where {want} was next"));
            }
            *want += 1;
        }
    }
    Ok(())
}

/// Every reachable state, breadth first: the number of states, or the
/// shortest path to a broken guarantee. Each state is kept once, with the
/// step that first reached it and its parent, to print the path.
fn explore(m: Mutants) -> Result<usize, Vec<String>> {
    let canonical = |mut s: State| {
        s.workers.sort();
        s
    };
    let start = canonical(initial());
    let mut index: std::collections::HashMap<State, usize> = std::collections::HashMap::from([(start.clone(), 0)]);
    let mut reached: Vec<(usize, String)> = vec![(0, String::new())];
    let mut queue: VecDeque<(State, usize)> = VecDeque::from([(start, 0)]);
    let path_to = |reached: &Vec<(usize, String)>, mut at: usize| {
        let mut path = Vec::new();
        while at != 0 {
            path.push(reached[at].1.clone());
            at = reached[at].0;
        }
        path.reverse();
        path
    };
    while let Some((state, at)) = queue.pop_front() {
        let steps = match next(&state, m) {
            Ok(steps) => steps,
            Err((step, why)) => return Err([path_to(&reached, at), vec![step, format!("BROKEN: {why}")]].concat()),
        };
        for (step, t) in steps {
            if let Err(why) = check(&t) {
                return Err([path_to(&reached, at), vec![step, format!("BROKEN: {why}")]].concat());
            }
            let t = canonical(t);
            if !index.contains_key(&t) {
                index.insert(t.clone(), reached.len());
                reached.push((at, step));
                queue.push_back((t, reached.len() - 1));
            }
        }
    }
    Ok(index.len())
}

#[test]
fn leases_tokens_and_the_fence_keep_ownership_exclusive_and_acked_commits() {
    match explore(Mutants::default()) {
        Ok(states) => eprintln!("{states} states, every guarantee holds"),
        Err(path) => panic!("counterexample:\n  {}", path.join("\n  ")),
    }
}

#[test]
fn without_the_fence_a_deposed_leader_loses_an_acknowledged_commit() {
    let path = explore(Mutants {
        no_fence: true,
        ..Mutants::default()
    })
    .expect_err("a counterexample");
    eprintln!("without the fence:\n  {}", path.join("\n  "));
}

#[test]
fn without_the_token_check_an_owner_commits_after_losing_its_lease() {
    let path = explore(Mutants {
        no_token_check: true,
        ..Mutants::default()
    })
    .expect_err("a counterexample");
    eprintln!("without the token check:\n  {}", path.join("\n  "));
}
