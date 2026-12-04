//! A history checker for the simulation, in the spirit of Elle: it records
//! what clients observed while the system ran, with faults, and checks that
//! history against what the storage kept once everything settled.
//!
//! - Reads: every durable event a reader saw is in the final log, at the
//!   cursor it was read at; a reader sees each entity's events in log order,
//!   without gaps or repeats, and never goes back (monotonic reads, across
//!   failovers and restarts). An event seen and then gone was served before
//!   it was durable.
//! - Timers: an input a timer delivers is never applied before the timer was
//!   due (within the spread of the nodes' clocks).

use durable_engine::{EntityKey, Millis};
use std::collections::BTreeMap;

/// One durable event as a reader saw it: its cursor and the input id it carries.
pub type Seen = (u64, String);

#[derive(Default)]
pub struct History {
    /// Per (reader, entity): every durable event it was served, in order.
    reads: BTreeMap<(String, EntityKey), Vec<Seen>>,
    /// Per timer id: the earliest it may fire (its arming time + its delay).
    due: BTreeMap<String, Millis>,
    /// Per timer id: the earliest time an owner applied its input.
    fired: BTreeMap<String, Millis>,
}

impl History {
    pub fn read(&mut self, reader: &str, entity: &EntityKey, events: Vec<Seen>) {
        self.reads
            .entry((reader.to_string(), entity.clone()))
            .or_default()
            .extend(events);
    }

    /// A transition that arms a timer was decided at `now`: whichever attempt
    /// lands, the timer is due no earlier than `now + after_ms`.
    pub fn timer_armed(&mut self, id: &str, not_before: Millis) {
        let due = self.due.entry(id.to_string()).or_insert(not_before);
        *due = (*due).min(not_before);
    }

    pub fn timer_applied(&mut self, id: &str, now: Millis) {
        let fired = self.fired.entry(id.to_string()).or_insert(now);
        *fired = (*fired).min(now);
    }

    /// `logs`: each entity's durable events after recovery. `clock_spread`:
    /// how far apart the nodes' clocks are (0 for one node).
    pub fn check(&self, logs: &BTreeMap<EntityKey, Vec<Seen>>, clock_spread: Millis) {
        for ((reader, entity), seen) in &self.reads {
            let log = logs.get(entity).map(Vec::as_slice).unwrap_or_default();
            for pair in seen.windows(2) {
                assert!(
                    pair[0].0 < pair[1].0,
                    "{reader} read {entity} out of order or twice: {:?} then {:?}",
                    pair[0],
                    pair[1]
                );
            }
            for (i, event) in seen.iter().enumerate() {
                assert!(
                    log.contains(event),
                    "{reader} read {event:?} from {entity}, which the log does not keep: served before it was durable"
                );
                assert_eq!(
                    log.get(i),
                    Some(event),
                    "{reader} skipped an event of {entity}: its reads are not the log's prefix"
                );
            }
        }
        for (id, fired) in &self.fired {
            let Some(due) = self.due.get(id) else {
                continue;
            };
            assert!(
                fired + clock_spread >= *due,
                "timer {id} applied at {fired}, due at {due} (clock spread {clock_spread} ms): it fired early"
            );
        }
    }
}
