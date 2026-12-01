//! Steers the harness has been asked to take in and has neither echoed nor refused (spec SP1–SP3).
//!
//! A steer is recorded before the harness is called and leaves when its fate is known: its
//! `UserMessage` echo is applied (it reached the agent), the harness refuses it (it will not), or,
//! having been accepted, a turn ends without its echo (the harness took it and then dropped it, as
//! Codex does with a steer still queued when its turn is interrupted). A steer whose reply is still
//! outstanding outlives the end of its turn: Claude Code runs a steer that missed its turn as the
//! next one, and answers only then.

use giskard_core::ids::{InputId, TurnId};
use giskard_proto::PendingSteer;

#[derive(Default)]
pub(super) struct PendingSteerState {
    /// In the order they were recorded, which is the order the browser shows them in.
    steers: Vec<PendingSteerEntry>,
}

struct PendingSteerEntry {
    steer: PendingSteer,
    /// The harness answered `Ok`: the steer is its now, and only an echo or the end of a turn
    /// settles it.
    accepted: bool,
}

impl PendingSteerState {
    pub(super) fn record(&mut self, steer: PendingSteer) {
        self.steers.push(PendingSteerEntry {
            steer,
            accepted: false,
        });
    }

    /// The harness accepted the steer: returns the turn it steers, or `None` when it already
    /// left, its echo having come first.
    pub(super) fn accept(&mut self, input_id: InputId) -> Option<TurnId> {
        let entry = self
            .steers
            .iter_mut()
            .find(|entry| entry.steer.input_id == input_id)?;
        entry.accepted = true;
        Some(entry.steer.turn_id)
    }

    /// The steer's echo was applied, or the harness refused it: it leaves.
    pub(super) fn remove(&mut self, input_id: InputId) -> Option<PendingSteer> {
        let index = self
            .steers
            .iter()
            .position(|entry| entry.steer.input_id == input_id)?;
        Some(self.steers.remove(index).steer)
    }

    /// A turn ended: every accepted steer still here was dropped without an echo. A steer still
    /// waiting for its reply stays.
    pub(super) fn sweep_accepted(&mut self) -> Vec<PendingSteer> {
        let (dropped, kept) = std::mem::take(&mut self.steers)
            .into_iter()
            .partition(|entry| entry.accepted);
        self.steers = kept;
        dropped
            .into_iter()
            .map(|entry: PendingSteerEntry| entry.steer)
            .collect()
    }

    pub(super) fn list(&self) -> Vec<PendingSteer> {
        self.steers
            .iter()
            .map(|entry| entry.steer.clone())
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn steer(text: &str) -> PendingSteer {
        PendingSteer {
            input_id: InputId::new(),
            turn_id: TurnId::new(),
            text: text.into(),
            request_id: format!("token {text}"),
        }
    }

    #[test]
    fn a_steer_is_listed_until_its_echo_or_refusal() {
        let mut state = PendingSteerState::default();
        let first = steer("first");
        let second = steer("second");
        state.record(first.clone());
        state.record(second.clone());
        assert_eq!(state.list(), vec![first.clone(), second.clone()]);

        assert_eq!(state.remove(first.input_id), Some(first.clone()));
        assert_eq!(state.list(), vec![second.clone()]);
        assert_eq!(state.remove(first.input_id), None, "a steer leaves once");
        assert_eq!(state.remove(second.input_id), Some(second));
        assert!(state.list().is_empty());
    }

    #[test]
    fn the_end_of_a_turn_drops_accepted_steers_and_keeps_unanswered_ones() {
        let mut state = PendingSteerState::default();
        let accepted = steer("accepted");
        let unanswered = steer("unanswered");
        state.record(accepted.clone());
        state.record(unanswered.clone());
        assert_eq!(state.accept(accepted.input_id), Some(accepted.turn_id));

        assert_eq!(state.sweep_accepted(), vec![accepted]);
        assert_eq!(state.list(), vec![unanswered]);
    }

    #[test]
    fn accepting_a_steer_already_echoed_changes_nothing() {
        let mut state = PendingSteerState::default();
        let echoed = steer("echoed");
        state.record(echoed.clone());
        state.remove(echoed.input_id);
        assert_eq!(state.accept(echoed.input_id), None);
        assert!(state.sweep_accepted().is_empty());
    }
}
