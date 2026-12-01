//! Steers the harness has been asked to take in and has not yet reported on (spec SP1, SO3).
//!
//! A steer is recorded before the harness is called and leaves when its outcome row is applied:
//! a `UserMessage` carrying its input id, its echo or a failed row, in whatever turn and whenever
//! it arrives. The adapter writes that row whatever happens to the steer (spec SO1–SO2); the
//! server decides no outcome, so nothing else removes a steer. One whose row never comes, because
//! the adapter itself died, stays until the thread's runtime state is retired.

use giskard_core::ids::InputId;
use giskard_proto::PendingSteer;

#[derive(Default)]
pub(super) struct PendingSteerState {
    /// In the order they were recorded, which is the order the browser shows them in.
    steers: Vec<PendingSteer>,
}

impl PendingSteerState {
    pub(super) fn record(&mut self, steer: PendingSteer) {
        self.steers.push(steer);
    }

    /// The steer's outcome row was applied: it leaves.
    pub(super) fn remove(&mut self, input_id: InputId) -> Option<PendingSteer> {
        let index = self
            .steers
            .iter()
            .position(|steer| steer.input_id == input_id)?;
        Some(self.steers.remove(index))
    }

    pub(super) fn list(&self) -> Vec<PendingSteer> {
        self.steers.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use giskard_core::ids::TurnId;

    fn steer(text: &str) -> PendingSteer {
        PendingSteer {
            input_id: InputId::new(),
            turn_id: TurnId::new(),
            text: text.into(),
            request_id: format!("token {text}"),
        }
    }

    #[test]
    fn a_steer_is_listed_until_its_outcome_row() {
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
}
