//! At most one `thread_catalog_changed` per `PUBLISH_GAP` from the monitor (plan §4.8).
//! Synchronous and clock-free like the scheduler: it is told the time.

use std::time::{Duration, Instant};

use giskard_core::ids::ProjectId;

/// The first change after a quiet gap goes out at once; later ones are collected and go out
/// together when the gap ends.
pub(crate) struct Throttle {
    gap: Duration,
    last_sent: Option<Instant>,
    /// When the oldest change not yet sent was noted.
    pending_since: Option<Instant>,
    /// The projects those changes were in, for the log.
    pending: Vec<ProjectId>,
}

impl Throttle {
    pub(crate) fn new(gap: Duration) -> Self {
        Self {
            gap,
            last_sent: None,
            pending_since: None,
            pending: Vec::new(),
        }
    }

    pub(crate) fn note(&mut self, projects: &[ProjectId], now: Instant) {
        if projects.is_empty() {
            return;
        }
        self.pending_since.get_or_insert(now);
        for project in projects {
            if !self.pending.contains(project) {
                self.pending.push(*project);
            }
        }
    }

    /// When the pending changes may go out, if there are any.
    pub(crate) fn due(&self) -> Option<Instant> {
        let since = self.pending_since?;
        Some(match self.last_sent {
            Some(sent) => since.max(sent + self.gap),
            None => since,
        })
    }

    /// The projects to announce now, if the pending changes are due.
    pub(crate) fn take(&mut self, now: Instant) -> Option<Vec<ProjectId>> {
        if self.due()? > now {
            return None;
        }
        self.last_sent = Some(now);
        self.pending_since = None;
        Some(std::mem::take(&mut self.pending))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_first_change_goes_out_at_once_and_a_burst_waits_for_the_gap() {
        let gap = Duration::from_secs(5);
        let mut throttle = Throttle::new(gap);
        let t0 = Instant::now();
        let [a, b] = std::array::from_fn(|_| ProjectId::new());
        assert_eq!(throttle.due(), None);
        assert_eq!(throttle.take(t0), None);
        throttle.note(&[], t0);
        assert_eq!(throttle.due(), None, "no change, nothing to send");

        throttle.note(&[a], t0);
        assert_eq!(throttle.take(t0), Some(vec![a]));

        let second = t0 + Duration::from_secs(1);
        throttle.note(&[b], second);
        throttle.note(&[a, b], second + Duration::from_secs(1));
        assert_eq!(throttle.due(), Some(t0 + gap));
        assert_eq!(throttle.take(t0 + gap - Duration::from_millis(1)), None);
        assert_eq!(throttle.take(t0 + gap), Some(vec![b, a]));
        assert_eq!(throttle.due(), None);

        // After a quiet gap, the next change goes out at once again.
        let quiet = t0 + gap * 3;
        throttle.note(&[a], quiet);
        assert_eq!(throttle.due(), Some(quiet));
        assert_eq!(throttle.take(quiet), Some(vec![a]));
    }
}
