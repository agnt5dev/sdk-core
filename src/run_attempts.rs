//! Which attempt of a run this worker may act for.
//!
//! When a lease expires while its attempt still runs here, the runtime hands
//! the run out again under a new lease, and this worker can get it. Two
//! attempts of one run then share the process, so what happens to one is kept
//! apart from the other by lease rather than by run ID.
//!
//! A lease argument may be empty when the caller only knows the run. It then
//! means the lease the run was last granted under.
use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::sync::oneshot;

#[derive(Clone, Default)]
pub(super) struct RunAttempts(Arc<Mutex<State>>);

#[derive(Default)]
struct State {
    next_dispatch: u64,
    runs: HashMap<String, Run>,
}

#[derive(Default)]
struct Run {
    /// The newest lease this worker was granted. Empty if none was named.
    lease: String,
    /// The newest lease was lost, or the run was cancelled. Kept after its
    /// dispatches end, so what the handler still sends is refused.
    revoked: bool,
    dispatches: Vec<Dispatch>,
}

struct Dispatch {
    id: u64,
    lease: String,
    stop: Option<oneshot::Sender<()>>,
}

impl Run {
    fn replaced(&self, lease: &str) -> bool {
        !lease.is_empty() && !self.lease.is_empty() && self.lease != lease
    }
}

/// A dispatch in flight. Dropping it forgets that dispatch and no other.
pub(super) struct DispatchGuard {
    attempts: RunAttempts,
    run_id: String,
    id: u64,
}

impl RunAttempts {
    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(|error| error.into_inner())
    }

    /// The runtime handed `run_id` out under `lease`. It does that only once
    /// the lease before is lost, so dispatches under another lease are stopped.
    pub(super) fn grant(&self, run_id: &str, lease: &str) {
        let mut state = self.state();
        let run = state.runs.entry(run_id.to_string()).or_default();
        run.lease = lease.to_string();
        run.revoked = false;
        for dispatch in &mut run.dispatches {
            if dispatch.lease != lease {
                if let Some(stop) = dispatch.stop.take() {
                    let _ = stop.send(());
                }
            }
        }
    }

    /// Register a dispatch. The receiver resolves when it has to stop.
    pub(super) fn enter(
        &self,
        run_id: &str,
        lease: &str,
    ) -> (DispatchGuard, oneshot::Receiver<()>) {
        let (stop, stopped) = oneshot::channel();
        let mut state = self.state();
        let id = state.next_dispatch;
        state.next_dispatch += 1;
        let run = state.runs.entry(run_id.to_string()).or_insert_with(|| Run {
            lease: lease.to_string(),
            ..Run::default()
        });
        run.dispatches.push(Dispatch {
            id,
            lease: lease.to_string(),
            stop: Some(stop),
        });
        let guard = DispatchGuard {
            attempts: self.clone(),
            run_id: run_id.to_string(),
            id,
        };
        (guard, stopped)
    }

    /// Whether the run was handed out again under a lease other than `lease`.
    pub(super) fn is_replaced(&self, run_id: &str, lease: &str) -> bool {
        self.state()
            .runs
            .get(run_id)
            .is_some_and(|run| run.replaced(lease))
    }

    /// Whether the attempt holding `lease` lost the run: its lease was
    /// revoked, or the run was handed out again.
    pub(super) fn is_revoked(&self, run_id: &str, lease: &str) -> bool {
        self.state()
            .runs
            .get(run_id)
            .is_some_and(|run| run.revoked || run.replaced(lease))
    }

    /// Record that `lease` is lost. False when the run has a newer attempt:
    /// that one keeps the run, and the one that lost it was already stopped.
    pub(super) fn revoke(&self, run_id: &str, lease: &str) -> bool {
        let mut state = self.state();
        let run = state.runs.entry(run_id.to_string()).or_default();
        if run.replaced(lease) {
            return false;
        }
        if !lease.is_empty() {
            run.lease = lease.to_string();
        }
        run.revoked = true;
        true
    }

    /// Stop every dispatch of the run. Returns whether there was one.
    pub(super) fn stop(&self, run_id: &str) -> bool {
        let mut state = self.state();
        let Some(run) = state.runs.get_mut(run_id) else {
            return false;
        };
        let mut stopped = false;
        for dispatch in &mut run.dispatches {
            if let Some(stop) = dispatch.stop.take() {
                stopped |= stop.send(()).is_ok();
            }
        }
        stopped
    }

    /// Forget a finished run, unless a dispatch of it is still here or what it
    /// sends has to be refused.
    pub(super) fn forget_finished(&self, run_id: &str) {
        let mut state = self.state();
        if state
            .runs
            .get(run_id)
            .is_some_and(|run| run.dispatches.is_empty() && !run.revoked)
        {
            state.runs.remove(run_id);
        }
    }

    pub(super) fn clear(&self) {
        self.state().runs.clear();
    }
}

impl Drop for DispatchGuard {
    fn drop(&mut self) {
        {
            let mut state = self.attempts.state();
            if let Some(run) = state.runs.get_mut(&self.run_id) {
                run.dispatches.retain(|dispatch| dispatch.id != self.id);
            }
        }
        self.attempts.forget_finished(&self.run_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_new_grant_stops_only_the_attempt_it_replaces() {
        let attempts = RunAttempts::default();
        attempts.grant("run", "lease-0");
        let (first, first_stopped) = attempts.enter("run", "lease-0");
        attempts.grant("run", "lease-1");
        let (second, mut second_stopped) = attempts.enter("run", "lease-1");

        first_stopped.await.unwrap();
        drop(first);
        assert!(second_stopped.try_recv().is_err());
        assert!(attempts.is_revoked("run", "lease-0"));
        assert!(!attempts.is_revoked("run", "lease-1"));

        assert!(attempts.stop("run"));
        second_stopped.await.unwrap();
        drop(second);
        assert!(attempts.state().runs.is_empty());
    }

    #[test]
    fn a_late_loss_of_the_old_lease_spares_the_new_one() {
        let attempts = RunAttempts::default();
        attempts.grant("run", "lease-1");
        assert!(!attempts.revoke("run", "lease-0"));
        assert!(!attempts.is_revoked("run", ""));
        assert!(attempts.revoke("run", "lease-1"));
        assert!(attempts.is_revoked("run", ""));
    }

    #[test]
    fn dispatches_under_one_lease_run_side_by_side() {
        let attempts = RunAttempts::default();
        attempts.grant("run", "lease");
        let (first, _) = attempts.enter("run", "lease");
        attempts.grant("run", "lease");
        let (second, mut second_stopped) = attempts.enter("run", "lease");
        drop(first);
        assert!(second_stopped.try_recv().is_err());
        assert!(!attempts.is_revoked("run", "lease"));
        drop(second);
    }

    #[test]
    fn a_lost_lease_stays_lost_after_its_dispatch_ends() {
        let attempts = RunAttempts::default();
        let (guard, _stopped) = attempts.enter("run", "lease");
        attempts.revoke("run", "lease");
        drop(guard);
        assert!(attempts.is_revoked("run", "lease"));
        attempts.grant("run", "lease-1");
        assert!(!attempts.is_revoked("run", "lease-1"));
    }
}
