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
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::time::Instant;

#[derive(Clone, Default)]
pub(super) struct RunAttempts(Arc<Mutex<State>>);

/// The attempts of every worker in this process. A language SDK connects its
/// own engine client, which knows the run a call is for but not its worker.
static WORKERS: Mutex<Vec<Weak<Mutex<State>>>> = Mutex::new(Vec::new());
/// How soon a call that waits for the runtime notices that its run was lost.
const LOST_RUN_CHECK_EVERY: Duration = Duration::from_millis(100);
/// How long after its cancellation a run that ended here is remembered, for a
/// call of its handler that still waits. Longer than a call is sent again for.
const CANCELLED_RUN_KEPT_FOR: Duration = Duration::from_secs(60);

/// Returns once this process no longer holds `run_id`: its lease was lost, or
/// the run was cancelled. Never returns for a run no worker here was given.
pub(crate) async fn run_is_lost(run_id: &str) {
    let run_id = run_id.split(':').next().unwrap_or(run_id);
    loop {
        tokio::time::sleep(LOST_RUN_CHECK_EVERY).await;
        let workers: Vec<_> = {
            let workers = WORKERS.lock().unwrap_or_else(|error| error.into_inner());
            workers.iter().filter_map(Weak::upgrade).collect()
        };
        let mut lost = false;
        let mut held = false;
        for worker in workers {
            let state = worker.lock().unwrap_or_else(|error| error.into_inner());
            if let Some(run) = state.runs.get(run_id) {
                // A worker keeps the runs it lost, so another worker of this
                // process that got the run after it has the last word.
                let given_up = run.revoked || run.cancelled.is_some();
                lost |= given_up;
                held |= !given_up;
            }
        }
        if lost && !held {
            return;
        }
    }
}

#[derive(Default)]
struct State {
    next_dispatch: u64,
    runs: HashMap<String, Run>,
}

#[derive(Default)]
struct Run {
    /// The newest lease this worker was granted. Empty if none was named.
    lease: String,
    /// The newest lease was granted and its attempt has not finished. A push
    /// dispatch waits in a queue before it runs, and its result waits in
    /// another after, so having no dispatch in flight doesn't mean it is over.
    granted: bool,
    /// The newest lease was lost, or a poll said the run was cancelled. Kept
    /// after its dispatches end, so what the handler still sends is refused.
    revoked: bool,
    /// When the runtime cancelled the run. Apart from `revoked`, because a
    /// cancelled handler may still report how it ended.
    cancelled: Option<Instant>,
    dispatches: Vec<Dispatch>,
}

struct Dispatch {
    id: u64,
    lease: String,
    stop: Option<oneshot::Sender<()>>,
}

impl State {
    /// A lost lease is kept, because what its handler still sends has to be
    /// refused. A cancelled run is kept for a while, so that `run_is_lost` can
    /// tell it from one this worker never held.
    fn forget_if_over(&mut self, run_id: &str) {
        if self
            .runs
            .get(run_id)
            .is_some_and(|run| run.is_over() && !run.revoked && run.cancelled.is_none())
        {
            self.runs.remove(run_id);
        }
    }
}

impl Run {
    fn is_over(&self) -> bool {
        self.dispatches.is_empty() && !self.granted
    }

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
    /// The attempts of a worker, which [`run_is_lost`] then looks at too.
    pub(super) fn of_worker() -> Self {
        let attempts = Self::default();
        let mut workers = WORKERS.lock().unwrap_or_else(|error| error.into_inner());
        workers.retain(|worker| worker.strong_count() > 0);
        workers.push(Arc::downgrade(&attempts.0));
        attempts
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(|error| error.into_inner())
    }

    /// The runtime handed `run_id` out under `lease`. It does that only once
    /// the lease before is lost, so dispatches under another lease are stopped.
    pub(super) fn grant(&self, run_id: &str, lease: &str) {
        let mut state = self.state();
        let run = state.runs.entry(run_id.to_string()).or_default();
        run.lease = lease.to_string();
        run.granted = true;
        run.revoked = false;
        run.cancelled = None;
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
        // A dispatch without a lease was not granted, so it starts the run anew.
        if lease.is_empty() && run.is_over() {
            run.cancelled = None;
        }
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

    /// `grant`, for a caller that stays with the attempt until it is over, and
    /// so holds a guard for all of it.
    pub(super) fn hold(&self, run_id: &str, lease: &str) -> DispatchGuard {
        self.grant(run_id, lease);
        let (guard, _) = self.enter(run_id, lease);
        self.finish(run_id, lease);
        guard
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

    /// Record that the runtime cancelled the run, so a call that waits for the
    /// runtime stops. Does nothing for a run this worker doesn't hold.
    pub(super) fn cancel(&self, run_id: &str) {
        let mut state = self.state();
        state.runs.retain(|_, run| {
            !run.is_over()
                || run.revoked
                || run
                    .cancelled
                    .is_none_or(|at| at.elapsed() < CANCELLED_RUN_KEPT_FOR)
        });
        if let Some(run) = state.runs.get_mut(run_id) {
            run.cancelled = Some(Instant::now());
        }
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

    /// The attempt holding `lease` is over. Its run is forgotten once no
    /// dispatch of it is left here either.
    pub(super) fn finish(&self, run_id: &str, lease: &str) {
        let mut state = self.state();
        if let Some(run) = state.runs.get_mut(run_id) {
            if !run.replaced(lease) {
                run.granted = false;
            }
        }
        state.forget_if_over(run_id);
    }

    pub(super) fn clear(&self) {
        self.state().runs.clear();
    }
}

impl Drop for DispatchGuard {
    fn drop(&mut self) {
        let mut state = self.attempts.state();
        if let Some(run) = state.runs.get_mut(&self.run_id) {
            run.dispatches.retain(|dispatch| dispatch.id != self.id);
        }
        state.forget_if_over(&self.run_id);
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
        attempts.finish("run", "lease-1");
        assert!(attempts.state().runs.is_empty());
    }

    /// A push dispatch is granted before a pool worker takes it, and its result
    /// is sent after the worker is done with it. The old attempt can end, or
    /// lose its lease, in either gap.
    #[test]
    fn the_old_attempt_cannot_take_the_run_back_between_dispatches() {
        let attempts = RunAttempts::default();
        attempts.grant("run", "lease-0");
        let (first, _) = attempts.enter("run", "lease-0");
        attempts.grant("run", "lease-1");
        drop(first);
        attempts.finish("run", "lease-0");
        assert!(!attempts.revoke("run", "lease-0"));
        assert!(!attempts.is_revoked("run", "lease-1"));

        drop(attempts.enter("run", "lease-1"));
        assert!(!attempts.revoke("run", "lease-0"));
        assert!(!attempts.is_revoked("run", "lease-1"));

        attempts.finish("run", "lease-1");
        assert!(attempts.state().runs.is_empty());
    }

    #[test]
    fn a_held_attempt_is_over_when_its_guard_is_dropped() {
        let attempts = RunAttempts::default();
        let first = attempts.hold("run", "lease-0");
        let second = attempts.hold("run", "lease-1");
        drop(first);
        assert!(attempts.is_replaced("run", "lease-0"));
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

    async fn is_lost(run_id: &str) -> bool {
        tokio::time::timeout(LOST_RUN_CHECK_EVERY * 3, run_is_lost(run_id))
            .await
            .is_ok()
    }

    #[tokio::test(start_paused = true)]
    async fn a_cancelled_run_is_lost_also_after_its_dispatch_ends() {
        let attempts = RunAttempts::of_worker();
        attempts.cancel("never-held");
        assert!(!is_lost("never-held").await);

        attempts.grant("cancel-1", "lease-0");
        let (guard, _stopped) = attempts.enter("cancel-1", "lease-0");
        assert!(!is_lost("cancel-1").await);
        attempts.cancel("cancel-1");
        attempts.finish("cancel-1", "");
        assert!(is_lost("cancel-1").await);
        drop(guard);
        assert!(is_lost("cancel-1").await);
        // What the handler still sends isn't refused.
        assert!(!attempts.is_revoked("cancel-1", "lease-0"));

        attempts.grant("cancel-1", "lease-1");
        assert!(!is_lost("cancel-1").await);
    }

    #[tokio::test(start_paused = true)]
    async fn a_cancelled_run_dispatched_again_without_a_lease_is_held() {
        let attempts = RunAttempts::of_worker();
        let (first, _) = attempts.enter("cancel-2", "");
        attempts.cancel("cancel-2");
        attempts.finish("cancel-2", "");
        drop(first);
        assert!(is_lost("cancel-2").await);
        let (_second, _) = attempts.enter("cancel-2", "");
        assert!(!is_lost("cancel-2").await);
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_runs_are_forgotten_in_the_end() {
        let attempts = RunAttempts::default();
        for run_id in ["old", "running"] {
            attempts.grant(run_id, "lease");
            attempts.cancel(run_id);
        }
        attempts.finish("old", "");
        tokio::time::advance(CANCELLED_RUN_KEPT_FOR).await;
        attempts.cancel("another");
        let state = attempts.state();
        assert_eq!(state.runs.keys().collect::<Vec<_>>(), ["running"]);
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
