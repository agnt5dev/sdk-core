//! The live-only events that steps went on without, still being sent.
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::sync::watch;
use tokio::task::AbortHandle;
use tracing::warn;

/// Ends when its send is over: taken, failed or given up.
type Over = watch::Receiver<()>;

async fn is_over(mut send: Over) {
    while send.changed().await.is_ok() {}
}

/// Sends of live-only events that go on by themselves. A run's sends go one
/// after the other. Whatever else the worker sends for the run calls
/// [`settle`](Self::settle) first, so it can't overtake them.
#[derive(Clone, Default)]
pub(super) struct LiveSends {
    runs: Arc<Mutex<HashMap<String, Vec<(AbortHandle, Over)>>>>,
    /// How many steps of a run wait for its barrier.
    waiting_steps: Arc<watch::Sender<HashMap<String, usize>>>,
}

/// One send while it goes on. Dropping it, also when the send panics or is
/// given up, lets the next one start.
struct Sending {
    all: LiveSends,
    runs: Vec<String>,
    over: Over,
    _ends: watch::Sender<()>,
}

impl Drop for Sending {
    fn drop(&mut self) {
        let mut runs = self.all.runs();
        for run_id in &self.runs {
            if let Some(sends) = runs.get_mut(run_id) {
                sends.retain(|(_, over)| !over.same_channel(&self.over));
                if sends.is_empty() {
                    runs.remove(run_id);
                }
            }
        }
    }
}

/// A step that waits for its run's barrier, until dropped.
pub(super) struct WaitingStep<'a> {
    live: &'a LiveSends,
    run_id: &'a str,
}

impl Drop for WaitingStep<'_> {
    fn drop(&mut self) {
        self.live.waiting_steps.send_modify(|steps| {
            if let Some(count) = steps.get_mut(self.run_id) {
                *count -= 1;
                if *count == 0 {
                    steps.remove(self.run_id);
                }
            }
        });
    }
}

impl LiveSends {
    fn runs(&self) -> MutexGuard<'_, HashMap<String, Vec<(AbortHandle, Over)>>> {
        self.runs
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Start `send`, of events of `run_ids`, once the earlier sends of those
    /// runs are over, and wait for it until `enough`. It goes on after that,
    /// also when the caller stops waiting.
    pub(super) async fn send(
        &self,
        run_ids: Vec<String>,
        enough: impl Future<Output = ()>,
        send: impl Future<Output = ()> + Send + 'static,
    ) {
        let (ends, over) = watch::channel(());
        {
            let mut runs = self.runs();
            let earlier: Vec<Over> = run_ids
                .iter()
                .filter_map(|run_id| runs.get(run_id)?.last())
                .map(|(_, over)| over.clone())
                .collect();
            let sending = Sending {
                all: self.clone(),
                runs: run_ids.clone(),
                over: over.clone(),
                _ends: ends,
            };
            let task = tokio::spawn(async move {
                let _sending = sending;
                for send in earlier {
                    is_over(send).await;
                }
                send.await;
            });
            for run_id in run_ids {
                runs.entry(run_id)
                    .or_default()
                    .push((task.abort_handle(), over.clone()));
            }
        }
        tokio::select! {
            _ = is_over(over) => {}
            _ = enough => {}
        }
    }

    /// Say that a step of the run waits for its barrier, so that whoever holds
    /// the barrier stops waiting for a live stream.
    pub(super) fn step_waits<'a>(&'a self, run_id: &'a str) -> WaitingStep<'a> {
        self.waiting_steps
            .send_modify(|steps| *steps.entry(run_id.to_string()).or_default() += 1);
        WaitingStep { live: self, run_id }
    }

    /// Wait until a step of one of `run_ids` waits.
    pub(super) async fn until_a_step_waits(&self, run_ids: &HashSet<String>) {
        let _ = self
            .waiting_steps
            .subscribe()
            .wait_for(|steps| steps.keys().any(|run_id| run_ids.contains(run_id)))
            .await;
    }

    /// Whether the run has a send that isn't over.
    pub(super) fn is_sending(&self, run_id: &str) -> bool {
        self.runs().contains_key(run_id)
    }

    /// Wait up to `wait` for the run's sends, and give up those that aren't
    /// over by then: a live event must not turn up after what came later.
    pub(super) async fn settle(&self, run_id: &str, wait: Duration) {
        let last = self
            .runs()
            .get(run_id)
            .and_then(|sends| sends.last())
            .map(|(_, over)| over.clone());
        let Some(last) = last else {
            return;
        };
        if tokio::time::timeout(wait, is_over(last)).await.is_ok() {
            return;
        }
        let late = self.runs().remove(run_id).unwrap_or_default();
        if late.is_empty() {
            return;
        }
        warn!(
            run_id,
            batches = late.len(),
            "the runtime didn't take a run's live events in time; they are dropped"
        );
        for (send, _) in &late {
            send.abort();
        }
        for (_, over) in late {
            is_over(over).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::Instant;

    const MOMENT: Duration = Duration::from_millis(250);

    fn run() -> Vec<String> {
        vec!["run".to_string()]
    }

    fn sends_into(
        taken: &Arc<Mutex<Vec<u32>>>,
        number: u32,
        after: Duration,
    ) -> impl Future<Output = ()> + Send + 'static {
        let taken = taken.clone();
        async move {
            tokio::time::sleep(after).await;
            taken.lock().unwrap().push(number);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_runs_sends_go_in_order_and_hold_their_senders_up_for_a_moment_each() {
        let (live, taken) = (LiveSends::default(), Arc::default());
        let started = Instant::now();
        for number in 1..=3 {
            live.send(
                run(),
                tokio::time::sleep(MOMENT),
                sends_into(&taken, number, MOMENT * 2),
            )
            .await;
            assert_eq!(started.elapsed(), MOMENT * number);
        }
        assert!(live.is_sending("run") && !live.is_sending("other"));
        live.settle("other", MOMENT).await;
        assert_eq!(started.elapsed(), MOMENT * 3, "another run doesn't wait");

        live.settle("run", Duration::from_secs(10)).await;
        assert_eq!(*taken.lock().unwrap(), [1, 2, 3]);
        assert_eq!(started.elapsed(), MOMENT * 6);
        assert!(live.runs().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn sends_that_are_late_are_given_up() {
        let (live, taken) = (LiveSends::default(), Arc::default());
        live.send(
            run(),
            tokio::time::sleep(MOMENT),
            sends_into(&taken, 1, MOMENT * 3),
        )
        .await;
        live.send(
            run(),
            tokio::time::sleep(MOMENT),
            sends_into(&taken, 2, MOMENT * 3),
        )
        .await;
        let started = Instant::now();
        live.settle("run", MOMENT * 2).await;
        assert_eq!(started.elapsed(), MOMENT * 2);
        assert!(!live.is_sending("run"));

        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(*taken.lock().unwrap(), [1], "the late one turned up");
    }

    #[tokio::test(start_paused = true)]
    async fn a_send_that_panics_is_over() {
        let live = LiveSends::default();
        live.send(run(), std::future::pending(), async { panic!("transport") })
            .await;
        assert!(!live.is_sending("run"));
    }

    #[tokio::test(start_paused = true)]
    async fn a_send_for_several_runs_lets_go_when_a_step_of_one_waits() {
        let (live, taken) = (LiveSends::default(), Arc::default());
        let batch: HashSet<_> = ["a", "b"].map(String::from).into();
        let other = live.step_waits("c");
        let started = Instant::now();
        let step = async {
            tokio::time::sleep(MOMENT).await;
            live.step_waits("b")
        };
        let (_, step) = tokio::join!(
            live.send(
                vec!["a".into()],
                live.until_a_step_waits(&batch),
                sends_into(&taken, 1, MOMENT * 4),
            ),
            step
        );
        assert_eq!(started.elapsed(), MOMENT);
        assert!(live.is_sending("a") && !live.is_sending("b"));
        drop((step, other));
        assert!(live.waiting_steps.borrow().is_empty());
        live.settle("a", MOMENT * 4).await;
        assert_eq!(*taken.lock().unwrap(), [1]);
    }
}
