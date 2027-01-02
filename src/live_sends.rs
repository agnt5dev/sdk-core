//! The live-only events that steps went on without, still being sent.
use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::sync::watch;
use tokio::task::AbortHandle;
use tokio::time::Instant;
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
    runs: Arc<Mutex<HashMap<String, Vec<(Option<AbortHandle>, Over)>>>>,
}

/// One send while it goes on. Dropping it, also when the send panics or is
/// given up, lets the next one start.
struct Sending {
    all: LiveSends,
    run_id: String,
    over: Over,
    _ends: watch::Sender<()>,
}

impl Drop for Sending {
    fn drop(&mut self) {
        let mut runs = self.all.runs();
        if let Some(sends) = runs.get_mut(&self.run_id) {
            sends.retain(|(_, over)| !over.same_channel(&self.over));
            if sends.is_empty() {
                runs.remove(&self.run_id);
            }
        }
    }
}

/// One call with events of several runs, while it goes on.
pub(super) struct SharedSend {
    all: LiveSends,
    run_ids: Vec<String>,
    over: Over,
    _ends: watch::Sender<()>,
}

impl Drop for SharedSend {
    fn drop(&mut self) {
        let mut runs = self.all.runs();
        for run_id in &self.run_ids {
            if let Some(sends) = runs.get_mut(run_id) {
                sends.retain(|(_, over)| !over.same_channel(&self.over));
                if sends.is_empty() {
                    runs.remove(run_id);
                }
            }
        }
    }
}

impl LiveSends {
    fn runs(&self) -> MutexGuard<'_, HashMap<String, Vec<(Option<AbortHandle>, Over)>>> {
        self.runs
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Start `send`, of events of `run_id`, once the run's earlier sends are
    /// over, and wait for it until `until`. It goes on after that, also when
    /// the caller stops waiting.
    pub(super) async fn send(
        &self,
        run_id: String,
        until: Instant,
        send: impl Future<Output = ()> + Send + 'static,
    ) {
        let (ends, over) = watch::channel(());
        {
            let mut runs = self.runs();
            let sends = runs.entry(run_id.clone()).or_default();
            let earlier = sends.last().map(|(_, over)| over.clone());
            let sending = Sending {
                all: self.clone(),
                run_id,
                over: over.clone(),
                _ends: ends,
            };
            let task = tokio::spawn(async move {
                let _sending = sending;
                if let Some(earlier) = earlier {
                    is_over(earlier).await;
                }
                send.await;
            });
            sends.push((Some(task.abort_handle()), over.clone()));
        }
        let _ = tokio::time::timeout_at(until, is_over(over)).await;
    }

    /// Count as a send of each of `run_ids` until it is dropped. They have no
    /// other. It can't be given up for one of them, so it has to be short.
    pub(super) fn share(&self, run_ids: Vec<String>) -> SharedSend {
        let (ends, over) = watch::channel(());
        let mut runs = self.runs();
        for run_id in &run_ids {
            let sends = runs.entry(run_id.clone()).or_default();
            sends.push((None, over.clone()));
        }
        drop(runs);
        SharedSend {
            all: self.clone(),
            run_ids,
            over,
            _ends: ends,
        }
    }

    /// Whether the run has a send that isn't over.
    pub(super) fn is_sending(&self, run_id: &str) -> bool {
        self.runs().contains_key(run_id)
    }

    /// Wait up to `wait` for the run's sends, and give up those that aren't
    /// over by then: a live event must not turn up after what came later.
    pub(super) async fn settle(&self, run_id: &str, wait: Duration) {
        let until = Instant::now() + wait;
        loop {
            let last = self
                .runs()
                .get(run_id)
                .and_then(|sends| sends.last())
                .map(|(_, over)| over.clone());
            let Some(last) = last else {
                return;
            };
            // A shared call that went wrong is followed by the run's own send.
            if tokio::time::timeout_at(until, is_over(last)).await.is_err() {
                break;
            }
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
        for send in late.iter().filter_map(|(send, _)| send.as_ref()) {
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

    const MOMENT: Duration = Duration::from_millis(250);

    fn run() -> String {
        "run".to_string()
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
                Instant::now() + MOMENT,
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
    async fn what_follows_a_shared_call_is_waited_for_too() {
        let (live, taken) = (LiveSends::default(), Arc::default());
        let shared = live.share(vec![run(), "other".into()]);
        assert!(live.is_sending("run") && live.is_sending("other"));
        let started = Instant::now();
        let goes_wrong = async {
            tokio::time::sleep(MOMENT).await;
            let own = live.send(run(), started, sends_into(&taken, 1, MOMENT));
            futures::join!(own, async { drop(shared) });
            assert!(!live.is_sending("other"));
        };
        futures::join!(goes_wrong, live.settle("run", MOMENT * 10));
        assert_eq!(*taken.lock().unwrap(), [1]);
        assert_eq!(started.elapsed(), MOMENT * 2);
        assert!(live.runs().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn sends_that_are_late_are_given_up() {
        let (live, taken) = (LiveSends::default(), Arc::default());
        live.send(
            run(),
            Instant::now() + MOMENT,
            sends_into(&taken, 1, MOMENT * 3),
        )
        .await;
        live.send(
            run(),
            Instant::now() + MOMENT,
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
        live.send(run(), Instant::now() + MOMENT, async {
            panic!("transport")
        })
        .await;
        assert!(!live.is_sending("run"));
    }
}
