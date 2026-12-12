//! How many pull slots a worker may run at once.
//!
//! Every pod gets a base limit, the smaller of `AGNT5_MAX_CONCURRENCY` and
//! `AGNT5_MAX_SLOTS`. It is low because a single-threaded language runtime
//! handed more CPU-bound runs than it can interleave makes every run slower,
//! with no more work done. Agent runs mostly wait on model calls and other
//! I/O, though, and spend little time on the event loop, so a worker can serve
//! many more of them at once.
//!
//! So a worker may grow past the base, toward `AGNT5_CONCURRENCY_CEILING`, but
//! only while its language binding reports that the event loop keeps up. It
//! grows a step at a time and drops straight back to the base when the loop
//! falls behind or goes quiet, then holds there for a few seconds. That is the
//! shape the oversubscription history asks for: a pod handed too much CPU-bound
//! work slows every run on it, so shedding load fast matters more than gaining
//! it fast.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::watch;

/// The most slots a worker runs, whatever is configured. The runtime clamps a
/// session's slot policy to the same number.
pub(crate) const MAX_SLOTS: usize = 100;

/// The default lag above which a worker stops growing past its base limit.
/// An event loop serving I/O-bound runs resumes callbacks within a few
/// milliseconds; 50 ms late means it is busy running code, and adding more
/// runs would slow all of them.
const DEFAULT_LAG_LIMIT_MS: u64 = 50;

/// A report older than this counts as falling behind: an event loop too busy
/// to run its probe is the case the brake is for. Bindings report several
/// times a second.
const STALE_AFTER_MS: u64 = 2_000;

/// Consecutive reports under the lag limit needed before each growth step, so
/// one quiet moment between bursts of work doesn't grow the worker.
const GOOD_REPORTS_PER_STEP: u32 = 3;

/// The least time between two growth steps. Each step adds runs to the event
/// loop; the next one waits until the loop has shown it copes with them.
const GROW_INTERVAL_MS: u64 = 1_000;

/// How long the limit stays at the base after the loop fell behind, before it
/// may grow again. Long enough for the runs that caused the lag to finish or
/// settle, so the limit does not flap between base and ceiling.
const HOLD_DOWN_MS: u64 = 5_000;

/// How often a grown worker checks that its binding still reports.
pub(crate) const STALE_CHECK_INTERVAL: Duration = Duration::from_millis(500);

/// Why the ceiling a worker grows to is what it is. The startup line prints
/// it, so an operator who set `AGNT5_CONCURRENCY_CEILING` can see why a worker
/// does not grow.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CeilingNote {
    /// The worker grows toward the ceiling while its event loop keeps up.
    Applied,
    /// `AGNT5_CONCURRENCY_CEILING` is not set.
    NotSet,
    /// The worker's code set `max_concurrency`, which stays a hard cap.
    ExplicitCap,
    /// The language binding took no lag reporter before the worker ran, so
    /// nothing could ever say the event loop keeps up.
    NoLagReporter,
    /// The ceiling, after its bounds, is no higher than the base.
    AtOrBelowBase,
}

/// The base and ceiling a worker's slots run between, with the raw settings
/// they came from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SlotBounds {
    pub(crate) base: usize,
    pub(crate) ceiling: usize,
    pub(crate) note: CeilingNote,
    /// Whether `AGNT5_CONCURRENCY_CEILING` asked for more than `MAX_SLOTS`.
    pub(crate) clamped: bool,
    pub(crate) raw_ceiling: Option<String>,
    pub(crate) raw_max_slots: Option<String>,
}

impl SlotBounds {
    /// Resolve the bounds from the worker's concurrency budget and its
    /// environment, read through `env` so tests need not touch the process
    /// environment.
    ///
    /// The base is `min(AGNT5_MAX_SLOTS, max_concurrency, 100)`, as before
    /// growth existed. The ceiling is
    /// `min(AGNT5_CONCURRENCY_CEILING, AGNT5_MAX_SLOTS, 100)`: the control
    /// plane sets `AGNT5_MAX_SLOTS` on every app worker from its tier, so it
    /// bounds growth rather than ruling it out. Only a `max_concurrency` the
    /// worker's code set pins the ceiling to the base.
    pub(crate) fn resolve(
        max_concurrency: usize,
        explicit_max_concurrency: bool,
        lag_reporter_taken: bool,
        env: impl Fn(&str) -> Option<String>,
    ) -> Self {
        let raw_ceiling = env("AGNT5_CONCURRENCY_CEILING");
        let raw_max_slots = env("AGNT5_MAX_SLOTS");
        let max_slots = parse_count(raw_max_slots.as_deref());
        let base = max_slots
            .unwrap_or(max_concurrency)
            .clamp(1, max_concurrency.max(1))
            .min(MAX_SLOTS);
        let requested = parse_count(raw_ceiling.as_deref());
        let clamped = requested.is_some_and(|ceiling| ceiling > MAX_SLOTS);
        let bounded = requested.map(|ceiling| {
            ceiling
                .min(max_slots.unwrap_or(MAX_SLOTS))
                .min(MAX_SLOTS)
                .max(1)
        });
        let note = if explicit_max_concurrency {
            CeilingNote::ExplicitCap
        } else if bounded.is_none() {
            CeilingNote::NotSet
        } else if !lag_reporter_taken {
            CeilingNote::NoLagReporter
        } else if bounded.is_some_and(|ceiling| ceiling <= base) {
            CeilingNote::AtOrBelowBase
        } else {
            CeilingNote::Applied
        };
        let ceiling = match (note, bounded) {
            (CeilingNote::Applied, Some(ceiling)) => ceiling,
            _ => base,
        };
        Self {
            base,
            ceiling,
            note,
            clamped,
            raw_ceiling,
            raw_max_slots,
        }
    }

    /// Whether the worker may run more slots than its base.
    pub(crate) fn grows(&self) -> bool {
        self.ceiling > self.base
    }

    /// The ceiling for the startup line: its value, the raw settings, and why
    /// it applies or not.
    pub(crate) fn describe(&self) -> String {
        let reason = match self.note {
            CeilingNote::Applied => "grows while the event loop keeps up".to_string(),
            CeilingNote::NotSet => "not set".to_string(),
            CeilingNote::ExplicitCap => {
                "not applied: max_concurrency set in code is a hard cap".to_string()
            }
            CeilingNote::NoLagReporter => {
                "not applied: the language binding does not report event-loop lag".to_string()
            }
            CeilingNote::AtOrBelowBase => {
                format!("not applied: at or below the base of {}", self.base)
            }
        };
        let clamped = if self.clamped {
            format!(", clamped to {MAX_SLOTS}")
        } else {
            String::new()
        };
        format!(
            "{} (AGNT5_CONCURRENCY_CEILING={}, AGNT5_MAX_SLOTS={}: {}{})",
            self.ceiling,
            self.raw_ceiling.as_deref().unwrap_or("unset"),
            self.raw_max_slots.as_deref().unwrap_or("unset"),
            reason,
            clamped
        )
    }
}

fn parse_count(raw: Option<&str>) -> Option<usize> {
    raw.and_then(|value| value.trim().parse::<usize>().ok())
}

/// The lag limit from `AGNT5_RUNTIME_LAG_LIMIT_MS`, or its default.
pub(crate) fn lag_limit_from(raw: Option<&str>) -> Duration {
    Duration::from_millis(
        raw.and_then(|value| value.trim().parse::<u64>().ok())
            .filter(|ms| *ms > 0)
            .unwrap_or(DEFAULT_LAG_LIMIT_MS),
    )
}

/// What the binding's recent reports say about the event loop. Exported as a
/// metric, so it stays a small fixed set.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LagState {
    NeverReported,
    Stale,
    Lagging,
    KeepingUp,
}

impl LagState {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            LagState::NeverReported => "never_reported",
            LagState::Stale => "stale",
            LagState::Lagging => "lagging",
            LagState::KeepingUp => "keeping_up",
        }
    }
}

#[derive(Debug)]
struct State {
    base: usize,
    ceiling: usize,
    step: usize,
    /// An exponentially weighted average of reported lag, in microseconds.
    average_micros: Option<u64>,
    last_report_ms: Option<u64>,
    good_reports: u32,
    hold_until_ms: u64,
    last_change_ms: Option<u64>,
    last_logged_ms: Option<u64>,
}

/// The slot limit a worker applies right now, moved by its binding's lag
/// reports. One per worker, shared by the binding's reporter, the slot
/// supervisor, every slot, and the capacity reporter.
#[derive(Debug)]
pub(crate) struct SlotLimit {
    started: Instant,
    lag_limit: Duration,
    reporter_taken: AtomicBool,
    state: Mutex<State>,
    /// The live limit. Slots watch it so the ones above a dropped limit stop
    /// claiming work at once instead of at the end of a 30-second poll.
    limit: watch::Sender<usize>,
    /// Reports since the worker started, for tests that wait on them.
    reports: AtomicUsize,
}

impl SlotLimit {
    pub(crate) fn new(lag_limit: Duration) -> Self {
        Self {
            started: Instant::now(),
            lag_limit,
            reporter_taken: AtomicBool::new(false),
            state: Mutex::new(State {
                base: 1,
                ceiling: 1,
                step: 1,
                average_micros: None,
                last_report_ms: None,
                good_reports: 0,
                hold_until_ms: 0,
                last_change_ms: None,
                last_logged_ms: None,
            }),
            limit: watch::Sender::new(1),
            reports: AtomicUsize::new(0),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn now_ms(&self) -> u64 {
        u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    pub(crate) fn lag_limit(&self) -> Duration {
        self.lag_limit
    }

    /// Hand the binding a reporter, and remember that it took one: only then
    /// does the worker register its ceiling with the runtime.
    pub(crate) fn reporter(self: &Arc<Self>) -> RuntimeLagReporter {
        self.reporter_taken.store(true, Ordering::Relaxed);
        RuntimeLagReporter {
            limit: self.clone(),
        }
    }

    pub(crate) fn reporter_taken(&self) -> bool {
        self.reporter_taken.load(Ordering::Relaxed)
    }

    /// Start a run of the slot supervisor between `base` and `ceiling`. The
    /// limit starts at the base; lag already reported still counts.
    pub(crate) fn configure(&self, base: usize, ceiling: usize) {
        let base = base.max(1);
        let mut state = self.lock();
        state.base = base;
        state.ceiling = ceiling.max(base);
        // A quarter of the base per step: a worker reaches four times its base
        // in about twelve steps, each one checked against the event loop.
        state.step = (base / 4).max(1);
        state.good_reports = 0;
        state.last_change_ms = None;
        self.limit.send_replace(base);
    }

    pub(crate) fn base(&self) -> usize {
        self.lock().base
    }

    /// The limit that applies now.
    pub(crate) fn current(&self) -> usize {
        *self.limit.borrow()
    }

    /// A receiver that wakes when the limit changes.
    pub(crate) fn subscribe(&self) -> watch::Receiver<usize> {
        self.limit.subscribe()
    }

    #[cfg(test)]
    pub(crate) fn reports(&self) -> usize {
        self.reports.load(Ordering::Relaxed)
    }

    /// Record one lag report and move the limit if it calls for it.
    pub(crate) fn report_at(&self, lag: Duration, now_ms: u64) {
        // One long pause, a GC or a large JSON parse, should move the average
        // by a bounded amount, not throw it far past the limit for many
        // reports after.
        let sample = micros(lag.min(self.lag_limit.saturating_mul(2)));
        let limit_micros = micros(self.lag_limit);
        let mut state = self.lock();
        let average = match state.average_micros {
            None => sample,
            // A quarter weight follows a loop that falls behind within about
            // three reports, without one slow callback undoing growth.
            Some(average) => average - average / 4 + sample / 4,
        };
        state.average_micros = Some(average);
        state.last_report_ms = Some(now_ms);
        self.reports.fetch_add(1, Ordering::Relaxed);
        let current = self.current();
        if average >= limit_micros {
            state.good_reports = 0;
            state.hold_until_ms = now_ms.saturating_add(HOLD_DOWN_MS);
            if current > state.base {
                let base = state.base;
                self.change(&mut state, base, "lagging", now_ms);
            }
            return;
        }
        state.good_reports = state.good_reports.saturating_add(1);
        let spaced = state
            .last_change_ms
            .is_none_or(|last| now_ms.saturating_sub(last) >= GROW_INTERVAL_MS);
        if current < state.ceiling
            && state.good_reports >= GOOD_REPORTS_PER_STEP
            && now_ms >= state.hold_until_ms
            && spaced
        {
            let next = current.saturating_add(state.step).min(state.ceiling);
            state.good_reports = 0;
            self.change(&mut state, next, "keeping_up", now_ms);
        }
    }

    /// Drop back to the base if the binding has gone quiet while grown.
    pub(crate) fn check_stale(&self) {
        self.check_stale_at(self.now_ms());
    }

    fn check_stale_at(&self, now_ms: u64) {
        let mut state = self.lock();
        if self.current() <= state.base {
            return;
        }
        let quiet = state
            .last_report_ms
            .is_none_or(|last| now_ms.saturating_sub(last) > STALE_AFTER_MS);
        if quiet {
            state.good_reports = 0;
            state.hold_until_ms = now_ms.saturating_add(HOLD_DOWN_MS);
            let base = state.base;
            self.change(&mut state, base, "stale", now_ms);
        }
    }

    /// The recent lag average and what it says, for metrics.
    pub(crate) fn lag_snapshot(&self) -> (Option<Duration>, LagState) {
        self.lag_snapshot_at(self.now_ms())
    }

    fn lag_snapshot_at(&self, now_ms: u64) -> (Option<Duration>, LagState) {
        let state = self.lock();
        let average = state.average_micros.map(Duration::from_micros);
        let lag_state = match (state.last_report_ms, average) {
            (None, _) | (_, None) => LagState::NeverReported,
            (Some(last), _) if now_ms.saturating_sub(last) > STALE_AFTER_MS => LagState::Stale,
            (_, Some(average)) if average >= self.lag_limit => LagState::Lagging,
            _ => LagState::KeepingUp,
        };
        (average, lag_state)
    }

    fn change(&self, state: &mut State, limit: usize, reason: &'static str, now_ms: u64) {
        let previous = self.limit.send_replace(limit);
        state.last_change_ms = Some(now_ms);
        let lag_ms = state.average_micros.unwrap_or(0) as f64 / 1_000.0;
        // Drops are at most one per hold-down: the limit must grow again
        // first, and growth waits out the hold. Growth steps can come each
        // second, so only the first in a hold-down window, and the one that
        // reaches the ceiling, log at info.
        let dropped = limit < previous;
        let loud = dropped
            || limit == state.ceiling
            || state
                .last_logged_ms
                .is_none_or(|last| now_ms.saturating_sub(last) >= HOLD_DOWN_MS);
        if loud {
            state.last_logged_ms = Some(now_ms);
            tracing::info!(
                previous,
                limit,
                lag_ms,
                reason,
                base = state.base,
                ceiling = state.ceiling,
                "Pull slot limit changed"
            );
        } else {
            tracing::debug!(
                previous,
                limit,
                lag_ms,
                reason,
                base = state.base,
                ceiling = state.ceiling,
                "Pull slot limit changed"
            );
        }
    }
}

fn micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}

/// A handle a language binding uses to report its event loop's lag. Take it
/// with `Worker::runtime_lag_reporter` before the worker runs; it is cheap to
/// clone and safe to use from any thread.
#[derive(Clone, Debug)]
pub struct RuntimeLagReporter {
    limit: Arc<SlotLimit>,
}

impl RuntimeLagReporter {
    /// Report how late the event loop ran a callback it had scheduled. Report
    /// several times a second: a worker grows past its base limit, a step at
    /// a time, only while recent reports stay under
    /// `AGNT5_RUNTIME_LAG_LIMIT_MS`, and treats a silence of two seconds as
    /// falling behind.
    pub fn report(&self, lag: Duration) {
        self.limit.report_at(lag, self.limit.now_ms());
    }
}

/// Retire one slot if the worker runs more than its limit allows. The limit
/// never drops below the base, so neither does this.
pub(crate) fn try_retire_above_limit(total_slots: &AtomicUsize, limit: usize) -> bool {
    total_slots
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
            (current > limit).then(|| current - 1)
        })
        .is_ok()
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::collections::HashMap;

    const LAG_LIMIT: Duration = Duration::from_millis(50);
    const LOW: Duration = Duration::from_millis(2);
    const HIGH: Duration = Duration::from_millis(500);

    fn env(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |name| map.get(name).cloned()
    }

    fn limit(base: usize, ceiling: usize) -> SlotLimit {
        let limit = SlotLimit::new(LAG_LIMIT);
        limit.configure(base, ceiling);
        limit
    }

    /// Feed low-lag reports, spaced past the growth interval, until the limit
    /// stops moving. Returns the time after the last report.
    pub(crate) fn grow_fully(limit: &SlotLimit, mut at: u64) -> u64 {
        loop {
            let before = limit.current();
            for _ in 0..GOOD_REPORTS_PER_STEP {
                limit.report_at(LOW, at);
                at += 1;
            }
            at += GROW_INTERVAL_MS;
            if limit.current() == before {
                return at;
            }
        }
    }

    /// Feed reports far over the lag limit until the limit drops.
    pub(crate) fn lag_until_dropped(limit: &SlotLimit, mut at: u64) -> u64 {
        for _ in 0..20 {
            limit.report_at(HIGH, at);
            at += 1;
            if limit.current() == limit.base() {
                break;
            }
        }
        at
    }

    #[test]
    fn the_base_is_max_slots_bounded_by_max_concurrency() {
        let bounds = SlotBounds::resolve(16, false, true, env(&[("AGNT5_MAX_SLOTS", "50")]));
        assert_eq!(bounds.base, 16);
        let bounds = SlotBounds::resolve(16, false, true, env(&[("AGNT5_MAX_SLOTS", "8")]));
        assert_eq!(bounds.base, 8);
        let bounds = SlotBounds::resolve(500, false, true, env(&[]));
        assert_eq!(bounds.base, MAX_SLOTS);
    }

    #[test]
    fn without_a_ceiling_the_limit_is_the_base() {
        let bounds = SlotBounds::resolve(16, false, true, env(&[]));
        assert_eq!((bounds.base, bounds.ceiling), (16, 16));
        assert_eq!(bounds.note, CeilingNote::NotSet);
        assert!(bounds
            .describe()
            .contains("AGNT5_CONCURRENCY_CEILING=unset"));
    }

    #[test]
    fn max_slots_above_the_base_bounds_the_ceiling_without_vetoing_it() {
        // The control plane sets AGNT5_MAX_SLOTS on every app worker from the
        // tier policy; growth must still apply up to it.
        let bounds = SlotBounds::resolve(
            16,
            false,
            true,
            env(&[
                ("AGNT5_MAX_SLOTS", "50"),
                ("AGNT5_CONCURRENCY_CEILING", "64"),
            ]),
        );
        assert_eq!((bounds.base, bounds.ceiling), (16, 50));
        assert_eq!(bounds.note, CeilingNote::Applied);
        let bounds = SlotBounds::resolve(
            16,
            false,
            true,
            env(&[
                ("AGNT5_MAX_SLOTS", "200"),
                ("AGNT5_CONCURRENCY_CEILING", "64"),
            ]),
        );
        assert_eq!((bounds.base, bounds.ceiling), (16, 64));
    }

    #[test]
    fn a_ceiling_at_or_below_the_base_changes_nothing() {
        for raw in ["8", "16"] {
            let bounds =
                SlotBounds::resolve(16, false, true, env(&[("AGNT5_CONCURRENCY_CEILING", raw)]));
            assert_eq!(bounds.ceiling, 16);
            assert_eq!(bounds.note, CeilingNote::AtOrBelowBase);
            assert!(bounds.describe().contains("at or below the base of 16"));
        }
    }

    #[test]
    fn the_ceiling_is_capped_at_the_most_slots_a_worker_runs() {
        let bounds = SlotBounds::resolve(
            16,
            false,
            true,
            env(&[("AGNT5_CONCURRENCY_CEILING", "500")]),
        );
        assert_eq!(bounds.ceiling, MAX_SLOTS);
        assert!(bounds.describe().contains("clamped to 100"));
        assert!(bounds.describe().contains("AGNT5_CONCURRENCY_CEILING=500"));
    }

    #[test]
    fn only_an_explicit_max_concurrency_pins_the_ceiling_to_the_base() {
        let vars = [("AGNT5_CONCURRENCY_CEILING", "64")];
        let explicit = SlotBounds::resolve(16, true, true, env(&vars));
        assert_eq!(explicit.ceiling, 16);
        assert_eq!(explicit.note, CeilingNote::ExplicitCap);
        assert!(explicit.describe().contains("hard cap"));
        assert_eq!(SlotBounds::resolve(16, false, true, env(&vars)).ceiling, 64);
    }

    #[test]
    fn a_binding_without_a_lag_reporter_keeps_the_base_as_its_ceiling() {
        let bounds = SlotBounds::resolve(
            16,
            false,
            false,
            env(&[("AGNT5_CONCURRENCY_CEILING", "64")]),
        );
        assert_eq!(bounds.ceiling, 16);
        assert_eq!(bounds.note, CeilingNote::NoLagReporter);
        assert!(bounds.describe().contains("does not report event-loop lag"));
    }

    #[test]
    fn a_runtime_that_never_reports_lag_stays_at_the_base() {
        let limit = limit(16, 64);
        limit.check_stale_at(10_000);
        assert_eq!(limit.current(), 16);
        assert_eq!(limit.lag_snapshot_at(10_000).1, LagState::NeverReported);
    }

    #[test]
    fn growth_takes_a_bounded_step_after_several_good_reports() {
        let limit = limit(16, 64);
        limit.report_at(LOW, 0);
        limit.report_at(LOW, 1);
        assert_eq!(limit.current(), 16, "two good reports are not enough");
        limit.report_at(LOW, 2);
        assert_eq!(limit.current(), 20, "a step is a quarter of the base");
        for at in 3..6 {
            limit.report_at(LOW, at);
        }
        assert_eq!(limit.current(), 20, "steps are at least a second apart");
        for at in 1_100..1_103 {
            limit.report_at(LOW, at);
        }
        assert_eq!(limit.current(), 24);
    }

    #[test]
    fn a_runtime_that_keeps_up_grows_to_the_ceiling_and_no_further() {
        let limit = limit(16, 64);
        grow_fully(&limit, 0);
        assert_eq!(limit.current(), 64);
        let last = limit.lock().last_report_ms.unwrap();
        assert_eq!(limit.lag_snapshot_at(last).1, LagState::KeepingUp);
    }

    #[test]
    fn a_small_base_still_grows_by_one() {
        let limit = limit(2, 4);
        grow_fully(&limit, 0);
        assert_eq!(limit.current(), 4);
    }

    #[test]
    fn falling_behind_drops_straight_to_the_base_and_holds_there() {
        let limit = limit(16, 64);
        let at = grow_fully(&limit, 0);
        let at = lag_until_dropped(&limit, at);
        assert_eq!(limit.current(), 16);
        assert_eq!(limit.lag_snapshot_at(at).1, LagState::Lagging);
        // Good reports right after the drop recover the average but not the
        // limit until the hold-down has passed.
        let mut t = at;
        for _ in 0..30 {
            limit.report_at(LOW, t);
            t += 100;
        }
        assert!(t < at + HOLD_DOWN_MS);
        assert_eq!(limit.current(), 16, "the hold-down keeps the base");
        for _ in 0..GOOD_REPORTS_PER_STEP {
            limit.report_at(LOW, t + HOLD_DOWN_MS);
        }
        assert_eq!(
            limit.current(),
            20,
            "then growth resumes one step at a time"
        );
    }

    #[test]
    fn one_long_pause_does_not_undo_growth() {
        let limit = limit(16, 64);
        let at = grow_fully(&limit, 0);
        // A 10-second pause counts as twice the lag limit, not as 10 seconds.
        limit.report_at(Duration::from_secs(10), at);
        assert_eq!(limit.current(), 64);
        limit.report_at(LOW, at + 1);
        limit.report_at(Duration::from_secs(10), at + 2);
        assert_eq!(limit.current(), 64);
    }

    #[test]
    fn a_runtime_that_stops_reporting_counts_as_falling_behind() {
        let limit = limit(16, 64);
        let at = grow_fully(&limit, 0);
        let last = limit.lock().last_report_ms.unwrap();
        limit.check_stale_at(last + STALE_AFTER_MS);
        assert_eq!(limit.current(), 64);
        limit.check_stale_at(last + STALE_AFTER_MS + 1);
        assert_eq!(limit.current(), 16);
        assert_eq!(
            limit.lag_snapshot_at(last + STALE_AFTER_MS + 1).1,
            LagState::Stale
        );
        // Reports resuming at once do not grow it before the hold-down ends.
        for t in at..at + 10 {
            limit.report_at(LOW, t);
        }
        assert_eq!(limit.current(), 16);
    }

    #[test]
    fn subscribers_see_every_drop() {
        let limit = limit(16, 64);
        let mut rx = limit.subscribe();
        let at = grow_fully(&limit, 0);
        assert!(rx.has_changed().unwrap());
        assert_eq!(*rx.borrow_and_update(), 64);
        lag_until_dropped(&limit, at);
        assert!(rx.has_changed().unwrap());
        assert_eq!(*rx.borrow_and_update(), 16);
    }

    #[test]
    fn configuring_again_restarts_at_the_base() {
        let limit = limit(16, 64);
        grow_fully(&limit, 0);
        limit.configure(16, 64);
        assert_eq!(limit.current(), 16);
    }

    #[test]
    fn taking_a_reporter_is_remembered() {
        let limit = Arc::new(SlotLimit::new(LAG_LIMIT));
        assert!(!limit.reporter_taken());
        let reporter = limit.reporter();
        assert!(limit.reporter_taken());
        reporter.report(LOW);
        assert_eq!(limit.reports(), 1);
    }

    #[test]
    fn slots_above_the_limit_retire_but_never_below_it() {
        let total = AtomicUsize::new(18);
        assert!(try_retire_above_limit(&total, 16));
        assert!(try_retire_above_limit(&total, 16));
        assert!(!try_retire_above_limit(&total, 16));
        assert_eq!(total.load(Ordering::Relaxed), 16);
    }

    #[test]
    fn the_lag_limit_defaults_to_fifty_milliseconds() {
        assert_eq!(lag_limit_from(None), Duration::from_millis(50));
        assert_eq!(
            lag_limit_from(Some("not a number")),
            Duration::from_millis(50)
        );
        assert_eq!(lag_limit_from(Some("0")), Duration::from_millis(50));
        assert_eq!(lag_limit_from(Some(" 120 ")), Duration::from_millis(120));
    }
}
