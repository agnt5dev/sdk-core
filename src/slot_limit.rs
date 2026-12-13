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
//! only while its language binding reports that the event loop keeps up and
//! the worker is using the slots it has. It grows a step at a time, never more
//! than one step ahead of its busy slots, and shrinks back when they fall well
//! below the limit, so an idle worker does not sit at its ceiling waiting for
//! a burst of CPU-heavy runs to claim all of it at once. When the loop falls
//! behind or goes quiet the limit drops straight to the base and holds there
//! for a few seconds. A pod handed too much CPU-bound work slows every run on
//! it, so shedding load fast matters more than gaining it fast.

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

/// Consecutive reports needed before each step up or down, so one quiet
/// moment between bursts of work doesn't move the limit. A step up counts only
/// reports under the lag limit taken while the worker fills its limit.
const GOOD_REPORTS_PER_STEP: u32 = 3;

/// The least time between two changes. Each step up adds runs to the event
/// loop; the next one waits until the loop has shown it copes with them.
const GROW_INTERVAL_MS: u64 = 1_000;

/// How long the limit stays at the base after the loop fell behind, before it
/// may grow again. Long enough for the runs that caused the lag to finish or
/// settle, so the limit does not flap between base and ceiling.
const HOLD_DOWN_MS: u64 = 5_000;

/// How often a grown worker checks that its binding still reports.
const STALE_CHECK_INTERVAL: Duration = Duration::from_millis(500);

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

/// What lowered a ceiling that applies below what
/// `AGNT5_CONCURRENCY_CEILING` asked for. The startup line names it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CeilingBound {
    /// `AGNT5_MAX_SLOTS`, which the control plane sets from the tier.
    MaxSlots(usize),
    /// `MAX_SLOTS`, the most slots any worker runs.
    MostSlots,
}

/// A worker's concurrency budget: `max_concurrency` from its code, else
/// `AGNT5_MAX_CONCURRENCY`, else 100.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ConcurrencyBudget {
    pub(crate) value: usize,
    /// Whether the worker's code set it. A budget set in code is a hard cap,
    /// so the worker never grows past it.
    pub(crate) explicit: bool,
}

/// The base and ceiling a worker's slots run between, with the raw settings
/// they came from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SlotBounds {
    pub(crate) base: usize,
    pub(crate) ceiling: usize,
    pub(crate) note: CeilingNote,
    /// What held a growing ceiling below the one asked for, if anything did.
    pub(crate) bound: Option<CeilingBound>,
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
        budget: ConcurrencyBudget,
        lag_reporter_taken: bool,
        env: impl Fn(&str) -> Option<String>,
    ) -> Self {
        let max_concurrency = budget.value;
        let raw_ceiling = env("AGNT5_CONCURRENCY_CEILING");
        let raw_max_slots = env("AGNT5_MAX_SLOTS");
        let max_slots = parse_count(raw_max_slots.as_deref());
        let base = max_slots
            .unwrap_or(max_concurrency)
            .clamp(1, max_concurrency.max(1))
            .min(MAX_SLOTS);
        let requested = parse_count(raw_ceiling.as_deref());
        let bounded = requested.map(|ceiling| {
            ceiling
                .min(max_slots.unwrap_or(MAX_SLOTS))
                .min(MAX_SLOTS)
                .max(1)
        });
        let note = if budget.explicit {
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
        // Only a ceiling that applies names what held it down: one that does
        // not apply already says why.
        let bound = match (note, requested) {
            (CeilingNote::Applied, Some(requested)) if requested > ceiling => {
                Some(match max_slots {
                    Some(max_slots) if max_slots == ceiling && max_slots < MAX_SLOTS => {
                        CeilingBound::MaxSlots(max_slots)
                    }
                    _ => CeilingBound::MostSlots,
                })
            }
            _ => None,
        };
        Self {
            base,
            ceiling,
            note,
            bound,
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
        let bound = match self.bound {
            Some(CeilingBound::MaxSlots(max_slots)) => {
                format!(", bounded by AGNT5_MAX_SLOTS={max_slots}")
            }
            Some(CeilingBound::MostSlots) => {
                format!(", clamped to {MAX_SLOTS}, the most slots a worker runs")
            }
            None => String::new(),
        };
        format!(
            "{} (AGNT5_CONCURRENCY_CEILING={}, AGNT5_MAX_SLOTS={}: {}{})",
            self.ceiling,
            self.raw_ceiling.as_deref().unwrap_or("unset"),
            self.raw_max_slots.as_deref().unwrap_or("unset"),
            reason,
            bound
        )
    }
}

// No trimming: 0.6.2 parsed AGNT5_MAX_SLOTS exactly like this, and a value it
// ignored must not start to count.
fn parse_count(raw: Option<&str>) -> Option<usize> {
    raw.and_then(|value| value.parse::<usize>().ok())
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
    pub(crate) const ALL: [LagState; 4] = [
        LagState::NeverReported,
        LagState::Stale,
        LagState::Lagging,
        LagState::KeepingUp,
    ];

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            LagState::NeverReported => "never_reported",
            LagState::Stale => "stale",
            LagState::Lagging => "lagging",
            LagState::KeepingUp => "keeping_up",
        }
    }
}

/// Why the limit moved. Exported as a metric label, so a small fixed set.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LimitReason {
    /// The loop keeps up and the worker uses its slots: one step up.
    KeepingUp,
    /// The worker's busy slots fell well below the limit: back toward them.
    Idle,
    /// The loop fell behind: straight to the base.
    Lagging,
    /// The binding stopped reporting: straight to the base.
    Stale,
    /// The worker reconnected and its slots started again from the base.
    Reconfigured,
}

impl LimitReason {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            LimitReason::KeepingUp => "keeping_up",
            LimitReason::Idle => "idle",
            LimitReason::Lagging => "lagging",
            LimitReason::Stale => "stale",
            LimitReason::Reconfigured => "reconfigured",
        }
    }
}

/// A limit change, logged and counted once the state lock is released.
#[derive(Debug)]
struct LimitChange {
    worker_id: String,
    previous: usize,
    limit: usize,
    reason: LimitReason,
    lag_ms: f64,
    busy: usize,
    base: usize,
    ceiling: usize,
}

impl LimitChange {
    fn publish(self) {
        let LimitChange {
            worker_id,
            previous,
            limit,
            reason,
            lag_ms,
            busy,
            base,
            ceiling,
        } = self;
        let reason_label = reason.as_str();
        match reason {
            // A drop means the event loop is in trouble, which an operator
            // should see under the default `agnt5=warn` filter. Drops come at
            // most once per hold-down: the limit has to grow again first, and
            // growth waits the hold out.
            LimitReason::Lagging | LimitReason::Stale => tracing::warn!(
                agnt5.worker.id = %worker_id,
                previous,
                limit,
                lag_ms,
                busy,
                base,
                ceiling,
                reason = reason_label,
                "Pull slot limit dropped to the base"
            ),
            // A reconnect is rare and throws growth away, so it is worth a
            // line where drops show.
            LimitReason::Reconfigured => tracing::warn!(
                agnt5.worker.id = %worker_id,
                previous,
                limit,
                base,
                ceiling,
                reason = reason_label,
                "Pull slot limit restarted at the base after a reconnect"
            ),
            // Steps up and down come up to once a second; the counter carries
            // them.
            LimitReason::KeepingUp | LimitReason::Idle => tracing::debug!(
                agnt5.worker.id = %worker_id,
                previous,
                limit,
                lag_ms,
                busy,
                base,
                ceiling,
                reason = reason_label,
                "Pull slot limit changed"
            ),
        }
        crate::telemetry::record_worker_slot_limit_change(&worker_id, reason_label);
    }
}

#[derive(Debug)]
struct State {
    base: usize,
    ceiling: usize,
    step: usize,
    /// Slots with a job claimed whose handler has not returned, kept by the
    /// slots. A slot waiting on the runtime to acknowledge a finished job
    /// leaves the event loop idle, so it does not count.
    busy: Arc<AtomicUsize>,
    /// An exponentially weighted average of reported lag, in microseconds.
    average_micros: Option<u64>,
    last_report_ms: Option<u64>,
    /// Reports in a row under the lag limit, all taken while the worker
    /// filled its limit and past any hold-down. A step up needs
    /// `GOOD_REPORTS_PER_STEP` of them.
    grow_reports: u32,
    /// Reports in a row with busy slots well below the limit.
    idle_reports: u32,
    /// Whether the last report found the worker filling its limit.
    at_limit: bool,
    hold_until_ms: u64,
    last_change_ms: Option<u64>,
    /// Whether `configure` has run, so a later run is a reconnect.
    configured: bool,
    worker_id: String,
}

/// The slot limit a worker applies right now, moved by its binding's lag
/// reports and its busy slots. One per worker, shared by the binding's
/// reporter, the slot supervisor, every slot, and the capacity reporter.
#[derive(Debug)]
pub(crate) struct SlotLimit {
    started: Instant,
    lag_limit: Duration,
    reporter_taken: AtomicBool,
    /// Whether the latest report was itself at or over the lag limit. The
    /// average takes a few reports to cross the limit; meanwhile slots above
    /// the base stop claiming work.
    last_sample_over: AtomicBool,
    state: Mutex<State>,
    /// The live limit. The supervisor watches it to open slots when it rises.
    limit: watch::Sender<usize>,
}

impl SlotLimit {
    pub(crate) fn new(lag_limit: Duration) -> Self {
        Self {
            started: Instant::now(),
            lag_limit,
            reporter_taken: AtomicBool::new(false),
            last_sample_over: AtomicBool::new(false),
            state: Mutex::new(State {
                base: 1,
                ceiling: 1,
                step: 1,
                busy: Arc::default(),
                average_micros: None,
                last_report_ms: None,
                grow_reports: 0,
                idle_reports: 0,
                at_limit: false,
                hold_until_ms: 0,
                last_change_ms: None,
                configured: false,
                worker_id: String::new(),
            }),
            limit: watch::Sender::new(1),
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

    /// Start a run of the slot supervisor between `base` and `ceiling`, with
    /// `busy` counting its slots that run a job. The limit starts at the base;
    /// lag already reported still counts. A reconnect runs this again, and a
    /// limit it moves is logged and counted like any other change.
    pub(crate) fn configure(&self, base: usize, ceiling: usize, busy: Arc<AtomicUsize>) {
        if let Some(change) = self.configure_change(base, ceiling, busy) {
            change.publish();
        }
    }

    fn configure_change(
        &self,
        base: usize,
        ceiling: usize,
        busy: Arc<AtomicUsize>,
    ) -> Option<LimitChange> {
        {
            let base = base.max(1);
            let mut state = self.lock();
            let reconnect = state.configured;
            state.configured = true;
            state.base = base;
            state.ceiling = ceiling.max(base);
            // A quarter of the base per step: a worker reaches four times its
            // base in about twelve steps, each one checked against the event
            // loop.
            state.step = (base / 4).max(1);
            state.busy = busy;
            // The next report counts as the first to see the load, so growth
            // starts from fresh reports; idle reports cannot move a limit at
            // the base, and the next change clears them.
            state.at_limit = false;
            let previous = self.current();
            let now_ms = self.now_ms();
            let change = self.change(&mut state, base, LimitReason::Reconfigured, now_ms);
            // A fresh run may grow at once: nothing it has run yet needs time
            // to show its load.
            state.last_change_ms = None;
            (reconnect && previous != base).then_some(change)
        }
    }

    /// Label this worker's limit changes with its id, once the connection has
    /// settled what it is.
    pub(crate) fn set_worker_id(&self, worker_id: &str) {
        self.lock().worker_id = worker_id.to_owned();
    }

    pub(crate) fn base(&self) -> usize {
        self.lock().base
    }

    pub(crate) fn ceiling(&self) -> usize {
        self.lock().ceiling
    }

    /// The limit that applies now.
    pub(crate) fn current(&self) -> usize {
        *self.limit.borrow()
    }

    /// How many slots may claim new work now: the limit, or the base while the
    /// latest report is over the lag limit. The average reacts over a few
    /// reports, and slots refilling a grown limit meanwhile would add load to
    /// a loop that already shows it is behind.
    pub(crate) fn claim_limit(&self) -> usize {
        if self.last_sample_over.load(Ordering::Relaxed) {
            self.base()
        } else {
            self.current()
        }
    }

    /// A receiver that wakes when the limit changes.
    pub(crate) fn subscribe(&self) -> watch::Receiver<usize> {
        self.limit.subscribe()
    }

    /// Record one lag report and move the limit if it calls for it.
    pub(crate) fn report_at(&self, lag: Duration, now_ms: u64) {
        let change = self.record(lag, now_ms);
        if let Some(change) = change {
            change.publish();
        }
    }

    fn record(&self, lag: Duration, now_ms: u64) -> Option<LimitChange> {
        let over = lag >= self.lag_limit;
        self.last_sample_over.store(over, Ordering::Relaxed);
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
        let current = self.current();
        if average >= limit_micros {
            state.grow_reports = 0;
            state.idle_reports = 0;
            state.hold_until_ms = now_ms.saturating_add(HOLD_DOWN_MS);
            if current > state.base {
                let base = state.base;
                return Some(self.change(&mut state, base, LimitReason::Lagging, now_ms));
            }
            return None;
        }
        let busy = state.busy.load(Ordering::Relaxed);
        let step = state.step;
        // A step up rests only on reports that show the loop copes with the
        // load the worker has now. A report from an idle worker says nothing
        // about a burst, so growth counts only while the worker fills its
        // limit, and starts counting afresh when it begins to: the report that
        // first sees the load measured the loop before it arrived. A report
        // over the lag limit, or one inside the hold-down, starts the count
        // again too.
        let at_limit = busy.saturating_add(step) > current;
        let began = at_limit && !state.at_limit;
        state.at_limit = at_limit;
        if !at_limit || began || over || now_ms < state.hold_until_ms {
            state.grow_reports = 0;
        } else {
            state.grow_reports = state.grow_reports.saturating_add(1);
        }
        // Busy slots well below the limit. The band between this and filling
        // the limit is at least two slots wide, so a small worker does not
        // flap as single jobs start and finish.
        let idle = busy.saturating_add(step.max(2).saturating_mul(2)) <= current;
        if idle {
            state.idle_reports = state.idle_reports.saturating_add(1);
        } else {
            state.idle_reports = 0;
        }
        let spaced = state
            .last_change_ms
            .is_none_or(|last| now_ms.saturating_sub(last) >= GROW_INTERVAL_MS);
        if !spaced {
            return None;
        }
        let (next, reason) = if state.grow_reports >= GOOD_REPORTS_PER_STEP {
            // One step up, and never more than one step ahead of the slots the
            // worker keeps busy, so a burst of CPU-heavy runs can't claim far
            // more than the loop has shown it copes with.
            let next = current
                .saturating_add(step)
                .min(busy.saturating_add(step))
                .min(state.ceiling);
            (next, LimitReason::KeepingUp)
        } else if state.idle_reports >= GOOD_REPORTS_PER_STEP {
            // Back to one step above the busy slots, never below the base.
            (busy.saturating_add(step).max(state.base), LimitReason::Idle)
        } else {
            return None;
        };
        // At the ceiling, or at the base, there is nowhere to go; a change
        // that moves nothing would still be logged, counted and restart the
        // spacing.
        let moves = match reason {
            LimitReason::KeepingUp => next > current,
            _ => next < current,
        };
        if !moves {
            return None;
        }
        state.grow_reports = 0;
        state.idle_reports = 0;
        Some(self.change(&mut state, next, reason, now_ms))
    }

    /// Drop back to the base if the binding has gone quiet while grown.
    pub(crate) fn check_stale(&self) {
        let change = self.stale_change(self.now_ms());
        if let Some(change) = change {
            change.publish();
        }
    }

    fn stale_change(&self, now_ms: u64) -> Option<LimitChange> {
        let mut state = self.lock();
        if self.current() <= state.base {
            return None;
        }
        let quiet = state
            .last_report_ms
            .is_none_or(|last| now_ms.saturating_sub(last) > STALE_AFTER_MS);
        if !quiet {
            return None;
        }
        state.grow_reports = 0;
        state.idle_reports = 0;
        state.hold_until_ms = now_ms.saturating_add(HOLD_DOWN_MS);
        let base = state.base;
        Some(self.change(&mut state, base, LimitReason::Stale, now_ms))
    }

    /// While the limit is above the base, drop it if the binding goes quiet:
    /// a binding too busy to report is the case the brake is for, and no
    /// report arrives to notice it. At the base there is nothing to drop, so
    /// the task sleeps until the limit grows.
    pub(crate) fn spawn_stale_watch(
        self: Arc<Self>,
        mut stop: watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut changes = self.subscribe();
            loop {
                if self.current() > self.base() {
                    tokio::select! {
                        _ = stop.wait_for(|stopping| *stopping) => return,
                        _ = tokio::time::sleep(STALE_CHECK_INTERVAL) => self.check_stale(),
                    }
                } else {
                    tokio::select! {
                        _ = stop.wait_for(|stopping| *stopping) => return,
                        changed = changes.changed() => {
                            if changed.is_err() {
                                return;
                            }
                        }
                    }
                }
            }
        })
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

    fn change(
        &self,
        state: &mut State,
        limit: usize,
        reason: LimitReason,
        now_ms: u64,
    ) -> LimitChange {
        let previous = self.limit.send_replace(limit);
        state.last_change_ms = Some(now_ms);
        LimitChange {
            worker_id: state.worker_id.clone(),
            previous,
            limit,
            reason,
            lag_ms: state.average_micros.unwrap_or(0) as f64 / 1_000.0,
            busy: state.busy.load(Ordering::Relaxed),
            base: state.base,
            ceiling: state.ceiling,
        }
    }
}

#[cfg(test)]
impl SlotLimit {
    /// Let the limit grow again at once, so a test on the real clock need not
    /// wait out the hold-down and spacing after a drop.
    pub(crate) fn forget_hold(&self) {
        let mut state = self.lock();
        state.hold_until_ms = 0;
        state.last_change_ms = None;
    }

    pub(crate) fn worker_id(&self) -> String {
        self.lock().worker_id.clone()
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

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::collections::HashMap;

    const LAG_LIMIT: Duration = Duration::from_millis(50);
    const LOW: Duration = Duration::from_millis(2);
    const HIGH: Duration = Duration::from_millis(500);

    fn budget(value: usize, explicit: bool) -> ConcurrencyBudget {
        ConcurrencyBudget { value, explicit }
    }

    fn env(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |name| map.get(name).cloned()
    }

    /// A limit between `base` and `ceiling`, and the busy count it reads.
    fn limit(base: usize, ceiling: usize) -> (SlotLimit, Arc<AtomicUsize>) {
        let limit = SlotLimit::new(LAG_LIMIT);
        let busy = Arc::new(AtomicUsize::new(0));
        limit.configure(base, ceiling, busy.clone());
        (limit, busy)
    }

    /// Three low-lag reports at `at` and just after it.
    pub(crate) fn good_reports(limit: &SlotLimit, at: u64) {
        for offset in 0..u64::from(GOOD_REPORTS_PER_STEP) {
            limit.report_at(LOW, at + offset);
        }
    }

    /// Enough low-lag reports at `at` and just after it for one step up, if
    /// the worker fills its limit: one that first sees the load, which does
    /// not count, and three that do.
    pub(crate) fn step_reports(limit: &SlotLimit, at: u64) {
        for offset in 0..=u64::from(GOOD_REPORTS_PER_STEP) {
            limit.report_at(LOW, at + offset);
        }
    }

    /// With every slot busy, feed low-lag reports spaced past the growth
    /// interval until the limit stops moving. Returns the time after the last
    /// report.
    pub(crate) fn grow_fully(limit: &SlotLimit, busy: &AtomicUsize, mut at: u64) -> u64 {
        loop {
            let before = limit.current();
            busy.store(before, Ordering::Relaxed);
            step_reports(limit, at);
            at += GROW_INTERVAL_MS + 10;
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
        let bounds =
            SlotBounds::resolve(budget(16, false), true, env(&[("AGNT5_MAX_SLOTS", "50")]));
        assert_eq!(bounds.base, 16);
        let bounds = SlotBounds::resolve(budget(16, false), true, env(&[("AGNT5_MAX_SLOTS", "8")]));
        assert_eq!(bounds.base, 8);
        let bounds = SlotBounds::resolve(budget(500, false), true, env(&[]));
        assert_eq!(bounds.base, MAX_SLOTS);
    }

    #[test]
    fn max_slots_is_parsed_as_strictly_as_before() {
        // 0.6.2 ignored a padded value; it must not start to count.
        let bounds =
            SlotBounds::resolve(budget(16, false), true, env(&[("AGNT5_MAX_SLOTS", " 8 ")]));
        assert_eq!(bounds.base, 16);
    }

    #[test]
    fn without_a_ceiling_the_limit_is_the_base() {
        let bounds = SlotBounds::resolve(budget(16, false), true, env(&[]));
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
            budget(16, false),
            true,
            env(&[
                ("AGNT5_MAX_SLOTS", "50"),
                ("AGNT5_CONCURRENCY_CEILING", "64"),
            ]),
        );
        assert_eq!((bounds.base, bounds.ceiling), (16, 50));
        assert_eq!(bounds.note, CeilingNote::Applied);
        let line = bounds.describe();
        assert!(line.contains("bounded by AGNT5_MAX_SLOTS=50"), "{line}");
        assert!(!line.contains("clamped"), "{line}");
        let bounds = SlotBounds::resolve(
            budget(16, false),
            true,
            env(&[
                ("AGNT5_MAX_SLOTS", "200"),
                ("AGNT5_CONCURRENCY_CEILING", "64"),
            ]),
        );
        assert_eq!((bounds.base, bounds.ceiling), (16, 64));
        assert_eq!(bounds.bound, None);
        assert!(!bounds.describe().contains("bounded by"));
    }

    #[test]
    fn a_ceiling_at_or_below_the_base_changes_nothing() {
        for raw in ["8", "16"] {
            let bounds = SlotBounds::resolve(
                budget(16, false),
                true,
                env(&[("AGNT5_CONCURRENCY_CEILING", raw)]),
            );
            assert_eq!(bounds.ceiling, 16);
            assert_eq!(bounds.note, CeilingNote::AtOrBelowBase);
            assert!(bounds.describe().contains("at or below the base of 16"));
        }
    }

    #[test]
    fn the_ceiling_is_capped_at_the_most_slots_a_worker_runs() {
        let bounds = SlotBounds::resolve(
            budget(16, false),
            true,
            env(&[("AGNT5_CONCURRENCY_CEILING", "500")]),
        );
        assert_eq!(bounds.ceiling, MAX_SLOTS);
        assert!(bounds.describe().contains("clamped to 100"));
        assert!(bounds.describe().contains("AGNT5_CONCURRENCY_CEILING=500"));
        // AGNT5_MAX_SLOTS lower than the ask, but not the 100 cap, is named.
        let bounds = SlotBounds::resolve(
            budget(16, false),
            true,
            env(&[
                ("AGNT5_CONCURRENCY_CEILING", "500"),
                ("AGNT5_MAX_SLOTS", "40"),
            ]),
        );
        assert_eq!(bounds.bound, Some(CeilingBound::MaxSlots(40)));
        assert!(!bounds.describe().contains("clamped"));
        // A ceiling that does not apply names no bound: its reason says why.
        let explicit = SlotBounds::resolve(
            budget(16, true),
            true,
            env(&[("AGNT5_CONCURRENCY_CEILING", "500")]),
        );
        assert_eq!(explicit.bound, None);
        assert!(!explicit.describe().contains("clamped"));
    }

    #[test]
    fn only_an_explicit_max_concurrency_pins_the_ceiling_to_the_base() {
        let vars = [("AGNT5_CONCURRENCY_CEILING", "64")];
        let explicit = SlotBounds::resolve(budget(16, true), true, env(&vars));
        assert_eq!(explicit.ceiling, 16);
        assert_eq!(explicit.note, CeilingNote::ExplicitCap);
        assert!(explicit.describe().contains("hard cap"));
        assert_eq!(
            SlotBounds::resolve(budget(16, false), true, env(&vars)).ceiling,
            64
        );
    }

    #[test]
    fn a_binding_without_a_lag_reporter_keeps_the_base_as_its_ceiling() {
        let bounds = SlotBounds::resolve(
            budget(16, false),
            false,
            env(&[("AGNT5_CONCURRENCY_CEILING", "64")]),
        );
        assert_eq!(bounds.ceiling, 16);
        assert_eq!(bounds.note, CeilingNote::NoLagReporter);
        assert!(bounds.describe().contains("does not report event-loop lag"));
    }

    #[test]
    fn a_runtime_that_never_reports_lag_stays_at_the_base() {
        let (limit, busy) = limit(16, 64);
        busy.store(16, Ordering::Relaxed);
        assert!(limit.stale_change(10_000).is_none());
        assert_eq!(limit.current(), 16);
        assert_eq!(limit.lag_snapshot_at(10_000).1, LagState::NeverReported);
    }

    #[test]
    fn an_idle_worker_does_not_grow_however_well_its_loop_keeps_up() {
        let (limit, busy) = limit(16, 64);
        busy.store(4, Ordering::Relaxed);
        for second in 0..30 {
            good_reports(&limit, second * 1_000);
        }
        assert_eq!(limit.current(), 16);
    }

    #[test]
    fn growth_takes_a_bounded_step_after_several_good_reports_under_load() {
        let (limit, busy) = limit(16, 64);
        busy.store(16, Ordering::Relaxed);
        limit.report_at(LOW, 0);
        limit.report_at(LOW, 1);
        limit.report_at(LOW, 2);
        assert_eq!(
            limit.current(),
            16,
            "the report that first sees the load does not count"
        );
        limit.report_at(LOW, 3);
        assert_eq!(limit.current(), 20, "a step is a quarter of the base");
        busy.store(20, Ordering::Relaxed);
        step_reports(&limit, 4);
        assert_eq!(limit.current(), 20, "steps are at least a second apart");
        step_reports(&limit, 1_100);
        assert_eq!(limit.current(), 24);
    }

    #[test]
    fn good_reports_from_an_idle_worker_do_not_count_toward_a_burst() {
        let (limit, busy) = limit(16, 64);
        for i in 0..40 {
            limit.report_at(LOW, i * 250);
        }
        assert_eq!(limit.current(), 16);
        // A burst fills the base. Its first report measured the loop before
        // the burst arrived; then three fresh reports must show it copes.
        busy.store(16, Ordering::Relaxed);
        limit.report_at(Duration::from_millis(45), 10_250);
        assert_eq!(limit.current(), 16);
        limit.report_at(LOW, 10_500);
        limit.report_at(LOW, 10_750);
        assert_eq!(limit.current(), 16);
        limit.report_at(LOW, 11_000);
        assert_eq!(limit.current(), 20);
    }

    #[test]
    fn samples_over_the_lag_limit_never_count_toward_growth() {
        {
            // Every sample between one and two times the limit, while the
            // worker fills each limit it gets: the average climbs slowly, but
            // the limit never steps.
            let (limit, busy) = limit(16, 64);
            for i in 0..8 {
                limit.report_at(LOW, i * 250);
            }
            let mut at = 2_000;
            for _ in 0..40 {
                busy.store(limit.current(), Ordering::Relaxed);
                limit.report_at(Duration::from_millis(60), at);
                assert_eq!(limit.current(), 16);
                at += 250;
            }
        }
        // One sample over the limit starts the count again.
        let (limit, busy) = limit(16, 64);
        busy.store(16, Ordering::Relaxed);
        limit.report_at(LOW, 0);
        limit.report_at(LOW, 1);
        limit.report_at(LOW, 2);
        limit.report_at(Duration::from_millis(60), 3);
        limit.report_at(LOW, 4);
        limit.report_at(LOW, 5);
        assert_eq!(limit.current(), 16);
        limit.report_at(LOW, 6);
        assert_eq!(limit.current(), 20);
    }

    #[test]
    fn the_limit_leads_busy_slots_by_at_most_one_step() {
        let (limit, busy) = limit(16, 64);
        busy.store(16, Ordering::Relaxed);
        step_reports(&limit, 0);
        assert_eq!(limit.current(), 20);
        // Demand stays at 16: the limit stays one step ahead of it.
        for second in 1..10 {
            step_reports(&limit, second * 1_100);
        }
        assert_eq!(limit.current(), 20);
        // Slightly more demand grows it only as far as one step past it.
        busy.store(18, Ordering::Relaxed);
        step_reports(&limit, 20_000);
        assert_eq!(limit.current(), 22);
    }

    #[test]
    fn a_runtime_that_keeps_up_under_full_load_grows_to_the_ceiling_and_no_further() {
        let (limit, busy) = limit(16, 64);
        let at = grow_fully(&limit, &busy, 0);
        assert_eq!(limit.current(), 64);
        let last = limit.lock().last_report_ms.unwrap();
        assert_eq!(limit.lag_snapshot_at(last).1, LagState::KeepingUp);
        // At the ceiling there is nowhere to go: no change is made, counted
        // or logged, however many good reports arrive.
        busy.store(64, Ordering::Relaxed);
        for i in 0..10 {
            assert!(limit.record(LOW, at + i * 1_100).is_none());
        }
    }

    #[test]
    fn a_small_base_still_grows_by_one() {
        let (limit, busy) = limit(2, 4);
        grow_fully(&limit, &busy, 0);
        assert_eq!(limit.current(), 4);
    }

    #[test]
    fn the_limit_comes_back_toward_busy_slots_when_they_fall_well_below_it() {
        let (limit, busy) = limit(16, 64);
        let at = grow_fully(&limit, &busy, 0);
        assert_eq!(limit.current(), 64);
        // Inside the band (within two steps): no change.
        busy.store(57, Ordering::Relaxed);
        good_reports(&limit, at);
        assert_eq!(limit.current(), 64);
        // Two steps below: back to one step above the busy slots.
        busy.store(56, Ordering::Relaxed);
        good_reports(&limit, at + 2_000);
        assert_eq!(limit.current(), 60);
        busy.store(30, Ordering::Relaxed);
        good_reports(&limit, at + 4_000);
        assert_eq!(limit.current(), 34);
        // An idle worker comes all the way back to its base, never below,
        // and at the base nothing more changes.
        busy.store(0, Ordering::Relaxed);
        good_reports(&limit, at + 6_000);
        assert_eq!(limit.current(), 16);
        for i in 0..10 {
            assert!(limit.record(LOW, at + 8_000 + i * 1_100).is_none());
        }
    }

    #[test]
    fn coming_back_waits_out_the_spacing_too() {
        let (limit, busy) = limit(16, 64);
        busy.store(16, Ordering::Relaxed);
        step_reports(&limit, 0);
        assert_eq!(limit.current(), 20);
        busy.store(0, Ordering::Relaxed);
        good_reports(&limit, 100);
        assert_eq!(limit.current(), 20, "a second has not passed");
        limit.report_at(LOW, 1_100);
        assert_eq!(limit.current(), 16);
    }

    #[test]
    fn a_small_worker_does_not_flap_as_single_jobs_start_and_finish() {
        let (limit, busy) = limit(2, 8);
        let mut at = 0;
        while limit.current() < 6 {
            busy.store(limit.current(), Ordering::Relaxed);
            step_reports(&limit, at);
            at += 1_100;
        }
        assert_eq!(limit.current(), 6);
        let mut rx = limit.subscribe();
        rx.borrow_and_update();
        for round in 0..20 {
            busy.store(if round % 2 == 0 { 4 } else { 5 }, Ordering::Relaxed);
            step_reports(&limit, at);
            at += 1_100;
        }
        assert!(!rx.has_changed().unwrap(), "the limit moved");
        assert_eq!(limit.current(), 6);
        // Four below the limit is out of the band.
        busy.store(2, Ordering::Relaxed);
        good_reports(&limit, at);
        assert_eq!(limit.current(), 3);
    }

    #[test]
    fn falling_behind_drops_straight_to_the_base_and_holds_there() {
        let (limit, busy) = limit(16, 64);
        let at = grow_fully(&limit, &busy, 0);
        let at = lag_until_dropped(&limit, at);
        assert_eq!(limit.current(), 16);
        assert_eq!(limit.lag_snapshot_at(at).1, LagState::Lagging);
        // Good reports right after the drop recover the average but not the
        // limit until the hold-down has passed.
        busy.store(16, Ordering::Relaxed);
        let mut t = at;
        for _ in 0..30 {
            limit.report_at(LOW, t);
            t += 100;
        }
        assert!(t < at + HOLD_DOWN_MS);
        assert_eq!(limit.current(), 16, "the hold-down keeps the base");
        // Reports inside the hold-down do not carry over: three after it.
        limit.report_at(LOW, at + HOLD_DOWN_MS);
        limit.report_at(LOW, at + HOLD_DOWN_MS + 1);
        assert_eq!(limit.current(), 16);
        limit.report_at(LOW, at + HOLD_DOWN_MS + 2);
        assert_eq!(
            limit.current(),
            20,
            "then growth resumes one step at a time"
        );
    }

    #[test]
    fn one_long_pause_does_not_undo_growth() {
        let (limit, busy) = limit(16, 64);
        let at = grow_fully(&limit, &busy, 0);
        // A 10-second pause counts as twice the lag limit, not as 10 seconds.
        limit.report_at(Duration::from_secs(10), at);
        assert_eq!(limit.current(), 64);
        limit.report_at(LOW, at + 1);
        limit.report_at(Duration::from_secs(10), at + 2);
        assert_eq!(limit.current(), 64);
    }

    #[test]
    fn slots_above_the_base_stop_claiming_while_the_latest_report_is_over() {
        let (limit, busy) = limit(16, 64);
        let at = grow_fully(&limit, &busy, 0);
        assert_eq!(limit.claim_limit(), 64);
        limit.report_at(Duration::from_millis(60), at);
        assert_eq!(limit.current(), 64, "the average is still under");
        assert_eq!(limit.claim_limit(), 16);
        limit.report_at(LOW, at + 1);
        assert_eq!(limit.claim_limit(), 64);
    }

    #[test]
    fn a_runtime_that_stops_reporting_counts_as_falling_behind() {
        let (limit, busy) = limit(16, 64);
        grow_fully(&limit, &busy, 0);
        let last = limit.lock().last_report_ms.unwrap();
        assert!(limit.stale_change(last + STALE_AFTER_MS).is_none());
        assert_eq!(limit.current(), 64);
        let dropped_at = last + STALE_AFTER_MS + 1;
        let change = limit.stale_change(dropped_at).unwrap();
        assert_eq!(change.reason, LimitReason::Stale);
        assert_eq!(limit.current(), 16);
        assert_eq!(limit.lag_snapshot_at(dropped_at).1, LagState::Stale);
        // Reports resuming past the spacing, with the runs claimed before the
        // drop still busy, do not grow it before the hold-down ends.
        step_reports(&limit, dropped_at + 1_100);
        step_reports(&limit, dropped_at + 3_000);
        assert_eq!(limit.current(), 16);
        step_reports(&limit, dropped_at + HOLD_DOWN_MS);
        assert_eq!(limit.current(), 20);
    }

    #[tokio::test]
    async fn the_stale_watch_catches_every_stall_not_just_the_first() {
        let (limit, busy) = limit(2, 3);
        let limit = Arc::new(limit);
        let (stop_tx, stop_rx) = watch::channel(false);
        let watch_task = limit.clone().spawn_stale_watch(stop_rx);
        let mut changes = limit.subscribe();
        for stall in 0..2 {
            // Grow on the real clock, then go quiet.
            busy.store(2, Ordering::Relaxed);
            for _ in 0..=GOOD_REPORTS_PER_STEP {
                limit.report_at(LOW, limit.now_ms());
            }
            assert_eq!(limit.current(), 3, "stall {stall}: did not grow");
            let dropped = tokio::time::timeout(
                Duration::from_millis(STALE_AFTER_MS + 1_500),
                changes.wait_for(|limit| *limit == 2),
            )
            .await;
            assert!(dropped.is_ok(), "stall {stall}: the watch missed it");
            limit.forget_hold();
        }
        stop_tx.send(true).unwrap();
        watch_task.await.unwrap();
    }

    #[test]
    fn changes_say_why_the_limit_moved() {
        let (limit, busy) = limit(16, 64);
        busy.store(16, Ordering::Relaxed);
        limit.report_at(LOW, 0);
        limit.report_at(LOW, 1);
        limit.report_at(LOW, 2);
        let grew = limit.record(LOW, 3).unwrap();
        assert_eq!(
            (grew.previous, grew.limit, grew.reason),
            (16, 20, LimitReason::KeepingUp)
        );
        busy.store(0, Ordering::Relaxed);
        limit.report_at(LOW, 2_000);
        limit.report_at(LOW, 2_001);
        let shrank = limit.record(LOW, 2_002).unwrap();
        assert_eq!((shrank.limit, shrank.reason), (16, LimitReason::Idle));
        busy.store(16, Ordering::Relaxed);
        step_reports(&limit, 4_000);
        assert_eq!(limit.current(), 20);
        let dropped = (0..10).find_map(|i| limit.record(HIGH, 4_100 + i)).unwrap();
        assert_eq!((dropped.limit, dropped.reason), (16, LimitReason::Lagging));
    }

    #[test]
    fn reasons_and_states_keep_their_metric_labels() {
        let reasons = [
            LimitReason::KeepingUp,
            LimitReason::Idle,
            LimitReason::Lagging,
            LimitReason::Stale,
            LimitReason::Reconfigured,
        ]
        .map(LimitReason::as_str);
        assert_eq!(
            reasons,
            ["keeping_up", "idle", "lagging", "stale", "reconfigured"]
        );
        assert_eq!(
            LagState::ALL.map(LagState::as_str),
            ["never_reported", "stale", "lagging", "keeping_up"]
        );
    }

    #[test]
    fn after_a_drop_growth_resumes_one_step_at_a_time_even_with_many_slots_busy() {
        let (limit, busy) = limit(16, 64);
        let at = grow_fully(&limit, &busy, 0);
        let at = lag_until_dropped(&limit, at);
        // The 64 runs claimed before the drop are still running.
        assert_eq!(busy.load(Ordering::Relaxed), 64);
        step_reports(&limit, at + HOLD_DOWN_MS);
        assert_eq!(limit.current(), 20);
    }

    #[derive(Clone, Default)]
    struct Captured(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for Captured {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// The console filter `init_telemetry` uses when neither RUST_LOG nor
    /// AGNT5_DEBUG is set.
    const DEFAULT_CONSOLE_FILTER: &str = "agnt5=warn,agnt5_sdk_python=warn,h2=error,hyper=error,tonic=error,tower=error,opentelemetry=warn,opentelemetry_sdk=warn,opentelemetry_otlp=warn";

    /// Runs only as the child of the test below. Alone in its process, no
    /// other test's subscriber can leave tracing's per-callsite cache saying
    /// the log is off.
    #[test]
    fn log_child_captures_limit_changes_under_the_default_filter() {
        if std::env::var_os("AGNT5_TEST_SLOT_LOG_CHILD").is_none() {
            return;
        }
        let captured = Captured::default();
        let writer = captured.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_env_filter(DEFAULT_CONSOLE_FILTER)
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            let (limit, busy) = limit(16, 64);
            limit.set_worker_id("worker-7");
            // Steps up, then a lagging drop.
            let at = grow_fully(&limit, &busy, 0);
            let at = lag_until_dropped(&limit, at) + HOLD_DOWN_MS;
            // A step up and an idle step back down.
            busy.store(16, Ordering::Relaxed);
            step_reports(&limit, at);
            busy.store(0, Ordering::Relaxed);
            good_reports(&limit, at + 1_100);
            assert_eq!(limit.current(), 16);
            // A stale drop.
            busy.store(16, Ordering::Relaxed);
            step_reports(&limit, at + 2_200);
            assert_eq!(limit.current(), 20);
            limit
                .stale_change(at + 2_200 + STALE_AFTER_MS + 10)
                .unwrap()
                .publish();
            // A reconnect that throws growth away.
            step_reports(&limit, at + 20_000);
            assert_eq!(limit.current(), 20);
            limit.configure(16, 64, busy);
        });
        let output = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
        assert!(
            output.contains("Pull slot limit dropped to the base"),
            "{output}"
        );
        for shown in [
            "reason=\"lagging\"",
            "reason=\"stale\"",
            "reason=\"reconfigured\"",
            "agnt5.worker.id=worker-7",
        ] {
            assert!(output.contains(shown), "{shown} missing:\n{output}");
        }
        for hidden in [
            "Pull slot limit changed",
            "reason=\"keeping_up\"",
            "reason=\"idle\"",
        ] {
            assert!(!output.contains(hidden), "{hidden} shown:\n{output}");
        }
    }

    #[test]
    fn drops_show_under_the_default_console_filter_and_steps_do_not() {
        // Workers log under that filter unless RUST_LOG says otherwise, so a
        // drop logged at info would never be seen.
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "slot_limit::tests::log_child_captures_limit_changes_under_the_default_filter",
            ])
            .env("AGNT5_TEST_SLOT_LOG_CHILD", "1")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "child failed or ran no test:\n{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[test]
    fn subscribers_see_every_change() {
        let (limit, busy) = limit(16, 64);
        let mut rx = limit.subscribe();
        let at = grow_fully(&limit, &busy, 0);
        assert!(rx.has_changed().unwrap());
        assert_eq!(*rx.borrow_and_update(), 64);
        lag_until_dropped(&limit, at);
        assert!(rx.has_changed().unwrap());
        assert_eq!(*rx.borrow_and_update(), 16);
    }

    #[test]
    fn configuring_again_restarts_at_the_base_and_grows_from_fresh_reports() {
        // The first run of a worker is no reconnect, and nothing changed.
        let fresh = SlotLimit::new(LAG_LIMIT);
        assert!(fresh.configure_change(16, 64, Arc::default()).is_none());
        // A reconnect at the base changes nothing either.
        assert!(fresh.configure_change(16, 64, Arc::default()).is_none());

        let (limit, busy) = limit(16, 64);
        let at = grow_fully(&limit, &busy, 0);
        let mut rx = limit.subscribe();
        let change = limit.configure_change(16, 64, busy.clone()).unwrap();
        assert_eq!(
            (change.previous, change.limit, change.reason),
            (64, 16, LimitReason::Reconfigured)
        );
        assert_eq!(limit.current(), 16);
        assert_eq!(*rx.borrow_and_update(), 16);
        // The 64 runs from before still run. Reports from before the
        // reconnect do not count; the first one after it sees the load, and
        // three more must follow.
        limit.report_at(LOW, at);
        limit.report_at(LOW, at + 1);
        limit.report_at(LOW, at + 2);
        assert_eq!(limit.current(), 16);
        // A fresh run need not wait out the spacing of the old one.
        limit.report_at(LOW, at + 3);
        assert_eq!(limit.current(), 20);
    }

    #[test]
    fn taking_a_reporter_is_remembered() {
        let limit = Arc::new(SlotLimit::new(LAG_LIMIT));
        assert!(!limit.reporter_taken());
        let reporter = limit.reporter();
        assert!(limit.reporter_taken());
        reporter.report(LOW);
        assert!(limit.lock().last_report_ms.is_some());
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
