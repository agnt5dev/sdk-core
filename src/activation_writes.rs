//! One write per ordinary step, batched across a worker's runs.
//!
//! When the runtime offers `activation_writes_v1` and a job's assignment says
//! its run has nothing recorded yet, a language SDK can run an ordinary step
//! (kind STEP, recovery policy `DURABLE_STEPS` or `IDEMPOTENT_RETRY`) without
//! `BeginActivation` and record it afterwards with one write: the step's
//! begin, the attempt it ran, when it started and its outcome. The runtime
//! writes the same `started` record and settlement the classic calls write.
//!
//! [`ActivationWriteQueue`] is the shared transport for those writes. Every
//! run of the worker submits to one queue. The queue sends what is waiting
//! in `WriteActivations` calls of at most 256 writes and 1 MiB, with each run
//! in at most one call at a time and at most eight calls in flight: a run's
//! writes keep their order, and a run whose partition owner is slow holds up
//! only the runs in its call. A write the runtime asks to retry goes again
//! with the same bytes until it settles, and a write whose caller stopped
//! waiting is dropped before it is sent.
//!
//! A write that hasn't settled says nothing about the step, so it never fails
//! the run. It goes again while the attempt holds the run: a binding calls
//! [`ActivationWriteQueue::stop_attempt`], or drops the submit, when the lease
//! is lost or the run is cancelled. After [`GIVE_UP_AFTER`] the queue gives the
//! attempt up by itself. Both answer `STALE_AUTHORITY`, on which a binding ends
//! the attempt without reporting a failure. The attempt is used up all the
//! same: its lease runs out, and the runtime hands the run out again if it has
//! an attempt left and fails it if it hasn't. The next attempt starts from the
//! recorded steps. A step whose write hadn't settled may be one of them, or may
//! run again.
//!
//! The events a run emitted before a step have to be recorded before it.
//! [`crate::worker::Worker::write_step`] sends them first, under the same rule
//! and inside the same time.
//!
//! When the runtime doesn't serve the RPC the queue answers
//! [`ActivationWriteReply::Unsupported`] for the rest of the worker session,
//! and the caller records the step with the classic calls instead.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use futures::future::BoxFuture;
use futures::stream::{FuturesUnordered, StreamExt};
use prost::Message;
use rand::Rng;
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;
use tracing::{info, warn};

use crate::client::EngineClient;
use crate::error::{ErrorCode, Result, SdkError};
use crate::pb::{
    ActivationWrite, ActivationWriteOutcome, ActivationWriteResult, BeginActivationOutcome,
    RunActivationWrites, WriteActivationsRequest, WriteActivationsResponse,
};

/// Set to `classic` to record every step with `BeginActivation` and the
/// settlement calls, and to stop advertising `activation_writes_v1`.
pub const ACTIVATION_WRITES_ENV: &str = "AGNT5_ACTIVATION_WRITES";
/// Assignment metadata the runtime sets when the run had no activation when
/// it was assigned.
pub const META_ACTIVATIONS_RECORDED: &str = "activations_recorded";
pub const ACTIVATIONS_RECORDED_NONE: &str = "none";

/// How long a step may take to be recorded, the run's events before it
/// included, before the queue gives its attempt up.
/// A lease the partition's owner can't renew runs out well before this. A
/// lease can also keep renewing while the writes never settle, and that
/// attempt would otherwise hold its slot for good. Longer than any leader
/// change should last, and the same as for delivering a run's result.
pub const GIVE_UP_AFTER: Duration = Duration::from_secs(300);

/// Whether `AGNT5_ACTIVATION_WRITES=classic` turned step writes off.
pub fn activation_writes_disabled() -> bool {
    classic_requested(std::env::var(ACTIVATION_WRITES_ENV).ok().as_deref())
}

fn classic_requested(value: Option<&str>) -> bool {
    value.is_some_and(|value| value.trim().eq_ignore_ascii_case("classic"))
}

/// Whether the assignment carries the runtime's "nothing recorded" mark.
pub fn assignment_has_nothing_recorded(metadata: &HashMap<String, String>) -> bool {
    metadata
        .get(META_ACTIVATIONS_RECORDED)
        .is_some_and(|value| value == ACTIVATIONS_RECORDED_NONE)
}

/// The run a write belongs to and the authority the worker holds for it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RunWriteScope {
    pub worker_session_id: String,
    pub project_id: String,
    pub run_id: String,
    pub run_authority: Vec<u8>,
    pub lease_authority: Vec<u8>,
}

/// What became of one write.
#[derive(Debug, Clone, PartialEq)]
pub enum ActivationWriteReply {
    /// The runtime's answer: `WRITTEN`, `REPLAYED`, `DECIDED` or `REFUSED`.
    /// A `DECIDED` result carries what `BeginActivation` would answer; read
    /// it with [`crate::runtime_adapter::activation_decision`].
    Result(Box<ActivationWriteResult>),
    /// The runtime doesn't take step writes: record the step with the
    /// classic calls.
    ///
    /// When `maybe_written` is false, nothing was written. When it is true,
    /// an earlier send of this write got `RETRY`, no answer or a timeout, so
    /// it may have landed. Either way the classic begin decides: the step's
    /// outcome may be reused only when the begin admits the attempt that ran
    /// or replays a recorded result. Any other attempt it admits runs the
    /// step again, as an ordinary retry.
    Unsupported {
        message: String,
        maybe_written: bool,
    },
}

/// Where the queue sends its calls. An [`EngineClient`] behind a Tokio
/// mutex is the real one.
#[async_trait]
pub trait ActivationWriteTransport: Send + Sync + 'static {
    async fn write_activations(
        &self,
        request: WriteActivationsRequest,
    ) -> std::result::Result<WriteActivationsResponse, tonic::Status>;
}

/// The real transport: one engine client the queue keeps across calls.
///
/// `EngineClient` reconnects its pool in place when a rotated certificate
/// retires the old one, so the queue holds the client itself, not a clone
/// per call, or every later call would reconnect again. The lock is held only
/// to take a connection from the pool, so several calls can be in flight.
/// Each call is one attempt: the queue does the retrying, so it knows which
/// writes an unanswered attempt may have written.
#[async_trait]
impl ActivationWriteTransport for tokio::sync::Mutex<EngineClient> {
    async fn write_activations(
        &self,
        request: WriteActivationsRequest,
    ) -> std::result::Result<WriteActivationsResponse, tonic::Status> {
        let caller = self.lock().await.write_activations_caller().await?;
        caller.call(request).await
    }
}

/// The real transport, connected by its first call. A runtime that can't be
/// reached then is an unanswered call like any other, and the write goes again.
struct LazyEngine {
    endpoint: String,
    client: tokio::sync::Mutex<Option<EngineClient>>,
}

#[async_trait]
impl ActivationWriteTransport for LazyEngine {
    async fn write_activations(
        &self,
        request: WriteActivationsRequest,
    ) -> std::result::Result<WriteActivationsResponse, tonic::Status> {
        let caller = {
            let mut client = self.client.lock().await;
            if client.is_none() {
                let connected = EngineClient::connect(&self.endpoint).await;
                *client =
                    Some(connected.map_err(|error| tonic::Status::unavailable(error.to_string()))?);
            }
            let client = client.as_mut().expect("connected above");
            client.write_activations_caller().await?
        };
        caller.call(request).await
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ActivationWriteQueueConfig {
    /// The most writes one call carries.
    pub(crate) max_writes_per_call: usize,
    /// The most encoded write bytes one call carries. A single write larger
    /// than this goes in a call of its own.
    pub(crate) max_bytes_per_call: usize,
    /// How long after it was submitted an unsettled write gives the attempt up.
    pub(crate) give_up_after: Duration,
    /// The most calls in flight at once. Each run is in at most one; a
    /// bound keeps writes batching under load instead of each going alone.
    pub(crate) max_calls_in_flight: usize,
    /// A resend waits this long for each send the write has had, up to
    /// `max_backoff`, times a random factor between 0.5 and 1.5.
    pub(crate) backoff_per_send: Duration,
    /// Short, so a run goes on soon after its partition is back.
    pub(crate) max_backoff: Duration,
    /// How long a call may go unanswered, the parts it was split into
    /// included, before its writes are treated as possibly written and sent
    /// again.
    pub(crate) call_timeout: Duration,
}

impl Default for ActivationWriteQueueConfig {
    fn default() -> Self {
        Self {
            max_writes_per_call: 256,
            max_bytes_per_call: 1 << 20,
            give_up_after: GIVE_UP_AFTER,
            max_calls_in_flight: 8,
            backoff_per_send: Duration::from_millis(100),
            max_backoff: Duration::from_millis(1_500),
            call_timeout: Duration::from_secs(30),
        }
    }
}

struct Submission {
    scope: RunWriteScope,
    write: ActivationWrite,
    sends: Arc<StdMutex<Sends>>,
    reply: oneshot::Sender<Result<ActivationWriteReply>>,
}

/// The sends of one write so far. Its caller keeps the time, and says with
/// these what may have become of the write when it is up.
#[derive(Debug, Default, Clone)]
struct Sends {
    /// Calls that are over.
    count: u32,
    /// It is in a call that isn't over.
    in_call: bool,
    /// A call may have written it: the runtime answered `RETRY`, or the call
    /// got no answer. Its caller is told so if it has to fall back to the
    /// classic calls.
    maybe_written: bool,
    /// Why the last send didn't settle it, for the error that gives it up.
    last_cause: String,
}

fn lock_sends(sends: &StdMutex<Sends>) -> std::sync::MutexGuard<'_, Sends> {
    sends
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// The worker sessions the runtime said don't take step writes, with what it
/// said. A session that registers again gets a new id, and with it a fresh
/// chance to use writes if the runtime offers them again.
type SessionsOff = Arc<StdMutex<HashMap<String, String>>>;

fn writes_off_for(off: &SessionsOff, session: &str) -> Option<String> {
    off.lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(session)
        .cloned()
}

/// The submits waiting for an answer, so an attempt that lost its run can stop
/// them wherever their writes are.
#[derive(Default)]
struct Waiters {
    next: AtomicU64,
    state: StdMutex<WaitersState>,
}

#[derive(Default)]
struct WaitersState {
    waiting: HashMap<u64, Waiter>,
    /// The attempts stopped last, oldest first. A binding can stop an attempt
    /// just before one of its writes gets here, and that write must not wait.
    stopped: VecDeque<(String, Vec<u8>)>,
}

/// Only a write already on its way when its attempt was stopped needs this, so
/// it has to outlast a moment and not the worker.
const STOPPED_ATTEMPTS_KEPT: usize = 1_024;

struct Waiter {
    run_id: String,
    lease_authority: Vec<u8>,
    stop: oneshot::Sender<()>,
}

/// Removes its waiter when the submit ends, however it ends.
struct Waiting<'a> {
    waiters: &'a Waiters,
    id: u64,
}

impl Waiters {
    fn lock(&self) -> std::sync::MutexGuard<'_, WaitersState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The receiver resolves when the attempt is stopped, at once if it
    /// already was.
    fn enter(&self, scope: &RunWriteScope) -> (Waiting<'_>, oneshot::Receiver<()>) {
        let (stop, stopped) = oneshot::channel();
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let mut state = self.lock();
        let over = state.stopped.iter().any(|(run_id, lease_authority)| {
            *run_id == scope.run_id && *lease_authority == scope.lease_authority
        });
        if over {
            let _ = stop.send(());
        } else {
            state.waiting.insert(
                id,
                Waiter {
                    run_id: scope.run_id.clone(),
                    lease_authority: scope.lease_authority.clone(),
                    stop,
                },
            );
        }
        (Waiting { waiters: self, id }, stopped)
    }

    fn stop(&self, run_id: &str, lease_authority: &[u8]) {
        let mut state = self.lock();
        let ids: Vec<u64> = state
            .waiting
            .iter()
            .filter(|(_, waiter)| {
                waiter.run_id == run_id && waiter.lease_authority == lease_authority
            })
            .map(|(id, _)| *id)
            .collect();
        for waiter in ids
            .into_iter()
            .filter_map(|id| state.waiting.remove(&id))
            .collect::<Vec<_>>()
        {
            let _ = waiter.stop.send(());
        }
        // Without a lease the attempt can't be told from the run's next one.
        let attempt = (run_id.to_string(), lease_authority.to_vec());
        if lease_authority.is_empty() || state.stopped.contains(&attempt) {
            return;
        }
        if state.stopped.len() >= STOPPED_ATTEMPTS_KEPT {
            state.stopped.pop_front();
        }
        state.stopped.push_back(attempt);
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.waiters.lock().waiting.remove(&self.id);
    }
}

/// The shared write queue. Cheap to clone; clones feed the same driver.
#[derive(Clone)]
pub struct ActivationWriteQueue {
    sender: mpsc::UnboundedSender<Submission>,
    off: SessionsOff,
    waiters: Arc<Waiters>,
    config: ActivationWriteQueueConfig,
    /// How many times the driver went round its loop, so a test can tell a
    /// driver that waits from one that spins.
    #[cfg(test)]
    turns: Arc<std::sync::atomic::AtomicUsize>,
}

impl ActivationWriteQueue {
    /// Start a queue whose driver runs on the current Tokio runtime.
    pub fn new(transport: Arc<dyn ActivationWriteTransport>) -> Self {
        Self::with_config(transport, ActivationWriteQueueConfig::default())
    }

    /// [`new`](Self::new) for the engine at `endpoint`, which the first write
    /// connects to. Connecting follows the write's rule, so a step finished
    /// while the runtime is away waits for it.
    pub fn for_engine(endpoint: impl Into<String>) -> Self {
        Self::new(Arc::new(LazyEngine {
            endpoint: endpoint.into(),
            client: Default::default(),
        }))
    }

    pub(crate) fn with_config(
        transport: Arc<dyn ActivationWriteTransport>,
        config: ActivationWriteQueueConfig,
    ) -> Self {
        let (sender, receiver) = mpsc::unbounded_channel();
        let off = SessionsOff::default();
        #[cfg(test)]
        let turns = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        tokio::spawn(
            Driver {
                transport,
                config: config.clone(),
                receiver: Some(receiver),
                off: off.clone(),
                runs: Vec::new(),
                calls: FuturesUnordered::new(),
                #[cfg(test)]
                turns: turns.clone(),
            }
            .run(),
        );
        Self {
            sender,
            off,
            waiters: Arc::default(),
            config,
            #[cfg(test)]
            turns,
        }
    }

    /// Whether the runtime said it doesn't take step writes from this worker
    /// session. Once it has, every write of the session answers
    /// `Unsupported` without a call.
    pub fn is_unsupported_for(&self, worker_session_id: &str) -> bool {
        writes_off_for(&self.off, worker_session_id).is_some()
    }

    /// Stop the writes of an attempt that no longer holds its run: its lease
    /// was lost, the run was cancelled, or the worker is shutting down. Their
    /// submits answer `STALE_AUTHORITY` at once and they don't go again, and so
    /// does one that gets here later. A write already in a call may still be
    /// recorded.
    ///
    /// A binding that can drop a waiting [`submit`](Self::submit) needn't call
    /// this.
    pub fn stop_attempt(&self, run_id: &str, lease_authority: &[u8]) {
        self.waiters.stop(run_id, lease_authority);
    }

    /// Queue one write and wait for its result. A run's writes are sent in
    /// the order they are submitted.
    ///
    /// A write that hasn't settled goes again for as long as the attempt holds
    /// the run, up to [`GIVE_UP_AFTER`] from this call. `STALE_AUTHORITY` means this attempt
    /// is over: end it without recording a failure.
    pub async fn submit(
        &self,
        scope: RunWriteScope,
        write: ActivationWrite,
    ) -> Result<ActivationWriteReply> {
        self.submit_after(scope, write, || async { Ok(()) }).await
    }

    /// [`submit`](Self::submit) after `flush` recorded what has to be in the
    /// run's journal before the step. A flush that failed for the moment is
    /// called again under the write's rule. Its time counts towards the write's,
    /// however many calls it took. Any other error of it is returned.
    pub(crate) async fn submit_after<Flush, Flushed>(
        &self,
        scope: RunWriteScope,
        write: ActivationWrite,
        flush: Flush,
    ) -> Result<ActivationWriteReply>
    where
        Flush: FnMut() -> Flushed,
        Flushed: Future<Output = Result<()>>,
    {
        if let Some(message) = writes_off_for(&self.off, &scope.worker_session_id) {
            return Ok(ActivationWriteReply::Unsupported {
                message,
                maybe_written: false,
            });
        }
        let run_id = scope.run_id.clone();
        let step = stable_key(&write).to_string();
        let attempt = write.attempt;
        let stopped_waiting = |maybe_written: bool| {
            attempt_over(
                format!(
                    "this worker no longer holds run `{run_id}`, so step `{step}` stopped \
                     waiting to be recorded; it may have been written: {}",
                    if maybe_written { "yes" } else { "no" },
                ),
                attempt,
            )
        };
        let (_waiting, mut stopped) = self.waiters.enter(&scope);
        let started = Instant::now();
        tokio::select! {
            biased;
            Ok(()) = &mut stopped => return Err(stopped_waiting(false)),
            flushed = flush_first(&self.config, started, &run_id, &step, attempt, flush) => flushed?,
        }
        let (reply, answer) = oneshot::channel();
        let sends = Arc::new(StdMutex::new(Sends::default()));
        // Not taken: nothing was sent. Taken and then dropped unanswered: the
        // driver stopped, possibly after a call carried the write.
        self.sender
            .send(Submission {
                scope,
                write,
                sends: sends.clone(),
                reply,
            })
            .map_err(|_| closed(&run_id, &step, attempt, false))?;
        // Returning drops `answer`, and the driver drops a write nobody waits
        // for instead of sending it again. A call that carries it goes on: it
        // has other runs' writes too, and may still record this one.
        tokio::select! {
            biased;
            answer = answer => answer.map_err(|_| closed(&run_id, &step, attempt, true))?,
            Ok(()) = stopped => Err(stopped_waiting(true)),
            _ = tokio::time::sleep_until(started + self.config.give_up_after) => {
                let sends = lock_sends(&sends).clone();
                Err(gave_up(&run_id, &step, attempt, &sends, self.config.give_up_after))
            }
        }
    }
}

/// Call `flush` until it succeeds, or the time of its write, which started at
/// `started`, is up.
async fn flush_first<Flush, Flushed>(
    config: &ActivationWriteQueueConfig,
    started: Instant,
    run_id: &str,
    step: &str,
    attempt: u32,
    mut flush: Flush,
) -> Result<()>
where
    Flush: FnMut() -> Flushed,
    Flushed: Future<Output = Result<()>>,
{
    let give_up_at = started + config.give_up_after;
    let mut calls = 0;
    let mut last_cause = "no answer".to_string();
    loop {
        match tokio::time::timeout_at(give_up_at, flush()).await {
            Ok(Ok(())) => return Ok(()),
            Ok(Err(error)) if crate::worker::journal_append_error_is_retryable(&error) => {
                last_cause = error.to_string();
            }
            Ok(Err(error)) => return Err(error),
            Err(_) => {}
        }
        calls += 1;
        let again_at = Instant::now() + resend_wait(config, calls);
        if again_at >= give_up_at {
            warn!(
                run_id,
                stable_key = step,
                calls,
                last_cause,
                "the events before a step were never recorded; this attempt ends without reporting a failure"
            );
            return Err(attempt_over(
                format!(
                    "the events run `{run_id}` emitted before step `{step}` could not be \
                     recorded within {} s (last cause: {last_cause}), so this attempt ends; \
                     the step may have been written: no",
                    config.give_up_after.as_secs(),
                ),
                attempt,
            ));
        }
        tokio::time::sleep_until(again_at).await;
    }
}

/// The attempt can't go on, and that says nothing about the run:
/// `STALE_AUTHORITY` is what every binding already ends an attempt on without
/// reporting a failure.
fn attempt_over(message: String, attempt: u32) -> SdkError {
    SdkError::Activation {
        message,
        code: ErrorCode::StaleAuthority,
        activation_id: None,
        attempt: Some(attempt).filter(|attempt| *attempt > 0),
    }
}

/// A write that didn't settle in time: it may or may not have been written.
fn gave_up(run_id: &str, step: &str, attempt: u32, sends: &Sends, after: Duration) -> SdkError {
    let count = sends.count + u32::from(sends.in_call);
    let last_cause = match sends.last_cause.as_str() {
        "" if sends.in_call => "no answer yet",
        "" => "none",
        cause => cause,
    };
    let maybe_written = if sends.maybe_written || sends.in_call {
        "yes"
    } else {
        "no"
    };
    warn!(
        run_id,
        stable_key = step,
        sends = count,
        last_cause,
        maybe_written,
        "a step write never settled; this attempt ends without reporting a failure"
    );
    attempt_over(
        format!(
            "WriteActivations did not settle step `{step}` of run `{run_id}` within {} s and \
             {count} sends (last cause: {last_cause}), so this attempt ends; \
             it may have been written: {maybe_written}",
            after.as_secs(),
        ),
        attempt,
    )
}

/// The queue's driver stopped before it settled a write, as when the worker
/// shuts down.
fn closed(run_id: &str, stable_key: &str, attempt: u32, maybe_written: bool) -> SdkError {
    attempt_over(
        format!(
            "the activation write queue stopped before it settled step `{stable_key}` of run \
             `{run_id}`; it may have been written: {}",
            if maybe_written { "yes" } else { "no" },
        ),
        attempt,
    )
}

struct Pending {
    write: ActivationWrite,
    reply: oneshot::Sender<Result<ActivationWriteReply>>,
    sends: Arc<StdMutex<Sends>>,
}

impl Pending {
    fn may_have_been_written(&self, cause: String) {
        let mut sends = lock_sends(&self.sends);
        sends.maybe_written = true;
        sends.last_cause = cause;
    }

    fn unsupported(self, message: &str) {
        let maybe_written = lock_sends(&self.sends).maybe_written;
        let _ = self.reply.send(Ok(ActivationWriteReply::Unsupported {
            message: message.to_string(),
            maybe_written,
        }));
    }
}

struct RunQueue {
    scope: RunWriteScope,
    writes: VecDeque<Pending>,
    /// A run whose write the runtime asked to resend waits until then.
    not_before: Option<Instant>,
    /// Some of the run's writes are in a call. The rest wait for its answer,
    /// so the run's writes reach the runtime in order.
    in_flight: bool,
}

impl RunQueue {
    fn ready(&self, now: Instant) -> bool {
        !self.in_flight && !self.writes.is_empty() && self.not_before.is_none_or(|at| at <= now)
    }
}

/// What one call said about one write.
#[derive(Debug, Clone)]
enum Answer {
    /// The runtime's result for the write.
    Result(Box<ActivationWriteResult>),
    /// No answer: a transport failure, a timeout, or a result missing from
    /// the response. The write may have been written.
    Lost(String),
    /// The runtime doesn't serve the RPC. Nothing was written.
    Unimplemented(String),
    /// The runtime refused the call.
    Failed(tonic::Status),
    /// Not sent: a call split in two ran out of time, or found an earlier
    /// write of the run unsettled, so the run's later writes wait, as
    /// `NOT_ATTEMPTED` ones do.
    NotSent,
}

/// One run's writes in one call.
struct CallRun {
    scope: RunWriteScope,
    writes: Vec<Pending>,
}

type CallDone = (Vec<CallRun>, Vec<Vec<Answer>>);

struct Driver {
    transport: Arc<dyn ActivationWriteTransport>,
    config: ActivationWriteQueueConfig,
    /// `None` once every queue handle is gone.
    receiver: Option<mpsc::UnboundedReceiver<Submission>>,
    off: SessionsOff,
    /// Runs with writes waiting or in a call, in the order they first had one.
    runs: Vec<RunQueue>,
    calls: FuturesUnordered<BoxFuture<'static, CallDone>>,
    #[cfg(test)]
    turns: Arc<std::sync::atomic::AtomicUsize>,
}

async fn next_submission(
    receiver: &mut Option<mpsc::UnboundedReceiver<Submission>>,
) -> Option<Submission> {
    match receiver {
        Some(receiver) => receiver.recv().await,
        None => std::future::pending().await,
    }
}

async fn sleep_until(at: Option<Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

impl Driver {
    async fn run(mut self) {
        loop {
            #[cfg(test)]
            self.turns
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            // Everything that arrived while earlier calls were in flight goes
            // in the next ones.
            if let Some(receiver) = self.receiver.as_mut() {
                let mut arrived = Vec::new();
                while let Ok(submission) = receiver.try_recv() {
                    arrived.push(submission);
                }
                for submission in arrived {
                    self.accept(submission);
                }
            }
            self.start_calls(Instant::now());
            if self.receiver.is_none() && self.calls.is_empty() && self.runs.is_empty() {
                return;
            }
            // With every call slot taken, a run whose wait is over still can't
            // go: the next finished call wakes the driver. Waking for the
            // wait would find it over again at once and spin.
            let wake = if self.calls.len() >= self.config.max_calls_in_flight.max(1) {
                None
            } else {
                self.runs
                    .iter()
                    .filter(|run| !run.in_flight && !run.writes.is_empty())
                    .filter_map(|run| run.not_before)
                    .min()
            };
            tokio::select! {
                submission = next_submission(&mut self.receiver) => match submission {
                    Some(submission) => self.accept(submission),
                    None => self.receiver = None,
                },
                Some(done) = self.calls.next(), if !self.calls.is_empty() => self.finish(done),
                _ = sleep_until(wake) => {}
            }
        }
    }

    fn accept(&mut self, submission: Submission) {
        if let Some(message) = writes_off_for(&self.off, &submission.scope.worker_session_id) {
            let _ = submission.reply.send(Ok(ActivationWriteReply::Unsupported {
                message,
                maybe_written: false,
            }));
            return;
        }
        let pending = Pending {
            write: submission.write,
            reply: submission.reply,
            sends: submission.sends,
        };
        match self
            .runs
            .iter_mut()
            .find(|run| run.scope == submission.scope)
        {
            Some(run) => run.writes.push_back(pending),
            None => self.runs.push(RunQueue {
                scope: submission.scope,
                writes: VecDeque::from([pending]),
                not_before: None,
                in_flight: false,
            }),
        }
    }

    /// Start a call for every group of ready runs. One call names one worker
    /// session, so a call takes the session of the oldest ready run and that
    /// session's ready runs after it, up to the call's write and byte limits.
    fn start_calls(&mut self, now: Instant) {
        let max_writes = self.config.max_writes_per_call.max(1);
        let max_bytes = self.config.max_bytes_per_call.max(1);
        self.drop_abandoned();
        while self.calls.len() < self.config.max_calls_in_flight.max(1) {
            let Some(first) = self.runs.iter().position(|run| run.ready(now)) else {
                return;
            };
            let session = self.runs[first].scope.worker_session_id.clone();
            let mut count = 0usize;
            let mut bytes = 0usize;
            let mut call: Vec<CallRun> = Vec::new();
            for run in self.runs.iter_mut().skip(first) {
                if !run.ready(now) || run.scope.worker_session_id != session {
                    continue;
                }
                let mut writes = Vec::new();
                while let Some(next) = run.writes.front() {
                    let size = next.write.encoded_len();
                    // The first write of a call always goes, so a write over
                    // the byte limit is sent alone.
                    if count >= max_writes || (count > 0 && bytes + size > max_bytes) {
                        break;
                    }
                    count += 1;
                    bytes += size;
                    lock_sends(&next.sends).in_call = true;
                    writes.extend(run.writes.pop_front());
                }
                if writes.is_empty() {
                    break;
                }
                run.in_flight = true;
                run.not_before = None;
                call.push(CallRun {
                    scope: run.scope.clone(),
                    writes,
                });
            }
            self.calls.push(Box::pin(perform_call(
                self.transport.clone(),
                self.config.call_timeout,
                session,
                call,
            )));
        }
    }

    /// Drop the waiting writes whose caller stopped waiting, such as a step
    /// whose invocation was cancelled: nobody would act on their answer.
    fn drop_abandoned(&mut self) {
        for run in &mut self.runs {
            if !run.in_flight {
                run.writes.retain(|pending| !pending.reply.is_closed());
            }
        }
        self.runs
            .retain(|run| run.in_flight || !run.writes.is_empty());
    }

    fn finish(&mut self, (runs, answers): CallDone) {
        for (run, answers) in runs.into_iter().zip(answers) {
            let mut again = VecDeque::new();
            for (pending, answer) in run.writes.into_iter().zip(answers) {
                {
                    let mut sends = lock_sends(&pending.sends);
                    sends.in_call = false;
                    sends.count += u32::from(!matches!(answer, Answer::NotSent));
                }
                match answer {
                    Answer::Result(result) => {
                        match ActivationWriteOutcome::try_from(result.outcome) {
                            Ok(
                                ActivationWriteOutcome::Written
                                | ActivationWriteOutcome::Replayed
                                | ActivationWriteOutcome::Refused,
                            ) => {
                                let _ =
                                    pending.reply.send(Ok(ActivationWriteReply::Result(result)));
                            }
                            Ok(ActivationWriteOutcome::Decided) => {
                                info!(
                                    run_id = %run.scope.run_id,
                                    stable_key = stable_key(&pending.write),
                                    attempt = pending.write.attempt,
                                    decision = result
                                        .decision
                                        .as_ref()
                                        .and_then(|decision| {
                                            BeginActivationOutcome::try_from(decision.outcome).ok()
                                        })
                                        .map(|outcome| outcome.as_str_name())
                                        .unwrap_or("UNSPECIFIED"),
                                    "a step write found the step already recorded; the step goes back to the classic calls"
                                );
                                let _ =
                                    pending.reply.send(Ok(ActivationWriteReply::Result(result)));
                            }
                            Ok(ActivationWriteOutcome::Unsupported) => {
                                self.turn_off(&run.scope, "UNSUPPORTED", &result.message);
                                pending.unsupported(&result.message);
                            }
                            // NOT_ATTEMPTED: nothing was tried, so nothing written.
                            Ok(ActivationWriteOutcome::NotAttempted) => again.push_back(pending),
                            // RETRY and anything this SDK doesn't know yet: the
                            // write goes again, unchanged and in order, and may
                            // already be written.
                            _ => {
                                pending.may_have_been_written(format!("RETRY: {}", result.message));
                                again.push_back(pending);
                            }
                        }
                    }
                    Answer::Lost(cause) => {
                        pending.may_have_been_written(cause);
                        again.push_back(pending);
                    }
                    Answer::NotSent => again.push_back(pending),
                    Answer::Unimplemented(message) => {
                        self.turn_off(&run.scope, "UNIMPLEMENTED", &message);
                        pending.unsupported(&message);
                    }
                    Answer::Failed(status) => {
                        let _ = pending.reply.send(Err(
                            crate::runtime_adapter::activation_status_error(
                                "WriteActivations",
                                status,
                            ),
                        ));
                    }
                }
            }
            self.requeue(run.scope, again);
        }
        self.runs
            .retain(|run| run.in_flight || !run.writes.is_empty());
    }

    /// Put a run's unsettled writes back at the head of its queue, ahead of
    /// anything it submitted since, to go again after a backoff.
    fn requeue(&mut self, scope: RunWriteScope, again: VecDeque<Pending>) {
        let Some(index) = self.runs.iter().position(|run| run.scope == scope) else {
            // Every run in a call stays in `runs` until the call is done.
            for pending in again {
                pending.unsupported("the activation write queue lost track of the run");
            }
            return;
        };
        let off = writes_off_for(&self.off, &scope.worker_session_id);
        let run = &mut self.runs[index];
        run.in_flight = false;
        if let Some(message) = off {
            for pending in again.into_iter().chain(run.writes.drain(..)) {
                pending.unsupported(&message);
            }
            return;
        }
        let sent = again
            .iter()
            .map(|pending| lock_sends(&pending.sends).count)
            .max();
        let Some(sent) = sent else {
            return;
        };
        run.not_before = Some(Instant::now() + resend_wait(&self.config, sent));
        for pending in again.into_iter().rev() {
            run.writes.push_front(pending);
        }
    }

    /// The runtime doesn't take step writes from this run's session: take no
    /// more from it, and send the session's waiting writes to the classic
    /// calls. Writes of the session still in a call follow when it ends.
    fn turn_off(&mut self, scope: &RunWriteScope, trigger: &str, message: &str) {
        let newly = self
            .off
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(scope.worker_session_id.clone(), message.to_string())
            .is_none();
        if newly {
            warn!(
                trigger,
                runtime_message = message,
                worker_session_id = %scope.worker_session_id,
                run_id = %scope.run_id,
                "the runtime does not take step writes; this worker session records steps with BeginActivation and CompleteActivation"
            );
        }
        for run in &mut self.runs {
            if run.in_flight || run.scope.worker_session_id != scope.worker_session_id {
                continue;
            }
            for pending in run.writes.drain(..) {
                pending.unsupported(message);
            }
        }
        // Runs left with nothing to send would keep the driver alive after
        // every queue handle is gone.
        self.runs
            .retain(|run| run.in_flight || !run.writes.is_empty());
    }
}

/// How long a run waits before its unsettled writes go again: the wait per
/// send, times the sends so far, up to the longest wait, times a random factor
/// between 0.5 and 1.5, so runs that failed together don't come back together.
fn resend_wait(config: &ActivationWriteQueueConfig, sent: u32) -> Duration {
    config
        .backoff_per_send
        .saturating_mul(sent.max(1))
        .min(config.max_backoff)
        .mul_f64(rand::rng().random_range(0.5..=1.5))
}

fn stable_key(write: &ActivationWrite) -> &str {
    write
        .begin
        .as_ref()
        .map(|begin| begin.stable_key.as_str())
        .unwrap_or_default()
}

async fn perform_call(
    transport: Arc<dyn ActivationWriteTransport>,
    timeout: Duration,
    session: String,
    runs: Vec<CallRun>,
) -> CallDone {
    let writes = runs
        .iter()
        .map(|run| {
            (
                run.scope.clone(),
                run.writes
                    .iter()
                    .map(|pending| pending.write.clone())
                    .collect(),
            )
        })
        .collect();
    let until = Instant::now() + timeout;
    let answers = call_answers(transport, until, session, writes).await;
    (runs, answers)
}

/// Send one call and say what became of each write, run by run.
///
/// A call of more than one write that the runtime or the transport finds
/// too large (`OUT_OF_RANGE` or `RESOURCE_EXHAUSTED`) wrote nothing: it is
/// split in half and the halves go one after the other, so a run cut in two
/// still reaches the runtime in order. The parts share the call's time, so a
/// run in the last one doesn't wait out every part before it. Those left when
/// it is up go in the next call.
fn call_answers(
    transport: Arc<dyn ActivationWriteTransport>,
    until: Instant,
    session: String,
    runs: Vec<(RunWriteScope, Vec<ActivationWrite>)>,
) -> BoxFuture<'static, Vec<Vec<Answer>>> {
    Box::pin(async move {
        if Instant::now() >= until {
            return runs
                .iter()
                .map(|(_, writes)| vec![Answer::NotSent; writes.len()])
                .collect();
        }
        let total: usize = runs.iter().map(|(_, writes)| writes.len()).sum();
        let request = WriteActivationsRequest {
            worker_session_id: session.clone(),
            runs: runs
                .iter()
                .map(|(scope, writes)| RunActivationWrites {
                    project_id: scope.project_id.clone(),
                    run_id: scope.run_id.clone(),
                    run_authority: scope.run_authority.clone(),
                    lease_authority: scope.lease_authority.clone(),
                    writes: writes.clone(),
                })
                .collect(),
        };
        let every = |answer: Answer| -> Vec<Vec<Answer>> {
            runs.iter()
                .map(|(_, writes)| vec![answer.clone(); writes.len()])
                .collect()
        };
        match tokio::time::timeout_at(until, transport.write_activations(request)).await {
            Err(_) => every(Answer::Lost("no answer in time".into())),
            Ok(Ok(response)) => answers_from(&runs, response),
            Ok(Err(status))
                if total > 1
                    && matches!(
                        status.code(),
                        tonic::Code::OutOfRange | tonic::Code::ResourceExhausted
                    ) =>
            {
                split_call(transport, until, session, runs, total).await
            }
            // A single write too large can't be split; it comes back as an
            // error and isn't sent again.
            Ok(Err(status))
                if matches!(
                    status.code(),
                    tonic::Code::OutOfRange | tonic::Code::ResourceExhausted
                ) =>
            {
                every(Answer::Failed(status))
            }
            Ok(Err(status)) if status.code() == tonic::Code::Unimplemented => {
                every(Answer::Unimplemented(status.message().to_string()))
            }
            // A status with typed details is the runtime's answer, as the
            // client's other activation calls treat it.
            Ok(Err(status))
                if status.details().is_empty()
                    && (crate::client::is_retryable_engine_status(&status)
                        || crate::client::lease_record_is_settling(&status)) =>
            {
                every(Answer::Lost(status.to_string()))
            }
            Ok(Err(status)) => every(Answer::Failed(status)),
        }
    })
}

fn answers_from(
    runs: &[(RunWriteScope, Vec<ActivationWrite>)],
    response: WriteActivationsResponse,
) -> Vec<Vec<Answer>> {
    let mut answers = response.runs.into_iter();
    runs.iter()
        .map(|(scope, writes)| {
            let mut results = answers
                .next()
                .filter(|answer| answer.run_id == scope.run_id)
                .map(|answer| answer.writes)
                .unwrap_or_default()
                .into_iter();
            writes
                .iter()
                .map(|_| {
                    results
                        .next()
                        .map(|result| Answer::Result(Box::new(result)))
                        .unwrap_or_else(|| {
                            Answer::Lost("the runtime answered fewer writes than were sent".into())
                        })
                })
                .collect()
        })
        .collect()
}

async fn split_call(
    transport: Arc<dyn ActivationWriteTransport>,
    until: Instant,
    session: String,
    runs: Vec<(RunWriteScope, Vec<ActivationWrite>)>,
    total: usize,
) -> Vec<Vec<Answer>> {
    let mut first_left = total.div_ceil(2);
    let mut first = (Vec::new(), Vec::new());
    let mut second = Vec::new();
    for (index, (scope, mut writes)) in runs.into_iter().enumerate() {
        let take = first_left.min(writes.len());
        first_left -= take;
        let rest = writes.split_off(take);
        if !writes.is_empty() {
            first.0.push(index);
            first.1.push((scope.clone(), writes));
        }
        if !rest.is_empty() {
            second.push((index, scope, rest));
        }
    }
    let mut answers: Vec<Vec<Answer>> = Vec::new();
    let first_answers = call_answers(transport.clone(), until, session.clone(), first.1).await;
    for (index, part) in first.0.into_iter().zip(first_answers) {
        extend_answers(&mut answers, index, part);
    }
    // A run whose writes in the first half didn't all settle sends none of
    // its second half, as the runtime would answer them `NOT_ATTEMPTED`.
    let mut held = Vec::new();
    let mut sent = (Vec::new(), Vec::new());
    for (index, scope, writes) in second {
        let settled = answers
            .get(index)
            .is_none_or(|part| part.iter().all(Answer::settled));
        if settled {
            sent.0.push(index);
            sent.1.push((scope, writes));
        } else {
            held.push((index, writes.len()));
        }
    }
    if !sent.1.is_empty() {
        let second_answers = call_answers(transport, until, session, sent.1).await;
        for (index, part) in sent.0.into_iter().zip(second_answers) {
            extend_answers(&mut answers, index, part);
        }
    }
    for (index, count) in held {
        extend_answers(&mut answers, index, vec![Answer::NotSent; count]);
    }
    answers
}

fn extend_answers(answers: &mut Vec<Vec<Answer>>, index: usize, part: Vec<Answer>) {
    if answers.len() <= index {
        answers.resize_with(index + 1, Vec::new);
    }
    answers[index].extend(part);
}

impl Answer {
    /// Whether the runtime recorded the write: `WRITTEN` or `REPLAYED`.
    fn settled(&self) -> bool {
        matches!(
            self,
            Answer::Result(result)
                if matches!(
                    ActivationWriteOutcome::try_from(result.outcome),
                    Ok(ActivationWriteOutcome::Written | ActivationWriteOutcome::Replayed)
                )
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pb::{
        activation_write, ActivationKind, ActivationRecoveryPolicy, BeginActivationRequest,
        BeginActivationResponse, CompleteActivationRequest, RunActivationWriteResults,
    };
    use prost::Message;
    use std::sync::Mutex;

    type Responder = dyn Fn(
            usize,
            &WriteActivationsRequest,
        ) -> std::result::Result<WriteActivationsResponse, tonic::Status>
        + Send
        + Sync;

    struct FakeTransport {
        calls: Mutex<Vec<WriteActivationsRequest>>,
        respond: Box<Responder>,
    }

    impl FakeTransport {
        fn new(
            respond: impl Fn(
                    usize,
                    &WriteActivationsRequest,
                ) -> std::result::Result<WriteActivationsResponse, tonic::Status>
                + Send
                + Sync
                + 'static,
        ) -> Arc<Self> {
            Arc::new(Self {
                calls: Mutex::new(Vec::new()),
                respond: Box::new(respond),
            })
        }

        fn calls(&self) -> Vec<WriteActivationsRequest> {
            self.calls.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl ActivationWriteTransport for FakeTransport {
        async fn write_activations(
            &self,
            request: WriteActivationsRequest,
        ) -> std::result::Result<WriteActivationsResponse, tonic::Status> {
            let index = {
                let mut calls = self.calls.lock().unwrap();
                calls.push(request.clone());
                calls.len() - 1
            };
            (self.respond)(index, &request)
        }
    }

    fn answer_all(
        request: &WriteActivationsRequest,
        outcome: impl Fn(&str, usize) -> ActivationWriteOutcome,
    ) -> WriteActivationsResponse {
        WriteActivationsResponse {
            runs: request
                .runs
                .iter()
                .map(|run| RunActivationWriteResults {
                    run_id: run.run_id.clone(),
                    writes: run
                        .writes
                        .iter()
                        .enumerate()
                        .map(|(index, write)| ActivationWriteResult {
                            outcome: outcome(&run.run_id, index) as i32,
                            activation_id: write.begin.as_ref().unwrap().stable_key.clone(),
                            attempt: write.attempt,
                            ..Default::default()
                        })
                        .collect(),
                })
                .collect(),
        }
    }

    fn written(request: &WriteActivationsRequest) -> WriteActivationsResponse {
        answer_all(request, |_, _| ActivationWriteOutcome::Written)
    }

    fn scope(run_id: &str) -> RunWriteScope {
        session_scope("session-1", run_id)
    }

    fn session_scope(session: &str, run_id: &str) -> RunWriteScope {
        RunWriteScope {
            worker_session_id: session.to_string(),
            project_id: "project-1".to_string(),
            run_id: run_id.to_string(),
            run_authority: b"run-authority".to_vec(),
            lease_authority: b"lease-1".to_vec(),
        }
    }

    fn step(stable_key: &str) -> ActivationWrite {
        ActivationWrite {
            begin: Some(BeginActivationRequest {
                kind: ActivationKind::Step as i32,
                stable_key: stable_key.to_string(),
                recovery_policy: ActivationRecoveryPolicy::DurableSteps as i32,
                input_digest: vec![1; 32],
                definition_digest: vec![2; 32],
                ..Default::default()
            }),
            attempt: 1,
            started_at_ms: 1_700_000_000_000,
            outcome: Some(activation_write::Outcome::Completed(
                CompleteActivationRequest {
                    output_digest: vec![3; 32],
                    ..Default::default()
                },
            )),
        }
    }

    /// A step write whose input alone is `bytes` long.
    fn sized_step(stable_key: &str, bytes: usize) -> ActivationWrite {
        let mut write = step(stable_key);
        write.begin.as_mut().unwrap().input_data = vec![7; bytes];
        write
    }

    fn keys(run: &RunActivationWrites) -> Vec<String> {
        run.writes
            .iter()
            .map(|write| write.begin.as_ref().unwrap().stable_key.clone())
            .collect()
    }

    fn call_keys(request: &WriteActivationsRequest) -> Vec<String> {
        request.runs.iter().flat_map(keys).collect()
    }

    fn outcome_of(reply: &ActivationWriteReply) -> ActivationWriteOutcome {
        match reply {
            ActivationWriteReply::Result(result) => {
                ActivationWriteOutcome::try_from(result.outcome).unwrap()
            }
            ActivationWriteReply::Unsupported { .. } => ActivationWriteOutcome::Unsupported,
        }
    }

    /// Whether the reply sends the step to the classic calls, and if so
    /// whether it says an earlier send may have landed.
    fn fallback(reply: &ActivationWriteReply) -> Option<bool> {
        match reply {
            ActivationWriteReply::Unsupported { maybe_written, .. } => Some(*maybe_written),
            ActivationWriteReply::Result(_) => None,
        }
    }

    fn unimplemented() -> tonic::Status {
        tonic::Status::unimplemented("unknown method WriteActivations")
    }

    #[tokio::test]
    async fn writes_from_two_runs_go_in_one_call() {
        let transport = FakeTransport::new(|_, request| Ok(written(request)));
        let queue = ActivationWriteQueue::new(transport.clone());
        let (first, second) = tokio::join!(
            queue.submit(scope("run-a"), step("a/1")),
            queue.submit(scope("run-b"), step("b/1")),
        );
        assert_eq!(outcome_of(&first.unwrap()), ActivationWriteOutcome::Written);
        assert_eq!(
            outcome_of(&second.unwrap()),
            ActivationWriteOutcome::Written
        );
        let calls = transport.calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].worker_session_id, "session-1");
        let runs: Vec<_> = calls[0]
            .runs
            .iter()
            .map(|run| run.run_id.as_str())
            .collect();
        assert_eq!(runs, ["run-a", "run-b"]);
        assert_eq!(calls[0].runs[0].lease_authority, b"lease-1");
    }

    #[test]
    fn the_default_call_limits_match_the_design() {
        let config = ActivationWriteQueueConfig::default();
        assert_eq!(config.max_writes_per_call, 256);
        assert_eq!(config.max_bytes_per_call, 1024 * 1024);
    }

    #[tokio::test]
    async fn a_call_carries_at_most_256_writes() {
        let transport = FakeTransport::new(|_, request| Ok(written(request)));
        let queue = ActivationWriteQueue::new(transport.clone());
        let replies = futures::future::join_all((0..300).map(|index| {
            queue.submit(scope(&format!("run-{index}")), step(&format!("{index}/1")))
        }))
        .await;
        assert!(replies
            .iter()
            .all(|reply| outcome_of(reply.as_ref().unwrap()) == ActivationWriteOutcome::Written));
        let sizes: Vec<usize> = transport
            .calls()
            .iter()
            .map(|call| call_keys(call).len())
            .collect();
        assert_eq!(sizes, [256, 44]);
    }

    #[tokio::test]
    async fn a_call_carries_at_most_a_mebibyte_of_writes() {
        let transport = FakeTransport::new(|_, request| Ok(written(request)));
        let queue = ActivationWriteQueue::new(transport.clone());
        let replies = futures::future::join_all((0..5).map(|index| {
            queue.submit(
                scope(&format!("run-{index}")),
                sized_step(&format!("{index}/1"), 400 * 1024),
            )
        }))
        .await;
        assert!(replies.iter().all(|reply| reply.is_ok()));
        let calls = transport.calls();
        let sizes: Vec<usize> = calls.iter().map(|call| call_keys(call).len()).collect();
        assert_eq!(sizes, [2, 2, 1]);
        for call in &calls {
            let bytes: usize = call
                .runs
                .iter()
                .flat_map(|run| &run.writes)
                .map(Message::encoded_len)
                .sum();
            assert!(bytes <= 1024 * 1024, "{bytes} bytes in one call");
        }
    }

    #[tokio::test]
    async fn a_write_over_a_mebibyte_goes_alone() {
        let transport = FakeTransport::new(|_, request| Ok(written(request)));
        let queue = ActivationWriteQueue::new(transport.clone());
        let (small, large, after) = tokio::join!(
            queue.submit(scope("run-a"), step("a/1")),
            queue.submit(scope("run-b"), sized_step("b/1", 1536 * 1024)),
            queue.submit(scope("run-c"), step("c/1")),
        );
        for reply in [small, large, after] {
            assert_eq!(outcome_of(&reply.unwrap()), ActivationWriteOutcome::Written);
        }
        let calls: Vec<Vec<String>> = transport.calls().iter().map(call_keys).collect();
        assert_eq!(calls, [vec!["a/1"], vec!["b/1"], vec!["c/1"]]);
    }

    /// A call the transport finds too large wrote nothing: it is split in
    /// half and both halves go, the first before the second.
    #[tokio::test]
    async fn a_call_too_large_for_the_transport_is_split_in_half() {
        let transport = FakeTransport::new(|_, request| {
            if call_keys(request).len() > 2 {
                Err(tonic::Status::resource_exhausted(
                    "message larger than max (5000000 vs. 4194304)",
                ))
            } else {
                Ok(written(request))
            }
        });
        let queue = ActivationWriteQueue::new(transport.clone());
        let (a1, a2, b1, b2) = tokio::join!(
            queue.submit(scope("run-a"), step("a/1")),
            queue.submit(scope("run-a"), step("a/2")),
            queue.submit(scope("run-b"), step("b/1")),
            queue.submit(scope("run-b"), step("b/2")),
        );
        for reply in [a1, a2, b1, b2] {
            let reply = reply.unwrap();
            assert_eq!(outcome_of(&reply), ActivationWriteOutcome::Written);
        }
        let calls: Vec<Vec<String>> = transport.calls().iter().map(call_keys).collect();
        assert_eq!(
            calls,
            [
                vec!["a/1", "a/2", "b/1", "b/2"],
                vec!["a/1", "a/2"],
                vec!["b/1", "b/2"],
            ]
        );
    }

    /// A run cut by the split whose first half didn't settle sends none of
    /// its second half; it goes again, in order, after the first half.
    #[tokio::test(start_paused = true)]
    async fn a_split_run_sends_its_second_half_only_after_its_first_settles() {
        let transport = FakeTransport::new(|call, request| {
            if call_keys(request).len() > 2 && call == 0 {
                return Err(tonic::Status::out_of_range("too many writes"));
            }
            Ok(answer_all(request, |_, index| match (call, index) {
                (1, 1) => ActivationWriteOutcome::Retry,
                _ => ActivationWriteOutcome::Written,
            }))
        });
        let queue = ActivationWriteQueue::new(transport.clone());
        let (a1, a2, a3) = tokio::join!(
            queue.submit(scope("run-a"), step("a/1")),
            queue.submit(scope("run-a"), step("a/2")),
            queue.submit(scope("run-a"), step("a/3")),
        );
        for reply in [a1, a2, a3] {
            assert_eq!(outcome_of(&reply.unwrap()), ActivationWriteOutcome::Written);
        }
        let calls: Vec<Vec<String>> = transport.calls().iter().map(call_keys).collect();
        assert_eq!(
            calls,
            [
                vec!["a/1", "a/2", "a/3"],
                vec!["a/1", "a/2"],
                vec!["a/2", "a/3"],
            ]
        );
    }

    #[tokio::test]
    async fn a_single_write_too_large_for_the_transport_is_refused() {
        let transport = FakeTransport::new(|_, _| {
            Err(tonic::Status::resource_exhausted("message larger than max"))
        });
        let queue = ActivationWriteQueue::new(transport.clone());
        queue
            .submit(scope("run-a"), step("a/1"))
            .await
            .expect_err("a single write can't be split");
        assert_eq!(transport.calls().len(), 1, "neither split nor resent");
    }

    /// Answers calls with run A in them only once released, and every other
    /// call at once.
    struct StallRunA {
        inner: Arc<FakeTransport>,
        entered: tokio::sync::Notify,
        release: tokio::sync::Notify,
    }

    #[async_trait]
    impl ActivationWriteTransport for StallRunA {
        async fn write_activations(
            &self,
            request: WriteActivationsRequest,
        ) -> std::result::Result<WriteActivationsResponse, tonic::Status> {
            let stalls = request.runs.iter().any(|run| run.run_id == "run-a")
                && self
                    .inner
                    .calls()
                    .iter()
                    .all(|call| call.runs.iter().all(|run| run.run_id != "run-a"));
            if stalls {
                self.entered.notify_one();
                self.release.notified().await;
            }
            self.inner.write_activations(request).await
        }
    }

    /// Run A's call stalls on a slow partition owner; run B's call, sent
    /// while A's is in flight, completes. A's second write waits behind its
    /// first and goes in a later call.
    #[tokio::test]
    async fn a_stalled_call_holds_up_only_its_own_runs() {
        let inner = FakeTransport::new(|_, request| Ok(written(request)));
        let transport = Arc::new(StallRunA {
            inner: inner.clone(),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        });
        let queue = ActivationWriteQueue::new(transport.clone());
        let a1 = tokio::spawn({
            let queue = queue.clone();
            async move { queue.submit(scope("run-a"), step("a/1")).await }
        });
        transport.entered.notified().await;
        let a2 = tokio::spawn({
            let queue = queue.clone();
            async move { queue.submit(scope("run-a"), step("a/2")).await }
        });
        let b1 = queue.submit(scope("run-b"), step("b/1")).await.unwrap();
        assert_eq!(outcome_of(&b1), ActivationWriteOutcome::Written);
        assert!(!a1.is_finished(), "run A's call is still stalled");
        assert!(!a2.is_finished(), "a/2 waits behind a/1");
        transport.release.notify_one();
        assert_eq!(
            outcome_of(&a1.await.unwrap().unwrap()),
            ActivationWriteOutcome::Written
        );
        assert_eq!(
            outcome_of(&a2.await.unwrap().unwrap()),
            ActivationWriteOutcome::Written
        );
        let calls: Vec<Vec<String>> = inner.calls().iter().map(call_keys).collect();
        // B's call reached the transport while A's first call was stalled
        // inside it, so it was recorded first.
        assert_eq!(calls, [vec!["b/1"], vec!["a/1"], vec!["a/2"]]);
    }

    /// Answers no call until released, counting the calls that wait.
    struct HoldAll {
        inner: Arc<FakeTransport>,
        release: tokio::sync::Semaphore,
    }

    #[async_trait]
    impl ActivationWriteTransport for HoldAll {
        async fn write_activations(
            &self,
            request: WriteActivationsRequest,
        ) -> std::result::Result<WriteActivationsResponse, tonic::Status> {
            self.inner.calls.lock().unwrap().push(request.clone());
            let _permit = self.release.acquire().await.unwrap();
            Ok(written(&request))
        }
    }

    /// At most eight calls are in flight; writes that arrive meanwhile wait
    /// and go together once a call ends.
    #[tokio::test]
    async fn at_most_eight_calls_are_in_flight() {
        let inner = FakeTransport::new(|_, request| Ok(written(request)));
        let transport = Arc::new(HoldAll {
            inner: inner.clone(),
            release: tokio::sync::Semaphore::new(0),
        });
        let queue = ActivationWriteQueue::new(transport.clone());
        let mut first = Vec::new();
        for index in 0..8 {
            let queue = queue.clone();
            first.push(tokio::spawn(async move {
                queue
                    .submit(scope(&format!("run-{index}")), step(&format!("{index}/1")))
                    .await
            }));
            // Each submission finds the earlier calls in flight.
            while inner.calls().len() <= index {
                tokio::task::yield_now().await;
            }
        }
        let later: Vec<_> = (8..11)
            .map(|index| {
                let queue = queue.clone();
                tokio::spawn(async move {
                    queue
                        .submit(scope(&format!("run-{index}")), step(&format!("{index}/1")))
                        .await
                })
            })
            .collect();
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
        assert_eq!(inner.calls().len(), 8, "the ninth call waits");
        transport.release.add_permits(100);
        for handle in first.into_iter().chain(later) {
            assert_eq!(
                outcome_of(&handle.await.unwrap().unwrap()),
                ActivationWriteOutcome::Written
            );
        }
        let calls: Vec<Vec<String>> = inner.calls().iter().map(call_keys).collect();
        assert_eq!(calls.len(), 9);
        assert_eq!(
            calls[8],
            ["8/1", "9/1", "10/1"],
            "the waiting writes went together"
        );
    }

    /// A write whose caller stopped waiting, such as a step of a cancelled
    /// invocation, is dropped before it is sent.
    #[tokio::test]
    async fn a_write_whose_caller_stopped_waiting_is_not_sent() {
        let inner = FakeTransport::new(|_, request| Ok(written(request)));
        let transport = Arc::new(GatedTransport {
            inner: inner.clone(),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        });
        let queue = ActivationWriteQueue::new(transport.clone());
        let first = tokio::spawn({
            let queue = queue.clone();
            async move { queue.submit(scope("run-a"), step("a/1")).await }
        });
        transport.entered.notified().await;
        // a/2 waits behind a/1, then its caller gives up.
        let abandoned = tokio::spawn({
            let queue = queue.clone();
            async move { queue.submit(scope("run-a"), step("a/2")).await }
        });
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        abandoned.abort();
        let _ = abandoned.await;
        let third = tokio::spawn({
            let queue = queue.clone();
            async move { queue.submit(scope("run-a"), step("a/3")).await }
        });
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        transport.release.notify_one();
        assert!(first.await.unwrap().is_ok());
        assert!(third.await.unwrap().is_ok());
        let calls: Vec<Vec<String>> = inner.calls().iter().map(call_keys).collect();
        assert_eq!(calls, [vec!["a/1"], vec!["a/3"]]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_retried_write_goes_again_with_the_same_bytes_and_ahead_of_later_ones() {
        // The first call asks to retry the run's first write, so the second
        // is not attempted; the next call carries both, in order.
        let transport = FakeTransport::new(|call, request| {
            Ok(answer_all(request, |_, index| match (call, index) {
                (0, 0) => ActivationWriteOutcome::Retry,
                (0, _) => ActivationWriteOutcome::NotAttempted,
                _ => ActivationWriteOutcome::Written,
            }))
        });
        let queue = ActivationWriteQueue::new(transport.clone());
        let (first, second) = tokio::join!(
            queue.submit(scope("run-a"), step("a/1")),
            queue.submit(scope("run-a"), step("a/2")),
        );
        assert_eq!(outcome_of(&first.unwrap()), ActivationWriteOutcome::Written);
        assert_eq!(
            outcome_of(&second.unwrap()),
            ActivationWriteOutcome::Written
        );
        let calls = transport.calls();
        assert_eq!(calls.len(), 2);
        assert_eq!(keys(&calls[0].runs[0]), ["a/1", "a/2"]);
        assert_eq!(keys(&calls[1].runs[0]), ["a/1", "a/2"]);
        assert_eq!(
            calls[0].runs[0].encode_to_vec(),
            calls[1].runs[0].encode_to_vec(),
            "a resend carries the exact bytes of the first delivery"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_lost_call_is_sent_again() {
        let transport = FakeTransport::new(|call, request| {
            if call == 0 {
                Err(tonic::Status::unavailable("partition moving"))
            } else {
                Ok(answer_all(request, |_, _| ActivationWriteOutcome::Replayed))
            }
        });
        let queue = ActivationWriteQueue::new(transport.clone());
        let reply = queue.submit(scope("run-a"), step("a/1")).await.unwrap();
        assert_eq!(outcome_of(&reply), ActivationWriteOutcome::Replayed);
        let calls = transport.calls();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0], calls[1]);
    }

    /// Answers the first call never; later ones at once.
    struct SilentFirstCall {
        inner: Arc<FakeTransport>,
    }

    #[async_trait]
    impl ActivationWriteTransport for SilentFirstCall {
        async fn write_activations(
            &self,
            request: WriteActivationsRequest,
        ) -> std::result::Result<WriteActivationsResponse, tonic::Status> {
            if self.inner.calls().is_empty() {
                self.inner.calls.lock().unwrap().push(request);
                return std::future::pending().await;
            }
            self.inner.write_activations(request).await
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_call_without_an_answer_times_out_and_goes_again() {
        let inner = FakeTransport::new(|_, request| {
            Ok(answer_all(request, |_, _| ActivationWriteOutcome::Replayed))
        });
        let queue = ActivationWriteQueue::new(Arc::new(SilentFirstCall {
            inner: inner.clone(),
        }));
        let reply = queue.submit(scope("run-a"), step("a/1")).await.unwrap();
        assert_eq!(outcome_of(&reply), ActivationWriteOutcome::Replayed);
        let calls = inner.calls();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0], calls[1]);
    }

    #[tokio::test]
    async fn a_runtime_without_the_rpc_sends_every_write_to_the_classic_calls() {
        let transport = FakeTransport::new(|_, _| Err(unimplemented()));
        let queue = ActivationWriteQueue::new(transport.clone());
        let reply = queue.submit(scope("run-a"), step("a/1")).await.unwrap();
        assert_eq!(fallback(&reply), Some(false), "nothing was written");
        assert!(queue.is_unsupported_for("session-1"));
        assert!(queue.is_unsupported_for("session-1"));
        let again = queue.submit(scope("run-b"), step("b/1")).await.unwrap();
        assert_eq!(fallback(&again), Some(false));
        assert_eq!(transport.calls().len(), 1, "no call after UNIMPLEMENTED");
    }

    /// A session that registers again gets a new id. If the runtime offered
    /// it writes, its writes go out again.
    #[tokio::test]
    async fn a_new_worker_session_takes_writes_again() {
        let transport = FakeTransport::new(|call, request| {
            if call == 0 {
                Err(unimplemented())
            } else {
                Ok(written(request))
            }
        });
        let queue = ActivationWriteQueue::new(transport.clone());
        let old = queue
            .submit(session_scope("session-1", "run-a"), step("a/1"))
            .await
            .unwrap();
        assert_eq!(fallback(&old), Some(false));
        assert!(!queue.is_unsupported_for("session-2"));
        let new = queue
            .submit(session_scope("session-2", "run-b"), step("b/1"))
            .await
            .unwrap();
        assert_eq!(outcome_of(&new), ActivationWriteOutcome::Written);
        assert_eq!(transport.calls().len(), 2);
        assert!(queue.is_unsupported_for("session-1"));
    }

    #[tokio::test]
    async fn an_owner_without_step_writes_answers_unsupported() {
        let transport = FakeTransport::new(|_, request| {
            Ok(answer_all(request, |_, _| {
                ActivationWriteOutcome::Unsupported
            }))
        });
        let queue = ActivationWriteQueue::new(transport.clone());
        let reply = queue.submit(scope("run-a"), step("a/1")).await.unwrap();
        assert_eq!(fallback(&reply), Some(false));
        assert!(queue.is_unsupported_for("session-1"));
    }

    /// One call: run A's write comes back `RETRY`, run B's `UNSUPPORTED`.
    /// Both go to the classic calls; A says it may have been written.
    #[tokio::test(start_paused = true)]
    async fn an_unsupported_answer_sends_the_sessions_unsettled_writes_to_the_classic_calls() {
        let transport = FakeTransport::new(|call, request| {
            Ok(answer_all(request, |run_id, _| match (call, run_id) {
                (0, "run-a") => ActivationWriteOutcome::Retry,
                (0, _) => ActivationWriteOutcome::Unsupported,
                _ => ActivationWriteOutcome::Written,
            }))
        });
        let queue = ActivationWriteQueue::new(transport.clone());
        let (a, b) = tokio::join!(
            queue.submit(scope("run-a"), step("a/1")),
            queue.submit(scope("run-b"), step("b/1")),
        );
        assert_eq!(fallback(&a.unwrap()), Some(true), "A may have landed");
        assert_eq!(fallback(&b.unwrap()), Some(false), "B was not written");
        assert_eq!(transport.calls().len(), 1);
        assert!(queue.is_unsupported_for("session-1"));
    }

    /// A run split by the call size: its first write is unsettled when the
    /// runtime turns out not to serve the RPC. Both go to the classic calls
    /// together, the second never sent, and only the first may have been
    /// written.
    #[tokio::test(start_paused = true)]
    async fn a_split_run_falls_back_whole_when_writes_turn_off() {
        let transport = FakeTransport::new(|call, request| {
            if call == 0 {
                Ok(answer_all(request, |_, _| ActivationWriteOutcome::Retry))
            } else {
                Err(unimplemented())
            }
        });
        let queue = ActivationWriteQueue::with_config(
            transport.clone(),
            ActivationWriteQueueConfig {
                max_writes_per_call: 1,
                ..Default::default()
            },
        );
        let (first, second) = tokio::join!(
            queue.submit(scope("run-a"), step("a/1")),
            queue.submit(scope("run-a"), step("a/2")),
        );
        assert_eq!(fallback(&first.unwrap()), Some(true));
        assert_eq!(fallback(&second.unwrap()), Some(false));
        let calls: Vec<Vec<String>> = transport.calls().iter().map(call_keys).collect();
        assert_eq!(calls, [vec!["a/1"], vec!["a/1"]], "a/2 was never sent");
    }

    /// Holds the first call until released, so a test can submit while it
    /// is in flight.
    struct GatedTransport {
        inner: Arc<FakeTransport>,
        entered: tokio::sync::Notify,
        release: tokio::sync::Notify,
    }

    #[async_trait]
    impl ActivationWriteTransport for GatedTransport {
        async fn write_activations(
            &self,
            request: WriteActivationsRequest,
        ) -> std::result::Result<WriteActivationsResponse, tonic::Status> {
            if self.inner.calls().is_empty() {
                self.entered.notify_one();
                self.release.notified().await;
            }
            self.inner.write_activations(request).await
        }
    }

    /// Run A's second write is submitted while its first is in flight; the
    /// call answers A `RETRY` and B `UNSUPPORTED`. Every write of the session
    /// goes to the classic calls, a/2 without being sent, and later ones
    /// without a call.
    #[tokio::test(start_paused = true)]
    async fn a_write_submitted_during_the_call_waits_behind_its_run() {
        let inner = FakeTransport::new(|_, request| {
            Ok(answer_all(request, |run_id, _| {
                if run_id == "run-b" {
                    ActivationWriteOutcome::Unsupported
                } else {
                    ActivationWriteOutcome::Retry
                }
            }))
        });
        let transport = Arc::new(GatedTransport {
            inner: inner.clone(),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        });
        let queue = ActivationWriteQueue::new(transport.clone());
        let late = async {
            transport.entered.notified().await;
            let mut second = Box::pin(queue.submit(scope("run-a"), step("a/2")));
            tokio::select! {
                biased;
                reply = &mut second => reply,
                // Polled after the submission is in the channel.
                _ = async {
                    transport.release.notify_one();
                    std::future::pending::<()>().await
                } => unreachable!(),
            }
        };
        let (b1, a1, a2) = tokio::join!(
            queue.submit(scope("run-b"), step("b/1")),
            queue.submit(scope("run-a"), step("a/1")),
            late
        );
        assert_eq!(fallback(&b1.unwrap()), Some(false));
        assert_eq!(fallback(&a1.unwrap()), Some(true));
        assert_eq!(fallback(&a2.unwrap()), Some(false));
        assert_eq!(inner.calls().len(), 1, "a/2 was never sent");
        assert_eq!(inner.calls()[0].runs.len(), 2, "b/1 and a/1 in one call");
        let after = queue.submit(scope("run-a"), step("a/3")).await.unwrap();
        assert_eq!(fallback(&after), Some(false));
        assert_eq!(inner.calls().len(), 1, "answered without a call");
    }

    /// An attempt that got no answer may have landed; the next attempt
    /// meeting a runtime without the RPC doesn't make it unwritten. The write
    /// goes to the classic calls saying so, and the caller's classic begin
    /// decides whether its outcome may be reused.
    #[tokio::test(start_paused = true)]
    async fn a_write_that_may_have_landed_then_unsupported_falls_back_saying_so() {
        let transport = FakeTransport::new(|call, _| {
            if call == 0 {
                Err(tonic::Status::unavailable("connection reset"))
            } else {
                Err(unimplemented())
            }
        });
        let queue = ActivationWriteQueue::new(transport.clone());
        let reply = queue.submit(scope("run-a"), step("a/1")).await.unwrap();
        assert_eq!(fallback(&reply), Some(true));
        assert!(queue.is_unsupported_for("session-1"));
        assert_eq!(transport.calls().len(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_retried_write_answered_unsupported_falls_back_saying_it_may_have_landed() {
        let transport = FakeTransport::new(|call, request| {
            Ok(answer_all(request, |_, _| {
                if call == 0 {
                    ActivationWriteOutcome::Retry
                } else {
                    ActivationWriteOutcome::Unsupported
                }
            }))
        });
        let queue = ActivationWriteQueue::new(transport.clone());
        let reply = queue.submit(scope("run-a"), step("a/1")).await.unwrap();
        assert_eq!(fallback(&reply), Some(true));
        assert_eq!(transport.calls().len(), 2);
    }

    /// A status with typed details is the runtime's answer, even when its
    /// code is one a bare transport failure would be retried on.
    #[tokio::test]
    async fn a_typed_activation_error_is_returned_not_retried() {
        let detail = crate::pb::ActivationErrorDetail {
            code: crate::pb::ActivationErrorCode::StaleAuthority as i32,
            activation_id: "actv1_a".into(),
            attempt: 1,
            message: "the run's lease moved to another worker".into(),
        };
        let transport = FakeTransport::new(move |_, _| {
            Err(tonic::Status::with_details(
                tonic::Code::Unavailable,
                "stale authority",
                detail.encode_to_vec().into(),
            ))
        });
        let queue = ActivationWriteQueue::new(transport.clone());
        let error = queue
            .submit(scope("run-a"), step("a/1"))
            .await
            .expect_err("a typed error comes back");
        assert_eq!(error.code(), ErrorCode::StaleAuthority);
        assert_eq!(transport.calls().len(), 1, "not retried");
    }

    /// Choosing a new partition leader takes longer than any fixed number of
    /// sends should have to cover, so a write goes again until it settles,
    /// and soon enough that the run goes on shortly after the leader is back.
    #[tokio::test(start_paused = true)]
    async fn a_write_goes_again_until_the_partition_is_back() {
        let started = Instant::now();
        let back = Duration::from_secs(60);
        let transport = FakeTransport::new(move |call, request| {
            if started.elapsed() >= back {
                Ok(written(request))
            } else if call % 2 == 0 {
                Ok(answer_all(request, |_, _| ActivationWriteOutcome::Retry))
            } else {
                Err(tonic::Status::unavailable("tcp connect error"))
            }
        });
        let queue = ActivationWriteQueue::new(transport.clone());
        let reply = queue.submit(scope("run-a"), step("a/1")).await.unwrap();
        assert_eq!(outcome_of(&reply), ActivationWriteOutcome::Written);
        assert!(
            started.elapsed() <= back + Duration::from_millis(2_500),
            "settled {:?} after the partition was back",
            started.elapsed() - back
        );
        let calls = transport.calls();
        assert!(calls.len() > 20, "only {} sends", calls.len());
        assert!(calls.iter().all(|call| *call == calls[0]), "same bytes");
    }

    /// The run's latest lease renewal still waits for its replicas.
    #[tokio::test(start_paused = true)]
    async fn a_write_goes_again_while_the_lease_record_settles() {
        const SETTLING: &str =
            "storage error: lease authority has an uncommitted journal transition";
        let transport = FakeTransport::new(|call, request| match call {
            0 => Err(tonic::Status::internal(SETTLING)),
            _ => Ok(written(request)),
        });
        let queue = ActivationWriteQueue::new(transport.clone());
        let reply = queue.submit(scope("run-a"), step("a/1")).await.unwrap();
        assert_eq!(outcome_of(&reply), ActivationWriteOutcome::Written);
        assert_eq!(transport.calls().len(), 2);

        for other in ["storage error: disk full", ""] {
            let transport = FakeTransport::new(move |_, _| Err(tonic::Status::internal(other)));
            let queue = ActivationWriteQueue::new(transport.clone());
            queue
                .submit(scope("run-a"), step("a/1"))
                .await
                .expect_err("every other internal error is final");
            assert_eq!(transport.calls().len(), 1, "{other:?} was sent again");
        }
    }

    /// A write that never settles ends the attempt, not the run: the error is
    /// the one that says another attempt goes on with the run.
    #[tokio::test(start_paused = true)]
    async fn a_write_that_never_settles_gives_the_attempt_up_after_a_time_limit() {
        let started = Instant::now();
        let transport = FakeTransport::new(|_, request| {
            Ok(answer_all(request, |_, _| ActivationWriteOutcome::Retry))
        });
        let queue = ActivationWriteQueue::new(transport.clone());
        let error = queue
            .submit(scope("run-a"), step("a/1"))
            .await
            .expect_err("gives up after its time limit");
        assert_eq!(error.code(), ErrorCode::StaleAuthority);
        let took = started.elapsed();
        assert!(
            took >= GIVE_UP_AFTER && took < GIVE_UP_AFTER + Duration::from_secs(3),
            "gave up after {took:?}"
        );
        let message = error.to_string();
        for part in [
            "run-a",
            "`a/1`",
            "last cause: RETRY",
            "may have been written: yes",
        ] {
            assert!(message.contains(part), "{part:?} missing from {message:?}");
        }
    }

    /// An attempt that lost its run stops sending at once. The run's next
    /// attempt, and other runs, keep going.
    #[tokio::test(start_paused = true)]
    async fn a_stopped_attempt_sends_nothing_more() {
        let transport = FakeTransport::new(|call, request| {
            Ok(answer_all(request, |_, _| {
                if call < 4 {
                    ActivationWriteOutcome::Retry
                } else {
                    ActivationWriteOutcome::Written
                }
            }))
        });
        let queue = ActivationWriteQueue::new(transport.clone());
        let lost = scope("run-a");
        let next = RunWriteScope {
            lease_authority: b"lease-2".to_vec(),
            ..lost.clone()
        };
        let submit = |scope: RunWriteScope, key: &'static str| {
            let queue = queue.clone();
            tokio::spawn(async move { queue.submit(scope, step(key)).await })
        };
        let first = submit(lost.clone(), "a/1");
        tokio::time::sleep(Duration::from_millis(10)).await;
        let second = submit(next.clone(), "a/1");
        let other = submit(scope("run-b"), "b/1");
        tokio::time::sleep(Duration::from_millis(10)).await;
        queue.stop_attempt("run-a", &lost.lease_authority);
        let error = first.await.unwrap().expect_err("the attempt is over");
        assert_eq!(error.code(), ErrorCode::StaleAuthority);
        let sent = transport.calls().len();
        for reply in [second, other] {
            assert_eq!(
                outcome_of(&reply.await.unwrap().unwrap()),
                ActivationWriteOutcome::Written
            );
        }
        assert!(
            transport.calls()[sent..]
                .iter()
                .flat_map(|call| &call.runs)
                .all(|run| run.run_id != lost.run_id || run.lease_authority == next.lease_authority),
            "the stopped attempt's write went again"
        );
    }

    /// Stopped while its write is in a call: the caller is told at once, and
    /// whatever the call answers, the write doesn't go again.
    fn connection_lost() -> SdkError {
        crate::client::engine_append_status_error(
            "Engine AppendBatch",
            tonic::Status::unavailable("no healthy upstream"),
        )
    }

    fn is_over(error: &SdkError) -> bool {
        matches!(
            error,
            SdkError::Activation {
                code: ErrorCode::StaleAuthority,
                ..
            }
        )
    }

    #[tokio::test]
    async fn a_write_that_gets_here_after_its_attempt_stopped_is_not_sent() {
        let transport = FakeTransport::new(|_, request| Ok(written(request)));
        let queue = ActivationWriteQueue::new(transport.clone());
        queue.stop_attempt("run-a", b"lease-1");

        let error = queue.submit(scope("run-a"), step("a")).await.unwrap_err();
        assert!(is_over(&error), "{error}");
        assert!(transport.calls().is_empty());

        let next = RunWriteScope {
            lease_authority: b"lease-2".to_vec(),
            ..scope("run-a")
        };
        queue.submit(next, step("a")).await.unwrap();
        queue.submit(scope("run-b"), step("a")).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_flush_goes_again_until_it_succeeds_and_then_the_step_is_sent() {
        let transport = FakeTransport::new(|_, request| Ok(written(request)));
        let queue = ActivationWriteQueue::new(transport.clone());
        let started = Instant::now();
        let flushes = AtomicU64::new(0);
        queue
            .submit_after(scope("run-a"), step("a"), || {
                flushes.fetch_add(1, Ordering::Relaxed);
                assert!(transport.calls().is_empty(), "the events go first");
                async {
                    if started.elapsed() < Duration::from_secs(60) {
                        return Err(connection_lost());
                    }
                    Ok(())
                }
            })
            .await
            .unwrap();
        assert!(flushes.load(Ordering::Relaxed) > 20);
        assert_eq!(transport.calls().len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_flush_and_its_write_share_one_limit() {
        let transport = FakeTransport::new(|_, _| Err(tonic::Status::unavailable("away")));
        let queue = ActivationWriteQueue::new(transport.clone());
        let started = Instant::now();
        let error = queue
            .submit_after(scope("run-a"), step("a"), || async {
                if started.elapsed() < Duration::from_secs(200) {
                    return Err(connection_lost());
                }
                Ok(())
            })
            .await
            .unwrap_err();
        assert!(is_over(&error), "{error}");
        assert!(!transport.calls().is_empty());
        let took = started.elapsed();
        assert!(
            took >= GIVE_UP_AFTER && took < GIVE_UP_AFTER + Duration::from_secs(5),
            "{took:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_flush_that_succeeds_at_once_counts_towards_the_limit() {
        let transport = FakeTransport::new(|_, _| Err(tonic::Status::unavailable("away")));
        let queue = ActivationWriteQueue::new(transport.clone());
        let started = Instant::now();
        let error = queue
            .submit_after(scope("run-a"), step("a"), || async {
                tokio::time::sleep(Duration::from_secs(200)).await;
                Ok(())
            })
            .await
            .unwrap_err();
        assert!(is_over(&error), "{error}");
        assert!(transport.calls().len() > 1, "the step is sent again");
        let took = started.elapsed();
        assert!(
            took >= GIVE_UP_AFTER && took < GIVE_UP_AFTER + Duration::from_secs(5),
            "{took:?}"
        );
    }

    /// Answers after `takes`, with an error for a call of more than one write if
    /// `splits`.
    struct SlowRuntime {
        inner: Arc<FakeTransport>,
        takes: Duration,
        splits: bool,
    }

    #[async_trait]
    impl ActivationWriteTransport for SlowRuntime {
        async fn write_activations(
            &self,
            request: WriteActivationsRequest,
        ) -> std::result::Result<WriteActivationsResponse, tonic::Status> {
            let writes: usize = request.runs.iter().map(|run| run.writes.len()).sum();
            let answer = self.inner.write_activations(request).await;
            if self.splits && writes > 1 {
                return Err(tonic::Status::out_of_range("too large"));
            }
            tokio::time::sleep(self.takes).await;
            answer
        }
    }

    fn slow_runtime(takes: u64, splits: bool) -> (Arc<FakeTransport>, ActivationWriteQueue) {
        let inner = FakeTransport::new(|_, request| Ok(written(request)));
        let queue = ActivationWriteQueue::new(Arc::new(SlowRuntime {
            inner: inner.clone(),
            takes: Duration::from_secs(takes),
            splits,
        }));
        (inner, queue)
    }

    async fn submit_after_events_that_took(
        queue: &ActivationWriteQueue,
        run_id: &str,
        seconds: u64,
    ) -> (Result<ActivationWriteReply>, Duration) {
        let started = Instant::now();
        let reply = queue
            .submit_after(scope(run_id), step("a"), || async move {
                tokio::time::sleep(Duration::from_secs(seconds)).await;
                Ok(())
            })
            .await;
        (reply, started.elapsed())
    }

    /// The call may still record the step, so the attempt only ends: it says
    /// neither that the step failed nor that it wasn't written. Another run in
    /// the same call gets its answer.
    #[tokio::test(start_paused = true)]
    async fn the_limit_holds_while_a_call_is_on_its_way() {
        let (inner, queue) = slow_runtime(20, false);
        let other = async {
            tokio::time::sleep(Duration::from_secs(299)).await;
            queue.submit(scope("run-b"), step("b")).await
        };
        let ((reply, took), other) =
            tokio::join!(submit_after_events_that_took(&queue, "run-a", 299), other);
        let error = reply.unwrap_err();
        assert!(is_over(&error), "{error}");
        assert!(
            error.to_string().contains("may have been written: yes"),
            "{error}"
        );
        assert_eq!(took, GIVE_UP_AFTER);
        assert_eq!(outcome_of(&other.unwrap()), ActivationWriteOutcome::Written);
        tokio::time::sleep(Duration::from_secs(60)).await;
        let calls = inner.calls();
        let of_run_a = calls
            .iter()
            .flat_map(|call| &call.runs)
            .filter(|run| run.run_id == "run-a");
        assert_eq!(of_run_a.count(), 1, "the step was sent again");
    }

    /// Eight runs fill the calls, and the ninth's step waits for one of them.
    #[tokio::test(start_paused = true)]
    async fn the_limit_holds_while_a_write_waits_for_a_call() {
        let (inner, queue) = slow_runtime(25, false);
        for run in 0..8 {
            let queue = queue.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(298_000 + run)).await;
                queue.submit(scope(&format!("busy-{run}")), step("b")).await
            });
        }
        let (reply, took) = submit_after_events_that_took(&queue, "run-a", 299).await;
        let error = reply.unwrap_err();
        assert!(is_over(&error), "{error}");
        assert!(
            error.to_string().contains("may have been written: no"),
            "{error}"
        );
        assert_eq!(took, GIVE_UP_AFTER);
        tokio::time::sleep(Duration::from_secs(60)).await;
        let calls = inner.calls();
        assert_eq!(calls.len(), 8);
        assert!(calls
            .iter()
            .all(|call| call.runs.iter().all(|run| run.run_id != "run-a")));
    }

    /// The parts of a call that was too large go one after the other.
    #[tokio::test(start_paused = true)]
    async fn the_parts_of_a_split_call_share_its_time() {
        let (inner, queue) = slow_runtime(20, true);
        let started = Instant::now();
        let steps = ["a", "b", "c", "d"].map(|run| {
            let queue = queue.clone();
            async move {
                let reply = queue.submit(scope(run), step("s")).await.unwrap();
                assert_eq!(outcome_of(&reply), ActivationWriteOutcome::Written);
                started.elapsed().as_secs()
            }
        });
        // The first part takes 20 seconds and the second is cut off at 30. The
        // others aren't sent by then, and each goes on its own right after.
        let took = futures::future::join_all(steps).await;
        assert_eq!(took, [30, 50, 50, 50]);
        assert_eq!(inner.calls()[0].runs.len(), 4);
    }

    #[tokio::test(start_paused = true)]
    async fn a_flush_that_never_succeeds_or_never_answers_ends_the_attempt() {
        for hangs in [false, true] {
            let transport = FakeTransport::new(|_, request| Ok(written(request)));
            let queue = ActivationWriteQueue::new(transport.clone());
            let started = Instant::now();
            let error = queue
                .submit_after(scope("run-a"), step("a"), || async move {
                    if hangs {
                        std::future::pending::<()>().await;
                    }
                    Err(connection_lost())
                })
                .await
                .unwrap_err();
            assert!(is_over(&error), "{error}");
            assert!(error.to_string().contains("step `a`"), "{error}");
            assert!(started.elapsed() <= GIVE_UP_AFTER);
            assert!(transport.calls().is_empty());
        }
    }

    #[tokio::test]
    async fn stopping_an_attempt_stops_its_flush() {
        let transport = FakeTransport::new(|_, request| Ok(written(request)));
        let queue = ActivationWriteQueue::new(transport.clone());
        let waiting = {
            let queue = queue.clone();
            tokio::spawn(async move {
                queue
                    .submit_after(scope("run-a"), step("a"), std::future::pending)
                    .await
            })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        queue.stop_attempt("run-a", b"lease-1");
        let error = tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .expect("the flush stops at once")
            .unwrap()
            .unwrap_err();
        assert!(is_over(&error), "{error}");
        assert!(error.to_string().contains("may have been written: no"));
        assert!(transport.calls().is_empty());
    }

    #[tokio::test]
    async fn a_flush_the_runtime_refused_is_not_called_again() {
        let transport = FakeTransport::new(|_, request| Ok(written(request)));
        let queue = ActivationWriteQueue::new(transport.clone());
        let flushes = AtomicU64::new(0);
        let error = queue
            .submit_after(scope("run-a"), step("a"), || {
                flushes.fetch_add(1, Ordering::Relaxed);
                async {
                    Err(crate::client::engine_append_status_error(
                        "Engine AppendBatch",
                        tonic::Status::invalid_argument("bad event"),
                    ))
                }
            })
            .await
            .unwrap_err();
        assert!(matches!(error, SdkError::Rejected { .. }), "{error}");
        assert_eq!(flushes.load(Ordering::Relaxed), 1);
        assert!(transport.calls().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn an_attempt_stopped_during_a_call_does_not_wait_for_its_answer() {
        let inner = FakeTransport::new(|_, request| {
            Ok(answer_all(request, |_, _| ActivationWriteOutcome::Retry))
        });
        let transport = Arc::new(GatedTransport {
            inner: inner.clone(),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        });
        let queue = ActivationWriteQueue::new(transport.clone());
        let waiting = tokio::spawn({
            let queue = queue.clone();
            async move { queue.submit(scope("run-a"), step("a/1")).await }
        });
        transport.entered.notified().await;
        queue.stop_attempt("run-a", &scope("run-a").lease_authority);
        let error = waiting.await.unwrap().expect_err("the attempt is over");
        assert_eq!(error.code(), ErrorCode::StaleAuthority);
        assert!(error.to_string().contains("may have been written: yes"));
        transport.release.notify_one();
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(inner.calls().len(), 1, "not sent again");
    }

    #[test]
    fn the_kill_switch_and_the_assignment_mark_decide_whether_a_job_writes() {
        assert!(classic_requested(Some("classic")));
        assert!(classic_requested(Some(" CLASSIC ")));
        assert!(!classic_requested(Some("")));
        assert!(!classic_requested(None));

        let mut metadata = HashMap::from([(
            META_ACTIVATIONS_RECORDED.to_string(),
            ACTIVATIONS_RECORDED_NONE.to_string(),
        )]);
        assert!(assignment_has_nothing_recorded(&metadata));
        metadata.insert(META_ACTIVATIONS_RECORDED.to_string(), "some".to_string());
        assert!(!assignment_has_nothing_recorded(&metadata));
        metadata.remove(META_ACTIVATIONS_RECORDED);
        assert!(!assignment_has_nothing_recorded(&metadata));
    }

    /// Answers the first call `RETRY` and holds every call carrying
    /// `run-b` until released; answers the rest `WRITTEN`.
    struct HoldsRunB {
        calls: Mutex<usize>,
        release: tokio::sync::Semaphore,
    }

    #[async_trait]
    impl ActivationWriteTransport for HoldsRunB {
        async fn write_activations(
            &self,
            request: WriteActivationsRequest,
        ) -> std::result::Result<WriteActivationsResponse, tonic::Status> {
            let call = {
                let mut calls = self.calls.lock().unwrap();
                *calls += 1;
                *calls - 1
            };
            if call == 0 {
                return Ok(answer_all(&request, |_, _| ActivationWriteOutcome::Retry));
            }
            if request.runs.iter().any(|run| run.run_id == "run-b") {
                let _permit = self.release.acquire().await.unwrap();
            }
            Ok(written(&request))
        }
    }

    /// Run A's write is to go again, but run B's call holds the only call
    /// slot past the end of A's wait. The driver waits for B's call to end;
    /// it doesn't go round its loop finding A's wait over again and again.
    /// Real time, not paused: under paused time a spinning driver would
    /// look the same as a waiting one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_run_waiting_for_a_call_slot_does_not_spin() {
        let transport = Arc::new(HoldsRunB {
            calls: Mutex::new(0),
            release: tokio::sync::Semaphore::new(0),
        });
        let queue = ActivationWriteQueue::with_config(
            transport.clone(),
            ActivationWriteQueueConfig {
                max_calls_in_flight: 1,
                backoff_per_send: Duration::from_millis(40),
                ..Default::default()
            },
        );
        let calls = || *transport.calls.lock().unwrap();
        let a = tokio::spawn({
            let queue = queue.clone();
            async move { queue.submit(scope("run-a"), step("a/1")).await }
        });
        while calls() < 1 {
            tokio::task::yield_now().await;
        }
        let b = tokio::spawn({
            let queue = queue.clone();
            async move { queue.submit(scope("run-b"), step("b/1")).await }
        });
        while calls() < 2 {
            tokio::task::yield_now().await;
        }
        // A's wait, at most 60 ms, is over while B holds the slot.
        tokio::time::sleep(Duration::from_millis(150)).await;
        let before = queue.turns.load(std::sync::atomic::Ordering::Relaxed);
        tokio::time::sleep(Duration::from_millis(300)).await;
        let turns = queue.turns.load(std::sync::atomic::Ordering::Relaxed) - before;
        assert_eq!(calls(), 2, "A waited for the slot");
        transport.release.add_permits(10);
        assert_eq!(
            outcome_of(&a.await.unwrap().unwrap()),
            ActivationWriteOutcome::Written
        );
        assert_eq!(
            outcome_of(&b.await.unwrap().unwrap()),
            ActivationWriteOutcome::Written
        );
        assert!(
            turns <= 2,
            "the driver went round {turns} times in 300 ms while waiting for a slot"
        );
    }

    #[test]
    fn a_resend_waits_between_half_and_one_and_a_half_times_its_capped_sends() {
        let config = ActivationWriteQueueConfig::default();
        for (sent, base) in [(0, 100), (1, 100), (3, 300), (15, 1_500), (500, 1_500)] {
            let base = Duration::from_millis(base);
            let waits: Vec<Duration> = (0..2000).map(|_| resend_wait(&config, sent)).collect();
            let (low, high) = (base / 2, base * 3 / 2);
            assert!(
                waits.iter().all(|wait| *wait >= low && *wait <= high),
                "every wait for {sent} sends lies in {low:?}..={high:?}"
            );
            // Spread across the range, so runs that failed together don't
            // come back together.
            assert!(waits.iter().any(|wait| *wait < base * 3 / 4));
            assert!(waits.iter().any(|wait| *wait > base * 5 / 4));
        }
    }

    /// Answers `RETRY` to the first `retries` calls, then `WRITTEN`, and
    /// notes when each call came.
    struct RetriesThenWrites {
        retries: usize,
        at: Mutex<Vec<std::time::Instant>>,
    }

    #[async_trait]
    impl ActivationWriteTransport for RetriesThenWrites {
        async fn write_activations(
            &self,
            request: WriteActivationsRequest,
        ) -> std::result::Result<WriteActivationsResponse, tonic::Status> {
            let call = {
                let mut at = self.at.lock().unwrap();
                at.push(std::time::Instant::now());
                at.len() - 1
            };
            Ok(answer_all(&request, |_, _| {
                if call < self.retries {
                    ActivationWriteOutcome::Retry
                } else {
                    ActivationWriteOutcome::Written
                }
            }))
        }
    }

    /// The queue waits, in real time, at least half the wait per send times
    /// the sends so far before each resend, and not unboundedly longer.
    #[tokio::test]
    async fn a_resend_waits_in_real_time_for_its_jittered_backoff() {
        let transport = Arc::new(RetriesThenWrites {
            retries: 2,
            at: Mutex::new(Vec::new()),
        });
        let per_send = Duration::from_millis(40);
        let queue = ActivationWriteQueue::with_config(
            transport.clone(),
            ActivationWriteQueueConfig {
                backoff_per_send: per_send,
                ..Default::default()
            },
        );
        let reply = queue.submit(scope("run-a"), step("a/1")).await.unwrap();
        assert_eq!(outcome_of(&reply), ActivationWriteOutcome::Written);
        let at = transport.at.lock().unwrap().clone();
        assert_eq!(at.len(), 3);
        for (sends, gap) in [(1u32, at[1] - at[0]), (2, at[2] - at[1])] {
            let base = per_send * sends;
            assert!(
                gap >= base / 2,
                "resend {sends} waited {gap:?}, under {:?}",
                base / 2
            );
            // Generous, so a slow CI machine doesn't fail it; a wait that
            // ignored its bound would be far over.
            assert!(
                gap < base * 3 / 2 + Duration::from_secs(1),
                "resend {sends} waited {gap:?}"
            );
        }
    }

    /// `NOT_ATTEMPTED` means the runtime tried nothing, so a write that only
    /// ever got it falls back saying nothing was written.
    #[tokio::test(start_paused = true)]
    async fn a_write_only_ever_not_attempted_falls_back_saying_nothing_was_written() {
        let transport = FakeTransport::new(|call, request| {
            Ok(answer_all(request, |_, index| match (call, index) {
                (0, 0) => ActivationWriteOutcome::Written,
                (0, _) => ActivationWriteOutcome::NotAttempted,
                _ => ActivationWriteOutcome::Unsupported,
            }))
        });
        let queue = ActivationWriteQueue::new(transport.clone());
        let (first, second) = tokio::join!(
            queue.submit(scope("run-a"), step("a/1")),
            queue.submit(scope("run-a"), step("a/2")),
        );
        assert_eq!(outcome_of(&first.unwrap()), ActivationWriteOutcome::Written);
        assert_eq!(fallback(&second.unwrap()), Some(false));
        let calls: Vec<Vec<String>> = transport.calls().iter().map(call_keys).collect();
        assert_eq!(calls, [vec!["a/1", "a/2"], vec!["a/2"]]);
    }

    /// Panics in its first call, which stops the queue's driver.
    struct PanicsOnCall;

    #[async_trait]
    impl ActivationWriteTransport for PanicsOnCall {
        async fn write_activations(
            &self,
            _: WriteActivationsRequest,
        ) -> std::result::Result<WriteActivationsResponse, tonic::Status> {
            panic!("the transport broke");
        }
    }

    #[tokio::test]
    async fn a_stopped_queue_names_the_run_and_step_and_whether_it_may_have_landed() {
        let queue = ActivationWriteQueue::new(Arc::new(PanicsOnCall));
        // Taken, then the driver stopped mid-call: it may have landed.
        let error = queue
            .submit(scope("run-a"), step("a/1"))
            .await
            .expect_err("the driver stopped");
        assert_eq!(error.code(), ErrorCode::StaleAuthority);
        let message = error.to_string();
        for part in ["run-a", "`a/1`", "may have been written: yes"] {
            assert!(message.contains(part), "{part:?} missing from {message:?}");
        }
        // Not taken at all: nothing was sent.
        let error = queue
            .submit(scope("run-b"), step("b/1"))
            .await
            .expect_err("the driver is gone");
        assert_eq!(error.code(), ErrorCode::StaleAuthority);
        let message = error.to_string();
        for part in ["run-b", "`b/1`", "may have been written: no"] {
            assert!(message.contains(part), "{part:?} missing from {message:?}");
        }
        let SdkError::Activation { attempt, .. } = error else {
            panic!("an activation error");
        };
        assert_eq!(attempt, Some(1));
    }

    /// One log event and its fields, values as they print.
    #[derive(Debug, Clone)]
    struct Logged {
        level: tracing::Level,
        fields: Vec<(String, String)>,
    }

    impl Logged {
        fn field(&self, name: &str) -> Vec<&str> {
            self.fields
                .iter()
                .filter(|(field, _)| field == name)
                .map(|(_, value)| value.as_str())
                .collect()
        }
    }

    struct CaptureLogs(Arc<Mutex<Vec<Logged>>>);

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for CaptureLogs {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _: tracing_subscriber::layer::Context<'_, S>,
        ) {
            struct Fields(Vec<(String, String)>);
            impl tracing::field::Visit for Fields {
                fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                    self.0.push((field.name().to_string(), value.to_string()));
                }
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    self.0
                        .push((field.name().to_string(), format!("{value:?}")));
                }
            }
            let mut fields = Fields(Vec::new());
            event.record(&mut fields);
            self.0.lock().unwrap().push(Logged {
                level: *event.metadata().level(),
                fields: fields.0,
            });
        }
    }

    /// Capture this thread's log events. The test runtime is single
    /// threaded, so the driver's events are captured too.
    fn capture_logs() -> (Arc<Mutex<Vec<Logged>>>, tracing::subscriber::DefaultGuard) {
        use tracing_subscriber::layer::SubscriberExt;
        let logged = Arc::new(Mutex::new(Vec::new()));
        let guard = tracing::subscriber::set_default(
            tracing_subscriber::registry().with(CaptureLogs(logged.clone())),
        );
        (logged, guard)
    }

    #[tokio::test]
    async fn turning_writes_off_warns_once_with_the_runtimes_reason() {
        let (logged, _guard) = capture_logs();
        let transport = FakeTransport::new(|_, request| {
            let mut response = answer_all(request, |_, _| ActivationWriteOutcome::Unsupported);
            for result in response.runs.iter_mut().flat_map(|run| &mut run.writes) {
                result.message = "this owner has no step writes".into();
            }
            Ok(response)
        });
        let queue = ActivationWriteQueue::new(transport.clone());
        queue.submit(scope("run-a"), step("a/1")).await.unwrap();
        queue.submit(scope("run-b"), step("b/1")).await.unwrap();
        let warnings: Vec<Logged> = logged
            .lock()
            .unwrap()
            .iter()
            .filter(|event| event.level == tracing::Level::WARN)
            .cloned()
            .collect();
        assert_eq!(warnings.len(), 1, "one warning per session: {warnings:?}");
        let warning = &warnings[0];
        assert_eq!(warning.field("trigger"), ["UNSUPPORTED"]);
        assert_eq!(
            warning.field("runtime_message"),
            ["this owner has no step writes"]
        );
        assert_eq!(warning.field("worker_session_id"), ["session-1"]);
        assert_eq!(warning.field("run_id"), ["run-a"]);
        // The runtime's reason doesn't take the place of the event's text.
        let message = warning.field("message");
        assert_eq!(message.len(), 1, "one message field: {message:?}");
        assert!(message[0].starts_with("the runtime does not take step writes"));
    }

    #[tokio::test]
    async fn a_runtime_without_the_rpc_warns_with_its_trigger() {
        let (logged, _guard) = capture_logs();
        let queue = ActivationWriteQueue::new(FakeTransport::new(|_, _| Err(unimplemented())));
        queue.submit(scope("run-a"), step("a/1")).await.unwrap();
        let warnings: Vec<Logged> = logged
            .lock()
            .unwrap()
            .iter()
            .filter(|event| event.level == tracing::Level::WARN)
            .cloned()
            .collect();
        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].field("trigger"), ["UNIMPLEMENTED"]);
        assert_eq!(
            warnings[0].field("runtime_message"),
            ["unknown method WriteActivations"]
        );
    }

    #[tokio::test]
    async fn a_decided_write_is_logged_at_info_with_the_decision() {
        let (logged, _guard) = capture_logs();
        let transport = FakeTransport::new(|_, request| {
            let mut response = answer_all(request, |_, _| ActivationWriteOutcome::Decided);
            for result in response.runs.iter_mut().flat_map(|run| &mut run.writes) {
                result.decision = Some(BeginActivationResponse {
                    outcome: BeginActivationOutcome::Wait as i32,
                    ..Default::default()
                });
            }
            Ok(response)
        });
        let queue = ActivationWriteQueue::new(transport);
        let reply = queue.submit(scope("run-a"), step("a/1")).await.unwrap();
        assert_eq!(outcome_of(&reply), ActivationWriteOutcome::Decided);
        let events = logged.lock().unwrap().clone();
        let decided: Vec<&Logged> = events
            .iter()
            .filter(|event| !event.field("decision").is_empty())
            .collect();
        assert_eq!(decided.len(), 1, "{events:?}");
        let event = decided[0];
        assert_eq!(event.level, tracing::Level::INFO);
        assert_eq!(event.field("run_id"), ["run-a"]);
        assert_eq!(event.field("stable_key"), ["a/1"]);
        assert_eq!(event.field("attempt"), ["1"]);
        assert_eq!(event.field("decision"), ["BEGIN_ACTIVATION_OUTCOME_WAIT"]);
        assert!(events
            .iter()
            .all(|event| event.level != tracing::Level::WARN));
    }
}
