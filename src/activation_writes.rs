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
//! with the same bytes, and a write whose caller stopped waiting is dropped
//! before it is sent. When the runtime doesn't
//! serve the RPC the queue answers [`ActivationWriteReply::Unsupported`] for
//! the rest of the worker session, and the caller records the step with the
//! classic calls instead.

use std::collections::{HashMap, VecDeque};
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

use crate::client::{EngineClient, ACTIVATION_WRITES_V1_CAPABILITY};
use crate::error::{ErrorCode, Result, SdkError};
use crate::pb::{
    ActivationKind, ActivationRecoveryPolicy, ActivationWrite, ActivationWriteOutcome,
    ActivationWriteResult, BeginActivationOutcome, BeginActivationRequest, RunActivationWrites,
    WriteActivationsRequest, WriteActivationsResponse,
};

/// Set to `classic` to record every step with `BeginActivation` and the
/// settlement calls, and to stop advertising `activation_writes_v1`.
pub const ACTIVATION_WRITES_ENV: &str = "AGNT5_ACTIVATION_WRITES";
/// Assignment metadata the runtime sets when the run had no activation when
/// it was assigned.
pub const META_ACTIVATIONS_RECORDED: &str = "activations_recorded";
pub const ACTIVATIONS_RECORDED_NONE: &str = "none";

/// Whether `AGNT5_ACTIVATION_WRITES=classic` turned step writes off.
pub fn activation_writes_disabled() -> bool {
    classic_requested(std::env::var(ACTIVATION_WRITES_ENV).ok().as_deref())
}

fn classic_requested(value: Option<&str>) -> bool {
    value.is_some_and(|value| value.trim().eq_ignore_ascii_case("classic"))
}

/// Whether this job may record steps with writes: the session negotiated
/// `activation_writes_v1` (the worker stamps it on the dispatch metadata as
/// `"true"`), the assignment says the run had nothing recorded, and the kill
/// switch is off. A run that is not fresh, such as a retry after a lost
/// lease, keeps the classic calls, because its steps may already be done.
pub fn job_uses_activation_writes(metadata: &HashMap<String, String>) -> bool {
    !activation_writes_disabled()
        && metadata
            .get(ACTIVATION_WRITES_V1_CAPABILITY)
            .is_some_and(|value| value == "true")
        && assignment_has_nothing_recorded(metadata)
}

/// Whether the assignment carries the runtime's "nothing recorded" mark.
pub fn assignment_has_nothing_recorded(metadata: &HashMap<String, String>) -> bool {
    metadata
        .get(META_ACTIVATIONS_RECORDED)
        .is_some_and(|value| value == ACTIVATIONS_RECORDED_NONE)
}

/// Whether the runtime accepts a write for this step: an ordinary step whose
/// rerun is safe, with no child linkage, confirmation or model bounds.
pub fn step_write_eligible(begin: &BeginActivationRequest) -> bool {
    begin.kind == ActivationKind::Step as i32
        && matches!(
            ActivationRecoveryPolicy::try_from(begin.recovery_policy),
            Ok(ActivationRecoveryPolicy::DurableSteps | ActivationRecoveryPolicy::IdempotentRetry)
        )
        && begin.child.is_none()
        && !begin.requires_confirmation
        && begin.model_bounds.is_none()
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

#[derive(Debug, Clone)]
pub struct ActivationWriteQueueConfig {
    /// The most writes one call carries.
    pub max_writes_per_call: usize,
    /// The most encoded write bytes one call carries. A single write larger
    /// than this goes in a call of its own.
    pub max_bytes_per_call: usize,
    /// How many calls a write is sent in before the queue gives up and
    /// reports an unknown outcome.
    pub max_attempts: u32,
    /// The most calls in flight at once. Each run is in at most one; a
    /// bound keeps writes batching under load instead of each going alone.
    pub max_calls_in_flight: usize,
    /// A resend waits this long for each send the write has had, times a
    /// random factor between 0.5 and 1.5.
    pub backoff_per_send: Duration,
    /// How long a call may go unanswered before its writes are treated as
    /// possibly written and sent again.
    pub call_timeout: Duration,
}

impl Default for ActivationWriteQueueConfig {
    fn default() -> Self {
        Self {
            max_writes_per_call: 256,
            max_bytes_per_call: 1 << 20,
            max_attempts: 20,
            max_calls_in_flight: 8,
            backoff_per_send: Duration::from_millis(100),
            call_timeout: Duration::from_secs(30),
        }
    }
}

struct Submission {
    scope: RunWriteScope,
    write: ActivationWrite,
    reply: oneshot::Sender<Result<ActivationWriteReply>>,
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

/// The shared write queue. Cheap to clone; clones feed the same driver.
#[derive(Clone)]
pub struct ActivationWriteQueue {
    sender: mpsc::UnboundedSender<Submission>,
    off: SessionsOff,
}

impl ActivationWriteQueue {
    /// Start a queue whose driver runs on the current Tokio runtime.
    pub fn new(transport: Arc<dyn ActivationWriteTransport>) -> Self {
        Self::with_config(transport, ActivationWriteQueueConfig::default())
    }

    pub fn with_config(
        transport: Arc<dyn ActivationWriteTransport>,
        config: ActivationWriteQueueConfig,
    ) -> Self {
        let (sender, receiver) = mpsc::unbounded_channel();
        let off = SessionsOff::default();
        tokio::spawn(
            Driver {
                transport,
                config,
                receiver: Some(receiver),
                off: off.clone(),
                runs: Vec::new(),
                calls: FuturesUnordered::new(),
            }
            .run(),
        );
        Self { sender, off }
    }

    /// Whether the runtime said it doesn't take step writes, for any worker
    /// session of this queue.
    pub fn is_unsupported(&self) -> bool {
        !self
            .off
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .is_empty()
    }

    /// Whether the runtime said it doesn't take step writes from this worker
    /// session. Once it has, every write of the session answers
    /// `Unsupported` without a call.
    pub fn is_unsupported_for(&self, worker_session_id: &str) -> bool {
        writes_off_for(&self.off, worker_session_id).is_some()
    }

    /// Queue one write and wait for its result. A run's writes are sent in
    /// the order they are submitted.
    pub async fn submit(
        &self,
        scope: RunWriteScope,
        write: ActivationWrite,
    ) -> Result<ActivationWriteReply> {
        if let Some(message) = writes_off_for(&self.off, &scope.worker_session_id) {
            return Ok(ActivationWriteReply::Unsupported {
                message,
                maybe_written: false,
            });
        }
        let (reply, answer) = oneshot::channel();
        self.sender
            .send(Submission {
                scope,
                write,
                reply,
            })
            .map_err(|_| closed())?;
        answer.await.map_err(|_| closed())?
    }
}

/// A write the queue gave up on: it may or may not have been written.
fn unknown_outcome(scope: &RunWriteScope, pending: &Pending) -> SdkError {
    let stable_key = pending
        .write
        .begin
        .as_ref()
        .map(|begin| begin.stable_key.as_str())
        .unwrap_or_default();
    let message = format!(
        "WriteActivations did not settle step `{stable_key}` of run `{}` after {} attempts \
         (last cause: {}); it may have been written: {}",
        scope.run_id,
        pending.sent,
        if pending.last_cause.is_empty() {
            "none"
        } else {
            &pending.last_cause
        },
        if pending.maybe_written { "yes" } else { "no" },
    );
    SdkError::Activation {
        message,
        code: ErrorCode::UnknownOutcome,
        activation_id: None,
        attempt: Some(pending.write.attempt).filter(|attempt| *attempt > 0),
    }
}

fn closed() -> SdkError {
    SdkError::Activation {
        message: "the activation write queue stopped".to_string(),
        code: ErrorCode::UnknownOutcome,
        activation_id: None,
        attempt: None,
    }
}

struct Pending {
    write: ActivationWrite,
    reply: oneshot::Sender<Result<ActivationWriteReply>>,
    /// Calls this write has been in.
    sent: u32,
    /// A call may have written it: the runtime answered `RETRY`, or the call
    /// got no answer. Its caller is told so if it has to fall back to the
    /// classic calls.
    maybe_written: bool,
    /// Why the last send didn't settle it, for an unknown-outcome error.
    last_cause: String,
}

impl Pending {
    fn unsupported(self, message: &str) {
        let _ = self.reply.send(Ok(ActivationWriteReply::Unsupported {
            message: message.to_string(),
            maybe_written: self.maybe_written,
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
    /// Not sent: a call split in two found an earlier write of the run
    /// unsettled, so the run's later writes wait, as `NOT_ATTEMPTED` ones do.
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
            let wake = self
                .runs
                .iter()
                .filter(|run| !run.in_flight && !run.writes.is_empty())
                .filter_map(|run| run.not_before)
                .min();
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
            sent: 0,
            maybe_written: false,
            last_cause: String::new(),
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
            for (mut pending, answer) in run.writes.into_iter().zip(answers) {
                if !matches!(answer, Answer::NotSent) {
                    pending.sent += 1;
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
                                pending.maybe_written = true;
                                pending.last_cause = format!("RETRY: {}", result.message);
                                again.push_back(pending);
                            }
                        }
                    }
                    Answer::Lost(cause) => {
                        pending.maybe_written = true;
                        pending.last_cause = cause;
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
        let mut keep = VecDeque::new();
        for pending in again {
            if pending.sent >= self.config.max_attempts {
                let error = unknown_outcome(&scope, &pending);
                let _ = pending.reply.send(Err(error));
            } else {
                keep.push_back(pending);
            }
        }
        if keep.is_empty() {
            return;
        }
        let sent = keep.iter().map(|pending| pending.sent).max().unwrap_or(1);
        // Runs that failed together don't come back together.
        let backoff = self
            .config
            .backoff_per_send
            .saturating_mul(sent.max(1))
            .mul_f64(rand::rng().random_range(0.5..=1.5));
        run.not_before = Some(Instant::now() + backoff);
        for pending in keep.into_iter().rev() {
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
                message,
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
    let answers = call_answers(transport, timeout, session, writes).await;
    (runs, answers)
}

/// Send one call and say what became of each write, run by run.
///
/// A call of more than one write that the runtime or the transport finds
/// too large (`OUT_OF_RANGE` or `RESOURCE_EXHAUSTED`) wrote nothing: it is
/// split in half and the halves go one after the other, so a run cut in two
/// still reaches the runtime in order.
fn call_answers(
    transport: Arc<dyn ActivationWriteTransport>,
    timeout: Duration,
    session: String,
    runs: Vec<(RunWriteScope, Vec<ActivationWrite>)>,
) -> BoxFuture<'static, Vec<Vec<Answer>>> {
    Box::pin(async move {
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
        match tokio::time::timeout(timeout, transport.write_activations(request)).await {
            Err(_) => every(Answer::Lost(format!(
                "no answer within {} ms",
                timeout.as_millis()
            ))),
            Ok(Ok(response)) => answers_from(&runs, response),
            Ok(Err(status))
                if total > 1
                    && matches!(
                        status.code(),
                        tonic::Code::OutOfRange | tonic::Code::ResourceExhausted
                    ) =>
            {
                split_call(transport, timeout, session, runs, total).await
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
                    && crate::client::is_retryable_engine_status(&status) =>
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
    timeout: Duration,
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
    let first_answers = call_answers(transport.clone(), timeout, session.clone(), first.1).await;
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
        let second_answers = call_answers(transport, timeout, session, sent.1).await;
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
    use crate::pb::{activation_write, CompleteActivationRequest, RunActivationWriteResults};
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
        assert!(queue.is_unsupported());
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
        assert!(queue.is_unsupported());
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
        assert!(queue.is_unsupported());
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
                max_attempts: 3,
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
        assert!(queue.is_unsupported());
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

    #[tokio::test(start_paused = true)]
    async fn a_write_that_never_settles_reports_an_unknown_outcome() {
        let transport = FakeTransport::new(|_, request| {
            Ok(answer_all(request, |_, _| ActivationWriteOutcome::Retry))
        });
        let queue = ActivationWriteQueue::with_config(
            transport.clone(),
            ActivationWriteQueueConfig {
                max_attempts: 3,
                ..Default::default()
            },
        );
        let error = queue
            .submit(scope("run-a"), step("a/1"))
            .await
            .expect_err("gives up after its attempts");
        assert_eq!(error.code(), ErrorCode::UnknownOutcome);
        assert_eq!(transport.calls().len(), 3);
        let message = error.to_string();
        for part in [
            "run-a",
            "`a/1`",
            "after 3 attempts",
            "last cause: RETRY",
            "may have been written: yes",
        ] {
            assert!(message.contains(part), "{part:?} missing from {message:?}");
        }
    }

    #[test]
    fn the_kill_switch_and_the_assignment_mark_decide_whether_a_job_writes() {
        assert!(classic_requested(Some("classic")));
        assert!(classic_requested(Some(" CLASSIC ")));
        assert!(!classic_requested(Some("")));
        assert!(!classic_requested(None));

        let mut metadata = HashMap::from([
            (
                ACTIVATION_WRITES_V1_CAPABILITY.to_string(),
                "true".to_string(),
            ),
            (
                META_ACTIVATIONS_RECORDED.to_string(),
                ACTIVATIONS_RECORDED_NONE.to_string(),
            ),
        ]);
        assert!(assignment_has_nothing_recorded(&metadata));
        assert_eq!(
            job_uses_activation_writes(&metadata),
            !activation_writes_disabled()
        );
        metadata.remove(META_ACTIVATIONS_RECORDED);
        assert!(!job_uses_activation_writes(&metadata));
        metadata.insert(
            META_ACTIVATIONS_RECORDED.to_string(),
            ACTIVATIONS_RECORDED_NONE.to_string(),
        );
        metadata.remove(ACTIVATION_WRITES_V1_CAPABILITY);
        assert!(!job_uses_activation_writes(&metadata));
    }

    #[test]
    fn only_ordinary_rerun_safe_steps_are_written() {
        let mut begin = step("a/1").begin.unwrap();
        assert!(step_write_eligible(&begin));
        begin.recovery_policy = ActivationRecoveryPolicy::UnknownOutcome as i32;
        assert!(!step_write_eligible(&begin));
        begin.recovery_policy = ActivationRecoveryPolicy::IdempotentRetry as i32;
        begin.kind = ActivationKind::Tool as i32;
        assert!(!step_write_eligible(&begin));
        begin.kind = ActivationKind::Step as i32;
        begin.requires_confirmation = true;
        assert!(!step_write_eligible(&begin));
    }
}
