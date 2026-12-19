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
//! run of the worker submits to one queue; the queue sends whatever is
//! waiting in one `WriteActivations` call, keeps one call in flight, keeps
//! each run's writes in order, and sends a write the runtime asks to retry
//! again with the same bytes. When the runtime doesn't serve the RPC the
//! queue answers [`ActivationWriteReply::Unsupported`] from then on, and the
//! caller records the step with the classic calls instead.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

use crate::client::{EngineClient, ACTIVATION_WRITES_V1_CAPABILITY};
use crate::error::{ErrorCode, Result, SdkError};
use crate::pb::{
    ActivationKind, ActivationRecoveryPolicy, ActivationWrite, ActivationWriteOutcome,
    ActivationWriteResult, BeginActivationRequest, RunActivationWrites, WriteActivationsRequest,
    WriteActivationsResponse,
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
    /// The runtime doesn't take step writes. Nothing was written: record the
    /// step with the classic calls.
    Unsupported(String),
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
/// per call, or every later call would reconnect again. The queue has one
/// call in flight at a time, so the lock is never contended. Each call is one
/// attempt: the queue does the retrying, so it knows which writes an
/// unanswered attempt may have written.
#[async_trait]
impl ActivationWriteTransport for tokio::sync::Mutex<EngineClient> {
    async fn write_activations(
        &self,
        request: WriteActivationsRequest,
    ) -> std::result::Result<WriteActivationsResponse, tonic::Status> {
        self.lock().await.write_activations_once(request).await
    }
}

#[derive(Debug, Clone)]
pub struct ActivationWriteQueueConfig {
    /// The most writes one call carries.
    pub max_writes_per_call: usize,
    /// How many times a write the runtime asks to retry is sent before the
    /// queue gives up and reports an unknown outcome.
    pub max_attempts: u32,
    /// The wait before the first resend; it doubles up to `max_backoff`.
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
}

impl Default for ActivationWriteQueueConfig {
    fn default() -> Self {
        Self {
            max_writes_per_call: 512,
            max_attempts: 20,
            initial_backoff: Duration::from_millis(25),
            max_backoff: Duration::from_secs(1),
        }
    }
}

struct Submission {
    scope: RunWriteScope,
    write: ActivationWrite,
    reply: oneshot::Sender<Result<ActivationWriteReply>>,
}

/// The shared write queue. Cheap to clone; clones feed the same driver.
#[derive(Clone)]
pub struct ActivationWriteQueue {
    sender: mpsc::UnboundedSender<Submission>,
    unsupported: Arc<AtomicBool>,
    /// Writes are off and none an earlier call may have written is left, so
    /// a submission can be answered `Unsupported` without the driver.
    drained: Arc<AtomicBool>,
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
        let unsupported = Arc::new(AtomicBool::new(false));
        let drained = Arc::new(AtomicBool::new(false));
        tokio::spawn(
            Driver {
                transport,
                config,
                receiver,
                unsupported: unsupported.clone(),
                drained: drained.clone(),
                runs: Vec::new(),
                held: Vec::new(),
                stop_message: String::new(),
            }
            .run(),
        );
        Self {
            sender,
            unsupported,
            drained,
        }
    }

    /// Whether the runtime said it doesn't take step writes. Once it has,
    /// every submission answers `Unsupported` without a call, after any
    /// earlier write of its run that may have been written is settled.
    pub fn is_unsupported(&self) -> bool {
        self.unsupported.load(Ordering::Acquire)
    }

    /// Queue one write and wait for its result. A run's writes are sent in
    /// the order they are submitted.
    pub async fn submit(
        &self,
        scope: RunWriteScope,
        write: ActivationWrite,
    ) -> Result<ActivationWriteReply> {
        if self.drained.load(Ordering::Acquire) {
            return Ok(ActivationWriteReply::Unsupported(
                "the runtime does not take activation writes".to_string(),
            ));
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

/// A write that may or may not have been written.
fn unknown_outcome(pending: &Pending, message: &str) -> SdkError {
    SdkError::Activation {
        message: message.to_string(),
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
    /// failed without an answer. Such a write is never told `Unsupported`,
    /// which would tell its caller nothing was written.
    maybe_written: bool,
}

struct RunQueue {
    scope: RunWriteScope,
    writes: VecDeque<Pending>,
    /// A run whose write the runtime asked to resend waits until then.
    not_before: Option<Instant>,
}

struct Driver {
    transport: Arc<dyn ActivationWriteTransport>,
    config: ActivationWriteQueueConfig,
    receiver: mpsc::UnboundedReceiver<Submission>,
    unsupported: Arc<AtomicBool>,
    drained: Arc<AtomicBool>,
    /// Runs with writes waiting, in the order they first had one.
    runs: Vec<RunQueue>,
    /// Submissions made after writes turned off, to a run with a write a
    /// call may have written. Each is answered `Unsupported` once that run
    /// has nothing left to send, so the classic calls can't overtake it.
    held: Vec<(RunWriteScope, oneshot::Sender<Result<ActivationWriteReply>>)>,
    stop_message: String,
}

impl Driver {
    async fn run(mut self) {
        loop {
            if self.runs.is_empty() {
                match self.receiver.recv().await {
                    Some(submission) => self.accept(submission),
                    None => return,
                }
            }
            // Everything that arrived while the last call was in flight goes
            // in the next one.
            while let Ok(submission) = self.receiver.try_recv() {
                self.accept(submission);
            }
            let now = Instant::now();
            let ready = self
                .runs
                .iter()
                .any(|run| run.not_before.is_none_or(|at| at <= now));
            if !ready {
                let wake = self
                    .runs
                    .iter()
                    .filter_map(|run| run.not_before)
                    .min()
                    .unwrap_or(now);
                tokio::select! {
                    submission = self.receiver.recv() => match submission {
                        Some(submission) => self.accept(submission),
                        None if self.runs.is_empty() => return,
                        None => tokio::time::sleep_until(wake).await,
                    },
                    _ = tokio::time::sleep_until(wake) => {}
                }
                continue;
            }
            self.send_one_call(now).await;
            self.release_held();
        }
    }

    /// Answer the held submissions whose run has nothing left to send.
    fn release_held(&mut self) {
        if !self.unsupported.load(Ordering::Acquire) {
            return;
        }
        let runs = &self.runs;
        let (waiting, ready): (Vec<_>, Vec<_>) = std::mem::take(&mut self.held)
            .into_iter()
            .partition(|(scope, _)| runs.iter().any(|run| run.scope == *scope));
        self.held = waiting;
        for (_, reply) in ready {
            let _ = reply.send(Ok(ActivationWriteReply::Unsupported(
                self.stop_message.clone(),
            )));
        }
        if self.runs.is_empty() && self.held.is_empty() {
            self.drained.store(true, Ordering::Release);
        }
    }

    fn accept(&mut self, submission: Submission) {
        if self.unsupported.load(Ordering::Acquire) {
            if self.runs.iter().any(|run| run.scope == submission.scope) {
                self.held.push((submission.scope, submission.reply));
            } else {
                let _ = submission.reply.send(Ok(ActivationWriteReply::Unsupported(
                    self.stop_message.clone(),
                )));
            }
            return;
        }
        let pending = Pending {
            write: submission.write,
            reply: submission.reply,
            sent: 0,
            maybe_written: false,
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
            }),
        }
    }

    async fn send_one_call(&mut self, now: Instant) {
        // One call names one worker session: take the session of the oldest
        // ready run, and every ready run of that session, up to the limit.
        let Some(session) = self
            .runs
            .iter()
            .find(|run| run.not_before.is_none_or(|at| at <= now))
            .map(|run| run.scope.worker_session_id.clone())
        else {
            return;
        };
        let mut budget = self.config.max_writes_per_call.max(1);
        let mut taken: Vec<RunQueue> = Vec::new();
        let mut kept: Vec<RunQueue> = Vec::with_capacity(self.runs.len());
        for mut run in std::mem::take(&mut self.runs) {
            let ready = run.not_before.is_none_or(|at| at <= now)
                && run.scope.worker_session_id == session
                && budget > 0;
            if !ready {
                kept.push(run);
                continue;
            }
            let count = run.writes.len().min(budget);
            budget -= count;
            let rest = run.writes.split_off(count);
            if !rest.is_empty() {
                kept.push(RunQueue {
                    scope: run.scope.clone(),
                    writes: rest,
                    not_before: None,
                });
            }
            run.not_before = None;
            taken.push(run);
        }
        self.runs = kept;

        let request = WriteActivationsRequest {
            worker_session_id: session,
            runs: taken
                .iter()
                .map(|run| RunActivationWrites {
                    project_id: run.scope.project_id.clone(),
                    run_id: run.scope.run_id.clone(),
                    run_authority: run.scope.run_authority.clone(),
                    lease_authority: run.scope.lease_authority.clone(),
                    writes: run
                        .writes
                        .iter()
                        .map(|pending| pending.write.clone())
                        .collect(),
                })
                .collect(),
        };
        for run in &mut taken {
            for pending in &mut run.writes {
                pending.sent += 1;
            }
        }
        match self.transport.write_activations(request).await {
            Ok(response) => self.settle(taken, response),
            Err(status) if status.code() == tonic::Code::Unimplemented => {
                self.stop_taking_writes(taken, status.message());
            }
            // A status with typed details is the runtime's answer, as the
            // client's own retry treats it: it goes to the caller below.
            Err(status)
                if status.details().is_empty()
                    && crate::client::is_retryable_engine_status(&status) =>
            {
                // The call's outcome is unknown: send the same writes again.
                for mut run in taken {
                    for pending in &mut run.writes {
                        pending.maybe_written = true;
                    }
                    self.resend(run);
                }
            }
            Err(status) => {
                for run in taken {
                    for pending in run.writes {
                        let _ = pending.reply.send(Err(
                            crate::runtime_adapter::activation_status_error(
                                "WriteActivations",
                                status.clone(),
                            ),
                        ));
                    }
                }
            }
        }
    }

    fn settle(&mut self, taken: Vec<RunQueue>, response: WriteActivationsResponse) {
        let mut answers = response.runs.into_iter();
        // Runs the runtime answered UNSUPPORTED. Writes turn off only once
        // every run of the call is settled or queued again, so each run's
        // unsettled writes are in place when the order is checked.
        let mut stopped: Option<String> = None;
        let mut unsupported_runs = Vec::new();
        for run in taken {
            let answer = answers
                .next()
                .filter(|answer| answer.run_id == run.scope.run_id);
            let mut results = answer
                .map(|answer| answer.writes)
                .unwrap_or_default()
                .into_iter();
            let mut again = VecDeque::new();
            let mut unsupported = None;
            for mut pending in run.writes {
                let Some(result) = results.next() else {
                    pending.maybe_written = true;
                    again.push_back(pending);
                    continue;
                };
                match ActivationWriteOutcome::try_from(result.outcome) {
                    Ok(
                        ActivationWriteOutcome::Written
                        | ActivationWriteOutcome::Replayed
                        | ActivationWriteOutcome::Decided
                        | ActivationWriteOutcome::Refused,
                    ) => {
                        let _ = pending
                            .reply
                            .send(Ok(ActivationWriteReply::Result(Box::new(result))));
                    }
                    Ok(ActivationWriteOutcome::Unsupported) => {
                        unsupported.get_or_insert(result.message.clone());
                        let reply = if pending.maybe_written {
                            // An earlier call may have written it.
                            Err(unknown_outcome(&pending, &result.message))
                        } else {
                            Ok(ActivationWriteReply::Unsupported(result.message))
                        };
                        let _ = pending.reply.send(reply);
                    }
                    // NOT_ATTEMPTED: nothing was tried, so nothing written.
                    Ok(ActivationWriteOutcome::NotAttempted) => again.push_back(pending),
                    // RETRY and anything this SDK doesn't know yet: the write
                    // goes again, unchanged and in order, and may already be
                    // written.
                    _ => {
                        pending.maybe_written = true;
                        again.push_back(pending);
                    }
                }
            }
            if let Some(message) = unsupported {
                stopped.get_or_insert(message);
                unsupported_runs.push(RunQueue {
                    scope: run.scope,
                    writes: again,
                    not_before: None,
                });
                continue;
            }
            if !again.is_empty() {
                self.resend(RunQueue {
                    scope: run.scope,
                    writes: again,
                    not_before: None,
                });
            }
        }
        if let Some(message) = stopped {
            self.stop_taking_writes(unsupported_runs, &message);
        }
    }

    /// Put a run's unanswered writes back at the head of its queue, ahead of
    /// anything it submitted since, to go again after a backoff.
    fn resend(&mut self, mut run: RunQueue) {
        let mut exhausted = Vec::new();
        let mut keep = VecDeque::new();
        for pending in run.writes.drain(..) {
            if pending.sent >= self.config.max_attempts {
                exhausted.push(pending);
            } else {
                keep.push_back(pending);
            }
        }
        for pending in exhausted {
            let message = format!(
                "WriteActivations did not settle the write after {} attempts",
                pending.sent
            );
            let error = unknown_outcome(&pending, &message);
            let _ = pending.reply.send(Err(error));
        }
        if keep.is_empty() {
            return;
        }
        let sent = keep.iter().map(|pending| pending.sent).max().unwrap_or(1);
        let backoff = self
            .config
            .initial_backoff
            .saturating_mul(1u32 << sent.saturating_sub(1).min(16))
            .min(self.config.max_backoff);
        let not_before = Some(Instant::now() + backoff);
        match self
            .runs
            .iter_mut()
            .find(|queued| queued.scope == run.scope)
        {
            Some(queued) => {
                for pending in keep.into_iter().rev() {
                    queued.writes.push_front(pending);
                }
                queued.not_before = not_before;
            }
            None => self.runs.insert(
                0,
                RunQueue {
                    scope: run.scope,
                    writes: keep,
                    not_before,
                },
            ),
        }
    }

    /// The runtime doesn't serve step writes: take no more, and answer
    /// `Unsupported`, so the caller uses the classic calls, to every write no
    /// call may have written.
    ///
    /// A write an earlier call may have written keeps being sent with the
    /// same bytes until the runtime settles it or its attempts run out, and so
    /// does every later write of its run, to keep the run's order.
    fn stop_taking_writes(&mut self, taken: Vec<RunQueue>, message: &str) {
        if !self.unsupported.swap(true, Ordering::AcqRel) {
            self.stop_message = message.to_string();
        }
        // A run split over the call and the queue is one run again here, its
        // sent writes first, so the order check sees all of it.
        let mut runs: Vec<RunQueue> = Vec::new();
        for run in taken.into_iter().chain(std::mem::take(&mut self.runs)) {
            match runs.iter_mut().find(|merged| merged.scope == run.scope) {
                Some(merged) => merged.writes.extend(run.writes),
                None => runs.push(run),
            }
        }
        for mut run in runs {
            let first_unsettled = run
                .writes
                .iter()
                .position(|pending| pending.maybe_written)
                .unwrap_or(run.writes.len());
            let unsettled = run.writes.split_off(first_unsettled);
            for pending in run.writes {
                let _ = pending
                    .reply
                    .send(Ok(ActivationWriteReply::Unsupported(message.to_string())));
            }
            if !unsettled.is_empty() {
                self.resend(RunQueue {
                    scope: run.scope,
                    writes: unsettled,
                    not_before: None,
                });
            }
        }
        // Submissions made while the call was in flight go behind their
        // run's retained writes, like any made from now on.
        while let Ok(submission) = self.receiver.try_recv() {
            self.accept(submission);
        }
        self.release_held();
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

    fn scope(run_id: &str) -> RunWriteScope {
        RunWriteScope {
            worker_session_id: "session-1".to_string(),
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

    fn outcome_of(reply: &ActivationWriteReply) -> ActivationWriteOutcome {
        match reply {
            ActivationWriteReply::Result(result) => {
                ActivationWriteOutcome::try_from(result.outcome).unwrap()
            }
            ActivationWriteReply::Unsupported(_) => ActivationWriteOutcome::Unsupported,
        }
    }

    #[tokio::test]
    async fn writes_from_two_runs_go_in_one_call() {
        let transport = FakeTransport::new(|_, request| {
            Ok(answer_all(request, |_, _| ActivationWriteOutcome::Written))
        });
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
        let keys = |request: &WriteActivationsRequest| -> Vec<String> {
            request.runs[0]
                .writes
                .iter()
                .map(|write| write.begin.as_ref().unwrap().stable_key.clone())
                .collect()
        };
        assert_eq!(keys(&calls[0]), ["a/1", "a/2"]);
        assert_eq!(keys(&calls[1]), ["a/1", "a/2"]);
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

    #[tokio::test]
    async fn a_runtime_without_the_rpc_sends_every_write_to_the_classic_calls() {
        let transport = FakeTransport::new(|_, _| {
            Err(tonic::Status::unimplemented(
                "unknown method WriteActivations",
            ))
        });
        let queue = ActivationWriteQueue::new(transport.clone());
        let reply = queue.submit(scope("run-a"), step("a/1")).await.unwrap();
        assert!(matches!(reply, ActivationWriteReply::Unsupported(_)));
        assert!(queue.is_unsupported());
        let again = queue.submit(scope("run-b"), step("b/1")).await.unwrap();
        assert!(matches!(again, ActivationWriteReply::Unsupported(_)));
        assert_eq!(transport.calls().len(), 1, "no call after UNIMPLEMENTED");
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
        assert!(matches!(reply, ActivationWriteReply::Unsupported(_)));
        assert!(queue.is_unsupported());
    }

    /// One call: run A's write comes back `RETRY`, run B's `UNSUPPORTED`.
    /// B was not written, so it goes to the classic calls. A may have been
    /// written, so it goes again until the runtime settles it.
    #[tokio::test(start_paused = true)]
    async fn an_unsupported_run_leaves_another_runs_retry_in_flight() {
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
        assert!(matches!(b.unwrap(), ActivationWriteReply::Unsupported(_)));
        assert_eq!(outcome_of(&a.unwrap()), ActivationWriteOutcome::Written);
        let calls = transport.calls();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].runs.len(), 2, "both runs went in the first call");
        assert_eq!(calls[1].runs, calls[0].runs[..1], "A again, same bytes");
        assert!(queue.is_unsupported());
    }

    /// A run split by the call size: its first write is unsettled when the
    /// runtime turns out not to serve the RPC. Its second write must not go
    /// to the classic calls before the first is settled.
    #[tokio::test(start_paused = true)]
    async fn a_split_run_keeps_its_order_when_writes_turn_off() {
        let transport = FakeTransport::new(|call, request| {
            if call == 0 {
                Ok(answer_all(request, |_, _| ActivationWriteOutcome::Retry))
            } else {
                Err(tonic::Status::unimplemented(
                    "unknown method WriteActivations",
                ))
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
        let order = Mutex::new(Vec::new());
        let (first, second) = tokio::join!(
            async {
                let reply = queue.submit(scope("run-a"), step("a/1")).await;
                order.lock().unwrap().push("first");
                reply
            },
            async {
                let reply = queue.submit(scope("run-a"), step("a/2")).await;
                order.lock().unwrap().push("second");
                reply
            },
        );
        assert_eq!(
            first
                .expect_err("the first call may have written it")
                .code(),
            ErrorCode::UnknownOutcome
        );
        assert!(matches!(
            second.unwrap(),
            ActivationWriteReply::Unsupported(_)
        ));
        assert_eq!(*order.lock().unwrap(), ["first", "second"]);
    }

    /// One call: run B is answered `UNSUPPORTED` before run A's `RETRY`,
    /// and A's second write waits behind the call size. That second write
    /// must not go to the classic calls before A's first is settled.
    #[tokio::test(start_paused = true)]
    async fn a_later_runs_retry_is_queued_before_writes_turn_off() {
        let transport = FakeTransport::new(|call, request| {
            if call == 0 {
                Ok(answer_all(request, |run_id, _| {
                    if run_id == "run-b" {
                        ActivationWriteOutcome::Unsupported
                    } else {
                        ActivationWriteOutcome::Retry
                    }
                }))
            } else {
                Err(tonic::Status::unimplemented(
                    "unknown method WriteActivations",
                ))
            }
        });
        let queue = ActivationWriteQueue::with_config(
            transport.clone(),
            ActivationWriteQueueConfig {
                max_writes_per_call: 2,
                max_attempts: 3,
                ..Default::default()
            },
        );
        let order = Mutex::new(Vec::new());
        let submit = |run: &'static str, key: &'static str| {
            let queue = queue.clone();
            let order = &order;
            async move {
                let reply = queue.submit(scope(run), step(key)).await;
                order.lock().unwrap().push(key);
                reply
            }
        };
        let (b1, a1, a2) = tokio::join!(
            submit("run-b", "b/1"),
            submit("run-a", "a/1"),
            submit("run-a", "a/2"),
        );
        assert!(matches!(b1.unwrap(), ActivationWriteReply::Unsupported(_)));
        assert_eq!(
            a1.expect_err("a/1 may have been written").code(),
            ErrorCode::UnknownOutcome
        );
        assert!(matches!(a2.unwrap(), ActivationWriteReply::Unsupported(_)));
        let order = order.lock().unwrap();
        let position = |key| order.iter().position(|done| *done == key).unwrap();
        assert!(position("a/1") < position("a/2"), "order: {order:?}");
        assert_eq!(
            transport.calls()[0].runs.len(),
            2,
            "b/1 and a/1 in the first call"
        );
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
    /// call answers A `RETRY` and B `UNSUPPORTED`. A's second write must not
    /// go to the classic calls before its first is settled.
    #[tokio::test(start_paused = true)]
    async fn a_write_submitted_during_the_call_waits_behind_its_run() {
        let inner = FakeTransport::new(|call, request| {
            if call == 0 {
                Ok(answer_all(request, |run_id, _| {
                    if run_id == "run-b" {
                        ActivationWriteOutcome::Unsupported
                    } else {
                        ActivationWriteOutcome::Retry
                    }
                }))
            } else {
                Err(tonic::Status::unimplemented(
                    "unknown method WriteActivations",
                ))
            }
        });
        let transport = Arc::new(GatedTransport {
            inner: inner.clone(),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        });
        let queue = ActivationWriteQueue::with_config(
            transport.clone(),
            ActivationWriteQueueConfig {
                max_attempts: 3,
                ..Default::default()
            },
        );
        let order = Mutex::new(Vec::new());
        let submit = |run: &'static str, key: &'static str| {
            let queue = queue.clone();
            let order = &order;
            async move {
                let reply = queue.submit(scope(run), step(key)).await;
                order.lock().unwrap().push(key);
                reply
            }
        };
        let late = async {
            transport.entered.notified().await;
            let mut second = Box::pin(submit("run-a", "a/2"));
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
        let (b1, a1, a2) = tokio::join!(submit("run-b", "b/1"), submit("run-a", "a/1"), late);
        assert!(matches!(b1.unwrap(), ActivationWriteReply::Unsupported(_)));
        assert_eq!(
            a1.expect_err("a/1 may have been written").code(),
            ErrorCode::UnknownOutcome
        );
        assert!(matches!(a2.unwrap(), ActivationWriteReply::Unsupported(_)));
        {
            let order = order.lock().unwrap();
            let position = |key| order.iter().position(|done| *done == key).unwrap();
            assert!(position("a/1") < position("a/2"), "order: {order:?}");
        }
        assert_eq!(
            inner.calls()[0].runs.len(),
            2,
            "b/1 and a/1 in the first call"
        );
        // Nothing is left behind an unsettled write: answered without a call.
        let calls = inner.calls().len();
        assert!(matches!(
            queue.submit(scope("run-a"), step("a/3")).await.unwrap(),
            ActivationWriteReply::Unsupported(_)
        ));
        assert_eq!(inner.calls().len(), calls);
    }

    /// An attempt that failed without an answer may have written; the next
    /// attempt meeting a runtime without the RPC doesn't make it unwritten.
    #[tokio::test(start_paused = true)]
    async fn a_lost_answer_then_unimplemented_has_an_unknown_outcome() {
        let transport = FakeTransport::new(|call, _| {
            if call == 0 {
                Err(tonic::Status::unavailable("connection reset"))
            } else {
                Err(tonic::Status::unimplemented(
                    "unknown method WriteActivations",
                ))
            }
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
            .expect_err("the first attempt may have written it");
        assert_eq!(error.code(), ErrorCode::UnknownOutcome);
        assert!(queue.is_unsupported());
    }

    /// A write an earlier call may have written is never told `Unsupported`:
    /// its caller would run the classic calls for a step already recorded.
    #[tokio::test(start_paused = true)]
    async fn a_retried_write_answered_unsupported_has_an_unknown_outcome() {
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
        let error = queue
            .submit(scope("run-a"), step("a/1"))
            .await
            .expect_err("the first call may have written it");
        assert_eq!(error.code(), ErrorCode::UnknownOutcome);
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
