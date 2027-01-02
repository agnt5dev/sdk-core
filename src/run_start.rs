//! Commits a pulled run's `run.started` before its user code runs.
//!
//! Without this, the first record that says a run started can arrive with its
//! result, so the runtime can't tell a run that is executing from one whose
//! worker died on receipt. Every attempt a pull worker is handed goes through
//! here, resumed ones included, since each one is a new lease.
use super::*;

/// `disabled` turns the start off. Nothing forces it on a runtime that doesn't
/// offer it.
const RUN_STARTED_ON_RECEIPT_ENV: &str = "AGNT5_RUN_STARTED_ON_RECEIPT";

/// The dispatch metadata a language SDK copies onto its own lifecycle records.
/// `assignment_commit_offset` and the lease keys are what the runtime checks a
/// worker's authority with.
const LIFECYCLE_METADATA_KEYS: &[&str] = &[
    "traceparent",
    "tracestate",
    "experiment_id",
    "tenant_id",
    "deployment_id",
    "attempt",
    "max_attempts",
    "component_name",
    "component_type",
    "dispatch_mode",
    "worker_id",
    "worker_session_id",
    "lease_id",
    "lease_attempt",
    "assignment_commit_offset",
];

/// Whether this process may commit starts, read once when the worker is made.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RunStartMode {
    /// Commit only when the session negotiated the capability.
    Negotiated,
    Disabled,
}

impl RunStartMode {
    pub(super) fn from_env() -> Self {
        Self::parse(std::env::var(RUN_STARTED_ON_RECEIPT_ENV).ok().as_deref())
    }

    pub(super) fn parse(value: Option<&str>) -> Self {
        match value
            .map(|value| value.trim().to_ascii_lowercase())
            .as_deref()
        {
            Some("disabled") => Self::Disabled,
            _ => Self::Negotiated,
        }
    }

    /// The capability to offer at registration.
    pub(super) fn advertised(self) -> Option<&'static str> {
        (self != Self::Disabled).then_some(crate::client::RUN_STARTED_ON_RECEIPT_CAPABILITY)
    }

    /// Whether to commit starts under a session. Only its negotiation counts,
    /// so an older runtime always gets the lifecycle it knows.
    pub(super) fn commits(self, negotiated: impl Fn(&str) -> bool) -> bool {
        self != Self::Disabled && negotiated(crate::client::RUN_STARTED_ON_RECEIPT_CAPABILITY)
    }
}

/// What became of a start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum RunStart {
    Committed,
    /// The runtime won't take this record, for its size for example. Every
    /// attempt would send the same one, so the run fails with the reason.
    Refused {
        error: String,
    },
    /// The run is not for this worker to execute, or not any more.
    Dropped {
        reason: &'static str,
        last_error: Option<String>,
    },
}

/// How long a worker keeps extending the lease of a run it can't start. After
/// that it lets the lease run down, still trying, so the run is free for
/// another worker as soon as this one gives up. The protocol has no call that
/// hands a lease back.
pub(super) const RUN_START_EXTENDS_LEASE_FOR: Duration = Duration::from_secs(60);

/// The lease a start is waiting under, as the renewals of it see it.
pub(super) struct StartLease {
    ends: std::sync::Mutex<tokio::time::Instant>,
    /// Renewals stop at this time. None once the wait is over.
    renews_until: std::sync::Mutex<Option<tokio::time::Instant>>,
}

impl StartLease {
    /// `expires_at_ms` is the runtime's expiry for the assignment, or 0.
    pub(super) fn new(expires_at_ms: i64, timeout_ms: i64) -> Arc<Self> {
        let left_ms = if expires_at_ms > 0 {
            expires_at_ms.saturating_sub(current_time_ms())
        } else {
            timeout_ms
        };
        let now = tokio::time::Instant::now();
        Arc::new(Self {
            ends: std::sync::Mutex::new(now + Duration::from_millis(left_ms.max(0) as u64)),
            renews_until: std::sync::Mutex::new(Some(now + RUN_START_EXTENDS_LEASE_FOR)),
        })
    }

    fn ended(&self) -> bool {
        tokio::time::Instant::now() >= *self.ends.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn renewed(&self, expires_at_ms: i64) {
        let left_ms = expires_at_ms.saturating_sub(current_time_ms()).max(0) as u64;
        *self.ends.lock().unwrap_or_else(|e| e.into_inner()) =
            tokio::time::Instant::now() + Duration::from_millis(left_ms);
    }

    fn may_renew(&self) -> bool {
        self.renews_until
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_none_or(|until| tokio::time::Instant::now() < until)
    }

    /// The run is executing: renew its lease for as long as it does.
    pub(super) fn started(&self) {
        *self.renews_until.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }
}

/// Sends a job's lease renewals and keeps its [`StartLease`] up to date.
pub(super) struct StartLeaseRenewal<C> {
    pub(super) client: C,
    pub(super) lease: Arc<StartLease>,
}

#[async_trait::async_trait]
impl<C: LeaseRenewalSender> LeaseRenewalSender for StartLeaseRenewal<C> {
    fn lets_lease_end(&self) -> bool {
        !self.lease.may_renew()
    }

    async fn send_lease_renewal(
        &mut self,
        request: RenewJobLeaseRequest,
    ) -> Result<RenewJobLeaseResponse> {
        if self.lets_lease_end() {
            // The renewal loop asks again, and gives up when the lease ends.
            return Err(SdkError::Timeout {
                message: "run.started is still not committed; letting the lease end".to_string(),
                operation: "RenewJobLease".to_string(),
                duration_ms: None,
            });
        }
        let response = self.client.send_lease_renewal(request).await?;
        if response.renewed {
            self.lease.renewed(response.lease_expires_at_ms);
        }
        Ok(response)
    }
}

#[async_trait::async_trait]
pub(super) trait RunStartSender: Send {
    /// False if the runtime answered without writing the record, which is how
    /// it answers a start for a run that already has its outcome.
    async fn send_run_start(&mut self, record: Record) -> Result<bool>;
}

#[async_trait::async_trait]
impl RunStartSender for WorkerCoordinatorClient {
    async fn send_run_start(&mut self, record: Record) -> Result<bool> {
        Ok(self.append_records_counted(vec![record]).await? > 0)
    }
}

pub(super) struct RunStartRetry {
    pub(super) attempt_timeout: Duration,
    /// The first pause. It doubles up to `max_delay`.
    pub(super) delay: Duration,
    pub(super) max_delay: Duration,
}

pub(super) const RUN_START_RETRY: RunStartRetry = RunStartRetry {
    attempt_timeout: Duration::from_secs(5),
    delay: Duration::from_millis(50),
    max_delay: Duration::from_secs(1),
};

/// How often a waiting start looks for a cancel, a stop or the lease's end.
const RUN_START_CHECK_INTERVAL: Duration = Duration::from_millis(50);

/// How long a start may take before its slot counts as busy and the worker
/// opens another. Usually the commit takes milliseconds and the slot counts
/// once the language runs the job, so a blocked event loop can't claim more.
pub(super) const RUN_START_SLOW_AFTER: Duration = Duration::from_millis(250);

/// The `run.started` a language SDK would have written for this dispatch.
/// The run's correlation id is the first 8 characters of its id in every SDK,
/// which is what the component records that follow name as their parent.
pub(super) fn run_started_record(message: &RuntimeMessage, project_id: &str) -> Option<Record> {
    let Some(crate::pb::runtime_message::MessageData::DispatchComponent(request)) =
        message.message_data.as_ref()
    else {
        return None;
    };
    let timestamp_ns = chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default();
    let correlation_id: String = request.invocation_id.chars().take(8).collect();
    let mut data = serde_json::json!({
        "event_type": "run.started",
        "event_id": uuid::Uuid::new_v4().to_string(),
        "name": request.component_name,
        "component_type": "run",
        "correlation_id": correlation_id,
        "parent_correlation_id": "",
        "timestamp_ns": timestamp_ns,
        "attempt": request.attempt,
    });
    if let Ok(input) = serde_json::from_slice::<serde_json::Value>(&request.input_data) {
        data["input_data"] = input;
    }
    let metadata = LIFECYCLE_METADATA_KEYS
        .iter()
        .filter_map(|key| {
            let value = request.metadata.get(*key)?;
            Some((key.to_string(), value.clone()))
        })
        .collect();
    let project_id = request
        .metadata
        .get("project_id")
        .filter(|value| !value.is_empty())
        .map_or(project_id, String::as_str);
    Some(build_worker_engine_record(
        project_id.to_string(),
        request.invocation_id.clone(),
        "run.started".to_string(),
        data.to_string().into_bytes(),
        timestamp_ns,
        String::new(),
        correlation_id,
        String::new(),
        metadata,
    ))
}

/// The code the runtime refused a start with, or None for an error that another
/// try can get past. A sealed segment is among those: its partition is changing
/// leader, which says nothing about the lease, and an earlier try within the
/// call may have been written.
fn refusal_code(error: &SdkError) -> Option<tonic::Code> {
    match error {
        SdkError::Rejected { status, .. } if crate::client::segment_is_sealed(status) => None,
        SdkError::Rejected { status, .. } => Some(status.code()),
        _ => None,
    }
}

/// Whether the runtime turned the record down before writing it. Any other
/// error, a runtime that can't be reached included, can follow a write.
fn refused_unwritten(error: &SdkError) -> bool {
    matches!(
        refusal_code(error),
        Some(
            tonic::Code::FailedPrecondition
                | tonic::Code::PermissionDenied
                | tonic::Code::Unauthenticated
                | tonic::Code::ResourceExhausted
        )
    )
}

/// The result of a run whose start the runtime refused. It is final, because
/// each attempt would send the same start.
pub(super) fn refused_start_failure(
    worker_id: &str,
    message: &RuntimeMessage,
    error: &str,
) -> Option<ServiceMessage> {
    let envelope = dispatch_response_envelope(message)?;
    let mut metadata = envelope.metadata;
    for (key, value) in [
        ("error_code", "RUN_START_REFUSED"),
        ("error_type", "RunStartRefused"),
        ("workerless_retryable", "false"),
    ] {
        metadata.insert(key.to_string(), value.to_string());
    }
    Some(ServiceMessage {
        worker_id: worker_id.to_string(),
        metadata: HashMap::new(),
        message_type: Some(crate::pb::service_message::MessageType::FunctionResponse(
            DispatchComponentResponse {
                invocation_id: envelope.invocation_id,
                success: false,
                error_message: format!(
                    "The runtime could not save this run's start, so its code did not run: {error}"
                ),
                metadata,
                event_type: "run.failed".to_string(),
                attempt: envelope.attempt,
                lease_id: envelope.lease_id,
                ..Default::default()
            },
        )),
    })
}

/// Move the run's time in a dispatch on by the time its start took to commit.
/// The language SDK counts from when it receives the dispatch.
pub(super) fn advance_run_time(message: &mut RuntimeMessage, waited: Duration) {
    let Some(crate::pb::runtime_message::MessageData::DispatchComponent(request)) =
        message.message_data.as_mut()
    else {
        return;
    };
    if let Some(run_time) = request.metadata.get_mut("run_time_ns") {
        if let Ok(time_ns) = run_time.parse::<i64>() {
            *run_time = time_ns
                .saturating_add(waited.as_nanos().min(i64::MAX as u128) as i64)
                .to_string();
        }
    }
}

/// What a start waits under.
pub(super) struct RunStartWait<'a> {
    /// The session the lease was granted to. The runtime always takes it, and
    /// takes a newer session only once it knows of it.
    pub(super) granted_session: &'a str,
    pub(super) session: &'a dyn WorkerSessionSource,
    pub(super) lease: &'a StartLease,
    pub(super) is_revoked: &'a (dyn Fn() -> bool + Sync),
    pub(super) is_stopping: &'a (dyn Fn() -> bool + Sync),
    pub(super) retry: &'a RunStartRetry,
}

impl RunStartWait<'_> {
    /// Why the run may no longer start, if it may not. A stop doesn't end the
    /// wait while the start may be on the journal: the run would count as
    /// started and lose a try without its code having run. The worker's drain
    /// bounds that wait, and the run after it.
    fn over(&self, may_have_committed: bool) -> Option<&'static str> {
        if self.lease.ended() {
            Some("lease_ended")
        } else if (self.is_revoked)() {
            Some("cancelled_or_lease_lost")
        } else if !may_have_committed && (self.is_stopping)() {
            Some("worker_stopping")
        } else {
            None
        }
    }

    async fn until_over(&self, tries: &RunStartTries) -> &'static str {
        loop {
            if let Some(reason) = self.over(tries.may_have_committed()) {
                return reason;
            }
            tokio::time::sleep(RUN_START_CHECK_INTERVAL).await;
        }
    }
}

/// What is known of the tries so far.
#[derive(Default)]
struct RunStartTries {
    /// A try is under way, or ended without saying whether it was written.
    may_have_committed: std::sync::atomic::AtomicBool,
    last_error: std::sync::Mutex<Option<String>>,
}

impl RunStartTries {
    fn may_have_committed(&self) -> bool {
        self.may_have_committed
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Returns what was known before this try, for `refused`.
    fn sending(&self) -> bool {
        self.may_have_committed
            .swap(true, std::sync::atomic::Ordering::SeqCst)
    }

    /// The runtime turned the try down without writing it, which leaves what
    /// was known `before` it.
    fn refused(&self, before: bool) {
        self.may_have_committed
            .store(before, std::sync::atomic::Ordering::SeqCst);
    }

    fn failed(&self, error: &SdkError) {
        *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = Some(error.to_string());
    }
}

/// Send a run's start until the runtime answers for it, and say whether the
/// run may execute. Every try sends the same record apart from the session it
/// is sent under: a runtime that takes a lease's first start and ignores later
/// ones makes it safe to send again after an answer that never came.
pub(super) async fn commit_run_start<S: RunStartSender>(
    sender: &mut S,
    record: Record,
    wait: &RunStartWait<'_>,
) -> RunStart {
    let tries = RunStartTries::default();
    let start = tokio::select! {
        // First, so a worker that is stopping already sends nothing.
        biased;
        // Also ends a try nobody answers.
        reason = wait.until_over(&tries) => RunStart::Dropped { reason, last_error: None },
        start = send_until_answered(sender, record, wait, &tries) => start,
    };
    // The answer can arrive together with a cancel.
    let reason = match (&start, wait.over(true)) {
        (RunStart::Dropped { reason, .. }, _) => *reason,
        (_, Some(reason)) => reason,
        (_, None) => {
            wait.lease.started();
            return start;
        }
    };
    RunStart::Dropped {
        reason,
        last_error: tries
            .last_error
            .into_inner()
            .unwrap_or_else(|e| e.into_inner()),
    }
}

async fn send_until_answered<S: RunStartSender>(
    sender: &mut S,
    mut record: Record,
    wait: &RunStartWait<'_>,
    tries: &RunStartTries,
) -> RunStart {
    let dropped = |reason| RunStart::Dropped {
        reason,
        last_error: None,
    };
    let mut delay = wait.retry.delay;
    let mut sending_session = wait.granted_session.to_string();
    let mut retried_new_session = false;
    let mut warned = false;
    loop {
        if let Some(reason) = wait.over(tries.may_have_committed()) {
            return dropped(reason);
        }
        let before = tries.sending();
        record
            .metadata
            .insert("worker_session_id".to_string(), sending_session.clone());
        let sent = tokio::time::timeout(
            wait.retry.attempt_timeout,
            sender.send_run_start(record.clone()),
        );
        let error = match sent.await {
            Ok(Ok(true)) => return RunStart::Committed,
            Ok(Ok(false)) => return dropped("run_already_ended"),
            Ok(Err(error)) => error,
            Err(_) => SdkError::Timeout {
                message: format!("run.started timed out for run {}", record.run_id),
                operation: "Engine AppendBatch".to_string(),
                duration_ms: Some(wait.retry.attempt_timeout.as_millis() as u64),
            },
        };
        tries.failed(&error);

        let session_refused = is_worker_session_refresh_required_error(&error);
        if session_refused || refused_unwritten(&error) {
            tries.refused(before);
        }
        match refusal_code(&error) {
            // The runtime reports a session it can't use as a lost lease, so
            // only a refusal of the newest session settles it.
            code if session_refused || code == Some(tonic::Code::FailedPrecondition) => {
                let newest = wait.session.current().await;
                if newest != sending_session {
                    sending_session = newest;
                    continue;
                }
                if !session_refused {
                    return dropped("lease_refused");
                }
                if wait.session.refresh(&sending_session).await {
                    sending_session = wait.session.current().await;
                    // Go again at once, but only once: a runtime that refuses
                    // the new session too must not be asked for sessions
                    // without a pause.
                    if !retried_new_session {
                        retried_new_session = true;
                        continue;
                    }
                }
            }
            // Such as a token for another project. It won't pass later either.
            Some(tonic::Code::PermissionDenied) => return dropped("not_permitted"),
            // The record itself, such as one over the journal's size limit.
            Some(tonic::Code::InvalidArgument | tonic::Code::OutOfRange) => {
                return RunStart::Refused {
                    error: error.to_string(),
                }
            }
            // gRPC uses this code for a message over its size limit too, which
            // no other try gets past. Only the text tells the two apart.
            Some(tonic::Code::ResourceExhausted)
                if error.to_string().contains("larger than max") =>
            {
                return RunStart::Refused {
                    error: error.to_string(),
                }
            }
            Some(tonic::Code::Unimplemented) => return dropped("start_not_accepted"),
            _ => {}
        }
        // Once per job. The last error is in the line that says it was dropped.
        if warned {
            debug!(
                "run.started still not committed for run_id={}: {error}",
                record.run_id
            );
        } else {
            warned = true;
            warn!(
                "run.started was not committed for run_id={}; retrying: {error}",
                record.run_id
            );
        }
        // Spread out, because every run on the partition is waiting for the
        // same leader.
        tokio::time::sleep(delay.mul_f64(1.0 - rand::random::<f64>() * 0.2)).await;
        delay = (delay * 2).min(wait.retry.max_delay);
    }
}
