//! Commits a pulled run's `run.started` before its user code runs.
//!
//! Without this, the first record that says a run started can arrive with its
//! result, so the runtime can't tell a run that is executing from one whose
//! worker died on receipt. Every attempt a pull worker is handed goes through
//! here, resumed ones included, since each one is a new lease.
use super::*;

/// Turns the start on for tests and trials while the protocol has no settled
/// name for it, and turns it off once it has one.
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
    Enabled,
    Disabled,
}

impl RunStartMode {
    pub(super) fn from_env() -> Self {
        Self::parse(std::env::var(RUN_STARTED_ON_RECEIPT_ENV).ok().as_deref())
    }

    fn parse(value: Option<&str>) -> Self {
        match value
            .map(|value| value.trim().to_ascii_lowercase())
            .as_deref()
        {
            Some("enabled") => Self::Enabled,
            Some("disabled") => Self::Disabled,
            _ => Self::Negotiated,
        }
    }

    /// The capability to offer at registration, if there is a name for it.
    pub(super) fn advertised(self, capability: Option<&'static str>) -> Option<&'static str> {
        capability.filter(|_| self != Self::Disabled)
    }

    /// Whether to commit starts under a session. Once the capability has a
    /// name, only its negotiation counts, so an older runtime always gets the
    /// lifecycle it knows. Until then the switch alone decides.
    pub(super) fn commits(
        self,
        capability: Option<&str>,
        negotiated: impl Fn(&str) -> bool,
    ) -> bool {
        match (self, capability) {
            (Self::Disabled, _) => false,
            (_, Some(capability)) => negotiated(capability),
            (mode, None) => mode == Self::Enabled,
        }
    }
}

/// What the runtime made of a start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RunStart {
    Committed,
    /// The runtime doesn't take this record. The run goes on as it does
    /// without this feature: the language SDK's own start travels with it.
    Unsupported,
    /// The lease isn't this worker's any more, or ran out while the runtime
    /// couldn't answer. The run is someone else's to execute.
    NotOurs,
}

#[async_trait::async_trait]
pub(super) trait RunStartSender: Send {
    async fn send_run_start(&mut self, record: Record) -> Result<()>;
}

#[async_trait::async_trait]
impl RunStartSender for WorkerCoordinatorClient {
    async fn send_run_start(&mut self, record: Record) -> Result<()> {
        self.append_records(vec![record]).await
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

fn refusal_code(error: &SdkError) -> Option<tonic::Code> {
    match error {
        SdkError::Rejected { status, .. } => Some(status.code()),
        _ => None,
    }
}

/// Send a run's start until the runtime answers for it, and say whether the
/// run may execute. The same record goes out on every try: the runtime takes
/// one start per lease, so sending it again after an answer that never came
/// changes nothing. `lease_ends` is the end of the lease the job came with; a
/// worker that can't commit by then leaves the run to its next lease, even if
/// it could keep renewing this one.
pub(super) async fn commit_run_start<S: RunStartSender>(
    sender: &mut S,
    mut record: Record,
    session: &dyn WorkerSessionSource,
    lease_ends: tokio::time::Instant,
    is_revoked: impl Fn() -> bool,
    retry: &RunStartRetry,
) -> RunStart {
    let run_id = record.run_id.clone();
    let mut delay = retry.delay;
    let mut retried_new_session = false;
    loop {
        let remaining = lease_ends.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() || is_revoked() {
            return RunStart::NotOurs;
        }
        // The session can be replaced between two tries.
        let sent_session = session.current().await;
        record
            .metadata
            .insert("worker_session_id".to_string(), sent_session.clone());
        let timeout = retry.attempt_timeout.min(remaining);
        let error = match tokio::time::timeout(timeout, sender.send_run_start(record.clone())).await
        {
            // A cancel can land while the start is on its way.
            Ok(Ok(())) if is_revoked() => return RunStart::NotOurs,
            Ok(Ok(())) => return RunStart::Committed,
            Ok(Err(error)) => error,
            Err(_) => SdkError::Timeout {
                message: format!("run.started timed out for run {run_id}"),
                operation: "Engine AppendBatch".to_string(),
                duration_ms: Some(timeout.as_millis() as u64),
            },
        };

        let session_refused = is_worker_session_refresh_required_error(&error);
        if !session_refused {
            match refusal_code(&error) {
                // The runtime reports a replaced session as a lost lease. The
                // worker's newer session still holds this lease, so ask once
                // more under it before letting the run go.
                Some(tonic::Code::FailedPrecondition) => {
                    if retried_new_session || session.current().await == sent_session {
                        debug!("run.started refused for run_id={run_id}: {error}");
                        return RunStart::NotOurs;
                    }
                    retried_new_session = true;
                    continue;
                }
                Some(
                    tonic::Code::Unimplemented
                    | tonic::Code::InvalidArgument
                    | tonic::Code::OutOfRange,
                ) => {
                    warn!(
                        "The runtime does not take run.started on receipt; starting run_id={run_id} without it: {error}"
                    );
                    return RunStart::Unsupported;
                }
                _ => {}
            }
        }
        warn!("run.started was not committed for run_id={run_id}; retrying: {error}");
        let remaining = lease_ends.saturating_duration_since(tokio::time::Instant::now());
        // Go again at once under a new session, but only once: a runtime that
        // refuses that one too must not be asked for sessions without a pause.
        if session_refused
            && tokio::time::timeout(remaining, session.refresh(&sent_session))
                .await
                .unwrap_or(false)
            && !retried_new_session
        {
            retried_new_session = true;
            continue;
        }
        // Spread out, because every run on the partition is waiting for the
        // same leader.
        let pause = delay.mul_f64(1.0 - rand::random::<f64>() * 0.2);
        tokio::time::sleep(pause.min(remaining)).await;
        delay = (delay * 2).min(retry.max_delay);
    }
}
