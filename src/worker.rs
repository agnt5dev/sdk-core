use crate::activation_writes::{ActivationWriteQueue, ActivationWriteReply, RunWriteScope};
use crate::client::{self, EngineClient, WorkerCoordinatorClient};
use crate::error::{Result, SdkError};
use crate::journal_queue::{
    FlushPacer, JournalEventMessage, JournalEventQueue, JournalQueueConfig,
};
use crate::pb::ActivationWrite;
use crate::pb::{
    execution_engine_service_client::ExecutionEngineServiceClient, runtime_message,
    runtime_service_request, runtime_service_response, service_message, CompleteJobRequest,
    CompleteJobResponse, ComponentInfo, DispatchComponentRequest, DispatchComponentResponse,
    EntityStateLoadResult, EntityStateSaveResult, EventStreamMessage, GetEntityStateRequest,
    GetEntityStateResponse, HealthCheck, JobAssignment, LeaseRenewalOutcome, PollJobRequest,
    PutEntityStateRequest, PutEntityStateResponse, Record, RegisterService,
    RegisterWorkerSessionRequest, RenewJobLeaseRequest, RenewJobLeaseResponse,
    ReportWorkerCapacityRequest, RuntimeMessage, RuntimeMessageType, RuntimeServiceResponse,
    ServiceMessage, SlotScalingDecision, SlotScalingHint, UnregisterService, WorkerCapability,
    WorkerHealthStatus, WorkerMode, WorkerSlotPolicy, WriteCheckpointRequest,
};
use sha2::{Digest as _, Sha256};
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::Mutex as TokioMutex;
use tonic::transport::Channel;
use tracing::{debug, error, info, warn};
use uuid::Uuid;

const PARKED_WORKER_SESSION_REGISTER_ATTEMPTS: usize = 3;
const PARKED_WORKER_SESSION_REGISTER_RETRY_MS: u64 = 1_000;
const PARKED_WORKER_SESSION_TRANSIENT_RETRY_MAX_MS: u64 = 32_000;
// Matches the workload token refresh loop's retry, so a worker registers soon
// after the broker recovers.
const PARKED_WORKER_SESSION_TOKEN_WAIT_MAX: Duration = Duration::from_secs(5);
const PARKED_SLOT_RAMP_THROTTLE_MS: u64 = 1_000;
const PARKED_COMPLETE_JOB_ATTEMPTS: usize = 3;
const PARKED_COMPLETE_JOB_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(3);
const PARKED_COMPLETE_JOB_RETRY_DELAY: Duration = Duration::from_millis(100);
const PARKED_COMPLETE_JOB_MAX_RETRY_DELAY: Duration = Duration::from_secs(2);
// A lease renews for as long as the worker asks, so a result the runtime can
// never take would otherwise hold its slot for good. Longer than any leader
// change should last.
const PARKED_COMPLETE_JOB_GIVE_UP_AFTER: Duration = Duration::from_secs(300);
// Short enough to try again well inside a lease when a runtime stops answering.
const ACTIVE_LEASE_RENEWAL_TIMEOUT: Duration = Duration::from_secs(10);
const PARKED_WORKER_SESSION_REFRESH_TIMEOUT: Duration = Duration::from_secs(3);
const REFUSED_RESULT_ERROR_CODE: &str = "RESULT_REFUSED";
// One budget for all received pull assignments and their terminal acknowledgements.
// Leave cleanup time inside the operator's default 30 seconds after preStop.
const PULL_SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(25);
/// Set to `off` to stop recording what steps change in a workflow's state, and
/// to stop making those changes again on another worker.
const STEP_STATE_RECOVERY_ENV: &str = "AGNT5_STEP_STATE_RECOVERY";
const DEPLOYMENT_ARTIFACT_DOMAIN: &[u8] = b"agnt5.deployment-artifact.v1\0";
const ASSIGNMENT_AUTHORED_RETRY_METADATA_KEYS: &[&str] = &[
    "attempt",
    "max_attempts",
    "initial_interval_ms",
    "max_interval_ms",
    "backoff_type",
    "backoff_multiplier",
    "assignment_commit_offset",
];

/// Slot lifecycle events sent from parked poll slots to the ramp supervisor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ParkedSlotEvent {
    /// A claimed job has reached the language runtime and begun execution.
    Started {
        active_started: usize,
        slot_scaling: Option<ServerSlotScalingHint>,
    },
    /// A surplus idle slot retired itself (`total_slots` already decremented).
    Retired,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ServerSlotScalingHint {
    Hold,
    ScaleUp(usize),
    ScaleDown(usize),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WorkerSlotPhase {
    ClaimedNotStarted,
    Executing,
    Terminalizing,
}

#[derive(Debug)]
struct WorkerSlotEntry {
    generation: u64,
    slot_id: usize,
    phase: WorkerSlotPhase,
    claimed_at: Instant,
    slot_scaling: Option<ServerSlotScalingHint>,
    /// The supervisor already counted this job, because its start was slow to
    /// commit.
    counted_while_waiting: bool,
}

#[derive(Default)]
struct WorkerSlotPhaseState {
    entries: HashMap<String, WorkerSlotEntry>,
    worker_id: String,
    next_generation: u64,
    started_notifier: Option<tokio::sync::mpsc::UnboundedSender<ParkedSlotEvent>>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct WorkerSlotPhaseSnapshot {
    claimed_not_started: usize,
    executing: usize,
    terminalizing: usize,
}

impl WorkerSlotPhaseState {
    /// The slots a claimed job keeps from polling, as the supervisor counts
    /// them.
    fn occupied(&self) -> usize {
        self.entries
            .values()
            .filter(|entry| {
                entry.phase != WorkerSlotPhase::ClaimedNotStarted || entry.counted_while_waiting
            })
            .count()
    }

    fn snapshot(&self) -> WorkerSlotPhaseSnapshot {
        let mut snapshot = WorkerSlotPhaseSnapshot::default();
        for entry in self.entries.values() {
            match entry.phase {
                WorkerSlotPhase::ClaimedNotStarted => snapshot.claimed_not_started += 1,
                WorkerSlotPhase::Executing => snapshot.executing += 1,
                WorkerSlotPhase::Terminalizing => snapshot.terminalizing += 1,
            }
        }
        snapshot
    }
}

/// Tracks pull jobs from claim through language start and terminal acknowledgement.
/// The state mutex is never held across I/O and contains at most one entry per
/// active pull slot.
#[derive(Clone, Default)]
struct WorkerSlotPhases {
    state: Arc<std::sync::Mutex<WorkerSlotPhaseState>>,
}

impl WorkerSlotPhases {
    fn lock_state(&self) -> std::sync::MutexGuard<'_, WorkerSlotPhaseState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn publish(snapshot: WorkerSlotPhaseSnapshot) {
        crate::telemetry::record_worker_slot_phases(
            "pull",
            snapshot.claimed_not_started as u64,
            snapshot.executing as u64,
            snapshot.terminalizing as u64,
        );
    }

    fn set_started_notifier(&self, notifier: tokio::sync::mpsc::UnboundedSender<ParkedSlotEvent>) {
        self.lock_state().started_notifier = Some(notifier);
    }

    fn configure(&self, worker_id: &str, max_slots: usize) {
        self.lock_state().worker_id = worker_id.to_owned();
        crate::core_metrics::configured(worker_id, max_slots);
    }

    fn claim(
        &self,
        run_id: String,
        slot_scaling: Option<ServerSlotScalingHint>,
        slot_id: usize,
    ) -> WorkerSlotPhaseGuard {
        let (generation, replaced, snapshot, worker_id, at_ms) = {
            let mut state = self.lock_state();
            let generation = state.next_generation;
            state.next_generation = state.next_generation.wrapping_add(1);
            let replaced = state
                .entries
                .insert(
                    run_id.clone(),
                    WorkerSlotEntry {
                        generation,
                        slot_id,
                        phase: WorkerSlotPhase::ClaimedNotStarted,
                        claimed_at: Instant::now(),
                        slot_scaling,
                        counted_while_waiting: false,
                    },
                )
                .is_some();
            (
                generation,
                replaced,
                state.snapshot(),
                state.worker_id.clone(),
                crate::core_metrics::now_ms(),
            )
        };
        if replaced {
            warn!(run_id, "Replacing duplicate active pull-slot phase entry");
        }
        Self::publish(snapshot);
        crate::core_metrics::worker_event(
            "claimed", &worker_id, &run_id, slot_id, generation, at_ms,
        );
        WorkerSlotPhaseGuard {
            phases: self.clone(),
            run_id,
            generation,
        }
    }

    fn mark_started(&self, run_id: &str) {
        let transition = {
            let mut state = self.lock_state();
            let Some(entry) = state.entries.get_mut(run_id) else {
                return;
            };
            if entry.phase != WorkerSlotPhase::ClaimedNotStarted {
                return;
            }
            entry.phase = WorkerSlotPhase::Executing;
            let claim_to_start = entry.claimed_at.elapsed();
            let slot_scaling = entry.slot_scaling;
            let slot_id = entry.slot_id;
            let generation = entry.generation;
            let notifier = if entry.counted_while_waiting {
                None
            } else {
                state.started_notifier.clone()
            };
            let occupied = state.occupied();
            (
                claim_to_start,
                slot_scaling,
                notifier,
                state.snapshot(),
                state.worker_id.clone(),
                slot_id,
                crate::core_metrics::now_ms(),
                generation,
                occupied,
            )
        };
        crate::telemetry::record_worker_claim_to_start("pull", transition.0.as_secs_f64());
        Self::publish(transition.3);
        crate::core_metrics::worker_event(
            "started",
            &transition.4,
            run_id,
            transition.5,
            transition.7,
            transition.6,
        );
        if let Some(notifier) = transition.2 {
            let _ = notifier.send(ParkedSlotEvent::Started {
                active_started: transition.8,
                slot_scaling: transition.1,
            });
        }
    }

    /// Count a claimed job whose start is slow to commit as occupying its
    /// slot, so the supervisor opens another. Otherwise one stuck start would
    /// stop a worker with one slot from polling.
    fn count_while_waiting(&self, run_id: &str, generation: u64) {
        let mut state = self.lock_state();
        let Some(entry) = state.entries.get_mut(run_id) else {
            return;
        };
        // The run may have come back to another slot, whose entry this is now.
        if entry.generation != generation
            || entry.phase != WorkerSlotPhase::ClaimedNotStarted
            || entry.counted_while_waiting
        {
            return;
        }
        entry.counted_while_waiting = true;
        let slot_scaling = entry.slot_scaling;
        let active_started = state.occupied();
        if let Some(notifier) = &state.started_notifier {
            let _ = notifier.send(ParkedSlotEvent::Started {
                active_started,
                slot_scaling,
            });
        }
    }

    fn mark_terminalizing(&self, run_id: &str) {
        let (snapshot, worker_id, slot_id, at_ms, generation) = {
            let mut state = self.lock_state();
            let Some(entry) = state.entries.get_mut(run_id) else {
                return;
            };
            if entry.phase == WorkerSlotPhase::Terminalizing {
                return;
            }
            entry.phase = WorkerSlotPhase::Terminalizing;
            let slot_id = entry.slot_id;
            let generation = entry.generation;
            (
                state.snapshot(),
                state.worker_id.clone(),
                slot_id,
                crate::core_metrics::now_ms(),
                generation,
            )
        };
        Self::publish(snapshot);
        crate::core_metrics::worker_event(
            "handler_finished",
            &worker_id,
            run_id,
            slot_id,
            generation,
            at_ms,
        );
    }

    fn finish(&self, run_id: &str, generation: u64) {
        let result = {
            let mut state = self.lock_state();
            let Some(entry) = state.entries.get(run_id) else {
                return;
            };
            if entry.generation != generation {
                return;
            }
            let residency = entry.claimed_at.elapsed();
            let slot_id = entry.slot_id;
            state.entries.remove(run_id);
            (
                residency,
                state.snapshot(),
                state.worker_id.clone(),
                slot_id,
                crate::core_metrics::now_ms(),
            )
        };
        crate::telemetry::record_worker_slot_residency("pull", result.0.as_secs_f64());
        Self::publish(result.1);
        crate::core_metrics::worker_event(
            "released", &result.2, run_id, result.3, generation, result.4,
        );
    }

    #[cfg(test)]
    fn snapshot(&self) -> WorkerSlotPhaseSnapshot {
        self.lock_state().snapshot()
    }
}

struct WorkerSlotPhaseGuard {
    phases: WorkerSlotPhases,
    run_id: String,
    generation: u64,
}

impl WorkerSlotPhaseGuard {
    fn count_while_waiting(&self) {
        self.phases
            .count_while_waiting(&self.run_id, self.generation);
    }
}

impl Drop for WorkerSlotPhaseGuard {
    fn drop(&mut self) {
        self.phases.finish(&self.run_id, self.generation);
    }
}

#[path = "run_attempts.rs"]
mod run_attempts;
pub(crate) use run_attempts::run_is_lost;
use run_attempts::RunAttempts;

#[path = "checkpoint_writer.rs"]
mod checkpoint_writer;
use checkpoint_writer::{CheckpointWrite, RunFlushLocks};
#[path = "run_start.rs"]
mod run_start;
use run_start::{
    advance_run_time, commit_run_start, refused_start_failure, run_started_record, RunStart,
    RunStartMode, RunStartWait, StartLease, StartLeaseRenewal, RUN_START_RETRY,
    RUN_START_SLOW_AFTER,
};

#[path = "live_sends.rs"]
mod live_sends;

async fn await_checkpoint_ack<F, T>(
    future: F,
    timeout_ms: u64,
    operation: &str,
    run_id: &str,
    event_type: &str,
    sequence_number: i64,
) -> Result<T>
where
    F: Future<Output = T>,
{
    tokio::time::timeout(Duration::from_millis(timeout_ms), future)
        .await
        .map_err(|_| SdkError::Timeout {
            message: format!(
                "{operation} acknowledgement timed out after {timeout_ms}ms for \
                 run_id={run_id} event_type={event_type} seq={sequence_number}; \
                 persistence outcome is unknown"
            ),
            operation: operation.to_string(),
            duration_ms: Some(timeout_ms),
        })
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ParkedWorkerSessionRegistrationResult {
    Registered(String),
    Rejected,
}

#[derive(Clone)]
struct ParkedWorkerSessionRegistration {
    worker_id: String,
    project_id: String,
    deployment_id: String,
    min_slots: usize,
    max_slots: usize,
    capabilities: Vec<WorkerCapability>,
    components: Vec<ComponentInfo>,
    service_name: String,
    service_version: String,
    service_type: String,
    supported_protocol_capabilities: Vec<String>,
    required_protocol_capabilities: Vec<String>,
}

impl ParkedWorkerSessionRegistration {
    fn request(&self) -> RegisterWorkerSessionRequest {
        RegisterWorkerSessionRequest {
            worker_id: self.worker_id.clone(),
            project_id: self.project_id.clone(),
            deployment_id: self.deployment_id.clone(),
            max_slots: self.max_slots as u32,
            slot_policy: Some(WorkerSlotPolicy {
                min_slots: self.min_slots as u32,
                max_slots: self.max_slots as u32,
                target_cpu_usage: 0.75,
                target_memory_usage: 0.80,
                ramp_throttle_ms: PARKED_SLOT_RAMP_THROTTLE_MS as i64,
            }),
            capabilities: self.capabilities.clone(),
            components: self.components.clone(),
            service_name: self.service_name.clone(),
            service_version: self.service_version.clone(),
            service_type: self.service_type.clone(),
            supported_protocol_capabilities: self.supported_protocol_capabilities.clone(),
            required_protocol_capabilities: self.required_protocol_capabilities.clone(),
        }
    }
}

fn take_correlation_ids(metadata: &mut HashMap<String, String>) -> (String, String) {
    let correlation_id = metadata
        .remove("cid")
        .or_else(|| metadata.remove("correlation_id"))
        .unwrap_or_default();
    let parent_correlation_id = metadata
        .remove("pcid")
        .or_else(|| metadata.remove("parent_correlation_id"))
        .unwrap_or_default();
    (correlation_id, parent_correlation_id)
}

fn record_groups_by_run(records: &[crate::pb::Record]) -> Vec<Vec<usize>> {
    let mut group_by_run = HashMap::<String, usize>::new();
    let mut groups = Vec::<Vec<usize>>::new();
    for (index, record) in records.iter().enumerate() {
        let group_index = match group_by_run.get(&record.run_id) {
            Some(index) => *index,
            None => {
                let index = groups.len();
                group_by_run.insert(record.run_id.clone(), index);
                groups.push(Vec::new());
                index
            }
        };
        groups[group_index].push(index);
    }
    groups
}

struct AppendGroupProgress {
    committed: Vec<bool>,
    written_total: i32,
}

impl AppendGroupProgress {
    fn new(record_count: usize) -> Self {
        Self {
            committed: vec![false; record_count],
            written_total: 0,
        }
    }

    fn acknowledge(&mut self, group: &[usize], written: i32) {
        self.written_total = self.written_total.saturating_add(written);
        for &index in group {
            self.committed[index] = true;
        }
    }

    fn failure(self, error: SdkError) -> (SdkError, Vec<bool>, i32) {
        (error, self.committed, self.written_total)
    }
}

fn uncommitted_records_in_reverse<T>(records: Vec<T>, committed: &[bool]) -> Vec<T> {
    records
        .into_iter()
        .enumerate()
        .rev()
        .filter_map(|(index, record)| (!committed[index]).then_some(record))
        .collect()
}

fn retryable_uncommitted_records_in_reverse<T>(
    records: Vec<T>,
    committed: &[bool],
    error: &SdkError,
) -> Vec<T> {
    if journal_append_error_is_retryable(error) {
        uncommitted_records_in_reverse(records, committed)
    } else {
        Vec::new()
    }
}

pub(crate) fn journal_append_error_is_retryable(error: &SdkError) -> bool {
    if let SdkError::Connection {
        source: Some(source),
        ..
    } = error
    {
        if let Some(status) = source.downcast_ref::<tonic::Status>() {
            return crate::client::is_retryable_engine_status(status);
        }
    }

    match error {
        SdkError::Rejected { .. } => false,
        SdkError::Status(status) => crate::client::is_retryable_engine_status(status),
        SdkError::Transport(_)
        | SdkError::Connection {
            code:
                crate::error::ErrorCode::ConnectionFailed
                | crate::error::ErrorCode::ConnectionTimeout
                | crate::error::ErrorCode::ServiceUnavailable,
            ..
        }
        | SdkError::Unavailable { .. }
        | SdkError::ServiceCallError { .. }
        | SdkError::Timeout { .. } => true,
        _ => error.is_retryable(),
    }
}

async fn append_records_by_run(
    engine: &mut EngineClient,
    records: &[crate::pb::Record],
) -> std::result::Result<i32, (SdkError, Vec<bool>, i32)> {
    let mut progress = AppendGroupProgress::new(records.len());
    for group in record_groups_by_run(records) {
        let batch = group.iter().map(|index| records[*index].clone()).collect();
        match engine.append_batch(batch).await {
            Ok(written) => progress.acknowledge(&group, written),
            Err(error) => return Err(progress.failure(error)),
        }
    }
    Ok(progress.written_total)
}

fn polled_job_attempt(job: &JobAssignment) -> Result<u32> {
    u32::try_from(job.attempt).map_err(|_| SdkError::InvalidMessage {
        message: format!(
            "PollJob returned negative attempt {} for job {}",
            job.attempt, job.job_id
        ),
        field: Some("attempt".to_string()),
    })
}

fn runtime_message_from_job_assignment(
    job: JobAssignment,
    configured_claim_timeout_ms: i64,
) -> Result<(
    RuntimeMessage,
    bool,
    String,
    String,
    u32,
    i64,
    i64,
    HashMap<String, String>,
)> {
    if job.job_id.is_empty() || job.run_id.is_empty() {
        return Err(SdkError::InvalidMessage {
            message: "PollJob assignment requires nonempty job_id and run_id".to_string(),
            field: Some("job_id/run_id".to_string()),
        });
    }
    if job.job_id != job.run_id {
        return Err(SdkError::InvalidMessage {
            message: format!(
                "PollJob assignment job_id {} does not match run_id {}",
                job.job_id, job.run_id
            ),
            field: Some("job_id/run_id".to_string()),
        });
    }
    if job.lease_id.is_empty() {
        return Err(SdkError::InvalidMessage {
            message: format!(
                "PollJob assignment for job {} has no typed lease_id",
                job.job_id
            ),
            field: Some("lease_id".to_string()),
        });
    }
    if configured_claim_timeout_ms <= 0 {
        return Err(SdkError::Configuration {
            message: "parked pull claim timeout must be positive".to_string(),
            field: Some("AGNT5_CLAIM_TIMEOUT_MS".to_string()),
        });
    }
    let attempt = polled_job_attempt(&job)?;

    let mut metadata = job.metadata.clone();
    // A JobAssignment can only arrive through PollJob. Make that transport
    // decision visible to component code even when older queued records did
    // not carry the gateway's dispatch_mode stamp.
    // PollJob is the authority for this execution mode. Caller-authored queued
    // metadata must not downgrade a leased pull assignment to the unfenced
    // push response path in a language SDK.
    metadata.insert("dispatch_mode".to_string(), "pull".to_string());
    if !job.trace_id.is_empty() {
        metadata.insert("trace_id".to_string(), job.trace_id.clone());
    }
    metadata.insert("lease_id".to_string(), job.lease_id.clone());
    metadata.remove("lease_expires_at_ms");
    if job.lease_expires_at_ms > 0 {
        metadata.insert(
            "lease_expires_at_ms".to_string(),
            job.lease_expires_at_ms.to_string(),
        );
    }

    let is_streaming = metadata.get("stream_mode").map_or(false, |m| m == "full");
    let session_id = metadata.get("session_id").cloned().unwrap_or_default();
    let user_id = metadata.get("user_id").cloned().unwrap_or_default();
    let lease_id = job.lease_id.clone();
    let deployment_id = metadata.get("deployment_id").cloned().unwrap_or_default();
    let priority = metadata
        .get("priority")
        .and_then(|v| v.parse::<i32>().ok())
        .unwrap_or(0);
    let run_id = job.run_id.clone();
    let mut completion_metadata = HashMap::new();
    for key in &ASSIGNMENT_AUTHORED_RETRY_METADATA_KEYS[1..] {
        if let Some(value) = metadata.get(*key) {
            completion_metadata.insert((*key).to_string(), value.clone());
        }
    }
    completion_metadata.insert("attempt".to_string(), attempt.to_string());

    let runtime_message = RuntimeMessage {
        worker_id: String::new(),
        message_type: RuntimeMessageType::InvokeFunction as i32,
        metadata: HashMap::new(),
        message_data: Some(crate::pb::runtime_message::MessageData::DispatchComponent(
            crate::pb::DispatchComponentRequest {
                invocation_id: job.run_id,
                service_name: String::new(),
                component_type: job.component_type,
                component_name: job.component_name,
                input_data: job.input_data,
                metadata,
                attempt: job.attempt,
                object_id: String::new(),
                method_name: String::new(),
                flow_instance_id: String::new(),
                flow_step: 0,
                state_snapshot: Vec::new(),
                journal_position: 0,
                step_checkpoints: Vec::new(),
                session_id,
                user_id,
                is_streaming,
                priority,
                deployment_id,
                lease_id: lease_id.clone(),
                retry_policy: None,
            },
        )),
    };

    Ok((
        runtime_message,
        is_streaming,
        run_id,
        lease_id,
        attempt,
        configured_claim_timeout_ms,
        job.lease_expires_at_ms,
        completion_metadata,
    ))
}

/// `max_concurrency` if set, else `AGNT5_MAX_CONCURRENCY` read through `env`,
/// else 100.
fn resolve_max_concurrency(explicit: Option<u32>, env: impl Fn(&str) -> Option<String>) -> u32 {
    explicit
        .or_else(|| env("AGNT5_MAX_CONCURRENCY").and_then(|v| v.parse().ok()))
        .unwrap_or(100)
}

fn current_time_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or_default()
}

fn worker_capabilities(components: &[ComponentInfo]) -> Vec<WorkerCapability> {
    let mut seen = HashSet::new();
    let mut capabilities = Vec::with_capacity(
        components.len() + crate::eval::builtin_scorer::BUILTIN_SCORER_NAMES.len(),
    );
    for component in components {
        if !component.name.is_empty() && seen.insert(component.name.clone()) {
            capabilities.push(WorkerCapability {
                component_type: component.component_type,
                component_name: component.name.clone(),
            });
        }
    }
    for scorer in crate::eval::builtin_scorer::BUILTIN_SCORER_NAMES {
        if crate::eval::builtin_scorer::can_execute_locally(scorer)
            && seen.insert((*scorer).to_string())
        {
            capabilities.push(WorkerCapability {
                component_type: crate::pb::ComponentType::Scorer as i32,
                component_name: (*scorer).to_string(),
            });
        }
    }
    capabilities
}

/// Connection states for tracking worker status
#[derive(Debug, Clone, PartialEq)]
pub enum ConnectionState {
    Disconnected,
    Connecting,
    Connected,
    Error(String),
}

#[derive(Debug, Clone, PartialEq)]
pub struct WorkerConfig {
    pub service_name: String,
    pub service_version: String,
    pub service_type: String,

    pub worker_id: String,
    pub coordinator_endpoint: String,

    /// Execution Engine endpoint for journal writes and checkpoints.
    /// In production with Envoy, this equals coordinator_endpoint (Envoy routes by gRPC service).
    /// In standalone/dev mode, EE runs on a separate port (default: 34185).
    /// Env: AGNT5_EE_ENDPOINT. Defaults to coordinator_endpoint.
    pub ee_endpoint: String,

    /// Maximum connection retry attempts before exiting.
    /// 0 = infinite retry (worker never exits due to connection issues)
    /// Default: 5
    pub max_retries: u32,

    /// AGNT5 Engine endpoint for current checkpoint and event writes.
    /// Defaults to the coordinator endpoint because supported runtimes expose a
    /// combined gRPC listener. Env: AGNT5_ENGINE_URL overrides that endpoint.
    pub engine_endpoint: Option<String>,

    /// Declared concurrency budget: the max in-flight handler invocations
    /// this worker can serve. Sets both the local pool size and the
    /// `max_concurrency` reported at registration (the coordinator's
    /// per-priority headroom denominator). Language bindings can set this
    /// directly; otherwise it falls back to the `AGNT5_MAX_CONCURRENCY` env
    /// var and finally a default of 100, read when the worker runs.
    /// `Some` means the worker's code set it, and it then stays a hard cap:
    /// pull slots never grow past it toward `AGNT5_CONCURRENCY_CEILING`.
    pub max_concurrency: Option<u32>,

    /// Whether this worker's language binding handles the runtime's tool
    /// policy: the APPROVAL_REQUIRED and DENIED begin outcomes,
    /// CommitApprovalWait, and declaring `requires_confirmation` on a TOOL
    /// begin. Only such a binding may advertise `tool_policy_v1`, so it is
    /// off unless the binding sets it.
    pub tool_policy_v1: bool,

    /// Whether this worker's language binding leaves the results of steps
    /// the runtime has recorded out of a pause, and reads them back from the
    /// runtime when the run resumes. Only such a binding may advertise
    /// `resume_state_by_reference_v1`, so it is off unless the binding sets
    /// it.
    pub resume_state_by_reference_v1: bool,

    /// Whether this worker's language binding gives each question and signal
    /// wait inside a step its own answer when the step runs again, keeps
    /// `pause_index` unique in the run, and records the start of every step
    /// around the question before the run pauses. A binding that doesn't do
    /// all three could give a run the wrong answer, so only one that does may
    /// advertise `step_scoped_questions_v1`. It is off unless the binding sets
    /// it.
    pub step_scoped_questions_v1: bool,

    /// Whether this worker's language binding records what a step changed in
    /// the workflow's state with the step's outcome, and makes those changes
    /// again when the runtime returns them for a step it skips. Only then may
    /// it advertise `activation_replay_evidence_v1`, so it is off unless the
    /// binding sets it.
    pub activation_replay_evidence_v1: bool,

    /// Whether this worker's language binding raises the error of an
    /// `ActivationDecision::InjectedFault` in place of running the call's
    /// code. Only such a binding may advertise `injected_faults_v1`, so it is
    /// off unless the binding sets it.
    pub injected_faults_v1: bool,
}

impl WorkerConfig {
    /// The concurrency budget that applies: `max_concurrency` if the worker's
    /// code set it, else `AGNT5_MAX_CONCURRENCY`, else 100.
    pub fn resolved_max_concurrency(&self) -> u32 {
        resolve_max_concurrency(self.max_concurrency, |name| std::env::var(name).ok())
    }

    pub fn new(service_name: String, service_version: String, service_type: String) -> Self {
        // Generate a default worker ID, but allow override from environment
        let default_worker_id = Uuid::new_v4().to_string();
        let worker_id = std::env::var("AGNT5_WORKER_ID").unwrap_or_else(|_| default_worker_id);

        let coordinator_endpoint = std::env::var("AGNT5_COORDINATOR_ENDPOINT")
            .unwrap_or_else(|_| "http://localhost:34186".to_string());

        // EE endpoint defaults to coordinator endpoint (works with Envoy routing).
        // In standalone/dev mode, set AGNT5_EE_ENDPOINT to the EE port (e.g., http://localhost:34185).
        let ee_endpoint =
            std::env::var("AGNT5_EE_ENDPOINT").unwrap_or_else(|_| coordinator_endpoint.clone());

        // Parse max retries from environment (0 = infinite, default: 5)
        let max_retries = std::env::var("AGNT5_MAX_RETRIES")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(5);

        // Current Engine endpoint. Supported runtimes expose EngineService on
        // the combined coordinator listener unless explicitly overridden.
        let engine_endpoint = resolve_engine_endpoint(
            std::env::var("AGNT5_ENGINE_URL").ok(),
            &coordinator_endpoint,
        );

        Self {
            service_name,
            service_version,
            service_type,
            worker_id,
            coordinator_endpoint,
            ee_endpoint,
            max_retries,
            engine_endpoint,
            // Left unset so `Some` always means the worker's code chose it;
            // AGNT5_MAX_CONCURRENCY is read where the budget is used.
            max_concurrency: None,
            tool_policy_v1: false,
            resume_state_by_reference_v1: false,
            step_scoped_questions_v1: false,
            activation_replay_evidence_v1: false,
            injected_faults_v1: false,
        }
    }

    /// Endpoint the worker dials. Used to be a client-side Maglev lookup
    /// that picked the "owning" coordinator pod to skip a registration
    /// redirect; the runtime no longer redirects, so this is just the
    /// configured endpoint.
    pub fn resolved_coordinator_endpoint(&self) -> String {
        self.coordinator_endpoint.clone()
    }
}

fn connected_worker_mode(value: Option<&str>, external_worker: bool) -> WorkerMode {
    if external_worker {
        WorkerMode::Pull
    } else {
        resolve_worker_mode(value)
    }
}

fn resolve_worker_mode(value: Option<&str>) -> WorkerMode {
    match value {
        None | Some("") | Some("pull") | Some("PULL") => WorkerMode::Pull,
        _ => WorkerMode::Push,
    }
}

fn resolve_engine_endpoint(
    explicit_endpoint: Option<String>,
    coordinator_endpoint: &str,
) -> Option<String> {
    explicit_endpoint
        .filter(|endpoint| !endpoint.trim().is_empty())
        .or_else(|| {
            (!coordinator_endpoint.trim().is_empty()).then(|| coordinator_endpoint.to_string())
        })
}

fn require_engine_endpoint(config: &WorkerConfig) -> Result<&str> {
    let endpoint = config
        .engine_endpoint
        .as_deref()
        .filter(|endpoint| !endpoint.trim().is_empty())
        .ok_or_else(|| SdkError::Configuration {
            message: "Current checkpoint transport requires AGNT5_ENGINE_URL or a non-empty AGNT5_COORDINATOR_ENDPOINT for the combined runtime service".to_string(),
            field: Some("AGNT5_ENGINE_URL".to_string()),
        })?;
    let uri = if endpoint.contains("://") {
        endpoint.to_string()
    } else {
        format!("http://{endpoint}")
    };
    Channel::from_shared(uri).map_err(|error| SdkError::Configuration {
        message: format!("Invalid current Engine endpoint {endpoint}: {error}"),
        field: Some("AGNT5_ENGINE_URL".to_string()),
    })?;
    Ok(endpoint)
}

/// Blacklist patterns for sensitive environment variables
/// These patterns are checked (case-insensitive) to prevent leaking credentials
pub const AGNT5_METADATA_BLACKLIST_PATTERNS: &[&str] = &[
    "_KEY",
    "_SECRET",
    "_TOKEN",
    "_PASSWORD",
    "_CREDENTIAL",
    "_API_KEY",
    "_AUTH_TOKEN",
    "_PRIVATE_KEY",
];

/// Check if an environment variable should be excluded from metadata
/// Returns true if the variable name matches any blacklist pattern
pub fn is_sensitive_env_var(key: &str) -> bool {
    let key_upper = key.to_uppercase();
    AGNT5_METADATA_BLACKLIST_PATTERNS
        .iter()
        .any(|pattern| key_upper.ends_with(pattern))
}

const DEV_SOURCE_ENV: &str = "AGNT5_DEV_SOURCE_SHA256";
const DEV_SOURCE_METADATA: &str = "dev_source_sha256";

fn is_registration_env_var(key: &str) -> bool {
    key.starts_with("AGNT5_") && key != DEV_SOURCE_ENV && !is_sensitive_env_var(key)
}

fn set_dev_source_metadata(metadata: &mut HashMap<String, String>, source: Option<String>) {
    // The worker knows which local source it loaded for this attempt.
    metadata.remove(DEV_SOURCE_METADATA);
    if let Some(source) = source.filter(|source| !source.is_empty()) {
        metadata.insert(DEV_SOURCE_METADATA.into(), source);
    }
}

#[allow(clippy::too_many_arguments)]
fn build_worker_engine_record(
    project_id: String,
    run_id: String,
    event_type: String,
    data: Vec<u8>,
    timestamp_ns: i64,
    step_key: String,
    correlation_id: String,
    parent_event_id: String,
    mut metadata: HashMap<String, String>,
) -> Record {
    if event_type == "run.started" {
        set_dev_source_metadata(&mut metadata, std::env::var(DEV_SOURCE_ENV).ok());
    }
    client::build_engine_record(
        project_id,
        run_id,
        event_type,
        data,
        timestamp_ns,
        step_key,
        correlation_id,
        parent_event_id,
        metadata,
    )
}

/// Collect all AGNT5_* environment variables for registration metadata
/// Excludes sensitive variables based on blacklist patterns.
/// Also injects system info (hostname, OS, arch) as AGNT5_SYS_* keys.
pub fn collect_agnt5_env_vars() -> HashMap<String, String> {
    let mut metadata = HashMap::new();
    for (key, value) in std::env::vars() {
        if is_registration_env_var(&key) {
            metadata.insert(key, value);
        }
    }

    // System info — always set, not overridable by env vars
    if let Ok(h) = hostname::get() {
        metadata.insert(
            "AGNT5_SYS_HOSTNAME".into(),
            h.to_string_lossy().into_owned(),
        );
    }
    metadata.insert("AGNT5_SYS_OS".into(), std::env::consts::OS.into());
    metadata.insert("AGNT5_SYS_ARCH".into(), std::env::consts::ARCH.into());

    metadata
}

fn canonical_project_id_from_metadata(metadata: &HashMap<String, String>) -> Option<String> {
    metadata.get("project_id").cloned()
}

fn with_project_metadata(
    mut metadata: HashMap<String, String>,
    project_id: &str,
) -> HashMap<String, String> {
    if !project_id.is_empty() {
        metadata
            .entry("project_id".to_string())
            .or_insert_with(|| project_id.to_string());
    }
    metadata
}

#[derive(Clone)]
pub struct Worker {
    config: WorkerConfig,
    /// The live pull-slot limit, moved by the event-loop lag the language
    /// binding reports. Slots grow past the base only while it stays low.
    slot_limit: Arc<crate::slot_limit::SlotLimit>,
    components: Vec<ComponentInfo>,
    metadata: HashMap<String, String>,
    /// Project-bound authority learned during external worker discovery.
    /// Shared by every clone and background task so reconnects and checkpoint
    /// flushes do not depend on process-global environment mutation.
    connection_authority: Arc<std::sync::RwLock<HashMap<String, String>>>,
    connection_state: Arc<std::sync::Mutex<ConnectionState>>,
    /// Unified journal event queue (replaces checkpoint_queue, delta_queue, span_export_queue, log_export_queue)
    journal_queue: JournalEventQueue,
    /// Lazily-connected EE gRPC client for WriteCheckpoint unary RPCs.
    /// Used by emit_checkpoint_sync/emit_checkpoint_sync_blocking to persist checkpoints
    /// directly to EE, replacing the old WorkflowCheckpoint→CheckpointAck stream round-trip.
    ee_client: Arc<TokioMutex<Option<ExecutionEngineServiceClient<Channel>>>>,
    /// Tokio runtime handle captured in run() for use by emit_checkpoint_sync_blocking.
    /// Python threads (via PyO3) are NOT tokio threads, so they can't use Handle::current().
    tokio_handle: Arc<std::sync::Mutex<Option<tokio::runtime::Handle>>>,
    /// Tracks which run_ids have is_streaming=true. Ephemeral events are skipped
    /// for non-streaming runs since nobody is listening via SSE.
    streaming_runs: Arc<std::sync::Mutex<HashMap<String, bool>>>,
    /// lease_id stash keyed by invocation_id. Populated on
    /// DispatchComponentRequest receipt (when req.lease_id is non-empty) and
    /// drained on response forward so the echoed lease_id lands in
    /// DispatchComponentResponse.lease_id without requiring language bindings
    /// to thread the value through their handler code.
    pending_lease_ids: Arc<std::sync::Mutex<HashMap<String, String>>>,
    /// The attempts running here, and which of them lost their lease.
    attempts: RunAttempts,
    /// Per-execution stop handles for push lease renewal tasks. Pull slots own
    /// their stop handles directly because each slot awaits one job at a time.
    lease_renewal_stops: Arc<std::sync::Mutex<HashMap<String, tokio::sync::oneshot::Sender<()>>>>,
    /// Optional language-registered cooperative cancel hook. When set, a
    /// CancelExecution invokes it with the run_id so the language binding can
    /// cancel its own task/promise (raising CancelledError / aborting the
    /// AbortSignal), letting the handler unwind and run cleanup. When absent,
    /// we fall back to the soft oneshot drop above (frees the slot but lets the
    /// language coroutine run to completion).
    cancel_hook: Arc<std::sync::Mutex<Option<Box<dyn Fn(String) + Send + Sync>>>>,
    /// EventStream sender for SSE-only events (EE path). Set during run().
    event_stream_tx: Arc<std::sync::Mutex<Option<flume::Sender<EventStreamMessage>>>>,
    /// Dispatch stream sender (bidirectional gRPC to WC). Used by emit_checkpoint_sync
    /// to flush pending SSE-only events before terminal checkpoints, ensuring they
    /// arrive while the invocation is still tracked in pendingStreamInvocations.
    dispatch_tx: Arc<std::sync::Mutex<Option<flume::Sender<ServiceMessage>>>>,
    /// Lazily-connected Engine gRPC client. When AGNT5_ENGINE_URL is set, all event paths
    /// route through this client instead of the Go EE.
    engine_client: Arc<TokioMutex<Option<EngineClient>>>,
    /// Serializes queue flushes and checkpoints within each run. Unrelated
    /// runs can persist checkpoints concurrently.
    journal_flush_locks: RunFlushLocks,
    /// Pull-slot phase state shared with language event emitters. Ramping is
    /// triggered only after `run.started`, preventing a blocked language event
    /// loop from claiming the worker's full concurrency budget.
    slot_phases: WorkerSlotPhases,
    run_start_mode: RunStartMode,
    /// Set once the operator was told that step state can't come back.
    step_state_recovery_told: Arc<std::sync::atomic::AtomicBool>,
}

// Implement Debug manually to avoid requiring Debug on JournalEventQueue's internals
impl std::fmt::Debug for Worker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Worker")
            .field("config", &self.config)
            .field("components", &self.components)
            .field("metadata", &self.metadata)
            .field(
                "connection_authority",
                &self
                    .connection_authority
                    .read()
                    .unwrap_or_else(|poisoned| poisoned.into_inner()),
            )
            .field("connection_state", &self.connection_state)
            .field("journal_queue_size", &self.journal_queue.len())
            .field("streaming_runs", &self.streaming_runs)
            .finish()
    }
}

/// Extract the cancellation key (run_id) for a dispatched invocation, if this
/// message carries one. Returns None for non-dispatch messages. The run_id is
/// the part of `invocation_id` before the first `:` (sub-invocation suffix).
fn dispatch_run_key(msg: &RuntimeMessage) -> Option<String> {
    match &msg.message_data {
        Some(crate::pb::runtime_message::MessageData::DispatchComponent(req)) => Some(
            req.invocation_id
                .split(':')
                .next()
                .unwrap_or(&req.invocation_id)
                .to_string(),
        ),
        _ => None,
    }
}

fn stamp_dispatch_mode(runtime_message: &mut RuntimeMessage, dispatch_mode: &str) {
    if let Some(crate::pb::runtime_message::MessageData::DispatchComponent(request)) =
        runtime_message.message_data.as_mut()
    {
        request
            .metadata
            .insert("dispatch_mode".to_string(), dispatch_mode.to_string());
    }
}

/// Stamp the durable execution authority carried by one dispatch onto the
/// metadata visible to language handlers. Lifecycle records emitted by those
/// handlers reuse these fields so the runtime can reject writes after the
/// lease expires or moves to another worker.
fn stamp_execution_authority_metadata(
    runtime_message: &mut RuntimeMessage,
    worker_id: &str,
    worker_session_id: &str,
    dispatch_mode: &str,
) {
    let Some(crate::pb::runtime_message::MessageData::DispatchComponent(request)) =
        runtime_message.message_data.as_mut()
    else {
        return;
    };

    request
        .metadata
        .insert("dispatch_mode".to_string(), dispatch_mode.to_string());
    request
        .metadata
        .insert("worker_id".to_string(), worker_id.to_string());
    request.metadata.insert(
        "worker_session_id".to_string(),
        worker_session_id.to_string(),
    );
    request
        .metadata
        .insert("lease_id".to_string(), request.lease_id.clone());
    request
        .metadata
        .insert("lease_attempt".to_string(), request.attempt.to_string());
}

/// Tells the language handler which capabilities this session negotiated,
/// as `"true"` entries in the dispatch metadata. Push and pull dispatch both
/// stamp through here, so a handler sees the same keys on either path.
fn stamp_negotiated_protocol_capabilities(
    runtime_message: &mut RuntimeMessage,
    negotiated: impl Fn(&str) -> bool,
) {
    for capability in [
        crate::client::DURABLE_SUSPENSION_V1_CAPABILITY,
        crate::client::TOOL_POLICY_V1_CAPABILITY,
        crate::client::RESUME_STATE_BY_REFERENCE_V1_CAPABILITY,
    ] {
        if negotiated(capability) {
            stamp_protocol_capability(runtime_message, capability);
        }
    }
}

/// Stamp the capabilities this session negotiated on a dispatch, then its
/// step-write keys. Both the pull and the push path call this, so a dispatch
/// from either carries only what this session and this assignment said.
/// A pushed dispatch has no assignment, so `assignment_has_nothing_recorded`
/// is false for it and its steps use the classic calls.
fn stamp_session_capabilities(
    runtime_message: &mut RuntimeMessage,
    negotiated: impl Fn(&str) -> bool,
    assignment_has_nothing_recorded: bool,
    durable_steps_refusal: Option<String>,
) {
    stamp_negotiated_protocol_capabilities(runtime_message, &negotiated);
    stamp_replay_evidence(
        runtime_message,
        negotiated(crate::client::ACTIVATION_REPLAY_EVIDENCE_V1_CAPABILITY)
            && negotiated(crate::client::DURABLE_ACTIVATION_V1_CAPABILITY),
    );
    stamp_durable_steps_refusal(runtime_message, durable_steps_refusal);
    stamp_activation_writes_gate(
        runtime_message,
        negotiated(crate::client::ACTIVATION_WRITES_V1_CAPABILITY)
            && negotiated(crate::client::DURABLE_ACTIVATION_V1_CAPABILITY),
        assignment_has_nothing_recorded,
    );
}

/// Say whether a step's outcome may carry evidence to get back later, from
/// this session only. A runtime that didn't offer the capability would show
/// that evidence in run events, so a key a caller put in the run's metadata
/// must not turn it on.
fn stamp_replay_evidence(runtime_message: &mut RuntimeMessage, negotiated: bool) {
    let Some(crate::pb::runtime_message::MessageData::DispatchComponent(request)) =
        runtime_message.message_data.as_mut()
    else {
        return;
    };
    let key = crate::client::ACTIVATION_REPLAY_EVIDENCE_V1_CAPABILITY;
    if negotiated {
        request.metadata.insert(key.to_string(), "true".to_string());
    } else {
        request.metadata.remove(key);
    }
}

/// Set why steps and pauses are refused on this dispatch, from this session
/// only: a key a caller put in the run's metadata must not turn steps off.
fn stamp_durable_steps_refusal(runtime_message: &mut RuntimeMessage, refusal: Option<String>) {
    let Some(crate::pb::runtime_message::MessageData::DispatchComponent(request)) =
        runtime_message.message_data.as_mut()
    else {
        return;
    };
    let key = crate::client::DURABLE_ACTIVATION_UNAVAILABLE_METADATA;
    match refusal {
        Some(refusal) => request.metadata.insert(key.to_string(), refusal),
        None => request.metadata.remove(key),
    };
}

/// Set the step-write keys of a dispatch from this session and this
/// assignment only.
///
/// `activations_recorded` and `activation_writes_v1` let a language SDK run a
/// step's body before the runtime says whether the step is already done, so
/// a key a caller put in the run's metadata must never turn that on. Both are
/// removed and set again: the mark only when this assignment carried it, and
/// the capability only when `writes_negotiated` (this session negotiated
/// both step writes and durable activation) and the run had nothing
/// recorded. The run's own metadata can carry `durable_activation_v1` too,
/// so it is never read here.
fn stamp_activation_writes_gate(
    runtime_message: &mut RuntimeMessage,
    writes_negotiated: bool,
    assignment_has_nothing_recorded: bool,
) {
    let Some(crate::pb::runtime_message::MessageData::DispatchComponent(request)) =
        runtime_message.message_data.as_mut()
    else {
        return;
    };
    let metadata = &mut request.metadata;
    metadata.remove(crate::activation_writes::META_ACTIVATIONS_RECORDED);
    metadata.remove(crate::client::ACTIVATION_WRITES_V1_CAPABILITY);
    if !assignment_has_nothing_recorded {
        return;
    }
    metadata.insert(
        crate::activation_writes::META_ACTIVATIONS_RECORDED.to_string(),
        crate::activation_writes::ACTIVATIONS_RECORDED_NONE.to_string(),
    );
    if writes_negotiated {
        metadata.insert(
            crate::client::ACTIVATION_WRITES_V1_CAPABILITY.to_string(),
            "true".to_string(),
        );
    }
}

fn stamp_protocol_capability(runtime_message: &mut RuntimeMessage, capability: &str) {
    let Some(crate::pb::runtime_message::MessageData::DispatchComponent(request)) =
        runtime_message.message_data.as_mut()
    else {
        return;
    };
    request
        .metadata
        .insert(capability.to_string(), "true".to_string());
}

fn canonical_activation_component_config(config: &HashMap<String, String>) -> String {
    let mut entries = config.iter().collect::<Vec<_>>();
    entries.sort_by(|(left, _), (right, _)| left.as_bytes().cmp(right.as_bytes()));
    serde_json::to_string(&serde_json::json!([
        "object",
        entries
            .into_iter()
            .map(|(key, value)| serde_json::json!([key, ["string", value]]))
            .collect::<Vec<_>>()
    ]))
    .expect("canonical activation component config must serialize")
}

fn configured_activation_artifact_sha256(metadata: &HashMap<String, String>) -> Option<String> {
    metadata
        .get("activation_artifact_sha256")
        .cloned()
        .or_else(|| std::env::var("AGNT5_ACTIVATION_ARTIFACT_SHA256").ok())
        .filter(|value| !value.is_empty())
}

/// The artifact identity this worker presents: the configured one when the
/// platform set it, otherwise one derived from the deployment ID.
///
/// The hosted platform always configures it. A self-hosted runtime has no
/// control plane to do so, and without an identity the worker would have to
/// refuse steps and pauses. Deriving
/// it from the deployment ID gives every worker of one deployment the same
/// identity, which is all the run pinning compares.
fn effective_activation_artifact_sha256(metadata: &HashMap<String, String>) -> Option<String> {
    configured_activation_artifact_sha256(metadata)
        .or_else(|| derived_deployment_artifact_sha256(metadata).map(hex::encode))
}

fn decode_activation_artifact_sha256(value: &str) -> Option<[u8; 32]> {
    use base64::Engine as _;

    if let Ok(decoded) = hex::decode(value) {
        if let Ok(digest) = decoded.try_into() {
            return Some(digest);
        }
    }
    [
        base64::engine::general_purpose::STANDARD.decode(value),
        base64::engine::general_purpose::STANDARD_NO_PAD.decode(value),
        base64::engine::general_purpose::URL_SAFE.decode(value),
        base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(value),
    ]
    .into_iter()
    .filter_map(|decoded| decoded.ok())
    .find_map(|decoded| decoded.try_into().ok())
}

fn valid_activation_artifact_sha256(value: &str) -> bool {
    decode_activation_artifact_sha256(value).is_some()
}

fn deployment_artifact_sha256(deployment_id: &str) -> Option<[u8; 32]> {
    let deployment_id = Uuid::parse_str(deployment_id).ok()?.to_string();
    let mut digest = Sha256::new();
    digest.update(DEPLOYMENT_ARTIFACT_DOMAIN);
    digest.update(deployment_id.as_bytes());
    Some(digest.finalize().into())
}

/// Artifact identity for a deployment ID of any shape. A UUID uses the same
/// canonical form as the control plane, so the result matches what it would
/// configure; any other non-empty ID, such as a self-hosted runtime's `local`,
/// is hashed as given.
fn any_deployment_artifact_sha256(deployment_id: &str) -> Option<[u8; 32]> {
    let deployment_id = deployment_id.trim();
    if deployment_id.is_empty() {
        return None;
    }
    deployment_artifact_sha256(deployment_id).or_else(|| {
        let mut digest = Sha256::new();
        digest.update(DEPLOYMENT_ARTIFACT_DOMAIN);
        digest.update(deployment_id.as_bytes());
        Some(digest.finalize().into())
    })
}

fn derived_deployment_artifact_sha256(metadata: &HashMap<String, String>) -> Option<[u8; 32]> {
    ["AGNT5_DEPLOYMENT_ID", "deployment_id"]
        .into_iter()
        .filter_map(|key| metadata.get(key))
        .map(String::as_str)
        .find_map(any_deployment_artifact_sha256)
        .or_else(|| {
            std::env::var("AGNT5_DEPLOYMENT_ID")
                .ok()
                .and_then(|value| any_deployment_artifact_sha256(&value))
        })
}

fn configured_deployment_artifact_sha256(metadata: &HashMap<String, String>) -> Option<[u8; 32]> {
    ["AGNT5_DEPLOYMENT_ID", "deployment_id"]
        .into_iter()
        .filter_map(|key| metadata.get(key))
        .map(String::as_str)
        .find_map(deployment_artifact_sha256)
        .or_else(|| {
            std::env::var("AGNT5_DEPLOYMENT_ID")
                .ok()
                .and_then(|value| deployment_artifact_sha256(&value))
        })
}

fn worker_protocol_capabilities_for_metadata(
    metadata: &HashMap<String, String>,
    config: &WorkerConfig,
) -> Result<(Vec<String>, Vec<String>)> {
    Ok(with_binding_protocol_capabilities(
        durable_protocol_capabilities_for_metadata(metadata)?,
        config,
        step_state_recovery_off(),
    ))
}

/// Adds the capabilities a language binding opted into. They depend on
/// BeginActivation, so a worker that dropped durable activation claims none
/// of them.
fn with_binding_protocol_capabilities(
    (mut supported, required): (Vec<String>, Vec<String>),
    config: &WorkerConfig,
    step_state_recovery_off: bool,
) -> (Vec<String>, Vec<String>) {
    let durable = supported
        .iter()
        .any(|capability| capability == crate::client::DURABLE_ACTIVATION_V1_CAPABILITY);
    // The policy's outcomes arrive only through BeginActivation.
    if durable && config.tool_policy_v1 {
        supported.push(crate::client::TOOL_POLICY_V1_CAPABILITY.to_string());
    }
    // A pause can leave recorded step results out only because those steps
    // replay from the runtime through BeginActivation.
    if durable && config.resume_state_by_reference_v1 {
        supported.push(crate::client::RESUME_STATE_BY_REFERENCE_V1_CAPABILITY.to_string());
    }
    // The runtime sees a step around a question only if its start is recorded.
    // Never required: a runtime that doesn't know it would refuse the worker.
    if durable && config.step_scoped_questions_v1 {
        supported.push(crate::client::STEP_SCOPED_QUESTIONS_V1_CAPABILITY.to_string());
    }
    // A step's evidence comes back in the answer to BeginActivation.
    if durable && config.activation_replay_evidence_v1 && !step_state_recovery_off {
        supported.push(crate::client::ACTIVATION_REPLAY_EVIDENCE_V1_CAPABILITY.to_string());
    }
    // A fault's error arrives only through BeginActivation.
    if durable && config.injected_faults_v1 {
        supported.push(crate::client::INJECTED_FAULTS_V1_CAPABILITY.to_string());
    }
    (supported, required)
}

/// Whether `AGNT5_STEP_STATE_RECOVERY=off` turned off recording what steps
/// change in a workflow's state, and making those changes again.
fn step_state_recovery_off() -> bool {
    step_state_recovery_off_requested(std::env::var(STEP_STATE_RECOVERY_ENV).ok().as_deref())
}

fn step_state_recovery_off_requested(value: Option<&str>) -> bool {
    value.is_some_and(|value| value.trim().eq_ignore_ascii_case("off"))
}

/// Tells the operator once that this worker's workflows can lose the state
/// their finished steps set. The worker registers again every hour and after
/// each lost connection, and clones share the mark, so it isn't repeated.
#[derive(Clone)]
struct StepStateRecoveryNotice {
    has_workflows: bool,
    binding_recovers_state: bool,
    turned_off: bool,
    told: Arc<std::sync::atomic::AtomicBool>,
}

impl StepStateRecoveryNotice {
    fn new(has_workflows: bool, binding_recovers_state: bool, turned_off: bool) -> Self {
        Self {
            has_workflows,
            binding_recovers_state,
            turned_off,
            told: Arc::default(),
        }
    }

    /// The warning for a session that did or didn't negotiate the capability.
    fn take(&self, negotiated: bool) -> Option<String> {
        if negotiated || !self.has_workflows || !self.binding_recovers_state {
            return None;
        }
        if self.told.swap(true, std::sync::atomic::Ordering::AcqRel) {
            return None;
        }
        let cause = if self.turned_off {
            "AGNT5_STEP_STATE_RECOVERY=off is set on this worker"
        } else {
            "its runtime doesn't offer activation_replay_evidence_v1"
        };
        Some(format!(
            "workflow state set by finished steps isn't recorded, because {cause}; a run that moves to another worker goes on without it"
        ))
    }

    fn warn_if_needed(&self, client: &WorkerCoordinatorClient) {
        // A worker without durable steps already said that steps and pauses
        // fail on it, or runs on a runtime that has none.
        if !client.negotiated_protocol_capability(crate::client::DURABLE_ACTIVATION_V1_CAPABILITY) {
            return;
        }
        let negotiated = client.negotiated_protocol_capability(
            crate::client::ACTIVATION_REPLAY_EVIDENCE_V1_CAPABILITY,
        );
        if let Some(warning) = self.take(negotiated) {
            eprintln!("[WARN] agnt5 {warning}");
        }
    }
}

/// Why this worker can't use the durable steps its runtime offers, or None.
fn session_durable_steps_refusal(
    client: &WorkerCoordinatorClient,
    metadata: &HashMap<String, String>,
) -> Option<String> {
    client.durable_activation_withheld().then(|| {
        let (accepted, _) = crate::client::worker_protocol_capabilities();
        let mode_allows = accepted
            .iter()
            .any(|capability| capability == crate::client::DURABLE_ACTIVATION_V1_CAPABILITY);
        durable_steps_refusal(metadata, mode_allows)
    })
}

/// What keeps this worker from using durable steps, and what to change.
fn durable_steps_refusal(metadata: &HashMap<String, String>, mode_allows: bool) -> String {
    if !mode_allows {
        return "durable steps are turned off for this worker; remove AGNT5_DURABLE_ACTIVATION_MODE=disabled"
            .to_string();
    }
    artifact_identity_problem(metadata)
        .unwrap_or("this worker didn't accept the runtime's durable steps")
        .to_string()
}

/// Why this worker has no artifact identity it can use, or None when it has.
fn artifact_identity_problem(metadata: &HashMap<String, String>) -> Option<&'static str> {
    let Some(artifact) = effective_activation_artifact_sha256(metadata) else {
        return Some("the worker has no deployment to identify its code by; set AGNT5_DEPLOYMENT_ID or AGNT5_ACTIVATION_ARTIFACT_SHA256");
    };
    let Some(digest) = decode_activation_artifact_sha256(&artifact) else {
        return Some("the configured activation artifact is not a SHA-256; unset AGNT5_ACTIVATION_ARTIFACT_SHA256 to use the deployment's own");
    };
    configured_deployment_artifact_sha256(metadata)
        .is_some_and(|expected| expected != digest)
        .then_some("the configured activation artifact does not match the worker's deployment; unset AGNT5_ACTIVATION_ARTIFACT_SHA256 to use the deployment's own")
}

fn durable_protocol_capabilities_for_metadata(
    metadata: &HashMap<String, String>,
) -> Result<(Vec<String>, Vec<String>)> {
    let (supported, required) = crate::client::worker_protocol_capabilities();
    if !supported
        .iter()
        .any(|capability| capability == crate::client::DURABLE_ACTIVATION_V1_CAPABILITY)
    {
        return Ok((supported, required));
    }
    let Some(message) = artifact_identity_problem(metadata) else {
        return Ok((supported, required));
    };
    if required
        .iter()
        .any(|capability| capability == crate::client::DURABLE_ACTIVATION_V1_CAPABILITY)
    {
        return Err(SdkError::Activation {
            message: message.to_string(),
            code: crate::error::ErrorCode::DurabilityUnavailable,
            activation_id: None,
            attempt: None,
        });
    }
    eprintln!(
        "[WARN] agnt5 durable activation degraded: {message}; until then, steps and pauses fail on this worker if its runtime offers durable ones"
    );
    Ok((Vec::new(), Vec::new()))
}

fn activation_definition_configs(components: &[ComponentInfo]) -> HashMap<String, String> {
    components
        .iter()
        .map(|component| {
            (
                component.name.clone(),
                canonical_activation_component_config(&component.config),
            )
        })
        .collect()
}

fn stamp_activation_dispatch_metadata(
    runtime_message: &mut RuntimeMessage,
    worker_id: &str,
    worker_session_id: &str,
    service_version: &str,
    worker_metadata: &HashMap<String, String>,
    definition_configs: &HashMap<String, String>,
) -> Result<()> {
    let Some(crate::pb::runtime_message::MessageData::DispatchComponent(request)) =
        runtime_message.message_data.as_mut()
    else {
        return Ok(());
    };

    request.metadata.insert(
        crate::client::DURABLE_ACTIVATION_V1_CAPABILITY.to_string(),
        "true".to_string(),
    );
    request
        .metadata
        .insert("worker_id".to_string(), worker_id.to_string());
    request.metadata.insert(
        "worker_session_id".to_string(),
        worker_session_id.to_string(),
    );
    request
        .metadata
        .insert("lease_id".to_string(), request.lease_id.clone());
    request
        .metadata
        .entry("run_authority".to_string())
        .or_insert_with(|| request.invocation_id.clone());
    // Always this dispatch's lease. An SDK copies this metadata onto its events,
    // so a resumed or retried run's metadata can hold the previous lease, and the
    // runtime refuses new steps under that one.
    request
        .metadata
        .insert("lease_authority".to_string(), request.lease_id.clone());
    request
        .metadata
        .insert("component_name".to_string(), request.component_name.clone());
    request.metadata.insert(
        "activation_definition_version".to_string(),
        service_version.to_string(),
    );
    request.metadata.insert(
        "activation_definition_config".to_string(),
        definition_configs
            .get(&request.component_name)
            .cloned()
            .unwrap_or_else(|| "[\"object\",[]]".to_string()),
    );

    if let Some(value) = worker_metadata.get("project_id") {
        request
            .metadata
            .entry("project_id".to_string())
            .or_insert_with(|| value.clone());
    }
    let worker_artifact =
        effective_activation_artifact_sha256(worker_metadata).ok_or_else(|| {
            SdkError::Activation {
                message: "negotiated durable activation is missing the worker artifact identity"
                    .to_string(),
                code: crate::error::ErrorCode::DurabilityUnavailable,
                activation_id: None,
                attempt: None,
            }
        })?;
    let worker_digest = decode_activation_artifact_sha256(&worker_artifact).ok_or_else(|| {
        SdkError::Activation {
            message: "negotiated durable activation has an invalid worker artifact identity"
                .to_string(),
            code: crate::error::ErrorCode::DurabilityUnavailable,
            activation_id: None,
            attempt: None,
        }
    })?;
    if let Some(run_artifact) = request.metadata.get("activation_artifact_sha256") {
        if decode_activation_artifact_sha256(run_artifact) != Some(worker_digest) {
            return Err(SdkError::Activation {
                message:
                    "worker artifact identity does not match the run's pinned deployment artifact"
                        .to_string(),
                code: crate::error::ErrorCode::NondeterministicReplay,
                activation_id: None,
                attempt: None,
            });
        }
    } else {
        request
            .metadata
            .insert("activation_artifact_sha256".to_string(), worker_artifact);
    }
    Ok(())
}

// Tokio JoinHandles detach on drop. Background work owned by a pull slot or
// supervisor must stop when that owner is aborted, including an in-progress RPC.
struct AbortTaskOnDrop(tokio::task::AbortHandle);

impl Drop for AbortTaskOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn wait_for_worker_shutdown_signal() -> std::io::Result<()> {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result,
            _ = terminate.recv() => Ok(()),
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await
}

async fn wait_for_pull_stop(stop: &mut tokio::sync::watch::Receiver<bool>) {
    let _ = stop.wait_for(|stopping| *stopping).await;
}

async fn wait_for_poll_or_shutdown<T>(
    poll: impl Future<Output = T>,
    stop: &mut tokio::sync::watch::Receiver<bool>,
) -> Option<T> {
    tokio::select! {
        // Keep an assignment already available locally when shutdown races its
        // reply. Cancelling an unresolved poll does not prove no lease exists;
        // any unknown grant retains its ordinary runtime expiry and fences.
        biased;
        result = poll => Some(result),
        _ = wait_for_pull_stop(stop) => None,
    }
}

fn revoke_active_pull_slots(
    slot_phases: &WorkerSlotPhases,
    attempts: &RunAttempts,
    cancel_hook: &CancelHook,
) {
    let runs = slot_phases
        .lock_state()
        .entries
        .keys()
        .cloned()
        .collect::<Vec<_>>();
    for run_id in runs {
        revoke_execution_authority(&run_id, "", attempts, cancel_hook);
    }
}

// RAII guard so the in-flight count is decremented even if a handler panics or
// is cancelled. Parked polling also uses it for outstanding poll counts.
struct InFlightGuard(Arc<std::sync::atomic::AtomicUsize>);

impl InFlightGuard {
    fn enter(c: &Arc<std::sync::atomic::AtomicUsize>) -> Self {
        c.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        InFlightGuard(c.clone())
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
    }
}

struct DispatchResponseEnvelope {
    invocation_id: String,
    metadata: HashMap<String, String>,
    attempt: i32,
    lease_id: String,
}

fn dispatch_response_envelope(
    runtime_message: &RuntimeMessage,
) -> Option<DispatchResponseEnvelope> {
    let crate::pb::runtime_message::MessageData::DispatchComponent(request) =
        runtime_message.message_data.as_ref()?
    else {
        return None;
    };
    Some(DispatchResponseEnvelope {
        invocation_id: request.invocation_id.clone(),
        metadata: request.metadata.clone(),
        attempt: request.attempt,
        lease_id: request.lease_id.clone(),
    })
}

async fn execute_runtime_message_for_response<F, Fut>(
    worker_name: &str,
    response_worker_id: &str,
    mut runtime_message: RuntimeMessage,
    response_tx: flume::Sender<ServiceMessage>,
    handler: F,
    in_flight: Arc<std::sync::atomic::AtomicUsize>,
    attempts: RunAttempts,
    dispatch_mode: &'static str,
) -> Option<ServiceMessage>
where
    F: Fn(RuntimeMessage, flume::Sender<ServiceMessage>) -> Fut + Send + Clone + 'static,
    Fut: std::future::Future<Output = Result<Option<ServiceMessage>>> + Send + 'static,
{
    let _in_flight = InFlightGuard::enter(&in_flight);
    let tx_clone = response_tx.clone();
    stamp_dispatch_mode(&mut runtime_message, dispatch_mode);
    let dispatch_envelope = dispatch_response_envelope(&runtime_message);

    let run_key = dispatch_run_key(&runtime_message);
    let lease = dispatch_envelope
        .as_ref()
        .map(|envelope| envelope.lease_id.clone())
        .unwrap_or_default();
    if run_key
        .as_deref()
        .is_some_and(|run_id| attempts.is_revoked(run_id, &lease))
    {
        warn!(
            "Worker {} refusing dispatch after local execution authority was revoked",
            worker_name
        );
        return None;
    }
    let result = if let Some(run_id) = run_key.as_deref() {
        let (_dispatch, stopped) = attempts.enter(run_id, &lease);
        tokio::select! {
            res = handler(runtime_message, tx_clone) => Some(res),
            Ok(()) = stopped => None,
        }
    } else {
        Some(handler(runtime_message, tx_clone).await)
    };

    if run_key
        .as_deref()
        .is_some_and(|run_id| attempts.is_revoked(run_id, &lease))
    {
        warn!(
            "Worker {} suppressing response after execution authority loss",
            worker_name
        );
        return None;
    }

    let response = match result {
        Some(Ok(Some(mut response))) => {
            // Named here, while the dispatch is known: by the time the response
            // is sent, the run may have been handed out under another lease.
            if let Some(crate::pb::service_message::MessageType::FunctionResponse(answer)) =
                &mut response.message_type
            {
                if answer.lease_id.is_empty() {
                    answer.lease_id = lease;
                }
            }
            Some(response)
        }
        Some(Ok(None)) => None,
        Some(Err(SdkError::DurableSuspension { suspension })) => {
            dispatch_envelope.as_ref().map(|envelope| {
                durable_suspension_service_message(response_worker_id, envelope, *suspension)
            })
        }
        Some(Err(e)) => {
            error!("Worker {} handler error: {}", worker_name, e);
            dispatch_envelope.as_ref().map(|envelope| {
                let mut metadata = envelope.metadata.clone();
                metadata.insert("error_code".to_string(), "HANDLER_ERROR".to_string());
                ServiceMessage {
                    worker_id: response_worker_id.to_string(),
                    metadata: HashMap::new(),
                    message_type: Some(crate::pb::service_message::MessageType::FunctionResponse(
                        DispatchComponentResponse {
                            invocation_id: envelope.invocation_id.clone(),
                            success: false,
                            error_message: e.to_string(),
                            metadata,
                            event_type: "run.failed".to_string(),
                            attempt: envelope.attempt,
                            lease_id: envelope.lease_id.clone(),
                            ..Default::default()
                        },
                    )),
                }
            })
        }
        None => {
            debug!("Worker {} invocation cancelled by request", worker_name);
            None
        }
    };

    response
}

async fn execute_runtime_message<F, Fut>(
    worker: &Worker,
    worker_name: &str,
    runtime_message: RuntimeMessage,
    response_tx: flume::Sender<ServiceMessage>,
    handler: F,
    in_flight: Arc<std::sync::atomic::AtomicUsize>,
) where
    F: Fn(RuntimeMessage, flume::Sender<ServiceMessage>) -> Fut + Send + Clone + 'static,
    Fut: std::future::Future<Output = Result<Option<ServiceMessage>>> + Send + 'static,
{
    let run_id = dispatch_run_key(&runtime_message);
    let lease = dispatch_response_envelope(&runtime_message)
        .map(|envelope| envelope.lease_id)
        .unwrap_or_default();
    if let Some(response) = execute_runtime_message_for_response(
        worker_name,
        &worker.config.worker_id,
        runtime_message,
        response_tx.clone(),
        handler,
        in_flight,
        worker.attempts.clone(),
        "push",
    )
    .await
    {
        if let Some(run_id) = run_id.filter(|_| !is_cancelled_worker_response(&response)) {
            worker.send_events_before_push_result(&run_id, &lease).await;
        }
        if let Err(e) = response_tx.send_async(response).await {
            error!("Worker {} failed to send response: {}", worker_name, e);
        }
    }
}

fn durable_suspension_service_message(
    worker_id: &str,
    envelope: &DispatchResponseEnvelope,
    suspension: crate::pb::WorkerSuspension,
) -> ServiceMessage {
    ServiceMessage {
        worker_id: worker_id.to_string(),
        metadata: HashMap::new(),
        message_type: Some(crate::pb::service_message::MessageType::FunctionResponse(
            DispatchComponentResponse {
                invocation_id: envelope.invocation_id.clone(),
                success: true,
                result: Some(
                    crate::pb::dispatch_component_response::Result::WorkerSuspension(suspension),
                ),
                error_message: String::new(),
                metadata: envelope.metadata.clone(),
                event_type: "workflow.paused".to_string(),
                content_index: 0,
                sequence: 0,
                attempt: envelope.attempt,
                source_timestamp_ns: 0,
                lease_id: envelope.lease_id.clone(),
            },
        )),
    }
}

struct PolledJobCompletion {
    job_id: String,
    success: bool,
    output_data: Vec<u8>,
    error_message: String,
    error_code: String,
    event_type: String,
    metadata: HashMap<String, String>,
    lease_id: String,
    attempt: u32,
}

#[async_trait::async_trait]
trait CompleteJobSender: Send {
    async fn send_complete_job(
        &mut self,
        request: CompleteJobRequest,
    ) -> Result<CompleteJobResponse>;
}

#[async_trait::async_trait]
impl CompleteJobSender for WorkerCoordinatorClient {
    async fn send_complete_job(
        &mut self,
        request: CompleteJobRequest,
    ) -> Result<CompleteJobResponse> {
        self.complete_job(request).await
    }
}

/// The worker session a pull worker holds now. A session's token expires after
/// an hour, and the runtime lets a worker's newer session finish the leases of
/// its older one, so work that outlives a session carries on under the next.
#[async_trait::async_trait]
trait WorkerSessionSource: Send + Sync {
    async fn current(&self) -> String;

    /// Replace `observed`, which the runtime refused. True once the worker
    /// holds another session.
    async fn refresh(&self, observed: &str) -> bool;
}

/// Registers a new session itself, because a worker whose slots are all busy
/// has no poll to notice the expiry.
struct ParkedWorkerSession {
    client: WorkerCoordinatorClient,
    session_id: Arc<TokioMutex<String>>,
    registration: ParkedWorkerSessionRegistration,
    refresh_lock: Arc<TokioMutex<()>>,
    slot_idx: usize,
}

#[async_trait::async_trait]
impl WorkerSessionSource for ParkedWorkerSession {
    async fn current(&self) -> String {
        self.session_id.lock().await.clone()
    }

    async fn refresh(&self, observed: &str) -> bool {
        let mut client = self.client.clone();
        // Registration retries transient failures without end; the caller has
        // a lease running out, so give up and let it try again.
        tokio::time::timeout(
            PARKED_WORKER_SESSION_REFRESH_TIMEOUT,
            refresh_parked_worker_session(
                &mut client,
                &self.session_id,
                observed,
                &self.registration,
                self.slot_idx,
                &self.refresh_lock,
            ),
        )
        .await
        .unwrap_or(false)
    }
}

#[async_trait::async_trait]
trait LeaseRenewalSender: Send {
    /// Whether the lease is meant to run out. What follows from that is then
    /// no fault, and whoever decided it says so once.
    fn lets_lease_end(&self) -> bool {
        false
    }

    async fn send_lease_renewal(
        &mut self,
        request: RenewJobLeaseRequest,
    ) -> Result<RenewJobLeaseResponse>;
}

#[async_trait::async_trait]
impl LeaseRenewalSender for WorkerCoordinatorClient {
    async fn send_lease_renewal(
        &mut self,
        request: RenewJobLeaseRequest,
    ) -> Result<RenewJobLeaseResponse> {
        self.renew_job_lease(request).await
    }
}

#[async_trait::async_trait]
trait EntityStateSender: Send {
    async fn send_get_entity_state(
        &mut self,
        request: GetEntityStateRequest,
    ) -> Result<GetEntityStateResponse>;

    async fn send_put_entity_state(
        &mut self,
        request: PutEntityStateRequest,
    ) -> Result<PutEntityStateResponse>;
}

#[async_trait::async_trait]
impl EntityStateSender for WorkerCoordinatorClient {
    async fn send_get_entity_state(
        &mut self,
        request: GetEntityStateRequest,
    ) -> Result<GetEntityStateResponse> {
        self.get_entity_state(request).await
    }

    async fn send_put_entity_state(
        &mut self,
        request: PutEntityStateRequest,
    ) -> Result<PutEntityStateResponse> {
        self.put_entity_state(request).await
    }
}

#[allow(clippy::too_many_arguments)]
async fn parked_runtime_service_response<S: EntityStateSender>(
    sender: &mut S,
    service_message: &ServiceMessage,
    project_id: &str,
    run_id: &str,
    worker_id: &str,
    session: &dyn WorkerSessionSource,
    lease_id: &str,
    attempt: u32,
) -> Option<RuntimeMessage> {
    let service_message::MessageType::RuntimeService(request) =
        service_message.message_type.as_ref()?
    else {
        return None;
    };

    let request_id = request.request_id.clone();
    let response = match request.operation.as_ref() {
        Some(runtime_service_request::Operation::EntityStateLoad(load)) => {
            let mut read = GetEntityStateRequest {
                project_id: project_id.to_string(),
                entity_type: load.entity_type.clone(),
                entity_key: load.entity_key.clone(),
                scope: load.scope.clone(),
                scope_id: load.scope_id.clone(),
                run_id: run_id.to_string(),
                worker_id: worker_id.to_string(),
                worker_session_id: session.current().await,
                lease_id: lease_id.to_string(),
                attempt: Some(attempt),
            };
            let mut result = sender.send_get_entity_state(read.clone()).await;
            // The session can end while the run goes on. Naming it on a read
            // must not make the read fail where it used to work.
            if matches!(&result, Err(error) if is_worker_session_refresh_required_error(error))
                && session.refresh(&read.worker_session_id).await
            {
                read.worker_session_id = session.current().await;
                result = sender.send_get_entity_state(read).await;
            }
            match result {
                Ok(result) => RuntimeServiceResponse {
                    request_id,
                    success: true,
                    error_message: String::new(),
                    result: Some(runtime_service_response::Result::EntityStateLoad(
                        EntityStateLoadResult {
                            found: result.found,
                            state_json: result.state_json,
                            version: result.version,
                        },
                    )),
                },
                Err(error) => RuntimeServiceResponse {
                    request_id,
                    success: false,
                    error_message: error.to_string(),
                    result: None,
                },
            }
        }
        Some(runtime_service_request::Operation::EntityStateSave(save)) => {
            let mut write = PutEntityStateRequest {
                project_id: project_id.to_string(),
                entity_type: save.entity_type.clone(),
                entity_key: save.entity_key.clone(),
                scope: save.scope.clone(),
                scope_id: save.scope_id.clone(),
                state_json: save.state_json.clone(),
                expected_version: save.expected_version,
                run_id: run_id.to_string(),
                worker_id: worker_id.to_string(),
                worker_session_id: session.current().await,
                lease_id: lease_id.to_string(),
                attempt: Some(attempt),
                operation_id: request.request_id.clone(),
            };
            let mut result = sender.send_put_entity_state(write.clone()).await;
            // The runtime refuses an ended session before it writes, so the
            // same save goes again. Its version and operation are unchanged,
            // so it can't be applied twice.
            if matches!(&result, Err(error) if is_worker_session_refresh_required_error(error))
                && session.refresh(&write.worker_session_id).await
            {
                write.worker_session_id = session.current().await;
                result = sender.send_put_entity_state(write).await;
            }
            match result {
                Ok(result) => RuntimeServiceResponse {
                    request_id,
                    success: true,
                    error_message: String::new(),
                    result: Some(runtime_service_response::Result::EntityStateSave(
                        EntityStateSaveResult {
                            new_version: result.new_version,
                        },
                    )),
                },
                Err(error) => RuntimeServiceResponse {
                    request_id,
                    success: false,
                    error_message: error.to_string(),
                    result: None,
                },
            }
        }
        _ => RuntimeServiceResponse {
            request_id,
            success: false,
            error_message: "runtime service operation is not available through parked polling yet"
                .to_string(),
            result: None,
        },
    };

    Some(RuntimeMessage {
        worker_id: worker_id.to_string(),
        message_type: RuntimeMessageType::RuntimeService as i32,
        metadata: HashMap::new(),
        message_data: Some(runtime_message::MessageData::RuntimeServiceResponse(
            response,
        )),
    })
}

/// A finished attempt's hold on its lease, which the renewal task keeps and
/// gives up through `attempts`.
struct HeldLease<'a> {
    attempts: &'a RunAttempts,
    run_id: &'a str,
    lease_id: &'a str,
    give_up_at: tokio::time::Instant,
}

impl<'a> HeldLease<'a> {
    fn new(attempts: &'a RunAttempts, run_id: &'a str, lease_id: &'a str) -> Self {
        Self {
            attempts,
            run_id,
            lease_id,
            give_up_at: tokio::time::Instant::now() + PARKED_COMPLETE_JOB_GIVE_UP_AFTER,
        }
    }

    /// Whether delivering the run's result is still this worker's to try.
    fn may_deliver(&self) -> bool {
        tokio::time::Instant::now() < self.give_up_at
            && !self.attempts.is_revoked(self.run_id, self.lease_id)
    }
}

/// How `complete_job_with_retry` spaces and bounds its tries.
struct CompletionRetry {
    /// Tries for a refusal that isn't known to be final.
    refused_attempts: usize,
    attempt_timeout: Duration,
    /// The first pause. It doubles up to `max_delay`.
    delay: Duration,
    max_delay: Duration,
}

const PARKED_COMPLETION_RETRY: CompletionRetry = CompletionRetry {
    refused_attempts: PARKED_COMPLETE_JOB_ATTEMPTS,
    attempt_timeout: PARKED_COMPLETE_JOB_ATTEMPT_TIMEOUT,
    delay: PARKED_COMPLETE_JOB_RETRY_DELAY,
    max_delay: PARKED_COMPLETE_JOB_MAX_RETRY_DELAY,
};

/// The runtime decided against this completion, so another try can't pass:
/// the request is invalid, the lease is no longer this worker's, or the run
/// already has another outcome.
fn is_final_completion_refusal(error: &SdkError) -> bool {
    match error {
        SdkError::InvalidArgument { .. } => true,
        SdkError::Rejected { status, .. } => {
            status.code() == tonic::Code::AlreadyExists
                || status.message().contains("lease fence mismatch")
        }
        _ => false,
    }
}

/// Send a finished run's result until the runtime takes it. While a partition
/// changes leader the runtime can't answer for longer than a few tries, and
/// the run would be executed again if its result were dropped, so keep trying
/// for as long as the worker holds the lease. Sending the same result twice is
/// safe: the runtime matches it to the first.
async fn complete_job_with_retry<S: CompleteJobSender>(
    sender: &mut S,
    request: &CompleteJobRequest,
    session: &dyn WorkerSessionSource,
    lease: &HeldLease<'_>,
    retry: &CompletionRetry,
) -> Result<()> {
    let job_id = &request.job_id;
    let mut attempt = 0usize;
    let mut refusals = 0usize;
    let mut delay = retry.delay;
    let mut retried_new_session = false;

    loop {
        attempt += 1;
        // The session can be replaced between two tries.
        let mut request = request.clone();
        request.worker_session_id = session.current().await;
        let sent_session = request.worker_session_id.clone();
        let error =
            match tokio::time::timeout(retry.attempt_timeout, sender.send_complete_job(request))
                .await
            {
                Ok(Ok(response)) if response.acknowledged => return Ok(()),
                Ok(Ok(_)) => {
                    SdkError::Internal(format!("CompleteJob was not acknowledged for job {job_id}"))
                }
                Ok(Err(error)) if is_final_completion_refusal(&error) => return Err(error),
                Ok(Err(error)) => error,
                Err(_) => SdkError::Timeout {
                    message: format!("CompleteJob timed out for job {job_id}"),
                    operation: "CompleteJob".to_string(),
                    duration_ms: Some(retry.attempt_timeout.as_millis() as u64),
                },
            };

        let session_refused = is_worker_session_refresh_required_error(&error);
        if matches!(error, SdkError::Rejected { .. }) && !session_refused {
            refusals += 1;
            if refusals >= retry.refused_attempts {
                return Err(error);
            }
        }
        if !lease.may_deliver() {
            return Err(error);
        }
        warn!("CompleteJob attempt {attempt} failed for job_id={job_id}; retrying: {error}");
        // Go again at once under a new session, but only once: a runtime that
        // refuses that one too must not be asked for sessions without a pause.
        if session_refused && session.refresh(&sent_session).await && !retried_new_session {
            retried_new_session = true;
        } else {
            // Spread out, because every run on the partition is waiting for
            // the same leader.
            tokio::time::sleep(delay.mul_f64(1.0 - rand::random::<f64>() * 0.2)).await;
            delay = (delay * 2).min(retry.max_delay);
        }
        if !lease.may_deliver() {
            return Err(error);
        }
    }
}

fn polled_job_completion_from_service_message(
    service_message: &ServiceMessage,
    assigned_job_id: &str,
    assigned_lease_id: &str,
    assigned_attempt: u32,
    assigned_completion_metadata: &HashMap<String, String>,
) -> Option<PolledJobCompletion> {
    match &service_message.message_type {
        Some(crate::pb::service_message::MessageType::FunctionResponse(resp))
            if is_terminal_worker_response(&resp.event_type) =>
        {
            let output_data = match &resp.result {
                Some(crate::pb::dispatch_component_response::Result::OutputData(data)) => {
                    data.clone()
                }
                _ => Vec::new(),
            };

            let mut metadata = resp.metadata.clone();
            for key in ASSIGNMENT_AUTHORED_RETRY_METADATA_KEYS {
                metadata.remove(*key);
            }
            metadata.extend(assigned_completion_metadata.clone());

            Some(PolledJobCompletion {
                job_id: assigned_job_id.to_string(),
                success: resp.success,
                output_data,
                error_message: resp.error_message.clone(),
                error_code: metadata.get("error_code").cloned().unwrap_or_default(),
                event_type: resp.event_type.clone(),
                metadata,
                lease_id: assigned_lease_id.to_string(),
                attempt: assigned_attempt,
            })
        }
        _ => None,
    }
}

fn polled_job_suspension_request(
    service_message: &ServiceMessage,
    project_id: &str,
    run_id: &str,
) -> Option<crate::pb::SuspendActivationRequest> {
    let Some(crate::pb::service_message::MessageType::FunctionResponse(response)) =
        &service_message.message_type
    else {
        return None;
    };
    let Some(crate::pb::dispatch_component_response::Result::WorkerSuspension(suspension)) =
        &response.result
    else {
        return None;
    };
    Some(crate::pb::SuspendActivationRequest {
        project_id: project_id.to_string(),
        run_id: run_id.to_string(),
        activation_id: suspension.activation_id.clone(),
        attempt: suspension.attempt,
        fence_token: suspension.fence_token.clone(),
        timer_key: suspension.timer_key.clone(),
        ready_at_ms: suspension.ready_at_ms,
        input_digest: suspension.input_digest.clone(),
        definition_digest: suspension.definition_digest.clone(),
        continuation: suspension.continuation.clone(),
        delay_ms: suspension.delay_ms,
    })
}

async fn wait_for_parked_run_events_flush(
    journal_queue: &JournalEventQueue,
    journal_flush_locks: &RunFlushLocks,
    run_id: &str,
    lease: &HeldLease<'_>,
) -> bool {
    // Subscribed before the first check, so a drain between the check and
    // the wait still wakes us.
    let mut drained = journal_queue.subscribe_drained();
    loop {
        {
            // The periodic sender holds this run's barrier until its drained
            // events have been acknowledged or requeued. If this run is absent
            // while we hold it, CompleteJob cannot overtake a child event.
            let barrier = journal_flush_locks.lock_run(run_id);
            let Ok(_flush_guard) = tokio::time::timeout_at(lease.give_up_at, barrier).await else {
                return false;
            };
            if !journal_queue.contains_run(run_id) {
                // The flusher can have let go of live events that are still
                // on their way.
                journal_flush_locks
                    .live
                    .settle(run_id, LIVE_EVENTS_MAY_HOLD_A_RUNS_END_FOR)
                    .await;
                return true;
            }
        }
        // While the runtime can't take events, the result waits behind them.
        if !lease.may_deliver() {
            return false;
        }
        // The completion is waiting on this run's events, so ask for them
        // now, then wake when events leave the queue. Rechecking after an
        // interval anyway keeps a drain the signal missed from stranding us.
        journal_queue.flush_soon();
        let recheck = Duration::from_millis(journal_queue.flush_interval_ms().clamp(1, 1_000));
        let _ = tokio::time::timeout(recheck, drained.changed()).await;
    }
}

fn complete_job_request_from_polled_completion(
    worker_id: &str,
    worker_session_id: &str,
    tenant_id: &str,
    completion: PolledJobCompletion,
    lifecycle_records: Vec<Record>,
) -> CompleteJobRequest {
    let mut metadata = completion.metadata;
    metadata.insert("completion_event_type".to_string(), completion.event_type);
    CompleteJobRequest {
        job_id: completion.job_id,
        worker_id: worker_id.to_string(),
        success: completion.success,
        output_data: completion.output_data,
        error_message: completion.error_message,
        error_code: completion.error_code,
        metadata,
        project_id: tenant_id.to_string(),
        lease_id: completion.lease_id,
        worker_session_id: worker_session_id.to_string(),
        attempt: Some(completion.attempt),
        lifecycle_records,
    }
}

/// Caps mirrored from the runtime contract
/// (`docs/contracts/pull-completion-lifecycle-v1.md`). A bundle over either
/// bound is appended inline instead.
const PULL_LIFECYCLE_MAX_RECORDS: usize = 32;
const PULL_LIFECYCLE_MAX_BYTES: usize = 256 * 1024;

/// Held journal events for one run, split into the durable records that may
/// ride inside `CompleteJob` and the SSE-only events handed back to the
/// periodic flusher.
struct HeldRunEvents {
    records: Vec<Record>,
    durable: Vec<JournalEventMessage>,
    transient: Vec<JournalEventMessage>,
}

impl HeldRunEvents {
    fn record_bytes(&self) -> usize {
        self.records
            .iter()
            .map(|record| {
                record.data.len()
                    + record
                        .metadata
                        .iter()
                        .map(|(key, value)| key.len() + value.len())
                        .sum::<usize>()
            })
            .sum()
    }

    fn within_bundle_caps(&self) -> bool {
        self.records.len() <= PULL_LIFECYCLE_MAX_RECORDS
            && self.record_bytes() <= PULL_LIFECYCLE_MAX_BYTES
    }
}

/// The lease the attempt that sent `metadata` ran under, or empty.
fn lease_in(metadata: &HashMap<String, String>) -> &str {
    metadata.get("lease_id").map_or("", String::as_str)
}

fn event_is_from_replaced_attempt(attempts: &RunAttempts, event: &JournalEventMessage) -> bool {
    let run_id = event.run_id.split(':').next().unwrap_or(&event.run_id);
    attempts.is_replaced(run_id, lease_in(&event.metadata))
}

/// How long a step, and the background flusher, wait for a run's live-only
/// events. Long enough for a healthy runtime to take them first, so a viewer
/// sees them in order.
const LIVE_EVENTS_MAY_HOLD_A_STEP_FOR: Duration = Duration::from_millis(250);

/// How long the end of a run waits for live-only events its steps went on
/// without. Longer than a step: nothing waits behind it, and whoever watches
/// the run would otherwise miss the end of its output.
const LIVE_EVENTS_MAY_HOLD_A_RUNS_END_FOR: Duration = Duration::from_secs(10);

/// How long `event_type` waits for live-only events that steps went on without.
/// The run's next step can be behind it, unless it ends the run.
fn wait_for_live_events_before(event_type: &str) -> Duration {
    if event_type == "run.completed" || event_type == "run.failed" {
        LIVE_EVENTS_MAY_HOLD_A_RUNS_END_FOR
    } else {
        LIVE_EVENTS_MAY_HOLD_A_STEP_FOR
    }
}

/// How long a run's live-only events wait for a connection to the runtime.
const LIVE_EVENTS_MAY_WAIT_FOR_A_CONNECTION: Duration = Duration::from_secs(10);

/// The client in `cached`, connected first if there is none.
async fn connected_engine(
    cached: &TokioMutex<Option<EngineClient>>,
    endpoint: &str,
) -> Result<EngineClient> {
    let mut cached = cached.lock().await;
    if let Some(client) = &*cached {
        return Ok(client.clone());
    }
    debug!("Connecting Engine client to {}", endpoint);
    let client = EngineClient::connect(endpoint).await?;
    debug!("Engine client connected to {}", endpoint);
    Ok(cached.insert(client).clone())
}

/// [`connected_engine`] for live-only events: tried again while the runtime is
/// away, for a short time.
async fn engine_for_live_events(
    cached: Arc<TokioMutex<Option<EngineClient>>>,
    endpoint: String,
) -> Result<EngineClient> {
    let mut last_error = None;
    let connecting = async {
        loop {
            match connected_engine(&cached, &endpoint).await {
                Ok(engine) => return engine,
                Err(error) => last_error = Some(error),
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    };
    tokio::time::timeout(LIVE_EVENTS_MAY_WAIT_FOR_A_CONNECTION, connecting)
        .await
        .map_err(|_| {
            last_error.unwrap_or_else(|| SdkError::Connection {
                message: format!("connecting to {endpoint} took too long"),
                code: crate::error::ErrorCode::ConnectionFailed,
                source: None,
            })
        })
}

/// How long one call may take the live-only events of several runs. The runtime
/// takes them one by one, so a run it is slow for holds up the others' behind it.
const LIVE_EVENTS_MAY_SHARE_A_CALL_FOR: Duration = Duration::from_millis(250);

/// The runs whose last own send was slow or failed, and when that was. They
/// share no call until one goes well again.
#[derive(Clone, Default)]
struct RunsSentAlone(Arc<std::sync::Mutex<HashMap<String, Instant>>>);

impl RunsSentAlone {
    /// Longer than one send is tried. A run that sends nothing for so long is
    /// most likely over.
    const FORGET_AFTER: Duration = Duration::from_secs(60);

    fn contains(&self, run_id: &str) -> bool {
        let runs = self.0.lock().unwrap_or_else(|p| p.into_inner());
        runs.contains_key(run_id)
    }

    /// Before `send`, the run's own, and until it goes well in time.
    async fn until_well(&self, run_id: &str, send: impl Future<Output = bool>) {
        let started = Instant::now();
        {
            let mut runs = self.0.lock().unwrap_or_else(|p| p.into_inner());
            runs.retain(|_, since| since.elapsed() < Self::FORGET_AFTER);
            runs.insert(run_id.to_string(), started);
        }
        if send.await && started.elapsed() < LIVE_EVENTS_MAY_SHARE_A_CALL_FOR {
            let mut runs = self.0.lock().unwrap_or_else(|p| p.into_inner());
            runs.remove(run_id);
        }
    }
}

/// Send the live-only events of several runs in one call. Whether the runtime
/// took them all in time; if not, it can have shown any of them already, and
/// doesn't say which.
async fn stream_live_events_together(
    engine: &mut EngineClient,
    events: &mut [EventStreamMessage],
) -> bool {
    let count = events.len();
    let call = engine.stream_kept_events(events);
    let error = match tokio::time::timeout(LIVE_EVENTS_MAY_SHARE_A_CALL_FOR, call).await {
        Ok(Ok(_)) => return true,
        Ok(Err(error)) => error.to_string(),
        Err(_) => "the runtime was slow".to_string(),
    };
    warn!(
        count,
        "sending several runs' live events again, each run's on their own: {error}"
    );
    false
}

/// Send a run's live-only events. A viewer misses those the runtime doesn't
/// take; the run goes on. Whether it took them.
async fn stream_live_events(
    engine: impl Future<Output = Result<EngineClient>>,
    queue: JournalEventQueue,
    run_id: String,
    events: Vec<EventStreamMessage>,
) -> bool {
    let count = events.len();
    let sent = async { engine.await?.stream_events(events).await };
    match sent.await {
        Ok(_) => {
            queue.record_sent_batch(count, count);
            true
        }
        Err(error) => {
            queue.record_error();
            warn!(run_id, count, "live events were not delivered: {error}");
            false
        }
    }
}

/// What a flush does about events that only someone watching the run sees.
#[derive(Clone, Copy)]
enum LiveEvents {
    /// Wait until the runtime took them, and fail if it doesn't.
    Acknowledged,
    /// Never fail, and wait only for a moment.
    BestEffort,
}

/// Events taken off the queue to be sent. Those still here when this is dropped
/// go back to the front in order, so neither a failed send nor a caller that
/// stopped waiting for it loses them.
struct TakenEvents<'a> {
    queue: &'a JournalEventQueue,
    events: Vec<JournalEventMessage>,
}

impl Drop for TakenEvents<'_> {
    fn drop(&mut self) {
        for event in self.events.drain(..).rev() {
            self.queue.push_front(event).ok();
        }
    }
}

/// The error for an attempt that no longer holds its run. Every language SDK
/// ends the attempt on it without reporting a failure.
fn lost_authority(message: String) -> SdkError {
    SdkError::Activation {
        message,
        code: crate::error::ErrorCode::StaleAuthority,
        activation_id: None,
        attempt: None,
    }
}

/// Whether the runtime refused a run's events because the attempt that sent
/// them no longer holds the run, and not for what is in them.
fn append_refused_for_lost_authority(error: &SdkError) -> bool {
    matches!(
        error,
        SdkError::Rejected { status, .. }
            if status.code() == tonic::Code::FailedPrecondition
                && status.message().contains("worker lifecycle mutation rejected")
    )
}

/// Drain a run's queued events, less those an attempt before the current one
/// left behind. The runtime refuses those for their lease, and refuses with
/// them whatever is sent in the same batch.
fn drain_current_run_events(
    journal_queue: &JournalEventQueue,
    attempts: &RunAttempts,
    run_id: &str,
) -> Vec<JournalEventMessage> {
    let mut events = journal_queue.drain_run_events(run_id);
    events.retain(|event| !event_is_from_replaced_attempt(attempts, event));
    events
}

/// Drain and release a held run under its flush barrier. Pure with respect
/// to the network: the caller decides whether the records ride in
/// `CompleteJob`, are appended inline, or go back to the queue.
async fn take_held_run_events(
    journal_queue: &JournalEventQueue,
    journal_flush_locks: &RunFlushLocks,
    tenant_id: &str,
    lease: &HeldLease<'_>,
) -> Option<HeldRunEvents> {
    let run_id = lease.run_id;
    if !journal_queue.is_held(run_id) {
        return None;
    }
    let _flush_guard = journal_flush_locks.lock_run(run_id).await;
    // What is held now is the newer attempt's.
    if lease.attempts.is_replaced(run_id, lease.lease_id) {
        return None;
    }
    let pending = drain_current_run_events(journal_queue, lease.attempts, run_id);
    journal_queue.release_run(run_id);
    let (transient, durable): (Vec<_>, Vec<_>) =
        pending.into_iter().partition(|event| event.is_sse_only);
    let records = durable
        .iter()
        .map(|event| {
            let tenant = canonical_project_id_from_metadata(&event.metadata)
                .or_else(|| event.tenant_id.clone())
                .unwrap_or_else(|| tenant_id.to_string());
            let mut metadata = event.metadata.clone();
            metadata.insert("project_id".to_string(), tenant.clone());
            build_worker_engine_record(
                tenant,
                event.run_id.clone(),
                event.event_type.clone(),
                event.data.clone(),
                event.source_timestamp_ns,
                String::new(),
                event.correlation_id.clone(),
                event.parent_correlation_id.clone(),
                metadata,
            )
        })
        .collect();
    Some(HeldRunEvents {
        records,
        durable,
        transient,
    })
}

fn requeue_held_run_events(journal_queue: &JournalEventQueue, events: Vec<JournalEventMessage>) {
    for event in events.into_iter().rev() {
        if let Err(error) = journal_queue.push_front(event) {
            warn!("Failed to requeue a held lifecycle event: {error}");
        }
    }
}

/// Resolve a held run at completion time. Returns the records to carry in
/// `CompleteJob`; an empty vector means nothing is held or the events were
/// appended inline / handed back to the periodic flusher instead.
async fn take_lifecycle_bundle(
    client: &mut WorkerCoordinatorClient,
    journal_queue: &JournalEventQueue,
    journal_flush_locks: &RunFlushLocks,
    tenant_id: &str,
    lease: &HeldLease<'_>,
) -> Vec<Record> {
    let run_id = lease.run_id;
    let Some(mut held) =
        take_held_run_events(journal_queue, journal_flush_locks, tenant_id, lease).await
    else {
        return Vec::new();
    };
    // SSE-only events never ride in the bundle; the flusher streams them.
    requeue_held_run_events(journal_queue, std::mem::take(&mut held.transient));
    if held.records.is_empty() {
        return Vec::new();
    }
    let bundle_negotiated = client
        .negotiated_protocol_capability(crate::client::PULL_COMPLETION_LIFECYCLE_V1_CAPABILITY);
    if bundle_negotiated && held.within_bundle_caps() {
        return held.records;
    }
    debug!(
        "Appending {} held lifecycle records inline for run_id={} (negotiated={}, within_caps={})",
        held.records.len(),
        run_id,
        bundle_negotiated,
        held.within_bundle_caps()
    );
    if let Err(error) = client.append_records(held.records).await {
        warn!(
            "Inline append of held lifecycle records failed for run_id={}; returning them to the flusher: {}",
            run_id, error
        );
        requeue_held_run_events(journal_queue, held.durable);
    }
    Vec::new()
}

async fn complete_polled_job_with_client(
    client: &mut WorkerCoordinatorClient,
    worker_id: &str,
    session: &dyn WorkerSessionSource,
    tenant_id: &str,
    completion: PolledJobCompletion,
    lifecycle_records: Vec<Record>,
    lease: &HeldLease<'_>,
) -> Result<()> {
    let job_id = completion.job_id.clone();
    let worker_session_id = session.current().await;
    let request = complete_job_request_from_polled_completion(
        worker_id,
        &worker_session_id,
        tenant_id,
        completion,
        lifecycle_records,
    );
    match complete_polled_job(client, request, session, lease).await {
        Ok(()) => {
            debug!("CompleteJob succeeded: job_id={}", job_id);
            Ok(())
        }
        Err(e) => {
            error!("CompleteJob failed: job_id={} error={}", job_id, e);
            Err(e)
        }
    }
}

/// Send a polled job's completion. When the runtime refuses a run's result,
/// for example a pause record over the journal record limit, the run fails
/// with the runtime's reason instead. Otherwise it would stay assigned with no
/// error anywhere but the worker log.
async fn complete_polled_job<S: CompleteJobSender>(
    sender: &mut S,
    request: CompleteJobRequest,
    session: &dyn WorkerSessionSource,
    lease: &HeldLease<'_>,
) -> Result<()> {
    let refusal =
        match complete_job_with_retry(sender, &request, session, lease, &PARKED_COMPLETION_RETRY)
            .await
        {
            Err(SdkError::InvalidArgument { message, .. }) if request.success => message,
            outcome => return outcome,
        };
    warn!(
        "Runtime refused the result of job_id={}; failing the run: {}",
        request.job_id, refusal
    );
    complete_job_with_retry(
        sender,
        &refused_result_failure(request, &refusal),
        session,
        lease,
        &PARKED_COMPLETION_RETRY,
    )
    .await
}

/// Turn a completion the runtime refused into a failure for the same lease
/// and attempt. Keep the held lifecycle records, but discard the checkpoint
/// that made the pause too large: copying it into the failure would make the
/// failure too large as well. The failure is final because rerunning would
/// produce the same result and refusal.
fn refused_result_failure(mut request: CompleteJobRequest, refusal: &str) -> CompleteJobRequest {
    request.success = false;
    request.output_data = Vec::new();
    request.error_code = REFUSED_RESULT_ERROR_CODE.to_string();
    request.error_message = format!("The runtime could not save this run's result: {refusal}");
    request.metadata.remove("completion_event_type");
    for key in [
        "completed_steps",
        "step_events",
        "workflow_state",
        // Which step changes that state has, so it goes with it.
        "workflow_state_through",
        "checkpoint_state",
    ] {
        request.metadata.remove(key);
    }
    request
        .metadata
        .insert("error_type".to_string(), "ResultRefused".to_string());
    request
        .metadata
        .insert("workerless_retryable".to_string(), "false".to_string());
    request
}

/// A parked run has no CompleteJob to carry its held records, so they go back
/// through the ordinary append path before the run parks.
async fn append_held_run_events_before_parking(
    client: &mut WorkerCoordinatorClient,
    journal_queue: &JournalEventQueue,
    journal_flush_locks: &RunFlushLocks,
    tenant_id: &str,
    lease: &HeldLease<'_>,
    slot_idx: usize,
) {
    let assigned_job_id = lease.run_id;
    let Some(held) =
        take_held_run_events(journal_queue, journal_flush_locks, tenant_id, lease).await
    else {
        return;
    };
    requeue_held_run_events(journal_queue, held.transient);
    if !held.records.is_empty() {
        if let Err(error) = client.append_records(held.records).await {
            warn!(
                "Parked poll slot {} could not append held lifecycle records before parking job_id={}; returning them to the flusher: {}",
                slot_idx, assigned_job_id, error
            );
            requeue_held_run_events(journal_queue, held.durable);
        }
    }
}

/// Metadata key on a worker response whose run the worker already paused
/// with CommitApprovalWait. Its value is the wait's id.
pub const APPROVAL_WAIT_ID_METADATA: &str = "approval_wait_id";

/// Whether the worker ended this attempt on a committed approval wait: the
/// runtime already wrote the run's pause, so nothing else may be written.
fn is_committed_approval_wait_response(service_message: &ServiceMessage) -> bool {
    matches!(
        &service_message.message_type,
        Some(crate::pb::service_message::MessageType::FunctionResponse(resp))
            if resp.event_type == "workflow.paused"
                && resp
                    .metadata
                    .get(APPROVAL_WAIT_ID_METADATA)
                    .is_some_and(|wait_id| !wait_id.is_empty())
    )
}

async fn complete_or_forward_parked_response(
    client: &mut WorkerCoordinatorClient,
    service_message: ServiceMessage,
    assigned_job_id: &str,
    assigned_lease_id: &str,
    assigned_attempt: u32,
    assigned_completion_metadata: &HashMap<String, String>,
    worker_id: &str,
    session: &dyn WorkerSessionSource,
    tenant_id: &str,
    slot_idx: usize,
    response_tx: &flume::Sender<ServiceMessage>,
    journal_queue: &JournalEventQueue,
    journal_flush_locks: &RunFlushLocks,
    attempts: &RunAttempts,
) -> bool {
    let lease = HeldLease::new(attempts, assigned_job_id, assigned_lease_id);
    if is_cancelled_worker_response(&service_message) {
        debug!(
            "Parked poll slot {} observed runtime-authored cancellation for job_id={}",
            slot_idx, assigned_job_id
        );
        if !attempts.is_replaced(assigned_job_id, assigned_lease_id) {
            journal_queue.release_run(assigned_job_id);
        }
        return true;
    }

    // The attempt is over: what follows pauses the run or ends it.
    if !attempts.is_replaced(assigned_job_id, assigned_lease_id) {
        journal_flush_locks
            .live
            .settle(assigned_job_id, LIVE_EVENTS_MAY_HOLD_A_RUNS_END_FOR)
            .await;
    }

    if is_committed_approval_wait_response(&service_message) {
        // The worker already paused the run with CommitApprovalWait, which
        // released the lease. CompleteJob would be refused, and must not
        // write a second pause, so the job ends here as a suspension does.
        append_held_run_events_before_parking(
            client,
            journal_queue,
            journal_flush_locks,
            tenant_id,
            &lease,
            slot_idx,
        )
        .await;
        debug!(
            "Parked poll slot {} ended job_id={} on a committed approval wait",
            slot_idx, assigned_job_id
        );
        return true;
    }

    if let Some(request) =
        polled_job_suspension_request(&service_message, tenant_id, assigned_job_id)
    {
        append_held_run_events_before_parking(
            client,
            journal_queue,
            journal_flush_locks,
            tenant_id,
            &lease,
            slot_idx,
        )
        .await;
        match client.suspend_activation(request).await {
            Ok(receipt) if receipt.accepted => {
                debug!(
                    "Parked poll slot {} suspended job_id={} timer_id={}",
                    slot_idx, assigned_job_id, receipt.timer_id
                );
                return true;
            }
            Ok(_) => {
                warn!(
                    "Parked poll slot {} received an unaccepted suspension receipt for job_id={}",
                    slot_idx, assigned_job_id
                );
                return false;
            }
            Err(error) => {
                warn!(
                    "Parked poll slot {} failed to suspend job_id={}: {}",
                    slot_idx, assigned_job_id, error
                );
                return false;
            }
        }
    }

    let Some(completion) = polled_job_completion_from_service_message(
        &service_message,
        assigned_job_id,
        assigned_lease_id,
        assigned_attempt,
        assigned_completion_metadata,
    ) else {
        if let Err(e) = response_tx.send_async(service_message).await {
            error!(
                "Parked poll slot {} failed to send response: {}",
                slot_idx, e
            );
        }
        return false;
    };

    let job_id = completion.job_id.clone();
    let lifecycle_records = take_lifecycle_bundle(
        client,
        journal_queue,
        journal_flush_locks,
        tenant_id,
        &lease,
    )
    .await;
    // The time to deliver the result starts here, once it is ready to go.
    let lease = HeldLease::new(attempts, assigned_job_id, assigned_lease_id);
    if !wait_for_parked_run_events_flush(journal_queue, journal_flush_locks, &job_id, &lease).await
    {
        warn!(
            "Parked poll slot {} refusing to overtake unflushed events for job_id={}",
            slot_idx, job_id
        );
        return false;
    }
    let started = Instant::now();
    if let Err(e) = complete_polled_job_with_client(
        client,
        worker_id,
        session,
        tenant_id,
        completion,
        lifecycle_records,
        &lease,
    )
    .await
    {
        warn!("Parked poll slot {} CompleteJob failed: {}", slot_idx, e);
        return false;
    } else {
        let elapsed = started.elapsed();
        crate::core_metrics::acknowledged(&job_id);
        if elapsed > Duration::from_millis(500) {
            warn!(
                "Parked poll slot {} CompleteJob was slow: job_id={} elapsed_ms={}",
                slot_idx,
                job_id,
                elapsed.as_millis()
            );
        } else {
            debug!(
                "Parked poll slot {} CompleteJob acked: job_id={} elapsed_ms={}",
                slot_idx,
                job_id,
                elapsed.as_millis()
            );
        }
    }

    true
}

/// Lease a pull worker asks for on each claimed job when
/// `AGNT5_CLAIM_TIMEOUT_MS` isn't set. A live worker renews at half the lease,
/// so this mostly sets how long a crashed worker's runs wait before another
/// worker takes them: about a minute rather than five.
const DEFAULT_CLAIM_TIMEOUT_MS: i64 = 60_000;

fn claim_timeout_ms_from(configured: Option<&str>) -> i64 {
    configured
        .and_then(|value| value.parse::<i64>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(DEFAULT_CLAIM_TIMEOUT_MS)
}

fn active_lease_renew_interval_ms(lease_timeout_ms: i64) -> u64 {
    let timeout_ms = lease_timeout_ms.max(2) as u64;
    (timeout_ms / 2).clamp(1, 60_000)
}

fn active_lease_renew_interval_with_jitter_ms(lease_timeout_ms: i64) -> u64 {
    let base = active_lease_renew_interval_ms(lease_timeout_ms);
    let jitter = rand::random::<f64>() * 0.20 - 0.10;
    ((base as f64) * (1.0 + jitter)).round().max(1.0) as u64
}

fn active_lease_danger_retry_ms(lease_timeout_ms: i64) -> u64 {
    let timeout_ms = lease_timeout_ms.max(2) as u64;
    (timeout_ms / 10).clamp(1, 5_000)
}

#[derive(Clone)]
enum ActiveLeaseSession {
    Push,
    Pull(Arc<dyn WorkerSessionSource>),
}

#[derive(Clone)]
struct ActiveLeaseAuthority {
    worker_id: String,
    project_id: String,
    deployment_id: String,
    run_id: String,
    lease_id: String,
    attempt: u32,
    lease_timeout_ms: i64,
    lease_expires_at_ms: i64,
    session: ActiveLeaseSession,
}

impl ActiveLeaseAuthority {
    fn mode_label(&self) -> &'static str {
        match &self.session {
            ActiveLeaseSession::Push => "push",
            ActiveLeaseSession::Pull(_) => "pull",
        }
    }

    async fn renewal_request(&self) -> RenewJobLeaseRequest {
        let (worker_session_id, mode) = match &self.session {
            ActiveLeaseSession::Push => (String::new(), WorkerMode::Push),
            ActiveLeaseSession::Pull(session) => (session.current().await, WorkerMode::Pull),
        };
        RenewJobLeaseRequest {
            worker_id: self.worker_id.clone(),
            worker_session_id,
            run_id: self.run_id.clone(),
            lease_id: self.lease_id.clone(),
            lease_timeout_ms: self.lease_timeout_ms,
            attempt: Some(self.attempt),
            mode: mode as i32,
            project_id: self.project_id.clone(),
            deployment_id: self.deployment_id.clone(),
        }
    }

    /// Replace the pull session a renewal was refused under. False for a push
    /// lease, whose session is the worker's stream.
    async fn refresh_session(&self, observed: &str) -> bool {
        match &self.session {
            ActiveLeaseSession::Push => false,
            ActiveLeaseSession::Pull(session) => session.refresh(observed).await,
        }
    }
}

/// The binding's cancel hook, called with a run id to stop that run.
type CancelHook = Arc<std::sync::Mutex<Option<Box<dyn Fn(String) + Send + Sync>>>>;

/// Give up `lease_id` of a run and stop the attempt that holds it. An attempt
/// that was replaced is stopped already, and the hook names only the run, so
/// calling it then would stop the new attempt.
fn revoke_execution_authority(
    run_id: &str,
    lease_id: &str,
    attempts: &RunAttempts,
    cancel_hook: &CancelHook,
) {
    if !attempts.revoke(run_id, lease_id) {
        return;
    }
    let hooked = cancel_hook
        .lock()
        .ok()
        .and_then(|hook| hook.as_ref().map(|hook| hook(run_id.to_string())))
        .is_some();
    if !hooked {
        attempts.stop(run_id);
    }
}

/// Stop the runs a poll response says the runtime revoked, such as cancelled
/// runs. Only the attempt holding the named lease stops: a revocation for an
/// earlier attempt, or for a run this worker no longer holds, is ignored.
fn revoke_polled_runs(
    revoked_runs: &[crate::pb::RevokedRun],
    pending_lease_ids: &Arc<std::sync::Mutex<HashMap<String, String>>>,
    attempts: &RunAttempts,
    cancel_hook: &CancelHook,
) {
    if revoked_runs.is_empty() {
        return;
    }
    // Match under the lock, but call the cancel hook outside it: the hook
    // runs language code.
    let held = match pending_lease_ids.lock() {
        Ok(leases) => revoked_runs
            .iter()
            .filter(|revoked| {
                let matches = !revoked.lease_id.is_empty()
                    && leases.get(&revoked.run_id) == Some(&revoked.lease_id);
                if !matches {
                    // Kept so "delivered but ignored" can be told apart from
                    // "never delivered".
                    debug!(
                        agnt5.run.id = %revoked.run_id,
                        lease_id = %revoked.lease_id,
                        reason = if leases.contains_key(&revoked.run_id) {
                            "lease_mismatch"
                        } else {
                            "not_held"
                        },
                        "Ignoring a lease revocation on a poll response"
                    );
                }
                matches
            })
            .cloned()
            .collect::<Vec<_>>(),
        Err(_) => {
            warn!("Lease table lock poisoned; leaving revoked runs to lease renewal");
            return;
        }
    };
    for revoked in &held {
        if attempts.is_revoked(&revoked.run_id, &revoked.lease_id) {
            debug!(
                agnt5.run.id = %revoked.run_id,
                lease_id = %revoked.lease_id,
                reason = "already_revoked",
                "Ignoring a lease revocation on a poll response"
            );
            continue;
        }
        info!(
            agnt5.run.id = %revoked.run_id,
            lease_id = %revoked.lease_id,
            "Runtime revoked this run's lease on a poll response; stopping it"
        );
        revoke_execution_authority(&revoked.run_id, &revoked.lease_id, attempts, cancel_hook);
    }
}

/// A parked poll that came back in well under its wait was ended by the
/// runtime, not by an empty queue.
fn poll_returned_early(elapsed: Duration, wait_ms: i64) -> bool {
    elapsed < Duration::from_millis(wait_ms.max(0) as u64) / 2
}

/// Whether `revoked_runs` revokes the very assignment that arrived with it:
/// a run cancelled just as its grant committed.
fn assignment_is_revoked(
    job: &crate::pb::JobAssignment,
    revoked_runs: &[crate::pb::RevokedRun],
) -> bool {
    !job.lease_id.is_empty()
        && revoked_runs
            .iter()
            .any(|revoked| revoked.run_id == job.run_id && revoked.lease_id == job.lease_id)
}

#[allow(clippy::too_many_arguments)]
async fn report_worker_capacity_with_client(
    client: &mut WorkerCoordinatorClient,
    worker_id: &str,
    worker_session_id: &str,
    open_poll_slots: Arc<std::sync::atomic::AtomicUsize>,
    active_slots: Arc<std::sync::atomic::AtomicUsize>,
    desired_slots: Arc<std::sync::atomic::AtomicUsize>,
    effective_max_slots: usize,
    resources: &mut crate::resource_usage::ResourceSampler,
) {
    let open_poll_slots = open_poll_slots.load(std::sync::atomic::Ordering::Relaxed) as u32;
    let active_slots = active_slots.load(std::sync::atomic::Ordering::Relaxed) as u32;
    let desired_slots = desired_slots.load(std::sync::atomic::Ordering::Relaxed);
    if let Err(e) = client
        .report_worker_capacity(ReportWorkerCapacityRequest {
            worker_id: worker_id.to_string(),
            worker_session_id: worker_session_id.to_string(),
            open_poll_slots,
            active_slots,
            desired_slots: desired_slots as u32,
            effective_max_slots: effective_max_slots as u32,
            cpu_usage: resources.cpu_usage(std::time::Instant::now()),
            memory_usage: resources.memory_usage(),
            observed_at_ms: current_time_ms(),
        })
        .await
    {
        debug!("ReportWorkerCapacity failed: {}", e);
    }
}

/// Resolved settings for a run of parked pull slots.
#[derive(Clone, Debug)]
struct ParkedSlotSettings {
    bounds: crate::slot_limit::SlotBounds,
    min_slots: usize,
    claim_timeout_ms: i64,
    retire_empty_polls: usize,
    capacity_report_interval: Duration,
}

impl ParkedSlotSettings {
    /// Read the settings through `env`, so tests can pass their own.
    fn resolve(
        budget: crate::slot_limit::ConcurrencyBudget,
        lag_reporter_taken: bool,
        env: impl Fn(&str) -> Option<String>,
    ) -> Self {
        let usize_var = |name: &str| env(name).and_then(|v| v.parse::<usize>().ok());
        let bounds = crate::slot_limit::SlotBounds::resolve(budget, lag_reporter_taken, &env);
        let min_slots = usize_var("AGNT5_MIN_SLOTS")
            .unwrap_or(1)
            .clamp(1, bounds.base);
        Self {
            min_slots,
            claim_timeout_ms: claim_timeout_ms_from(env("AGNT5_CLAIM_TIMEOUT_MS").as_deref()),
            retire_empty_polls: usize_var("AGNT5_SLOT_RETIRE_EMPTY_POLLS")
                .filter(|v| *v > 0)
                .unwrap_or(2),
            capacity_report_interval: Duration::from_millis(
                usize_var("AGNT5_CAPACITY_REPORT_INTERVAL_MS")
                    .unwrap_or(5_000)
                    .clamp(1_000, 60_000) as u64,
            ),
            bounds,
        }
    }
}

fn spawn_parked_capacity_reporter(
    mut client: WorkerCoordinatorClient,
    worker_id: String,
    worker_session_id: Arc<TokioMutex<String>>,
    open_poll_slots: Arc<std::sync::atomic::AtomicUsize>,
    active_slots: Arc<std::sync::atomic::AtomicUsize>,
    desired_slots: Arc<std::sync::atomic::AtomicUsize>,
    slot_limit: Arc<crate::slot_limit::SlotLimit>,
    interval: Duration,
    mut shutdown_rx: tokio::sync::watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        // One sampler for the reporter's life: CPU use is measured from one
        // report to the next.
        let mut resources = crate::resource_usage::ResourceSampler::new();
        let current_session_id = worker_session_id.lock().await.clone();
        report_worker_capacity_with_client(
            &mut client,
            &worker_id,
            &current_session_id,
            open_poll_slots.clone(),
            active_slots.clone(),
            desired_slots.clone(),
            slot_limit.current(),
            &mut resources,
        )
        .await;

        let mut interval = tokio::time::interval(interval);
        loop {
            tokio::select! {
                _ = wait_for_pull_stop(&mut shutdown_rx) => return,
                _ = interval.tick() => {
                    // The limit that applies now, so the runtime's scale-up
                    // hints stop at the base while the event loop lags.
                    let effective_max_slots = slot_limit.current();
                    crate::core_metrics::configured(&worker_id, effective_max_slots);
                    let (average, lag_state) = slot_limit.lag_snapshot();
                    crate::telemetry::record_worker_runtime_lag(
                        &worker_id,
                        average.map(|lag| lag.as_secs_f64() * 1_000.0),
                        lag_state,
                        crate::telemetry::WorkerSlotLimits {
                            limit: effective_max_slots as u64,
                            base: slot_limit.base() as u64,
                            ceiling: slot_limit.ceiling() as u64,
                        },
                    );
                    let current_session_id = worker_session_id.lock().await.clone();
                    report_worker_capacity_with_client(
                        &mut client,
                        &worker_id,
                        &current_session_id,
                        open_poll_slots.clone(),
                        active_slots.clone(),
                        desired_slots.clone(),
                        effective_max_slots,
                        &mut resources,
                    )
                    .await;
                }
            }
        }
    })
}

fn is_worker_session_refresh_required_error(error: &SdkError) -> bool {
    // Keep these exact fragments in sync with runtime worker-session validation.
    // Every case means the current token can no longer make progress, while a
    // fresh RegisterWorkerSession request can establish current authority.
    let error = error.to_string().to_ascii_lowercase();
    [
        "worker session is not active",
        "worker session is superseded or inactive",
        "worker session route is not available at this edge",
        "worker session token is malformed",
        "worker session token signature is invalid",
        "worker session token identity does not match",
        "worker session token scope is invalid",
        "worker session token is expired",
        // The worker's route left this session, as when the node it registered
        // on stops. The runtime says so before it checks who holds the lease,
        // so a new session either delivers the result or learns the lease is
        // lost.
        "worker session does not own this project/deployment lease",
    ]
    .iter()
    .any(|needle| error.contains(needle))
}

fn is_parked_worker_session_registration_rejection(error: &SdkError) -> bool {
    let error = error.to_string().to_ascii_lowercase();
    [
        "invalid argument",
        "permission denied",
        "unauthenticated",
        "failed precondition",
        "out of range",
        "unimplemented",
    ]
    .iter()
    .any(|needle| error.contains(needle))
}

/// Whether the runtime refused a call for want of valid credentials. tonic
/// renders the code by its description, not its name, so match both.
fn is_authentication_failure(error: &SdkError) -> bool {
    let error = error.to_string().to_ascii_lowercase();
    error.contains("unauthenticated") || error.contains("valid authentication credentials")
}

#[derive(Debug, PartialEq, Eq)]
enum ParkedWorkerSessionRegistrationFailure {
    /// A hosted worker without its first runtime token yet: wait for it.
    AwaitingWorkloadToken,
    Rejected,
    Transient,
}

fn classify_parked_worker_session_registration_failure(
    error: &SdkError,
    awaiting_workload_token: bool,
) -> ParkedWorkerSessionRegistrationFailure {
    if awaiting_workload_token && is_authentication_failure(error) {
        ParkedWorkerSessionRegistrationFailure::AwaitingWorkloadToken
    } else if is_parked_worker_session_registration_rejection(error) {
        ParkedWorkerSessionRegistrationFailure::Rejected
    } else {
        ParkedWorkerSessionRegistrationFailure::Transient
    }
}

fn parked_worker_session_was_refreshed(
    current_session_id: &str,
    observed_session_id: &str,
) -> bool {
    current_session_id != observed_session_id
}

fn exit_parked_worker_process(reason: &str) -> ! {
    error!("{}", reason);
    // Managed pull workers cannot make progress without a valid session. Exiting is intentional:
    // Kubernetes should replace an unrecoverable worker instead of leaving it Ready but unable to poll.
    std::process::exit(1);
}

async fn register_parked_worker_session_with_retries(
    client: &mut WorkerCoordinatorClient,
    registration: &ParkedWorkerSessionRegistration,
    reason: &str,
) -> ParkedWorkerSessionRegistrationResult {
    let mut rejection_attempts = 0;
    let mut transient_attempts = 0;
    let mut transient_delay = Duration::from_millis(PARKED_WORKER_SESSION_REGISTER_RETRY_MS);
    let mut token_wait_delay = Duration::from_millis(PARKED_WORKER_SESSION_REGISTER_RETRY_MS);
    loop {
        match client.register_worker_session(registration.request()).await {
            Ok(session) => {
                if let Err(error) = crate::client::validate_protocol_capabilities(
                    &registration.supported_protocol_capabilities,
                    &registration.required_protocol_capabilities,
                    &session.supported_protocol_capabilities,
                    &session.required_protocol_capabilities,
                ) {
                    warn!("{} protocol negotiation failed: {}", reason, error);
                    return ParkedWorkerSessionRegistrationResult::Rejected;
                }
                client.retain_negotiated_protocol_capabilities(
                    &registration.supported_protocol_capabilities,
                    &session.supported_protocol_capabilities,
                );
                return ParkedWorkerSessionRegistrationResult::Registered(
                    session.worker_session_id,
                );
            }
            Err(e)
                if classify_parked_worker_session_registration_failure(
                    &e,
                    client.awaiting_workload_token(),
                ) == ParkedWorkerSessionRegistrationFailure::AwaitingWorkloadToken =>
            {
                // The broker was unavailable when the worker started. Its
                // refresh loop keeps trying; exiting here would restart the
                // pod instead of letting the token arrive.
                warn!(
                    "{} is waiting for a runtime token from the workload broker; retrying in {}ms",
                    reason,
                    token_wait_delay.as_millis()
                );
                tokio::time::sleep(token_wait_delay).await;
                token_wait_delay = (token_wait_delay * 2).min(PARKED_WORKER_SESSION_TOKEN_WAIT_MAX);
            }
            Err(e) if is_parked_worker_session_registration_rejection(&e) => {
                rejection_attempts += 1;
                warn!(
                    "{} attempt {}/{} failed: {}",
                    reason, rejection_attempts, PARKED_WORKER_SESSION_REGISTER_ATTEMPTS, e
                );
                if rejection_attempts >= PARKED_WORKER_SESSION_REGISTER_ATTEMPTS {
                    return ParkedWorkerSessionRegistrationResult::Rejected;
                }
                tokio::time::sleep(Duration::from_millis(
                    PARKED_WORKER_SESSION_REGISTER_RETRY_MS,
                ))
                .await;
            }
            Err(e) => {
                transient_attempts += 1;
                warn!(
                    "{} transient attempt {} failed: {}; retrying in {}ms",
                    reason,
                    transient_attempts,
                    e,
                    transient_delay.as_millis()
                );
                tokio::time::sleep(transient_delay).await;
                transient_delay = (transient_delay * 2).min(Duration::from_millis(
                    PARKED_WORKER_SESSION_TRANSIENT_RETRY_MAX_MS,
                ));
            }
        }
    }
}

async fn try_refresh_parked_worker_session_once(
    client: &mut WorkerCoordinatorClient,
    session_id: &Arc<TokioMutex<String>>,
    observed_session_id: &str,
    registration: &ParkedWorkerSessionRegistration,
    slot_idx: usize,
) -> bool {
    let current_session_id = session_id.lock().await.clone();
    if parked_worker_session_was_refreshed(&current_session_id, observed_session_id) {
        debug!(
            "Parked poll slot {} observed stale worker session; another slot refreshed it",
            slot_idx
        );
        return true;
    }

    warn!(
        "Parked poll slot {} detected inactive worker session; re-registering parked worker session",
        slot_idx
    );
    match register_parked_worker_session_with_retries(
        client,
        registration,
        "RegisterWorkerSession retry after inactive worker session",
    )
    .await
    {
        ParkedWorkerSessionRegistrationResult::Registered(new_session_id) => {
            let mut current_session_id = session_id.lock().await;
            if parked_worker_session_was_refreshed(&current_session_id, observed_session_id) {
                debug!(
                    "Parked poll slot {} discarding refreshed session; another slot already updated it",
                    slot_idx
                );
                return true;
            }
            *current_session_id = new_session_id;
            info!(
                "Parked poll slot {} refreshed inactive worker session",
                slot_idx
            );
            true
        }
        ParkedWorkerSessionRegistrationResult::Rejected => false,
    }
}

async fn refresh_parked_worker_session(
    client: &mut WorkerCoordinatorClient,
    session_id: &Arc<TokioMutex<String>>,
    observed_session_id: &str,
    registration: &ParkedWorkerSessionRegistration,
    slot_idx: usize,
    refresh_lock: &Arc<TokioMutex<()>>,
) -> bool {
    // Single-flight the refresh: hold the lock across the stale-check +
    // register + store so concurrent ramped slots don't each register a fresh
    // session. The winner stores its new ID; losers acquire the lock afterward,
    // see the refreshed session in `try_refresh_parked_worker_session_once`, and
    // return early without registering.
    let _refresh_guard = refresh_lock.lock().await;
    try_refresh_parked_worker_session_once(
        client,
        session_id,
        observed_session_id,
        registration,
        slot_idx,
    )
    .await
}

/// Shared state for one parked polling session. Bundled behind an `Arc` so the
/// supervisor can spawn additional slots with a single clone while ramping.
/// The message handler stays outside: each slot owns its own clone so the
/// context does not force `Sync` on the handler type.
struct ParkedPollContext {
    client: WorkerCoordinatorClient,
    worker_id: String,
    worker_session_id: Arc<TokioMutex<String>>,
    registration: ParkedWorkerSessionRegistration,
    service_version: String,
    worker_metadata: HashMap<String, String>,
    activation_definition_configs: HashMap<String, String>,
    project_id: String,
    response_tx: flume::Sender<ServiceMessage>,
    in_flight: Arc<std::sync::atomic::AtomicUsize>,
    attempts: RunAttempts,
    cancel_hook: CancelHook,
    streaming_runs: Arc<std::sync::Mutex<HashMap<String, bool>>>,
    pending_lease_ids: Arc<std::sync::Mutex<HashMap<String, String>>>,
    journal_queue: JournalEventQueue,
    journal_flush_locks: RunFlushLocks,
    slot_phases: WorkerSlotPhases,
    run_start_mode: RunStartMode,
    open_poll_slots: Arc<std::sync::atomic::AtomicUsize>,
    /// Live slot count (parked + busy), shared with the supervisor.
    total_slots: Arc<std::sync::atomic::AtomicUsize>,
    /// Slots currently executing a handler; drives ramp-up decisions. Kept
    /// separate from `in_flight`, which also counts stream-dispatched work.
    busy_slots: Arc<std::sync::atomic::AtomicUsize>,
    /// Slots with a job claimed whose handler has not returned: `busy_slots`
    /// less those waiting on the runtime to take the result. The slot limit
    /// grows on this, since a slot waiting on a slow runtime leaves the event
    /// loop idle and says nothing about how much more it could take.
    running_slots: Arc<std::sync::atomic::AtomicUsize>,
    /// Idle slots above the base whose polls wait briefly, at most
    /// `total_slots - base` of them.
    surplus_polls: Arc<std::sync::atomic::AtomicUsize>,
    events_tx: tokio::sync::mpsc::UnboundedSender<ParkedSlotEvent>,
    /// Single-flights worker-session re-registration. A burst of ramped slots can
    /// all observe the same inactive session at once; without this, each would
    /// `RegisterWorkerSession` and the locally stored ID (chosen by lock order)
    /// can diverge from the coordinator's last-write-wins session, leaving every
    /// slot polling with a rejected session. Held across the whole refresh so
    /// losers observe the winner's session and skip re-registering.
    session_refresh_lock: Arc<TokioMutex<()>>,
    stop_polling: tokio::sync::watch::Receiver<bool>,
    claim_timeout_ms: i64,
    min_slots: usize,
    retire_empty_polls: usize,
    slot_limit: Arc<crate::slot_limit::SlotLimit>,
    server_slot_scaling: Arc<ServerSlotScalingGate>,
}

struct ServerSlotScalingGate {
    last_change: std::sync::Mutex<Option<Instant>>,
    throttle: Duration,
}

impl ServerSlotScalingGate {
    fn new(throttle: Duration) -> Self {
        Self {
            last_change: std::sync::Mutex::new(None),
            throttle,
        }
    }

    fn try_change(&self) -> bool {
        let now = Instant::now();
        let mut last = self
            .last_change
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if last.is_some_and(|last| now.duration_since(last) < self.throttle) {
            return false;
        }
        *last = Some(now);
        true
    }
}

fn negotiated_slot_scaling_hint(
    server_slot_scaling_negotiated: bool,
    hint: Option<&SlotScalingHint>,
) -> Option<ServerSlotScalingHint> {
    if !server_slot_scaling_negotiated {
        return None;
    }
    let hint = hint?;
    match hint.decision() {
        SlotScalingDecision::Hold => Some(ServerSlotScalingHint::Hold),
        SlotScalingDecision::ScaleUp if hint.suggested_delta > 0 => Some(
            ServerSlotScalingHint::ScaleUp(hint.suggested_delta as usize),
        ),
        SlotScalingDecision::ScaleDown if hint.suggested_delta > 0 => Some(
            ServerSlotScalingHint::ScaleDown(hint.suggested_delta as usize),
        ),
        SlotScalingDecision::ScaleUp | SlotScalingDecision::ScaleDown => {
            Some(ServerSlotScalingHint::Hold)
        }
        SlotScalingDecision::Unspecified => None,
    }
}

/// How many new slots to spawn when a parked slot goes busy: grow the fleet
/// toward `2 * busy` (a parked buffer equal to current demand) so a burst of N
/// jobs reaches N concurrent handlers in ~log2(N) poll round-trips, without
/// spawning for demand that already-parked slots can absorb and never
/// exceeding `max_slots` total.
fn parked_ramp_spawn_count(total_slots: usize, busy_slots: usize, max_slots: usize) -> usize {
    busy_slots
        .saturating_mul(2)
        .min(max_slots)
        .saturating_sub(total_slots)
}

/// Take one of the brief polls a grown worker gives its surplus slots, if
/// fewer than `total_slots - base` are out. A poll waits the full 30 seconds
/// otherwise. A drop of the limit must take effect quickly, so the slots
/// above the base wait a second and leave when their poll comes back;
/// cancelling a poll instead could strand a job the runtime had just claimed
/// for it until the claim timeout. The base slots keep long polls, so a grown
/// worker does not poll the runtime every second from every idle slot.
fn take_surplus_poll(
    surplus_polls: &Arc<std::sync::atomic::AtomicUsize>,
    total_slots: usize,
    base: usize,
) -> Option<InFlightGuard> {
    surplus_polls
        .fetch_update(
            std::sync::atomic::Ordering::Relaxed,
            std::sync::atomic::Ordering::Relaxed,
            |taken| (taken < total_slots.saturating_sub(base)).then(|| taken + 1),
        )
        .ok()
        .map(|_| InFlightGuard(surplus_polls.clone()))
}

const PARKED_POLL_WAIT_MS: i64 = 30_000;
const PARKED_SURPLUS_POLL_WAIT_MS: i64 = 1_000;

/// How many slots to open when the limit rises. While every slot runs a job,
/// no slot starts one, so nothing else would open a slot until a job ends.
fn parked_limit_rise_spawn_count(total_slots: usize, busy_slots: usize, limit: usize) -> usize {
    if total_slots == 0 || busy_slots < total_slots {
        return 0;
    }
    parked_ramp_spawn_count(total_slots, busy_slots, limit)
}

/// How many slots the supervisor spawns when a slot starts a job, under the
/// slot limit that applies now. A runtime scale-up hint is throttled and never
/// takes the worker past that limit.
fn parked_supervisor_spawn_count(
    total_slots: usize,
    active_started: usize,
    limit: usize,
    slot_scaling: Option<ServerSlotScalingHint>,
    try_scale_change: impl FnOnce() -> bool,
) -> usize {
    if matches!(slot_scaling, Some(ServerSlotScalingHint::ScaleUp(_)))
        && (total_slots >= limit || !try_scale_change())
    {
        return 0;
    }
    parked_hint_spawn_count(total_slots, active_started, limit, slot_scaling)
}

fn parked_hint_spawn_count(
    total_slots: usize,
    active_started: usize,
    max_slots: usize,
    slot_scaling: Option<ServerSlotScalingHint>,
) -> usize {
    match slot_scaling {
        Some(ServerSlotScalingHint::ScaleUp(delta)) => {
            delta.min(max_slots.saturating_sub(total_slots))
        }
        Some(_) => 0,
        None => parked_ramp_spawn_count(total_slots, active_started, max_slots),
    }
}

/// Retire one surplus slot, but only while at least `min_slots` *idle* pollers
/// would remain. `idle = total_slots - busy_slots`; a slot may retire only when
/// `total_slots > min_slots + busy_slots`, so a busy handler never leaves the
/// fleet with fewer than `min_slots` outstanding `PollJob` requests. Flooring on
/// total alone lets the last idle poller retire while the sole remaining slot is
/// busy, which reintroduces serial execution for sparse long-running work. Since
/// `busy_slots >= 0`, this also preserves the hard `min_slots` floor on the total.
/// Returns true when the calling slot won the right to retire.
fn try_retire_parked_slot(
    total_slots: &std::sync::atomic::AtomicUsize,
    busy_slots: &std::sync::atomic::AtomicUsize,
    min_slots: usize,
) -> bool {
    total_slots
        .fetch_update(
            std::sync::atomic::Ordering::Relaxed,
            std::sync::atomic::Ordering::Relaxed,
            |current| {
                let busy = busy_slots.load(std::sync::atomic::Ordering::Relaxed);
                (current > min_slots.saturating_add(busy)).then(|| current - 1)
            },
        )
        .is_ok()
}

/// Retire one slot if the worker runs more than `limit` allows. The limit
/// never drops below the base, so neither does this.
fn try_retire_above_limit(total_slots: &std::sync::atomic::AtomicUsize, limit: usize) -> bool {
    total_slots
        .fetch_update(
            std::sync::atomic::Ordering::Relaxed,
            std::sync::atomic::Ordering::Relaxed,
            |current| (current > limit).then(|| current - 1),
        )
        .is_ok()
}

/// Spawn one more parked poll slot into the supervisor's JoinSet, bumping the
/// live slot count.
fn spawn_parked_slot<F, Fut>(
    slots: &mut tokio::task::JoinSet<()>,
    ctx: &Arc<ParkedPollContext>,
    handler: F,
    next_slot_id: &mut usize,
) where
    F: Fn(RuntimeMessage, flume::Sender<ServiceMessage>) -> Fut + Send + Clone + 'static,
    Fut: std::future::Future<Output = Result<Option<ServiceMessage>>> + Send + 'static,
{
    ctx.total_slots
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let slot_id = *next_slot_id;
    *next_slot_id += 1;
    slots.spawn(run_parked_poll_slot(ctx.clone(), handler, slot_id));
}

/// One parked poll slot: owns exactly one outstanding PollJob request or one
/// active handler invocation. The language runtime emits `Started` through the
/// shared phase tracker before the supervisor ramps capacity, so a job stuck
/// waiting to enter the Python/Node event loop cannot cause additional claims.
/// Surplus idle slots retire after enough consecutive empty polls.
async fn run_parked_poll_slot<F, Fut>(ctx: Arc<ParkedPollContext>, handler: F, slot_id: usize)
where
    F: Fn(RuntimeMessage, flume::Sender<ServiceMessage>) -> Fut + Send + Clone + 'static,
    Fut: std::future::Future<Output = Result<Option<ServiceMessage>>> + Send + 'static,
{
    let mut client = ctx.client.clone();
    let worker_name = format!("{}-parked-{}", ctx.worker_id, slot_id);
    // Deterministic jitter so surplus slots don't all retire on the same tick.
    let retire_threshold = ctx.retire_empty_polls + (slot_id % 2);
    let mut consecutive_empty = 0usize;
    let mut stop_polling = ctx.stop_polling.clone();
    loop {
        if *stop_polling.borrow() {
            return;
        }
        // When the limit drops, a slot above it retires here: after its job
        // finishes, or when its short poll comes back, before it asks for
        // more work. So does a slot above the base while the latest lag
        // report is over the limit, before the average has caught up.
        if try_retire_above_limit(&ctx.total_slots, ctx.slot_limit.claim_limit()) {
            debug!("Parked poll slot {} retiring above the slot limit", slot_id);
            let _ = ctx.events_tx.send(ParkedSlotEvent::Retired);
            return;
        }
        let surplus_poll = take_surplus_poll(
            &ctx.surplus_polls,
            ctx.total_slots.load(std::sync::atomic::Ordering::Relaxed),
            ctx.slot_limit.base(),
        );
        let wait_ms = if surplus_poll.is_some() {
            PARKED_SURPLUS_POLL_WAIT_MS
        } else {
            PARKED_POLL_WAIT_MS
        };
        let current_session_id = ctx.worker_session_id.lock().await.clone();
        let poll_guard = InFlightGuard::enter(&ctx.open_poll_slots);
        let poll_started = std::time::Instant::now();
        let poll_result = wait_for_poll_or_shutdown(
            client.poll_job(PollJobRequest {
                worker_id: ctx.worker_id.clone(),
                worker_session_id: current_session_id.clone(),
                wait_ms,
                claim_timeout_ms: ctx.claim_timeout_ms,
            }),
            &mut stop_polling,
        )
        .await;
        drop(poll_guard);
        drop(surplus_poll);
        let Some(poll_result) = poll_result else {
            return;
        };

        match poll_result {
            Ok(resp) => {
                revoke_polled_runs(
                    &resp.revoked_runs,
                    &ctx.pending_lease_ids,
                    &ctx.attempts,
                    &ctx.cancel_hook,
                );
                let slot_scaling = negotiated_slot_scaling_hint(
                    client.negotiated_protocol_capability(
                        crate::client::SERVER_SLOT_SCALING_V1_CAPABILITY,
                    ),
                    resp.slot_scaling.as_ref(),
                );
                let Some(mut job) = resp.job else {
                    if let Some(hint) = slot_scaling {
                        // A negotiated server decision is authoritative for
                        // this response. HOLD prevents a ready-but-unfilled
                        // poll from being mistaken for an empty queue. A
                        // SCALE_UP uses the shared throttle in the supervisor.
                        // Every slot receiving SCALE_DOWN may retire: the
                        // atomic active-plus-idle floor is the authoritative
                        // bound and lets an idle fleet converge in one poll
                        // cycle instead of one slot every 30 seconds.
                        consecutive_empty = 0;
                        if matches!(hint, ServerSlotScalingHint::ScaleDown(delta) if delta > 0)
                            && try_retire_parked_slot(
                                &ctx.total_slots,
                                &ctx.busy_slots,
                                ctx.min_slots,
                            )
                        {
                            debug!(
                                "Parked poll slot {} retiring from server scaling hint",
                                slot_id
                            );
                            let _ = ctx.events_tx.send(ParkedSlotEvent::Retired);
                            return;
                        }
                        continue;
                    }
                    // A short poll above the base says little about the
                    // queue; slots there leave through the limit instead.
                    // Nor does one the runtime ended early, such as to carry
                    // revoked runs: only a poll that waited says the queue is
                    // empty.
                    if wait_ms < PARKED_POLL_WAIT_MS
                        || !resp.revoked_runs.is_empty()
                        || poll_returned_early(poll_started.elapsed(), wait_ms)
                    {
                        continue;
                    }
                    consecutive_empty += 1;
                    if consecutive_empty >= retire_threshold
                        && try_retire_parked_slot(&ctx.total_slots, &ctx.busy_slots, ctx.min_slots)
                    {
                        debug!(
                            "Parked poll slot {} retiring after {} empty polls",
                            slot_id, consecutive_empty
                        );
                        let _ = ctx.events_tx.send(ParkedSlotEvent::Retired);
                        return;
                    }
                    continue;
                };
                consecutive_empty = 0;
                // The run was cancelled as its grant committed: its lease is
                // already revoked, so starting it would only do unused work.
                if assignment_is_revoked(&job, &resp.revoked_runs) {
                    info!(
                        agnt5.run.id = %job.run_id,
                        lease_id = %job.lease_id,
                        "Skipping an assignment its own poll response revoked"
                    );
                    continue;
                }
                // Busy-count guard (same RAII semantics as the in-flight guard):
                // ramp decisions must see accurate demand even if the handler
                // panics or is cancelled.
                let _busy = InFlightGuard::enter(&ctx.busy_slots);
                // The runtime's "nothing recorded" mark, read from this
                // assignment before the job becomes a dispatch.
                let assignment_has_nothing_recorded =
                    crate::activation_writes::assignment_has_nothing_recorded(&job.metadata);
                // Taken off the assignment, so it can't follow it into the
                // dispatch that a language SDK reads.
                let run_lease = std::mem::take(&mut job.run_lease);
                let (
                    mut runtime_message,
                    is_streaming,
                    run_id,
                    lease_id,
                    completion_attempt,
                    lease_timeout_ms,
                    lease_expires_at_ms,
                    completion_metadata,
                ) = match runtime_message_from_job_assignment(job, ctx.claim_timeout_ms) {
                    Ok(assignment) => assignment,
                    Err(error) => {
                        error!(
                            "Parked poll slot {} refusing invalid assignment: {}",
                            slot_id, error
                        );
                        continue;
                    }
                };
                let slot_phase = ctx.slot_phases.claim(run_id.clone(), slot_scaling, slot_id);
                let _run_lease =
                    crate::credential_broker::hold_run_lease(&run_id, &lease_id, run_lease);
                stamp_execution_authority_metadata(
                    &mut runtime_message,
                    &ctx.worker_id,
                    &current_session_id,
                    "pull",
                );
                if client
                    .negotiated_protocol_capability(crate::client::DURABLE_ACTIVATION_V1_CAPABILITY)
                {
                    if let Err(error) = stamp_activation_dispatch_metadata(
                        &mut runtime_message,
                        &ctx.worker_id,
                        &current_session_id,
                        &ctx.service_version,
                        &ctx.worker_metadata,
                        &ctx.activation_definition_configs,
                    ) {
                        error!(
                            run_id,
                            error = %error,
                            "Parked poll slot refusing assignment with mismatched artifact identity"
                        );
                        continue;
                    }
                }
                stamp_session_capabilities(
                    &mut runtime_message,
                    |capability| client.negotiated_protocol_capability(capability),
                    assignment_has_nothing_recorded,
                    session_durable_steps_refusal(&client, &ctx.worker_metadata),
                );
                // Before anything of the run is set up, so an earlier attempt
                // still ending in another slot leaves it alone. Kept until this
                // slot has delivered the result, not only until the handler
                // returns.
                let _attempt = ctx.attempts.hold(&run_id, &lease_id);
                // Hold this run's queued lifecycle events so CompleteJob can
                // carry them. Streaming runs keep per-event delivery so SSE
                // viewers see boundaries live.
                if !is_streaming
                    && client.negotiated_protocol_capability(
                        crate::client::PULL_COMPLETION_LIFECYCLE_V1_CAPABILITY,
                    )
                {
                    ctx.journal_queue.hold_run(&run_id);
                    stamp_protocol_capability(
                        &mut runtime_message,
                        crate::client::PULL_COMPLETION_LIFECYCLE_V1_CAPABILITY,
                    );
                }
                let completion_run_id = run_id.clone();
                let completion_lease_id = lease_id.clone();
                if !lease_id.is_empty() {
                    if let Ok(mut map) = ctx.pending_lease_ids.lock() {
                        map.insert(run_id.clone(), lease_id.clone());
                    }
                }
                if is_streaming {
                    if let Ok(mut map) = ctx.streaming_runs.lock() {
                        map.insert(run_id.clone(), true);
                    }
                }

                let session: Arc<dyn WorkerSessionSource> = Arc::new(ParkedWorkerSession {
                    client: client.clone(),
                    session_id: ctx.worker_session_id.clone(),
                    registration: ctx.registration.clone(),
                    refresh_lock: ctx.session_refresh_lock.clone(),
                    slot_idx: slot_id,
                });
                let (renew_stop_tx, renew_handle) = tokio::sync::oneshot::channel::<()>();
                let commits_start = ctx
                    .run_start_mode
                    .commits(|capability| client.negotiated_protocol_capability(capability));
                let start_lease = StartLease::new(lease_expires_at_ms, lease_timeout_ms);
                if !commits_start {
                    start_lease.started();
                }
                let renewal = spawn_active_lease_renewal(
                    StartLeaseRenewal {
                        client: client.clone(),
                        lease: start_lease.clone(),
                    },
                    ActiveLeaseAuthority {
                        worker_id: ctx.worker_id.clone(),
                        project_id: ctx.project_id.clone(),
                        deployment_id: ctx.registration.deployment_id.clone(),
                        run_id: run_id.clone(),
                        lease_id: lease_id.clone(),
                        attempt: completion_attempt,
                        lease_timeout_ms,
                        lease_expires_at_ms,
                        session: ActiveLeaseSession::Pull(session.clone()),
                    },
                    ctx.attempts.clone(),
                    ctx.cancel_hook.clone(),
                    renew_handle,
                );

                let _renewal_abort = renewal
                    .as_ref()
                    .map(|handle| AbortTaskOnDrop(handle.abort_handle()));

                let mut committed_start = None;
                let start_record = commits_start
                    .then(|| run_started_record(&runtime_message, &ctx.project_id))
                    .flatten();
                if let Some(record) = start_record {
                    let received = Instant::now();
                    let is_revoked = || ctx.attempts.is_revoked(&run_id, &lease_id);
                    let is_stopping = || *ctx.stop_polling.borrow();
                    let wait = RunStartWait {
                        granted_session: &current_session_id,
                        session: session.as_ref(),
                        lease: &start_lease,
                        is_revoked: &is_revoked,
                        is_stopping: &is_stopping,
                        retry: &RUN_START_RETRY,
                    };
                    let start = {
                        let commit = commit_run_start(&mut client, record, &wait);
                        tokio::pin!(commit);
                        match tokio::time::timeout(RUN_START_SLOW_AFTER, &mut commit).await {
                            Ok(start) => start,
                            Err(_) => {
                                slot_phase.count_while_waiting();
                                commit.await
                            }
                        }
                    };
                    match start {
                        RunStart::Committed => {
                            committed_start =
                                Some(ctx.journal_queue.hold_committed_start(&run_id, &lease_id));
                        }
                        not_started => {
                            match not_started {
                                RunStart::Refused { error } => {
                                    warn!(
                                        agnt5.run.id = %run_id,
                                        lease_id = %lease_id,
                                        attempt = completion_attempt,
                                        error,
                                        "Failing a run without running it: the runtime refused its run.started"
                                    );
                                    if let Some(failure) = refused_start_failure(
                                        &ctx.worker_id,
                                        &runtime_message,
                                        &error,
                                    ) {
                                        complete_or_forward_parked_response(
                                            &mut client,
                                            failure,
                                            &completion_run_id,
                                            &completion_lease_id,
                                            completion_attempt,
                                            &completion_metadata,
                                            &ctx.worker_id,
                                            session.as_ref(),
                                            &ctx.project_id,
                                            slot_id,
                                            &ctx.response_tx,
                                            &ctx.journal_queue,
                                            &ctx.journal_flush_locks,
                                            &ctx.attempts,
                                        )
                                        .await;
                                    }
                                }
                                RunStart::Dropped { reason, last_error } => warn!(
                                    agnt5.run.id = %run_id,
                                    lease_id = %lease_id,
                                    attempt = completion_attempt,
                                    reason,
                                    last_error = last_error.as_deref().unwrap_or(""),
                                    "Dropping an assignment without running it: its run.started was not committed"
                                ),
                                RunStart::Committed => {}
                            }
                            let _ = renew_stop_tx.send(());
                            if let Some(handle) = renewal {
                                let _ = handle.await;
                            }
                            // The run may have come back to another slot of
                            // this worker, whose tracking this isn't.
                            if !ctx.attempts.is_replaced(&run_id, &lease_id) {
                                ctx.journal_queue.release_run(&run_id);
                                if let Ok(mut map) = ctx.pending_lease_ids.lock() {
                                    map.remove(&run_id);
                                }
                                if let Ok(mut map) = ctx.streaming_runs.lock() {
                                    map.remove(&run_id);
                                }
                            }
                            continue;
                        }
                    }
                    advance_run_time(&mut runtime_message, received.elapsed());
                }
                let _committed_start = committed_start;

                let running = InFlightGuard::enter(&ctx.running_slots);
                let (slot_response_tx, slot_response_rx) = flume::unbounded::<ServiceMessage>();
                let handler_future = execute_runtime_message_for_response(
                    &worker_name,
                    &ctx.worker_id,
                    runtime_message,
                    slot_response_tx.clone(),
                    handler.clone(),
                    ctx.in_flight.clone(),
                    ctx.attempts.clone(),
                    "pull",
                );
                tokio::pin!(handler_future);
                let mut buffered_responses = Vec::new();
                let returned_response = loop {
                    tokio::select! {
                        response = &mut handler_future => break response,
                        outgoing = slot_response_rx.recv_async() => {
                            let Ok(outgoing) = outgoing else {
                                break handler_future.await;
                            };
                            if let Some(runtime_response) = parked_runtime_service_response(
                                &mut client,
                                &outgoing,
                                &ctx.project_id,
                                &completion_run_id,
                                &ctx.worker_id,
                                session.as_ref(),
                                &completion_lease_id,
                                completion_attempt,
                            )
                            .await
                            {
                                match handler.clone()(
                                    runtime_response,
                                    slot_response_tx.clone(),
                                )
                                .await
                                {
                                    Ok(Some(response)) => buffered_responses.push(response),
                                    Ok(None) => {}
                                    Err(error) => {
                                        error!(
                                            "Parked poll slot {} failed to deliver unary runtime response: {}",
                                            slot_id, error
                                        );
                                    }
                                }
                            } else {
                                buffered_responses.push(outgoing);
                            }
                        }
                    }
                };
                drop(slot_response_tx);
                while let Ok(service_message) = slot_response_rx.try_recv() {
                    buffered_responses.push(service_message);
                }

                // The language handler has returned. Any remaining slot time is
                // terminal event flushing, CompleteJob acknowledgement, or lease
                // cleanup rather than user-code execution.
                drop(running);
                if !ctx.attempts.is_replaced(&run_id, &completion_lease_id) {
                    ctx.slot_phases.mark_terminalizing(&run_id);
                }

                let mut completed = false;
                if let Some(service_message) = returned_response
                    .filter(|_| !ctx.attempts.is_revoked(&run_id, &completion_lease_id))
                {
                    completed = complete_or_forward_parked_response(
                        &mut client,
                        service_message,
                        &completion_run_id,
                        &completion_lease_id,
                        completion_attempt,
                        &completion_metadata,
                        &ctx.worker_id,
                        session.as_ref(),
                        &ctx.project_id,
                        slot_id,
                        &ctx.response_tx,
                        &ctx.journal_queue,
                        &ctx.journal_flush_locks,
                        &ctx.attempts,
                    )
                    .await;
                }
                for service_message in buffered_responses {
                    if ctx.attempts.is_revoked(&run_id, &completion_lease_id) {
                        warn!(
                            "Parked poll slot {} suppressing response after lease authority loss for run_id={}",
                            slot_id, completion_run_id
                        );
                        continue;
                    }
                    if completed
                        && polled_job_completion_from_service_message(
                            &service_message,
                            &completion_run_id,
                            &completion_lease_id,
                            completion_attempt,
                            &completion_metadata,
                        )
                        .is_some()
                    {
                        debug!(
                            "Parked poll slot {} dropping duplicate completion for job_id={}",
                            slot_id, completion_run_id
                        );
                        continue;
                    }
                    completed = complete_or_forward_parked_response(
                        &mut client,
                        service_message,
                        &completion_run_id,
                        &completion_lease_id,
                        completion_attempt,
                        &completion_metadata,
                        &ctx.worker_id,
                        session.as_ref(),
                        &ctx.project_id,
                        slot_id,
                        &ctx.response_tx,
                        &ctx.journal_queue,
                        &ctx.journal_flush_locks,
                        &ctx.attempts,
                    )
                    .await
                        || completed;
                }

                if !ctx.attempts.is_replaced(&run_id, &completion_lease_id)
                    && (completed || ctx.attempts.is_revoked(&run_id, &completion_lease_id))
                {
                    // Anything still held now belongs to the periodic flusher.
                    ctx.journal_queue.release_run(&completion_run_id);
                    if let Ok(mut map) = ctx.pending_lease_ids.lock() {
                        map.remove(&completion_run_id);
                    }
                    if let Ok(mut map) = ctx.streaming_runs.lock() {
                        map.remove(&completion_run_id);
                    }
                }

                let _ = renew_stop_tx.send(());
                if let Some(handle) = renewal {
                    let _ = handle.await;
                }
            }
            Err(e) if is_worker_session_refresh_required_error(&e) => {
                consecutive_empty = 0;
                warn!("Parked poll slot {} error: {}", slot_id, e);
                let refreshed = wait_for_poll_or_shutdown(
                    refresh_parked_worker_session(
                        &mut client,
                        &ctx.worker_session_id,
                        &current_session_id,
                        &ctx.registration,
                        slot_id,
                        &ctx.session_refresh_lock,
                    ),
                    &mut stop_polling,
                )
                .await;
                let Some(refreshed) = refreshed else {
                    return;
                };
                if !refreshed {
                    exit_parked_worker_process(
                        "RegisterWorkerSession retry was rejected after 3 attempts; exiting worker process",
                    );
                }
            }
            Err(e) => {
                consecutive_empty = 0;
                warn!("Parked poll slot {} error: {}", slot_id, e);
                if wait_for_poll_or_shutdown(
                    tokio::time::sleep(Duration::from_millis(1_000)),
                    &mut stop_polling,
                )
                .await
                .is_none()
                {
                    return;
                }
            }
        }
    }
}

fn spawn_active_lease_renewal<C: LeaseRenewalSender + 'static>(
    mut client: C,
    authority: ActiveLeaseAuthority,
    attempts: RunAttempts,
    cancel_hook: CancelHook,
    mut stop_rx: tokio::sync::oneshot::Receiver<()>,
) -> Option<tokio::task::JoinHandle<()>> {
    if authority.lease_id.is_empty() {
        return None;
    }

    Some(tokio::spawn(async move {
        let mut lease_expires_at_ms = if authority.lease_expires_at_ms > 0 {
            authority.lease_expires_at_ms
        } else {
            current_time_ms().saturating_add(authority.lease_timeout_ms)
        };
        let mut delay_ms = active_lease_renew_interval_with_jitter_ms(authority.lease_timeout_ms);
        let mut retried_new_session = false;
        loop {
            let now_ms = current_time_ms();
            if now_ms >= lease_expires_at_ms {
                crate::telemetry::record_lease_renewal(authority.mode_label(), "expired");
                if !client.lets_lease_end() {
                    warn!(
                        "Execution lease expired before renewal was confirmed: run_id={} lease_id={}",
                        authority.run_id, authority.lease_id
                    );
                }
                revoke_execution_authority(
                    &authority.run_id,
                    &authority.lease_id,
                    &attempts,
                    &cancel_hook,
                );
                return;
            }
            let remaining_ms = lease_expires_at_ms.saturating_sub(now_ms) as u64;
            let sleep_ms = delay_ms.min(remaining_ms.max(1));
            tokio::select! {
                _ = &mut stop_rx => {
                    return;
                }
                _ = tokio::time::sleep(Duration::from_millis(sleep_ms)) => {}
            }

            if current_time_ms() >= lease_expires_at_ms {
                crate::telemetry::record_lease_renewal(authority.mode_label(), "danger_expired");
                if !client.lets_lease_end() {
                    warn!(
                        "Execution entered the lease danger boundary without a confirmed renewal: run_id={} lease_id={}",
                        authority.run_id, authority.lease_id
                    );
                }
                revoke_execution_authority(
                    &authority.run_id,
                    &authority.lease_id,
                    &attempts,
                    &cancel_hook,
                );
                return;
            }

            let request = authority.renewal_request().await;
            let sent_session = request.worker_session_id.clone();
            // A runtime that stops answering must not hold this task past the
            // lease's end, or past the run's.
            let outcome = tokio::select! {
                _ = &mut stop_rx => return,
                outcome = tokio::time::timeout(
                    ACTIVE_LEASE_RENEWAL_TIMEOUT.min(Duration::from_millis(
                        lease_expires_at_ms.saturating_sub(current_time_ms()).max(1) as u64,
                    )),
                    client.send_lease_renewal(request),
                ) => outcome.unwrap_or_else(|_| Err(SdkError::Timeout {
                    message: format!("RenewJobLease timed out for run {}", authority.run_id),
                    operation: "RenewJobLease".to_string(),
                    duration_ms: None,
                })),
            };
            // An expired session says nothing about the lease, which is still
            // this worker's until it runs out. Renew it under a new session
            // rather than stop a healthy run.
            let session_refused = match &outcome {
                Ok(resp) => {
                    !resp.renewed && resp.outcome == LeaseRenewalOutcome::SessionInactive as i32
                }
                Err(error) => is_worker_session_refresh_required_error(error),
            };
            if session_refused && matches!(authority.session, ActiveLeaseSession::Pull(_)) {
                crate::telemetry::record_lease_renewal(authority.mode_label(), "session_inactive");
                // A registration that stalls must not keep the run going past
                // its lease.
                let remaining = Duration::from_millis(
                    lease_expires_at_ms.saturating_sub(current_time_ms()).max(0) as u64,
                );
                let refreshed = tokio::select! {
                    _ = &mut stop_rx => return,
                    refreshed = tokio::time::timeout(
                        remaining,
                        authority.refresh_session(&sent_session),
                    ) => refreshed.unwrap_or(false),
                };
                warn!(
                    "Execution lease renewal was refused under an inactive worker session: run_id={} lease_id={} refreshed={}",
                    authority.run_id, authority.lease_id, refreshed
                );
                // Go again at once under a new session, but only once: a
                // runtime that refuses that one too, say before it can route
                // to it, must not be asked for sessions without a pause.
                delay_ms = if refreshed && !retried_new_session {
                    retried_new_session = true;
                    1
                } else {
                    active_lease_danger_retry_ms(authority.lease_timeout_ms)
                };
                continue;
            }
            retried_new_session = false;
            match outcome {
                Ok(resp) if resp.renewed => {
                    crate::telemetry::record_lease_renewal(authority.mode_label(), "renewed");
                    debug!(
                        "Renewed execution lease run_id={} lease_id={} expires_at_ms={}",
                        authority.run_id, authority.lease_id, resp.lease_expires_at_ms
                    );
                    crate::credential_broker::renew_run_lease(
                        &authority.run_id,
                        &authority.lease_id,
                        resp.run_lease,
                    );
                    lease_expires_at_ms = resp.lease_expires_at_ms;
                    delay_ms =
                        active_lease_renew_interval_with_jitter_ms(authority.lease_timeout_ms);
                }
                Ok(resp) => {
                    let outcome = LeaseRenewalOutcome::try_from(resp.outcome)
                        .unwrap_or(LeaseRenewalOutcome::Unspecified);
                    warn!(
                        "Execution lease authority was revoked: run_id={} lease_id={} outcome={}",
                        authority.run_id,
                        authority.lease_id,
                        outcome.as_str_name(),
                    );
                    crate::telemetry::record_lease_renewal(
                        authority.mode_label(),
                        match outcome {
                            LeaseRenewalOutcome::AuthorityLost => "authority_lost",
                            LeaseRenewalOutcome::Terminal => "terminal",
                            LeaseRenewalOutcome::SessionInactive => "session_inactive",
                            LeaseRenewalOutcome::Unspecified | LeaseRenewalOutcome::Renewed => {
                                "rejected"
                            }
                        },
                    );
                    revoke_execution_authority(
                        &authority.run_id,
                        &authority.lease_id,
                        &attempts,
                        &cancel_hook,
                    );
                    return;
                }
                Err(_) if client.lets_lease_end() => {
                    delay_ms = active_lease_danger_retry_ms(authority.lease_timeout_ms);
                }
                Err(e) => {
                    crate::telemetry::record_lease_renewal(authority.mode_label(), "indeterminate");
                    warn!(
                        "Execution lease renewal is indeterminate; retrying inside the known lease window: run_id={} lease_id={} error={}",
                        authority.run_id, authority.lease_id, e
                    );
                    delay_ms = active_lease_danger_retry_ms(authority.lease_timeout_ms);
                }
            }
        }
    }))
}

impl Worker {
    /// Create a new worker
    pub fn new(
        config: WorkerConfig,
        components: Vec<ComponentInfo>,
        metadata: HashMap<String, String>,
    ) -> Self {
        // Create unified journal queue with config from environment
        let journal_config = JournalQueueConfig::from_env();

        debug!(
            "Creating worker with unified journal queue: max_size={}, batch_size={}, flush_interval_ms={}",
            journal_config.max_size, journal_config.batch_size, journal_config.flush_interval_ms
        );

        Self {
            config,
            slot_limit: Arc::new(crate::slot_limit::SlotLimit::new(
                crate::slot_limit::lag_limit_from(
                    std::env::var("AGNT5_RUNTIME_LAG_LIMIT_MS").ok().as_deref(),
                ),
            )),
            components,
            metadata,
            connection_authority: Arc::new(std::sync::RwLock::new(HashMap::new())),
            connection_state: Arc::new(std::sync::Mutex::new(ConnectionState::Disconnected)),
            journal_queue: JournalEventQueue::new(journal_config),
            ee_client: Arc::new(TokioMutex::new(None)),
            tokio_handle: Arc::new(std::sync::Mutex::new(None)),
            streaming_runs: Arc::new(std::sync::Mutex::new(HashMap::new())),
            pending_lease_ids: Arc::new(std::sync::Mutex::new(HashMap::new())),
            attempts: RunAttempts::of_worker(),
            lease_renewal_stops: Arc::new(std::sync::Mutex::new(HashMap::new())),
            cancel_hook: Arc::new(std::sync::Mutex::new(None)),
            event_stream_tx: Arc::new(std::sync::Mutex::new(None)),
            dispatch_tx: Arc::new(std::sync::Mutex::new(None)),
            engine_client: Arc::new(TokioMutex::new(None)),
            journal_flush_locks: RunFlushLocks::default(),
            slot_phases: WorkerSlotPhases::default(),
            run_start_mode: RunStartMode::from_env(),
            step_state_recovery_told: Arc::default(),
        }
    }

    fn step_state_recovery_notice(&self) -> StepStateRecoveryNotice {
        StepStateRecoveryNotice {
            told: self.step_state_recovery_told.clone(),
            ..StepStateRecoveryNotice::new(
                self.components.iter().any(|component| {
                    component.component_type == crate::pb::ComponentType::Workflow as i32
                }),
                self.config.activation_replay_evidence_v1,
                step_state_recovery_off(),
            )
        }
    }

    /// Get a clone of the journal event queue for use by language SDKs
    pub fn journal_queue(&self) -> JournalEventQueue {
        self.journal_queue.clone()
    }

    /// A handle for the language binding to report its event loop's lag.
    /// Take it before `run`: only a worker whose binding took one registers
    /// `AGNT5_CONCURRENCY_CEILING` with the runtime and may grow past its base
    /// limit. A worker that never takes one behaves exactly as before.
    pub fn runtime_lag_reporter(&self) -> crate::RuntimeLagReporter {
        self.slot_limit.reporter()
    }

    /// Flush every queued event for `run_id` before an independently-authored
    /// durable write such as BeginActivation or CompleteActivation.
    ///
    /// Pull workers keep lifecycle events held so they can normally ride in
    /// CompleteJob. An activation RPC is a separate journal boundary, so it
    /// must drain and acknowledge the held prefix first while retaining the
    /// hold for any later lifecycle records.
    pub async fn flush_run_events_before_durable_write(&self, run_id: &str) -> Result<()> {
        self.flush_run_events(run_id, "", LiveEvents::Acknowledged)
            .await
    }

    /// Record one step with a step write, after the events its run emitted
    /// before it.
    ///
    /// The events are sent again after a temporary failure as the write itself
    /// is: for as long as the attempt holds the run, up to
    /// [`GIVE_UP_AFTER`](crate::activation_writes::GIVE_UP_AFTER) for both
    /// together, and [`ActivationWriteQueue::stop_attempt`] stops them too. An
    /// attempt that lost the run gets `STALE_AUTHORITY`. Dropping the future
    /// puts events that weren't recorded back in the run's queue.
    ///
    /// The runtime doesn't tell a repeated event from a new one. Events whose
    /// batch was recorded but whose answer was lost, as when a leader stops
    /// between the two, are recorded twice.
    ///
    /// Live-only events never fail the step, and hold it up only for a moment.
    pub async fn write_step(
        &self,
        queue: &ActivationWriteQueue,
        scope: RunWriteScope,
        write: ActivationWrite,
    ) -> Result<ActivationWriteReply> {
        let run_id = scope.run_id.clone();
        let lease = String::from_utf8_lossy(&scope.lease_authority).into_owned();
        queue
            .submit_after(scope, write, || {
                self.flush_run_events(&run_id, &lease, LiveEvents::BestEffort)
            })
            .await
    }

    /// Send the queued events of `run_id` for the attempt holding `lease`, and
    /// wait until the durable ones are recorded. Events that weren't go back to
    /// the front of the queue in order, also when the caller stops waiting. A
    /// batch the runtime refused for good is dropped.
    async fn flush_run_events(&self, run_id: &str, lease: &str, live: LiveEvents) -> Result<()> {
        // One moment for the whole flush: the background flusher can hold the
        // run's barrier for as long, for a live stream of its own.
        let live_until = tokio::time::Instant::now() + LIVE_EVENTS_MAY_HOLD_A_STEP_FOR;
        let _flush_guard = self.journal_flush_locks.lock_run(run_id).await;
        let authority_run_id = run_id.split(':').next().unwrap_or(run_id);
        if self.attempts.is_revoked(authority_run_id, lease) {
            return Err(lost_authority(format!(
                "execution authority was revoked for run_id={authority_run_id}"
            )));
        }
        if matches!(live, LiveEvents::Acknowledged) {
            self.journal_flush_locks
                .live
                .settle(run_id, LIVE_EVENTS_MAY_HOLD_A_STEP_FOR)
                .await;
        }
        let mut taken = TakenEvents {
            queue: &self.journal_queue,
            events: drain_current_run_events(&self.journal_queue, &self.attempts, run_id),
        };
        if taken.events.is_empty() {
            return Ok(());
        }

        let worker_metadata = self.effective_metadata();
        let project_id = taken
            .events
            .iter()
            .find_map(|event| self.routing_value_for_metadata("project_id", &event.metadata))
            .or_else(|| canonical_project_id_from_metadata(&worker_metadata))
            .unwrap_or_default();
        let transient: Vec<EventStreamMessage> = taken
            .events
            .iter()
            .filter(|event| event.is_sse_only)
            .map(|event| EventStreamMessage {
                run_id: event.run_id.clone(),
                event_type: event.event_type.clone(),
                data: event.data.clone(),
                trace_id: event.correlation_id.clone(),
                span_id: event.parent_correlation_id.clone(),
                project_id: self
                    .routing_value_for_metadata("project_id", &event.metadata)
                    .unwrap_or_else(|| project_id.clone()),
                source_timestamp_ns: event.source_timestamp_ns,
                worker_id: self.config.worker_id.clone(),
            })
            .collect();
        let durable_records = taken
            .events
            .iter()
            .filter(|event| !event.is_sse_only)
            .map(|event| {
                build_worker_engine_record(
                    project_id.clone(),
                    event.run_id.clone(),
                    event.event_type.clone(),
                    event.data.clone(),
                    event.source_timestamp_ns,
                    String::new(),
                    event.correlation_id.clone(),
                    event.parent_correlation_id.clone(),
                    self.metadata_for_request(event.metadata.clone()),
                )
            })
            .collect::<Vec<_>>();

        if !transient.is_empty() {
            match live {
                LiveEvents::Acknowledged => {
                    let mut engine = self.connected_engine().await?;
                    if let Err(error) = engine.stream_events(transient).await {
                        self.journal_queue.record_error();
                        *self.engine_client.lock().await = None;
                        return Err(error);
                    }
                }
                LiveEvents::BestEffort => {
                    // What takes longer goes on by itself, in order with the
                    // run's next ones. Connecting is part of it.
                    let endpoint = require_engine_endpoint(&self.config)?.to_string();
                    let sending = stream_live_events(
                        engine_for_live_events(self.engine_client.clone(), endpoint),
                        self.journal_queue.clone(),
                        run_id.to_string(),
                        transient,
                    );
                    let sending = async move {
                        sending.await;
                    };
                    self.journal_flush_locks
                        .live
                        .send(run_id.to_string(), live_until, sending)
                        .await;
                }
            }
            taken.events.retain(|event| !event.is_sse_only);
        }
        let flushed = durable_records.len();
        if !durable_records.is_empty() {
            let mut engine = self.connected_engine().await?;
            if let Err(error) = engine.append_batch(durable_records).await {
                self.journal_queue.record_error();
                *self.engine_client.lock().await = None;
                if journal_append_error_is_retryable(&error) {
                    return Err(error);
                }
                taken.events.clear();
                return Err(if append_refused_for_lost_authority(&error) {
                    lost_authority(error.to_string())
                } else {
                    error
                });
            }
        }
        taken.events.clear();
        debug!(
            "Flushed {} queued events before durable write for run_id={}",
            flushed, run_id
        );
        Ok(())
    }

    /// Send what an attempt of a push run queued before its result goes, and
    /// wait for its live-only events. Called from the run's own task, so no
    /// other run waits for it.
    async fn send_events_before_push_result(&self, run_id: &str, lease: &str) {
        let flush = self.flush_run_events(run_id, lease, LiveEvents::BestEffort);
        let reason = match tokio::time::timeout(LIVE_EVENTS_MAY_HOLD_A_RUNS_END_FOR, flush).await {
            Ok(Ok(())) => None,
            Ok(Err(error)) => Some(error.to_string()),
            Err(_) => Some("the runtime didn't take them in time".to_string()),
        };
        if let Some(reason) = reason {
            warn!(
                run_id,
                "sending a result ahead of the run's queued events: {reason}"
            );
        }
        self.journal_flush_locks
            .live
            .settle(run_id, LIVE_EVENTS_MAY_HOLD_A_RUNS_END_FOR)
            .await;
    }

    /// Set components for the worker.
    /// Note: Built-in scorers are NOT registered as components. The platform
    /// routes scorer requests to any available worker without component lookup,
    /// and the worker handles them via the Rust fast-path or language SDK.
    pub fn set_components(&mut self, components: Vec<ComponentInfo>) {
        self.components = components;
    }

    /// Update service metadata
    pub fn set_metadata(&mut self, metadata: HashMap<String, String>) {
        self.metadata = metadata;
    }

    fn effective_metadata(&self) -> HashMap<String, String> {
        self.metadata_for_request(HashMap::new())
    }

    fn metadata_for_request(
        &self,
        mut request_metadata: HashMap<String, String>,
    ) -> HashMap<String, String> {
        for (key, value) in &self.metadata {
            request_metadata
                .entry(key.clone())
                .or_insert_with(|| value.clone());
        }
        let authority = self
            .connection_authority
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for (key, value) in authority.iter() {
            request_metadata.insert(key.clone(), value.clone());
        }
        request_metadata
    }

    fn routing_value_for_metadata(
        &self,
        key: &str,
        request_metadata: &HashMap<String, String>,
    ) -> Option<String> {
        self.connection_authority
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(key)
            .cloned()
            .or_else(|| request_metadata.get(key).cloned())
            .or_else(|| self.metadata.get(key).cloned())
    }

    fn deployment_id_for_request(
        &self,
        typed_deployment_id: &str,
        request_metadata: &HashMap<String, String>,
    ) -> String {
        if let Some(authority) = self
            .connection_authority
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get("deployment_id")
            .cloned()
        {
            return authority;
        }
        if !typed_deployment_id.is_empty() {
            return typed_deployment_id.to_string();
        }
        self.routing_value_for_metadata("deployment_id", request_metadata)
            .unwrap_or_default()
    }

    fn retain_external_worker_authority(&self, client: &WorkerCoordinatorClient) {
        let mut authority = HashMap::new();
        client.apply_external_worker_authority(&mut authority);
        self.retain_connection_authority(authority);
    }

    fn retain_connection_authority(&self, authority: HashMap<String, String>) {
        if authority.is_empty() {
            return;
        }
        let mut retained = self
            .connection_authority
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *retained = authority;
    }

    /// Get current connection state
    pub fn connection_state(&self) -> ConnectionState {
        self.connection_state
            .lock()
            .unwrap_or_else(|poisoned| {
                warn!("Connection state mutex poisoned, recovering");
                poisoned.into_inner()
            })
            .clone()
    }

    /// Set connection state
    fn set_connection_state(&self, state: ConnectionState) {
        let mut guard = self.connection_state.lock().unwrap_or_else(|poisoned| {
            warn!("Connection state mutex poisoned during set, recovering");
            poisoned.into_inner()
        });
        *guard = state;
    }

    /// Queue a journal event for delivery to the platform
    ///
    /// This is the unified method for queueing all event types. Events are classified as:
    /// - Boundary events: Persisted to journal_events table (workflow.*, agent.*, lm.*, etc.)
    /// - SSE-only events: Forwarded to SSE stream but NOT persisted (output.delta, log, etc.)
    ///
    /// # Arguments
    ///
    /// * `event` - The journal event message to queue
    pub fn queue_event(&self, event: JournalEventMessage) -> Result<()> {
        if event.event_type == "run.started" {
            self.mark_execution_started(&event.run_id);
        }
        let optional_log = event.is_sse_only
            && (event.event_type == "log" || event.event_type.starts_with("log."));
        if optional_log
            && !self
                .streaming_runs
                .lock()
                .map(|runs| {
                    let run_id = event.run_id.split(':').next().unwrap_or(&event.run_id);
                    runs.get(run_id).copied().unwrap_or(false)
                })
                .unwrap_or(true)
        {
            // Ordinary request logs are best-effort telemetry. Sending their SSE
            // copy must not take a run's durability lock or become an activation
            // prerequisite. Explicit streaming runs keep the ordered flush path.
            let sender = self
                .event_stream_tx
                .lock()
                .ok()
                .and_then(|guard| guard.clone());
            let delivered = sender.is_some_and(|sender| {
                sender
                    .try_send(EventStreamMessage {
                        project_id: self
                            .routing_value_for_metadata("project_id", &event.metadata)
                            .unwrap_or_default(),
                        run_id: event.run_id,
                        event_type: event.event_type,
                        data: event.data,
                        trace_id: event.correlation_id,
                        span_id: event.parent_correlation_id,
                        source_timestamp_ns: event.source_timestamp_ns,
                        worker_id: self.config.worker_id.clone(),
                    })
                    .is_ok()
            });
            self.journal_queue.record_best_effort_log(delivered);
            return Ok(());
        }
        self.journal_queue.push(event).map_err(|e| {
            crate::error::SdkError::Internal(format!("Failed to queue journal event: {}", e))
        })?;
        Ok(())
    }

    /// Signal that a claimed pull job has reached the language runtime.
    /// Language bindings call this at `run.started` before checkpoint I/O.
    pub fn mark_execution_started(&self, run_id: &str) {
        let run_id = run_id.split(':').next().unwrap_or(run_id);
        self.slot_phases.mark_started(run_id);
    }

    /// Queue a workflow checkpoint for progressive durability (legacy API)
    ///
    /// This method wraps the unified queue_event for backward compatibility.
    /// Use queue_event directly for new code.
    pub fn queue_checkpoint(
        &self,
        invocation_id: String,
        checkpoint_type: String,
        checkpoint_data: Vec<u8>,
        sequence_number: i64,
        metadata: HashMap<String, String>,
        source_timestamp_ns: i64,
        correlation_id: String,
        parent_correlation_id: String,
    ) -> Result<()> {
        let tenant_id = canonical_project_id_from_metadata(&metadata);
        let event = JournalEventMessage {
            run_id: invocation_id,
            event_type: checkpoint_type,
            data: checkpoint_data,
            sequence: sequence_number,
            metadata,
            source_timestamp_ns,
            correlation_id,
            parent_correlation_id,
            tenant_id,
            is_sse_only: false, // Checkpoints are boundary events (persisted)
            queued_at: std::time::Instant::now(),
            ..Default::default()
        };

        self.queue_event(event)
    }

    /// Get journal queue metrics
    ///
    /// Returns (queued, sent, dropped, errors)
    pub fn journal_metrics(&self) -> (u64, u64, u64, u64) {
        self.journal_queue.get_metrics()
    }

    /// Drain all buffered events for synchronous flushing
    ///
    /// This method removes and returns all queued events.
    /// Used before sending workflow completion response to ensure
    /// events arrive before run.completed event.
    pub fn drain_events(&self) -> Vec<JournalEventMessage> {
        self.journal_queue.drain_all()
    }

    /// Ensure the EE gRPC client is connected, lazily creating it on first use.
    async fn ensure_ee_client(&self) -> Result<ExecutionEngineServiceClient<Channel>> {
        let mut guard = self.ee_client.lock().await;
        if let Some(ref client) = *guard {
            return Ok(client.clone());
        }

        // Connect to EE. In production, Envoy routes by gRPC service name
        // (ee_endpoint == coordinator_endpoint). In dev mode, EE is on a separate port.
        let endpoint = &self.config.ee_endpoint;
        debug!("Connecting EE client to {}", endpoint);

        let channel = Channel::from_shared(endpoint.clone())
            .map_err(|e| crate::error::SdkError::Connection {
                message: format!("Invalid EE endpoint {}: {}", endpoint, e),
                code: crate::error::ErrorCode::ConnectionFailed,
                source: None,
            })?
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(30))
            .connect()
            .await
            .map_err(|e| {
                debug!("EE connection to {} failed: {:?}", endpoint, e);
                crate::error::SdkError::Connection {
                    message: format!("EE connection failed: {}", e),
                    code: crate::error::ErrorCode::ConnectionFailed,
                    source: None,
                }
            })?;

        let client = ExecutionEngineServiceClient::new(channel);
        *guard = Some(client.clone());
        debug!("EE client connected to {}", endpoint);
        Ok(client)
    }

    /// Ensure the Engine gRPC client is connected, lazily creating it on first use.
    /// Returns an actionable configuration error rather than selecting the
    /// deprecated ExecutionEngine checkpoint service.
    async fn ensure_engine_client(&self) -> Result<Option<EngineClient>> {
        self.connected_engine().await.map(Some)
    }

    async fn connected_engine(&self) -> Result<EngineClient> {
        let endpoint = require_engine_endpoint(&self.config)?;
        connected_engine(&self.engine_client, endpoint).await
    }

    /// Authority and routing for a request `run_id` makes about its own agent
    /// instance, a timer, cron, message or state request: the run's lease fields as the
    /// worker holds them, which the caller's metadata cannot replace, and the
    /// project the request belongs to.
    fn instance_run_authority(
        &self,
        run_id: &str,
        metadata: HashMap<String, String>,
    ) -> Result<(String, HashMap<String, String>)> {
        let authority_run_id = run_id.split(':').next().unwrap_or(run_id);
        if self
            .attempts
            .is_revoked(authority_run_id, lease_in(&metadata))
        {
            return Err(lost_authority(format!(
                "execution authority was revoked for run_id={authority_run_id}"
            )));
        }
        let mut merged = self.metadata_for_request(metadata);
        for key in ["cid", "pcid", "correlation_id", "parent_correlation_id"] {
            merged.remove(key);
        }
        let project_id = merged
            .get("project_id")
            .or_else(|| merged.get("tenant_id"))
            .cloned()
            .unwrap_or_default();
        Ok((project_id, merged))
    }

    /// Set a timer on the agent instance of `run_id`, as that run.
    ///
    /// `metadata` is the run's dispatch metadata; the worker adds its own
    /// lease authority, so the runtime accepts the timer only from the
    /// attempt that currently holds the run.
    pub async fn set_instance_timer(
        &self,
        run_id: String,
        metadata: HashMap<String, String>,
        request: crate::instance_timers::SetInstanceTimer,
    ) -> Result<crate::instance_timers::InstanceTimerInfo> {
        let (project_id, metadata) = self.instance_run_authority(&run_id, metadata)?;
        let mut engine = self.instance_engine("instance timers").await?;
        let timer = engine
            .set_instance_timer(crate::pb::SetInstanceTimerRequest {
                project_id,
                run_id,
                metadata,
                key: request.key.unwrap_or_default(),
                delay_ms: i64::try_from(request.delay.as_millis()).map_err(|_| {
                    SdkError::InstanceTimer {
                        message: format!("a delay of {:?} is too long", request.delay),
                        code: crate::error::ErrorCode::InvalidInput,
                        source: None,
                    }
                })?,
                content: request.content,
                step_key: request.step_key,
                thread_id: request.thread_id,
            })
            .await?;
        Ok(timer.into())
    }

    /// Cancel the timer with `key` on the agent instance of `run_id`, as
    /// that run. `step_key` is the cancelling step's stable key, which makes
    /// a retry of the same step answer what the first cancel found.
    pub async fn cancel_instance_timer(
        &self,
        run_id: String,
        metadata: HashMap<String, String>,
        key: String,
        step_key: String,
    ) -> Result<crate::instance_timers::InstanceTimerCancel> {
        let (project_id, metadata) = self.instance_run_authority(&run_id, metadata)?;
        let mut engine = self.instance_engine("instance timers").await?;
        engine
            .cancel_instance_timer(crate::pb::CancelInstanceTimerRequest {
                project_id,
                run_id,
                metadata,
                key,
                step_key,
            })
            .await?
            .try_into()
    }

    /// Send a message from the agent instance of `run_id`, as that run.
    ///
    /// `metadata` is the run's dispatch metadata; the worker adds its own
    /// lease authority, so the runtime records the message only from the
    /// attempt that currently holds the run. A refusal comes back as
    /// [`InstanceMessageOutcome::Refused`], not as an error.
    ///
    /// [`InstanceMessageOutcome::Refused`]: crate::instance_messages::InstanceMessageOutcome::Refused
    pub async fn send_instance_message(
        &self,
        run_id: String,
        metadata: HashMap<String, String>,
        request: crate::instance_messages::SendInstanceMessage,
    ) -> Result<crate::instance_messages::InstanceMessageOutcome> {
        // The lease fields the worker holds, which the caller's metadata
        // cannot replace.
        let (project_id, metadata) = self.instance_run_authority(&run_id, metadata)?;
        self.instance_engine("instance messages")
            .await?
            .send_instance_message(crate::pb::SendInstanceMessageRequest {
                project_id,
                run_id,
                metadata,
                text: request.text,
                to: request.to.unwrap_or_default(),
                key: request.key.unwrap_or_default(),
                step_key: request.step_key,
            })
            .await?
            .try_into()
    }

    /// The Engine client for a request about a run's own agent instance, or
    /// the error a binding sees when the worker has none. `feature` names
    /// what needed it, for the message.
    async fn instance_engine(&self, feature: &str) -> Result<EngineClient> {
        self.ensure_engine_client()
            .await?
            .ok_or_else(|| SdkError::Unavailable {
                message: format!(
                    "this worker has no connection to the Engine service, which serves {feature}"
                ),
                service: Some("engine".into()),
            })
    }

    /// Set a cron on the agent instance of `run_id`, as that run, or
    /// replace the one with the request's key from its next occurrence.
    ///
    /// `metadata` is the run's dispatch metadata; the worker adds its own
    /// lease authority, as for [`Worker::set_instance_timer`]. A refused
    /// expression, the cron limit and content over the limit come back as
    /// the answer's outcome, not as an error.
    ///
    /// # Errors
    ///
    /// [`SdkError::InstanceCron`] with
    /// [`ErrorCode::InstanceCronsNotEnabled`](crate::error::ErrorCode::InstanceCronsNotEnabled)
    /// when the runtime doesn't offer crons, `StaleAuthority` when the run's
    /// lease moved on, `InvalidInput` for a request the runtime can't read
    /// (or a run that isn't an agent instance's), `ServiceUnavailable` when
    /// the runtime couldn't take it now, and `InternalError` for an answer
    /// this SDK can't read.
    pub async fn set_instance_cron(
        &self,
        run_id: String,
        metadata: HashMap<String, String>,
        request: crate::instance_crons::SetInstanceCron,
    ) -> Result<crate::instance_crons::InstanceCronSet> {
        let (project_id, metadata) = self.instance_run_authority(&run_id, metadata)?;
        let mut engine = self.instance_engine("instance crons").await?;
        engine
            .set_instance_cron(crate::pb::SetInstanceCronRequest {
                project_id,
                run_id,
                metadata,
                key: request.key,
                cron: request.cron,
                timezone: request.timezone,
                content: request.content,
                thread_id: request.thread_id.unwrap_or_default(),
                missed: request.missed.as_str().to_string(),
                step_key: request.step_key,
            })
            .await?
            .try_into()
    }

    /// Cancel the cron with `key` on the agent instance of `run_id`, as that
    /// run. `step_key` is the cancelling step's stable key, which makes a
    /// retry of the same step answer what the first cancel found.
    ///
    /// # Errors
    ///
    /// [`SdkError::InstanceCron`] with
    /// [`ErrorCode::InstanceCronsNotEnabled`](crate::error::ErrorCode::InstanceCronsNotEnabled)
    /// when the runtime doesn't offer crons, `StaleAuthority` when the run's
    /// lease moved on, `InvalidInput` for a request the runtime can't read
    /// (or a run that isn't an agent instance's), `ServiceUnavailable` when
    /// the runtime couldn't take it now, and `InternalError` for an answer
    /// this SDK can't read.
    pub async fn cancel_instance_cron(
        &self,
        run_id: String,
        metadata: HashMap<String, String>,
        key: String,
        step_key: String,
    ) -> Result<crate::instance_crons::InstanceCronCancel> {
        let (project_id, metadata) = self.instance_run_authority(&run_id, metadata)?;
        let mut engine = self.instance_engine("instance crons").await?;
        engine
            .cancel_instance_cron(crate::pb::CancelInstanceCronRequest {
                project_id,
                run_id,
                metadata,
                key,
                step_key,
            })
            .await?
            .try_into()
    }

    /// The active crons of the agent instance of `run_id`, by key, as that
    /// run sees them.
    ///
    /// # Errors
    ///
    /// [`SdkError::InstanceCron`] with
    /// [`ErrorCode::InstanceCronsNotEnabled`](crate::error::ErrorCode::InstanceCronsNotEnabled)
    /// when the runtime doesn't offer crons, `StaleAuthority` when the run's
    /// lease moved on, `InvalidInput` for a request the runtime can't read
    /// (or a run that isn't an agent instance's), `ServiceUnavailable` when
    /// the runtime couldn't take it now, and `InternalError` for an answer
    /// this SDK can't read.
    pub async fn list_instance_crons(
        &self,
        run_id: String,
        metadata: HashMap<String, String>,
    ) -> Result<Vec<crate::instance_crons::InstanceCronInfo>> {
        let (project_id, metadata) = self.instance_run_authority(&run_id, metadata)?;
        let mut engine = self.instance_engine("instance crons").await?;
        let response = engine
            .list_instance_crons(crate::pb::ListInstanceCronsRequest {
                project_id,
                run_id,
                metadata,
            })
            .await?;
        Ok(response.crons.into_iter().map(Into::into).collect())
    }

    /// Change a value of the agent instance of `run_id`, as that run.
    ///
    /// `metadata` is the run's dispatch metadata; the worker adds its own
    /// lease authority, so the runtime accepts the change only from the
    /// attempt that currently holds the run. A durable change is written to
    /// the instance's journal before this returns. A conflict or a refusal
    /// comes back as the result's outcome, with the runtime's reason, not as
    /// an error. The worker retries the exact request on a transient status;
    /// the runtime names the change from the run and its step key, so a retry
    /// returns the first result.
    ///
    /// # Errors
    ///
    /// [`SdkError::InstanceState`], whose `code()` says why:
    ///
    /// - `InstanceStateNotEnabled` when the runtime doesn't serve state for
    ///   this run, or predates it.
    /// - `StaleAuthority` when the run's lease has moved to another attempt.
    /// - `InvalidInput` for a request the runtime can't take, such as a value
    ///   that isn't JSON, or kept reads past
    ///   [`MAX_KEPT_READS_BYTES`](crate::instance_state::MAX_KEPT_READS_BYTES).
    /// - `ServiceUnavailable`, which is retryable, when the runtime stays
    ///   unavailable after the worker's own retries.
    ///
    /// Before anything is sent, [`SdkError::Unavailable`] when the worker has
    /// no Engine client, and [`SdkError::Activation`] with `StaleAuthority`
    /// when the run's execution authority was revoked on this worker.
    pub async fn change_instance_state(
        &self,
        run_id: String,
        metadata: HashMap<String, String>,
        change: crate::instance_state::ChangeInstanceState,
    ) -> Result<crate::instance_state::InstanceStateChangeResult> {
        let (project_id, metadata) = self.instance_run_authority(&run_id, metadata)?;
        let mut engine = self.instance_engine("instance state").await?;
        engine
            .change_instance_state(change.into_request(project_id, run_id, metadata))
            .await?
            .try_into()
    }

    /// Read the state of the agent instance of `run_id`, as that run: its
    /// durable values and the run's ephemeral ones. The read waits until the
    /// runtime has applied the run's own changes through `read.min_offset`.
    /// A read the run has kept answers its kept result, so a later attempt
    /// of the run sees what the first one did.
    ///
    /// # Errors
    ///
    /// [`SdkError::InstanceState`], whose `code()` says why:
    ///
    /// - `InstanceStateNotEnabled` when the runtime doesn't serve state for
    ///   this run, or predates it.
    /// - `StaleAuthority` when the run's lease has moved to another attempt.
    /// - `InvalidInput` for a request the runtime can't take.
    /// - `ServiceUnavailable`, which is retryable, when the runtime stays
    ///   unavailable after the worker's own retries.
    ///
    /// Before anything is sent, [`SdkError::Unavailable`] when the worker has
    /// no Engine client, and [`SdkError::Activation`] with `StaleAuthority`
    /// when the run's execution authority was revoked on this worker.
    pub async fn read_instance_state(
        &self,
        run_id: String,
        metadata: HashMap<String, String>,
        read: crate::instance_state::ReadInstanceState,
    ) -> Result<crate::instance_state::InstanceStateRead> {
        let (project_id, metadata) = self.instance_run_authority(&run_id, metadata)?;
        let mut engine = self.instance_engine("instance state").await?;
        let response = engine
            .read_instance_state(read.into_request(project_id, run_id, metadata))
            .await?;
        Ok(response.into())
    }

    /// Keep reads `run_id` made that no change carried, so a later attempt
    /// of the run reads what this one did. The reads are written to the
    /// instance's journal before this returns. Returns the record's offset,
    /// or 0 when `reads` is empty and nothing was written.
    ///
    /// # Errors
    ///
    /// [`SdkError::InstanceState`], whose `code()` says why:
    ///
    /// - `InstanceStateNotEnabled` when the runtime doesn't serve state for
    ///   this run, or predates it.
    /// - `StaleAuthority` when the run's lease has moved to another attempt.
    /// - `InvalidInput` for a request the runtime can't take, such as a batch
    ///   past
    ///   [`MAX_KEPT_READS_BYTES`](crate::instance_state::MAX_KEPT_READS_BYTES).
    /// - `ServiceUnavailable`, which is retryable, when the runtime stays
    ///   unavailable after the worker's own retries.
    ///
    /// Before anything is sent, [`SdkError::Unavailable`] when the worker has
    /// no Engine client, and [`SdkError::Activation`] with `StaleAuthority`
    /// when the run's execution authority was revoked on this worker.
    pub async fn keep_instance_state_reads(
        &self,
        run_id: String,
        metadata: HashMap<String, String>,
        reads: Vec<crate::instance_state::KeptRead>,
    ) -> Result<u64> {
        let (project_id, metadata) = self.instance_run_authority(&run_id, metadata)?;
        let mut engine = self.instance_engine("instance state").await?;
        let response = engine
            .keep_instance_state_reads(crate::instance_state::keep_reads_request(
                reads, project_id, run_id, metadata,
            ))
            .await?;
        Ok(response.offset)
    }

    /// The change log of the agent instance of `run_id`, newest first, as
    /// that run. It lists what changed and who changed it, not the values.
    ///
    /// # Errors
    ///
    /// [`SdkError::InstanceState`], whose `code()` says why:
    ///
    /// - `InstanceStateNotEnabled` when the runtime doesn't serve state for
    ///   this run, or predates it.
    /// - `StaleAuthority` when the run's lease has moved to another attempt.
    /// - `InvalidInput` for a request the runtime can't take.
    /// - `ServiceUnavailable`, which is retryable, when the runtime stays
    ///   unavailable after the worker's own retries.
    ///
    /// Before anything is sent, [`SdkError::Unavailable`] when the worker has
    /// no Engine client, and [`SdkError::Activation`] with `StaleAuthority`
    /// when the run's execution authority was revoked on this worker.
    pub async fn instance_state_history(
        &self,
        run_id: String,
        metadata: HashMap<String, String>,
        query: crate::instance_state::InstanceStateHistoryQuery,
    ) -> Result<crate::instance_state::InstanceStateHistory> {
        let (project_id, metadata) = self.instance_run_authority(&run_id, metadata)?;
        let mut engine = self.instance_engine("instance state").await?;
        let response = engine
            .instance_state_history(query.into_request(project_id, run_id, metadata))
            .await?;
        Ok(response.into())
    }

    fn start_push_lease_renewal(
        &self,
        client: WorkerCoordinatorClient,
        request: &DispatchComponentRequest,
    ) {
        if request.lease_id.is_empty() {
            return;
        }
        let run_id = request
            .invocation_id
            .split(':')
            .next()
            .unwrap_or(&request.invocation_id)
            .to_string();
        // Before the checks below, which give up this lease and no other.
        self.attempts.grant(&run_id, &request.lease_id);
        let Ok(attempt) = u32::try_from(request.attempt) else {
            warn!(
                "Refusing push lease renewal with negative attempt: run_id={} attempt={}",
                run_id, request.attempt
            );
            revoke_execution_authority(
                &run_id,
                &request.lease_id,
                &self.attempts,
                &self.cancel_hook,
            );
            return;
        };
        let project_id = self
            .routing_value_for_metadata("project_id", &request.metadata)
            .unwrap_or_default();
        let deployment_id =
            self.deployment_id_for_request(&request.deployment_id, &request.metadata);
        if project_id.is_empty() || deployment_id.is_empty() {
            warn!(
                "Push lease has incomplete routing authority; cancelling execution: run_id={}",
                run_id
            );
            revoke_execution_authority(
                &run_id,
                &request.lease_id,
                &self.attempts,
                &self.cancel_hook,
            );
            return;
        }
        let lease_timeout_ms = request
            .metadata
            .get("lease_timeout_ms")
            .and_then(|value| value.parse::<i64>().ok())
            .filter(|value| *value > 0)
            .unwrap_or(120_000);
        let lease_expires_at_ms = request
            .metadata
            .get("lease_expires_at_ms")
            .and_then(|value| value.parse::<i64>().ok())
            .filter(|value| *value > 0)
            .unwrap_or_else(|| current_time_ms().saturating_add(lease_timeout_ms));

        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
        if let Ok(mut stops) = self.lease_renewal_stops.lock() {
            if let Some(previous) = stops.insert(run_id.clone(), stop_tx) {
                let _ = previous.send(());
            }
        }
        let _ = spawn_active_lease_renewal(
            client,
            ActiveLeaseAuthority {
                worker_id: self.config.worker_id.clone(),
                project_id,
                deployment_id,
                run_id,
                lease_id: request.lease_id.clone(),
                attempt,
                lease_timeout_ms,
                lease_expires_at_ms,
                session: ActiveLeaseSession::Push,
            },
            self.attempts.clone(),
            self.cancel_hook.clone(),
            stop_rx,
        );
    }

    fn stop_execution_lease_renewal(&self, run_id: &str) {
        if let Some(stop) = self
            .lease_renewal_stops
            .lock()
            .ok()
            .and_then(|mut stops| stops.remove(run_id))
        {
            let _ = stop.send(());
        }
    }

    /// Remove per-run tracking entries (lease stash, streaming flag) for a
    /// finished invocation.
    ///
    /// Language SDKs that deliver results via the event queue (e.g. Python)
    /// never send a terminal DispatchComponentResponse, so the cleanup in
    /// `forward_worker_response` never runs for them. Without this hook the
    /// maps grow by one entry per dispatch until the process OOMs under
    /// sustained load. Mirrors `forward_worker_response`: lease entries are
    /// keyed by the full invocation_id, the streaming flag by the base run_id.
    fn cleanup_run_tracking(&self, invocation_id: &str) {
        if let Ok(mut map) = self.pending_lease_ids.lock() {
            map.remove(invocation_id);
        }
        let run_id = invocation_id.split(':').next().unwrap_or(invocation_id);
        self.stop_execution_lease_renewal(run_id);
        if let Ok(mut map) = self.streaming_runs.lock() {
            map.remove(run_id);
        }
        self.journal_queue.release_run(run_id);
        self.attempts.finish(run_id, "");
    }

    /// The runtime cancelled the run of `invocation_id`: stop it here.
    fn cancel_execution(&self, invocation_id: &str) {
        let run_key = invocation_id
            .split(':')
            .next()
            .unwrap_or(invocation_id)
            .to_string();
        // First, so a call of the handler that waits for the runtime ends even
        // when what is tracked about the run is gone.
        self.attempts.cancel(&run_key);
        // Prefer cooperative cancellation via the language hook: it cancels
        // the language task so the handler unwinds and runs cleanup, then the
        // handler future resolves naturally and frees the slot. Without a
        // hook, fall back to the soft oneshot drop.
        let hooked = self
            .cancel_hook
            .lock()
            .ok()
            .and_then(|g| g.as_ref().map(|h| h(run_key.clone())))
            .is_some();
        if hooked {
            info!(
                "Worker {} cancel hook invoked for {}",
                self.config.worker_id, run_key
            );
        } else {
            if self.attempts.stop(&run_key) {
                info!(
                    "Worker {} soft-cancelling invocation {}",
                    self.config.worker_id, run_key
                );
            } else {
                debug!(
                    "Worker {} CancelExecution for {} — no in-flight invocation",
                    self.config.worker_id, run_key
                );
            }
        }
        // A cancelled run never emits run.completed/run.failed from this
        // worker (the gateway authors run.cancelled), so drop its tracking
        // entries here.
        self.cleanup_run_tracking(invocation_id);
    }

    /// `cleanup_run_tracking` for an attempt that ended, unless the run has a
    /// newer one here: what is tracked by run is then that attempt's.
    fn cleanup_ended_attempt(&self, invocation_id: &str, lease_id: &str) {
        let run_id = invocation_id.split(':').next().unwrap_or(invocation_id);
        if !self.attempts.is_replaced(run_id, lease_id) {
            self.cleanup_run_tracking(invocation_id);
        }
    }

    /// Persist a checkpoint and await the Engine's durability acknowledgement.
    ///
    /// Compatible lifecycle records already waiting in this run may share an
    /// ordered AppendBatch. Each caller still waits for its own acknowledged
    /// records, including in pull mode. Flush and completion barriers retain
    /// their place in the same per-run ordering queue.
    ///
    /// # Arguments
    ///
    /// * `run_id` - The run ID this checkpoint belongs to
    /// * `event_type` - The event type (e.g., "approval.requested", "workflow.step.paused")
    /// * `event_data` - JSON-encoded event payload
    /// * `sequence_number` - Sequence number for ordering within execution
    /// * `metadata` - Additional metadata
    /// * `source_timestamp_ns` - Nanosecond timestamp when event was created
    /// * `timeout_ms` - Timeout in milliseconds for the RPC call
    ///
    /// # Returns
    ///
    /// Ok(()) if the checkpoint was persisted, or an error if the RPC failed.
    pub async fn emit_checkpoint_sync(
        &self,
        run_id: String,
        event_type: String,
        event_data: Vec<u8>,
        sequence_number: i64,
        metadata: HashMap<String, String>,
        source_timestamp_ns: i64,
        timeout_ms: u64,
    ) -> Result<()> {
        if !JournalEventMessage::is_checkpoint_event_type(&event_type) {
            return self
                .emit_checkpoint_direct(
                    run_id,
                    event_type,
                    event_data,
                    sequence_number,
                    metadata,
                    source_timestamp_ns,
                    timeout_ms,
                )
                .await;
        }
        let authority_run_id = run_id.split(':').next().unwrap_or(&run_id);
        if self
            .attempts
            .is_revoked(authority_run_id, lease_in(&metadata))
        {
            return Err(SdkError::Internal(format!(
                "execution authority was revoked for run_id={authority_run_id}"
            )));
        }
        if event_type == "run.started" {
            self.mark_execution_started(&run_id);
        }
        if self
            .journal_queue
            .start_already_committed(&run_id, lease_in(&metadata), &event_type)
        {
            return Ok(());
        }
        let mut merged = self.metadata_for_request(metadata);
        let project_id = canonical_project_id_from_metadata(&merged).unwrap_or_default();
        merged = with_project_metadata(merged, &project_id);
        let mut compatibility = merged.clone();
        for key in ["cid", "pcid", "correlation_id", "parent_correlation_id"] {
            compatibility.remove(key);
        }
        let (cid, pcid) = take_correlation_ids(&mut merged);
        let project_id = merged
            .remove("project_id")
            .or_else(|| merged.remove("tenant_id"))
            .unwrap_or_default();
        let batchable = ["function.", "agent.", "tool_call.", "lm.", "sandbox."]
            .iter()
            .any(|prefix| event_type.starts_with(prefix));
        let record = build_worker_engine_record(
            project_id,
            run_id,
            event_type,
            event_data,
            source_timestamp_ns,
            String::new(),
            cid,
            pcid,
            merged,
        );
        self.journal_flush_locks
            .checkpoint(
                self,
                CheckpointWrite {
                    record,
                    timeout_ms,
                    sequence: sequence_number,
                    batch_size: self.journal_queue.batch_size(),
                    batchable,
                    compatibility,
                    queued_at: Instant::now(),
                },
            )
            .await
    }

    async fn persist_checkpoint_writes(&self, writes: &[&CheckpointWrite]) -> Result<()> {
        use futures::FutureExt;
        let result = std::panic::AssertUnwindSafe(self.persist_checkpoint_group(writes))
            .catch_unwind()
            .await
            .unwrap_or_else(|_| {
                Err(SdkError::Internal(
                    "checkpoint writer panicked; persistence outcome is unknown".into(),
                ))
            });
        if let Err(error) = &result {
            *self.engine_client.lock().await = None;
            if journal_append_error_is_retryable(error) || matches!(error, SdkError::Internal(_)) {
                let run_id = writes[0]
                    .record
                    .run_id
                    .split(':')
                    .next()
                    .unwrap_or(&writes[0].record.run_id);
                // Keep later writes behind an uncertain durable prefix. Return
                // the original error to waiters rather than cancelling them
                // through the language hook before they receive that error.
                if self
                    .attempts
                    .revoke(run_id, lease_in(&writes[0].record.metadata))
                {
                    // A revoked push response is suppressed, so normal response
                    // cleanup cannot stop renewal. Let the lease expire for
                    // recovery.
                    self.stop_execution_lease_renewal(run_id);
                }
            }
        }
        result
    }

    async fn persist_checkpoint_group(&self, writes: &[&CheckpointWrite]) -> Result<()> {
        let first = writes[0];
        let run_id = &first.record.run_id;
        let queue_wait_ms = first.queued_at.elapsed().as_secs_f64() * 1000.0;
        let authority_run_id = run_id.split(':').next().unwrap_or(run_id);
        if self
            .attempts
            .is_revoked(authority_run_id, lease_in(&first.record.metadata))
        {
            return Err(SdkError::Internal(format!(
                "execution authority was revoked for run_id={authority_run_id}"
            )));
        }
        let mut engine = self.ensure_engine_client().await?.ok_or_else(|| {
            SdkError::Internal("Engine client is required for acknowledged checkpoints".into())
        })?;
        let metadata = HashMap::from([("project_id".to_string(), first.record.project_id.clone())]);
        let prefix_started = Instant::now();
        self.flush_checkpoint_prefix(&mut engine, run_id, &first.record.event_type, &metadata)
            .await?;
        let prefix_flush_ms = prefix_started.elapsed().as_secs_f64() * 1000.0;
        let started = Instant::now();
        debug!(
            run_id,
            count = writes.len(),
            queue_wait_ms,
            prefix_flush_ms,
            "Persisting acknowledged checkpoint group"
        );
        let operation = if writes.len() == 1 {
            "Engine.Append"
        } else {
            "Engine.AppendBatch"
        };
        let result = await_checkpoint_ack(
            async {
                if writes.len() == 1 {
                    engine.append(first.record.clone()).await.map(|_| ())
                } else {
                    engine
                        .append_batch(writes.iter().map(|write| write.record.clone()).collect())
                        .await
                        .map(|_| ())
                }
            },
            first.timeout_ms,
            operation,
            run_id,
            &first.record.event_type,
            first.sequence,
        )
        .await
        .and_then(|result| result);
        for write in writes {
            crate::telemetry::record_checkpoint(
                &write.record.event_type,
                started.elapsed().as_secs_f64(),
                result.is_ok(),
                write
                    .record
                    .metadata
                    .get("experiment_id")
                    .map(String::as_str),
            );
        }
        if result.is_ok()
            && (first.record.event_type == "run.completed"
                || first.record.event_type == "run.failed")
        {
            self.cleanup_ended_attempt(run_id, lease_in(&first.record.metadata));
        }
        result
    }

    async fn flush_checkpoint_prefix(
        &self,
        engine: &mut EngineClient,
        run_id: &str,
        event_type: &str,
        metadata: &HashMap<String, String>,
    ) -> Result<()> {
        self.journal_flush_locks
            .live
            .settle(run_id, wait_for_live_events_before(event_type))
            .await;
        let pending = drain_current_run_events(&self.journal_queue, &self.attempts, &run_id);
        if !pending.is_empty() {
            let tenant_id = self
                .routing_value_for_metadata("project_id", &metadata)
                .unwrap_or_default();
            let transient: Vec<_> = pending
                .iter()
                .filter(|event| event.is_sse_only)
                .map(|event| EventStreamMessage {
                    run_id: event.run_id.clone(),
                    event_type: event.event_type.clone(),
                    data: event.data.clone(),
                    trace_id: event.correlation_id.clone(),
                    span_id: event.parent_correlation_id.clone(),
                    project_id: self
                        .routing_value_for_metadata("project_id", &event.metadata)
                        .unwrap_or_else(|| tenant_id.clone()),
                    source_timestamp_ns: event.source_timestamp_ns,
                    worker_id: self.config.worker_id.clone(),
                })
                .collect();
            let durable_records: Vec<_> = pending
                .iter()
                .filter(|event| !event.is_sse_only)
                .map(|e| {
                    build_worker_engine_record(
                        tenant_id.clone(),
                        e.run_id.clone(),
                        e.event_type.clone(),
                        e.data.clone(),
                        e.source_timestamp_ns,
                        String::new(),
                        e.correlation_id.clone(),
                        e.parent_correlation_id.clone(),
                        self.metadata_for_request(e.metadata.clone()),
                    )
                })
                .collect();
            if let Err(error) = engine.stream_events(transient).await {
                for event in pending.into_iter().rev() {
                    self.journal_queue.push_front(event).ok();
                }
                self.journal_queue.record_error();
                let mut guard = self.engine_client.lock().await;
                *guard = None;
                return Err(error);
            }
            if !durable_records.is_empty() {
                if let Err(error) = engine.append_batch(durable_records).await {
                    let durable_count = pending.iter().filter(|event| !event.is_sse_only).count();
                    if journal_append_error_is_retryable(&error) {
                        for event in pending.into_iter().rev().filter(|event| !event.is_sse_only) {
                            self.journal_queue.push_front(event).ok();
                        }
                    } else {
                        warn!(
                            "Engine permanently rejected {} queued durable events for run_id={}; dropping them: {}",
                            durable_count, run_id, error
                        );
                    }
                    self.journal_queue.record_error();
                    let mut guard = self.engine_client.lock().await;
                    *guard = None;
                    return Err(error);
                }
            }
            debug!(
                "Engine: flushed {} events before {} for run_id={}",
                pending.len(),
                event_type,
                run_id
            );
        }
        Ok(())
    }

    async fn emit_checkpoint_direct(
        &self,
        run_id: String,
        event_type: String,
        event_data: Vec<u8>,
        sequence_number: i64,
        metadata: HashMap<String, String>,
        source_timestamp_ns: i64,
        timeout_ms: u64,
    ) -> Result<()> {
        let authority_run_id = run_id.split(':').next().unwrap_or(&run_id);
        if self
            .attempts
            .is_revoked(authority_run_id, lease_in(&metadata))
        {
            return Err(SdkError::Internal(format!(
                "execution authority was revoked for run_id={authority_run_id}"
            )));
        }
        if event_type == "run.started" {
            self.mark_execution_started(&run_id);
        }
        let lease_id = lease_in(&metadata).to_string();
        let is_terminal = event_type == "run.completed" || event_type == "run.failed";
        let is_durable_checkpoint = JournalEventMessage::is_checkpoint_event_type(&event_type);
        // ── Engine path: when AGNT5_ENGINE_URL is set, route directly to engine ──
        if let Some(mut engine) = self.ensure_engine_client().await? {
            // Publish pending transient events through EventStream and persist
            // queued durable boundaries before appending this checkpoint.
            // Both calls are acknowledged while this run's flush barrier is held.
            if is_durable_checkpoint {
                self.flush_checkpoint_prefix(&mut engine, &run_id, &event_type, &metadata)
                    .await?;
            }

            let mut merged_metadata = self.metadata_for_request(metadata);
            let canonical_project_id =
                canonical_project_id_from_metadata(&merged_metadata).unwrap_or_default();
            merged_metadata = with_project_metadata(merged_metadata, &canonical_project_id);
            let (correlation_id, parent_event_id) = take_correlation_ids(&mut merged_metadata);
            let tenant_id = merged_metadata
                .remove("project_id")
                .or_else(|| merged_metadata.remove("tenant_id"))
                .unwrap_or_default();
            let experiment_id = merged_metadata.get("experiment_id").cloned();

            let record = build_worker_engine_record(
                tenant_id,
                run_id.clone(),
                event_type.clone(),
                event_data,
                source_timestamp_ns,
                String::new(), // step_key — checkpoints don't set this directly
                correlation_id,
                parent_event_id,
                merged_metadata,
            );

            let start = Instant::now();
            let result = match await_checkpoint_ack(
                engine.append(record),
                timeout_ms,
                "Engine.Append",
                &run_id,
                &event_type,
                sequence_number,
            )
            .await
            {
                Ok(Ok((_offset, _ts))) => {
                    debug!(
                        "Engine checkpoint persisted: run_id={} event_type={} seq={}",
                        run_id, event_type, sequence_number
                    );
                    Ok(())
                }
                Ok(Err(e)) => {
                    warn!(
                        "Engine Append failed: run_id={} event_type={} seq={} error={}",
                        run_id, event_type, sequence_number, e
                    );
                    // Reconnect next time, unless the runtime answered: a
                    // rejection says nothing about the connection.
                    if !matches!(e, SdkError::Rejected { .. }) {
                        let mut guard = self.engine_client.lock().await;
                        *guard = None;
                    }
                    Err(e)
                }
                Err(error) => {
                    warn!("{error}");
                    Err(error)
                }
            };

            let duration_secs = start.elapsed().as_secs_f64();
            crate::telemetry::record_checkpoint(
                &event_type,
                duration_secs,
                result.is_ok(),
                experiment_id.as_deref(),
            );

            if is_terminal && result.is_ok() {
                self.cleanup_ended_attempt(&run_id, &lease_id);
            }

            return result;
        }

        // ── Legacy EE path (AGNT5_ENGINE_URL not set) ──

        // Before sending a durable checkpoint, flush any pending SSE-only
        // events (logs, deltas) for this run.
        // Route through EventStream (EE) which is the single SSE publisher.
        // Falls back to dispatch stream (WC) only if EventStream is unavailable.
        if is_durable_checkpoint {
            let pending = drain_current_run_events(&self.journal_queue, &self.attempts, &run_id);
            if !pending.is_empty() {
                let es_tx = self.event_stream_tx.lock().ok().and_then(|g| g.clone());
                let dispatch = self.dispatch_tx.lock().ok().and_then(|g| g.clone());

                for event in &pending {
                    // Prefer EventStream (EE) — the single SSE publisher
                    if let Some(ref es) = es_tx {
                        let es_msg = EventStreamMessage {
                            run_id: event.run_id.clone(),
                            event_type: event.event_type.clone(),
                            data: event.data.clone(),
                            trace_id: String::new(),
                            span_id: String::new(),
                            project_id: self
                                .routing_value_for_metadata("project_id", &event.metadata)
                                .unwrap_or_default(),
                            source_timestamp_ns: event.source_timestamp_ns,
                            worker_id: self.config.worker_id.clone(),
                        };
                        if let Err(e) = es.send_async(es_msg).await {
                            warn!(
                                "Failed to flush pre-checkpoint event via EventStream: type={} run_id={} error={}",
                                event.event_type, event.run_id, e
                            );
                        }
                    } else if let Some(ref dtx) = dispatch {
                        // Fallback: dispatch stream (WC) — only works for streamed invocations
                        let mut meta = event.metadata.clone();
                        if !event.correlation_id.is_empty() {
                            meta.insert("cid".to_string(), event.correlation_id.clone());
                        }
                        if !event.parent_correlation_id.is_empty() {
                            meta.insert("pcid".to_string(), event.parent_correlation_id.clone());
                        }

                        // look up stashed lease_id for this invocation so
                        // SSE passthrough events carry the fence token. Intermediate
                        // events don't drain the entry — terminal ack still needs it.
                        let stashed_lease_id = if let Ok(map) = self.pending_lease_ids.lock() {
                            map.get(&event.run_id).cloned().unwrap_or_default()
                        } else {
                            String::new()
                        };
                        let response = DispatchComponentResponse {
                            invocation_id: event.run_id.clone(),
                            success: true,
                            result: Some(
                                crate::pb::dispatch_component_response::Result::OutputData(
                                    event.data.clone(),
                                ),
                            ),
                            error_message: String::new(),
                            metadata: meta,
                            event_type: event.event_type.clone(),
                            content_index: event.content_index,
                            sequence: event.sequence,
                            attempt: 0,
                            source_timestamp_ns: event.source_timestamp_ns,
                            lease_id: stashed_lease_id,
                        };

                        let service_message = ServiceMessage {
                            worker_id: self.config.worker_id.clone(),
                            metadata: std::collections::HashMap::new(),
                            message_type: Some(
                                crate::pb::service_message::MessageType::FunctionResponse(response),
                            ),
                        };

                        if let Err(e) = dtx.send_async(service_message).await {
                            warn!(
                                "Failed to flush pre-checkpoint event via dispatch: type={} run_id={} error={}",
                                event.event_type, event.run_id, e
                            );
                        }
                    }
                }
                debug!(
                    "Flushed {} SSE-only events before {}: run_id={}",
                    pending.len(),
                    event_type,
                    run_id
                );
            }
        }

        // Merge service metadata (tenant_id, deployment_id) with passed metadata
        let mut merged_metadata = self.metadata_for_request(metadata);
        let canonical_project_id =
            canonical_project_id_from_metadata(&merged_metadata).unwrap_or_default();
        merged_metadata = with_project_metadata(merged_metadata, &canonical_project_id);

        // Extract correlation/parent IDs from metadata
        let (correlation_id, parent_event_id) = take_correlation_ids(&mut merged_metadata);

        // Extract experiment_id before metadata is moved into the request
        let experiment_id = merged_metadata.get("experiment_id").cloned();

        let request = WriteCheckpointRequest {
            run_id: run_id.clone(),
            checkpoint_type: event_type.clone(),
            checkpoint_data: event_data,
            sequence_number,
            trace_id: String::new(),
            project_id: canonical_project_id,
            source_timestamp_ns,
            correlation_id,
            parent_event_id,
            metadata: merged_metadata,
        };

        // Get EE client and call WriteCheckpoint with timeout
        let mut ee_client = self.ensure_ee_client().await?;

        let start = Instant::now();
        let result = match await_checkpoint_ack(
            ee_client.write_checkpoint(request),
            timeout_ms,
            "ExecutionEngine.WriteCheckpoint",
            &run_id,
            &event_type,
            sequence_number,
        )
        .await
        {
            Ok(Ok(response)) => {
                let resp = response.into_inner();
                if resp.success {
                    debug!(
                        "Checkpoint persisted: run_id={} event_type={} seq={} journal_seq={}",
                        run_id, event_type, sequence_number, resp.sequence_number
                    );
                    Ok(())
                } else {
                    warn!(
                        "Checkpoint rejected: run_id={} event_type={} seq={} error={}",
                        run_id, event_type, sequence_number, resp.error_message
                    );
                    Err(crate::error::SdkError::Internal(format!(
                        "Checkpoint rejected: {}",
                        resp.error_message
                    )))
                }
            }
            Ok(Err(e)) => {
                warn!(
                    "WriteCheckpoint RPC failed: run_id={} event_type={} seq={} error={}",
                    run_id, event_type, sequence_number, e
                );
                // Clear cached client on RPC failure so next call reconnects
                {
                    let mut guard = self.ee_client.lock().await;
                    *guard = None;
                }
                Err(crate::error::SdkError::Connection {
                    message: format!("WriteCheckpoint failed: {}", e),
                    code: crate::error::ErrorCode::ConnectionFailed,
                    source: None,
                })
            }
            Err(error) => {
                warn!("{error}");
                Err(error)
            }
        };

        // Record OTEL metrics for checkpoint round-trip
        let duration_secs = start.elapsed().as_secs_f64();
        crate::telemetry::record_checkpoint(
            &event_type,
            duration_secs,
            result.is_ok(),
            experiment_id.as_deref(),
        );

        if is_terminal && result.is_ok() {
            self.cleanup_ended_attempt(&run_id, &lease_id);
        }

        result
    }

    /// Emit a checkpoint event and block until the platform acknowledges it (TRULY SYNCHRONOUS)
    ///
    /// This is the sync version that can be called from non-async Python code.
    /// It creates a temporary tokio runtime to execute the async WriteCheckpoint RPC.
    ///
    /// # Arguments
    ///
    /// * `run_id` - The run/invocation ID this checkpoint belongs to
    /// * `event_type` - The checkpoint event type (e.g., "approval.requested", "workflow.paused")
    /// * `event_data` - The event payload as bytes
    /// * `sequence_number` - Sequence number for ordering
    /// * `metadata` - Additional metadata for the event
    /// * `source_timestamp_ns` - Nanosecond timestamp when event was created
    /// * `timeout_ms` - Timeout in milliseconds for the RPC call
    ///
    /// # Returns
    ///
    /// Ok(()) if the checkpoint was persisted, or an error if the RPC failed.
    pub fn emit_checkpoint_sync_blocking(
        &self,
        run_id: String,
        event_type: String,
        event_data: Vec<u8>,
        sequence_number: i64,
        metadata: HashMap<String, String>,
        source_timestamp_ns: i64,
        timeout_ms: u64,
    ) -> Result<()> {
        let worker = self.clone();

        // Detect whether we're on a tokio thread or not.
        // Python threads (via PyO3 allow_threads) are NOT tokio threads,
        // so Handle::current() would panic. Use the stored handle instead.
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            // On a tokio thread — use block_in_place to yield the thread back to tokio
            tokio::task::block_in_place(move || {
                handle.block_on(async move {
                    worker
                        .emit_checkpoint_sync(
                            run_id,
                            event_type,
                            event_data,
                            sequence_number,
                            metadata,
                            source_timestamp_ns,
                            timeout_ms,
                        )
                        .await
                })
            })
        } else {
            // Not on a tokio thread (e.g., Python asyncio event loop via PyO3)
            // Use the stored handle captured in run()
            let handle = {
                let guard = self.tokio_handle.lock().map_err(|e| {
                    crate::error::SdkError::Internal(format!("Failed to lock tokio_handle: {}", e))
                })?;
                guard
                    .clone()
                    .ok_or_else(|| crate::error::SdkError::Connection {
                        message: "Worker not running, cannot emit checkpoint".to_string(),
                        code: crate::error::ErrorCode::ConnectionFailed,
                        source: None,
                    })?
            };

            handle.block_on(async move {
                worker
                    .emit_checkpoint_sync(
                        run_id,
                        event_type,
                        event_data,
                        sequence_number,
                        metadata,
                        source_timestamp_ns,
                        timeout_ms,
                    )
                    .await
            })
        }
    }

    /// Emit a batch of events in a single AppendBatch RPC.
    ///
    /// Used for non-terminal events (e.g., run.started + function.started) that
    /// can be batched to reduce gRPC overhead. Each event tuple contains:
    /// (run_id, event_type, data, sequence, metadata, timestamp_ns)
    pub async fn emit_checkpoint_batch(
        &self,
        mut events: Vec<(String, String, Vec<u8>, i64, HashMap<String, String>, i64)>,
    ) -> Result<()> {
        if events.is_empty() {
            return Ok(());
        }

        for (run_id, event_type, ..) in &events {
            if event_type == "run.started" {
                self.mark_execution_started(run_id);
            }
        }
        events.retain(|(run_id, event_type, _, _, metadata, _)| {
            !self
                .journal_queue
                .start_already_committed(run_id, lease_in(metadata), event_type)
        });
        if events.is_empty() {
            return Ok(());
        }

        let mut run_ids: Vec<_> = events.iter().map(|event| event.0.clone()).collect();
        run_ids.sort_unstable();
        run_ids.dedup();
        let _journal_flush_guards = self
            .journal_flush_locks
            .lock_runs(run_ids.iter().cloned())
            .await;

        for (run_id, _, _, _, metadata, _) in &events {
            let authority_run_id = run_id.split(':').next().unwrap_or(run_id);
            if self
                .attempts
                .is_revoked(authority_run_id, lease_in(metadata))
            {
                return Err(SdkError::Internal(format!(
                    "execution authority was revoked for run_id={authority_run_id}"
                )));
            }
        }
        if let Some(mut engine) = self.ensure_engine_client().await? {
            // Together, so many runs wait no longer than one.
            futures::future::join_all(run_ids.iter().map(|run_id| {
                self.journal_flush_locks
                    .live
                    .settle(run_id, LIVE_EVENTS_MAY_HOLD_A_STEP_FOR)
            }))
            .await;
            let worker_metadata = self.effective_metadata();
            // The batch is an ordering boundary just like a single acknowledged
            // checkpoint. Flush anything already queued for these runs before
            // appending the batch so an earlier stream frame cannot be overtaken.
            for run_id in &run_ids {
                let pending = drain_current_run_events(&self.journal_queue, &self.attempts, run_id);
                if pending.is_empty() {
                    continue;
                }

                let tenant_id = pending
                    .iter()
                    .find_map(|event| {
                        self.routing_value_for_metadata("project_id", &event.metadata)
                    })
                    .or_else(|| canonical_project_id_from_metadata(&worker_metadata))
                    .unwrap_or_default();
                let transient: Vec<_> = pending
                    .iter()
                    .filter(|event| event.is_sse_only)
                    .map(|event| EventStreamMessage {
                        run_id: event.run_id.clone(),
                        event_type: event.event_type.clone(),
                        data: event.data.clone(),
                        trace_id: event.correlation_id.clone(),
                        span_id: event.parent_correlation_id.clone(),
                        project_id: self
                            .routing_value_for_metadata("project_id", &event.metadata)
                            .unwrap_or_else(|| tenant_id.clone()),
                        source_timestamp_ns: event.source_timestamp_ns,
                        worker_id: self.config.worker_id.clone(),
                    })
                    .collect();
                let durable_records: Vec<_> = pending
                    .iter()
                    .filter(|event| !event.is_sse_only)
                    .map(|event| {
                        build_worker_engine_record(
                            tenant_id.clone(),
                            event.run_id.clone(),
                            event.event_type.clone(),
                            event.data.clone(),
                            event.source_timestamp_ns,
                            String::new(),
                            event.correlation_id.clone(),
                            event.parent_correlation_id.clone(),
                            self.metadata_for_request(event.metadata.clone()),
                        )
                    })
                    .collect();

                if let Err(error) = engine.stream_events(transient).await {
                    for event in pending.into_iter().rev() {
                        self.journal_queue.push_front(event).ok();
                    }
                    self.journal_queue.record_error();
                    let mut guard = self.engine_client.lock().await;
                    *guard = None;
                    return Err(error);
                }
                if !durable_records.is_empty() {
                    if let Err(error) = engine.append_batch(durable_records).await {
                        let durable_count =
                            pending.iter().filter(|event| !event.is_sse_only).count();
                        if journal_append_error_is_retryable(&error) {
                            for event in
                                pending.into_iter().rev().filter(|event| !event.is_sse_only)
                            {
                                self.journal_queue.push_front(event).ok();
                            }
                        } else {
                            warn!(
                                "Engine permanently rejected {} queued durable events; dropping them: {}",
                                durable_count, error
                            );
                        }
                        self.journal_queue.record_error();
                        let mut guard = self.engine_client.lock().await;
                        *guard = None;
                        return Err(error);
                    }
                }
            }

            let originals: Vec<_> = events
                .into_iter()
                .map(|(run_id, event_type, data, sequence, metadata, ts)| {
                    let mut merged = self.metadata_for_request(metadata);
                    let (cid, pcid) = take_correlation_ids(&mut merged);
                    JournalEventMessage {
                        run_id,
                        event_type,
                        data,
                        correlation_id: cid,
                        parent_correlation_id: pcid,
                        tenant_id: None,
                        source_timestamp_ns: ts,
                        metadata: merged,
                        queued_at: Instant::now(),
                        is_streaming: false,
                        is_sse_only: false,
                        content_index: 0,
                        sequence,
                    }
                })
                .collect();

            let records: Vec<_> = originals
                .iter()
                .map(|event| {
                    let canonical_project_id =
                        canonical_project_id_from_metadata(&event.metadata).unwrap_or_default();
                    let mut metadata =
                        with_project_metadata(event.metadata.clone(), &canonical_project_id);
                    let tenant_id = metadata
                        .remove("project_id")
                        .or_else(|| metadata.remove("tenant_id"))
                        .unwrap_or_default();

                    build_worker_engine_record(
                        tenant_id,
                        event.run_id.clone(),
                        event.event_type.clone(),
                        event.data.clone(),
                        event.source_timestamp_ns,
                        String::new(),
                        event.correlation_id.clone(),
                        event.parent_correlation_id.clone(),
                        metadata,
                    )
                })
                .collect();

            let count = originals.len();
            match append_records_by_run(&mut engine, &records).await {
                Ok(_) => {
                    debug!("Engine batch checkpoint: {} events persisted", count);
                }
                Err((e, committed, _written)) => {
                    let retryable = journal_append_error_is_retryable(&e);
                    if retryable {
                        warn!(
                            "Engine batch checkpoint transiently failed for {} non-terminal events; queued for retry: {}",
                            count, e
                        );
                    } else {
                        warn!(
                            "Engine permanently rejected a checkpoint batch of {} non-terminal events; dropping uncommitted records: {}",
                            count, e
                        );
                    }
                    {
                        let mut guard = self.engine_client.lock().await;
                        *guard = None;
                    }
                    for event in retryable_uncommitted_records_in_reverse(originals, &committed, &e)
                    {
                        self.journal_queue.push_front(event).ok();
                    }
                    self.journal_queue.record_error();
                    return Err(e);
                }
            }
            return Ok(());
        }

        // Legacy EE path doesn't support batch — fall back to individual emits
        warn!("emit_checkpoint_batch requires AGNT5_ENGINE_URL, events will be dropped");
        Ok(())
    }

    /// Queue a streaming delta for real-time delivery to clients (legacy API)
    ///
    /// This method wraps the unified queue_event for backward compatibility.
    /// Use queue_event directly for new code.
    pub fn queue_delta(
        &self,
        invocation_id: String,
        event_type: String,
        output_data: Vec<u8>,
        content_index: i32,
        sequence: i64,
        metadata: HashMap<String, String>,
        source_timestamp_ns: i64,
        correlation_id: String,
        parent_correlation_id: String,
    ) -> Result<()> {
        let is_sse_only = JournalEventMessage::is_sse_only_event_type(&event_type);
        let tenant_id = canonical_project_id_from_metadata(&metadata);

        let event = JournalEventMessage {
            run_id: invocation_id,
            event_type,
            data: output_data,
            content_index,
            sequence,
            metadata,
            source_timestamp_ns,
            correlation_id,
            parent_correlation_id,
            tenant_id,
            is_sse_only,
            queued_at: std::time::Instant::now(),
            ..Default::default()
        };

        self.queue_event(event)
    }

    /// Run the worker with a message handler
    ///
    /// The handler is now `Fn + Clone` instead of `FnMut` to enable concurrent execution.
    /// Multiple worker tasks can invoke the handler in parallel.
    /// Register a cooperative cancel hook (see the `cancel_hook` field).
    /// Called by language bindings before `run()`. The hook receives the
    /// run_id of the invocation to cancel and should cancel the language-level
    /// task/promise for it.
    pub fn set_cancel_hook<F>(&self, hook: F)
    where
        F: Fn(String) + Send + Sync + 'static,
    {
        if let Ok(mut guard) = self.cancel_hook.lock() {
            *guard = Some(Box::new(hook));
        }
    }

    pub async fn run<F, Fut>(&self, message_handler: F) -> Result<()>
    where
        F: Fn(RuntimeMessage, flume::Sender<ServiceMessage>) -> Fut + Send + Clone + 'static,
        Fut: std::future::Future<Output = Result<Option<ServiceMessage>>> + Send + 'static,
    {
        require_engine_endpoint(&self.config)?;
        info!("Starting worker {}", self.config.worker_id);

        // Capture the tokio runtime handle for emit_checkpoint_sync_blocking.
        // Python threads (via PyO3) are not tokio threads, so they need a stored handle.
        {
            if let Ok(mut guard) = self.tokio_handle.lock() {
                *guard = Some(tokio::runtime::Handle::current());
            }
        }

        // Initialize telemetry automatically in async context
        if let Err(e) = crate::telemetry::init_telemetry(
            &self.config.service_name,
            &self.config.service_version,
        ) {
            warn!("Failed to initialize telemetry: {}", e);
        }

        // Create shutdown broadcast channel for immediate response
        let (shutdown_tx, _) = tokio::sync::broadcast::channel::<()>(1);
        let mut shutdown_rx = shutdown_tx.subscribe();
        let shutdown_tx = Arc::new(shutdown_tx);

        // Spawn signal handler that broadcasts immediate notification
        let shutdown_tx_clone = shutdown_tx.clone();
        tokio::spawn(async move {
            if let Err(error) = wait_for_worker_shutdown_signal().await {
                warn!("Worker shutdown signal listener failed: {}", error);
                return;
            }
            info!("Received worker shutdown signal");
            let _ = shutdown_tx_clone.send(()); // Broadcast to all receivers
        });

        // Retry configuration with jitter to prevent thundering herd
        let max_retries = self.config.max_retries;
        let infinite_retry = max_retries == 0;
        let base_delay = std::time::Duration::from_secs(1);
        let mut retry_count: u32 = 0;

        // Track disconnect time for reconnection duration metrics
        let mut disconnect_instant: Option<Instant> = None;

        loop {
            // Check for shutdown signal (non-blocking)
            if let Ok(()) = shutdown_rx.try_recv() {
                info!(
                    "Worker {} shutting down due to signal",
                    self.config.worker_id
                );
                return Ok(());
            }

            // Exponential backoff with jitter
            if retry_count > 0 {
                let exp_delay = base_delay * 2_u32.pow((retry_count - 1).min(5));
                // Add jitter (±25% of delay)
                let jitter = rand::random::<f64>() * 0.5 - 0.25;
                let jitter_ms = (exp_delay.as_millis() as f64 * jitter) as u64;
                let delay = exp_delay + std::time::Duration::from_millis(jitter_ms);
                let delay_secs = delay.as_secs_f64();

                // User-friendly reconnection messages (printed directly, not via tracing,
                // since these are user-facing status and should always be visible).
                //
                // Suppress the first two retries — most transient failures (notably
                // registration redirects per dev/bugs/coordinator-redirect-leaks-pod-dns.md,
                // brief network blips) recover within one retry. Surfacing them as
                // "[WARN] Connection lost" alarms users on every cold start.
                // Below the threshold, log at debug only.
                const QUIET_RETRY_THRESHOLD: u32 = 3;
                if retry_count >= QUIET_RETRY_THRESHOLD {
                    if infinite_retry {
                        eprintln!(
                            "[WARN] Reconnecting in {:.1}s... (attempt {})",
                            delay_secs, retry_count
                        );
                    } else {
                        eprintln!(
                            "[WARN] Reconnecting in {:.1}s... (attempt {}/{})",
                            delay_secs, retry_count, max_retries
                        );
                    }
                } else {
                    debug!(
                        retry = retry_count,
                        delay_secs, "Reconnecting silently before user-visible warning"
                    );
                }

                // Use select to allow shutdown during delay
                tokio::select! {
                    _ = tokio::time::sleep(delay) => {},
                    _ = shutdown_rx.recv() => {
                        info!("Worker {} shutting down during reconnect delay", self.config.worker_id);
                        return Ok(());
                    }
                }
            }

            // Try to connect and run
            self.set_connection_state(ConnectionState::Connecting);
            crate::telemetry::update_connection_state(1); // 1 = connecting
            if disconnect_instant.is_none() && retry_count > 0 {
                disconnect_instant = Some(Instant::now());
            }
            let was_reconnecting = retry_count > 0;

            // Create a new receiver for this connection attempt
            let shutdown_rx_inner = shutdown_tx.subscribe();

            match self
                .try_connect_and_run(
                    message_handler.clone(),
                    shutdown_rx_inner,
                    was_reconnecting,
                    disconnect_instant,
                )
                .await
            {
                Ok(()) => {
                    self.set_connection_state(ConnectionState::Disconnected);
                    crate::telemetry::update_connection_state(0); // 0 = disconnected
                    return Ok(());
                }
                Err(e) => {
                    // Check if we had a working session (Connected) that dropped,
                    // vs. failing to connect in the first place.
                    let was_connected =
                        matches!(self.connection_state(), ConnectionState::Connected);

                    // Record failed reconnection attempt (only for actual connect failures,
                    // not for an active session that dropped)
                    if retry_count > 0 && !was_connected {
                        crate::telemetry::record_reconnection_attempt(false);
                    }

                    // Store error for state tracking (used internally)
                    let error_msg =
                        format!("Connection failed (attempt {}): {}", retry_count + 1, e);
                    // Surface the very first connect failure to the user so
                    // misconfigurations (wrong URL, missing API key, DNS
                    // failure) are immediately visible. Subsequent retries
                    // stay quiet under QUIET_RETRY_THRESHOLD to avoid
                    // alarming on transient blips during cold starts.
                    if retry_count == 0 && !was_connected {
                        eprintln!("[ERROR] Connection failed: {}", e);
                    }
                    debug!("{}", error_msg);
                    self.set_connection_state(ConnectionState::Error(error_msg));
                    crate::telemetry::update_connection_state(0); // 0 = disconnected

                    if was_connected {
                        // Had a working session that dropped — reset retry count
                        // so backoff starts fresh for this new disconnect.
                        retry_count = 1;
                        // Capture disconnect instant for duration tracking
                        disconnect_instant = Some(Instant::now());
                    } else {
                        retry_count += 1;
                    }

                    // Check if we've exceeded max retries (skip check for infinite retry mode)
                    if !infinite_retry && retry_count >= max_retries {
                        // After max retries, exit instead of infinite loop
                        error!("Failed to connect after {} attempts, exiting", max_retries);
                        self.set_connection_state(ConnectionState::Error(format!(
                            "Failed to connect after {} attempts",
                            max_retries
                        )));
                        return Err(anyhow::anyhow!(
                            "Worker failed to connect to coordinator after {} attempts",
                            max_retries
                        )
                        .into());
                    }
                }
            }
        }
    }

    /// Internal method to connect and run until disconnection
    async fn try_connect_and_run<F, Fut>(
        &self,
        message_handler: F,
        mut shutdown_rx: tokio::sync::broadcast::Receiver<()>,
        is_reconnect: bool,
        disconnect_instant: Option<Instant>,
    ) -> Result<()>
    where
        F: Fn(RuntimeMessage, flume::Sender<ServiceMessage>) -> Fut + Send + Clone + 'static,
        Fut: std::future::Future<Output = Result<Option<ServiceMessage>>> + Send + 'static,
    {
        // The runtime accepts any worker on any serving coordinator —
        // there's no per-worker "owning" pod to route to anymore, so we
        // dial the configured endpoint on both first connect and
        // reconnect. The fenced routing projection inside the cluster
        // handles dispatch authority transparently.
        let coordinator_endpoint = self.config.resolved_coordinator_endpoint();
        // Surface the in-flight handshake so users don't stare at silence
        // during the (up to) 10s connect timeout. Pairs with the
        // "[INFO] Connected/Reconnected to coordinator" line below.
        if is_reconnect {
            eprintln!(
                "[INFO] Reconnecting to coordinator ({})...",
                coordinator_endpoint
            );
        } else {
            eprintln!(
                "[INFO] Connecting to coordinator ({})...",
                coordinator_endpoint
            );
        }
        let mut client = WorkerCoordinatorClient::connect(coordinator_endpoint.clone()).await?;
        self.retain_external_worker_authority(&client);

        // Create registration message with components
        // Merge user-provided metadata with auto-collected AGNT5_* env vars
        let mut metadata = self.effective_metadata();
        metadata.extend(collect_agnt5_env_vars());
        if let Some(artifact) = configured_activation_artifact_sha256(&metadata) {
            metadata.insert("activation_artifact_sha256".to_string(), artifact);
        }

        // Declare data-path mode. Unspecified workers use PULL;
        // `AGNT5_WORKER_MODE=pull` now means parked long-poll assignment
        // (`RegisterWorkerSession` + `PollJob`). The legacy batch `PollJobs`
        // loop is intentionally gone.
        let mode = connected_worker_mode(
            std::env::var("AGNT5_WORKER_MODE").ok().as_deref(),
            client.is_external_worker(),
        );
        let is_pull_mode = mode == WorkerMode::Pull;
        metadata.insert(
            "AGNT5_WORKER_MODE".to_string(),
            if is_pull_mode { "pull" } else { "push" }.to_string(),
        );
        let mode = mode as i32;
        // Stamp the connection-bound deployment into the coordinator's typed
        // registration field. Local workers retain their configured metadata;
        // external workers use the authenticated discovery authority.
        let deployment_id = metadata.get("deployment_id").cloned().unwrap_or_default();

        let (supported_protocol_capabilities, required_protocol_capabilities) =
            worker_protocol_capabilities_for_metadata(&metadata, &self.config)?;
        let dispatch_worker_metadata = metadata.clone();
        let dispatch_activation_definition_configs =
            activation_definition_configs(&self.components);
        let registration = self.service_registration(
            metadata,
            mode,
            deployment_id,
            supported_protocol_capabilities.clone(),
            required_protocol_capabilities.clone(),
        );
        // The same budget sizes the push pool and the pull slots' base.
        let max_concurrency = registration.max_concurrency;

        // Pull workers do not need the stateful dispatch stream for work
        // assignment. They register a worker session and pull work via unary
        // Engine RPCs below. Push workers keep the stream path.
        let (tx, rx, _runtime_msg_tx_hold) = if is_pull_mode {
            let (tx, _outgoing_rx) = flume::bounded::<ServiceMessage>(1000);
            let (runtime_msg_tx, runtime_msg_rx) = flume::bounded::<RuntimeMessage>(1000);
            (tx, runtime_msg_rx, Some(runtime_msg_tx))
        } else {
            let (tx, rx) = client
                .create_worker_stream_with_registration(self.config.worker_id.clone(), registration)
                .await?;
            self.step_state_recovery_notice().warn_if_needed(&client);
            (tx, rx, None)
        };

        if is_reconnect {
            if is_pull_mode {
                eprintln!(
                    "[INFO] Reconnected to coordinator ({}) for parked polling",
                    coordinator_endpoint
                );
            } else {
                eprintln!(
                    "[INFO] Reconnected to coordinator ({})",
                    coordinator_endpoint
                );
            }
        } else if is_pull_mode {
            eprintln!(
                "[INFO] Connected to coordinator ({}) for parked polling",
                coordinator_endpoint
            );
        } else {
            eprintln!("[INFO] Connected to coordinator ({})", coordinator_endpoint);
        }
        if is_pull_mode {
            debug!(
                "Worker {} connected for parked polling",
                self.config.worker_id
            );
        } else {
            debug!("Worker {} registered successfully", self.config.worker_id);
        }
        self.set_connection_state(ConnectionState::Connected);
        crate::telemetry::update_connection_state(2); // 2 = connected

        // Write health marker file so K8s readiness probe passes
        self.write_health_marker();

        // Record reconnection metrics on successful reconnect
        if is_reconnect {
            crate::telemetry::record_reconnection_attempt(true);
            if let Some(disc_instant) = disconnect_instant {
                crate::telemetry::record_reconnection_duration(
                    disc_instant.elapsed().as_secs_f64(),
                );
            }
        }

        // Open EventStream on EE for ephemeral events (SSE-only: tokens, progress, logs).
        // EE is the single SSE publisher — WC no longer publishes to Centrifuge.
        let event_stream_tx = if is_pull_mode && crate::client::remote_worker_bootstrap_enabled() {
            None
        } else {
            match self.ensure_ee_client().await {
                Ok(mut ee_client) => {
                    match crate::client::create_ee_event_stream(
                        &mut ee_client,
                        self.config.worker_id.clone(),
                    )
                    .await
                    {
                        Ok(es_tx) => {
                            debug!("EE EventStream opened for SSE-only events");
                            Some(es_tx)
                        }
                        Err(e) => {
                            warn!(
                            "Failed to open EE EventStream, SSE-only events will use dispatch stream: {}",
                            e
                        );
                            None
                        }
                    }
                }
                Err(e) => {
                    warn!(
                    "Failed to get EE client for EventStream, SSE-only events will use dispatch stream: {}",
                    e
                );
                    None
                }
            }
        };

        // Store senders so emit_checkpoint_sync can flush pending events
        if let Ok(mut guard) = self.event_stream_tx.lock() {
            *guard = event_stream_tx.clone();
        }
        if let Ok(mut guard) = self.dispatch_tx.lock() {
            *guard = Some(tx.clone());
        }

        // Live in-flight counter (handler invocations the worker pool is
        // currently executing), shared between the pool tasks and the
        // heartbeat task. The coordinator reconciles its per-worker routing
        // load against this authoritative value (see `HealthCheck.in_flight`)
        // so a missed dispatch-completion decrement on its side cannot wedge
        // routing for an idle worker.
        let in_flight = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));

        // Start heartbeat task for stream-backed modes. Pull workers
        // heartbeat by keeping PollJob requests open and renewing active
        // leases; there is no dispatch stream to send HealthCheck on.
        let heartbeat_task = if is_pull_mode {
            None
        } else {
            Some(self.spawn_heartbeat_task(tx.clone(), in_flight.clone()))
        };

        // Start unified journal event flush task (replaces checkpoint, delta, span, log flush tasks)
        let journal_flush_task = self.spawn_journal_flush_task(tx.clone(), event_stream_tx.clone());

        // Reuse the concurrency budget computed for the registration
        // message above so the local pool size and the value reported
        // to the coordinator stay in lock-step. `usize` cast for the
        // pool channel + spawn loop below.
        let max_concurrency = max_concurrency as usize;

        debug!(
            "Worker {} starting with concurrency limit: {}",
            self.config.worker_id, max_concurrency
        );

        // Create task pool channels
        // Task dispatch channel (bounded for backpressure)
        let (task_tx, task_rx) = flume::bounded::<RuntimeMessage>(max_concurrency * 2);
        // Response collection channel (unbounded - responses must flow)
        let (response_tx, response_rx) = flume::unbounded::<ServiceMessage>();

        // Spawn worker pool
        let mut worker_handles = Vec::new();
        for worker_id in 0..max_concurrency {
            let task_rx = task_rx.clone();
            let response_tx = response_tx.clone();
            let handler = message_handler.clone();
            let worker_name = format!("{}-{}", self.config.worker_id, worker_id);
            let in_flight = in_flight.clone();
            let worker = self.clone();

            let handle = tokio::spawn(async move {
                while let Ok(runtime_message) = task_rx.recv_async().await {
                    execute_runtime_message(
                        &worker,
                        &worker_name,
                        runtime_message,
                        response_tx.clone(),
                        handler.clone(),
                        in_flight.clone(),
                    )
                    .await;
                }
            });

            worker_handles.push(handle);
        }

        // Pull workers own the parked long-poll task; PUSH workers never
        // spawn it. The legacy batch PollJobs path has been removed.
        // A broadcast can arrive during connection/event-stream setup. Seed a
        // persistent pull stop state before spawning, rather than resubscribing
        // after that notification and accidentally opening fresh polls.
        let mut graceful_shutdown = matches!(
            shutdown_rx.try_recv(),
            Ok(()) | Err(tokio::sync::broadcast::error::TryRecvError::Lagged(_))
        );
        let (poll_shutdown_tx, poll_shutdown) = tokio::sync::watch::channel(graceful_shutdown);
        let poll_task = if is_pull_mode {
            Some(self.spawn_parked_poll_task(
                response_tx.clone(),
                message_handler.clone(),
                poll_shutdown,
                max_concurrency,
                in_flight.clone(),
                supported_protocol_capabilities.clone(),
                required_protocol_capabilities.clone(),
            ))
        } else {
            None
        };

        // Only an explicit local shutdown requests a pull drain. A superseded
        // identity or ambiguous connection loss must not be mistaken for one.
        // Main dispatch loop
        let dispatch_result = loop {
            if graceful_shutdown {
                break Ok(());
            }
            tokio::select! {
                _ = client.wait_for_identity_rotation() => {
                    revoke_active_pull_slots(
                        &self.slot_phases,
                        &self.attempts,
                        &self.cancel_hook,
                    );
                    break Err(SdkError::Connection {
                        message: "worker certificate rotated; reconnecting with replacement identity".to_string(),
                        code: crate::error::ErrorCode::ConnectionFailed,
                        source: None,
                    });
                }
                // Dispatch incoming messages to worker pool
                result = rx.recv_async() => {
                    match result {
                        Ok(mut runtime_message) => {
                            // Legacy CheckpointAck messages from older WC — ignore silently.
                            // Checkpoints now use WriteCheckpoint unary RPC to EE directly.
                            if runtime_message.message_type == RuntimeMessageType::CheckpointAck as i32 {
                                debug!("Ignoring legacy CheckpointAck on dispatch stream");
                                continue;
                            }

                            // WORKER_REPLACED: another connection registered with our
                            // worker_id. Shut down permanently — do NOT reconnect.
                            if runtime_message.message_type == RuntimeMessageType::WorkerReplaced as i32 {
                                warn!(
                                    "Worker {} received WORKER_REPLACED — another instance took over. Shutting down.",
                                    self.config.worker_id
                                );
                                eprintln!(
                                    "[WARN] Another worker instance connected with the same worker ID. This worker is shutting down."
                                );
                                break Ok(());
                            }

                            // COORDINATOR_DRAINING: this coordinator is leaving
                            // service. Stop accepting new dispatches on this
                            // stream, drain already-started work below, then
                            // reconnect through the configured endpoint.
                            if runtime_message.message_type == RuntimeMessageType::CoordinatorDraining as i32 {
                                warn!(
                                    "Worker {} received COORDINATOR_DRAINING — draining local work before reconnect.",
                                    self.config.worker_id
                                );
                                eprintln!(
                                    "[INFO] Coordinator is draining. Worker will reconnect after in-flight work completes."
                                );
                                break Err(crate::error::SdkError::Connection {
                                    message: "coordinator draining".to_string(),
                                    code: crate::error::ErrorCode::ConnectionFailed,
                                    source: None,
                                });
                            }

                            if client.negotiated_protocol_capability(
                                crate::client::DURABLE_ACTIVATION_V1_CAPABILITY,
                            ) {
                                if let Err(error) = stamp_activation_dispatch_metadata(
                                    &mut runtime_message,
                                    &self.config.worker_id,
                                    &self.config.worker_id,
                                    &self.config.service_version,
                                    &dispatch_worker_metadata,
                                    &dispatch_activation_definition_configs,
                                ) {
                                    break Err(error);
                                }
                            }
                            // A pushed dispatch has no assignment, so no mark:
                            // its steps use the classic calls.
                            stamp_session_capabilities(
                                &mut runtime_message,
                                |capability| client.negotiated_protocol_capability(capability),
                                false,
                                session_durable_steps_refusal(&client, &dispatch_worker_metadata),
                            );

                            stamp_execution_authority_metadata(
                                &mut runtime_message,
                                &self.config.worker_id,
                                &self.config.worker_id,
                                "push",
                            );

                            // CancelExecution: fire the soft-cancel channel for
                            // the invocation if it's running locally. Handled
                            // here (not in the pool) so it can't queue behind
                            // the very invocation it's cancelling.
                            if runtime_message.message_type == RuntimeMessageType::CancelExecution as i32 {
                                if let Some(crate::pb::runtime_message::MessageData::CancelExecution(ref req)) =
                                    runtime_message.message_data
                                {
                                    self.cancel_execution(&req.invocation_id);
                                }
                                continue;
                            }

                            // Track is_streaming per run for ephemeral event gating
                            if let Some(ref msg_data) = runtime_message.message_data {
                                if let crate::pb::runtime_message::MessageData::DispatchComponent(ref req) = msg_data {
                                    self.start_push_lease_renewal(client.clone(), req);
                                    if req.is_streaming {
                                        let run_id = req
                                            .invocation_id
                                            .split_once(':')
                                            .map_or(req.invocation_id.as_str(), |(run_id, _)| run_id)
                                            .to_string();
                                        if let Ok(mut map) = self.streaming_runs.lock() {
                                            map.insert(run_id, true);
                                        }
                                    }
                                    // stash lease_id keyed by invocation_id so we
                                    // can echo it on the outbound response. This keeps
                                    // language bindings unaware of the fence token.
                                    if !req.lease_id.is_empty() {
                                        if let Ok(mut map) = self.pending_lease_ids.lock() {
                                            map.insert(req.invocation_id.clone(), req.lease_id.clone());
                                        }
                                    }
                                }
                            }

                            // Fast path: handle built-in scorers directly in Rust
                            if let Some(ref msg_data) = runtime_message.message_data {
                                if let crate::pb::runtime_message::MessageData::DispatchComponent(ref req) = msg_data {
                                    // component_type 10 = COMPONENT_TYPE_SCORER
                                    if req.component_type == 10 {
                                        if let Some(result) = crate::eval::builtin_scorer::execute(&req.component_name, &req.input_data) {
                                            let output_data = serde_json::to_vec(&result).unwrap_or_default();
                                            // drain stashed lease_id so the fast path
                                            // acks under the same fence as the request.
                                            let lease_id = if !req.lease_id.is_empty() {
                                                if let Ok(mut map) = self.pending_lease_ids.lock() {
                                                    map.remove(&req.invocation_id);
                                                }
                                                req.lease_id.clone()
                                            } else {
                                                String::new()
                                            };
                                            let response = DispatchComponentResponse {
                                                invocation_id: req.invocation_id.clone(),
                                                success: true,
                                                result: Some(
                                                    crate::pb::dispatch_component_response::Result::OutputData(output_data.clone()),
                                                ),
                                                error_message: String::new(),
                                                metadata: req.metadata.clone(),
                                                event_type: "run.completed".to_string(),
                                                content_index: 0,
                                                sequence: 0,
                                                attempt: 0,
                                                source_timestamp_ns: 0,
                                                lease_id,
                                            };
                                            let service_message = ServiceMessage {
                                                worker_id: self.config.worker_id.clone(),
                                                metadata: std::collections::HashMap::new(),
                                                message_type: Some(
                                                    crate::pb::service_message::MessageType::FunctionResponse(response),
                                                ),
                                            };

                                            // Emit boundary events to EE via WriteCheckpoint so
                                            // journal entries are created and NATS terminal events
                                            // are published (the gateway waits on these).
                                            let run_id = req
                                                .invocation_id
                                                .split_once(':')
                                                .map_or(req.invocation_id.as_str(), |(run_id, _)| run_id)
                                                .to_string();

                                            let timestamp_ns = std::time::SystemTime::now()
                                                .duration_since(std::time::UNIX_EPOCH)
                                                .unwrap_or_default()
                                                .as_nanos() as i64;

                                            let checkpoint_worker = self.clone();
                                            let response_tx = response_tx.clone();
                                            let input_data = req.input_data.clone();
                                            let metadata = req.metadata.clone();
                                            tokio::spawn(async move {
                                                if let Err(e) = checkpoint_worker.emit_checkpoint_sync(
                                                    run_id.clone(),
                                                    "run.started".to_string(),
                                                    input_data,
                                                    0,
                                                    metadata.clone(),
                                                    timestamp_ns,
                                                    5000,
                                                ).await {
                                                    warn!("Built-in scorer: failed to emit run.started checkpoint: {}", e);
                                                }

                                                if let Err(e) = checkpoint_worker.emit_checkpoint_sync(
                                                    run_id,
                                                    "run.completed".to_string(),
                                                    output_data,
                                                    1,
                                                    metadata,
                                                    timestamp_ns,
                                                    5000,
                                                ).await {
                                                    warn!("Built-in scorer: failed to emit run.completed checkpoint: {}", e);
                                                }

                                                if let Err(e) = response_tx.send_async(service_message).await {
                                                    error!("Failed to send built-in scorer response: {}", e);
                                                }
                                            });

                                            continue;
                                        }
                                        // Not a fast-path scorer — fall through to language handler
                                    }
                                }
                            }

                            // Send to worker pool (bounded channel provides backpressure)
                            if let Err(e) = task_tx.send_async(runtime_message).await {
                                error!("Failed to dispatch message to worker pool: {}", e);
                                break Err(crate::error::SdkError::Connection {
                                    message: format!("Task dispatch failed: {}", e),
                                    code: crate::error::ErrorCode::ConnectionFailed,
                                    source: None,
                                });
                            }
                        }
                        Err(e) => {
                            debug!("Channel closed for worker {}, will reconnect: {}", self.config.worker_id, e);
                            break Err(crate::error::SdkError::Connection {
                                message: format!("Receive failed: {}", e),
                                code: crate::error::ErrorCode::ConnectionFailed,
                                source: None,
                            });
                        }
                    }
                }

                // Forward responses from worker pool to coordinator
                response = response_rx.recv_async() => {
                    match response {
                        Ok(service_message) => {
                            if let Err(e) = self.forward_worker_response(service_message, is_pull_mode, &tx).await {
                                error!("Failed to send response to coordinator: {}", e);
                                break Err(e);
                            }
                        }
                        Err(e) => {
                            error!("Response channel error: {}", e);
                            break Err(crate::error::SdkError::Connection {
                                message: format!("Response receive failed: {}", e),
                                code: crate::error::ErrorCode::ConnectionFailed,
                                source: None,
                            });
                        }
                    }
                }

                // Wait for shutdown signal
                _ = shutdown_rx.recv() => {
                    info!("Worker {} received shutdown signal, stopping gracefully", self.config.worker_id);
                    graceful_shutdown = true;
                    break Ok(());
                }
            }
        };

        if let Some(mut task) = poll_task {
            if graceful_shutdown {
                let _ = poll_shutdown_tx.send(true);
                // Also bounds connection/session setup before the supervisor can
                // receive shutdown. This is one deadline, never one per slot.
                if tokio::time::timeout(PULL_SHUTDOWN_DRAIN_TIMEOUT, &mut task)
                    .await
                    .is_err()
                {
                    warn!(
                        "Pull worker drain deadline reached; cancelling remaining local execution"
                    );
                    revoke_active_pull_slots(&self.slot_phases, &self.attempts, &self.cancel_hook);
                    task.abort();
                    let _ = task.await;
                }
            } else {
                task.abort();
                let _ = task.await;
            }
        }

        // Cleanup: close channels and wait for workers
        info!("Worker {} shutting down task pool", self.config.worker_id);
        drop(task_tx); // Signal workers to exit
        drop(task_rx); // Close receiver
        drop(response_tx); // Close response sender

        // Clear cached EE client on disconnect so it reconnects on next connection
        {
            let mut guard = self.ee_client.lock().await;
            *guard = None;
        }

        // Wait for all worker tasks to complete. During coordinator drain this
        // lets the old stream finish only work that had already started before
        // reconnecting through the configured endpoint.
        for handle in worker_handles {
            let _ = handle.await;
        }

        while let Ok(service_message) = response_rx.try_recv() {
            if let Err(e) = self
                .forward_worker_response(service_message, is_pull_mode, &tx)
                .await
            {
                warn!("Failed to flush drained worker response: {}", e);
                break;
            }
        }

        // Remove health marker file so K8s readiness probe fails
        self.remove_health_marker();

        // Send shutdown message and stop background tasks
        let _ = self.send_shutdown_message(&tx).await;
        if let Some(task) = heartbeat_task {
            task.abort();
        }
        journal_flush_task.abort();

        // Clear per-run tracking AFTER flush task is aborted, so the flush
        // task can drain any remaining SSE events first. In-flight work has
        // already completed (worker handles awaited above), so no invocation
        // still needs its lease stash.
        if let Ok(mut map) = self.streaming_runs.lock() {
            map.clear();
        }
        if let Ok(mut map) = self.pending_lease_ids.lock() {
            map.clear();
        }
        if let Ok(mut stops) = self.lease_renewal_stops.lock() {
            for (_, stop) in stops.drain() {
                let _ = stop.send(());
            }
        }
        self.attempts.clear();

        dispatch_result
    }

    async fn forward_worker_response(
        &self,
        mut service_message: ServiceMessage,
        is_pull_mode: bool,
        tx: &flume::Sender<ServiceMessage>,
    ) -> Result<()> {
        // stamp the stashed lease_id onto the response so the
        // coordinator's fencing check passes. On terminal events we drain
        // the map entry; on intermediate streaming events we leave it so the
        // terminal ack still finds it. Also clean up streaming_runs tracking
        // for terminal events.
        if let Some(crate::pb::service_message::MessageType::FunctionResponse(ref mut resp)) =
            service_message.message_type
        {
            let run_id = resp
                .invocation_id
                .split(':')
                .next()
                .unwrap_or(&resp.invocation_id)
                .to_string();
            let attempt_lease = if resp.lease_id.is_empty() {
                lease_in(&resp.metadata).to_string()
            } else {
                resp.lease_id.clone()
            };
            if self.attempts.is_revoked(&run_id, &attempt_lease) {
                warn!(
                    "Suppressing worker response after lease authority loss: run_id={}",
                    run_id
                );
                self.cleanup_ended_attempt(&resp.invocation_id, &attempt_lease);
                return Ok(());
            }
            let is_terminal = is_terminal_worker_response(&resp.event_type);
            if resp.lease_id.is_empty() {
                if let Ok(mut map) = self.pending_lease_ids.lock() {
                    if is_terminal {
                        if let Some(lease_id) = map.remove(&resp.invocation_id) {
                            resp.lease_id = lease_id;
                        }
                    } else if let Some(lease_id) = map.get(&resp.invocation_id) {
                        resp.lease_id = lease_id.clone();
                    }
                }
            }
            if is_terminal {
                self.cleanup_run_tracking(&resp.invocation_id);
            }
        }

        // route by declared worker mode, not by per-response metadata
        // tagging. A PULL worker always acks via CompleteJob; a PUSH worker
        // always responds over the bidirectional stream.
        if is_pull_mode {
            self.handle_polled_job_response(service_message).await;
        } else {
            tx.send_async(service_message).await.map_err(|e| {
                crate::error::SdkError::Connection {
                    message: format!("Send failed: {}", e),
                    code: crate::error::ErrorCode::ConnectionFailed,
                    source: None,
                }
            })?;
        }
        Ok(())
    }

    /// Spawn a simple heartbeat task that sends periodic health checks
    fn spawn_heartbeat_task(
        &self,
        tx: flume::Sender<ServiceMessage>,
        in_flight: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    ) -> tokio::task::JoinHandle<()> {
        let worker_id = self.config.worker_id.clone();

        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(30));

            loop {
                interval.tick().await;

                let timestamp = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs() as i64;

                let health_check = HealthCheck {
                    timestamp,
                    status: WorkerHealthStatus::WorkerHealthHealthy.into(),
                    metrics: std::collections::HashMap::new(),
                    message: "Worker healthy".to_string(),
                    in_flight: Some(in_flight.load(std::sync::atomic::Ordering::Relaxed) as u32),
                };

                let service_message = ServiceMessage {
                    worker_id: worker_id.clone(),
                    metadata: std::collections::HashMap::new(),
                    message_type: Some(crate::pb::service_message::MessageType::HealthCheck(
                        health_check,
                    )),
                };

                // Send heartbeat - if it fails, the channel is closed so we exit
                if tx.send_async(service_message).await.is_err() {
                    break;
                }

                // Heartbeat sent successfully
            }
        })
    }

    /// Spawn unified journal event flush task
    ///
    /// This task periodically flushes all buffered events to EE.
    /// Events are routed based on type:
    /// - SSE-only events (output.delta, log, etc.): Sent via EventStream for real-time SSE delivery
    /// - Boundary events (workflow.*, agent.*, lm.*): Sent via WriteJournalEventsBatch to EE for durable persistence + SSE
    ///
    /// All events go directly to EE — the dispatch stream is only used as a fallback
    /// for SSE-only events when EventStream is unavailable.
    fn spawn_journal_flush_task(
        &self,
        dispatch_tx: flume::Sender<ServiceMessage>,
        event_stream_tx: Option<flume::Sender<EventStreamMessage>>,
    ) -> tokio::task::JoinHandle<()> {
        let worker_id_outer = self.config.worker_id.clone();
        let journal_queue_outer = self.journal_queue.clone();
        let streaming_runs_outer = self.streaming_runs.clone();
        let pending_lease_ids_outer = self.pending_lease_ids.clone();
        let attempts_outer = self.attempts.clone();
        let journal_flush_locks_outer = self.journal_flush_locks.clone();
        let ee_endpoint_outer = self.config.ee_endpoint.clone();
        let engine_endpoint_outer = self.config.engine_endpoint.clone();
        let connection_metadata = self.effective_metadata();
        let authoritative_project_id_outer = self
            .connection_authority
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get("project_id")
            .cloned();
        let cached_project_id_outer =
            canonical_project_id_from_metadata(&connection_metadata).unwrap_or_default();
        let cached_deployment_id_outer = connection_metadata
            .get("deployment_id")
            .cloned()
            .unwrap_or_default();

        // Supervisor — restart the inner flush loop on panic with bounded
        // backoff. h2-0.4.13 panics with PoisonError under concurrent stream
        // contention (timeout cancels racing other polls); without this
        // supervisor, a single h2 panic kills the flush task forever and
        // events pile up in the queue indefinitely. The inner loop is
        // panic-resilient at the data-handling layer (see streaming_runs
        // mutex poison handling) — this catches the deeper transport panics.
        tokio::spawn(async move {
            let mut backoff = std::time::Duration::from_millis(100);
            const MAX_BACKOFF: std::time::Duration = std::time::Duration::from_secs(30);
            loop {
                // Clone per attempt so each inner task owns its capture.
                let worker_id = worker_id_outer.clone();
                let journal_queue = journal_queue_outer.clone();
                let flush_interval_ms = journal_queue.flush_interval_ms();
                let batch_size = journal_queue.batch_size().max(1);
                let max_batches_per_tick = std::env::var("AGNT5_JOURNAL_MAX_BATCHES_PER_TICK")
                    .ok()
                    .and_then(|s| s.parse::<usize>().ok())
                    .unwrap_or(32)
                    .max(1);
                let streaming_runs = streaming_runs_outer.clone();
                let pending_lease_ids = pending_lease_ids_outer.clone();
                let attempts = attempts_outer.clone();
                let journal_flush_locks = journal_flush_locks_outer.clone();
                let ee_endpoint = ee_endpoint_outer.clone();
                let engine_endpoint = engine_endpoint_outer.clone();
                let dispatch_tx = dispatch_tx.clone();
                let event_stream_tx = event_stream_tx.clone();

                // Cache the connection-bound authority for this flush attempt.
                // `tenant_id` remains a legacy alias for compatibility with engine/EE APIs.
                let cached_project_id = cached_project_id_outer.clone();
                let cached_deployment_id = cached_deployment_id_outer.clone();
                let authoritative_project_id = authoritative_project_id_outer.clone();

                let inner = tokio::spawn(async move {
                    // Sleeps while nothing is queued instead of waking every
                    // interval: on an idle worker those wakeups and empty
                    // drains were most of the process's CPU.
                    let mut pacer = FlushPacer::new(flush_interval_ms);

                    // Lazily-connected EE client for boundary event writes.
                    // Separate from the Worker's ee_client to avoid lock contention with emit_checkpoint_sync.
                    let mut ee_client: Option<ExecutionEngineServiceClient<Channel>> = None;

                    // Lazily-connected Engine client (when AGNT5_ENGINE_URL is set).
                    let mut engine: Option<EngineClient> = None;
                    let sent_alone = RunsSentAlone::default();

                    loop {
                        pacer.wait(&journal_queue).await;

                        // Before it takes any run's barrier: connecting can
                        // take long, and a step would wait for it.
                        if let (Some(ep), None) = (&engine_endpoint, &engine) {
                            match EngineClient::connect(ep).await {
                                Ok(c) => {
                                    debug!("Flush task: Engine client connected to {}", ep);
                                    engine = Some(c);
                                }
                                Err(e) => {
                                    warn!("Flush task: failed to connect to Engine {}: {}", ep, e);
                                    journal_queue.record_error();
                                    pacer.failed();
                                    continue;
                                }
                            }
                        }

                        // Drain more than one nominal batch when backlog is already present.
                        // This preserves the normal small-batch latency path while allowing
                        // the flush task to catch up instead of hard-capping at one batch
                        // per interval.
                        let queued = journal_queue.len();
                        let drain_limit = if queued > batch_size {
                            queued.min(batch_size.saturating_mul(max_batches_per_tick))
                        } else {
                            batch_size
                        };
                        // A run whose live events are still on their way keeps
                        // its next ones queued, and a busy one is left for
                        // later, so that no run waits for another's.
                        let live = &journal_flush_locks.live;
                        let run_ids = journal_queue
                            .peek_sendable_run_ids(drain_limit, |run_id| !live.is_sending(run_id));
                        let mut flush_guards = journal_flush_locks
                            .lock_free_runs(
                                run_ids,
                                tokio::time::Instant::now() + LIVE_EVENTS_MAY_HOLD_A_STEP_FOR,
                            )
                            .await;
                        let protected_runs: HashSet<_> = flush_guards
                            .keys()
                            .filter(|run_id| !live.is_sending(run_id))
                            .cloned()
                            .collect();
                        let batch: Vec<_> = journal_queue
                            .drain_batch_for_runs(drain_limit, &protected_runs)
                            .into_iter()
                            .filter(|event| {
                                let run_id =
                                    event.run_id.split(':').next().unwrap_or(&event.run_id);
                                !attempts.is_revoked(run_id, lease_in(&event.metadata))
                            })
                            .collect();
                        if batch.is_empty() {
                            pacer.drained(false);
                            continue;
                        }
                        pacer.drained(true);

                        // ── Engine path: transient stream + durable AppendBatch ──
                        if engine_endpoint.is_some() {
                            let mut live_events: HashMap<String, Vec<_>> = HashMap::new();
                            let mut together = Vec::new();
                            let mut sharing = HashSet::new();
                            let mut durable_originals = Vec::new();
                            for event in batch {
                                if event.is_sse_only {
                                    let is_run_streaming = match streaming_runs.lock() {
                                        Ok(map) => map.get(&event.run_id).copied().unwrap_or(false),
                                        Err(poisoned) => poisoned
                                            .into_inner()
                                            .get(&event.run_id)
                                            .copied()
                                            .unwrap_or(false),
                                    };
                                    if is_run_streaming {
                                        let message = EventStreamMessage {
                                            run_id: event.run_id.clone(),
                                            event_type: event.event_type.clone(),
                                            data: event.data.clone(),
                                            trace_id: event.correlation_id.clone(),
                                            span_id: event.parent_correlation_id.clone(),
                                            project_id: authoritative_project_id
                                                .clone()
                                                .or_else(|| {
                                                    canonical_project_id_from_metadata(
                                                        &event.metadata,
                                                    )
                                                })
                                                .or_else(|| event.tenant_id.clone())
                                                .unwrap_or_else(|| cached_project_id.clone()),
                                            source_timestamp_ns: event.source_timestamp_ns,
                                            worker_id: worker_id.clone(),
                                        };
                                        if sent_alone.contains(&event.run_id) {
                                            let alone = live_events.entry(event.run_id.clone());
                                            alone.or_default().push(message);
                                        } else {
                                            if !sharing.contains(&event.run_id) {
                                                sharing.insert(event.run_id.clone());
                                            }
                                            together.push(message);
                                        }
                                    }
                                } else {
                                    durable_originals.push(event);
                                }
                            }

                            if let Some(engine) = &mut engine {
                                // One call for all the runs. If it doesn't go
                                // well, each run's own send follows it.
                                let mut shared = None;
                                if sharing.len() > 1 {
                                    let call = live.share(sharing.into_iter().collect());
                                    if stream_live_events_together(engine, &mut together).await {
                                        let count = together.len();
                                        journal_queue.record_sent_batch(count, count);
                                        together.clear();
                                    }
                                    shared = Some(call);
                                }
                                for event in together {
                                    let own = live_events.entry(event.run_id.clone());
                                    own.or_default().push(event);
                                }
                                let until =
                                    tokio::time::Instant::now() + LIVE_EVENTS_MAY_HOLD_A_STEP_FOR;
                                let sends = live_events.into_iter().map(|(run_id, events)| {
                                    let sent_alone = sent_alone.clone();
                                    let send = stream_live_events(
                                        std::future::ready(Ok(engine.clone())),
                                        journal_queue.clone(),
                                        run_id.clone(),
                                        events,
                                    );
                                    let run = run_id.clone();
                                    live.send(run_id, until, async move {
                                        sent_alone.until_well(&run, send).await
                                    })
                                });
                                // They line up behind the shared call before
                                // it counts as over.
                                let sends = futures::future::join_all(sends);
                                futures::join!(sends, async { drop(shared) });
                            }
                            // What a run records doesn't overtake them either.
                            let (waiting, durable_originals): (Vec<_>, Vec<_>) = durable_originals
                                .into_iter()
                                .partition(|event| live.is_sending(&event.run_id));
                            for event in waiting.into_iter().rev() {
                                journal_queue.push_front(event).ok();
                            }
                            // A run with nothing to record doesn't wait for
                            // the others' records.
                            flush_guards.retain(|run_id, _| {
                                durable_originals
                                    .iter()
                                    .any(|event| event.run_id == *run_id)
                            });

                            let records: Vec<_> = durable_originals
                                .iter()
                                .map(|e| {
                                    let tenant = authoritative_project_id
                                        .clone()
                                        .or_else(|| e.tenant_id.clone())
                                        .unwrap_or_else(|| cached_project_id.clone());
                                    let mut metadata = e.metadata.clone();
                                    if let Some(project_id) = &authoritative_project_id {
                                        metadata
                                            .insert("project_id".to_string(), project_id.clone());
                                    }
                                    build_worker_engine_record(
                                        tenant,
                                        e.run_id.clone(),
                                        e.event_type.clone(),
                                        e.data.clone(),
                                        e.source_timestamp_ns,
                                        String::new(),
                                        e.correlation_id.clone(),
                                        e.parent_correlation_id.clone(),
                                        metadata,
                                    )
                                })
                                .collect();

                            if let Some(ref mut eng) = engine {
                                if records.is_empty() {
                                    continue;
                                }
                                match append_records_by_run(eng, &records).await {
                                    Ok(written) => {
                                        journal_queue.record_sent_batch(written as usize, 0);
                                        debug!(
                                            "Flush task: wrote {} durable events to Engine (queue_size={})",
                                            written,
                                            journal_queue.len()
                                        );
                                    }
                                    Err((e, committed, written)) => {
                                        let retryable = journal_append_error_is_retryable(&e);
                                        if retryable {
                                            warn!(
                                                "Flush task: Engine AppendBatch transiently failed; queued uncommitted records for retry: {}",
                                                e
                                            );
                                            engine = None; // Clear for reconnection
                                        } else {
                                            warn!(
                                                "Flush task: Engine permanently rejected AppendBatch; dropping uncommitted records: {}",
                                                e
                                            );
                                        }
                                        for event in retryable_uncommitted_records_in_reverse(
                                            durable_originals,
                                            &committed,
                                            &e,
                                        ) {
                                            journal_queue.push_front(event).ok();
                                        }
                                        journal_queue.record_sent_batch(written as usize, 0);
                                        journal_queue.record_error();
                                    }
                                }
                            }
                            continue; // Skip EE path entirely
                        }

                        // ── Legacy EE path (AGNT5_ENGINE_URL not set) ──

                        let mut sent_count = 0;
                        let mut sse_only_count = 0;
                        let mut boundary_events: Vec<(usize, crate::pb::WriteJournalEventRequest)> =
                            Vec::new();
                        let mut boundary_originals: Vec<JournalEventMessage> = Vec::new();

                        for event in batch {
                            let is_sse_only = event.is_sse_only;

                            // Route SSE-only events through EventStream if available.
                            // Skip ephemeral events for non-streaming runs — nobody is listening via SSE.
                            if is_sse_only {
                                let is_run_streaming = match streaming_runs.lock() {
                                    Ok(map) => map.get(&event.run_id).copied().unwrap_or(false),
                                    Err(poisoned) => {
                                        warn!(
                                            "streaming_runs mutex poisoned, assuming non-streaming for run_id={}",
                                            event.run_id
                                        );
                                        poisoned
                                            .into_inner()
                                            .get(&event.run_id)
                                            .copied()
                                            .unwrap_or(false)
                                    }
                                };
                                if !is_run_streaming {
                                    continue; // Skip — no SSE listeners for this run
                                }
                                if let Some(ref es_tx) = event_stream_tx {
                                    let es_msg = EventStreamMessage {
                                        run_id: event.run_id.clone(),
                                        event_type: event.event_type.clone(),
                                        data: event.data.clone(),
                                        trace_id: String::new(),
                                        span_id: String::new(),
                                        project_id: cached_project_id.clone(),
                                        source_timestamp_ns: event.source_timestamp_ns,
                                        worker_id: worker_id.clone(),
                                    };

                                    if let Err(e) = es_tx.send_async(es_msg).await {
                                        warn!(
                                            "EventStream send failed, falling back to dispatch stream: type={} run_id={} error={}",
                                            event.event_type, event.run_id, e
                                        );
                                        // Fall through to dispatch stream fallback below
                                    } else {
                                        sse_only_count += 1;
                                        sent_count += 1;
                                        continue; // Successfully sent via EventStream
                                    }
                                }
                                // No EventStream or EventStream failed — fallback to dispatch stream for SSE-only
                                let mut metadata = event.metadata.clone();
                                if let Some(project_id) = &authoritative_project_id {
                                    metadata.insert("project_id".to_string(), project_id.clone());
                                } else {
                                    metadata = with_project_metadata(metadata, &cached_project_id);
                                }
                                if !cached_deployment_id.is_empty() {
                                    metadata.insert(
                                        "deployment_id".to_string(),
                                        cached_deployment_id.clone(),
                                    );
                                }
                                // stamp stashed lease_id on SSE-only fallback responses.
                                let stashed_lease_id = match pending_lease_ids.lock() {
                                    Ok(map) => map.get(&event.run_id).cloned().unwrap_or_default(),
                                    Err(poisoned) => poisoned
                                        .into_inner()
                                        .get(&event.run_id)
                                        .cloned()
                                        .unwrap_or_default(),
                                };
                                let response = DispatchComponentResponse {
                                    invocation_id: event.run_id.clone(),
                                    success: true,
                                    result: Some(
                                        crate::pb::dispatch_component_response::Result::OutputData(
                                            event.data.clone(),
                                        ),
                                    ),
                                    error_message: String::new(),
                                    metadata,
                                    event_type: event.event_type.clone(),
                                    content_index: event.content_index,
                                    sequence: event.sequence,
                                    attempt: 0,
                                    source_timestamp_ns: event.source_timestamp_ns,
                                    lease_id: stashed_lease_id,
                                };
                                let service_message = ServiceMessage {
                                    worker_id: worker_id.clone(),
                                    metadata: std::collections::HashMap::new(),
                                    message_type: Some(
                                        crate::pb::service_message::MessageType::FunctionResponse(
                                            response,
                                        ),
                                    ),
                                };
                                if let Err(e) = dispatch_tx.send_async(service_message).await {
                                    warn!(
                                        "Failed to send SSE-only event via dispatch fallback: type={} run_id={} error={}",
                                        event.event_type, event.run_id, e
                                    );
                                    journal_queue.push_front(event).ok();
                                    journal_queue.record_error();
                                    break;
                                }
                                sse_only_count += 1;
                                sent_count += 1;
                                continue;
                            }

                            // Boundary event — collect for batch WriteJournalEventsBatch to EE
                            let mut metadata = event.metadata.clone();
                            if let Some(project_id) = &authoritative_project_id {
                                metadata.insert("project_id".to_string(), project_id.clone());
                            } else {
                                metadata = with_project_metadata(metadata, &cached_project_id);
                            }
                            if !cached_deployment_id.is_empty() {
                                metadata
                                    .entry("deployment_id".to_string())
                                    .or_insert_with(|| cached_deployment_id.clone());
                            }
                            let tenant_id = metadata
                                .remove("project_id")
                                .or_else(|| metadata.remove("tenant_id"))
                                .unwrap_or_default();

                            let req = crate::pb::WriteJournalEventRequest {
                                run_id: event.run_id.clone(),
                                event_type: event.event_type.clone(),
                                data: event.data.clone(),
                                trace_id: String::new(),
                                span_id: String::new(),
                                project_id: tenant_id,
                                source_timestamp_ns: event.source_timestamp_ns,
                                correlation_id: event.correlation_id.clone(),
                                parent_event_id: event.parent_correlation_id.clone(),
                                metadata,
                            };

                            boundary_events.push((boundary_originals.len(), req));
                            boundary_originals.push(event);
                        }

                        // Send boundary events to EE via WriteJournalEventsBatch
                        if !boundary_events.is_empty() {
                            let requests: Vec<crate::pb::WriteJournalEventRequest> =
                                boundary_events.into_iter().map(|(_, req)| req).collect();
                            let batch_count = requests.len();

                            // Ensure EE client is connected
                            if ee_client.is_none() {
                                match Channel::from_shared(ee_endpoint.clone()) {
                                    Ok(ch) => {
                                        match ch
                                            .connect_timeout(Duration::from_secs(10))
                                            .timeout(Duration::from_secs(30))
                                            .connect()
                                            .await
                                        {
                                            Ok(channel) => {
                                                debug!(
                                                    "Flush task: EE client connected to {}",
                                                    ee_endpoint
                                                );
                                                ee_client = Some(
                                                    ExecutionEngineServiceClient::new(channel),
                                                );
                                            }
                                            Err(e) => {
                                                warn!(
                                                    "Flush task: failed to connect to EE {}: {}",
                                                    ee_endpoint, e
                                                );
                                                // Re-queue all boundary events for next flush
                                                for event in boundary_originals.into_iter().rev() {
                                                    journal_queue.push_front(event).ok();
                                                }
                                                journal_queue.record_error();
                                                // Continue — SSE-only events were already sent
                                                if sent_count > 0 {
                                                    journal_queue.record_sent_batch(
                                                        sent_count,
                                                        sse_only_count,
                                                    );
                                                }
                                                continue;
                                            }
                                        }
                                    }
                                    Err(e) => {
                                        error!(
                                            "Flush task: invalid EE endpoint {}: {}",
                                            ee_endpoint, e
                                        );
                                        for event in boundary_originals.into_iter().rev() {
                                            journal_queue.push_front(event).ok();
                                        }
                                        journal_queue.record_error();
                                        if sent_count > 0 {
                                            journal_queue
                                                .record_sent_batch(sent_count, sse_only_count);
                                        }
                                        continue;
                                    }
                                }
                            }

                            if let Some(ref mut client) = ee_client {
                                let batch_req =
                                    crate::pb::WriteJournalEventsBatchRequest { events: requests };
                                match client.write_journal_events_batch(batch_req).await {
                                    Ok(resp) => {
                                        let r = resp.into_inner();
                                        sent_count += r.written_count as usize;
                                        if !r.errors.is_empty() {
                                            warn!(
                                                "Flush task: {} boundary events had errors (written={})",
                                                r.errors.len(),
                                                r.written_count
                                            );
                                            for err in &r.errors {
                                                warn!(
                                                    "  event[{}]: {}",
                                                    err.index, err.error_message
                                                );
                                            }
                                        } else {
                                            debug!(
                                                "Flush task: wrote {} boundary events to EE",
                                                batch_count
                                            );
                                        }
                                    }
                                    Err(e) => {
                                        warn!("Flush task: WriteJournalEventsBatch failed: {}", e);
                                        // Clear client for reconnection
                                        ee_client = None;
                                        // Re-queue boundary events for next flush
                                        for event in boundary_originals.into_iter().rev() {
                                            journal_queue.push_front(event).ok();
                                        }
                                        journal_queue.record_error();
                                    }
                                }
                            }
                        }

                        if sent_count > 0 {
                            journal_queue.record_sent_batch(sent_count, sse_only_count);
                            debug!(
                                "Flushed {} journal events (boundary={}, sse_only={}, queue_size={})",
                                sent_count,
                                sent_count - sse_only_count,
                                sse_only_count,
                                journal_queue.len()
                            );
                        }
                    }
                });

                match inner.await {
                    // Inner task ended without panic — flush loop runs
                    // forever in normal operation, so this branch only
                    // fires on shutdown/abort. Exit the supervisor too.
                    Ok(()) => {
                        debug!(
                            worker_id = %worker_id_outer,
                            "Journal flush task exited cleanly; supervisor shutting down"
                        );
                        return;
                    }
                    Err(e) if e.is_panic() => {
                        error!(
                            worker_id = %worker_id_outer,
                            error = ?e,
                            backoff_ms = backoff.as_millis() as u64,
                            "Journal flush task panicked (likely h2 transport); restarting after backoff"
                        );
                        tokio::time::sleep(backoff).await;
                        backoff = (backoff * 2).min(MAX_BACKOFF);
                        continue;
                    }
                    Err(_cancelled) => {
                        // External cancellation — caller called .abort()
                        // on the supervisor's JoinHandle. Exit cleanly.
                        debug!(
                            worker_id = %worker_id_outer,
                            "Journal flush task cancelled; supervisor shutting down"
                        );
                        return;
                    }
                }
            }
        })
    }

    /// Spawn parked one-job pollers. Each slot owns exactly one outstanding
    /// PollJob request or one active handler invocation. A supervisor ramps the
    /// slot count toward `max_slots` while jobs are arriving and surplus idle
    /// slots retire back down to `min_slots` after consecutive empty polls.
    fn spawn_parked_poll_task<F, Fut>(
        &self,
        response_tx: flume::Sender<ServiceMessage>,
        message_handler: F,
        shutdown_rx: tokio::sync::watch::Receiver<bool>,
        max_concurrency: usize,
        in_flight: Arc<std::sync::atomic::AtomicUsize>,
        supported_protocol_capabilities: Vec<String>,
        required_protocol_capabilities: Vec<String>,
    ) -> tokio::task::JoinHandle<()>
    where
        F: Fn(RuntimeMessage, flume::Sender<ServiceMessage>) -> Fut + Send + Clone + 'static,
        Fut: std::future::Future<Output = Result<Option<ServiceMessage>>> + Send + 'static,
    {
        let settings = self.parked_slot_settings(max_concurrency, |name| std::env::var(name).ok());
        self.spawn_parked_poll_task_with(
            settings,
            response_tx,
            message_handler,
            shutdown_rx,
            in_flight,
            supported_protocol_capabilities,
            required_protocol_capabilities,
        )
    }

    /// The RegisterService message for a connection. Its `max_concurrency`
    /// declares the worker's concurrency budget, so the coordinator can size
    /// headroom per priority class: the value set in code, else
    /// `AGNT5_MAX_CONCURRENCY` read now, else 100.
    fn service_registration(
        &self,
        metadata: HashMap<String, String>,
        mode: i32,
        deployment_id: String,
        supported_protocol_capabilities: Vec<String>,
        required_protocol_capabilities: Vec<String>,
    ) -> RegisterService {
        RegisterService {
            service_name: self.config.service_name.clone(),
            service_version: self.config.service_version.clone(),
            service_type: self.config.service_type.clone(),
            components: self.components.clone(),
            metadata,
            mode,
            deployment_id,
            max_concurrency: self.config.resolved_max_concurrency(),
            capabilities: worker_capabilities(&self.components),
            supported_protocol_capabilities,
            required_protocol_capabilities,
        }
    }

    /// Resolve this worker's parked slot settings, reading the environment
    /// through `env`. Only a `max_concurrency` the worker's code set pins the
    /// ceiling to the base, and only a binding that took a lag reporter can
    /// grow.
    fn parked_slot_settings(
        &self,
        max_concurrency: usize,
        env: impl Fn(&str) -> Option<String>,
    ) -> ParkedSlotSettings {
        ParkedSlotSettings::resolve(
            crate::slot_limit::ConcurrencyBudget {
                value: max_concurrency,
                explicit: self.config.max_concurrency.is_some(),
            },
            self.slot_limit.reporter_taken(),
            env,
        )
    }

    /// `spawn_parked_poll_task` with its settings already resolved, so tests
    /// can run real slots without changing the process environment.
    fn spawn_parked_poll_task_with<F, Fut>(
        &self,
        settings: ParkedSlotSettings,
        response_tx: flume::Sender<ServiceMessage>,
        message_handler: F,
        mut shutdown_rx: tokio::sync::watch::Receiver<bool>,
        in_flight: Arc<std::sync::atomic::AtomicUsize>,
        supported_protocol_capabilities: Vec<String>,
        required_protocol_capabilities: Vec<String>,
    ) -> tokio::task::JoinHandle<()>
    where
        F: Fn(RuntimeMessage, flume::Sender<ServiceMessage>) -> Fut + Send + Clone + 'static,
        Fut: std::future::Future<Output = Result<Option<ServiceMessage>>> + Send + 'static,
    {
        let worker_id = self.config.worker_id.clone();
        let endpoint = self.config.resolved_coordinator_endpoint();
        let capabilities = worker_capabilities(&self.components);
        let components = self.components.clone();
        let activation_definition_configs = activation_definition_configs(&components);
        let mut worker_metadata = self.effective_metadata();
        let project_id = canonical_project_id_from_metadata(&worker_metadata).unwrap_or_default();
        let deployment_id = worker_metadata
            .get("deployment_id")
            .cloned()
            .unwrap_or_default();
        if let Some(artifact) = configured_activation_artifact_sha256(&worker_metadata) {
            worker_metadata.insert("activation_artifact_sha256".to_string(), artifact);
        }
        let service_name = self.config.service_name.clone();
        let service_version = self.config.service_version.clone();
        let service_type = self.config.service_type.clone();
        let streaming_runs = self.streaming_runs.clone();
        let pending_lease_ids = self.pending_lease_ids.clone();
        let journal_queue = self.journal_queue.clone();
        let journal_flush_locks = self.journal_flush_locks.clone();
        let slot_phases = self.slot_phases.clone();
        let run_start_mode = self.run_start_mode;
        // Offered here and not with the shared list, since only pulled jobs
        // commit their start.
        let mut supported_protocol_capabilities = supported_protocol_capabilities;
        supported_protocol_capabilities.extend(run_start_mode.advertised().map(str::to_string));
        let step_state_recovery_notice = self.step_state_recovery_notice();
        let attempts = self.attempts.clone();
        let cancel_hook = self.cancel_hook.clone();
        let ParkedSlotSettings {
            bounds,
            min_slots,
            claim_timeout_ms,
            retire_empty_polls,
            capacity_report_interval,
        } = settings;
        // The base is what the worker ran before growth existed. It may grow
        // past it, toward the ceiling, while its event loop keeps up.
        let slot_limit = self.slot_limit.clone();
        // Slots running a job, and those whose handler is still running. The
        // limit reads the second to grow only while the worker uses what it
        // has.
        let busy_slots = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let running_slots = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        slot_limit.configure(bounds.base, bounds.ceiling, running_slots.clone());

        tokio::spawn(async move {
            if *shutdown_rx.borrow() {
                return;
            }
            if project_id.is_empty() {
                eprintln!("[INFO] Parked polling disabled (project authority not set)");
                return;
            }
            if deployment_id.is_empty() {
                eprintln!("[INFO] Parked polling disabled (deployment authority not set)");
                return;
            }

            let mut client = match wait_for_poll_or_shutdown(
                WorkerCoordinatorClient::connect(endpoint.clone()),
                &mut shutdown_rx,
            )
            .await
            {
                Some(Ok(c)) => c,
                None => return,
                Some(Err(e)) => {
                    eprintln!("[WARN] Parked poll task failed to connect: {}", e);
                    return;
                }
            };
            // The certificate identity can replace the configured random ID.
            // Bind the entire parked context before registration so lifecycle,
            // activation, renewal and completion carry the same authority as
            // PollJob. Rewriting only RPC envelopes leaves handler-emitted
            // journal records fenced against the wrong worker.
            let worker_id = client.effective_worker_id(&worker_id).to_string();
            slot_limit.set_worker_id(&worker_id);
            let registration = ParkedWorkerSessionRegistration {
                worker_id: worker_id.clone(),
                project_id: project_id.clone(),
                deployment_id: deployment_id.clone(),
                min_slots,
                // The runtime bounds its scale-up hints by this policy, so it
                // is the most the worker may grow to; the capacity reports
                // carry the limit that applies now. A worker that cannot grow
                // registers its base, exactly as before growth existed.
                max_slots: bounds.ceiling,
                capabilities,
                components,
                service_name,
                service_version: service_version.clone(),
                service_type,
                supported_protocol_capabilities,
                required_protocol_capabilities,
            };
            if *shutdown_rx.borrow() {
                return;
            }
            let initial_session_id = match wait_for_poll_or_shutdown(
                register_parked_worker_session_with_retries(
                    &mut client,
                    &registration,
                    "RegisterWorkerSession",
                ),
                &mut shutdown_rx,
            )
            .await
            {
                Some(ParkedWorkerSessionRegistrationResult::Registered(session_id)) => session_id,
                None => return,
                Some(ParkedWorkerSessionRegistrationResult::Rejected) => exit_parked_worker_process(
                    "RegisterWorkerSession was rejected after 3 attempts; exiting worker process",
                ),
            };
            if *shutdown_rx.borrow() {
                return;
            }
            if crate::client::remote_worker_bootstrap_enabled() {
                eprintln!("[INFO] worker registered through remote bootstrap");
                eprintln!("[INFO] worker ready");
            }
            let worker_session_id = Arc::new(TokioMutex::new(initial_session_id));
            step_state_recovery_notice.warn_if_needed(&client);

            eprintln!(
                "[INFO] Parked polling started (deployment={}, min_slots={}, base_slots={}, concurrency_ceiling={}, runtime_lag_limit_ms={}, server_slot_scaling={})",
                deployment_id,
                min_slots,
                bounds.base,
                bounds.describe(),
                slot_limit.lag_limit().as_millis(),
                client.negotiated_protocol_capability(
                    crate::client::SERVER_SLOT_SCALING_V1_CAPABILITY
                )
            );

            let open_poll_slots = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            slot_phases.configure(&worker_id, slot_limit.current());
            let total_slots = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let capacity_reporter = spawn_parked_capacity_reporter(
                client.clone(),
                worker_id.clone(),
                worker_session_id.clone(),
                open_poll_slots.clone(),
                busy_slots.clone(),
                total_slots.clone(),
                slot_limit.clone(),
                capacity_report_interval,
                shutdown_rx.clone(),
            );

            let _capacity_abort = AbortTaskOnDrop(capacity_reporter.abort_handle());
            // A binding too busy to report is the case the brake is for, and
            // no report arrives to notice it; check while grown.
            let stale_watch = bounds
                .grows()
                .then(|| slot_limit.clone().spawn_stale_watch(shutdown_rx.clone()));
            let _stale_abort = stale_watch.map(|task| AbortTaskOnDrop(task.abort_handle()));
            let (events_tx, mut events_rx) =
                tokio::sync::mpsc::unbounded_channel::<ParkedSlotEvent>();
            slot_phases.set_started_notifier(events_tx.clone());
            let ctx = Arc::new(ParkedPollContext {
                client,
                worker_id,
                worker_session_id,
                registration,
                service_version,
                worker_metadata,
                activation_definition_configs,
                project_id,
                response_tx,
                in_flight,
                attempts,
                cancel_hook,
                streaming_runs,
                pending_lease_ids,
                journal_queue,
                journal_flush_locks,
                slot_phases,
                run_start_mode,
                open_poll_slots,
                total_slots: total_slots.clone(),
                busy_slots: busy_slots.clone(),
                running_slots,
                surplus_polls: Arc::default(),
                events_tx,
                session_refresh_lock: Arc::new(TokioMutex::new(())),
                stop_polling: shutdown_rx.clone(),
                claim_timeout_ms,
                min_slots,
                retire_empty_polls,
                slot_limit: slot_limit.clone(),
                server_slot_scaling: Arc::new(ServerSlotScalingGate::new(Duration::from_millis(
                    PARKED_SLOT_RAMP_THROTTLE_MS,
                ))),
            });

            let mut slots = tokio::task::JoinSet::new();
            let mut next_slot_id = 0usize;
            for _ in 0..min_slots {
                spawn_parked_slot(&mut slots, &ctx, message_handler.clone(), &mut next_slot_id);
            }
            let mut limit_changes = slot_limit.subscribe();
            let mut limit_open = true;

            loop {
                tokio::select! {
                    _ = wait_for_pull_stop(&mut shutdown_rx) => {
                        info!("Parked poll task stopping polls and draining received assignments");
                        if tokio::time::timeout(PULL_SHUTDOWN_DRAIN_TIMEOUT, async {
                            while slots.join_next().await.is_some() {}
                        }).await.is_err() {
                            warn!("Pull slot drain deadline reached; cancelling remaining local execution");
                            revoke_active_pull_slots(&ctx.slot_phases, &ctx.attempts, &ctx.cancel_hook);
                            slots.abort_all();
                            while slots.join_next().await.is_some() {}
                        }
                        capacity_reporter.abort();
                        return;
                    }
                    // `ctx` holds an `events_tx` clone, so recv() never yields None here.
                    // The limit rose. If every slot is busy, open more now:
                    // no slot will start a job, which is what usually ramps.
                    changed = limit_changes.changed(), if limit_open => {
                        if changed.is_err() {
                            limit_open = false;
                            continue;
                        }
                        let limit = *limit_changes.borrow_and_update();
                        let spawn = parked_limit_rise_spawn_count(
                            total_slots.load(std::sync::atomic::Ordering::Relaxed),
                            busy_slots.load(std::sync::atomic::Ordering::Relaxed),
                            limit,
                        );
                        for _ in 0..spawn {
                            spawn_parked_slot(
                                &mut slots,
                                &ctx,
                                message_handler.clone(),
                                &mut next_slot_id,
                            );
                        }
                        if spawn > 0 {
                            debug!("Parked poll ramp: the limit rose to {}; spawned {} slot(s)", limit, spawn);
                        }
                    }
                    event = events_rx.recv() => {
                        if let Some(ParkedSlotEvent::Started {
                            active_started,
                            slot_scaling,
                        }) = event {
                            let total = total_slots.load(std::sync::atomic::Ordering::Relaxed);
                            // Grows past the base only while the event loop
                            // keeps up; the runtime's hints are bounded the same.
                            let spawn = parked_supervisor_spawn_count(
                                total,
                                active_started,
                                ctx.slot_limit.claim_limit(),
                                slot_scaling,
                                || ctx.server_slot_scaling.try_change(),
                            );
                            for _ in 0..spawn {
                                spawn_parked_slot(
                                    &mut slots,
                                    &ctx,
                                    message_handler.clone(),
                                    &mut next_slot_id,
                                );
                            }
                            if spawn > 0 {
                                debug!(
                                    "Parked poll ramp: spawned {} slot(s) (total={}, server_hint={:?})",
                                    spawn,
                                    total_slots.load(std::sync::atomic::Ordering::Relaxed),
                                    slot_scaling
                                );
                            }
                        }
                    }
                    result = slots.join_next() => {
                        match result {
                            // Clean exit is self-retirement; the slot already
                            // decremented total_slots.
                            Some(Ok(())) => {}
                            Some(Err(e)) => {
                                warn!("Parked poll slot exited abnormally: {}", e);
                                let _ = total_slots.fetch_update(
                                    std::sync::atomic::Ordering::Relaxed,
                                    std::sync::atomic::Ordering::Relaxed,
                                    |current| current.checked_sub(1),
                                );
                            }
                            // JoinSet drained unexpectedly; reconcile the count and
                            // rebuild the floor below instead of exiting.
                            None => total_slots.store(0, std::sync::atomic::Ordering::Relaxed),
                        }
                        while total_slots.load(std::sync::atomic::Ordering::Relaxed) < min_slots {
                            spawn_parked_slot(
                                &mut slots,
                                &ctx,
                                message_handler.clone(),
                                &mut next_slot_id,
                            );
                        }
                    }
                }
            }
        })
    }
    /// Reject the obsolete pull-response path, which has no parked slot
    /// assignment and therefore cannot supply the required session + attempt
    /// fence. Modern pull execution completes inside
    /// `complete_or_forward_parked_response`.
    async fn handle_polled_job_response(&self, service_message: ServiceMessage) {
        let invocation_id = match &service_message.message_type {
            Some(crate::pb::service_message::MessageType::FunctionResponse(response)) => {
                response.invocation_id.as_str()
            }
            _ => "",
        };
        error!(
            invocation_id,
            "Dropping unfenced legacy pull completion; parked PollJob completion is required"
        );
    }

    /// Write a health marker file so the K8s readiness probe passes.
    /// The file is written to `$AGNT5_HEALTH_DIR/worker_{id}.txt`.
    fn write_health_marker(&self) {
        let health_dir = std::env::var("AGNT5_HEALTH_DIR").unwrap_or_else(|_| "/tmp/health".into());
        if let Err(e) = std::fs::create_dir_all(&health_dir) {
            warn!("Failed to create health dir {}: {}", health_dir, e);
            return;
        }
        let path = format!("{}/worker_{}.txt", health_dir, self.config.worker_id);
        if let Err(e) = std::fs::write(&path, "") {
            warn!("Failed to write health marker {}: {}", path, e);
        } else {
            debug!("Wrote health marker file {}", path);
        }
    }

    /// Remove the health marker file so the K8s readiness probe fails.
    fn remove_health_marker(&self) {
        let health_dir = std::env::var("AGNT5_HEALTH_DIR").unwrap_or_else(|_| "/tmp/health".into());
        let path = format!("{}/worker_{}.txt", health_dir, self.config.worker_id);
        if let Err(e) = std::fs::remove_file(&path) {
            // Not an error if the file doesn't exist (e.g., first connect failed before marker was written)
            if e.kind() != std::io::ErrorKind::NotFound {
                warn!("Failed to remove health marker {}: {}", path, e);
            }
        } else {
            debug!("Removed health marker file {}", path);
        }
    }

    /// Send graceful shutdown message
    async fn send_shutdown_message(&self, tx: &flume::Sender<ServiceMessage>) -> Result<()> {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;

        let unregister = UnregisterService {
            reason: "Worker shutdown".to_string(),
            timestamp,
        };

        let service_message = ServiceMessage {
            worker_id: self.config.worker_id.clone(),
            metadata: std::collections::HashMap::new(),
            message_type: Some(crate::pb::service_message::MessageType::UnregisterService(
                unregister,
            )),
        };

        match tx.send_async(service_message).await {
            Ok(_) => {
                info!(
                    "Sent graceful shutdown message for worker {}",
                    self.config.worker_id
                );
                // Give a moment for the message to be processed
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                Ok(())
            }
            Err(e) => {
                debug!(
                    "Failed to send shutdown message for worker {}: {}",
                    self.config.worker_id, e
                );
                Err(crate::error::SdkError::Connection {
                    message: format!("Shutdown message failed: {}", e),
                    code: crate::error::ErrorCode::ConnectionFailed,
                    source: None,
                })
            }
        }
    }
}

fn is_terminal_worker_response(event_type: &str) -> bool {
    matches!(
        event_type,
        "run.completed" | "run.failed" | "run.paused" | "workflow.paused"
    )
}

fn is_cancelled_worker_response(service_message: &ServiceMessage) -> bool {
    matches!(
        &service_message.message_type,
        Some(crate::pb::service_message::MessageType::FunctionResponse(resp))
            if resp.event_type == "run.cancelled"
    )
}

#[cfg(test)]
mod tests {
    use super::{
        current_time_ms, is_registration_env_var, set_dev_source_metadata,
        spawn_active_lease_renewal, HeldLease, LeaseRenewalSender, RunAttempts,
        WorkerSessionSource, DEV_SOURCE_ENV, DEV_SOURCE_METADATA, PARKED_COMPLETE_JOB_ATTEMPTS,
        PARKED_COMPLETE_JOB_GIVE_UP_AFTER, PARKED_COMPLETE_JOB_MAX_RETRY_DELAY,
        PARKED_COMPLETION_RETRY,
    };
    use crate::pb::{LeaseRenewalOutcome, RenewJobLeaseRequest, RenewJobLeaseResponse};
    use std::sync::Arc;

    #[test]
    fn dev_run_start_uses_only_the_worker_source() {
        let metadata = HashMap::from([(DEV_SOURCE_METADATA.into(), "from-invocation".into())]);
        for (source, expected) in [
            (None, None),
            (Some(""), None),
            (Some("loaded-source"), Some("loaded-source")),
        ] {
            let mut metadata = metadata.clone();
            set_dev_source_metadata(&mut metadata, source.map(str::to_owned));
            assert_eq!(
                metadata.get(DEV_SOURCE_METADATA).map(String::as_str),
                expected
            );
        }
    }

    #[test]
    fn dev_source_is_excluded_from_registration_metadata() {
        assert!(!is_registration_env_var(DEV_SOURCE_ENV));
        assert!(is_registration_env_var("AGNT5_WORKER_ID"));
    }

    use super::{
        activation_definition_configs, active_lease_danger_retry_ms,
        active_lease_renew_interval_ms, active_lease_renew_interval_with_jitter_ms,
        any_deployment_artifact_sha256, await_checkpoint_ack,
        canonical_activation_component_config, classify_parked_worker_session_registration_failure,
        complete_job_request_from_polled_completion, complete_job_with_retry, complete_polled_job,
        deployment_artifact_sha256, durable_suspension_service_message,
        effective_activation_artifact_sha256, is_cancelled_worker_response,
        is_parked_worker_session_registration_rejection, is_terminal_worker_response,
        is_worker_session_refresh_required_error, negotiated_slot_scaling_hint,
        parked_hint_spawn_count, parked_ramp_spawn_count, parked_runtime_service_response,
        parked_supervisor_spawn_count, parked_worker_session_was_refreshed,
        polled_job_completion_from_service_message, polled_job_suspension_request,
        record_groups_by_run, require_engine_endpoint, resolve_engine_endpoint,
        retryable_uncommitted_records_in_reverse, runtime_message_from_job_assignment,
        stamp_activation_dispatch_metadata, stamp_dispatch_mode,
        stamp_execution_authority_metadata, stamp_negotiated_protocol_capabilities,
        stamp_protocol_capability, stamp_session_capabilities, step_state_recovery_off_requested,
        take_correlation_ids, try_retire_parked_slot, uncommitted_records_in_reverse,
        valid_activation_artifact_sha256, wait_for_parked_run_events_flush,
        with_binding_protocol_capabilities, worker_capabilities,
        worker_protocol_capabilities_for_metadata, ActiveLeaseAuthority, ActiveLeaseSession,
        AppendGroupProgress, CompleteJobSender, EntityStateSender, ParkedSlotEvent,
        ParkedWorkerSessionRegistration, ParkedWorkerSessionRegistrationFailure, RunFlushLocks,
        ServerSlotScalingGate, ServerSlotScalingHint, StepStateRecoveryNotice, Worker,
        WorkerConfig, WorkerSlotPhaseSnapshot, WorkerSlotPhases, DEPLOYMENT_ARTIFACT_DOMAIN,
    };
    use crate::error::{ErrorCode, SdkError};
    use crate::journal_queue::{JournalEventMessage, JournalEventQueue, JournalQueueConfig};
    use crate::pb::{
        dispatch_component_response, runtime_message, runtime_service_request,
        runtime_service_response, service_message, CompleteJobRequest, CompleteJobResponse,
        DispatchComponentResponse, EntityStateLoadRequest, EntityStateSaveRequest,
        GetEntityStateRequest, GetEntityStateResponse, JobAssignment, PutEntityStateRequest,
        PutEntityStateResponse, RuntimeServiceRequest, RuntimeServiceResponse, ServiceMessage,
        SlotScalingDecision, SlotScalingHint, WorkerMode,
    };
    use sha2::{Digest as _, Sha256};
    use std::collections::{HashMap, VecDeque};
    use std::time::Duration;

    struct ScriptedCompleteJobSender {
        outcomes: VecDeque<crate::error::Result<CompleteJobResponse>>,
        requests: Vec<CompleteJobRequest>,
    }

    /// Hands out the next session in the list each time one is refused.
    struct ScriptedSession {
        sessions: Vec<String>,
        at: std::sync::atomic::AtomicUsize,
    }

    impl ScriptedSession {
        fn new(sessions: &[&str]) -> Self {
            Self {
                sessions: sessions.iter().map(|id| id.to_string()).collect(),
                at: std::sync::atomic::AtomicUsize::new(0),
            }
        }
    }

    #[async_trait::async_trait]
    impl WorkerSessionSource for ScriptedSession {
        async fn current(&self) -> String {
            self.sessions[self.at.load(std::sync::atomic::Ordering::SeqCst)].clone()
        }

        async fn refresh(&self, observed: &str) -> bool {
            let at = self.at.load(std::sync::atomic::Ordering::SeqCst);
            if self.sessions[at] == observed && at + 1 < self.sessions.len() {
                self.at.store(at + 1, std::sync::atomic::Ordering::SeqCst);
            }
            self.current().await != observed
        }
    }

    /// A runtime that knows one live session: it takes calls under that one
    /// and refuses the rest, as it does once a session's token has expired.
    struct OneLiveSession {
        live: &'static str,
        completions: Vec<String>,
        renewals: Arc<std::sync::Mutex<Vec<String>>>,
    }

    #[async_trait::async_trait]
    impl CompleteJobSender for OneLiveSession {
        async fn send_complete_job(
            &mut self,
            request: CompleteJobRequest,
        ) -> crate::error::Result<CompleteJobResponse> {
            self.completions.push(request.worker_session_id.clone());
            if request.worker_session_id == self.live {
                return Ok(CompleteJobResponse {
                    acknowledged: true,
                    ..Default::default()
                });
            }
            Err(SdkError::Connection {
                message: "CompleteJob failed: status: PermissionDenied, message: \"worker session is not active\""
                    .to_string(),
                code: ErrorCode::ConnectionFailed,
                source: None,
            })
        }
    }

    #[async_trait::async_trait]
    impl LeaseRenewalSender for OneLiveSession {
        async fn send_lease_renewal(
            &mut self,
            request: RenewJobLeaseRequest,
        ) -> crate::error::Result<RenewJobLeaseResponse> {
            let renewed = request.worker_session_id == self.live;
            self.renewals
                .lock()
                .unwrap()
                .push(request.worker_session_id);
            Ok(RenewJobLeaseResponse {
                renewed,
                lease_expires_at_ms: if renewed {
                    current_time_ms() + 60_000
                } else {
                    0
                },
                outcome: if renewed {
                    LeaseRenewalOutcome::Renewed
                } else {
                    LeaseRenewalOutcome::SessionInactive
                } as i32,
                run_lease: String::new(),
            })
        }
    }

    fn held(attempts: &RunAttempts) -> HeldLease<'_> {
        HeldLease::new(attempts, "run-1", "lease-7")
    }

    fn unavailable() -> SdkError {
        SdkError::Connection {
            message: "partition has no leader".to_string(),
            code: ErrorCode::ConnectionFailed,
            source: None,
        }
    }

    fn refusal(code: tonic::Code, message: &str) -> SdkError {
        SdkError::Rejected {
            operation: "CompleteJob".to_string(),
            code: ErrorCode::StaleAuthority,
            status: Box::new(tonic::Status::new(code, message)),
        }
    }

    /// Sends one result to a runtime that answers `outcomes` in turn, then
    /// `unavailable`. Returns the outcome, and how many times it was sent.
    async fn deliver(
        outcomes: Vec<crate::error::Result<CompleteJobResponse>>,
        revoked: &RunAttempts,
    ) -> (crate::error::Result<()>, Vec<CompleteJobRequest>) {
        struct Runtime(
            VecDeque<crate::error::Result<CompleteJobResponse>>,
            Vec<CompleteJobRequest>,
        );
        #[async_trait::async_trait]
        impl CompleteJobSender for Runtime {
            async fn send_complete_job(
                &mut self,
                request: CompleteJobRequest,
            ) -> crate::error::Result<CompleteJobResponse> {
                self.1.push(request);
                self.0.pop_front().unwrap_or_else(|| Err(unavailable()))
            }
        }
        let mut runtime = Runtime(outcomes.into(), Vec::new());
        let outcome = complete_job_with_retry(
            &mut runtime,
            &CompleteJobRequest {
                job_id: "run-1".to_string(),
                lease_id: "lease-7".to_string(),
                attempt: Some(0),
                output_data: b"done".to_vec(),
                ..Default::default()
            },
            &ScriptedSession::new(&["session-1"]),
            &held(revoked),
            &PARKED_COMPLETION_RETRY,
        )
        .await;
        (outcome, runtime.1)
    }

    #[tokio::test(start_paused = true)]
    async fn a_result_is_sent_unchanged_until_the_runtime_can_take_it() {
        let mut outcomes: Vec<_> = (0..20).map(|_| Err(unavailable())).collect();
        outcomes.push(Ok(CompleteJobResponse {
            acknowledged: true,
            ..Default::default()
        }));
        let started = tokio::time::Instant::now();
        let (outcome, sent) = deliver(outcomes, &Default::default()).await;
        outcome.expect("the result is delivered once the runtime is back");
        assert_eq!(sent.len(), 21);
        assert!(sent.iter().all(|request| *request == sent[0]));
        // Twenty tries at the first pause would take two seconds.
        assert!(started.elapsed() > Duration::from_secs(20));
    }

    #[tokio::test(start_paused = true)]
    async fn a_result_is_not_sent_after_its_lease_is_lost() {
        let revoked = RunAttempts::default();
        let lose_lease = {
            let revoked = revoked.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(10)).await;
                revoked.revoke("run-1", "lease-7");
            })
        };
        let started = tokio::time::Instant::now();
        let (outcome, sent) = deliver(Vec::new(), &revoked).await;
        lose_lease.await.unwrap();
        assert!(outcome.is_err());
        assert!(sent.len() > PARKED_COMPLETE_JOB_ATTEMPTS);
        assert!(started.elapsed() <= Duration::from_secs(10) + PARKED_COMPLETE_JOB_MAX_RETRY_DELAY);
    }

    #[tokio::test(start_paused = true)]
    async fn a_result_the_runtime_decided_against_is_sent_once() {
        for error in [
            refusal(
                tonic::Code::FailedPrecondition,
                "lease fence mismatch for run run-1: lease was released (timeout)",
            ),
            refusal(tonic::Code::AlreadyExists, "the run has another outcome"),
        ] {
            let (outcome, sent) = deliver(vec![Err(error)], &Default::default()).await;
            assert!(matches!(outcome, Err(SdkError::Rejected { .. })));
            assert_eq!(sent.len(), 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_refusal_that_may_pass_gets_three_tries() {
        let refused = || Err(refusal(tonic::Code::PermissionDenied, "not this worker's"));
        let (outcome, sent) = deliver(
            vec![refused(), refused(), refused(), refused()],
            &Default::default(),
        )
        .await;
        assert!(matches!(outcome, Err(SdkError::Rejected { .. })));
        assert_eq!(sent.len(), 3);
    }

    /// Sends one result to a runtime that gives `refusals` in turn, then takes
    /// it, but only under the worker's second session. Returns the outcome and
    /// the session each try went out under.
    async fn deliver_past(refusals: &[&'static str]) -> (crate::error::Result<()>, Vec<String>) {
        struct Runtime(VecDeque<&'static str>, Vec<String>);
        #[async_trait::async_trait]
        impl CompleteJobSender for Runtime {
            async fn send_complete_job(
                &mut self,
                request: CompleteJobRequest,
            ) -> crate::error::Result<CompleteJobResponse> {
                self.1.push(request.worker_session_id.clone());
                let message = match self.0.pop_front() {
                    Some(message) => message,
                    None if request.worker_session_id != "session-2" => SESSION_INACTIVE,
                    None => {
                        return Ok(CompleteJobResponse {
                            acknowledged: true,
                            ..Default::default()
                        })
                    }
                };
                Err(refusal(tonic::Code::PermissionDenied, message))
            }
        }
        let mut runtime = Runtime(refusals.iter().copied().collect(), Vec::new());
        let outcome = complete_job_with_retry(
            &mut runtime,
            &CompleteJobRequest {
                job_id: "run-1".to_string(),
                ..Default::default()
            },
            &ScriptedSession::new(&["session-1", "session-2"]),
            &held(&Default::default()),
            &PARKED_COMPLETION_RETRY,
        )
        .await;
        (outcome, runtime.1)
    }

    const SESSION_INACTIVE: &str = "worker session is not active";
    const ROUTE_MOVED: &str = "worker session does not own this project/deployment lease";

    /// The first three are what a runtime node answered for four finished runs
    /// while it stopped. Every result was dropped, and the runs failed.
    #[tokio::test(start_paused = true)]
    async fn a_result_refused_by_a_stopping_node_goes_out_under_a_new_session() {
        for refusals in [
            &[SESSION_INACTIVE, SESSION_INACTIVE, SESSION_INACTIVE][..],
            &[ROUTE_MOVED, ROUTE_MOVED, SESSION_INACTIVE],
            &[ROUTE_MOVED, SESSION_INACTIVE, SESSION_INACTIVE],
            &[ROUTE_MOVED; 5],
        ] {
            let (outcome, sessions) = deliver_past(refusals).await;
            outcome.unwrap_or_else(|error| panic!("lost after {refusals:?}: {error}"));
            assert_eq!(sessions.len(), refusals.len() + 1, "{refusals:?}");
            assert_eq!(sessions[0], "session-1");
            assert!(
                sessions[1..].iter().all(|session| session == "session-2"),
                "{refusals:?} was retried under {sessions:?}"
            );
        }
    }

    /// The runtime checks the worker's route before it checks who holds the
    /// lease, so a worker that lost the lease can be told its route moved
    /// first. The new session gets it to the lease check, which is final.
    #[tokio::test(start_paused = true)]
    async fn a_moved_route_does_not_hide_that_another_worker_has_the_lease() {
        let (outcome, sent) = deliver(
            vec![
                Err(refusal(tonic::Code::PermissionDenied, ROUTE_MOVED)),
                Err(refusal(
                    tonic::Code::FailedPrecondition,
                    "lease fence mismatch for run run-1: lease was released (timeout)",
                )),
            ],
            &Default::default(),
        )
        .await;
        assert!(matches!(outcome, Err(SdkError::Rejected { .. })));
        assert_eq!(sent.len(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_moved_route_is_not_retried_once_the_lease_is_lost() {
        let revoked = RunAttempts::default();
        revoked.revoke("run-1", "lease-7");
        let refused = || Err(refusal(tonic::Code::PermissionDenied, ROUTE_MOVED));
        let (outcome, sent) = deliver(vec![refused(), refused()], &revoked).await;
        assert!(outcome.is_err());
        assert_eq!(sent.len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_result_the_runtime_never_takes_gives_its_slot_back() {
        let started = tokio::time::Instant::now();
        let (outcome, _) = deliver(Vec::new(), &Default::default()).await;
        assert!(outcome.is_err());
        assert!(
            started.elapsed()
                <= PARKED_COMPLETE_JOB_GIVE_UP_AFTER + PARKED_COMPLETE_JOB_MAX_RETRY_DELAY
        );
    }

    /// A renewal nobody answers must not keep a run alive past its lease.
    #[tokio::test]
    async fn an_unanswered_renewal_ends_with_the_lease() {
        struct Silent;
        #[async_trait::async_trait]
        impl LeaseRenewalSender for Silent {
            async fn send_lease_renewal(
                &mut self,
                _: RenewJobLeaseRequest,
            ) -> crate::error::Result<RenewJobLeaseResponse> {
                std::future::pending().await
            }
        }
        let revoked = RunAttempts::default();
        let (_stop, stop_rx) = tokio::sync::oneshot::channel();
        let task = spawn_active_lease_renewal(
            Silent,
            ActiveLeaseAuthority {
                worker_id: "worker-1".into(),
                project_id: "project-1".into(),
                deployment_id: "deployment-1".into(),
                run_id: "run-1".into(),
                lease_id: "lease-7".into(),
                attempt: 0,
                lease_timeout_ms: 300,
                lease_expires_at_ms: current_time_ms() + 300,
                session: ActiveLeaseSession::Pull(Arc::new(ScriptedSession::new(&["session-1"]))),
            },
            revoked.clone(),
            Default::default(),
            stop_rx,
        )
        .expect("a leased run is renewed");
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .expect("the renewal outlived the lease")
            .unwrap();
        assert!(revoked.is_revoked("run-1", "lease-7"));
    }

    #[tokio::test(start_paused = true)]
    async fn a_result_waits_behind_its_events_while_the_runtime_cannot_take_them() {
        let queue = JournalEventQueue::new(JournalQueueConfig::default());
        queue
            .push(JournalEventMessage {
                run_id: "run-1".to_string(),
                event_type: "function.completed".to_string(),
                ..Default::default()
            })
            .unwrap();
        let runtime_back = {
            let queue = queue.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(20)).await;
                queue.drain_run_events("run-1");
            })
        };
        assert!(
            wait_for_parked_run_events_flush(
                &queue,
                &RunFlushLocks::default(),
                "run-1",
                &held(&Default::default()),
            )
            .await,
            "the result was dropped while its lease was still held"
        );
        runtime_back.await.unwrap();
    }

    #[tokio::test]
    async fn a_completion_refused_under_an_expired_session_goes_again_under_the_new_one() {
        let mut runtime = OneLiveSession {
            live: "session-2",
            completions: Vec::new(),
            renewals: Default::default(),
        };
        let request = CompleteJobRequest {
            job_id: "run-1".to_string(),
            lease_id: "lease-7".to_string(),
            worker_session_id: "session-1".to_string(),
            attempt: Some(0),
            ..Default::default()
        };
        complete_polled_job(
            &mut runtime,
            request,
            &ScriptedSession::new(&["session-1", "session-2"]),
            &held(&Default::default()),
        )
        .await
        .expect("the run's result is accepted under the worker's new session");
        assert_eq!(runtime.completions, ["session-1", "session-2"]);
    }

    /// Renews a lease of `lease_ms` for a worker holding `sessions` in turn,
    /// and returns the sessions it renewed under and whether the run stopped.
    async fn renew_for(sessions: &[&str], lease_ms: i64, watch: Duration) -> (Vec<String>, bool) {
        let renewals: Arc<std::sync::Mutex<Vec<String>>> = Default::default();
        let revoked = RunAttempts::default();
        let (stop, stop_rx) = tokio::sync::oneshot::channel();
        let task = spawn_active_lease_renewal(
            OneLiveSession {
                live: "session-2",
                completions: Vec::new(),
                renewals: renewals.clone(),
            },
            ActiveLeaseAuthority {
                worker_id: "worker-1".into(),
                project_id: "project-1".into(),
                deployment_id: "deployment-1".into(),
                run_id: "run-1".into(),
                lease_id: "lease-7".into(),
                attempt: 0,
                lease_timeout_ms: lease_ms,
                lease_expires_at_ms: current_time_ms() + lease_ms,
                session: ActiveLeaseSession::Pull(Arc::new(ScriptedSession::new(sessions))),
            },
            revoked.clone(),
            Default::default(),
            stop_rx,
        )
        .expect("a leased run is renewed");
        tokio::time::sleep(watch).await;
        let stopped = revoked.is_revoked("run-1", "lease-7");
        let _ = stop.send(());
        let _ = task.await;
        let sent = renewals.lock().unwrap().clone();
        (sent, stopped)
    }

    #[tokio::test]
    async fn a_renewal_refused_under_an_expired_session_keeps_the_run_going() {
        let (sent, stopped) =
            renew_for(&["session-1", "session-2"], 400, Duration::from_millis(600)).await;
        assert!(
            !stopped,
            "the run was stopped while its lease was still held"
        );
        assert_eq!(sent[..2], ["session-1", "session-2"]);
    }

    #[tokio::test]
    async fn a_runtime_that_refuses_every_new_session_is_not_asked_without_a_pause() {
        let refused: Vec<String> = (1..200).map(|n| format!("refused-{n}")).collect();
        let mut sessions: Vec<&str> = refused.iter().map(String::as_str).collect();
        sessions.push("session-2");
        let (sent, stopped) = renew_for(&sessions, 500, Duration::from_millis(900)).await;
        assert!(stopped, "a run must not outlive its lease");
        assert!(sent.len() <= 12, "{} renewals in one lease", sent.len());
    }

    #[tokio::test]
    async fn a_renewal_replaces_the_runs_signed_lease() {
        struct Signs;
        #[async_trait::async_trait]
        impl LeaseRenewalSender for Signs {
            async fn send_lease_renewal(
                &mut self,
                _: RenewJobLeaseRequest,
            ) -> crate::error::Result<RenewJobLeaseResponse> {
                Ok(RenewJobLeaseResponse {
                    renewed: true,
                    lease_expires_at_ms: current_time_ms() + 300,
                    run_lease: "renewed-proof".into(),
                    ..Default::default()
                })
            }
        }
        let run = "renewal-replaces-run";
        let _held = crate::credential_broker::hold_run_lease(run, "lease-7", "first-proof".into());
        let (stop, stop_rx) = tokio::sync::oneshot::channel();
        let task = spawn_active_lease_renewal(
            Signs,
            ActiveLeaseAuthority {
                worker_id: "worker-1".into(),
                project_id: "project-1".into(),
                deployment_id: "deployment-1".into(),
                run_id: run.into(),
                lease_id: "lease-7".into(),
                attempt: 0,
                lease_timeout_ms: 300,
                lease_expires_at_ms: current_time_ms() + 300,
                session: ActiveLeaseSession::Pull(Arc::new(ScriptedSession::new(&["session-1"]))),
            },
            Default::default(),
            Default::default(),
            stop_rx,
        )
        .expect("a leased run is renewed");
        tokio::time::timeout(Duration::from_secs(2), async {
            while crate::credential_broker::run_lease(run).as_deref() != Some("renewed-proof") {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the renewal's signed lease was not kept");
        let _ = stop.send(());
        task.await.unwrap();
    }

    /// Registering a new session can stall for longer than the lease has left.
    #[tokio::test]
    async fn a_stalled_session_refresh_does_not_keep_a_run_past_its_lease() {
        struct StalledRefresh;
        #[async_trait::async_trait]
        impl WorkerSessionSource for StalledRefresh {
            async fn current(&self) -> String {
                "session-1".to_string()
            }

            async fn refresh(&self, _: &str) -> bool {
                std::future::pending().await
            }
        }
        let revoked = RunAttempts::default();
        let (_stop, stop_rx) = tokio::sync::oneshot::channel();
        let task = spawn_active_lease_renewal(
            OneLiveSession {
                live: "session-2",
                completions: Vec::new(),
                renewals: Default::default(),
            },
            ActiveLeaseAuthority {
                worker_id: "worker-1".into(),
                project_id: "project-1".into(),
                deployment_id: "deployment-1".into(),
                run_id: "run-1".into(),
                lease_id: "lease-7".into(),
                attempt: 0,
                lease_timeout_ms: 300,
                lease_expires_at_ms: current_time_ms() + 300,
                session: ActiveLeaseSession::Pull(Arc::new(StalledRefresh)),
            },
            revoked.clone(),
            Default::default(),
            stop_rx,
        )
        .expect("a leased run is renewed");
        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .expect("the refresh outlived the lease")
            .unwrap();
        assert!(revoked.is_revoked("run-1", "lease-7"));
    }

    #[tokio::test]
    async fn a_run_whose_session_cannot_be_replaced_stops_when_its_lease_ends() {
        let (sent, stopped) = renew_for(&["session-1"], 200, Duration::from_millis(500)).await;
        assert!(stopped, "a run must not outlive its lease");
        assert!(sent.iter().all(|session| session == "session-1"));
    }

    #[derive(Default)]
    struct RecordingEntityStateSender {
        /// Calls under any other session are refused, when this is set.
        live_session: Option<String>,
        /// Every save fails with this, when it is set.
        save_error: Option<String>,
        get_requests: Vec<GetEntityStateRequest>,
        put_requests: Vec<PutEntityStateRequest>,
    }

    #[async_trait::async_trait]
    impl EntityStateSender for RecordingEntityStateSender {
        async fn send_get_entity_state(
            &mut self,
            request: GetEntityStateRequest,
        ) -> crate::error::Result<GetEntityStateResponse> {
            let session = request.worker_session_id.clone();
            self.get_requests.push(request);
            if self
                .live_session
                .as_ref()
                .is_some_and(|live| *live != session)
            {
                return Err(SdkError::Internal(
                    "worker session is not active".to_string(),
                ));
            }
            Ok(GetEntityStateResponse {
                found: false,
                state_json: Vec::new(),
                version: 0,
            })
        }

        async fn send_put_entity_state(
            &mut self,
            request: PutEntityStateRequest,
        ) -> crate::error::Result<PutEntityStateResponse> {
            let session = request.worker_session_id.clone();
            self.put_requests.push(request);
            if let Some(error) = &self.save_error {
                return Err(SdkError::Internal(error.clone()));
            }
            if self
                .live_session
                .as_ref()
                .is_some_and(|live| *live != session)
            {
                return Err(SdkError::Internal(
                    "worker session is not active".to_string(),
                ));
            }
            Ok(PutEntityStateResponse { new_version: 4 })
        }
    }

    #[async_trait::async_trait]
    impl CompleteJobSender for ScriptedCompleteJobSender {
        async fn send_complete_job(
            &mut self,
            request: CompleteJobRequest,
        ) -> crate::error::Result<CompleteJobResponse> {
            self.requests.push(request);
            self.outcomes
                .pop_front()
                .unwrap_or_else(|| Err(SdkError::Internal("missing scripted outcome".to_string())))
        }
    }

    #[tokio::test]
    async fn checkpoint_ack_timeout_fails_closed_with_unknown_outcome() {
        let error = await_checkpoint_ack(
            std::future::pending::<()>(),
            0,
            "Engine.Append",
            "run-1",
            "workflow.step.completed",
            7,
        )
        .await
        .expect_err("checkpoint acknowledgement timeout must fail closed");

        match error {
            SdkError::Timeout {
                message,
                operation,
                duration_ms,
            } => {
                assert_eq!(operation, "Engine.Append");
                assert_eq!(duration_ms, Some(0));
                assert!(message.contains("run_id=run-1"));
                assert!(message.contains("event_type=workflow.step.completed"));
                assert!(message.contains("seq=7"));
                assert!(message.contains("persistence outcome is unknown"));
            }
            other => panic!("expected typed timeout error, got {other:?}"),
        }
    }

    #[test]
    fn external_discovery_selects_pull_without_changing_local_worker_mode() {
        for value in [None, Some("pull"), Some("push")] {
            assert_eq!(super::connected_worker_mode(value, true), WorkerMode::Pull);
        }
        assert_eq!(
            super::connected_worker_mode(Some("push"), false),
            WorkerMode::Push
        );
        assert_eq!(super::connected_worker_mode(None, false), WorkerMode::Pull);
    }

    #[test]
    fn discovered_authority_reaches_prebootstrap_worker_clones_and_overrides_request_scope() {
        let config = WorkerConfig::new(
            "svc".to_string(),
            "1.0.0".to_string(),
            "standalone".to_string(),
        );
        let worker = Worker::new(
            config,
            Vec::new(),
            HashMap::from([
                ("project_id".to_string(), "stale-project".to_string()),
                ("deployment_id".to_string(), "stale-deployment".to_string()),
            ]),
        );
        // Language bindings clone the Worker before the first coordinator
        // connection performs external discovery.
        let checkpoint_worker = worker.clone();

        worker.retain_connection_authority(HashMap::from([
            ("project_id".to_string(), "discovered-project".to_string()),
            (
                "environment_id".to_string(),
                "discovered-environment".to_string(),
            ),
            (
                "deployment_id".to_string(),
                "discovered-deployment".to_string(),
            ),
            (
                "worker_pool_id".to_string(),
                "discovered-worker-pool".to_string(),
            ),
        ]));

        let conflicting_event_metadata = HashMap::from([(
            "project_id".to_string(),
            "request-supplied-project".to_string(),
        )]);
        assert_eq!(
            checkpoint_worker
                .routing_value_for_metadata("project_id", &conflicting_event_metadata,),
            Some("discovered-project".to_string()),
            "authenticated discovery must bind every checkpoint to its project"
        );

        let effective = checkpoint_worker.effective_metadata();
        assert_eq!(effective.get("project_id").unwrap(), "discovered-project");
        assert_eq!(
            effective.get("environment_id").unwrap(),
            "discovered-environment"
        );
        assert_eq!(
            effective.get("deployment_id").unwrap(),
            "discovered-deployment"
        );
        assert_eq!(
            effective.get("worker_pool_id").unwrap(),
            "discovered-worker-pool"
        );
        assert_eq!(
            checkpoint_worker
                .deployment_id_for_request("request-supplied-deployment", &HashMap::new(),),
            "discovered-deployment"
        );
    }

    #[test]
    fn local_worker_preserves_typed_deployment_authority() {
        let config = WorkerConfig::new(
            "svc".to_string(),
            "1.0.0".to_string(),
            "standalone".to_string(),
        );
        let worker = Worker::new(
            config,
            Vec::new(),
            HashMap::from([(
                "deployment_id".to_string(),
                "worker-metadata-deployment".to_string(),
            )]),
        );

        assert_eq!(
            worker.deployment_id_for_request("typed-deployment", &HashMap::new()),
            "typed-deployment"
        );
    }

    #[tokio::test]
    async fn checkpoint_ack_timeout_wrapper_preserves_completed_and_inner_error_outcomes() {
        let result = await_checkpoint_ack(
            async { Ok::<_, SdkError>(42) },
            100,
            "ExecutionEngine.WriteCheckpoint",
            "run-1",
            "run.completed",
            8,
        )
        .await
        .expect("completed future should not time out");

        assert_eq!(result.expect("inner result should be unchanged"), 42);

        let result = await_checkpoint_ack(
            async { Err::<(), _>(SdkError::Internal("append rejected".to_string())) },
            100,
            "Engine.Append",
            "run-1",
            "run.completed",
            9,
        )
        .await
        .expect("completed future should not time out");

        assert!(matches!(
            result,
            Err(SdkError::Internal(message)) if message == "append rejected"
        ));
    }

    #[tokio::test]
    async fn active_push_lease_request_carries_complete_authority_tuple() {
        let authority = ActiveLeaseAuthority {
            worker_id: "worker-1".to_string(),
            project_id: "project-1".to_string(),
            deployment_id: "deployment-1".to_string(),
            run_id: "run-1".to_string(),
            lease_id: "lease-1".to_string(),
            attempt: 3,
            lease_timeout_ms: 120_000,
            lease_expires_at_ms: 200_000,
            session: ActiveLeaseSession::Push,
        };

        let request = authority.renewal_request().await;

        assert_eq!(request.worker_id, "worker-1");
        assert!(request.worker_session_id.is_empty());
        assert_eq!(request.project_id, "project-1");
        assert_eq!(request.deployment_id, "deployment-1");
        assert_eq!(request.run_id, "run-1");
        assert_eq!(request.lease_id, "lease-1");
        assert_eq!(request.attempt, Some(3));
        assert_eq!(request.mode, WorkerMode::Push as i32);
    }

    #[tokio::test]
    async fn revoked_execution_suppresses_late_push_response() {
        let config = WorkerConfig::new(
            "svc".to_string(),
            "1.0.0".to_string(),
            "standalone".to_string(),
        );
        let worker = Worker::new(config, Vec::new(), HashMap::new());
        worker.attempts.revoke("run-1", "lease-stale");
        let (tx, rx) = flume::bounded(1);
        let message = ServiceMessage {
            worker_id: "worker-1".to_string(),
            metadata: HashMap::new(),
            message_type: Some(service_message::MessageType::FunctionResponse(
                DispatchComponentResponse {
                    invocation_id: "run-1".to_string(),
                    success: true,
                    event_type: "run.completed".to_string(),
                    lease_id: "lease-stale".to_string(),
                    ..Default::default()
                },
            )),
        };

        worker
            .forward_worker_response(message, false, &tx)
            .await
            .unwrap();

        assert!(rx.try_recv().is_err());
        assert!(worker.attempts.is_revoked("run-1", ""));
    }

    #[tokio::test]
    async fn a_replaced_attempts_late_push_response_leaves_the_new_attempt() {
        let config = WorkerConfig::new(
            "svc".to_string(),
            "1.0.0".to_string(),
            "standalone".to_string(),
        );
        let worker = Worker::new(config, Vec::new(), HashMap::new());
        worker.attempts.grant("run-1", "lease-0");
        let (_first, _) = worker.attempts.enter("run-1", "lease-0");
        worker.attempts.grant("run-1", "lease-1");
        let (_second, _) = worker.attempts.enter("run-1", "lease-1");
        worker
            .pending_lease_ids
            .lock()
            .unwrap()
            .insert("run-1".to_string(), "lease-1".to_string());
        let (tx, rx) = flume::bounded(1);
        let response = |lease: &str| ServiceMessage {
            message_type: Some(service_message::MessageType::FunctionResponse(
                DispatchComponentResponse {
                    invocation_id: "run-1".to_string(),
                    success: true,
                    event_type: "run.completed".to_string(),
                    // A language SDK may name the lease only here.
                    metadata: HashMap::from([("lease_id".to_string(), lease.to_string())]),
                    ..Default::default()
                },
            )),
            ..Default::default()
        };

        worker
            .forward_worker_response(response("lease-0"), false, &tx)
            .await
            .unwrap();
        assert!(rx.try_recv().is_err(), "the old attempt answered the run");

        worker
            .forward_worker_response(response("lease-1"), false, &tx)
            .await
            .unwrap();
        let Some(service_message::MessageType::FunctionResponse(sent)) =
            rx.try_recv().unwrap().message_type
        else {
            panic!("expected the new attempt's response");
        };
        assert_eq!(sent.lease_id, "lease-1");
    }

    /// Some dispatches, such as a built-in scorer's, are answered without going
    /// through the pool, so sending the result has to end the attempt.
    #[tokio::test]
    async fn a_sent_push_result_ends_the_attempt() {
        let config = WorkerConfig::new(
            "svc".to_string(),
            "1.0.0".to_string(),
            "standalone".to_string(),
        );
        let worker = Worker::new(config, Vec::new(), HashMap::new());
        worker.attempts.grant("run-1", "lease-1");
        let (tx, _rx) = flume::bounded(1);
        let message = ServiceMessage {
            message_type: Some(service_message::MessageType::FunctionResponse(
                DispatchComponentResponse {
                    invocation_id: "run-1".to_string(),
                    event_type: "run.completed".to_string(),
                    lease_id: "lease-1".to_string(),
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        worker
            .forward_worker_response(message, false, &tx)
            .await
            .unwrap();
        assert!(!worker.attempts.is_replaced("run-1", "lease-0"));
    }

    #[test]
    fn authority_revocation_invokes_language_cancel_hook() {
        let config = WorkerConfig::new(
            "svc".to_string(),
            "1.0.0".to_string(),
            "standalone".to_string(),
        );
        let worker = Worker::new(config, Vec::new(), HashMap::new());
        let cancelled = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let cancelled_by_hook = cancelled.clone();
        worker.set_cancel_hook(move |run_id| {
            assert_eq!(run_id, "run-1");
            cancelled_by_hook.store(true, std::sync::atomic::Ordering::SeqCst);
        });

        super::revoke_execution_authority(
            "run-1",
            "lease-1",
            &worker.attempts,
            &worker.cancel_hook,
        );

        assert!(cancelled.load(std::sync::atomic::Ordering::SeqCst));
        assert!(worker.attempts.is_revoked("run-1", ""));
    }

    #[test]
    fn paused_worker_responses_are_terminal() {
        for event_type in ["run.paused", "workflow.paused"] {
            assert!(is_terminal_worker_response(event_type));
        }
        assert!(!is_terminal_worker_response("run.cancelled"));
        assert!(!is_terminal_worker_response("output.delta"));
    }

    #[test]
    fn a_committed_approval_wait_ends_the_job_without_a_completion() {
        let response = |event_type: &str, wait_id: &str| ServiceMessage {
            message_type: Some(crate::pb::service_message::MessageType::FunctionResponse(
                DispatchComponentResponse {
                    success: true,
                    event_type: event_type.to_string(),
                    metadata: HashMap::from([(
                        super::APPROVAL_WAIT_ID_METADATA.to_string(),
                        wait_id.to_string(),
                    )]),
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        assert!(super::is_committed_approval_wait_response(&response(
            "workflow.paused",
            "wait-1"
        )));
        // A person's pause of a workflow still completes the job with its
        // pause; only a wait the worker committed ends without one.
        assert!(!super::is_committed_approval_wait_response(&response(
            "workflow.paused",
            ""
        )));
        assert!(!super::is_committed_approval_wait_response(&response(
            "run.completed",
            "wait-1"
        )));
    }

    #[test]
    fn cancelled_worker_response_is_consumed_without_completion() {
        let message = ServiceMessage {
            message_type: Some(crate::pb::service_message::MessageType::FunctionResponse(
                DispatchComponentResponse {
                    event_type: "run.cancelled".to_string(),
                    ..Default::default()
                },
            )),
            ..Default::default()
        };

        assert!(is_cancelled_worker_response(&message));
        assert!(polled_job_completion_from_service_message(
            &message,
            "run-1",
            "lease-1",
            1,
            &HashMap::new(),
        )
        .is_none());
    }

    #[test]
    fn push_dispatch_mode_overrides_caller_metadata() {
        let mut message = crate::pb::RuntimeMessage {
            message_data: Some(runtime_message::MessageData::DispatchComponent(
                crate::pb::DispatchComponentRequest {
                    metadata: HashMap::from([("dispatch_mode".to_string(), "pull".to_string())]),
                    ..Default::default()
                },
            )),
            ..Default::default()
        };

        stamp_dispatch_mode(&mut message, "push");

        let Some(runtime_message::MessageData::DispatchComponent(request)) = message.message_data
        else {
            panic!("dispatch request");
        };
        assert_eq!(
            request.metadata.get("dispatch_mode").map(String::as_str),
            Some("push")
        );
    }

    #[test]
    fn execution_authority_metadata_overrides_caller_values() {
        let mut message = crate::pb::RuntimeMessage {
            message_data: Some(runtime_message::MessageData::DispatchComponent(
                crate::pb::DispatchComponentRequest {
                    lease_id: "lease-7".to_string(),
                    attempt: 7,
                    metadata: HashMap::from([
                        ("dispatch_mode".to_string(), "push".to_string()),
                        ("worker_id".to_string(), "forged-worker".to_string()),
                        ("lease_id".to_string(), "forged-lease".to_string()),
                        ("lease_attempt".to_string(), "99".to_string()),
                    ]),
                    ..Default::default()
                },
            )),
            ..Default::default()
        };

        stamp_execution_authority_metadata(&mut message, "worker-1", "session-1", "pull");

        let Some(runtime_message::MessageData::DispatchComponent(request)) = message.message_data
        else {
            panic!("dispatch request");
        };
        assert_eq!(
            request.metadata.get("dispatch_mode").map(String::as_str),
            Some("pull")
        );
        assert_eq!(
            request.metadata.get("worker_id").map(String::as_str),
            Some("worker-1")
        );
        assert_eq!(
            request
                .metadata
                .get("worker_session_id")
                .map(String::as_str),
            Some("session-1")
        );
        assert_eq!(
            request.metadata.get("lease_id").map(String::as_str),
            Some("lease-7")
        );
        assert_eq!(
            request.metadata.get("lease_attempt").map(String::as_str),
            Some("7")
        );
    }

    #[test]
    fn activation_component_config_is_canonical_and_sorted() {
        assert_eq!(
            canonical_activation_component_config(&HashMap::from([
                ("z".to_string(), "last".to_string()),
                ("a".to_string(), "first\nline".to_string()),
            ])),
            r#"["object",[["a",["string","first\nline"]],["z",["string","last"]]]]"#
        );
    }

    #[test]
    fn activation_artifact_identity_accepts_exactly_32_encoded_bytes() {
        assert!(valid_activation_artifact_sha256(
            "6161616161616161616161616161616161616161616161616161616161616161"
        ));
        assert!(valid_activation_artifact_sha256(
            "YWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWE="
        ));
        assert!(!valid_activation_artifact_sha256("6161"));
        assert!(!valid_activation_artifact_sha256("not-a-digest"));
    }

    #[test]
    fn deployment_artifact_identity_is_domain_separated_and_canonical() {
        assert_eq!(
            hex::encode(
                deployment_artifact_sha256("01234567-89AB-CDEF-0123-456789ABCDEF").unwrap()
            ),
            "c51344c186e74ccb1ce5b5f6122362285d9dd3a4b125d442280de1dcacae8c9f"
        );
        assert!(deployment_artifact_sha256("not-a-deployment-id").is_none());
    }

    #[test]
    fn negotiated_activation_metadata_uses_typed_dispatch_authority() {
        let mut message = crate::pb::RuntimeMessage {
            message_data: Some(runtime_message::MessageData::DispatchComponent(
                crate::pb::DispatchComponentRequest {
                    invocation_id: "run-1".to_string(),
                    component_name: "workflow".to_string(),
                    lease_id: "lease-1".to_string(),
                    metadata: HashMap::from([
                        (
                            "run_authority".to_string(),
                            "runtime-run-authority".to_string(),
                        ),
                        ("lease_authority".to_string(), "previous-lease".to_string()),
                        (
                            "activation_artifact_sha256".to_string(),
                            "c51344c186e74ccb1ce5b5f6122362285d9dd3a4b125d442280de1dcacae8c9f"
                                .to_string(),
                        ),
                    ]),
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        let components = vec![crate::pb::ComponentInfo {
            name: "workflow".to_string(),
            config: HashMap::from([("model".to_string(), "gpt-5".to_string())]),
            ..Default::default()
        }];

        stamp_activation_dispatch_metadata(
            &mut message,
            "worker-1",
            "session-1",
            "1.2.3",
            &HashMap::from([
                ("project_id".to_string(), "project-1".to_string()),
                (
                    "activation_artifact_sha256".to_string(),
                    "c51344c186e74ccb1ce5b5f6122362285d9dd3a4b125d442280de1dcacae8c9f".to_string(),
                ),
            ]),
            &activation_definition_configs(&components),
        )
        .unwrap();

        let Some(runtime_message::MessageData::DispatchComponent(request)) = message.message_data
        else {
            panic!("dispatch request");
        };
        assert_eq!(
            request
                .metadata
                .get(crate::client::DURABLE_ACTIVATION_V1_CAPABILITY)
                .map(String::as_str),
            Some("true")
        );
        assert_eq!(
            request
                .metadata
                .get("worker_session_id")
                .map(String::as_str),
            Some("session-1")
        );
        assert_eq!(
            request.metadata.get("lease_id").map(String::as_str),
            Some("lease-1")
        );
        assert_eq!(
            request.metadata.get("run_authority").map(String::as_str),
            Some("runtime-run-authority")
        );
        assert_eq!(
            request.metadata.get("lease_authority").map(String::as_str),
            Some("lease-1")
        );
        assert_eq!(
            request
                .metadata
                .get("activation_definition_config")
                .map(String::as_str),
            Some(r#"["object",[["model",["string","gpt-5"]]]]"#)
        );
        assert_eq!(
            request
                .metadata
                .get("activation_artifact_sha256")
                .map(String::as_str),
            Some("c51344c186e74ccb1ce5b5f6122362285d9dd3a4b125d442280de1dcacae8c9f")
        );
    }

    #[test]
    fn artifact_identity_is_derived_from_any_deployment_id_when_not_configured() {
        let uuid = "01234567-89AB-CDEF-0123-456789ABCDEF";
        // A UUID derives exactly what the control plane would configure.
        assert_eq!(
            any_deployment_artifact_sha256(uuid),
            deployment_artifact_sha256(uuid)
        );
        // A self-hosted deployment ID is hashed as given, domain-separated.
        let local = any_deployment_artifact_sha256("local").expect("non-empty id");
        let mut expected = Sha256::new();
        expected.update(DEPLOYMENT_ARTIFACT_DOMAIN);
        expected.update(b"local");
        assert_eq!(local, <[u8; 32]>::from(expected.finalize()));
        assert!(any_deployment_artifact_sha256("  ").is_none());

        let metadata = HashMap::from([("deployment_id".to_string(), "local".to_string())]);
        assert_eq!(
            effective_activation_artifact_sha256(&metadata),
            Some(hex::encode(local))
        );
    }

    #[test]
    fn artifact_identity_is_derived_as_every_sdk_derives_it() {
        let vector: serde_json::Value = serde_json::from_str(include_str!(
            "../test-fixtures/activation/deployment-artifact-v1.json"
        ))
        .expect("vector");
        assert_eq!(
            vector["domain"].as_str().map(str::as_bytes),
            Some(super::DEPLOYMENT_ARTIFACT_DOMAIN.as_ref())
        );
        let cases = vector["cases"].as_array().expect("cases");
        assert!(!cases.is_empty());
        for case in cases {
            let deployment_id = case["deployment_id"].as_str().expect("deployment_id");
            assert_eq!(
                super::any_deployment_artifact_sha256(deployment_id).map(hex::encode),
                case["artifact_sha256"].as_str().map(str::to_string),
                "{}",
                case["name"]
            );
            assert_eq!(
                super::deployment_artifact_sha256(deployment_id.trim()).is_some(),
                case["is_uuid"].as_bool().expect("is_uuid"),
                "{}",
                case["name"]
            );
        }
    }

    #[test]
    fn a_worker_that_cannot_use_durable_steps_says_why_and_how_to_fix_it() {
        const DEPLOYMENT: &str = "01234567-89ab-cdef-0123-456789abcdef";
        let configured = |artifact: &str| {
            HashMap::from([
                ("deployment_id".to_string(), DEPLOYMENT.to_string()),
                (
                    "activation_artifact_sha256".to_string(),
                    artifact.to_string(),
                ),
            ])
        };
        for (metadata, mode_allows, wanted) in [
            (
                HashMap::from([("deployment_id".to_string(), DEPLOYMENT.to_string())]),
                false,
                ["turned off", "AGNT5_DURABLE_ACTIVATION_MODE"],
            ),
            (
                configured(&"00".repeat(32)),
                true,
                ["does not match", "unset AGNT5_ACTIVATION_ARTIFACT_SHA256"],
            ),
            (
                configured("not-a-hash"),
                true,
                ["not a SHA-256", "unset AGNT5_ACTIVATION_ARTIFACT_SHA256"],
            ),
            (
                HashMap::new(),
                true,
                ["no deployment", "set AGNT5_DEPLOYMENT_ID"],
            ),
        ] {
            let refusal = super::durable_steps_refusal(&metadata, mode_allows);
            for text in wanted {
                assert!(refusal.contains(text), "{refusal:?} does not say {text:?}");
            }
        }
    }

    #[test]
    fn a_dispatch_carries_only_this_sessions_refusal() {
        let stamped = |refusal: Option<&str>| {
            let mut message = crate::pb::RuntimeMessage {
                message_data: Some(runtime_message::MessageData::DispatchComponent(
                    crate::pb::DispatchComponentRequest {
                        metadata: HashMap::from([(
                            "durable_activation_unavailable".to_string(),
                            "from the caller".to_string(),
                        )]),
                        ..Default::default()
                    },
                )),
                ..Default::default()
            };
            stamp_session_capabilities(&mut message, |_| false, false, refusal.map(str::to_string));
            let Some(runtime_message::MessageData::DispatchComponent(request)) =
                message.message_data
            else {
                panic!("dispatch request");
            };
            request
                .metadata
                .get("durable_activation_unavailable")
                .cloned()
        };
        assert_eq!(stamped(Some("the cause")).as_deref(), Some("the cause"));
        assert_eq!(stamped(None), None);
    }

    #[test]
    fn configured_artifact_identity_wins_over_the_derived_one() {
        let metadata = HashMap::from([
            ("deployment_id".to_string(), "local".to_string()),
            ("activation_artifact_sha256".to_string(), "22".repeat(32)),
        ]);
        assert_eq!(
            effective_activation_artifact_sha256(&metadata),
            Some("22".repeat(32))
        );
    }

    #[test]
    fn self_hosted_deployment_keeps_durable_activation() {
        let metadata = HashMap::from([("deployment_id".to_string(), "local".to_string())]);
        let config = WorkerConfig::new("svc".into(), "v1".into(), "function".into());
        let (supported, _required) =
            worker_protocol_capabilities_for_metadata(&metadata, &config).expect("capabilities");
        let (default_supported, _) = crate::client::worker_protocol_capabilities();
        if default_supported
            .iter()
            .any(|capability| capability == crate::client::DURABLE_ACTIVATION_V1_CAPABILITY)
        {
            assert!(supported
                .iter()
                .any(|capability| capability == crate::client::DURABLE_ACTIVATION_V1_CAPABILITY));
        }
    }

    #[test]
    fn negotiated_activation_rejects_worker_artifact_mismatch() {
        let mut message = crate::pb::RuntimeMessage {
            message_data: Some(runtime_message::MessageData::DispatchComponent(
                crate::pb::DispatchComponentRequest {
                    invocation_id: "run-1".to_string(),
                    component_name: "workflow".to_string(),
                    lease_id: "lease-1".to_string(),
                    metadata: HashMap::from([(
                        "activation_artifact_sha256".to_string(),
                        "00".repeat(32),
                    )]),
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        let error = stamp_activation_dispatch_metadata(
            &mut message,
            "worker-1",
            "session-1",
            "1.2.3",
            &HashMap::from([("activation_artifact_sha256".to_string(), "11".repeat(32))]),
            &HashMap::new(),
        )
        .expect_err("mismatched worker code must not execute a pinned run");
        assert!(matches!(
            error,
            SdkError::Activation {
                code: ErrorCode::NondeterministicReplay,
                ..
            }
        ));
    }

    #[test]
    fn negotiated_suspension_capability_is_visible_to_language_handlers() {
        let mut message = crate::pb::RuntimeMessage {
            message_data: Some(runtime_message::MessageData::DispatchComponent(
                crate::pb::DispatchComponentRequest::default(),
            )),
            ..Default::default()
        };
        stamp_protocol_capability(
            &mut message,
            crate::client::DURABLE_SUSPENSION_V1_CAPABILITY,
        );
        let Some(runtime_message::MessageData::DispatchComponent(request)) = message.message_data
        else {
            panic!("dispatch request");
        };
        assert_eq!(
            request
                .metadata
                .get(crate::client::DURABLE_SUSPENSION_V1_CAPABILITY)
                .map(String::as_str),
            Some("true")
        );
    }

    #[test]
    fn only_a_binding_that_opts_in_advertises_the_tool_policy() {
        let metadata = HashMap::from([("deployment_id".to_string(), "local".to_string())]);
        let mut config = WorkerConfig::new("svc".into(), "v1".into(), "function".into());
        let (without, _) =
            worker_protocol_capabilities_for_metadata(&metadata, &config).expect("capabilities");
        assert!(!without
            .iter()
            .any(|capability| capability == crate::client::TOOL_POLICY_V1_CAPABILITY));
        config.tool_policy_v1 = true;
        let (with, required) =
            worker_protocol_capabilities_for_metadata(&metadata, &config).expect("capabilities");
        let durable = with
            .iter()
            .any(|capability| capability == crate::client::DURABLE_ACTIVATION_V1_CAPABILITY);
        assert_eq!(
            with.iter()
                .any(|capability| capability == crate::client::TOOL_POLICY_V1_CAPABILITY),
            durable,
            "advertised exactly when durable activation is"
        );
        assert!(!required
            .iter()
            .any(|capability| capability == crate::client::TOOL_POLICY_V1_CAPABILITY));
        assert!(!WorkerConfig::new("svc".into(), "v1".into(), "function".into()).tool_policy_v1);
    }

    #[test]
    fn only_a_binding_that_opts_in_advertises_injected_faults() {
        let name = crate::client::INJECTED_FAULTS_V1_CAPABILITY;
        let durable = || {
            (
                vec![crate::client::DURABLE_ACTIVATION_V1_CAPABILITY.to_string()],
                Vec::new(),
            )
        };
        let mut config = WorkerConfig::new("svc".into(), "v1".into(), "function".into());
        let (supported, _) = with_binding_protocol_capabilities(durable(), &config, false);
        assert!(!advertises(&supported, name), "off unless it opts in");
        config.injected_faults_v1 = true;
        let (supported, required) = with_binding_protocol_capabilities(durable(), &config, false);
        assert!(advertises(&supported, name));
        // A runtime that doesn't know it must still take the worker.
        assert!(!advertises(&required, name));
        let without_durable = (Vec::new(), Vec::new());
        let (supported, _) = with_binding_protocol_capabilities(without_durable, &config, false);
        assert!(!advertises(&supported, name));
    }

    #[test]
    fn negotiated_tool_policy_capability_is_visible_to_language_handlers() {
        let mut message = crate::pb::RuntimeMessage {
            message_data: Some(runtime_message::MessageData::DispatchComponent(
                crate::pb::DispatchComponentRequest::default(),
            )),
            ..Default::default()
        };
        stamp_protocol_capability(&mut message, crate::client::TOOL_POLICY_V1_CAPABILITY);
        let Some(runtime_message::MessageData::DispatchComponent(request)) = message.message_data
        else {
            panic!("dispatch request");
        };
        assert_eq!(
            request.metadata.get("tool_policy_v1").map(String::as_str),
            Some("true")
        );
    }

    fn advertises(capabilities: &[String], capability: &str) -> bool {
        capabilities
            .iter()
            .any(|advertised| advertised == capability)
    }

    #[test]
    fn replay_evidence_is_advertised_only_when_the_binding_and_the_worker_want_it() {
        let name = crate::client::ACTIVATION_REPLAY_EVIDENCE_V1_CAPABILITY;
        let durable = || {
            (
                vec![crate::client::DURABLE_ACTIVATION_V1_CAPABILITY.to_string()],
                Vec::new(),
            )
        };
        let mut config = WorkerConfig::new("svc".into(), "v1".into(), "function".into());
        let (supported, _) = with_binding_protocol_capabilities(durable(), &config, false);
        assert!(
            !advertises(&supported, name),
            "off unless the binding opts in"
        );

        config.activation_replay_evidence_v1 = true;
        let (supported, required) = with_binding_protocol_capabilities(durable(), &config, false);
        assert!(advertises(&supported, name));
        assert!(
            !advertises(&required, name),
            "a runtime without it would refuse the worker"
        );

        let (supported, _) = with_binding_protocol_capabilities(durable(), &config, true);
        assert!(
            !advertises(&supported, name),
            "AGNT5_STEP_STATE_RECOVERY=off"
        );

        let (supported, _) =
            with_binding_protocol_capabilities((Vec::new(), Vec::new()), &config, false);
        assert!(!advertises(&supported, name), "needs durable steps");
    }

    #[test]
    fn step_state_recovery_is_turned_off_only_by_off() {
        for value in ["off", " OFF "] {
            assert!(step_state_recovery_off_requested(Some(value)), "{value}");
        }
        for value in [None, Some(""), Some("on"), Some("true")] {
            assert!(!step_state_recovery_off_requested(value), "{value:?}");
        }
    }

    #[test]
    fn a_dispatch_says_replay_evidence_only_when_this_session_negotiated_it() {
        // A caller can put any key in a run's metadata. This one must come
        // from the session: a runtime that didn't offer the capability would
        // show what a step recorded in the run's public events.
        let key = "activation_replay_evidence_v1";
        let from_caller = [(key, "true")];
        let stamped = |granted: &[&str]| {
            dispatch_metadata_after_session_stamping(&from_caller, granted, false)
                .get(key)
                .cloned()
        };
        assert_eq!(stamped(WRITES_AND_DURABLE), None);
        assert_eq!(
            stamped(&[crate::client::ACTIVATION_REPLAY_EVIDENCE_V1_CAPABILITY]),
            None,
            "a session without durable steps records nothing"
        );
        assert_eq!(
            stamped(&[
                crate::client::DURABLE_ACTIVATION_V1_CAPABILITY,
                crate::client::ACTIVATION_REPLAY_EVIDENCE_V1_CAPABILITY,
            ])
            .as_deref(),
            Some("true")
        );
    }

    #[test]
    fn a_worker_whose_state_cannot_come_back_says_so_once() {
        let warning = |workflows, wanted, off, negotiated| {
            StepStateRecoveryNotice::new(workflows, wanted, off).take(negotiated)
        };
        assert_eq!(warning(true, true, false, true), None);
        assert_eq!(warning(false, true, false, false), None, "no workflows");
        assert_eq!(warning(true, false, false, false), None, "not this binding");
        assert!(warning(true, true, false, false)
            .expect("the runtime doesn't offer it")
            .contains("runtime"));
        assert!(warning(true, true, true, false)
            .expect("the worker turned it off")
            .contains("AGNT5_STEP_STATE_RECOVERY"));

        // Workers register again every hour and after each lost connection.
        let notice = StepStateRecoveryNotice::new(true, true, false);
        assert!(notice.clone().take(false).is_some());
        assert_eq!(notice.take(false), None);
    }

    #[test]
    fn step_scoped_questions_are_off_unless_the_binding_opts_in() {
        let config = WorkerConfig::new("svc".into(), "v1".into(), "function".into());
        assert!(!config.step_scoped_questions_v1);
        let metadata = HashMap::from([("deployment_id".to_string(), "local".to_string())]);
        let (supported, required) =
            worker_protocol_capabilities_for_metadata(&metadata, &config).expect("capabilities");
        let name = crate::client::STEP_SCOPED_QUESTIONS_V1_CAPABILITY;
        assert!(advertises(
            &supported,
            crate::client::DURABLE_ACTIVATION_V1_CAPABILITY
        ));
        assert!(!advertises(&supported, name) && !advertises(&required, name));
    }

    #[test]
    fn step_scoped_questions_are_advertised_only_with_durable_activation() {
        let mut config = WorkerConfig::new("svc".into(), "v1".into(), "function".into());
        config.step_scoped_questions_v1 = true;
        let name = crate::client::STEP_SCOPED_QUESTIONS_V1_CAPABILITY;

        let durable = (
            vec![crate::client::DURABLE_ACTIVATION_V1_CAPABILITY.to_string()],
            Vec::new(),
        );
        let (supported, required) = with_binding_protocol_capabilities(durable, &config, false);
        assert!(advertises(&supported, name));
        assert!(
            !advertises(&required, name),
            "a runtime without it would refuse the worker"
        );

        let (supported, required) =
            with_binding_protocol_capabilities((Vec::new(), Vec::new()), &config, false);
        assert!(!advertises(&supported, name) && !advertises(&required, name));
    }

    #[test]
    fn resume_state_by_reference_is_off_unless_the_binding_opts_in() {
        let config = WorkerConfig::new("svc".into(), "v1".into(), "function".into());
        assert!(!config.resume_state_by_reference_v1);
        let metadata = HashMap::from([("deployment_id".to_string(), "local".to_string())]);
        let (supported, required) =
            worker_protocol_capabilities_for_metadata(&metadata, &config).expect("capabilities");
        assert!(advertises(
            &supported,
            crate::client::DURABLE_ACTIVATION_V1_CAPABILITY
        ));
        assert!(!advertises(
            &supported,
            crate::client::RESUME_STATE_BY_REFERENCE_V1_CAPABILITY
        ));
        assert!(!advertises(
            &required,
            crate::client::RESUME_STATE_BY_REFERENCE_V1_CAPABILITY
        ));
    }

    #[test]
    fn resume_state_by_reference_is_advertised_only_with_durable_activation() {
        let mut config = WorkerConfig::new("svc".into(), "v1".into(), "function".into());
        config.resume_state_by_reference_v1 = true;

        let durable = (
            vec![crate::client::DURABLE_ACTIVATION_V1_CAPABILITY.to_string()],
            Vec::new(),
        );
        let (supported, required) = with_binding_protocol_capabilities(durable, &config, false);
        assert!(advertises(
            &supported,
            crate::client::RESUME_STATE_BY_REFERENCE_V1_CAPABILITY
        ));
        assert!(!advertises(
            &required,
            crate::client::RESUME_STATE_BY_REFERENCE_V1_CAPABILITY
        ));

        // With durable activation off, completed steps don't replay from the
        // runtime, so the worker must not claim it can resume without them.
        let (supported, _) =
            with_binding_protocol_capabilities((Vec::new(), Vec::new()), &config, false);
        assert!(!advertises(
            &supported,
            crate::client::RESUME_STATE_BY_REFERENCE_V1_CAPABILITY
        ));
    }

    #[test]
    fn binding_opt_ins_are_independent() {
        let durable = || {
            (
                vec![crate::client::DURABLE_ACTIVATION_V1_CAPABILITY.to_string()],
                Vec::new(),
            )
        };
        let mut config = WorkerConfig::new("svc".into(), "v1".into(), "function".into());
        config.tool_policy_v1 = true;
        let (supported, _) = with_binding_protocol_capabilities(durable(), &config, false);
        assert!(advertises(
            &supported,
            crate::client::TOOL_POLICY_V1_CAPABILITY
        ));
        assert!(!advertises(
            &supported,
            crate::client::RESUME_STATE_BY_REFERENCE_V1_CAPABILITY
        ));

        config.tool_policy_v1 = false;
        config.resume_state_by_reference_v1 = true;
        let (supported, _) = with_binding_protocol_capabilities(durable(), &config, false);
        assert!(!advertises(
            &supported,
            crate::client::TOOL_POLICY_V1_CAPABILITY
        ));
        assert!(advertises(
            &supported,
            crate::client::RESUME_STATE_BY_REFERENCE_V1_CAPABILITY
        ));
    }

    fn dispatch_metadata_after_stamping(granted: &[&str]) -> HashMap<String, String> {
        let mut message = crate::pb::RuntimeMessage {
            message_data: Some(runtime_message::MessageData::DispatchComponent(
                crate::pb::DispatchComponentRequest::default(),
            )),
            ..Default::default()
        };
        stamp_negotiated_protocol_capabilities(&mut message, |capability| {
            granted.contains(&capability)
        });
        let Some(runtime_message::MessageData::DispatchComponent(request)) = message.message_data
        else {
            panic!("dispatch request");
        };
        request.metadata
    }

    #[test]
    fn granted_resume_state_by_reference_is_stamped_on_dispatch() {
        // The push and pull dispatch paths both stamp through
        // stamp_negotiated_protocol_capabilities.
        let metadata = dispatch_metadata_after_stamping(&[
            crate::client::DURABLE_SUSPENSION_V1_CAPABILITY,
            crate::client::RESUME_STATE_BY_REFERENCE_V1_CAPABILITY,
        ]);
        assert_eq!(
            metadata
                .get("resume_state_by_reference_v1")
                .map(String::as_str),
            Some("true")
        );
        assert_eq!(
            metadata.get("durable_suspension_v1").map(String::as_str),
            Some("true")
        );
        assert!(!metadata.contains_key("tool_policy_v1"));
    }

    /// The metadata of a dispatch after the stamping both dispatch paths do:
    /// the pull path passes the assignment's mark, the push path `false`.
    fn dispatch_metadata_after_session_stamping(
        incoming: &[(&str, &str)],
        granted: &[&str],
        assignment_has_nothing_recorded: bool,
    ) -> HashMap<String, String> {
        let mut message = crate::pb::RuntimeMessage {
            message_data: Some(runtime_message::MessageData::DispatchComponent(
                crate::pb::DispatchComponentRequest {
                    metadata: incoming
                        .iter()
                        .map(|(key, value)| (key.to_string(), value.to_string()))
                        .collect(),
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        stamp_session_capabilities(
            &mut message,
            |capability| granted.contains(&capability),
            assignment_has_nothing_recorded,
            None,
        );
        let Some(runtime_message::MessageData::DispatchComponent(request)) = message.message_data
        else {
            panic!("dispatch request");
        };
        request.metadata
    }

    const WRITES_AND_DURABLE: &[&str] = &[
        crate::client::ACTIVATION_WRITES_V1_CAPABILITY,
        crate::client::DURABLE_ACTIVATION_V1_CAPABILITY,
    ];

    fn write_keys(metadata: &HashMap<String, String>) -> (Option<String>, Option<String>) {
        (
            metadata.get("activation_writes_v1").cloned(),
            metadata.get("activations_recorded").cloned(),
        )
    }

    #[test]
    fn step_writes_are_stamped_only_for_this_session_and_assignment() {
        // The pull path: the dispatch already carries durable_activation_v1
        // from stamp_activation_dispatch_metadata.
        let durable = [("durable_activation_v1", "true")];
        let pulled = |granted: &[&str], marked| {
            write_keys(&dispatch_metadata_after_session_stamping(
                &durable, granted, marked,
            ))
        };
        assert_eq!(
            pulled(WRITES_AND_DURABLE, true),
            (Some("true".into()), Some("none".into()))
        );
        assert_eq!(
            pulled(&[crate::client::DURABLE_ACTIVATION_V1_CAPABILITY], true),
            (None, Some("none".into()))
        );
        assert_eq!(pulled(WRITES_AND_DURABLE, false), (None, None));
    }

    #[test]
    fn step_writes_need_the_negotiated_durable_capability_not_the_runs_metadata() {
        // A session that negotiated step writes but not durable activation
        // gets a dispatch whose durable_activation_v1 came from the run's own
        // metadata, not from this worker. It must not turn writes on.
        let metadata = dispatch_metadata_after_session_stamping(
            &[("durable_activation_v1", "true")],
            &[crate::client::ACTIVATION_WRITES_V1_CAPABILITY],
            true,
        );
        assert_eq!(write_keys(&metadata), (None, Some("none".into())));
    }

    #[test]
    fn a_pushed_dispatch_never_writes_steps() {
        // The push path passes no assignment mark, so even a session that
        // negotiated everything strips the keys a caller put in the run's
        // metadata and stamps neither.
        let metadata = dispatch_metadata_after_session_stamping(
            &[
                ("durable_activation_v1", "true"),
                ("activation_writes_v1", "true"),
                ("activations_recorded", "none"),
            ],
            WRITES_AND_DURABLE,
            false,
        );
        assert_eq!(write_keys(&metadata), (None, None));
    }

    #[test]
    fn step_write_keys_in_run_metadata_are_stripped() {
        // A caller that put either key in a run's metadata must not send a
        // run down the one-write path: neither this session nor this
        // assignment said so.
        let metadata = dispatch_metadata_after_session_stamping(
            &[
                ("durable_activation_v1", "true"),
                ("activation_writes_v1", "true"),
                ("activations_recorded", "none"),
            ],
            &[],
            false,
        );
        assert_eq!(write_keys(&metadata), (None, None));
        // A negotiated session still needs this assignment's mark.
        let metadata = dispatch_metadata_after_session_stamping(
            &[
                ("durable_activation_v1", "true"),
                ("activations_recorded", "none"),
            ],
            WRITES_AND_DURABLE,
            false,
        );
        assert_eq!(write_keys(&metadata), (None, None));
        // And the capability is not one stamped with the others.
        assert!(!dispatch_metadata_after_stamping(&[
            crate::client::ACTIVATION_WRITES_V1_CAPABILITY
        ])
        .contains_key("activation_writes_v1"));
    }

    #[test]
    fn resume_state_by_reference_is_not_stamped_unless_granted() {
        let metadata =
            dispatch_metadata_after_stamping(&[crate::client::DURABLE_SUSPENSION_V1_CAPABILITY]);
        assert!(!metadata.contains_key("resume_state_by_reference_v1"));
        assert_eq!(
            metadata.get("durable_suspension_v1").map(String::as_str),
            Some("true")
        );
    }

    #[test]
    fn durable_engine_records_are_grouped_by_run_without_reordering_each_run() {
        let records = vec![
            crate::pb::Record {
                run_id: "run-a".into(),
                event_type: "a-1".into(),
                ..Default::default()
            },
            crate::pb::Record {
                run_id: "run-b".into(),
                event_type: "b-1".into(),
                ..Default::default()
            },
            crate::pb::Record {
                run_id: "run-a".into(),
                event_type: "a-2".into(),
                ..Default::default()
            },
        ];

        assert_eq!(record_groups_by_run(&records), vec![vec![0, 2], vec![1]]);
    }

    #[test]
    fn durable_engine_partial_group_failure_requeues_only_unacknowledged_records() {
        let mut progress = AppendGroupProgress::new(4);
        progress.acknowledge(&[0, 2], 2);
        let (_error, committed, written) =
            progress.failure(SdkError::Internal("run-b failed".to_string()));

        assert_eq!(committed, vec![true, false, true, false]);
        assert_eq!(written, 2);
        assert_eq!(
            uncommitted_records_in_reverse(vec![0, 1, 2, 3], &committed),
            vec![3, 1]
        );
    }

    #[test]
    fn permanent_engine_rejection_does_not_requeue_uncommitted_records() {
        let error = crate::client::engine_append_status_error(
            "Engine AppendBatch",
            tonic::Status::failed_precondition(
                "worker lifecycle mutation rejected: run_not_active",
            ),
        );

        assert!(
            retryable_uncommitted_records_in_reverse(vec![0, 1], &[false, false], &error,)
                .is_empty()
        );
    }

    #[test]
    fn transient_engine_rejection_requeues_uncommitted_records() {
        let error = crate::client::engine_append_status_error(
            "Engine AppendBatch",
            tonic::Status::unavailable("runtime unavailable"),
        );

        assert_eq!(
            retryable_uncommitted_records_in_reverse(vec![0, 1], &[false, false], &error),
            vec![1, 0]
        );
    }

    #[test]
    fn partition_handoff_precondition_requeues_uncommitted_records() {
        let error = crate::client::engine_append_status_error(
            "Engine AppendBatch",
            tonic::Status::failed_precondition("stale epoch on forward: 162 < 163"),
        );

        assert_eq!(
            retryable_uncommitted_records_in_reverse(vec![0, 1], &[false, false], &error),
            vec![1, 0]
        );
    }

    #[test]
    fn worker_mode_defaults_to_pull_and_preserves_explicit_push() {
        for value in [None, Some(""), Some("pull"), Some("PULL")] {
            assert_eq!(super::resolve_worker_mode(value), WorkerMode::Pull);
        }
        for value in [Some("push"), Some("PUSH")] {
            assert_eq!(super::resolve_worker_mode(value), WorkerMode::Push);
        }
    }

    #[test]
    fn missing_engine_endpoint_derives_supported_combined_runtime_endpoint() {
        assert_eq!(
            resolve_engine_endpoint(None, "http://runtime.example:34182"),
            Some("http://runtime.example:34182".to_string())
        );
    }

    #[test]
    fn explicitly_missing_engine_endpoint_fails_with_actionable_configuration_error() {
        let config = WorkerConfig {
            engine_endpoint: None,
            ..WorkerConfig::new(
                "svc".to_string(),
                "1.0.0".to_string(),
                "standalone".to_string(),
            )
        };

        let error = require_engine_endpoint(&config).unwrap_err();
        assert!(matches!(
            error,
            SdkError::Configuration {
                field: Some(field),
                ..
            } if field == "AGNT5_ENGINE_URL"
        ));
    }

    #[test]
    fn invalid_engine_endpoint_fails_before_worker_startup() {
        let config = WorkerConfig {
            engine_endpoint: Some("http://[invalid".to_string()),
            ..WorkerConfig::new(
                "svc".to_string(),
                "1.0.0".to_string(),
                "standalone".to_string(),
            )
        };

        let error = require_engine_endpoint(&config).unwrap_err();
        assert!(matches!(
            error,
            SdkError::Configuration {
                field: Some(field),
                ..
            } if field == "AGNT5_ENGINE_URL"
        ));
    }

    #[test]
    fn cleanup_run_tracking_removes_per_run_entries() {
        let config = WorkerConfig::new(
            "svc".to_string(),
            "1.0.0".to_string(),
            "standalone".to_string(),
        );
        let worker = Worker::new(config, Vec::new(), HashMap::new());

        worker
            .pending_lease_ids
            .lock()
            .unwrap()
            .insert("run-1".to_string(), "lease-1".to_string());
        worker
            .pending_lease_ids
            .lock()
            .unwrap()
            .insert("run-2".to_string(), "lease-2".to_string());
        worker
            .streaming_runs
            .lock()
            .unwrap()
            .insert("run-1".to_string(), true);

        worker.cleanup_run_tracking("run-1");

        assert!(!worker
            .pending_lease_ids
            .lock()
            .unwrap()
            .contains_key("run-1"));
        assert!(worker
            .pending_lease_ids
            .lock()
            .unwrap()
            .contains_key("run-2"));
        assert!(!worker.streaming_runs.lock().unwrap().contains_key("run-1"));
    }

    #[test]
    fn cleanup_run_tracking_strips_sub_invocation_suffix_for_streaming_flag() {
        let config = WorkerConfig::new(
            "svc".to_string(),
            "1.0.0".to_string(),
            "standalone".to_string(),
        );
        let worker = Worker::new(config, Vec::new(), HashMap::new());

        // Lease entries are keyed by the full invocation_id; the streaming
        // flag is keyed by the base run_id (before the first ':').
        worker
            .pending_lease_ids
            .lock()
            .unwrap()
            .insert("run-1:0".to_string(), "lease-1".to_string());
        worker
            .streaming_runs
            .lock()
            .unwrap()
            .insert("run-1".to_string(), true);

        worker.cleanup_run_tracking("run-1:0");

        assert!(worker.pending_lease_ids.lock().unwrap().is_empty());
        assert!(worker.streaming_runs.lock().unwrap().is_empty());
    }

    #[test]
    fn job_assignment_conversion_preserves_typed_lease() {
        let job = JobAssignment {
            job_id: "run-1".to_string(),
            run_id: "run-1".to_string(),
            component_id: String::new(),
            component_type: crate::pb::ComponentType::Function as i32,
            component_name: "do_work".to_string(),
            input_data: br#"{"x":1}"#.to_vec(),
            metadata: HashMap::from([
                ("stream_mode".to_string(), "full".to_string()),
                ("deployment_id".to_string(), "dep-1".to_string()),
                ("dispatch_mode".to_string(), "push".to_string()),
                ("lease_id".to_string(), "forged-lease".to_string()),
                ("lease_expires_at_ms".to_string(), "999999999".to_string()),
                ("lease_timeout_ms".to_string(), "1".to_string()),
                ("max_attempts".to_string(), "5".to_string()),
                ("assignment_commit_offset".to_string(), "42".to_string()),
            ]),
            attempt: 2,
            timeout_ms: 0,
            trace_id: "trace-1".to_string(),
            lease_id: "lease-1".to_string(),
            lease_expires_at_ms: 123_456,
            run_lease: String::new(),
        };

        let (
            message,
            is_streaming,
            run_id,
            lease_id,
            attempt,
            renewal_timeout_ms,
            lease_expires_at_ms,
            completion_metadata,
        ) = runtime_message_from_job_assignment(job, 60_000).expect("valid typed assignment");

        assert!(is_streaming);
        assert_eq!(run_id, "run-1");
        assert_eq!(lease_id, "lease-1");
        assert_eq!(attempt, 2);
        assert_eq!(renewal_timeout_ms, 60_000);
        assert_eq!(lease_expires_at_ms, 123_456);
        assert_eq!(
            completion_metadata.get("attempt").map(String::as_str),
            Some("2")
        );
        assert_eq!(
            completion_metadata.get("max_attempts").map(String::as_str),
            Some("5")
        );
        assert_eq!(
            completion_metadata
                .get("assignment_commit_offset")
                .map(String::as_str),
            Some("42")
        );
        match message.message_data {
            Some(runtime_message::MessageData::DispatchComponent(req)) => {
                assert_eq!(req.invocation_id, "run-1");
                assert_eq!(req.component_name, "do_work");
                assert_eq!(req.attempt, 2);
                assert_eq!(req.deployment_id, "dep-1");
                assert_eq!(req.lease_id, "lease-1");
                assert_eq!(
                    req.metadata.get("lease_id").map(String::as_str),
                    Some("lease-1")
                );
                assert_eq!(
                    req.metadata.get("lease_expires_at_ms").map(String::as_str),
                    Some("123456")
                );
                assert_eq!(
                    req.metadata.get("trace_id").map(String::as_str),
                    Some("trace-1")
                );
                assert_eq!(
                    req.metadata.get("dispatch_mode").map(String::as_str),
                    Some("pull")
                );
            }
            other => panic!("expected dispatch component, got {other:?}"),
        }
    }

    #[test]
    fn negative_polled_job_attempt_is_rejected_before_execution() {
        let error = runtime_message_from_job_assignment(
            JobAssignment {
                job_id: "run-negative-attempt".to_string(),
                run_id: "run-negative-attempt".to_string(),
                lease_id: "lease-negative-attempt".to_string(),
                attempt: -1,
                ..Default::default()
            },
            60_000,
        )
        .expect_err("negative attempt must fail closed");

        assert!(error.to_string().contains("negative attempt -1"));
    }

    #[test]
    fn assignment_does_not_fall_back_to_forged_lease_metadata() {
        let error = runtime_message_from_job_assignment(
            JobAssignment {
                job_id: "run-forged-lease".to_string(),
                run_id: "run-forged-lease".to_string(),
                lease_id: String::new(),
                lease_expires_at_ms: 0,
                metadata: HashMap::from([
                    ("lease_id".to_string(), "forged-lease".to_string()),
                    ("lease_expires_at_ms".to_string(), "999999999".to_string()),
                ]),
                ..Default::default()
            },
            60_000,
        )
        .expect_err("typed lease is required before executing user code");

        assert!(error.to_string().contains("no typed lease_id"));
    }

    #[test]
    fn parked_completion_preserves_assignment_attempt_and_lease() {
        let service_message = ServiceMessage {
            message_type: Some(crate::pb::service_message::MessageType::FunctionResponse(
                DispatchComponentResponse {
                    invocation_id: "forged-run:component-0".to_string(),
                    success: true,
                    result: Some(dispatch_component_response::Result::OutputData(
                        br#"{"ok":true}"#.to_vec(),
                    )),
                    metadata: HashMap::from([
                        ("attempt".to_string(), "999".to_string()),
                        ("max_attempts".to_string(), "999".to_string()),
                        ("initial_interval_ms".to_string(), "999".to_string()),
                        ("max_interval_ms".to_string(), "999".to_string()),
                        ("backoff_type".to_string(), "forged".to_string()),
                        ("backoff_multiplier".to_string(), "999".to_string()),
                        ("pause_index".to_string(), "2".to_string()),
                        (
                            "step_events".to_string(),
                            r#"{"0":"Ada","1":"blue"}"#.to_string(),
                        ),
                    ]),
                    event_type: "workflow.paused".to_string(),
                    lease_id: "forged-lease".to_string(),
                    ..Default::default()
                },
            )),
            ..Default::default()
        };

        let completion = polled_job_completion_from_service_message(
            &service_message,
            "run-1",
            "lease-7",
            7,
            &HashMap::from([
                ("attempt".to_string(), "7".to_string()),
                ("max_attempts".to_string(), "5".to_string()),
                ("initial_interval_ms".to_string(), "100".to_string()),
                ("max_interval_ms".to_string(), "1000".to_string()),
                ("backoff_type".to_string(), "exponential".to_string()),
                ("backoff_multiplier".to_string(), "2".to_string()),
                ("assignment_commit_offset".to_string(), "42".to_string()),
            ]),
        )
        .expect("function response should become a fenced completion");

        assert_eq!(completion.job_id, "run-1");
        assert_eq!(completion.lease_id, "lease-7");
        assert_eq!(completion.attempt, 7);
        assert_eq!(completion.event_type, "workflow.paused");
        assert_eq!(
            completion.metadata.get("attempt").map(String::as_str),
            Some("7")
        );
        assert_eq!(
            completion.metadata.get("max_attempts").map(String::as_str),
            Some("5")
        );
        assert_eq!(
            completion
                .metadata
                .get("initial_interval_ms")
                .map(String::as_str),
            Some("100")
        );
        assert_eq!(
            completion
                .metadata
                .get("max_interval_ms")
                .map(String::as_str),
            Some("1000")
        );
        assert_eq!(
            completion.metadata.get("backoff_type").map(String::as_str),
            Some("exponential")
        );
        assert_eq!(
            completion
                .metadata
                .get("backoff_multiplier")
                .map(String::as_str),
            Some("2")
        );
        assert_eq!(
            completion.metadata.get("pause_index").map(String::as_str),
            Some("2")
        );
        assert_eq!(
            completion.metadata.get("step_events").map(String::as_str),
            Some(r#"{"0":"Ada","1":"blue"}"#)
        );
    }

    #[test]
    fn parked_completion_drops_response_retry_policy_missing_from_assignment() {
        let service_message = ServiceMessage {
            message_type: Some(crate::pb::service_message::MessageType::FunctionResponse(
                DispatchComponentResponse {
                    success: false,
                    metadata: HashMap::from([
                        ("attempt".to_string(), "999".to_string()),
                        ("max_attempts".to_string(), "999".to_string()),
                        ("initial_interval_ms".to_string(), "999".to_string()),
                        ("max_interval_ms".to_string(), "999".to_string()),
                        ("backoff_type".to_string(), "forged".to_string()),
                        ("backoff_multiplier".to_string(), "999".to_string()),
                    ]),
                    event_type: "run.failed".to_string(),
                    ..Default::default()
                },
            )),
            ..Default::default()
        };

        let completion = polled_job_completion_from_service_message(
            &service_message,
            "run-1",
            "lease-7",
            7,
            &HashMap::from([("attempt".to_string(), "7".to_string())]),
        )
        .expect("terminal response should become a completion");

        assert_eq!(
            completion.metadata,
            HashMap::from([("attempt".to_string(), "7".to_string())])
        );
    }

    #[test]
    fn parked_completion_builds_authoritative_complete_job_request() {
        let completion = super::PolledJobCompletion {
            job_id: "run-1".to_string(),
            success: false,
            output_data: Vec::new(),
            error_message: "failed".to_string(),
            error_code: "TEST_FAILURE".to_string(),
            event_type: "run.failed".to_string(),
            metadata: HashMap::from([
                ("attempt".to_string(), "7".to_string()),
                ("max_attempts".to_string(), "5".to_string()),
                ("initial_interval_ms".to_string(), "100".to_string()),
                ("max_interval_ms".to_string(), "1000".to_string()),
                ("backoff_type".to_string(), "exponential".to_string()),
                ("backoff_multiplier".to_string(), "2".to_string()),
                ("assignment_commit_offset".to_string(), "42".to_string()),
                (
                    "completion_event_type".to_string(),
                    "forged.event".to_string(),
                ),
            ]),
            lease_id: "lease-7".to_string(),
            attempt: 7,
        };

        let request = complete_job_request_from_polled_completion(
            "worker-1",
            "session-1",
            "project-1",
            completion,
            Vec::new(),
        );

        assert_eq!(request.job_id, "run-1");
        assert_eq!(request.worker_id, "worker-1");
        assert_eq!(request.worker_session_id, "session-1");
        assert_eq!(request.project_id, "project-1");
        assert_eq!(request.lease_id, "lease-7");
        assert_eq!(request.attempt, Some(7));
        assert_eq!(
            request
                .metadata
                .get("completion_event_type")
                .map(String::as_str),
            Some("run.failed")
        );
        for (key, expected) in [
            ("attempt", "7"),
            ("max_attempts", "5"),
            ("initial_interval_ms", "100"),
            ("max_interval_ms", "1000"),
            ("backoff_type", "exponential"),
            ("backoff_multiplier", "2"),
            ("assignment_commit_offset", "42"),
        ] {
            assert_eq!(
                request.metadata.get(key).map(String::as_str),
                Some(expected),
                "unexpected CompleteJob metadata for {key}"
            );
        }
    }

    #[test]
    fn parked_suspension_uses_assignment_owned_project_and_run_scope() {
        let suspension = crate::pb::WorkerSuspension {
            activation_id: "activation-1".into(),
            attempt: 2,
            fence_token: b"fence-2".to_vec(),
            timer_key: "sleep:backoff".into(),
            ready_at_ms: 0,
            input_digest: vec![1; 32],
            definition_digest: vec![2; 32],
            continuation: br#"{"step":2}"#.to_vec(),
            delay_ms: 5_000,
        };
        let response = ServiceMessage {
            worker_id: "worker-1".into(),
            metadata: HashMap::new(),
            message_type: Some(service_message::MessageType::FunctionResponse(
                DispatchComponentResponse {
                    invocation_id: "worker-supplied-run".into(),
                    success: true,
                    result: Some(dispatch_component_response::Result::WorkerSuspension(
                        suspension.clone(),
                    )),
                    ..Default::default()
                },
            )),
        };

        let request = polled_job_suspension_request(&response, "project-1", "run-1")
            .expect("typed suspension");
        assert_eq!(request.project_id, "project-1");
        assert_eq!(request.run_id, "run-1");
        assert_eq!(request.activation_id, suspension.activation_id);
        assert_eq!(request.delay_ms, suspension.delay_ms);
        assert_eq!(request.ready_at_ms, 0);
    }

    #[test]
    fn core_timer_error_maps_to_typed_worker_response() {
        let suspension = crate::pb::WorkerSuspension {
            activation_id: "activation-1".into(),
            attempt: 2,
            fence_token: b"fence-2".to_vec(),
            timer_key: "sleep:sleep_0".into(),
            delay_ms: 5_000,
            ..Default::default()
        };
        let envelope = super::DispatchResponseEnvelope {
            invocation_id: "run-1".into(),
            metadata: HashMap::from([("project_id".into(), "project-1".into())]),
            attempt: 2,
            lease_id: "lease-2".into(),
        };

        let message = durable_suspension_service_message("worker-1", &envelope, suspension.clone());
        assert_eq!(message.worker_id, "worker-1");
        let Some(service_message::MessageType::FunctionResponse(response)) = message.message_type
        else {
            panic!("expected function response");
        };
        assert!(response.success);
        assert_eq!(response.invocation_id, "run-1");
        assert_eq!(response.event_type, "workflow.paused");
        assert_eq!(response.attempt, 2);
        assert_eq!(response.lease_id, "lease-2");
        assert_eq!(
            response.result,
            Some(dispatch_component_response::Result::WorkerSuspension(
                suspension
            ))
        );
    }

    #[tokio::test]
    async fn handler_error_returns_a_fenced_failure_response() {
        for mode in ["push", "pull"] {
            let request = crate::pb::DispatchComponentRequest {
                invocation_id: "run-handler-error".into(),
                component_name: "broken".into(),
                component_type: crate::pb::ComponentType::Function as i32,
                attempt: 2,
                lease_id: "lease-2".into(),
                metadata: HashMap::from([("project_id".into(), "project-1".into())]),
                ..Default::default()
            };
            let message = crate::pb::RuntimeMessage {
                message_data: Some(runtime_message::MessageData::DispatchComponent(request)),
                ..Default::default()
            };
            let (tx, _rx) = flume::unbounded();
            let in_flight = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let message = super::execute_runtime_message_for_response(
                "test-worker",
                "worker-1",
                message,
                tx,
                |_, _| async {
                    Err(SdkError::Other(anyhow::anyhow!(
                        "Python async execution failed: BaseException: escaped"
                    )))
                },
                in_flight.clone(),
                Default::default(),
                mode,
            )
            .await
            .expect("handler error must produce a response");
            assert_eq!(message.worker_id, "worker-1");
            let Some(service_message::MessageType::FunctionResponse(response)) =
                message.message_type
            else {
                panic!("expected function response");
            };
            assert!(!response.success);
            assert_eq!(response.invocation_id, "run-handler-error");
            assert_eq!(response.event_type, "run.failed");
            assert_eq!(response.attempt, 2);
            assert_eq!(response.lease_id, "lease-2");
            assert!(response.error_message.contains("BaseException: escaped"));
            assert_eq!(response.metadata.get("project_id").unwrap(), "project-1");
            assert_eq!(
                response.metadata.get("error_code").unwrap(),
                "HANDLER_ERROR"
            );
            assert_eq!(in_flight.load(std::sync::atomic::Ordering::Relaxed), 0);
        }
    }

    #[test]
    fn parked_nonterminal_response_does_not_complete_assignment() {
        let service_message = ServiceMessage {
            message_type: Some(crate::pb::service_message::MessageType::FunctionResponse(
                DispatchComponentResponse {
                    invocation_id: "run-1".to_string(),
                    success: true,
                    event_type: "output.delta".to_string(),
                    ..Default::default()
                },
            )),
            ..Default::default()
        };

        assert!(polled_job_completion_from_service_message(
            &service_message,
            "run-1",
            "lease-7",
            7,
            &HashMap::new(),
        )
        .is_none());
    }

    #[tokio::test]
    async fn parked_entity_state_load_names_its_run_and_outlives_its_session() {
        let service_message = ServiceMessage {
            message_type: Some(service_message::MessageType::RuntimeService(
                RuntimeServiceRequest {
                    request_id: "state-request-1".to_string(),
                    session_id: String::new(),
                    run_id: "run-1".to_string(),
                    operation: Some(runtime_service_request::Operation::EntityStateLoad(
                        EntityStateLoadRequest {
                            entity_type: "memory".to_string(),
                            entity_key: "kv".to_string(),
                            scope: "user".to_string(),
                            scope_id: "alice".to_string(),
                        },
                    )),
                },
            )),
            ..Default::default()
        };
        for (live, sessions) in [
            ("session-1", vec!["session-1"]),
            ("session-2", vec!["session-1", "session-2"]),
        ] {
            let mut sender = RecordingEntityStateSender {
                live_session: Some(live.to_string()),
                ..Default::default()
            };
            let answer = parked_runtime_service_response(
                &mut sender,
                &service_message,
                "project-1",
                "run-1",
                "worker-1",
                &ScriptedSession::new(&["session-1", "session-2"]),
                "lease-1",
                7,
            )
            .await
            .expect("entity request should be handled inside the parked slot");

            let named: Vec<_> = sender
                .get_requests
                .iter()
                .map(|read| read.worker_session_id.as_str())
                .collect();
            assert_eq!(named, sessions);
            for read in &sender.get_requests {
                assert_eq!(read.run_id, "run-1");
                assert_eq!(read.worker_id, "worker-1");
                assert_eq!(read.lease_id, "lease-1");
                assert_eq!(read.attempt, Some(7));
                assert_eq!(
                    (read.scope.as_str(), read.scope_id.as_str()),
                    ("user", "alice")
                );
            }
            let Some(runtime_message::MessageData::RuntimeServiceResponse(response)) =
                answer.message_data
            else {
                panic!("expected RuntimeServiceResponse");
            };
            assert!(response.success, "{}", response.error_message);
        }
    }

    fn entity_state_save_message() -> ServiceMessage {
        ServiceMessage {
            message_type: Some(service_message::MessageType::RuntimeService(
                RuntimeServiceRequest {
                    request_id: "state-request-1".to_string(),
                    session_id: String::new(),
                    run_id: "run-1".to_string(),
                    operation: Some(runtime_service_request::Operation::EntityStateSave(
                        EntityStateSaveRequest {
                            entity_type: "WorkflowEntity".to_string(),
                            entity_key: "ks_sequential".to_string(),
                            state_json: br#"{"total_steps":2}"#.to_vec(),
                            expected_version: 3,
                            scope: "run".to_string(),
                            scope_id: "run-1".to_string(),
                        },
                    )),
                },
            )),
            ..Default::default()
        }
    }

    /// Save once through a slot whose worker holds `session-1` and gets
    /// `session-2` when it registers again.
    async fn save_with(sender: &mut RecordingEntityStateSender) -> RuntimeServiceResponse {
        let answer = parked_runtime_service_response(
            sender,
            &entity_state_save_message(),
            "project-1",
            "run-1",
            "worker-1",
            &ScriptedSession::new(&["session-1", "session-2"]),
            "lease-1",
            7,
        )
        .await
        .expect("entity request should be handled inside the parked slot");
        let Some(runtime_message::MessageData::RuntimeServiceResponse(response)) =
            answer.message_data
        else {
            panic!("expected RuntimeServiceResponse");
        };
        response
    }

    #[tokio::test]
    async fn parked_entity_state_save_outlives_its_session() {
        let mut sender = RecordingEntityStateSender {
            live_session: Some("session-2".to_string()),
            ..Default::default()
        };
        let response = save_with(&mut sender).await;

        assert!(response.success, "{}", response.error_message);
        assert_eq!(sender.put_requests.len(), 2);
        assert_eq!(sender.put_requests[1].worker_session_id, "session-2");
        // Everything else is the same, so the runtime sees one save, not two.
        let mut first = sender.put_requests[0].clone();
        assert_eq!(first.worker_session_id, "session-1");
        first.worker_session_id = "session-2".to_string();
        assert_eq!(first, sender.put_requests[1]);
    }

    #[tokio::test]
    async fn parked_entity_state_save_is_sent_once_when_its_session_is_live() {
        let mut sender = RecordingEntityStateSender {
            live_session: Some("session-1".to_string()),
            ..Default::default()
        };
        assert!(save_with(&mut sender).await.success);
        assert_eq!(sender.put_requests.len(), 1);
    }

    #[tokio::test]
    async fn parked_entity_state_save_refused_for_another_reason_is_not_repeated() {
        let mut sender = RecordingEntityStateSender {
            save_error: Some("version conflict: expected 3, current 5".to_string()),
            ..Default::default()
        };
        let response = save_with(&mut sender).await;
        assert!(!response.success);
        assert!(response.error_message.contains("version conflict"));
        assert_eq!(sender.put_requests.len(), 1);
    }

    #[tokio::test]
    async fn parked_entity_state_save_becomes_unary_fenced_engine_request() {
        let service_message = entity_state_save_message();
        let mut sender = RecordingEntityStateSender::default();

        let runtime_response = parked_runtime_service_response(
            &mut sender,
            &service_message,
            "project-1",
            "run-1",
            "worker-1",
            &ScriptedSession::new(&["session-1"]),
            "lease-1",
            7,
        )
        .await
        .expect("entity request should be handled inside the parked slot");

        assert_eq!(sender.put_requests.len(), 1);
        let request = &sender.put_requests[0];
        assert_eq!(request.project_id, "project-1");
        assert_eq!(request.run_id, "run-1");
        assert_eq!(request.worker_id, "worker-1");
        assert_eq!(request.worker_session_id, "session-1");
        assert_eq!(request.lease_id, "lease-1");
        assert_eq!(request.attempt, Some(7));
        assert_eq!(request.operation_id, "state-request-1");
        assert_eq!(request.expected_version, 3);

        let runtime_message::MessageData::RuntimeServiceResponse(response) =
            runtime_response.message_data.expect("runtime response")
        else {
            panic!("expected RuntimeServiceResponse");
        };
        assert!(response.success);
        assert_eq!(response.request_id, "state-request-1");
        match response.result {
            Some(runtime_service_response::Result::EntityStateSave(result)) => {
                assert_eq!(result.new_version, 4);
            }
            _ => panic!("expected entity-state save result"),
        }
    }

    #[test]
    fn a_crashed_worker_holds_its_jobs_for_a_minute_by_default() {
        use super::{active_lease_renew_interval_ms, claim_timeout_ms_from};
        assert_eq!(claim_timeout_ms_from(None), 60_000);
        assert_eq!(claim_timeout_ms_from(Some("not-a-number")), 60_000);
        assert_eq!(claim_timeout_ms_from(Some("0")), 60_000);
        assert_eq!(claim_timeout_ms_from(Some("120000")), 120_000);
        // A live worker renews twice inside the default lease.
        assert_eq!(
            active_lease_renew_interval_ms(claim_timeout_ms_from(None)),
            30_000
        );
    }

    #[tokio::test]
    async fn parked_completion_retries_until_runtime_acknowledges() {
        let mut sender = ScriptedCompleteJobSender {
            outcomes: VecDeque::from([
                Err(SdkError::Connection {
                    message: "temporary CompleteJob failure".to_string(),
                    code: ErrorCode::ConnectionFailed,
                    source: None,
                }),
                Ok(CompleteJobResponse {
                    acknowledged: false,
                    lifecycle_written_count: 0,
                }),
                Ok(CompleteJobResponse {
                    acknowledged: true,
                    ..Default::default()
                }),
            ]),
            requests: Vec::new(),
        };
        let request = CompleteJobRequest {
            job_id: "run-1".to_string(),
            lease_id: "lease-7".to_string(),
            attempt: Some(7),
            ..Default::default()
        };

        complete_job_with_retry(
            &mut sender,
            &request,
            &ScriptedSession::new(&["session-1"]),
            &held(&Default::default()),
            &PARKED_COMPLETION_RETRY,
        )
        .await
        .expect("third acknowledged response should succeed");

        assert_eq!(sender.requests.len(), 3);
        assert!(sender
            .requests
            .iter()
            .all(|request| request.lease_id == "lease-7" && request.attempt == Some(7)));
    }

    fn record_limit_refusal() -> SdkError {
        SdkError::InvalidArgument {
            message: "journal record exceeds the 1048576 byte beta limit (got 2132347 bytes); \
                      store large payloads by reference"
                .to_string(),
            argument: None,
        }
    }

    fn paused_completion_request() -> CompleteJobRequest {
        CompleteJobRequest {
            job_id: "run-1".to_string(),
            success: true,
            output_data: vec![b'x'; 64],
            lease_id: "lease-7".to_string(),
            attempt: Some(0),
            metadata: HashMap::from([
                (
                    "completion_event_type".to_string(),
                    "workflow.paused".to_string(),
                ),
                ("max_attempts".to_string(), "3".to_string()),
            ]),
            lifecycle_records: vec![crate::pb::Record {
                event_type: "workflow.step.paused".to_string(),
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn parked_completion_does_not_resend_a_refused_request() {
        let mut sender = ScriptedCompleteJobSender {
            outcomes: VecDeque::from([Err(record_limit_refusal())]),
            requests: Vec::new(),
        };

        let error = complete_job_with_retry(
            &mut sender,
            &paused_completion_request(),
            &ScriptedSession::new(&["session-1"]),
            &held(&Default::default()),
            &PARKED_COMPLETION_RETRY,
        )
        .await
        .expect_err("a refused request should fail");

        assert!(matches!(error, SdkError::InvalidArgument { .. }));
        assert_eq!(sender.requests.len(), 1);
    }

    #[tokio::test]
    async fn refused_result_fails_the_run_for_good() {
        let mut sender = ScriptedCompleteJobSender {
            outcomes: VecDeque::from([
                Err(record_limit_refusal()),
                Ok(CompleteJobResponse {
                    acknowledged: true,
                    ..Default::default()
                }),
            ]),
            requests: Vec::new(),
        };

        complete_polled_job(
            &mut sender,
            paused_completion_request(),
            &ScriptedSession::new(&["session-1"]),
            &held(&Default::default()),
        )
        .await
        .expect("the failure should be acknowledged");

        assert_eq!(sender.requests.len(), 2);
        let failure = &sender.requests[1];
        assert!(!failure.success);
        assert!(failure.output_data.is_empty());
        assert_eq!(failure.error_code, "RESULT_REFUSED");
        assert!(failure
            .error_message
            .contains("exceeds the 1048576 byte beta limit"));
        assert_eq!(
            failure.metadata.get("error_type").map(String::as_str),
            Some("ResultRefused")
        );
        assert_eq!(
            failure
                .metadata
                .get("workerless_retryable")
                .map(String::as_str),
            Some("false")
        );
        assert!(!failure.metadata.contains_key("completion_event_type"));
        assert_eq!(failure.lease_id, "lease-7");
        assert_eq!(failure.attempt, Some(0));
        assert_eq!(failure.lifecycle_records.len(), 1);
    }

    #[tokio::test]
    async fn refused_failure_is_not_replaced() {
        let mut sender = ScriptedCompleteJobSender {
            outcomes: VecDeque::from([Err(record_limit_refusal())]),
            requests: Vec::new(),
        };
        let mut request = paused_completion_request();
        request.success = false;

        let error = complete_polled_job(
            &mut sender,
            request,
            &ScriptedSession::new(&["session-1"]),
            &held(&Default::default()),
        )
        .await
        .expect_err("a refused failure should surface");

        assert!(matches!(error, SdkError::InvalidArgument { .. }));
        assert_eq!(sender.requests.len(), 1);
    }

    #[tokio::test]
    async fn refused_pause_failure_fits_without_the_rejected_checkpoint() {
        for checkpoint_key in [
            "completed_steps",
            "step_events",
            "workflow_state",
            "workflow_state_through",
            "checkpoint_state",
        ] {
            let mut request = paused_completion_request();
            request
                .metadata
                .insert(checkpoint_key.to_string(), "x".repeat(1_048_576));
            request
                .metadata
                .insert("project_id".to_string(), "project-1".to_string());
            let mut sender = ScriptedCompleteJobSender {
                outcomes: VecDeque::from([
                    Err(record_limit_refusal()),
                    Ok(CompleteJobResponse {
                        acknowledged: true,
                        ..Default::default()
                    }),
                ]),
                requests: Vec::new(),
            };

            complete_polled_job(
                &mut sender,
                request,
                &ScriptedSession::new(&["session-1"]),
                &held(&Default::default()),
            )
            .await
            .expect("the bounded failure should be acknowledged");

            let failure = &sender.requests[1];
            let metadata_bytes: usize = failure
                .metadata
                .iter()
                .map(|(key, value)| key.len() + value.len())
                .sum();
            assert!(
                metadata_bytes < 4096,
                "fallback still carries {metadata_bytes} bytes after refusing {checkpoint_key}"
            );
            assert_eq!(
                failure.metadata.get("project_id").map(String::as_str),
                Some("project-1")
            );
            assert_eq!(failure.lease_id, "lease-7");
            assert_eq!(failure.attempt, Some(0));
        }
    }

    #[tokio::test]
    async fn held_run_events_become_lifecycle_records_in_order() {
        use super::{
            requeue_held_run_events, take_held_run_events, HeldLease, HeldRunEvents, RunAttempts,
            PULL_LIFECYCLE_MAX_BYTES, PULL_LIFECYCLE_MAX_RECORDS,
        };
        let queue = JournalEventQueue::new(JournalQueueConfig::default());
        let locks = RunFlushLocks::default();
        queue.hold_run("run-1");
        for (event_type, sse_only) in [
            ("run.started", false),
            ("function.started", false),
            ("llm.token", true),
            ("function.completed", false),
        ] {
            queue
                .push(JournalEventMessage {
                    run_id: "run-1".to_string(),
                    event_type: event_type.to_string(),
                    is_sse_only: sse_only,
                    source_timestamp_ns: 42,
                    ..Default::default()
                })
                .unwrap();
        }

        let held = take_held_run_events(
            &queue,
            &locks,
            "project-1",
            &HeldLease::new(&RunAttempts::default(), "run-1", "lease-1"),
        )
        .await
        .expect("run was held");
        assert_eq!(
            held.records
                .iter()
                .map(|record| record.event_type.as_str())
                .collect::<Vec<_>>(),
            ["run.started", "function.started", "function.completed"]
        );
        assert!(held
            .records
            .iter()
            .all(|record| record.project_id == "project-1"
                && record.run_id == "run-1"
                && record.timestamp_ns == 42
                && record.metadata.get("project_id").map(String::as_str) == Some("project-1")));
        assert_eq!(held.transient.len(), 1);
        assert!(held.within_bundle_caps());
        assert!(!queue.is_held("run-1"), "draining releases the hold");
        assert!(
            take_held_run_events(
                &queue,
                &locks,
                "project-1",
                &HeldLease::new(&RunAttempts::default(), "run-1", "lease-1")
            )
            .await
            .is_none(),
            "a released run is not drained again"
        );

        requeue_held_run_events(&queue, held.transient);
        assert!(
            queue.contains_run("run-1"),
            "SSE-only events return to the queue"
        );

        let mut oversized = HeldRunEvents {
            records: (0..PULL_LIFECYCLE_MAX_RECORDS + 1)
                .map(|_| held.records[0].clone())
                .collect(),
            durable: Vec::new(),
            transient: Vec::new(),
        };
        assert!(!oversized.within_bundle_caps());
        oversized.records.truncate(1);
        oversized.records[0].data = vec![0; PULL_LIFECYCLE_MAX_BYTES + 1];
        assert!(!oversized.within_bundle_caps());
    }

    #[tokio::test]
    async fn parked_completion_waits_for_run_events_to_finish_flushing() {
        let queue = JournalEventQueue::new(JournalQueueConfig {
            flush_interval_ms: 1,
            ..Default::default()
        });
        queue
            .push(JournalEventMessage {
                run_id: "run-1".to_string(),
                event_type: "function.completed".to_string(),
                ..Default::default()
            })
            .unwrap();
        let flush_locks = RunFlushLocks::default();
        let queue_for_sender = queue.clone();
        let locks_for_sender = flush_locks.clone();
        let sender = tokio::spawn(async move {
            tokio::task::yield_now().await;
            let _guard = locks_for_sender.lock_run("run-1").await;
            let drained = queue_for_sender.drain_run_events("run-1");
            assert_eq!(drained.len(), 1);
            // Model an acknowledged send while the periodic flush lock remains
            // held. The completion barrier must not return during this window.
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        });

        assert!(
            wait_for_parked_run_events_flush(
                &queue,
                &flush_locks,
                "run-1",
                &held(&Default::default())
            )
            .await
        );
        sender.await.unwrap();
        assert!(!queue.contains_run("run-1"));
    }

    #[tokio::test(start_paused = true)]
    async fn parked_completion_wakes_as_soon_as_its_run_events_drain() {
        // A long interval: the completion must not wait for it once the
        // run's events have left the queue.
        let queue = JournalEventQueue::new(JournalQueueConfig {
            flush_interval_ms: 10_000,
            ..Default::default()
        });
        queue
            .push(JournalEventMessage {
                run_id: "run-1".to_string(),
                event_type: "function.completed".to_string(),
                ..Default::default()
            })
            .unwrap();
        let flush_locks = RunFlushLocks::default();
        let queue_for_sender = queue.clone();
        let locks_for_sender = flush_locks.clone();
        let sender = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            let _guard = locks_for_sender.lock_run("run-1").await;
            queue_for_sender.drain_run_events("run-1");
        });

        let started = tokio::time::Instant::now();
        assert!(
            wait_for_parked_run_events_flush(
                &queue,
                &flush_locks,
                "run-1",
                &held(&Default::default())
            )
            .await
        );

        assert!(started.elapsed() < std::time::Duration::from_millis(100));
        sender.await.unwrap();
    }

    #[tokio::test]
    async fn run_flush_locks_serialize_same_run_without_blocking_other_runs() {
        let locks = RunFlushLocks::default();
        let run_a_guard = locks.lock_run("run-a").await;

        let same_run = tokio::time::timeout(
            std::time::Duration::from_millis(10),
            locks.lock_run("run-a"),
        )
        .await;
        assert!(
            same_run.is_err(),
            "same run must wait for its ordering barrier"
        );

        let other_run = tokio::time::timeout(
            std::time::Duration::from_millis(10),
            locks.lock_run("run-b"),
        )
        .await;
        assert!(
            other_run.is_ok(),
            "unrelated run must not share the barrier"
        );

        drop(run_a_guard);
        assert!(tokio::time::timeout(
            std::time::Duration::from_millis(10),
            locks.lock_run("run-a"),
        )
        .await
        .is_ok());
    }

    #[test]
    fn active_lease_renew_intervals_are_bounded() {
        assert_eq!(active_lease_renew_interval_ms(120_000), 60_000);
        assert_eq!(active_lease_danger_retry_ms(120_000), 5_000);
        assert_eq!(active_lease_renew_interval_ms(2_000), 1_000);
        assert_eq!(active_lease_danger_retry_ms(2_000), 200);
        assert_eq!(active_lease_renew_interval_ms(6), 3);
        assert_eq!(active_lease_danger_retry_ms(6), 1);

        for _ in 0..100 {
            let jittered = active_lease_renew_interval_with_jitter_ms(120_000);
            assert!(
                (54_000..=66_000).contains(&jittered),
                "jittered interval out of ±10% range: {jittered}"
            );
        }
    }

    #[test]
    fn worker_session_refresh_required_errors_are_detected() {
        for message in [
            "worker session is not active",
            "worker session is superseded or inactive",
            "worker session route is not available at this edge",
            "worker session token is malformed",
            "worker session token signature is invalid",
            "worker session token identity does not match",
            "worker session token scope is invalid",
            "worker session token is expired",
            "worker session does not own this project/deployment lease",
        ] {
            let error = SdkError::Connection {
                message: format!(
                    "PollJob failed: code: 'The caller does not have permission to execute the specified operation', message: \"{message}\""
                ),
                code: ErrorCode::ConnectionFailed,
                source: None,
            };

            assert!(is_worker_session_refresh_required_error(&error));
        }

        let unrelated = SdkError::Connection {
            message: "PollJob failed: code: 'The service is currently unavailable'".to_string(),
            code: ErrorCode::ConnectionFailed,
            source: None,
        };
        assert!(!is_worker_session_refresh_required_error(&unrelated));
    }

    #[test]
    fn parked_worker_session_registration_classifies_rejections() {
        let rejected = SdkError::Connection {
            message:
                "RegisterWorkerSession failed: code: 'Invalid argument', message: \"bad worker\""
                    .to_string(),
            code: ErrorCode::ConnectionFailed,
            source: None,
        };
        let transient = SdkError::Connection {
            message: "RegisterWorkerSession failed: code: 'The service is currently unavailable'"
                .to_string(),
            code: ErrorCode::ConnectionFailed,
            source: None,
        };

        assert!(is_parked_worker_session_registration_rejection(&rejected));
        assert!(!is_parked_worker_session_registration_rejection(&transient));
    }

    #[test]
    fn hosted_worker_waits_for_its_token_instead_of_exiting() {
        // What the runtime sends a worker with no token, as the client wraps it.
        let missing_token = SdkError::Connection {
            message: format!(
                "RegisterWorkerSession failed: {}",
                tonic::Status::unauthenticated("workload token is required")
            ),
            code: ErrorCode::ConnectionFailed,
            source: None,
        };
        let invalid = SdkError::Connection {
            message:
                "RegisterWorkerSession failed: code: 'Invalid argument', message: \"bad worker\""
                    .to_string(),
            code: ErrorCode::ConnectionFailed,
            source: None,
        };

        assert_eq!(
            classify_parked_worker_session_registration_failure(&missing_token, true),
            ParkedWorkerSessionRegistrationFailure::AwaitingWorkloadToken
        );
        // With a token in hand, a refusal is the runtime's answer, not a wait.
        assert_ne!(
            classify_parked_worker_session_registration_failure(&missing_token, false),
            ParkedWorkerSessionRegistrationFailure::AwaitingWorkloadToken
        );
        // Only authentication failures wait for the token.
        assert_eq!(
            classify_parked_worker_session_registration_failure(&invalid, true),
            ParkedWorkerSessionRegistrationFailure::Rejected
        );
    }

    #[test]
    fn parked_worker_session_refreshed_detects_stale_observed_session() {
        assert!(parked_worker_session_was_refreshed(
            "new-session",
            "old-session"
        ));
        assert!(!parked_worker_session_was_refreshed(
            "same-session",
            "same-session"
        ));
    }

    /// A worker whose binding took a lag reporter, with its slot limit
    /// configured between 16 and 64, and the busy count the limit reads.
    fn growable_worker() -> (
        Worker,
        crate::RuntimeLagReporter,
        std::sync::Arc<std::sync::atomic::AtomicUsize>,
    ) {
        let worker = Worker::new(
            WorkerConfig::new("svc".into(), "v1".into(), "function".into()),
            vec![],
            HashMap::new(),
        );
        let reporter = worker.runtime_lag_reporter();
        let busy = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        worker.slot_limit.configure(16, 64, busy.clone());
        (worker, reporter, busy)
    }

    /// Every slot is busy and jobs keep arriving: ramp until nothing spawns.
    fn ramp_under_sustained_demand(
        limit: &crate::slot_limit::SlotLimit,
        mut total: usize,
    ) -> usize {
        loop {
            let spawn = parked_supervisor_spawn_count(total, total, limit.current(), None, || true);
            if spawn == 0 {
                return total;
            }
            total += spawn;
        }
    }

    #[test]
    fn a_binding_that_reports_no_lag_never_grows_past_the_base() {
        let (worker, _reporter, _busy) = growable_worker();
        assert_eq!(ramp_under_sustained_demand(&worker.slot_limit, 1), 16);
    }

    #[test]
    fn a_binding_whose_event_loop_keeps_up_under_load_ramps_to_the_live_limit() {
        let (worker, _reporter, busy) = growable_worker();
        crate::slot_limit::tests::grow_fully(&worker.slot_limit, &busy, 0);
        assert_eq!(ramp_under_sustained_demand(&worker.slot_limit, 1), 64);
    }

    #[test]
    fn a_lagging_event_loop_retires_slots_back_to_the_base() {
        let (worker, _reporter, busy) = growable_worker();
        let at = crate::slot_limit::tests::grow_fully(&worker.slot_limit, &busy, 0);
        let total =
            std::sync::atomic::AtomicUsize::new(ramp_under_sustained_demand(&worker.slot_limit, 1));
        assert_eq!(total.load(std::sync::atomic::Ordering::Relaxed), 64);
        crate::slot_limit::tests::lag_until_dropped(&worker.slot_limit, at);
        while super::try_retire_above_limit(&total, worker.slot_limit.current()) {}
        assert_eq!(total.load(std::sync::atomic::Ordering::Relaxed), 16);
    }

    #[test]
    fn a_runtime_scale_up_hint_stops_at_the_limit_that_applies_now() {
        let hint = Some(ServerSlotScalingHint::ScaleUp(80));
        let (worker, _reporter, busy) = growable_worker();
        let limit = &worker.slot_limit;
        assert_eq!(
            parked_supervisor_spawn_count(16, 16, limit.current(), hint, || true),
            0
        );
        // One growth step: the hint fills up to the stepped limit, no further.
        busy.store(16, std::sync::atomic::Ordering::Relaxed);
        crate::slot_limit::tests::step_reports(limit, 0);
        assert_eq!(limit.current(), 20);
        assert_eq!(
            parked_supervisor_spawn_count(16, 16, limit.current(), hint, || true),
            4
        );
        // The throttle still applies.
        assert_eq!(
            parked_supervisor_spawn_count(16, 16, limit.current(), hint, || false),
            0
        );
    }

    #[test]
    fn only_slots_above_the_base_poll_briefly() {
        let surplus = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        // At or below the base every poll is long.
        assert!(super::take_surplus_poll(&surplus, 16, 16).is_none());
        assert!(super::take_surplus_poll(&surplus, 1, 16).is_none());
        // Two slots above the base: two brief polls, the rest long.
        let first = super::take_surplus_poll(&surplus, 18, 16);
        let second = super::take_surplus_poll(&surplus, 18, 16);
        assert!(first.is_some() && second.is_some());
        assert!(super::take_surplus_poll(&surplus, 18, 16).is_none());
        // A brief poll that comes back frees its place.
        drop(first);
        assert!(super::take_surplus_poll(&surplus, 18, 16).is_some());
    }

    #[test]
    fn slots_above_the_limit_retire_but_never_below_it() {
        let total = std::sync::atomic::AtomicUsize::new(18);
        assert!(super::try_retire_above_limit(&total, 16));
        assert!(super::try_retire_above_limit(&total, 16));
        assert!(!super::try_retire_above_limit(&total, 16));
        assert_eq!(total.load(std::sync::atomic::Ordering::Relaxed), 16);
    }

    #[test]
    fn a_rising_limit_opens_slots_only_while_every_slot_is_busy() {
        assert_eq!(super::parked_limit_rise_spawn_count(16, 16, 20), 4);
        assert_eq!(super::parked_limit_rise_spawn_count(2, 2, 3), 1);
        assert_eq!(super::parked_limit_rise_spawn_count(16, 15, 20), 0);
        assert_eq!(super::parked_limit_rise_spawn_count(20, 20, 20), 0);
        assert_eq!(super::parked_limit_rise_spawn_count(0, 0, 20), 0);
    }

    #[test]
    fn worker_config_leaves_max_concurrency_unset_for_the_environment() {
        let config = WorkerConfig::new("svc".into(), "v1".into(), "function".into());
        assert_eq!(config.max_concurrency, None);
        let env = |value: &'static str| {
            move |name: &str| (name == "AGNT5_MAX_CONCURRENCY").then(|| value.to_string())
        };
        assert_eq!(super::resolve_max_concurrency(None, env("16")), 16);
        assert_eq!(super::resolve_max_concurrency(Some(32), env("16")), 32);
        assert_eq!(super::resolve_max_concurrency(None, |_| None), 100);
        assert_eq!(super::resolve_max_concurrency(None, env("junk")), 100);
    }

    #[test]
    fn an_explicit_max_concurrency_equal_to_the_environment_still_pins_the_ceiling() {
        let env = |name: &str| match name {
            "AGNT5_MAX_CONCURRENCY" => Some("16".to_string()),
            "AGNT5_CONCURRENCY_CEILING" => Some("64".to_string()),
            _ => None,
        };
        let settings = |max_concurrency: Option<u32>| {
            let mut config = WorkerConfig::new("svc".into(), "v1".into(), "function".into());
            config.max_concurrency = max_concurrency;
            let worker = Worker::new(config, vec![], HashMap::new());
            let _reporter = worker.runtime_lag_reporter();
            let budget = worker.config.max_concurrency;
            worker.parked_slot_settings(super::resolve_max_concurrency(budget, env) as usize, env)
        };
        let explicit = settings(Some(16));
        assert_eq!((explicit.bounds.base, explicit.bounds.ceiling), (16, 16));
        let from_env = settings(None);
        assert_eq!((from_env.bounds.base, from_env.bounds.ceiling), (16, 64));
    }

    #[test]
    fn parked_ramp_spawn_count_doubles_demand_within_max_slots() {
        // One busy slot out of one total: spawn one more (1 -> 2).
        assert_eq!(parked_ramp_spawn_count(1, 1, 100), 1);
        // Doubling wave: 4 busy of 4 total spawns 4 more.
        assert_eq!(parked_ramp_spawn_count(4, 4, 100), 4);
        // Already-parked slots absorb demand: no spawn while total >= 2 * busy.
        assert_eq!(parked_ramp_spawn_count(4, 1, 100), 0);
        assert_eq!(parked_ramp_spawn_count(4, 2, 100), 0);
        // Spawn only the shortfall toward 2 * busy.
        assert_eq!(parked_ramp_spawn_count(4, 3, 100), 2);
        // Headroom caps the wave.
        assert_eq!(parked_ramp_spawn_count(8, 8, 10), 2);
        // Saturated fleet spawns nothing.
        assert_eq!(parked_ramp_spawn_count(10, 10, 10), 0);
        assert_eq!(parked_ramp_spawn_count(12, 10, 10), 0);
        // Idle fleet spawns nothing.
        assert_eq!(parked_ramp_spawn_count(4, 0, 10), 0);
    }

    #[test]
    fn server_slot_hints_require_negotiation_and_absence_preserves_fallback() {
        let up = SlotScalingHint {
            decision: SlotScalingDecision::ScaleUp as i32,
            suggested_delta: 3,
        };
        assert_eq!(negotiated_slot_scaling_hint(false, Some(&up)), None);
        assert_eq!(negotiated_slot_scaling_hint(true, None), None);
        assert_eq!(
            negotiated_slot_scaling_hint(true, Some(&up)),
            Some(ServerSlotScalingHint::ScaleUp(3))
        );

        let malformed = SlotScalingHint {
            decision: SlotScalingDecision::ScaleDown as i32,
            suggested_delta: 0,
        };
        assert_eq!(
            negotiated_slot_scaling_hint(true, Some(&malformed)),
            Some(ServerSlotScalingHint::Hold)
        );
    }

    #[test]
    fn server_slot_hint_spawn_is_bounded_and_absence_keeps_local_ramp() {
        assert_eq!(parked_hint_spawn_count(2, 2, 8, None), 2);
        assert_eq!(
            parked_hint_spawn_count(2, 2, 8, Some(ServerSlotScalingHint::Hold)),
            0
        );
        assert_eq!(
            parked_hint_spawn_count(7, 7, 8, Some(ServerSlotScalingHint::ScaleUp(4))),
            1
        );
        assert_eq!(
            parked_hint_spawn_count(8, 8, 8, Some(ServerSlotScalingHint::ScaleUp(1))),
            0
        );
    }

    #[test]
    fn worker_local_gate_collapses_duplicate_ha_scale_hints() {
        let gate = ServerSlotScalingGate::new(Duration::from_secs(60));
        assert!(gate.try_change());
        assert!(!gate.try_change());
    }

    #[tokio::test]
    async fn stalled_claim_does_not_signal_slot_ramp_before_language_start() {
        let phases = WorkerSlotPhases::default();
        let (events_tx, mut events_rx) = tokio::sync::mpsc::unbounded_channel();
        phases.set_started_notifier(events_tx);

        // Model a deliberately stalled language scheduler: four pull jobs are
        // claimed, but none has emitted run.started. The supervisor must
        // receive no ramp signal in this state.
        let guards: Vec<_> = (0..4)
            .map(|index| phases.claim(format!("slow-run-{index}"), None, index))
            .collect();
        assert_eq!(
            phases.snapshot(),
            WorkerSlotPhaseSnapshot {
                claimed_not_started: 4,
                executing: 0,
                terminalizing: 0,
            }
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(20), events_rx.recv())
                .await
                .is_err()
        );

        phases.mark_started("slow-run-0");
        let event = events_rx.recv().await;
        assert_eq!(
            event,
            Some(ParkedSlotEvent::Started {
                active_started: 1,
                slot_scaling: None,
            })
        );
        let Some(ParkedSlotEvent::Started {
            active_started,
            slot_scaling: None,
        }) = event
        else {
            unreachable!();
        };
        assert_eq!(parked_ramp_spawn_count(4, active_started, 16), 0);
        assert_eq!(
            phases.snapshot(),
            WorkerSlotPhaseSnapshot {
                claimed_not_started: 3,
                executing: 1,
                terminalizing: 0,
            }
        );

        // Duplicate run.started events are idempotent and cannot cause extra
        // ramp waves.
        phases.mark_started("slow-run-0");
        assert!(events_rx.try_recv().is_err());

        phases.mark_terminalizing("slow-run-0");
        assert_eq!(
            phases.snapshot(),
            WorkerSlotPhaseSnapshot {
                claimed_not_started: 3,
                executing: 0,
                terminalizing: 1,
            }
        );
        drop(guards);
        assert_eq!(phases.snapshot(), WorkerSlotPhaseSnapshot::default());
    }

    #[test]
    fn try_retire_parked_slot_never_drops_below_min_slots() {
        let total = std::sync::atomic::AtomicUsize::new(3);
        let busy = std::sync::atomic::AtomicUsize::new(0);
        assert!(try_retire_parked_slot(&total, &busy, 1));
        assert!(try_retire_parked_slot(&total, &busy, 1));
        assert_eq!(total.load(std::sync::atomic::Ordering::Relaxed), 1);
        // At the floor: retirement is refused and the count is unchanged.
        assert!(!try_retire_parked_slot(&total, &busy, 1));
        assert_eq!(total.load(std::sync::atomic::Ordering::Relaxed), 1);
    }

    #[test]
    fn try_retire_parked_slot_keeps_min_idle_pollers_while_busy() {
        // 1 busy + 2 idle, min_slots = 1: idle may shrink only to the floor, so
        // exactly one idle slot retires and the other stays polling — a busy
        // handler must never leave zero outstanding PollJob requests.
        let total = std::sync::atomic::AtomicUsize::new(3);
        let busy = std::sync::atomic::AtomicUsize::new(1);
        assert!(try_retire_parked_slot(&total, &busy, 1)); // 3 -> 2 (idle 2 -> 1)
        assert_eq!(total.load(std::sync::atomic::Ordering::Relaxed), 2);
        // idle == min_slots now (total 2 - busy 1 == 1): further retirement refused.
        assert!(!try_retire_parked_slot(&total, &busy, 1));
        assert_eq!(total.load(std::sync::atomic::Ordering::Relaxed), 2);
    }

    #[test]
    fn try_retire_parked_slot_respects_floor_under_concurrent_callers() {
        let total = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(8));
        let busy = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let min_slots = 2;
        let retired: usize = (0..8)
            .map(|_| {
                let total = total.clone();
                let busy = busy.clone();
                std::thread::spawn(move || try_retire_parked_slot(&total, &busy, min_slots))
            })
            .collect::<Vec<_>>()
            .into_iter()
            .map(|h| h.join().unwrap())
            .filter(|retired| *retired)
            .count();
        assert_eq!(retired, 6);
        assert_eq!(total.load(std::sync::atomic::Ordering::Relaxed), min_slots);
    }

    #[test]
    fn parked_worker_session_registration_builds_repeatable_request() {
        let registration = ParkedWorkerSessionRegistration {
            worker_id: "worker-1".into(),
            project_id: "project-1".into(),
            deployment_id: "deployment-1".into(),
            min_slots: 2,
            max_slots: 5,
            capabilities: vec![crate::pb::WorkerCapability {
                component_type: crate::pb::ComponentType::Function as i32,
                component_name: "do_work".into(),
            }],
            components: vec![crate::pb::ComponentInfo {
                component_type: crate::pb::ComponentType::Function as i32,
                name: "do_work".into(),
                ..Default::default()
            }],
            service_name: "svc".into(),
            service_version: "1.2.3".into(),
            service_type: "worker".into(),
            supported_protocol_capabilities: vec![
                crate::client::DURABLE_ACTIVATION_V1_CAPABILITY.into()
            ],
            required_protocol_capabilities: Vec::new(),
        };

        let first = registration.request();
        let second = registration.request();

        assert_eq!(first.worker_id, "worker-1");
        assert_eq!(first.project_id, "project-1");
        assert_eq!(first.deployment_id, "deployment-1");
        assert_eq!(first.max_slots, 5);
        assert_eq!(first.slot_policy.as_ref().unwrap().min_slots, 2);
        assert_eq!(first.slot_policy.as_ref().unwrap().max_slots, 5);
        assert_eq!(first.capabilities.len(), 1);
        assert_eq!(first.components.len(), 1);
        assert_eq!(second.service_name, "svc");
        assert_eq!(second.service_version, "1.2.3");
        assert_eq!(second.service_type, "worker");
    }

    #[test]
    fn worker_capabilities_include_declared_components_and_local_builtin_scorers() {
        let capabilities = worker_capabilities(&[crate::pb::ComponentInfo {
            component_type: crate::pb::ComponentType::Function as i32,
            name: "do_work".into(),
            ..Default::default()
        }]);

        assert!(capabilities.iter().any(|cap| {
            cap.component_type == crate::pb::ComponentType::Function as i32
                && cap.component_name == "do_work"
        }));
        for scorer in [
            "json_valid",
            "step_efficiency",
            "plan_quality",
            "plan_adherence",
        ] {
            assert!(
                capabilities.iter().any(|cap| {
                    cap.component_type == crate::pb::ComponentType::Scorer as i32
                        && cap.component_name == scorer
                }),
                "missing local built-in scorer capability {scorer}"
            );
        }
    }

    #[test]
    fn take_correlation_ids_accepts_canonical_keys() {
        let mut metadata = HashMap::from([
            ("correlation_id".to_string(), "span-1".to_string()),
            ("parent_correlation_id".to_string(), "parent-1".to_string()),
            ("other".to_string(), "value".to_string()),
        ]);

        let (correlation_id, parent_correlation_id) = take_correlation_ids(&mut metadata);

        assert_eq!(correlation_id, "span-1");
        assert_eq!(parent_correlation_id, "parent-1");
        assert!(!metadata.contains_key("correlation_id"));
        assert!(!metadata.contains_key("parent_correlation_id"));
        assert_eq!(metadata.get("other").map(String::as_str), Some("value"));
    }

    #[test]
    fn take_correlation_ids_prefers_legacy_short_keys() {
        let mut metadata = HashMap::from([
            ("cid".to_string(), "short-span".to_string()),
            ("pcid".to_string(), "short-parent".to_string()),
            ("correlation_id".to_string(), "canonical-span".to_string()),
            (
                "parent_correlation_id".to_string(),
                "canonical-parent".to_string(),
            ),
        ]);

        let (correlation_id, parent_correlation_id) = take_correlation_ids(&mut metadata);

        assert_eq!(correlation_id, "short-span");
        assert_eq!(parent_correlation_id, "short-parent");
        assert!(metadata.contains_key("correlation_id"));
        assert!(metadata.contains_key("parent_correlation_id"));
    }
}

/// A worker that was granted one run, for tests outside this module.
#[cfg(test)]
pub(crate) struct WorkerHoldingRun(RunAttempts);

#[cfg(test)]
pub(crate) fn worker_holding(run_id: &str, lease: &str) -> WorkerHoldingRun {
    let attempts = RunAttempts::of_worker();
    attempts.grant(run_id, lease);
    WorkerHoldingRun(attempts)
}

#[cfg(test)]
impl WorkerHoldingRun {
    pub(crate) fn lose_run(&self, run_id: &str, lease: &str) {
        self.0.revoke(run_id, lease);
    }
}

/// A worker that was pushed `run_id`, and is told by the runtime to cancel it.
#[cfg(test)]
pub(crate) struct PushWorker(Worker);

#[cfg(test)]
impl PushWorker {
    pub(crate) fn holding(run_id: &str, with_cancel_hook: bool) -> Self {
        let config = WorkerConfig::new("svc".into(), "1.0.0".into(), "standalone".into());
        let worker = Worker::new(config, Vec::new(), HashMap::new());
        if with_cancel_hook {
            worker.set_cancel_hook(|_| {});
        }
        worker.attempts.grant(run_id, "lease-1");
        Self(worker)
    }

    pub(crate) fn cancel(&self, invocation_id: &str) {
        self.0.cancel_execution(invocation_id);
    }
}

#[cfg(test)]
#[path = "worker_checkpoint_contract_tests.rs"]
mod checkpoint_contract_tests;

#[cfg(test)]
#[path = "worker_pull_shutdown_tests.rs"]
mod pull_shutdown_tests;

#[cfg(test)]
#[path = "run_start_tests.rs"]
mod run_start_tests;

#[cfg(test)]
#[path = "worker_slot_growth_tests.rs"]
mod slot_growth_tests;

#[cfg(test)]
#[path = "worker_instance_timer_tests.rs"]
mod instance_timer_tests;

#[cfg(test)]
#[path = "worker_instance_state_tests.rs"]
mod instance_state_tests;

#[cfg(test)]
#[path = "worker_instance_cron_tests.rs"]
mod instance_cron_tests;
