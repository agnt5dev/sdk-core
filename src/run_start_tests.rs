//! A pulled run's start is on the journal before its user code runs, once per
//! lease, and not at all where the runtime or the switch says so.
use super::pull_shutdown_tests::{fixture_worker, RuntimeFixture};
use super::run_start::{RunStartSender, RUN_START_EXTENDS_LEASE_FOR};
use super::*;
use crate::pb::*;
use std::sync::atomic::{AtomicUsize, Ordering};

const NAME: &str = "run_started_on_receipt_v1";

#[test]
fn the_switch_reads_disabled_and_nothing_else() {
    for (value, mode) in [
        (Some("enabled"), RunStartMode::Negotiated),
        (Some("DISABLED"), RunStartMode::Disabled),
        (Some(" Disabled "), RunStartMode::Disabled),
        (Some("true"), RunStartMode::Negotiated),
        (Some(""), RunStartMode::Negotiated),
        (None, RunStartMode::Negotiated),
    ] {
        assert_eq!(RunStartMode::parse(value), mode, "{value:?}");
    }
}

#[test]
fn the_capability_is_advertised_and_used_only_where_negotiated() {
    let mode = RunStartMode::Negotiated;
    assert_eq!(mode.advertised(), Some(NAME));
    assert!(mode.commits(|capability| capability == NAME));
    assert!(
        !mode.commits(|_| false),
        "an older runtime keeps the lifecycle it knows"
    );
    assert_eq!(RunStartMode::Disabled.advertised(), None);
    assert!(!RunStartMode::Disabled.commits(|_| true));
}

fn dispatch(input: &[u8]) -> RuntimeMessage {
    let (mut message, ..) = runtime_message_from_job_assignment(
        JobAssignment {
            job_id: "0123456789".into(),
            run_id: "0123456789".into(),
            component_name: "greet".into(),
            component_type: ComponentType::Workflow as i32,
            input_data: input.to_vec(),
            lease_id: "lease-1".into(),
            attempt: 2,
            metadata: HashMap::from([
                ("project_id".into(), "project-1".into()),
                ("assignment_commit_offset".into(), "42".into()),
                ("caller_secret".into(), "not ours to copy".into()),
            ]),
            ..Default::default()
        },
        30_000,
    )
    .unwrap();
    stamp_execution_authority_metadata(&mut message, "worker-1", "session-1", "pull");
    message
}

#[test]
fn the_start_carries_the_lease_it_is_for() {
    let record = run_started_record(&dispatch(br#"{"name":"Ada"}"#), "unused").unwrap();
    assert_eq!(record.event_type, "run.started");
    assert_eq!(record.project_id, "project-1");
    assert_eq!(record.run_id, "0123456789");
    // Component records name this as their parent, in every SDK.
    assert_eq!(record.correlation_id, "01234567");
    assert_eq!(record.parent_event_id, "");
    for (key, value) in [
        ("dispatch_mode", "pull"),
        ("worker_id", "worker-1"),
        ("worker_session_id", "session-1"),
        ("lease_id", "lease-1"),
        ("lease_attempt", "2"),
        ("assignment_commit_offset", "42"),
    ] {
        assert_eq!(record.metadata.get(key).map(String::as_str), Some(value));
    }
    assert!(!record.metadata.contains_key("caller_secret"));
    let data: serde_json::Value = serde_json::from_slice(&record.data).unwrap();
    assert_eq!(data["name"], "greet");
    assert_eq!(data["component_type"], "run");
    assert_eq!(data["attempt"], 2);
    assert_eq!(data["input_data"]["name"], "Ada");
}

#[test]
fn input_that_is_not_json_is_left_out_of_the_start() {
    let record = run_started_record(&dispatch(&[0xff, 0x00]), "unused").unwrap();
    let data: serde_json::Value = serde_json::from_slice(&record.data).unwrap();
    assert!(data.get("input_data").is_none());
}

/// The time a language SDK counts from stays right however long the commit took.
#[test]
fn the_runs_time_moves_on_with_the_wait() {
    let mut message = dispatch(b"{}");
    advance_run_time(&mut message, Duration::from_secs(1));
    assert!(!metadata(&mut message).contains_key("run_time_ns"));
    metadata(&mut message).insert("run_time_ns".into(), "5000000000".into());
    advance_run_time(&mut message, Duration::from_secs(2));
    assert_eq!(metadata(&mut message)["run_time_ns"], "7000000000");
}

fn metadata(message: &mut RuntimeMessage) -> &mut HashMap<String, String> {
    let Some(runtime_message::MessageData::DispatchComponent(request)) =
        message.message_data.as_mut()
    else {
        panic!("expected a dispatch");
    };
    &mut request.metadata
}

#[derive(Clone)]
enum Answer {
    Written,
    /// Accepted but not written: the run has its outcome already.
    NotWritten,
    Silence,
    Refusal(tonic::Code, &'static str),
}

const STALE: Answer = Answer::Refusal(
    tonic::Code::FailedPrecondition,
    "worker lifecycle mutation rejected: authority_stale",
);
const EXPIRED_SESSION: Answer = Answer::Refusal(
    tonic::Code::PermissionDenied,
    "worker session is not active",
);
const NO_LEADER: Answer = Answer::Refusal(tonic::Code::Unavailable, "no leader");
/// What the runtime answers while a partition changes leader.
const SEALED: Answer = Answer::Refusal(tonic::Code::FailedPrecondition, "segment sealed");

struct Sessions {
    held: std::sync::Mutex<&'static str>,
    next: Option<&'static str>,
    refreshes: AtomicUsize,
}

impl Sessions {
    fn new(held: &'static str, next: Option<&'static str>) -> Self {
        Self {
            held: std::sync::Mutex::new(held),
            next,
            refreshes: AtomicUsize::new(0),
        }
    }
}

#[async_trait::async_trait]
impl WorkerSessionSource for Sessions {
    async fn current(&self) -> String {
        self.held.lock().unwrap().to_string()
    }

    async fn refresh(&self, _: &str) -> bool {
        self.refreshes.fetch_add(1, Ordering::SeqCst);
        let Some(next) = self.next else { return false };
        *self.held.lock().unwrap() = next;
        true
    }
}

const LEASE: Duration = Duration::from_secs(30);

/// One start's wait on a paused clock. `on_send` runs as each try leaves, with
/// its number from 1.
struct Start<'a> {
    answers: Vec<Answer>,
    /// The answer once `answers` run out.
    then: Answer,
    session: &'a Sessions,
    lease: Arc<StartLease>,
    on_send: Box<dyn Fn(usize) + Send + Sync + 'a>,
    revoked: &'a std::sync::atomic::AtomicBool,
    stopping: &'a std::sync::atomic::AtomicBool,
}

static NEVER: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

impl<'a> Start<'a> {
    fn new(session: &'a Sessions, answers: Vec<Answer>) -> Self {
        Self {
            answers,
            then: Answer::Written,
            session,
            lease: StartLease::new(0, LEASE.as_millis() as i64),
            on_send: Box::new(|_| {}),
            revoked: &NEVER,
            stopping: &NEVER,
        }
    }

    /// The lease is granted to `session-1`, whichever session is held now.
    async fn commit(self) -> (RunStart, Vec<Record>) {
        struct Runtime<'b, 'a>(&'b Start<'a>, Vec<Record>);
        #[async_trait::async_trait]
        impl RunStartSender for Runtime<'_, '_> {
            async fn send_run_start(&mut self, record: Record) -> Result<bool> {
                self.1.push(record);
                (self.0.on_send)(self.1.len());
                let answer = self.0.answers.get(self.1.len() - 1).unwrap_or(&self.0.then);
                match answer {
                    Answer::Written => Ok(true),
                    Answer::NotWritten => Ok(false),
                    Answer::Silence => std::future::pending().await,
                    Answer::Refusal(code, message) => {
                        Err(crate::client::engine_append_status_error(
                            "Engine AppendBatch",
                            tonic::Status::new(*code, *message),
                        ))
                    }
                }
            }
        }
        let is_revoked = || self.revoked.load(Ordering::SeqCst);
        let is_stopping = || self.stopping.load(Ordering::SeqCst);
        let mut runtime = Runtime(&self, Vec::new());
        let wait = RunStartWait {
            granted_session: "session-1",
            session: self.session,
            lease: &self.lease,
            is_revoked: &is_revoked,
            is_stopping: &is_stopping,
            retry: &RUN_START_RETRY,
        };
        let commit = commit_run_start(
            &mut runtime,
            run_started_record(&dispatch(b"{}"), "project-1").unwrap(),
            &wait,
        );
        // A wait that never ends fails here instead of hanging.
        let start = tokio::time::timeout(Duration::from_secs(600), commit)
            .await
            .expect("the wait ends");
        let sent = runtime.1;
        (start, sent)
    }
}

fn reason(start: &RunStart) -> &'static str {
    match start {
        RunStart::Dropped { reason, .. } => reason,
        other => panic!("expected a dropped job, got {other:?}"),
    }
}

fn sessions(sent: &[Record]) -> Vec<&str> {
    sent.iter()
        .map(|record| record.metadata["worker_session_id"].as_str())
        .collect()
}

#[tokio::test(start_paused = true)]
async fn a_start_is_resent_unchanged_until_the_runtime_answers() {
    let session = Sessions::new("session-1", None);
    let (start, sent) = Start::new(
        &session,
        vec![
            NO_LEADER,
            SEALED,
            Answer::Refusal(
                tonic::Code::Internal,
                "storage error: lease authority has an uncommitted journal transition",
            ),
            Answer::Refusal(
                tonic::Code::ResourceExhausted,
                "write quorum unavailable before local append: 0/1 healthy peer connections",
            ),
            Answer::Silence,
            Answer::Refusal(tonic::Code::Internal, "overloaded"),
            Answer::Refusal(tonic::Code::ResourceExhausted, "slow down"),
            // The worker's own token is being replaced.
            Answer::Refusal(tonic::Code::Unauthenticated, "workload token has expired"),
            // The runtime hasn't committed the assignment yet.
            Answer::Refusal(
                tonic::Code::Unavailable,
                "worker assignment is not yet committed",
            ),
        ],
    )
    .commit()
    .await;
    assert_eq!(start, RunStart::Committed);
    assert_eq!(sent.len(), 10);
    assert!(sent.iter().all(|record| *record == sent[0]));
}

#[tokio::test(start_paused = true)]
async fn a_try_nobody_answers_is_given_five_seconds() {
    let session = Sessions::new("session-1", None);
    let began = tokio::time::Instant::now();
    let (start, sent) = Start::new(&session, vec![Answer::Silence]).commit().await;
    assert_eq!((start, sent.len()), (RunStart::Committed, 2));
    let took = began.elapsed();
    assert!(
        (Duration::from_secs(5)..Duration::from_millis(5_200)).contains(&took),
        "{took:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_start_that_cannot_commit_is_dropped_as_its_lease_ends() {
    for then in [NO_LEADER, Answer::Silence] {
        let session = Sessions::new("session-1", None);
        let began = tokio::time::Instant::now();
        let mut start = Start::new(&session, vec![]);
        start.then = then;
        let (start, sent) = start.commit().await;
        assert_eq!(reason(&start), "lease_ended");
        assert!(
            matches!(start, RunStart::Dropped { last_error: Some(error), .. }
                if error.contains("no leader") || error.contains("timed out"))
        );
        assert!(sent.len() > 3);
        let took = began.elapsed();
        assert!(
            (LEASE..LEASE + Duration::from_millis(100)).contains(&took),
            "{took:?}"
        );
    }
}

/// Renews without end, `LEASE` at a time, and counts the calls that reach it.
struct Renewals(Arc<AtomicUsize>);

#[async_trait::async_trait]
impl LeaseRenewalSender for Renewals {
    async fn send_lease_renewal(
        &mut self,
        _: RenewJobLeaseRequest,
    ) -> Result<RenewJobLeaseResponse> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(RenewJobLeaseResponse {
            renewed: true,
            lease_expires_at_ms: current_time_ms() + LEASE.as_millis() as i64,
            ..Default::default()
        })
    }
}

#[tokio::test(start_paused = true)]
async fn a_renewed_lease_lengthens_the_wait_and_then_runs_out() {
    let session = Sessions::new("session-1", None);
    let began = tokio::time::Instant::now();
    let mut start = Start::new(&session, vec![]);
    start.then = NO_LEADER;
    let calls = Arc::new(AtomicUsize::new(0));
    let mut renewals = StartLeaseRenewal {
        client: Renewals(calls.clone()),
        lease: start.lease.clone(),
    };
    let renewing = tokio::spawn(async move {
        loop {
            tokio::time::sleep(LEASE / 2).await;
            let _ = renewals
                .send_lease_renewal(RenewJobLeaseRequest::default())
                .await;
        }
    });
    let (start, _) = start.commit().await;
    renewing.abort();
    assert_eq!(reason(&start), "lease_ended");
    // Renewed at 15, 30 and 45 s and not after a minute, so nothing holds the
    // lease once the job is dropped.
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    let took = began.elapsed();
    let ends = Duration::from_secs(45) + LEASE;
    assert!(
        (ends - Duration::from_millis(100)..ends + Duration::from_millis(100)).contains(&took),
        "{took:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_started_run_is_renewed_for_as_long_as_it_runs() {
    let session = Sessions::new("session-1", None);
    let start = Start::new(&session, vec![]);
    let calls = Arc::new(AtomicUsize::new(0));
    let mut renewals = StartLeaseRenewal {
        client: Renewals(calls.clone()),
        lease: start.lease.clone(),
    };
    assert_eq!(start.commit().await.0, RunStart::Committed);
    tokio::time::sleep(RUN_START_EXTENDS_LEASE_FOR * 10).await;
    let renewed = renewals
        .send_lease_renewal(RenewJobLeaseRequest::default())
        .await
        .unwrap();
    assert!(renewed.renewed);
}

#[tokio::test(start_paused = true)]
async fn a_start_goes_first_under_the_session_its_lease_was_granted_to() {
    // The worker registered twice since, and the runtime may not know the new
    // sessions on the node that answers.
    let session = Sessions::new("session-3", None);
    let (start, sent) = Start::new(&session, vec![]).commit().await;
    assert_eq!(start, RunStart::Committed);
    assert_eq!(sessions(&sent), ["session-1"]);
}

#[tokio::test(start_paused = true)]
async fn a_refused_session_gives_way_to_each_newer_one() {
    for refusal in [STALE, EXPIRED_SESSION] {
        let session = Sessions::new("session-2", None);
        let mut start = Start::new(&session, vec![refusal.clone(), refusal]);
        // Another job registers a third session while the second is tried.
        start.on_send = Box::new(|try_number| {
            if try_number == 2 {
                *session.held.lock().unwrap() = "session-3";
            }
        });
        let (start, sent) = start.commit().await;
        assert_eq!(start, RunStart::Committed);
        assert_eq!(sessions(&sent), ["session-1", "session-2", "session-3"]);
        assert_eq!(session.refreshes.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test(start_paused = true)]
async fn a_lease_refused_under_the_newest_session_is_gone() {
    for held in ["session-1", "session-2"] {
        let session = Sessions::new(held, Some("session-9"));
        let mut start = Start::new(&session, vec![]);
        start.then = STALE;
        let (start, sent) = start.commit().await;
        assert_eq!(reason(&start), "lease_refused");
        assert_eq!(sessions(&sent).last(), Some(&held));
        assert_eq!(sent.len(), if held == "session-1" { 1 } else { 2 });
        assert_eq!(session.refreshes.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test(start_paused = true)]
async fn an_expired_session_is_replaced_and_the_start_goes_again() {
    let session = Sessions::new("session-1", Some("session-2"));
    let (start, sent) = Start::new(&session, vec![EXPIRED_SESSION]).commit().await;
    assert_eq!(start, RunStart::Committed);
    assert_eq!(sessions(&sent), ["session-1", "session-2"]);
    assert_eq!(session.refreshes.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn a_start_after_the_runs_outcome_drops_the_job() {
    let session = Sessions::new("session-1", None);
    let (start, sent) = Start::new(&session, vec![Answer::NotWritten])
        .commit()
        .await;
    assert_eq!(reason(&start), "run_already_ended");
    assert_eq!(sent.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_worker_without_permission_does_not_hold_the_slot() {
    let session = Sessions::new("session-1", Some("session-2"));
    let refusal = Answer::Refusal(
        tonic::Code::PermissionDenied,
        "token is not valid for this project",
    );
    let (start, sent) = Start::new(&session, vec![refusal]).commit().await;
    assert_eq!(reason(&start), "not_permitted");
    assert!(
        matches!(start, RunStart::Dropped { last_error: Some(error), .. }
        if error.contains("not valid for this project"))
    );
    assert_eq!(sent.len(), 1);
    assert_eq!(session.refreshes.load(Ordering::SeqCst), 0);
}

#[tokio::test(start_paused = true)]
async fn a_start_the_runtime_will_never_take_is_sent_once() {
    for (code, message) in [
        (tonic::Code::InvalidArgument, "the record is too large"),
        (tonic::Code::OutOfRange, "the record is too large"),
        // What gRPC says of a message over its size limit.
        (
            tonic::Code::ResourceExhausted,
            "grpc: received message larger than max (5000000 vs. 4194304)",
        ),
    ] {
        let session = Sessions::new("session-1", None);
        let refusal = Answer::Refusal(code, message);
        let (start, sent) = Start::new(&session, vec![refusal]).commit().await;
        assert!(
            matches!(&start, RunStart::Refused { error } if error.contains(message)),
            "{start:?}"
        );
        assert_eq!(sent.len(), 1);
    }
    // Says nothing about the record, so another worker may still start the run.
    let session = Sessions::new("session-1", None);
    let refusal = Answer::Refusal(tonic::Code::Unimplemented, "no");
    let (start, sent) = Start::new(&session, vec![refusal]).commit().await;
    assert_eq!(reason(&start), "start_not_accepted");
    assert_eq!(sent.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_cancel_ends_the_wait_whatever_the_runtime_answers() {
    for answer in [Answer::Written, Answer::Silence, NO_LEADER] {
        for stops in [false, true] {
            let session = Sessions::new("session-1", None);
            let raised = std::sync::atomic::AtomicBool::new(false);
            let mut start = Start::new(&session, vec![]);
            start.then = answer.clone();
            start.on_send = Box::new(|_| raised.store(true, Ordering::SeqCst));
            start.revoked = &raised;
            if stops {
                start.stopping = &raised;
            }
            let began = tokio::time::Instant::now();
            let (start, _) = start.commit().await;
            assert_eq!(reason(&start), "cancelled_or_lease_lost");
            assert!(began.elapsed() < Duration::from_millis(200));
        }
    }
}

/// The worker stops while the first try is under way.
async fn commit_while_stopping(answers: Vec<Answer>) -> (RunStart, usize) {
    let session = Sessions::new("session-1", None);
    let stopping = std::sync::atomic::AtomicBool::new(false);
    let mut start = Start::new(&session, answers);
    start.on_send = Box::new(|_| stopping.store(true, Ordering::SeqCst));
    start.stopping = &stopping;
    let (start, sent) = start.commit().await;
    (start, sent.len())
}

const SLOW_DOWN: Answer = Answer::Refusal(tonic::Code::ResourceExhausted, "slow down");

#[tokio::test(start_paused = true)]
async fn a_stop_does_not_drop_a_start_that_may_be_on_the_journal() {
    for (answers, tries) in [
        (vec![Answer::Written], 1),
        // No answer, and an answer that doesn't say, can both follow a write.
        (vec![Answer::Silence], 2),
        (vec![NO_LEADER], 2),
        (vec![SEALED], 2),
        (vec![Answer::Silence, SLOW_DOWN], 3),
    ] {
        assert_eq!(
            commit_while_stopping(answers).await,
            (RunStart::Committed, tries)
        );
    }
    let (start, tries) = commit_while_stopping(vec![Answer::Silence, Answer::NotWritten]).await;
    assert_eq!((reason(&start), tries), ("run_already_ended", 2));
}

#[tokio::test(start_paused = true)]
async fn a_stop_drops_a_start_that_is_not_on_the_journal() {
    for refusal in [
        SLOW_DOWN,
        Answer::Refusal(tonic::Code::Unauthenticated, "workload token has expired"),
        EXPIRED_SESSION,
    ] {
        let (start, tries) = commit_while_stopping(vec![refusal]).await;
        assert_eq!((reason(&start), tries), ("worker_stopping", 1));
    }
    let session = Sessions::new("session-1", None);
    let stopping = std::sync::atomic::AtomicBool::new(true);
    let mut start = Start::new(&session, vec![]);
    start.stopping = &stopping;
    let (start, sent) = start.commit().await;
    assert_eq!((reason(&start), sent.len()), ("worker_stopping", 0));
}

/// How the fixture's handler writes its lifecycle, one per path a language
/// binding uses.
#[derive(Clone, Copy, PartialEq)]
enum Lifecycle {
    Queued,
    QueuedPastTheWorker,
    Acknowledged,
    Batched,
    /// A resumed workflow in an SDK that writes no start for it.
    NoStart,
    /// Through the step that follows it, as an SDK with step writes does.
    BeforeAStep,
}

struct Pull {
    fixture: Arc<RuntimeFixture>,
    worker: Worker,
    handled: Arc<std::sync::Mutex<Vec<String>>>,
    steps: Arc<std::sync::Mutex<Vec<StepEnd>>>,
    stop: tokio::sync::watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
    server: tokio::task::JoinHandle<()>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum StepEnd {
    Sent,
    AttemptOver,
}

/// Records a step after the run's queued events, and says how that ended.
async fn write_step(worker: &Worker, request: &DispatchComponentRequest) -> StepEnd {
    let endpoint = require_engine_endpoint(&worker.config).unwrap();
    let queue = crate::activation_writes::ActivationWriteQueue::for_engine(endpoint);
    let scope = crate::activation_writes::RunWriteScope {
        worker_session_id: request.metadata["worker_session_id"].clone(),
        project_id: "shutdown-project".into(),
        run_id: request.invocation_id.clone(),
        run_authority: b"authority".to_vec(),
        lease_authority: request.lease_id.clone().into_bytes(),
    };
    let write = ActivationWrite {
        attempt: 1,
        ..Default::default()
    };
    match worker.write_step(&queue, scope, write).await {
        Ok(_) => StepEnd::Sent,
        Err(SdkError::Activation {
            code: crate::error::ErrorCode::StaleAuthority,
            ..
        }) => StepEnd::AttemptOver,
        Err(error) => panic!("unexpected step error: {error}"),
    }
}

async fn emit(worker: &Worker, request: &DispatchComponentRequest, lifecycle: Lifecycle) {
    let run_id = &request.invocation_id;
    let mut metadata = request.metadata.clone();
    metadata.insert("cid".into(), run_id.chars().take(8).collect());
    let events: Vec<_> = ["run.started", "function.started"]
        .into_iter()
        .filter(|kind| lifecycle != Lifecycle::NoStart || *kind != "run.started")
        .collect();
    let message = |kind: &str| JournalEventMessage {
        metadata: metadata.clone(),
        ..JournalEventMessage::new(run_id.clone(), kind.into(), b"{}".to_vec())
    };
    match lifecycle {
        Lifecycle::Queued | Lifecycle::NoStart | Lifecycle::BeforeAStep => {
            for kind in events {
                worker.queue_event(message(kind)).unwrap();
            }
        }
        Lifecycle::QueuedPastTheWorker => {
            for kind in events {
                worker.journal_queue().push(message(kind)).unwrap();
            }
        }
        Lifecycle::Acknowledged => {
            for (sequence, kind) in events.into_iter().enumerate() {
                worker
                    .emit_checkpoint_sync(
                        run_id.clone(),
                        kind.into(),
                        b"{}".to_vec(),
                        sequence as i64,
                        metadata.clone(),
                        1,
                        2_000,
                    )
                    .await
                    .unwrap();
            }
        }
        Lifecycle::Batched => {
            let batch = events
                .into_iter()
                .map(|kind| {
                    (
                        run_id.clone(),
                        kind.to_string(),
                        b"{}".to_vec(),
                        0,
                        metadata.clone(),
                        1,
                    )
                })
                .collect();
            worker.emit_checkpoint_batch(batch).await.unwrap();
        }
    }
}

async fn pull(
    mode: RunStartMode,
    lifecycle: Lifecycle,
    set_up: impl FnOnce(&RuntimeFixture),
) -> Pull {
    pull_with_slots(1, mode, lifecycle, set_up).await
}

/// A worker that starts with one slot and may grow to `slots`.
async fn pull_with_slots(
    slots: usize,
    mode: RunStartMode,
    lifecycle: Lifecycle,
    set_up: impl FnOnce(&RuntimeFixture),
) -> Pull {
    pull_from(fixture_worker().await, slots, mode, lifecycle, set_up)
}

fn pull_from(
    (fixture, mut worker, server): (Arc<RuntimeFixture>, Worker, tokio::task::JoinHandle<()>),
    slots: usize,
    mode: RunStartMode,
    lifecycle: Lifecycle,
    set_up: impl FnOnce(&RuntimeFixture),
) -> Pull {
    worker.run_start_mode = mode;
    *fixture.runtime_capabilities.lock().unwrap() = vec![
        crate::client::PULL_COMPLETION_LIFECYCLE_V1_CAPABILITY.to_string(),
        crate::client::RUN_STARTED_ON_RECEIPT_CAPABILITY.to_string(),
    ];
    fixture.completion_release.add_permits(100);
    set_up(&fixture);
    let handled = Arc::new(std::sync::Mutex::new(Vec::new()));
    let steps = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (seen, ended, language) = (handled.clone(), steps.clone(), worker.clone());
    let handler = move |message: RuntimeMessage, _| {
        let (seen, ended, language) = (seen.clone(), ended.clone(), language.clone());
        async move {
            let Some(runtime_message::MessageData::DispatchComponent(request)) =
                message.message_data
            else {
                panic!("expected a dispatched job");
            };
            seen.lock().unwrap().push(request.lease_id.clone());
            emit(&language, &request, lifecycle).await;
            if lifecycle == Lifecycle::BeforeAStep {
                let end = write_step(&language, &request).await;
                ended.lock().unwrap().push(end);
            }
            Ok(Some(ServiceMessage {
                message_type: Some(service_message::MessageType::FunctionResponse(
                    DispatchComponentResponse {
                        invocation_id: request.invocation_id,
                        success: true,
                        event_type: "run.completed".into(),
                        result: Some(dispatch_component_response::Result::OutputData(
                            b"done".to_vec(),
                        )),
                        ..Default::default()
                    },
                )),
                ..Default::default()
            }))
        }
    };
    let (stop, stopped) = tokio::sync::watch::channel(false);
    // The claim timeout is what sets how often a lease is renewed.
    let mut settings = worker.parked_slot_settings(slots, |_| None);
    settings.claim_timeout_ms = CLAIM_TIMEOUT_MS;
    let task = worker.spawn_parked_poll_task_with(
        settings,
        flume::unbounded().0,
        handler,
        stopped,
        Arc::new(AtomicUsize::new(0)),
        vec![crate::client::PULL_COMPLETION_LIFECYCLE_V1_CAPABILITY.to_string()],
        vec![],
    );
    Pull {
        fixture,
        worker,
        handled,
        steps,
        stop,
        task,
        server,
    }
}

impl Pull {
    async fn wait_for(&self, what: &str, done: impl Fn(&RuntimeFixture) -> bool) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !done(&self.fixture) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
    }

    async fn completions(&self, count: usize) {
        self.wait_for("CompleteJob", |fixture| {
            fixture.completions.lock().unwrap().len() >= count
        })
        .await;
    }

    async fn stop(self) {
        self.stop.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(5), self.task)
            .await
            .unwrap()
            .unwrap();
        self.server.abort();
    }

    fn handled(&self) -> Vec<String> {
        self.handled.lock().unwrap().clone()
    }

    /// The leases with a start on the journal, whichever call carried it.
    fn started_leases(&self) -> Vec<String> {
        let appended = self.fixture.appended.lock().unwrap();
        let completions = self.fixture.completions.lock().unwrap();
        appended
            .iter()
            .chain(completions.iter().flat_map(|job| &job.lifecycle_records))
            .filter(|record| record.event_type == "run.started")
            .map(|record| record.metadata["lease_id"].clone())
            .collect()
    }

    fn bundled(&self, completion: usize) -> Vec<String> {
        self.fixture.completions.lock().unwrap()[completion]
            .lifecycle_records
            .iter()
            .map(|record| record.event_type.clone())
            .collect()
    }
}

const FIRST: &str = "shutdown-test-lease";
const RUN: &str = "shutdown-test-run";
const CLAIM_TIMEOUT_MS: i64 = 400;

fn next_job(lease_id: &str, attempt: i32) -> JobAssignment {
    JobAssignment {
        job_id: "shutdown-test-run".into(),
        run_id: "shutdown-test-run".into(),
        component_name: "drain".into(),
        component_type: ComponentType::Function as i32,
        lease_id: lease_id.into(),
        lease_expires_at_ms: current_time_ms() + 300_000,
        attempt,
        input_data: b"{}".to_vec(),
        metadata: HashMap::from([
            ("project_id".into(), "shutdown-project".into()),
            ("deployment_id".into(), "shutdown-deployment".into()),
        ]),
        ..Default::default()
    }
}

#[tokio::test]
async fn user_code_waits_for_the_start_to_commit() {
    let pull = pull(RunStartMode::Negotiated, Lifecycle::Queued, |fixture| {
        fixture.append_release.forget_permits(1_000);
    })
    .await;
    pull.fixture
        .append_entered
        .acquire()
        .await
        .unwrap()
        .forget();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(pull.handled().is_empty(), "user code ran before the commit");
    pull.fixture.append_release.add_permits(1_000);
    pull.completions(1).await;
    assert_eq!(pull.handled(), [FIRST]);
    pull.stop().await;
}

#[tokio::test]
async fn every_attempt_commits_its_own_start_whichever_way_the_sdk_writes_one() {
    for lifecycle in [
        Lifecycle::Queued,
        Lifecycle::QueuedPastTheWorker,
        Lifecycle::Acknowledged,
        Lifecycle::Batched,
        Lifecycle::NoStart,
    ] {
        let pull = pull(RunStartMode::Negotiated, lifecycle, |fixture| {
            fixture
                .later_jobs
                .lock()
                .unwrap()
                .extend([next_job("resumed", 3), next_job("retried", 4)]);
        })
        .await;
        pull.completions(3).await;
        assert_eq!(pull.handled(), [FIRST, "resumed", "retried"]);
        assert_eq!(pull.started_leases(), [FIRST, "resumed", "retried"]);
        if lifecycle == Lifecycle::Queued {
            assert_eq!(pull.bundled(0), ["function.started"]);
        }
        // The mark goes with the job, so it can't hide a later run's start.
        let queue = pull.worker.journal_queue();
        pull.stop().await;
        assert!(!queue.start_already_committed(RUN, "", "run.started"));
    }
}

#[tokio::test]
async fn a_refused_lease_runs_nothing_and_the_slot_moves_on() {
    let pull = pull(RunStartMode::Negotiated, Lifecycle::Queued, |fixture| {
        fixture
            .append_answers
            .lock()
            .unwrap()
            .push_back(tonic::Status::failed_precondition(
                "worker lifecycle mutation rejected: lease_expired",
            ));
        fixture
            .later_jobs
            .lock()
            .unwrap()
            .push_back(next_job("next", 4));
    })
    .await;
    pull.completions(1).await;
    assert_eq!(pull.handled(), ["next"]);
    {
        let completions = pull.fixture.completions.lock().unwrap();
        assert_eq!(completions.len(), 1);
        assert_eq!(completions[0].lease_id, "next");
    }
    pull.stop().await;
}

#[tokio::test]
async fn a_start_the_runtime_could_not_take_yet_still_comes_before_user_code() {
    let pull = pull(RunStartMode::Negotiated, Lifecycle::Queued, |fixture| {
        fixture.append_answers.lock().unwrap().extend([
            tonic::Status::unavailable("no leader"),
            tonic::Status::unavailable("no leader"),
        ]);
        fixture.append_release.forget_permits(1_000);
        fixture.append_release.add_permits(2);
    })
    .await;
    pull.wait_for("the third try", |fixture| {
        fixture.appended.lock().unwrap().len() == 3
    })
    .await;
    assert!(pull.handled().is_empty());
    pull.fixture.append_release.add_permits(1_000);
    pull.completions(1).await;
    {
        let appended = pull.fixture.appended.lock().unwrap();
        assert!(appended.iter().all(|record| *record == appended[0]));
    }
    pull.stop().await;
}

/// The runtime has the last word: a session it didn't offer this to, or a
/// worker that switched it off, sends exactly what a worker without it sends.
#[tokio::test]
async fn a_start_needs_the_runtimes_offer() {
    const OFFER: &str = "run_started_on_receipt_v1";
    for (mode, offers, commits) in [
        (RunStartMode::Negotiated, true, true),
        (RunStartMode::Negotiated, false, false),
        (RunStartMode::parse(Some("enabled")), false, false),
        (RunStartMode::Disabled, true, false),
    ] {
        let pull = pull(mode, Lifecycle::Queued, |fixture| {
            let mut offered = fixture.runtime_capabilities.lock().unwrap();
            offered.retain(|name| name != OFFER);
            if offers {
                offered.push(OFFER.to_string());
            }
            // Held back, so user code that didn't wait would show.
            hold_appends(fixture);
        })
        .await;
        if commits {
            pull.fixture
                .append_entered
                .acquire()
                .await
                .unwrap()
                .forget();
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(pull.handled().is_empty(), "user code ran before the commit");
            pull.fixture.append_release.add_permits(1_000);
        }
        pull.completions(1).await;
        assert_eq!(pull.handled(), [FIRST]);
        let appended = pull.fixture.appended.lock().unwrap().len();
        if commits {
            assert_eq!(appended, 1);
            assert_eq!(pull.bundled(0), ["function.started"]);
        } else {
            assert_eq!(appended, 0);
            assert_eq!(pull.bundled(0), ["run.started", "function.started"]);
        }
        {
            let registered = pull.fixture.registered.lock().unwrap();
            let advertises = registered[0]
                .supported_protocol_capabilities
                .iter()
                .any(|name| name == OFFER);
            assert_eq!(advertises, mode != RunStartMode::Disabled);
            assert!(!registered[0]
                .required_protocol_capabilities
                .iter()
                .any(|name| name == OFFER));
        }
        pull.stop().await;
    }
}

/// Holds every answer to AppendBatch back until the test lets it go.
fn hold_appends(fixture: &RuntimeFixture) {
    fixture.append_release.forget_permits(1_000);
}

#[tokio::test]
async fn a_run_that_already_ended_is_dropped() {
    let pull = pull(RunStartMode::Negotiated, Lifecycle::Queued, |fixture| {
        fixture.runs_have_ended.store(true, Ordering::SeqCst);
    })
    .await;
    // The slot is free again once it polls for more.
    pull.wait_for("the next poll", |fixture| {
        fixture.polls.load(Ordering::SeqCst) >= 2
    })
    .await;
    assert!(pull.handled().is_empty());
    assert!(pull.fixture.completions.lock().unwrap().is_empty());
    pull.stop().await;
}

/// Everything a dropped job had reserved, plus the lease's renewals.
async fn assert_nothing_is_left(pull: &Pull) {
    let worker = &pull.worker;
    assert!(worker.pending_lease_ids.lock().unwrap().is_empty());
    assert!(worker.streaming_runs.lock().unwrap().is_empty());
    assert!(!worker.journal_queue().is_held(RUN));
    assert!(!worker
        .journal_queue()
        .start_already_committed(RUN, "", "run.started"));
    let renewals = pull.fixture.renewals.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(3 * CLAIM_TIMEOUT_MS as u64 / 2)).await;
    assert_eq!(pull.fixture.renewals.load(Ordering::SeqCst), renewals);
}

#[tokio::test]
async fn a_cancel_reaches_a_waiting_start_and_leaves_nothing_behind() {
    let pull = pull_with_slots(2, RunStartMode::Negotiated, Lifecycle::Queued, |fixture| {
        hold_appends(fixture);
        // With the only slot stuck on its start, this poll comes only if the
        // worker opened another.
        fixture
            .revoked_on_later_polls
            .lock()
            .unwrap()
            .push_back(vec![RevokedRun {
                run_id: RUN.into(),
                lease_id: FIRST.into(),
            }]);
    })
    .await;
    // The two slots poll again once the job is dropped.
    pull.wait_for("both slots to poll", |fixture| {
        fixture.polls.load(Ordering::SeqCst) >= 4
    })
    .await;
    assert!(pull.handled().is_empty());
    assert_nothing_is_left(&pull).await;
    pull.stop().await;
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Held {
    AtItsStart,
    AtAStep,
}

/// A run of a partition without a leader: nothing it appends is recorded, from
/// its start on or only once its start is.
async fn pull_held(held: Held) -> Pull {
    let lifecycle = Lifecycle::BeforeAStep;
    let pull = pull_with_slots(2, RunStartMode::Negotiated, lifecycle, |fixture| {
        hold_appends(fixture);
        let no_leader = || tonic::Status::unavailable("no leader");
        fixture
            .append_answers
            .lock()
            .unwrap()
            .extend(std::iter::repeat_with(no_leader).take(1_000));
    })
    .await;
    pull.wait_for("the start", |fixture| {
        !fixture.appended.lock().unwrap().is_empty()
    })
    .await;
    let answers = &pull.fixture.append_answers;
    if held == Held::AtAStep {
        let outage = std::mem::take(&mut *answers.lock().unwrap());
        pull.fixture.append_release.add_permits(1);
        // The first append after the start is the step's events.
        pull.wait_for("the step's events", |fixture| {
            fixture.appended.lock().unwrap().len() == 2
        })
        .await;
        *answers.lock().unwrap() = outage;
    }
    pull.fixture.append_release.add_permits(100_000);
    pull
}

#[tokio::test]
async fn a_held_run_ends_with_its_lease_wherever_it_waits() {
    for held in [Held::AtItsStart, Held::AtAStep] {
        for cancelled in [true, false] {
            let pull = pull_held(held).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert!(pull.fixture.completions.lock().unwrap().is_empty());
            if cancelled {
                let worker = &pull.worker;
                revoke_execution_authority(RUN, FIRST, &worker.attempts, &worker.cancel_hook);
            } else {
                *pull.fixture.refused_renewal.lock().unwrap() = FIRST.into();
            }
            tokio::time::timeout(Duration::from_secs(5), async {
                while !pull.worker.pending_lease_ids.lock().unwrap().is_empty() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("{held:?}, cancelled {cancelled}: the run is still held"));
            assert_nothing_is_left(&pull).await;
            let sends = pull.fixture.appended.lock().unwrap().len();
            tokio::time::sleep(Duration::from_millis(1_200)).await;
            assert_eq!(pull.fixture.appended.lock().unwrap().len(), sends);
            assert!(pull.fixture.completions.lock().unwrap().is_empty());
            let (handled, steps) = (pull.handled(), pull.steps.lock().unwrap().clone());
            if held == Held::AtItsStart {
                assert!(handled.is_empty() && steps.is_empty());
            } else {
                // The code is stopped, or its step tells it to stop.
                assert_eq!(handled, [FIRST]);
                assert!(!steps.contains(&StepEnd::Sent));
            }
            pull.stop().await;
        }
    }
}

#[tokio::test]
async fn a_held_run_finishes_on_a_stopping_worker_once_its_partition_is_back() {
    for held in [Held::AtItsStart, Held::AtAStep] {
        let pull = pull_held(held).await;
        pull.stop.send(true).unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        let (fixture, steps) = (pull.fixture.clone(), pull.steps.clone());
        assert!(fixture.completions.lock().unwrap().is_empty(), "{held:?}");
        assert!(!pull.task.is_finished(), "{held:?}: the run was let go");
        fixture.append_answers.lock().unwrap().clear();
        tokio::time::timeout(Duration::from_secs(5), pull.task)
            .await
            .unwrap()
            .unwrap();
        pull.server.abort();
        assert_eq!(*steps.lock().unwrap(), [StepEnd::Sent], "{held:?}");
        let completions = fixture.completions.lock().unwrap();
        assert_eq!(completions.len(), 1, "{held:?}");
        assert!(completions[0].success, "{held:?}");
    }
}

#[tokio::test]
async fn a_lease_is_renewed_while_its_start_waits() {
    let pull = pull(RunStartMode::Negotiated, Lifecycle::Queued, |fixture| {
        hold_appends(fixture);
        *fixture.first_job.lock().unwrap() = Some(JobAssignment {
            lease_expires_at_ms: current_time_ms() + CLAIM_TIMEOUT_MS,
            ..next_job(FIRST, 3)
        });
    })
    .await;
    // Well past the expiry the job came with.
    tokio::time::sleep(Duration::from_millis(2 * CLAIM_TIMEOUT_MS as u64)).await;
    assert!(pull.fixture.renewals.load(Ordering::SeqCst) > 0);
    assert!(pull.handled().is_empty());
    pull.fixture.append_release.add_permits(1_000);
    pull.completions(1).await;
    assert_eq!(pull.handled(), [FIRST]);
    pull.stop().await;
}

#[tokio::test]
async fn a_stopping_worker_runs_a_job_whose_start_was_under_way() {
    let pull = pull(RunStartMode::Negotiated, Lifecycle::Queued, hold_appends).await;
    pull.fixture
        .append_entered
        .acquire()
        .await
        .unwrap()
        .forget();
    let (fixture, handled) = (pull.fixture.clone(), pull.handled.clone());
    pull.stop.send(true).unwrap();
    fixture.append_release.add_permits(1_000);
    pull.stop().await;
    assert_eq!(*handled.lock().unwrap(), [FIRST]);
    let completions = fixture.completions.lock().unwrap();
    assert_eq!(completions.len(), 1);
    assert!(completions[0].success);
}

#[tokio::test]
async fn a_stopping_worker_drops_a_job_whose_start_was_refused() {
    let pull = pull(RunStartMode::Negotiated, Lifecycle::Queued, |fixture| {
        hold_appends(fixture);
        fixture
            .append_answers
            .lock()
            .unwrap()
            .push_back(tonic::Status::resource_exhausted("slow down"));
    })
    .await;
    pull.fixture
        .append_entered
        .acquire()
        .await
        .unwrap()
        .forget();
    let (fixture, handled) = (pull.fixture.clone(), pull.handled.clone());
    pull.stop.send(true).unwrap();
    fixture.append_release.add_permits(1_000);
    pull.stop().await;
    assert!(handled.lock().unwrap().is_empty());
    assert_eq!(fixture.appended.lock().unwrap().len(), 1);
    assert!(fixture.completions.lock().unwrap().is_empty());
}

/// Without this the run would be handed out and dropped on every attempt, with
/// its reason only in worker logs.
#[tokio::test]
async fn a_refused_start_fails_the_run_with_the_reason() {
    let pull = pull(RunStartMode::Negotiated, Lifecycle::Queued, |fixture| {
        fixture
            .append_answers
            .lock()
            .unwrap()
            .push_back(tonic::Status::invalid_argument("the record is too large"));
    })
    .await;
    pull.wait_for("the next poll", |fixture| {
        fixture.polls.load(Ordering::SeqCst) >= 2
    })
    .await;
    assert!(pull.handled().is_empty());
    {
        let completions = pull.fixture.completions.lock().unwrap();
        assert_eq!(completions.len(), 1);
        let failure = &completions[0];
        assert!(!failure.success);
        assert_eq!(failure.lease_id, FIRST);
        assert_eq!(failure.error_code, "RUN_START_REFUSED");
        assert!(
            failure.error_message.contains("the record is too large"),
            "{}",
            failure.error_message
        );
        assert_eq!(failure.metadata["workerless_retryable"], "false");
        assert!(failure.lifecycle_records.is_empty());
    }
    assert_nothing_is_left(&pull).await;
    pull.stop().await;
}

/// Two attempts of one run can share a worker, and the newer one can run under
/// a session that didn't negotiate this.
#[tokio::test]
async fn another_attempts_committed_start_does_not_hide_this_ones() {
    for lifecycle in [
        Lifecycle::Queued,
        Lifecycle::QueuedPastTheWorker,
        Lifecycle::Acknowledged,
        Lifecycle::Batched,
    ] {
        let (fixture, worker, server) = fixture_worker().await;
        let _older = worker.journal_queue().hold_committed_start(RUN, "older");
        let pull = pull_from(
            (fixture, worker, server),
            1,
            RunStartMode::Disabled,
            lifecycle,
            |_| {},
        );
        pull.completions(1).await;
        // What didn't travel with the result is still on its way.
        pull.wait_for("the start", |_| !pull.started_leases().is_empty())
            .await;
        assert_eq!(pull.started_leases(), [FIRST]);
        pull.stop().await;
    }
}

#[tokio::test]
async fn a_dropped_job_leaves_the_runs_new_attempt_alone() {
    let pull = pull_with_slots(2, RunStartMode::Negotiated, Lifecycle::Queued, |fixture| {
        hold_appends(fixture);
        fixture
            .later_jobs
            .lock()
            .unwrap()
            .push_back(next_job("second", 4));
    })
    .await;
    // The second grant stops the first attempt, whose slot then polls again.
    pull.wait_for("the first attempt to be dropped", |fixture| {
        fixture.polls.load(Ordering::SeqCst) >= 3
    })
    .await;
    assert!(pull.handled().is_empty());
    let worker = &pull.worker;
    assert_eq!(worker.pending_lease_ids.lock().unwrap()[RUN], "second");
    assert!(worker.journal_queue().is_held(RUN));
    pull.fixture.append_release.add_permits(1_000);
    pull.completions(1).await;
    assert_eq!(pull.handled(), ["second"]);
    assert_eq!(pull.bundled(0), ["function.started"]);
    pull.stop().await;
}

#[test]
fn an_old_attempts_slow_start_does_not_count_the_new_attempts_slot() {
    let phases = WorkerSlotPhases::default();
    let old = phases.claim(RUN.into(), None, 0);
    let new = phases.claim(RUN.into(), None, 1);
    old.count_while_waiting();
    assert_eq!(phases.lock_state().occupied(), 0);
    new.count_while_waiting();
    assert_eq!(phases.lock_state().occupied(), 1);
}

#[derive(Clone, Default)]
struct Warnings(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for Warnings {
    fn write(&mut self, line: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(line);
        Ok(line.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Warnings {
    /// Keeps this thread's warnings until the guard goes.
    fn capture() -> (Self, impl Sized) {
        let warnings = Self::default();
        let output = warnings.clone();
        // With one subscriber, a log line first reached on a thread without it,
        // as another test's is, stays off everywhere. With two, both are asked.
        let second = tracing::Dispatch::new(tracing_subscriber::registry());
        let guard = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_max_level(tracing::Level::WARN)
                .with_ansi(false)
                .with_writer(move || output.clone())
                .finish(),
        );
        (warnings, (second, guard))
    }

    fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}

/// After the first minute the worker lets the lease end on purpose. The job's
/// own line says so, and its renewals add none.
#[tokio::test(start_paused = true)]
async fn letting_a_lease_end_logs_nothing_of_its_own() {
    let (warnings, _guard) = Warnings::capture();
    let calls = Arc::new(AtomicUsize::new(0));
    let lease = StartLease::new(0, LEASE.as_millis() as i64);
    tokio::time::sleep(RUN_START_EXTENDS_LEASE_FOR).await;
    let attempts = RunAttempts::default();
    let (_stop, stopped) = tokio::sync::oneshot::channel();
    spawn_active_lease_renewal(
        StartLeaseRenewal {
            client: Renewals(calls.clone()),
            lease,
        },
        ActiveLeaseAuthority {
            worker_id: "worker-1".into(),
            project_id: "project-1".into(),
            deployment_id: "deployment-1".into(),
            run_id: RUN.into(),
            lease_id: FIRST.into(),
            attempt: 0,
            lease_timeout_ms: 300,
            lease_expires_at_ms: current_time_ms() + 300,
            session: ActiveLeaseSession::Pull(Arc::new(Sessions::new("session-1", None))),
        },
        attempts.clone(),
        Default::default(),
        stopped,
    )
    .unwrap()
    .await
    .unwrap();
    assert!(attempts.is_revoked(RUN, FIRST), "the lease ended");
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(warnings.text(), "");
}

#[tokio::test]
async fn a_dropped_job_says_why_once() {
    let (warnings, _guard) = Warnings::capture();
    let pull = pull(RunStartMode::Negotiated, Lifecycle::Queued, |fixture| {
        fixture.append_answers.lock().unwrap().extend([
            tonic::Status::unavailable("no leader"),
            tonic::Status::unavailable("still no leader"),
            tonic::Status::unavailable("no leader at all"),
            tonic::Status::permission_denied("wrong project"),
        ]);
    })
    .await;
    pull.wait_for("the next poll", |fixture| {
        fixture.polls.load(Ordering::SeqCst) >= 2
    })
    .await;
    pull.stop().await;
    let lines = warnings.text();
    let about = |text: &str| lines.lines().filter(|line| line.contains(text)).count();
    assert_eq!(about("run.started was not committed for"), 1, "{lines}");
    assert_eq!(about("Dropping an assignment"), 1, "{lines}");
    let dropped = lines
        .lines()
        .find(|line| line.contains("Dropping an assignment"))
        .unwrap();
    for part in [RUN, FIRST, "attempt=3", "not_permitted", "wrong project"] {
        assert!(dropped.contains(part), "{part} missing: {dropped}");
    }
}
