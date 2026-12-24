//! A pulled run's start is on the journal before its user code runs, once per
//! lease, and not at all where the runtime or the switch says so.
use super::pull_shutdown_tests::{fixture_worker, RuntimeFixture};
use super::run_start::{RunStartRetry, RunStartSender};
use super::*;
use crate::pb::*;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};

const NAME: &str = "a_name_for_tests";

#[test]
fn an_unnamed_capability_is_never_advertised_and_needs_the_switch() {
    for mode in [
        RunStartMode::Negotiated,
        RunStartMode::Enabled,
        RunStartMode::Disabled,
    ] {
        assert_eq!(mode.advertised(None), None);
        assert_eq!(
            mode.commits(None, |_| panic!("nothing to negotiate")),
            mode == RunStartMode::Enabled
        );
    }
}

#[test]
fn a_named_capability_is_advertised_and_used_only_where_negotiated() {
    for mode in [RunStartMode::Negotiated, RunStartMode::Enabled] {
        assert_eq!(mode.advertised(Some(NAME)), Some(NAME));
        assert!(mode.commits(Some(NAME), |capability| capability == NAME));
        assert!(
            !mode.commits(Some(NAME), |_| false),
            "an older runtime keeps the lifecycle it knows"
        );
    }
    assert_eq!(RunStartMode::Disabled.advertised(Some(NAME)), None);
    assert!(!RunStartMode::Disabled.commits(Some(NAME), |_| true));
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

/// Answers starts from a script, then keeps giving the last answer.
struct Script {
    answers: VecDeque<Option<tonic::Status>>,
    then: Option<tonic::Status>,
    sent: Vec<Record>,
}

#[async_trait::async_trait]
impl RunStartSender for Script {
    async fn send_run_start(&mut self, record: Record) -> Result<()> {
        self.sent.push(record);
        let answer = self
            .answers
            .pop_front()
            .unwrap_or_else(|| self.then.clone());
        match answer {
            None => Ok(()),
            // Stands for a call nobody answers.
            Some(status) if status.code() == tonic::Code::DataLoss => std::future::pending().await,
            Some(status) => Err(crate::client::engine_append_status_error(
                "Engine AppendBatch",
                status,
            )),
        }
    }
}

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

fn status(code: tonic::Code, message: &str) -> Option<tonic::Status> {
    Some(tonic::Status::new(code, message))
}

const LEASE: Duration = Duration::from_secs(30);

async fn commit(
    answers: Vec<Option<tonic::Status>>,
    then: Option<tonic::Status>,
    session: &Sessions,
) -> (RunStart, Vec<Record>) {
    let mut runtime = Script {
        answers: answers.into(),
        then,
        sent: Vec::new(),
    };
    let start = commit_run_start(
        &mut runtime,
        run_started_record(&dispatch(b"{}"), "project-1").unwrap(),
        session,
        tokio::time::Instant::now() + LEASE,
        || false,
        &RUN_START_RETRY,
    )
    .await;
    (start, runtime.sent)
}

#[tokio::test(start_paused = true)]
async fn a_start_is_resent_unchanged_until_the_runtime_answers() {
    let (start, sent) = commit(
        vec![
            status(tonic::Code::Unavailable, "no leader"),
            status(tonic::Code::DataLoss, "never answers"),
            status(tonic::Code::Internal, "overloaded"),
            status(tonic::Code::ResourceExhausted, "slow down"),
            // The runtime hasn't committed the assignment yet.
            status(
                tonic::Code::Unavailable,
                "worker assignment is not yet committed",
            ),
        ],
        None,
        &Sessions::new("session-1", None),
    )
    .await;
    assert_eq!(start, RunStart::Committed);
    assert_eq!(sent.len(), 6);
    assert!(sent.iter().all(|record| *record == sent[0]));
}

#[tokio::test(start_paused = true)]
async fn a_start_that_cannot_commit_gives_up_when_the_lease_ends() {
    for answer in [tonic::Code::Unavailable, tonic::Code::DataLoss] {
        let began = tokio::time::Instant::now();
        let (start, sent) = commit(
            Vec::new(),
            status(answer, "down"),
            &Sessions::new("session-1", None),
        )
        .await;
        assert_eq!(start, RunStart::NotOurs);
        assert!(sent.len() > 3);
        assert!(began.elapsed() <= LEASE + Duration::from_millis(5));
    }
}

#[tokio::test(start_paused = true)]
async fn a_start_refused_for_its_lease_is_sent_once() {
    for reason in ["lease_expired", "authority_stale", "run_not_active"] {
        let (start, sent) = commit(
            vec![status(
                tonic::Code::FailedPrecondition,
                &format!("worker lifecycle mutation rejected: {reason}"),
            )],
            None,
            &Sessions::new("session-1", None),
        )
        .await;
        assert_eq!(start, RunStart::NotOurs);
        assert_eq!(sent.len(), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn a_runtime_that_does_not_take_starts_falls_back() {
    for code in [
        tonic::Code::Unimplemented,
        tonic::Code::InvalidArgument,
        tonic::Code::OutOfRange,
    ] {
        let (start, sent) = commit(
            vec![status(code, "no")],
            None,
            &Sessions::new("session-1", None),
        )
        .await;
        assert_eq!(start, RunStart::Unsupported);
        assert_eq!(sent.len(), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn an_expired_session_is_replaced_and_the_start_goes_again() {
    let session = Sessions::new("session-1", Some("session-2"));
    let (start, sent) = commit(
        vec![status(
            tonic::Code::PermissionDenied,
            "worker session is not active",
        )],
        None,
        &session,
    )
    .await;
    assert_eq!(start, RunStart::Committed);
    let sessions: Vec<_> = sent
        .iter()
        .map(|record| record.metadata["worker_session_id"].as_str())
        .collect();
    assert_eq!(sessions, ["session-1", "session-2"]);
    assert_eq!(session.refreshes.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn a_start_sent_under_a_session_replaced_meanwhile_gets_one_more_try() {
    struct Replaced<'a>(&'a Sessions, Vec<String>);
    #[async_trait::async_trait]
    impl RunStartSender for Replaced<'_> {
        async fn send_run_start(&mut self, record: Record) -> Result<()> {
            self.1.push(record.metadata["worker_session_id"].clone());
            // Another slot registers a new session while this is in flight.
            self.0.refresh("session-1").await;
            Err(crate::client::engine_append_status_error(
                "Engine AppendBatch",
                tonic::Status::failed_precondition(
                    "worker lifecycle mutation rejected: authority_stale",
                ),
            ))
        }
    }
    let session = Sessions::new("session-1", Some("session-2"));
    let mut runtime = Replaced(&session, Vec::new());
    let start = commit_run_start(
        &mut runtime,
        run_started_record(&dispatch(b"{}"), "project-1").unwrap(),
        &session,
        tokio::time::Instant::now() + LEASE,
        || false,
        &RUN_START_RETRY,
    )
    .await;
    assert_eq!(start, RunStart::NotOurs);
    assert_eq!(runtime.1, ["session-1", "session-2"]);
}

#[tokio::test(start_paused = true)]
async fn a_run_cancelled_while_its_start_is_in_flight_does_not_run() {
    struct Cancelled<'a>(&'a std::sync::atomic::AtomicBool);
    #[async_trait::async_trait]
    impl RunStartSender for Cancelled<'_> {
        async fn send_run_start(&mut self, _: Record) -> Result<()> {
            self.0.store(true, Ordering::SeqCst);
            Ok(())
        }
    }
    let revoked = std::sync::atomic::AtomicBool::new(false);
    let start = commit_run_start(
        &mut Cancelled(&revoked),
        run_started_record(&dispatch(b"{}"), "project-1").unwrap(),
        &Sessions::new("session-1", None),
        tokio::time::Instant::now() + LEASE,
        || revoked.load(Ordering::SeqCst),
        &RunStartRetry {
            attempt_timeout: LEASE,
            ..RUN_START_RETRY
        },
    )
    .await;
    assert_eq!(start, RunStart::NotOurs);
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
}

struct Pull {
    fixture: Arc<RuntimeFixture>,
    worker: Worker,
    handled: Arc<std::sync::Mutex<Vec<String>>>,
    stop: tokio::sync::watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
    server: tokio::task::JoinHandle<()>,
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
        Lifecycle::Queued | Lifecycle::NoStart => {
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
    let (fixture, mut worker, server) = fixture_worker().await;
    worker.run_start_mode = mode;
    *fixture.runtime_capabilities.lock().unwrap() =
        vec![crate::client::PULL_COMPLETION_LIFECYCLE_V1_CAPABILITY.to_string()];
    fixture.completion_release.add_permits(100);
    set_up(&fixture);
    let handled = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (seen, language) = (handled.clone(), worker.clone());
    let handler = move |message: RuntimeMessage, _| {
        let (seen, language) = (seen.clone(), language.clone());
        async move {
            let Some(runtime_message::MessageData::DispatchComponent(request)) =
                message.message_data
            else {
                panic!("expected a dispatched job");
            };
            seen.lock().unwrap().push(request.lease_id.clone());
            emit(&language, &request, lifecycle).await;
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
    let task = worker.spawn_parked_poll_task(
        flume::unbounded().0,
        handler,
        stopped,
        1,
        Arc::new(AtomicUsize::new(0)),
        vec![crate::client::PULL_COMPLETION_LIFECYCLE_V1_CAPABILITY.to_string()],
        vec![],
    );
    Pull {
        fixture,
        worker,
        handled,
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
    let pull = pull(RunStartMode::Enabled, Lifecycle::Queued, |fixture| {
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
        let pull = pull(RunStartMode::Enabled, lifecycle, |fixture| {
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
        assert!(!queue.start_already_committed("shutdown-test-run", "run.started"));
    }
}

#[tokio::test]
async fn a_refused_lease_runs_nothing_and_the_slot_moves_on() {
    let pull = pull(RunStartMode::Enabled, Lifecycle::Queued, |fixture| {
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
    let pull = pull(RunStartMode::Enabled, Lifecycle::Queued, |fixture| {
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

#[tokio::test]
async fn an_older_runtime_gets_the_start_with_the_result() {
    let pull = pull(RunStartMode::Enabled, Lifecycle::Queued, |fixture| {
        fixture
            .append_answers
            .lock()
            .unwrap()
            .push_back(tonic::Status::unimplemented("unknown method"));
    })
    .await;
    pull.completions(1).await;
    assert_eq!(pull.handled(), [FIRST]);
    assert_eq!(pull.bundled(0), ["run.started", "function.started"]);
    pull.stop().await;
}

#[tokio::test]
async fn nothing_changes_while_the_switch_is_off() {
    let pull = pull(RunStartMode::Negotiated, Lifecycle::Queued, |_| {}).await;
    pull.completions(1).await;
    assert!(pull.fixture.appended.lock().unwrap().is_empty());
    assert_eq!(pull.bundled(0), ["run.started", "function.started"]);
    pull.stop().await;
}
