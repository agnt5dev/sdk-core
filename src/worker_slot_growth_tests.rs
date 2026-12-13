//! Run real parked pull slots against a local Engine fixture and check what the
//! slot limit does to registration, capacity reports and the slots themselves.
//! Most lag reports carry made-up timestamps far ahead of the worker's clock,
//! so a test moves the limit exactly and the stale check never fires on its
//! own; the stale-check test uses the real clock.
use super::*;
use crate::pb::*;
use crate::slot_limit::tests::{good_reports, lag_until_dropped, step_reports};
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::Semaphore;
use tonic::codegen::{Body, BoxFuture, Service, StdError};

/// Far ahead of any real worker clock reading in a test.
const SYNTHETIC_START_MS: u64 = 1_000_000_000;

struct RuntimeFixture {
    registrations: std::sync::Mutex<Vec<RegisterWorkerSessionRequest>>,
    reports: std::sync::Mutex<Vec<ReportWorkerCapacityRequest>>,
    /// Jobs the fixture still has to hand out.
    jobs: AtomicUsize,
    next_run: AtomicUsize,
    /// PollJob calls received, and the wait each asked for.
    polls: AtomicUsize,
    waits: std::sync::Mutex<Vec<i64>>,
    /// Polls waiting for work right now, and those of them that asked for a
    /// short wait.
    parked: Arc<AtomicUsize>,
    parked_short: Arc<AtomicUsize>,
    /// Polls the worker abandoned before they answered.
    cancelled: Arc<AtomicUsize>,
    handler_entered: Semaphore,
    handler_release: Semaphore,
    /// While set, CompleteJob waits for a `complete_release` permit, like a
    /// slow runtime.
    hold_completions: std::sync::atomic::AtomicBool,
    complete_release: Semaphore,
}

/// Counts a poll as parked while it waits, and as cancelled if tonic drops it
/// before it answers.
struct Parked {
    parked: Arc<AtomicUsize>,
    short: Option<Arc<AtomicUsize>>,
    cancelled: Arc<AtomicUsize>,
    answered: bool,
}

impl Drop for Parked {
    fn drop(&mut self) {
        self.parked.fetch_sub(1, Ordering::SeqCst);
        if let Some(short) = &self.short {
            short.fetch_sub(1, Ordering::SeqCst);
        }
        if !self.answered {
            self.cancelled.fetch_add(1, Ordering::SeqCst);
        }
    }
}

impl RuntimeFixture {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            registrations: std::sync::Mutex::new(Vec::new()),
            reports: std::sync::Mutex::new(Vec::new()),
            jobs: AtomicUsize::new(0),
            next_run: AtomicUsize::new(0),
            polls: AtomicUsize::new(0),
            waits: std::sync::Mutex::new(Vec::new()),
            parked: Arc::new(AtomicUsize::new(0)),
            parked_short: Arc::new(AtomicUsize::new(0)),
            cancelled: Arc::new(AtomicUsize::new(0)),
            handler_entered: Semaphore::new(0),
            handler_release: Semaphore::new(0),
            hold_completions: std::sync::atomic::AtomicBool::new(false),
            complete_release: Semaphore::new(0),
        })
    }

    fn take_job(&self) -> bool {
        self.jobs
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |jobs| {
                jobs.checked_sub(1)
            })
            .is_ok()
    }

    fn registered_max_slots(&self) -> Option<(u32, u32)> {
        self.registrations.lock().unwrap().first().map(|request| {
            (
                request.max_slots,
                request
                    .slot_policy
                    .as_ref()
                    .map_or(0, |policy| policy.max_slots),
            )
        })
    }

    fn reported_limits(&self) -> Vec<u32> {
        self.reports
            .lock()
            .unwrap()
            .iter()
            .map(|report| report.effective_max_slots)
            .collect()
    }

    async fn register(
        &self,
        request: RegisterWorkerSessionRequest,
    ) -> RegisterWorkerSessionResponse {
        self.registrations.lock().unwrap().push(request);
        RegisterWorkerSessionResponse {
            worker_session_id: "growth-test-session".into(),
            expires_at_ms: current_time_ms() + 300_000,
            ..Default::default()
        }
    }

    async fn poll(&self, request: PollJobRequest) -> PollJobResponse {
        self.polls.fetch_add(1, Ordering::SeqCst);
        self.waits.lock().unwrap().push(request.wait_ms);
        self.parked.fetch_add(1, Ordering::SeqCst);
        let short = (request.wait_ms < 30_000).then(|| {
            self.parked_short.fetch_add(1, Ordering::SeqCst);
            self.parked_short.clone()
        });
        let mut parked = Parked {
            parked: self.parked.clone(),
            short,
            cancelled: self.cancelled.clone(),
            answered: false,
        };
        // Wait for work like the runtime's long poll, up to the wait asked for.
        let deadline = Instant::now() + Duration::from_millis(request.wait_ms.max(0) as u64);
        let found = loop {
            if self.take_job() {
                break true;
            }
            if Instant::now() >= deadline {
                break false;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        };
        parked.answered = true;
        drop(parked);
        if !found {
            return PollJobResponse::default();
        }
        let run = self.next_run.fetch_add(1, Ordering::SeqCst);
        PollJobResponse {
            job: Some(JobAssignment {
                job_id: format!("growth-run-{run}"),
                run_id: format!("growth-run-{run}"),
                component_name: "work".into(),
                component_type: ComponentType::Function as i32,
                lease_id: format!("growth-lease-{run}"),
                lease_expires_at_ms: current_time_ms() + 300_000,
                attempt: 1,
                input_data: b"{}".to_vec(),
                metadata: HashMap::from([
                    ("project_id".into(), "growth-project".into()),
                    ("deployment_id".into(), "growth-deployment".into()),
                ]),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    async fn capacity(&self, request: ReportWorkerCapacityRequest) -> ReportWorkerCapacityResponse {
        self.reports.lock().unwrap().push(request);
        ReportWorkerCapacityResponse::default()
    }

    async fn renew(&self, _: RenewJobLeaseRequest) -> RenewJobLeaseResponse {
        RenewJobLeaseResponse {
            renewed: true,
            lease_expires_at_ms: current_time_ms() + 300_000,
            ..Default::default()
        }
    }

    async fn complete(&self, _: CompleteJobRequest) -> CompleteJobResponse {
        if self.hold_completions.load(Ordering::SeqCst) {
            self.complete_release.acquire().await.unwrap().forget();
        }
        CompleteJobResponse {
            acknowledged: true,
            ..Default::default()
        }
    }

    async fn handle(
        &self,
        worker: &Worker,
        message: RuntimeMessage,
    ) -> Result<Option<ServiceMessage>> {
        let Some(runtime_message::MessageData::DispatchComponent(request)) = message.message_data
        else {
            panic!("expected dispatched pull job");
        };
        // What a language binding does at run.started; the supervisor ramps
        // on it.
        worker.mark_execution_started(&request.invocation_id);
        self.handler_entered.add_permits(1);
        self.handler_release.acquire().await.unwrap().forget();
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
}

#[derive(Clone)]
struct FixtureEngine(Arc<RuntimeFixture>);

impl tonic::server::NamedService for FixtureEngine {
    const NAME: &'static str = "api.v1.EngineService";
}

impl<B> Service<http::Request<B>> for FixtureEngine
where
    B: Body + Send + 'static,
    B::Error: Into<StdError> + Send + 'static,
{
    type Response = http::Response<tonic::body::Body>;
    type Error = std::convert::Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(
        &mut self,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::result::Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        macro_rules! unary {
            ($request:ty, $response:ty, $method:ident) => {{
                struct Method(Arc<RuntimeFixture>);
                impl tonic::server::UnaryService<$request> for Method {
                    type Response = $response;
                    type Future = BoxFuture<tonic::Response<Self::Response>, tonic::Status>;
                    fn call(&mut self, request: tonic::Request<$request>) -> Self::Future {
                        let fixture = self.0.clone();
                        Box::pin(async move {
                            Ok(tonic::Response::new(
                                fixture.$method(request.into_inner()).await,
                            ))
                        })
                    }
                }
                let method = Method(self.0.clone());
                Box::pin(async move {
                    let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::default());
                    Ok(grpc.unary(method, request).await)
                })
            }};
        }
        match request.uri().path() {
            "/api.v1.EngineService/RegisterWorkerSession" => unary!(
                RegisterWorkerSessionRequest,
                RegisterWorkerSessionResponse,
                register
            ),
            "/api.v1.EngineService/PollJob" => unary!(PollJobRequest, PollJobResponse, poll),
            "/api.v1.EngineService/ReportWorkerCapacity" => unary!(
                ReportWorkerCapacityRequest,
                ReportWorkerCapacityResponse,
                capacity
            ),
            "/api.v1.EngineService/RenewJobLease" => {
                unary!(RenewJobLeaseRequest, RenewJobLeaseResponse, renew)
            }
            "/api.v1.EngineService/CompleteJob" => {
                unary!(CompleteJobRequest, CompleteJobResponse, complete)
            }
            _ => Box::pin(async {
                Ok(http::Response::builder()
                    .status(200)
                    .header("grpc-status", "12")
                    .header("content-type", "application/grpc")
                    .body(tonic::body::Body::empty())
                    .unwrap())
            }),
        }
    }
}

struct Run {
    fixture: Arc<RuntimeFixture>,
    worker: Worker,
    stop: tokio::sync::watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
    server: tokio::task::JoinHandle<()>,
}

impl Run {
    fn limit(&self) -> usize {
        self.worker.slot_limit.current()
    }

    fn parked(&self) -> usize {
        self.fixture.parked.load(Ordering::SeqCst)
    }

    /// Feed good synthetic reports, one step's worth per second of made-up
    /// time, letting slots claim work in between, until the limit is
    /// `target`. Returns the next made-up time.
    async fn grow_to(&self, target: usize, mut at: u64) -> u64 {
        let deadline = Instant::now() + Duration::from_secs(3);
        while self.limit() != target {
            assert!(
                Instant::now() < deadline,
                "the limit stopped at {} short of {target}",
                self.limit()
            );
            step_reports(&self.worker.slot_limit, at);
            at += 1_100;
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        at
    }

    fn parked_short(&self) -> usize {
        self.fixture.parked_short.load(Ordering::SeqCst)
    }

    async fn finish(self) {
        self.fixture.handler_release.add_permits(1_000);
        self.fixture.complete_release.add_permits(1_000);
        self.stop.send(true).unwrap();
        let _ = tokio::time::timeout(Duration::from_secs(5), self.task).await;
        self.server.abort();
    }
}

async fn serve(fixture: Arc<RuntimeFixture>) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let incoming = async_stream::stream! {
        loop { yield listener.accept().await.map(|(socket, _)| socket); }
    };
    let service = FixtureEngine(fixture);
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(service)
            .serve_with_incoming(incoming)
            .await
            .unwrap();
    });
    (endpoint, server)
}

fn fixture_worker(endpoint: String, explicit_max_concurrency: Option<u32>) -> Worker {
    let mut config = WorkerConfig::new("growth-test".into(), "v1".into(), "function".into());
    config.coordinator_endpoint = endpoint.clone();
    config.ee_endpoint = endpoint.clone();
    config.engine_endpoint = Some(endpoint);
    config.max_concurrency = explicit_max_concurrency;
    Worker::new(
        config,
        vec![],
        HashMap::from([
            ("project_id".into(), "growth-project".into()),
            ("deployment_id".into(), "growth-deployment".into()),
        ]),
    )
}

fn fixture_handler(
    fixture: &Arc<RuntimeFixture>,
    worker: &Worker,
) -> impl Fn(
    RuntimeMessage,
    flume::Sender<ServiceMessage>,
) -> BoxFuture<Option<ServiceMessage>, SdkError>
       + Send
       + Clone
       + 'static {
    let fixture = fixture.clone();
    let worker = worker.clone();
    move |message, _| {
        let fixture = fixture.clone();
        let worker = worker.clone();
        Box::pin(async move { fixture.handle(&worker, message).await })
    }
}

/// Start real parked slots for a worker with `max_concurrency` set in code or
/// not, a lag reporter taken or not, and the given environment.
async fn start(
    explicit_max_concurrency: Option<u32>,
    take_reporter: bool,
    vars: &[(&str, &str)],
) -> Run {
    let fixture = RuntimeFixture::new();
    let (endpoint, server) = serve(fixture.clone()).await;
    let worker = fixture_worker(endpoint, explicit_max_concurrency);
    if take_reporter {
        let _ = worker.runtime_lag_reporter();
    }
    let vars: HashMap<String, String> = vars
        .iter()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect();
    let env = |name: &str| vars.get(name).cloned();
    let max_concurrency =
        super::resolve_max_concurrency(worker.config.max_concurrency, env) as usize;
    let mut settings = worker.parked_slot_settings(max_concurrency, env);
    settings.capacity_report_interval = Duration::from_millis(20);
    let (stop, stop_rx) = tokio::sync::watch::channel(false);
    let task = worker.spawn_parked_poll_task_with(
        settings,
        flume::unbounded().0,
        fixture_handler(&fixture, &worker),
        stop_rx,
        Arc::new(AtomicUsize::new(0)),
        vec![],
        vec![],
    );
    let run = Run {
        fixture,
        worker,
        stop,
        task,
        server,
    };
    wait_until("the first poll", || run.parked() >= 1).await;
    run
}

async fn wait_until(what: &str, condition: impl FnMut() -> bool) {
    wait_up_to(Duration::from_secs(3), what, condition).await;
}

async fn wait_up_to(within: Duration, what: &str, mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + within;
    while !condition() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn handlers_entered(fixture: &RuntimeFixture, count: u32) {
    tokio::time::timeout(
        Duration::from_secs(3),
        fixture.handler_entered.acquire_many(count),
    )
    .await
    .unwrap_or_else(|_| panic!("{count} handlers did not start"))
    .unwrap()
    .forget();
}

/// Whether one more handler starts within `within`.
async fn another_handler_starts(fixture: &RuntimeFixture, within: Duration) -> bool {
    match tokio::time::timeout(within, fixture.handler_entered.acquire()).await {
        Ok(permit) => {
            permit.unwrap().forget();
            true
        }
        Err(_) => false,
    }
}

const BASE_2_CEILING_4: &[(&str, &str)] = &[
    ("AGNT5_MAX_CONCURRENCY", "2"),
    ("AGNT5_CONCURRENCY_CEILING", "4"),
];

/// Start a worker with base 2 and ceiling 4, give it four jobs whose handlers
/// block, and grow the limit while its slots fill until all four run.
async fn four_busy_slots() -> (Run, u64) {
    let run = start(None, true, BASE_2_CEILING_4).await;
    run.fixture.jobs.store(4, Ordering::SeqCst);
    handlers_entered(&run.fixture, 2).await;
    let at = run.grow_to(4, SYNTHETIC_START_MS).await;
    handlers_entered(&run.fixture, 2).await;
    (run, at)
}

#[tokio::test]
async fn without_a_ceiling_registration_and_reports_carry_the_base() {
    let run = start(None, true, &[("AGNT5_MAX_CONCURRENCY", "4")]).await;
    wait_until("capacity reports", || {
        run.fixture.reported_limits().len() >= 3
    })
    .await;
    assert_eq!(run.fixture.registered_max_slots(), Some((4, 4)));
    assert!(run
        .fixture
        .reported_limits()
        .iter()
        .all(|limit| *limit == 4));
    run.finish().await;
}

#[tokio::test]
async fn max_slots_above_the_base_still_lets_the_worker_grow() {
    // The control plane sets AGNT5_MAX_SLOTS on every app worker.
    let run = start(
        None,
        true,
        &[
            ("AGNT5_MAX_CONCURRENCY", "4"),
            ("AGNT5_MAX_SLOTS", "6"),
            ("AGNT5_CONCURRENCY_CEILING", "8"),
        ],
    )
    .await;
    assert_eq!(run.fixture.registered_max_slots(), Some((6, 6)));
    run.finish().await;
}

#[tokio::test]
async fn a_ceiling_and_a_lag_reporter_register_the_ceiling_and_report_the_live_limit() {
    let run = start(
        None,
        true,
        &[
            ("AGNT5_MAX_CONCURRENCY", "4"),
            ("AGNT5_CONCURRENCY_CEILING", "8"),
        ],
    )
    .await;
    assert_eq!(run.fixture.registered_max_slots(), Some((8, 8)));
    // Limit changes carry the id the worker registered with.
    let registered_id = run.fixture.registrations.lock().unwrap()[0]
        .worker_id
        .clone();
    assert_eq!(run.worker.slot_limit.worker_id(), registered_id);
    wait_until("a report at the base", || {
        run.fixture.reported_limits().contains(&4)
    })
    .await;

    run.fixture.jobs.store(8, Ordering::SeqCst);
    handlers_entered(&run.fixture, 4).await;
    let at = run.grow_to(8, SYNTHETIC_START_MS).await;
    wait_until("a report at the grown limit", || {
        run.fixture.reported_limits().contains(&8)
    })
    .await;

    lag_until_dropped(&run.worker.slot_limit, at);
    let grown_reports = run.fixture.reported_limits().len();
    wait_until("a report back at the base", || {
        run.fixture.reported_limits()[grown_reports..].contains(&4)
    })
    .await;

    let limits = run.fixture.reported_limits();
    let first_grown = limits.iter().position(|limit| *limit > 4).unwrap();
    assert!(limits[..first_grown].iter().all(|limit| *limit == 4));
    run.finish().await;
}

#[tokio::test]
async fn an_idle_worker_stays_at_its_base_however_well_its_loop_keeps_up() {
    let run = start(None, true, BASE_2_CEILING_4).await;
    let mut at = SYNTHETIC_START_MS;
    for _ in 0..10 {
        good_reports(&run.worker.slot_limit, at);
        at += 1_100;
    }
    assert_eq!(run.limit(), 2);
    wait_until("a capacity report", || {
        !run.fixture.reported_limits().is_empty()
    })
    .await;
    assert!(run
        .fixture
        .reported_limits()
        .iter()
        .all(|limit| *limit == 2));
    run.finish().await;
}

#[tokio::test]
async fn a_binding_without_a_lag_reporter_registers_the_base() {
    let run = start(
        None,
        false,
        &[
            ("AGNT5_MAX_CONCURRENCY", "4"),
            ("AGNT5_CONCURRENCY_CEILING", "8"),
        ],
    )
    .await;
    assert_eq!(run.fixture.registered_max_slots(), Some((4, 4)));
    run.finish().await;
}

#[tokio::test]
async fn an_explicit_max_concurrency_equal_to_the_environment_registers_the_base() {
    let run = start(
        Some(4),
        true,
        &[
            ("AGNT5_MAX_CONCURRENCY", "4"),
            ("AGNT5_CONCURRENCY_CEILING", "8"),
        ],
    )
    .await;
    assert_eq!(run.fixture.registered_max_slots(), Some((4, 4)));
    run.finish().await;
}

#[tokio::test]
async fn the_supervisor_ramps_to_the_base_while_the_limit_has_not_grown() {
    let run = start(None, true, BASE_2_CEILING_4).await;
    run.fixture.jobs.store(4, Ordering::SeqCst);
    handlers_entered(&run.fixture, 2).await;
    assert!(!another_handler_starts(&run.fixture, Duration::from_millis(300)).await);
    run.finish().await;
}

#[tokio::test]
async fn a_rising_limit_opens_slots_while_every_slot_is_busy() {
    // Both slots are busy, so none will start a job to trigger the usual
    // ramp: the supervisor must open slots when the limit rises.
    let (run, _) = four_busy_slots().await;
    assert_eq!(run.limit(), 4);
    assert_eq!(run.fixture.jobs.load(Ordering::SeqCst), 0);
    run.finish().await;
}

#[tokio::test]
async fn a_rising_limit_opens_only_as_many_slots_as_the_new_limit() {
    let run = start(None, true, BASE_2_CEILING_4).await;
    run.fixture.jobs.store(4, Ordering::SeqCst);
    handlers_entered(&run.fixture, 2).await;
    step_reports(&run.worker.slot_limit, SYNTHETIC_START_MS);
    assert_eq!(run.limit(), 3);
    handlers_entered(&run.fixture, 1).await;
    assert!(
        !another_handler_starts(&run.fixture, Duration::from_millis(300)).await,
        "the rise opened slots up to the ceiling, not the new limit"
    );
    run.finish().await;
}

#[tokio::test]
async fn slots_waiting_on_a_slow_runtime_do_not_count_toward_growth() {
    // Both handlers have returned and their slots wait on CompleteJob. The
    // event loop is idle, so good reports say nothing about more runs.
    let run = start(None, true, BASE_2_CEILING_4).await;
    run.fixture.hold_completions.store(true, Ordering::SeqCst);
    run.fixture.jobs.store(2, Ordering::SeqCst);
    handlers_entered(&run.fixture, 2).await;
    run.fixture.handler_release.add_permits(2);
    wait_until("both slots terminalizing", || {
        run.worker.slot_phases.snapshot().terminalizing == 2
    })
    .await;
    let mut at = SYNTHETIC_START_MS;
    for _ in 0..5 {
        step_reports(&run.worker.slot_limit, at);
        at += 1_100;
    }
    assert_eq!(run.limit(), 2);
    run.finish().await;
}

#[tokio::test]
async fn slots_above_the_base_stop_refilling_once_a_report_is_over_the_lag_limit() {
    let (run, at) = four_busy_slots().await;
    // One sample over the limit; the average is still well under it.
    run.worker
        .slot_limit
        .report_at(Duration::from_millis(60), at);
    assert_eq!(run.limit(), 4);
    run.fixture.handler_release.add_permits(4);
    wait_until("two slots parked", || run.parked() == 2).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(run.parked(), 2, "slots above the base refilled");
    assert_eq!(run.limit(), 4);
    run.finish().await;
}

#[tokio::test]
async fn a_job_starting_ramps_slots_up_to_the_live_limit() {
    // Base 8, step 2. Seven jobs leave one of eight slots parked, so when the
    // limit rises to 9 not every slot is busy and the rise opens nothing.
    // Jobs that arrive next ramp through the usual path, which must use the
    // live limit and not the base.
    let run = start(
        None,
        true,
        &[
            ("AGNT5_MAX_CONCURRENCY", "8"),
            ("AGNT5_CONCURRENCY_CEILING", "12"),
        ],
    )
    .await;
    run.fixture.jobs.store(7, Ordering::SeqCst);
    handlers_entered(&run.fixture, 7).await;
    wait_until("the eighth slot parked", || run.parked() == 1).await;
    step_reports(&run.worker.slot_limit, SYNTHETIC_START_MS);
    assert_eq!(run.limit(), 9);
    run.fixture.jobs.store(3, Ordering::SeqCst);
    handlers_entered(&run.fixture, 2).await;
    assert!(!another_handler_starts(&run.fixture, Duration::from_millis(300)).await);
    run.finish().await;
}

#[tokio::test]
async fn empty_short_polls_do_not_retire_slots_the_limit_still_allows() {
    // Above the base, polls come back every second. Slots the limit allows
    // stay until the limit itself comes down; counting those quick empty
    // polls would retire them within two seconds.
    let (run, _) = four_busy_slots().await;
    run.fixture.handler_release.add_permits(4);
    wait_until("four slots parked", || run.parked() == 4).await;
    tokio::time::sleep(Duration::from_millis(2_500)).await;
    assert_eq!(run.limit(), 4);
    assert_eq!(run.parked(), 4);
    run.finish().await;
}

#[tokio::test]
async fn after_a_drop_busy_slots_above_the_base_retire_as_their_jobs_end() {
    let (run, at) = four_busy_slots().await;
    lag_until_dropped(&run.worker.slot_limit, at);
    assert_eq!(run.limit(), 2);
    let polls_before = run.fixture.polls.load(Ordering::SeqCst);
    run.fixture.handler_release.add_permits(4);
    wait_until("two slots parked", || run.parked() == 2).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        run.parked(),
        2,
        "the slots settle at the base, neither above nor below it"
    );
    assert_eq!(
        run.fixture.polls.load(Ordering::SeqCst) - polls_before,
        2,
        "slots above the limit retire without asking for more work"
    );
    run.finish().await;
}

#[tokio::test]
async fn parked_slots_above_a_dropped_limit_leave_when_their_short_polls_return() {
    let (run, at) = four_busy_slots().await;
    run.fixture.handler_release.add_permits(4);
    wait_until("four slots parked", || run.parked() == 4).await;
    // Four slots on a base of two: the two above the base poll briefly, the
    // base slots wait the full 30 seconds.
    wait_until("two short polls", || run.parked_short() == 2).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!((run.parked(), run.parked_short()), (4, 2));

    lag_until_dropped(&run.worker.slot_limit, at);
    wait_up_to(
        Duration::from_millis(2_500),
        "the surplus slots to leave",
        || run.parked() == 2,
    )
    .await;
    assert_eq!(
        run.fixture.cancelled.load(Ordering::SeqCst),
        0,
        "no poll was abandoned, so no claimed job can be stranded"
    );
    // The slots that stay are the base's, on long polls.
    assert_eq!(run.parked_short(), 0);
    run.fixture.jobs.store(4, Ordering::SeqCst);
    handlers_entered(&run.fixture, 2).await;
    assert!(
        !another_handler_starts(&run.fixture, Duration::from_millis(300)).await,
        "a slot above the dropped limit claimed work"
    );
    assert_eq!(run.fixture.jobs.load(Ordering::SeqCst), 2);
    run.finish().await;
}

#[tokio::test]
async fn a_grown_worker_whose_binding_goes_quiet_drops_to_its_base() {
    // Real clock: the stale check runs on the worker's own timer.
    let run = start(
        None,
        true,
        &[
            ("AGNT5_MAX_CONCURRENCY", "2"),
            ("AGNT5_CONCURRENCY_CEILING", "3"),
        ],
    )
    .await;
    run.fixture.jobs.store(3, Ordering::SeqCst);
    handlers_entered(&run.fixture, 2).await;
    let reporter = run.worker.runtime_lag_reporter();
    for _ in 0..4 {
        reporter.report(Duration::from_millis(2));
    }
    assert_eq!(run.limit(), 3);
    handlers_entered(&run.fixture, 1).await;
    // Two seconds without a report, then the next check, drops it.
    wait_up_to(
        Duration::from_secs(4),
        "the stale check to drop the limit",
        || run.limit() == 2,
    )
    .await;
    run.finish().await;
}

/// Runs only as the child of the test below, with AGNT5_MAX_CONCURRENCY=16
/// set in its environment.
#[tokio::test]
async fn config_child_reads_max_concurrency_at_run_time() {
    if std::env::var_os("AGNT5_TEST_CONFIG_CHILD").is_none() {
        return;
    }
    let config = WorkerConfig::new("growth-test".into(), "v1".into(), "function".into());
    assert_eq!(config.max_concurrency, None);
    assert_eq!(config.resolved_max_concurrency(), 16);

    let fixture = RuntimeFixture::new();
    let (endpoint, server) = serve(fixture.clone()).await;
    let worker = fixture_worker(endpoint, None);
    // A push worker declares the budget in RegisterService.
    let registration =
        worker.service_registration(HashMap::new(), 0, String::new(), vec![], vec![]);
    assert_eq!(registration.max_concurrency, 16);
    // A pull worker connecting for real registers it as its base.
    let (shutdown, shutdown_rx) = tokio::sync::broadcast::channel(1);
    let handler = fixture_handler(&fixture, &worker);
    let connection = tokio::spawn(async move {
        let _ = worker
            .try_connect_and_run(handler, shutdown_rx, false, None)
            .await;
    });
    wait_until("the pull registration", || {
        fixture.registered_max_slots().is_some()
    })
    .await;
    assert_eq!(fixture.registered_max_slots(), Some((16, 16)));
    let _ = shutdown.send(());
    let _ = tokio::time::timeout(Duration::from_secs(5), connection).await;
    server.abort();
}

#[test]
fn the_concurrency_budget_comes_from_the_environment_at_run_time() {
    // Copying AGNT5_MAX_CONCURRENCY into the config field made every worker
    // in an environment that sets it look like it chose its cap in code, and
    // reading only the field would make every deployment register 100. A
    // child process sets the variable without touching this process.
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "worker::slot_growth_tests::config_child_reads_max_concurrency_at_run_time",
        ])
        .env("AGNT5_TEST_CONFIG_CHILD", "1")
        .env("AGNT5_MAX_CONCURRENCY", "16")
        .env_remove("AGNT5_CONCURRENCY_CEILING")
        .env_remove("AGNT5_MAX_SLOTS")
        .env_remove("AGNT5_WORKER_MODE")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "child failed or ran no test:\n{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}
