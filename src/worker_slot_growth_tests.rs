//! Run real parked pull slots against a local Engine fixture and check what the
//! slot limit does to registration, capacity reports and the slots themselves.
//! Lag reports carry made-up timestamps far ahead of the worker's clock, so a
//! test moves the limit exactly and the stale check never fires on its own.
use super::*;
use crate::pb::*;
use crate::slot_limit::tests::{grow_fully, lag_until_dropped};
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
    /// Polls waiting for work right now.
    parked: Arc<AtomicUsize>,
    handler_entered: Semaphore,
    handler_release: Semaphore,
}

struct Parked(Arc<AtomicUsize>);

impl Drop for Parked {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl RuntimeFixture {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            registrations: std::sync::Mutex::new(Vec::new()),
            reports: std::sync::Mutex::new(Vec::new()),
            jobs: AtomicUsize::new(0),
            next_run: AtomicUsize::new(0),
            parked: Arc::new(AtomicUsize::new(0)),
            handler_entered: Semaphore::new(0),
            handler_release: Semaphore::new(0),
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

    async fn poll(&self, _: PollJobRequest) -> PollJobResponse {
        self.parked.fetch_add(1, Ordering::SeqCst);
        let parked = Parked(self.parked.clone());
        // Wait for work like the runtime's long poll. If the worker cancels
        // the request, tonic drops this future and the job stays here.
        while !self.take_job() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        drop(parked);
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
        // only on it.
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
    async fn finish(self) {
        self.fixture.handler_release.add_permits(1_000);
        self.stop.send(true).unwrap();
        let _ = tokio::time::timeout(Duration::from_secs(5), self.task).await;
        self.server.abort();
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
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let incoming = async_stream::stream! {
        loop { yield listener.accept().await.map(|(socket, _)| socket); }
    };
    let service = FixtureEngine(fixture.clone());
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(service)
            .serve_with_incoming(incoming)
            .await
            .unwrap();
    });
    let mut config = WorkerConfig::new("growth-test".into(), "v1".into(), "function".into());
    config.coordinator_endpoint = endpoint.clone();
    config.ee_endpoint = endpoint.clone();
    config.engine_endpoint = Some(endpoint);
    config.max_concurrency = explicit_max_concurrency;
    let worker = Worker::new(
        config,
        vec![],
        HashMap::from([
            ("project_id".into(), "growth-project".into()),
            ("deployment_id".into(), "growth-deployment".into()),
        ]),
    );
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
    let handler_fixture = fixture.clone();
    let handler_worker = worker.clone();
    let handler = move |message, _| {
        let fixture = handler_fixture.clone();
        let worker = handler_worker.clone();
        async move { fixture.handle(&worker, message).await }
    };
    let (stop, stop_rx) = tokio::sync::watch::channel(false);
    let task = worker.spawn_parked_poll_task_with(
        settings,
        flume::unbounded().0,
        handler,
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
    wait_until("the first poll", || {
        run.fixture.parked.load(Ordering::SeqCst) >= 1
    })
    .await;
    run
}

async fn wait_until(what: &str, mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(3);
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
    wait_until("a report at the base", || {
        run.fixture.reported_limits().contains(&4)
    })
    .await;

    let at = grow_fully(&run.worker.slot_limit, SYNTHETIC_START_MS);
    assert_eq!(run.worker.slot_limit.current(), 8);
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
    let first_grown = limits.iter().position(|limit| *limit == 8).unwrap();
    assert!(limits[..first_grown].iter().all(|limit| *limit == 4));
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
    let run = start(
        None,
        true,
        &[
            ("AGNT5_MAX_CONCURRENCY", "2"),
            ("AGNT5_CONCURRENCY_CEILING", "4"),
        ],
    )
    .await;
    run.fixture.jobs.store(4, Ordering::SeqCst);
    handlers_entered(&run.fixture, 2).await;
    assert!(!another_handler_starts(&run.fixture, Duration::from_millis(300)).await);
    run.finish().await;
}

#[tokio::test]
async fn the_supervisor_ramps_to_the_live_limit_and_retires_back_to_the_base() {
    let run = start(
        None,
        true,
        &[
            ("AGNT5_MAX_CONCURRENCY", "2"),
            ("AGNT5_CONCURRENCY_CEILING", "4"),
        ],
    )
    .await;
    let at = grow_fully(&run.worker.slot_limit, SYNTHETIC_START_MS);
    assert_eq!(run.worker.slot_limit.current(), 4);
    run.fixture.jobs.store(4, Ordering::SeqCst);
    handlers_entered(&run.fixture, 4).await;

    // The loop falls behind while every slot is busy. As each job finishes,
    // slots above the base retire instead of polling again, and the rest stay.
    lag_until_dropped(&run.worker.slot_limit, at);
    assert_eq!(run.worker.slot_limit.current(), 2);
    run.fixture.handler_release.add_permits(4);
    wait_until("two slots parked", || {
        run.fixture.parked.load(Ordering::SeqCst) == 2
    })
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        run.fixture.parked.load(Ordering::SeqCst),
        2,
        "the slots settle at the base, neither above nor below it"
    );
    run.finish().await;
}

#[tokio::test]
async fn parked_slots_above_a_dropped_limit_stop_claiming_work() {
    let run = start(
        None,
        true,
        &[
            ("AGNT5_MAX_CONCURRENCY", "2"),
            ("AGNT5_CONCURRENCY_CEILING", "4"),
        ],
    )
    .await;
    let at = grow_fully(&run.worker.slot_limit, SYNTHETIC_START_MS);
    run.fixture.jobs.store(4, Ordering::SeqCst);
    handlers_entered(&run.fixture, 4).await;
    run.fixture.handler_release.add_permits(4);
    wait_until("four slots parked", || {
        run.fixture.parked.load(Ordering::SeqCst) == 4
    })
    .await;

    // All four slots sit in 30-second polls when the loop falls behind. The
    // two above the base must leave them, not take the next jobs.
    lag_until_dropped(&run.worker.slot_limit, at);
    wait_until("the surplus polls to end", || {
        run.fixture.parked.load(Ordering::SeqCst) == 2
    })
    .await;
    run.fixture.jobs.store(4, Ordering::SeqCst);
    handlers_entered(&run.fixture, 2).await;
    assert!(
        !another_handler_starts(&run.fixture, Duration::from_millis(300)).await,
        "a slot above the dropped limit claimed work"
    );
    assert_eq!(run.fixture.jobs.load(Ordering::SeqCst), 2);
    run.finish().await;
}

/// Runs only as the child of the test below, with AGNT5_MAX_CONCURRENCY set.
#[test]
fn config_child_leaves_max_concurrency_unset() {
    if std::env::var_os("AGNT5_TEST_CONFIG_CHILD").is_none() {
        return;
    }
    let config = WorkerConfig::new("growth-test".into(), "v1".into(), "function".into());
    assert_eq!(config.max_concurrency, None);
    assert_eq!(config.resolved_max_concurrency(), 16);
}

#[test]
fn worker_config_does_not_copy_the_environment_into_max_concurrency() {
    // Copying AGNT5_MAX_CONCURRENCY into the field made every worker in an
    // environment that sets it look like it chose its cap in code, so none
    // could grow. A child process sets the variable without touching this
    // process's environment.
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "worker::slot_growth_tests::config_child_leaves_max_concurrency_unset",
        ])
        .env("AGNT5_TEST_CONFIG_CHILD", "1")
        .env("AGNT5_MAX_CONCURRENCY", "16")
        .stdout(std::process::Stdio::null())
        .status()
        .unwrap();
    assert!(status.success());
}
