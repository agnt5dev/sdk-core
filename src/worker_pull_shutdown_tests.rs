//! Drive real pull slots and connection teardown through a local unary Engine
//! transport. Handler and completion barriers make shutdown races deterministic.
//! The same fixture checks the step-write keys a pulled dispatch carries.
use super::*;
use crate::pb::*;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::Semaphore;
use tonic::codegen::{Body, BoxFuture, Service, StdError};

struct RuntimeFixture {
    failed_peer: std::sync::OnceLock<std::net::SocketAddr>,
    polls: AtomicUsize,
    register_entered: Semaphore,
    register_release: Semaphore,
    poll_entered: Semaphore,
    handler_entered: Semaphore,
    handler_release: Semaphore,
    completion_entered: Semaphore,
    completion_release: Semaphore,
    completions: std::sync::Mutex<Vec<CompleteJobRequest>>,
    /// Revoked runs the polls after the first return in turn, early and with
    /// no job. Once they run out, polls park until the test ends.
    revoked_on_later_polls: std::sync::Mutex<VecDeque<Vec<RevokedRun>>>,
    /// Revoked runs the first poll returns beside its job.
    revoked_with_job: std::sync::Mutex<Vec<RevokedRun>>,
    /// The protocol capabilities the runtime offers when the worker registers.
    runtime_capabilities: std::sync::Mutex<Vec<String>>,
    /// Metadata the first job carries beside the project and deployment.
    job_metadata: std::sync::Mutex<HashMap<String, String>>,
    /// The first job's run and the signed lease it comes with. Leases are kept
    /// for the whole process, so a test that sends one has a run of its own.
    signed_run: std::sync::Mutex<(String, String)>,
    /// The session the runtime holds as current, once another slot has
    /// re-registered. CompleteJob under any other is refused, as the runtime
    /// refuses it with "worker session is not active".
    current_session: std::sync::Mutex<Option<String>>,
    acknowledged: AtomicUsize,
    /// The metadata of each dispatch the handler got.
    dispatched: std::sync::Mutex<Vec<HashMap<String, String>>>,
}

impl RuntimeFixture {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            failed_peer: std::sync::OnceLock::new(),
            polls: AtomicUsize::new(0),
            register_entered: Semaphore::new(0),
            register_release: Semaphore::new(1),
            poll_entered: Semaphore::new(0),
            handler_entered: Semaphore::new(0),
            handler_release: Semaphore::new(0),
            completion_entered: Semaphore::new(0),
            completion_release: Semaphore::new(0),
            completions: std::sync::Mutex::new(Vec::new()),
            revoked_on_later_polls: std::sync::Mutex::new(VecDeque::new()),
            revoked_with_job: std::sync::Mutex::new(Vec::new()),
            runtime_capabilities: std::sync::Mutex::new(Vec::new()),
            job_metadata: std::sync::Mutex::new(HashMap::new()),
            signed_run: std::sync::Mutex::new(("shutdown-test-run".into(), String::new())),
            dispatched: std::sync::Mutex::new(Vec::new()),
            current_session: std::sync::Mutex::new(None),
            acknowledged: AtomicUsize::new(0),
        })
    }

    async fn register(&self, _: RegisterWorkerSessionRequest) -> RegisterWorkerSessionResponse {
        self.register_entered.add_permits(1);
        self.register_release.acquire().await.unwrap().forget();
        RegisterWorkerSessionResponse {
            worker_session_id: "shutdown-test-session".into(),
            expires_at_ms: current_time_ms() + 300_000,
            supported_protocol_capabilities: self.runtime_capabilities.lock().unwrap().clone(),
            ..Default::default()
        }
    }

    async fn poll(&self, request: PollJobRequest) -> PollJobResponse {
        assert_eq!(request.worker_session_id, "shutdown-test-session");
        self.poll_entered.add_permits(1);
        let poll = self.polls.fetch_add(1, Ordering::SeqCst);
        if poll > 0 {
            if let Some(revoked_runs) = self.revoked_on_later_polls.lock().unwrap().pop_front() {
                return PollJobResponse {
                    revoked_runs,
                    ..Default::default()
                };
            }
        }
        if poll == 0 {
            let mut metadata = HashMap::from([
                ("project_id".into(), "shutdown-project".into()),
                ("deployment_id".into(), "shutdown-deployment".into()),
            ]);
            metadata.extend(self.job_metadata.lock().unwrap().clone());
            let (run_id, run_lease) = self.signed_run.lock().unwrap().clone();
            PollJobResponse {
                job: Some(JobAssignment {
                    job_id: run_id.clone(),
                    run_id,
                    run_lease,
                    component_name: "drain".into(),
                    component_type: ComponentType::Function as i32,
                    lease_id: "shutdown-test-lease".into(),
                    lease_expires_at_ms: current_time_ms() + 300_000,
                    attempt: 3,
                    input_data: b"{}".to_vec(),
                    metadata,
                    ..Default::default()
                }),
                revoked_runs: std::mem::take(&mut *self.revoked_with_job.lock().unwrap()),
                ..Default::default()
            }
        } else {
            std::future::pending().await
        }
    }

    async fn capacity(&self, _: ReportWorkerCapacityRequest) -> ReportWorkerCapacityResponse {
        ReportWorkerCapacityResponse::default()
    }

    async fn renew(&self, _: RenewJobLeaseRequest) -> RenewJobLeaseResponse {
        RenewJobLeaseResponse {
            renewed: true,
            lease_expires_at_ms: current_time_ms() + 300_000,
            ..Default::default()
        }
    }

    async fn complete(
        &self,
        request: CompleteJobRequest,
    ) -> std::result::Result<CompleteJobResponse, tonic::Status> {
        let session = request.worker_session_id.clone();
        self.completions.lock().unwrap().push(request);
        self.completion_entered.add_permits(1);
        self.completion_release.acquire().await.unwrap().forget();
        if let Some(current) = self.current_session.lock().unwrap().as_ref() {
            if *current != session {
                return Err(tonic::Status::permission_denied(
                    "worker session is not active",
                ));
            }
        }
        self.acknowledged.fetch_add(1, Ordering::SeqCst);
        Ok(CompleteJobResponse {
            acknowledged: true,
            ..Default::default()
        })
    }

    async fn handle(&self, message: RuntimeMessage) -> Result<Option<ServiceMessage>> {
        let Some(runtime_message::MessageData::DispatchComponent(request)) = message.message_data
        else {
            panic!("expected dispatched pull job");
        };
        assert_eq!(request.invocation_id, self.signed_run.lock().unwrap().0);
        assert_eq!(request.metadata["dispatch_mode"], "pull");
        self.dispatched
            .lock()
            .unwrap()
            .push(request.metadata.clone());
        self.handler_entered.add_permits(1);
        self.handler_release.acquire().await.unwrap().forget();
        Ok(Some(ServiceMessage {
            message_type: Some(service_message::MessageType::FunctionResponse(
                DispatchComponentResponse {
                    invocation_id: request.invocation_id,
                    success: true,
                    event_type: "run.completed".into(),
                    result: Some(dispatch_component_response::Result::OutputData(
                        b"drained".to_vec(),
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
        if let Some(failed) = self.0.failed_peer.get() {
            let peer = request
                .extensions()
                .get::<tonic::transport::server::TcpConnectInfo>()
                .unwrap()
                .remote_addr()
                .unwrap();
            if peer == *failed {
                return Box::pin(async {
                    Ok(tonic::Status::deadline_exceeded("stalled upstream").into_http())
                });
            }
        }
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
                struct Method(Arc<RuntimeFixture>);
                impl tonic::server::UnaryService<CompleteJobRequest> for Method {
                    type Response = CompleteJobResponse;
                    type Future = BoxFuture<tonic::Response<Self::Response>, tonic::Status>;
                    fn call(
                        &mut self,
                        request: tonic::Request<CompleteJobRequest>,
                    ) -> Self::Future {
                        let fixture = self.0.clone();
                        Box::pin(async move {
                            fixture
                                .complete(request.into_inner())
                                .await
                                .map(tonic::Response::new)
                        })
                    }
                }
                let method = Method(self.0.clone());
                Box::pin(async move {
                    let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::default());
                    Ok(grpc.unary(method, request).await)
                })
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

async fn fixture_worker() -> (Arc<RuntimeFixture>, Worker, tokio::task::JoinHandle<()>) {
    fixture_with_connection_fault(false).await
}

async fn fixture_with_connection_fault(
    fail_first: bool,
) -> (Arc<RuntimeFixture>, Worker, tokio::task::JoinHandle<()>) {
    let fixture = RuntimeFixture::new();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let connections = fixture.clone();
    let incoming = async_stream::stream! {
        if fail_first {
            let (socket, peer) = listener.accept().await.unwrap();
            connections.failed_peer.set(peer).unwrap();
            yield Ok(socket);
        }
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
    let mut config = WorkerConfig::new("shutdown-test".into(), "v1".into(), "function".into());
    config.coordinator_endpoint = endpoint.clone();
    config.ee_endpoint = endpoint.clone();
    config.engine_endpoint = Some(endpoint);
    config.max_concurrency = Some(1);
    let worker = Worker::new(
        config,
        vec![],
        HashMap::from([
            ("project_id".into(), "shutdown-project".into()),
            ("deployment_id".into(), "shutdown-deployment".into()),
        ]),
    );
    (fixture, worker, server)
}

// Keep the original socket open but refuse every RPC on it. A clone made
// before polling recovers must still finish the job on the fresh connection.
#[tokio::test]
async fn a_recovered_poll_moves_capacity_leases_and_completions_to_the_new_connection() {
    let (fixture, worker, server) = fixture_with_connection_fault(true).await;
    let mut poller = WorkerCoordinatorClient::connect(worker.config.coordinator_endpoint.clone())
        .await
        .unwrap();
    let mut other = poller.clone();
    let request = PollJobRequest {
        worker_session_id: "shutdown-test-session".into(),
        ..Default::default()
    };
    let error = poller.poll_job(request.clone()).await.unwrap_err();
    assert!(error.to_string().contains("stalled upstream"));
    let job = poller.poll_job(request.clone()).await.unwrap().job.unwrap();
    other
        .report_worker_capacity(ReportWorkerCapacityRequest {
            worker_session_id: request.worker_session_id.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    let renewal = other
        .renew_job_lease(RenewJobLeaseRequest {
            worker_session_id: request.worker_session_id.clone(),
            lease_id: job.lease_id.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(renewal.renewed);
    fixture.completion_release.add_permits(1);
    let result = other
        .complete_job(CompleteJobRequest {
            worker_session_id: request.worker_session_id,
            job_id: job.job_id,
            lease_id: job.lease_id,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(result.acknowledged);
    assert_eq!(fixture.acknowledged.load(Ordering::SeqCst), 1);
    server.abort();
}

async fn graceful_pull_drain(outer_connection: bool) {
    let (fixture, worker, server) = fixture_worker().await;
    let handler_fixture = fixture.clone();
    let handler = move |message, _| {
        let fixture = handler_fixture.clone();
        async move { fixture.handle(message).await }
    };
    let (shutdown, shutdown_rx) = tokio::sync::broadcast::channel(1);
    let (poll_shutdown, poll_shutdown_rx) = tokio::sync::watch::channel(false);
    let mut task = if outer_connection {
        tokio::spawn(async move {
            worker
                .try_connect_and_run(handler, shutdown_rx, false, None)
                .await
                .unwrap();
        })
    } else {
        worker.spawn_parked_poll_task(
            flume::unbounded().0,
            handler,
            poll_shutdown_rx,
            1,
            Arc::new(AtomicUsize::new(0)),
            vec![],
            vec![],
        )
    };
    tokio::time::timeout(Duration::from_secs(2), fixture.handler_entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    if outer_connection {
        shutdown.send(()).unwrap();
    } else {
        poll_shutdown.send(true).unwrap();
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(30), &mut task)
            .await
            .is_err(),
        "graceful shutdown dropped an accepted pull handler before CompleteJob"
    );
    fixture.handler_release.add_permits(1);
    tokio::time::timeout(Duration::from_secs(2), fixture.completion_entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    assert!(
        tokio::time::timeout(Duration::from_millis(30), &mut task)
            .await
            .is_err(),
        "graceful shutdown returned before the fenced completion acknowledgement"
    );
    fixture.completion_release.add_permits(1);
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
    let completions = fixture.completions.lock().unwrap();
    assert_eq!(completions.len(), 1);
    assert_eq!(completions[0].worker_session_id, "shutdown-test-session");
    assert_eq!(completions[0].lease_id, "shutdown-test-lease");
    assert_eq!(completions[0].attempt, Some(3));
    assert_eq!(completions[0].output_data, b"drained");
    assert_eq!(
        fixture.polls.load(Ordering::SeqCst),
        1,
        "shutdown must stop new polls"
    );
    server.abort();
}

#[tokio::test]
async fn parked_pull_supervisor_drains_accepted_handler_and_completion_on_shutdown() {
    graceful_pull_drain(false).await;
}

#[tokio::test]
async fn pull_connection_drains_accepted_handler_and_completion_on_shutdown() {
    graceful_pull_drain(true).await;
}

#[tokio::test]
async fn idle_pull_shutdown_does_not_wait_for_long_poll_deadline() {
    let (fixture, worker, server) = fixture_worker().await;
    fixture.polls.store(1, Ordering::SeqCst); // Keep the first real request parked.
    let (shutdown, rx) = tokio::sync::watch::channel(false);
    let handler = |_, _| async { panic!("idle poll must not dispatch work") };
    let task = worker.spawn_parked_poll_task(
        flume::unbounded().0,
        handler,
        rx,
        1,
        Arc::new(AtomicUsize::new(0)),
        vec![],
        vec![],
    );
    tokio::time::timeout(Duration::from_secs(2), fixture.poll_entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    shutdown.send(true).unwrap();
    tokio::time::timeout(Duration::from_millis(200), task)
        .await
        .expect("idle shutdown must cancel the outstanding 30-second poll")
        .unwrap();
    assert_eq!(fixture.polls.load(Ordering::SeqCst), 2);
    assert!(fixture.completions.lock().unwrap().is_empty());
    server.abort();
}

#[tokio::test]
async fn locally_ready_poll_reply_wins_a_simultaneous_shutdown() {
    let (stop, mut rx) = tokio::sync::watch::channel(false);
    stop.send(true).unwrap();
    let response =
        wait_for_poll_or_shutdown(std::future::ready("accepted assignment"), &mut rx).await;
    assert_eq!(response, Some("accepted assignment"));
}

#[tokio::test]
async fn pull_drain_deadline_cancels_language_work_without_completing_its_lease() {
    let (fixture, worker, server) = fixture_worker().await;
    let cancellations = Arc::new(AtomicUsize::new(0));
    let observed = cancellations.clone();
    worker.set_cancel_hook(move |run_id| {
        assert_eq!(run_id, "shutdown-test-run");
        observed.fetch_add(1, Ordering::SeqCst);
    });
    let handler_fixture = fixture.clone();
    let handler = move |message, _| {
        let fixture = handler_fixture.clone();
        async move { fixture.handle(message).await }
    };
    let (shutdown, rx) = tokio::sync::watch::channel(false);
    let task = worker.spawn_parked_poll_task(
        flume::unbounded().0,
        handler,
        rx,
        1,
        Arc::new(AtomicUsize::new(0)),
        vec![],
        vec![],
    );
    tokio::time::timeout(Duration::from_secs(2), fixture.handler_entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    tokio::time::pause();
    shutdown.send(true).unwrap();
    tokio::task::yield_now().await;
    tokio::time::advance(PULL_SHUTDOWN_DRAIN_TIMEOUT - Duration::from_secs(1)).await;
    assert!(!task.is_finished());
    assert_eq!(cancellations.load(Ordering::SeqCst), 0);
    tokio::time::advance(Duration::from_secs(1)).await;
    task.await.unwrap();
    assert_eq!(cancellations.load(Ordering::SeqCst), 1);
    assert!(fixture.completions.lock().unwrap().is_empty());
    assert!(execution_is_revoked(
        &worker.revoked_executions,
        "shutdown-test-run"
    ));
    assert_eq!(
        worker
            .pending_lease_ids
            .lock()
            .unwrap()
            .get("shutdown-test-run")
            .map(String::as_str),
        Some("shutdown-test-lease")
    );
    server.abort();
}

#[cfg(unix)]
#[tokio::test]
async fn sigterm_child_runs_the_real_worker_shutdown_path() {
    if std::env::var_os("AGNT5_TEST_PULL_SIGTERM_CHILD").is_none() {
        return;
    }
    use tokio::io::AsyncBufReadExt;
    let (fixture, worker, server) = fixture_worker().await;
    let handler_fixture = fixture.clone();
    let task = tokio::spawn(async move {
        worker
            .run(move |message, _| {
                let fixture = handler_fixture.clone();
                async move { fixture.handle(message).await }
            })
            .await
            .unwrap();
    });
    tokio::time::timeout(Duration::from_secs(5), fixture.handler_entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    println!("PULL_SIGTERM_READY");
    std::io::Write::flush(&mut std::io::stdout()).unwrap();
    let mut input = tokio::io::BufReader::new(tokio::io::stdin());
    let mut command = String::new();
    tokio::time::timeout(Duration::from_secs(5), input.read_line(&mut command))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(command.trim(), "finish");
    assert!(
        !task.is_finished(),
        "SIGTERM must keep accepted work alive while draining"
    );
    fixture.handler_release.add_permits(1);
    tokio::time::timeout(Duration::from_secs(2), fixture.completion_entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    fixture.completion_release.add_permits(1);
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fixture.completions.lock().unwrap().len(), 1);
    assert_eq!(fixture.polls.load(Ordering::SeqCst), 1);
    server.abort();
}

#[cfg(unix)]
#[tokio::test]
async fn unix_sigterm_drains_accepted_pull_work_in_a_child_process() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
    let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "worker::pull_shutdown_tests::sigterm_child_runs_the_real_worker_shutdown_path",
            "--nocapture",
        ])
        .env("AGNT5_TEST_PULL_SIGTERM_CHILD", "1")
        .env("AGNT5_WORKER_MODE", "pull")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut output = tokio::io::BufReader::new(child.stdout.take().unwrap()).lines();
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let line = output
                .next_line()
                .await
                .unwrap()
                .expect("child exited before signal listener was ready");
            if line == "PULL_SIGTERM_READY" {
                break;
            }
        }
    })
    .await
    .unwrap();
    let pid = child.id().unwrap().to_string();
    let status = tokio::process::Command::new("kill")
        .args(["-TERM", &pid])
        .status()
        .await
        .unwrap();
    assert!(status.success());
    child
        .stdin
        .as_mut()
        .unwrap()
        .write_all(b"finish\n")
        .await
        .unwrap();
    let status = tokio::time::timeout(Duration::from_secs(8), child.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(
        status.success(),
        "SIGTERM child must finish its fenced pull completion: {status}"
    );
}

#[tokio::test]
async fn shutdown_during_pull_registration_never_starts_a_poll() {
    let (fixture, worker, server) = fixture_worker().await;
    fixture.register_release.acquire().await.unwrap().forget();
    let (shutdown, rx) = tokio::sync::broadcast::channel(1);
    let task = tokio::spawn(async move {
        worker
            .try_connect_and_run(
                |_, _| async { panic!("shutdown registration must not dispatch") },
                rx,
                false,
                None,
            )
            .await
            .unwrap();
    });
    tokio::time::timeout(Duration::from_secs(2), fixture.register_entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    shutdown.send(()).unwrap();
    tokio::time::timeout(Duration::from_millis(200), task)
        .await
        .expect("registration must be cancelled promptly")
        .unwrap();
    fixture.register_release.add_permits(1);
    assert_eq!(fixture.polls.load(Ordering::SeqCst), 0);
    server.abort();
}

#[tokio::test]
async fn shutdown_queued_before_pull_spawn_never_starts_a_poll() {
    let (fixture, worker, server) = fixture_worker().await;
    let (shutdown, rx) = tokio::sync::broadcast::channel(1);
    shutdown.send(()).unwrap();
    let task = tokio::spawn(async move {
        worker
            .try_connect_and_run(
                |_, _| async { panic!("already stopped worker must not dispatch") },
                rx,
                false,
                None,
            )
            .await
            .unwrap();
    });
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fixture.polls.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.register_entered.available_permits(), 0);
    server.abort();
}

/// Runs the fixture's job on one of two slots and lets the other slot's
/// later polls carry `revoked`. Returns how often the cancel hook fired.
async fn revoke_on_poll(revoked: Vec<RevokedRun>) -> usize {
    revoke_on_polls(vec![revoked]).await
}

async fn revoke_on_polls(responses: Vec<Vec<RevokedRun>>) -> usize {
    let (fixture, worker, server) = fixture_worker().await;
    let expected_polls = 2 + responses.len();
    *fixture.revoked_on_later_polls.lock().unwrap() = responses.into();
    let cancellations = Arc::new(AtomicUsize::new(0));
    let observed = cancellations.clone();
    worker.set_cancel_hook(move |run_id| {
        assert_eq!(run_id, "shutdown-test-run");
        observed.fetch_add(1, Ordering::SeqCst);
    });
    let handler_fixture = fixture.clone();
    let handler = move |message, _| {
        let fixture = handler_fixture.clone();
        async move { fixture.handle(message).await }
    };
    let settings = worker.parked_slot_settings(2, |name| {
        (name == "AGNT5_MIN_SLOTS").then(|| "2".to_string())
    });
    let (shutdown, rx) = tokio::sync::watch::channel(false);
    let task = worker.spawn_parked_poll_task_with(
        settings,
        flume::unbounded().0,
        handler,
        rx,
        Arc::new(AtomicUsize::new(0)),
        vec![],
        vec![],
    );
    tokio::time::timeout(Duration::from_secs(2), fixture.handler_entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    // The idle slot's poll returns the revocation at once; give the worker
    // time to act on it, well inside the fixture's 300 s lease.
    tokio::time::timeout(Duration::from_secs(2), async {
        while fixture.polls.load(Ordering::SeqCst) < expected_polls {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the idle slot did not poll again after the revocation");
    let fired = cancellations.load(Ordering::SeqCst);
    shutdown.send(true).unwrap();
    fixture.handler_release.add_permits(1);
    fixture.completion_release.add_permits(1);
    let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
    server.abort();
    fired
}

// A cancelled run's worker hears it on the next poll response, not at its
// next lease renewal: the fixture renews every lease, so only the poll can
// have stopped it.
#[tokio::test]
async fn a_revoked_lease_on_a_poll_response_stops_its_run() {
    let fired = revoke_on_poll(vec![RevokedRun {
        run_id: "shutdown-test-run".into(),
        lease_id: "shutdown-test-lease".into(),
    }])
    .await;
    assert_eq!(fired, 1);
}

// A revocation for an earlier attempt of the run, or for a run this worker
// doesn't hold, must not stop the attempt it is running now.
#[tokio::test]
async fn a_revocation_for_another_lease_or_run_is_ignored() {
    let fired = revoke_on_poll(vec![
        RevokedRun {
            run_id: "shutdown-test-run".into(),
            lease_id: "an-earlier-lease".into(),
        },
        RevokedRun {
            run_id: "another-run".into(),
            lease_id: "shutdown-test-lease".into(),
        },
    ])
    .await;
    assert_eq!(fired, 0);
}

fn the_fixture_lease() -> RevokedRun {
    RevokedRun {
        run_id: "shutdown-test-run".into(),
        lease_id: "shutdown-test-lease".into(),
    }
}

// Every edge may hold the revocation, so a worker can see it on more than
// one poll. The run's cancel hook still fires once.
#[tokio::test]
async fn the_same_revocation_twice_stops_the_run_once() {
    let fired = revoke_on_polls(vec![vec![the_fixture_lease()], vec![the_fixture_lease()]]).await;
    assert_eq!(fired, 1);
}

// A run cancelled as its grant committed arrives with its own revocation.
// The worker doesn't start it, and the slot polls again.
#[tokio::test]
async fn an_assignment_revoked_in_its_own_response_is_not_started() {
    let (fixture, worker, server) = fixture_worker().await;
    *fixture.revoked_with_job.lock().unwrap() = vec![the_fixture_lease()];
    let handler_fixture = fixture.clone();
    let handler = move |message, _| {
        let fixture = handler_fixture.clone();
        async move { fixture.handle(message).await }
    };
    let (shutdown, rx) = tokio::sync::watch::channel(false);
    let task = worker.spawn_parked_poll_task(
        flume::unbounded().0,
        handler,
        rx,
        1,
        Arc::new(AtomicUsize::new(0)),
        vec![],
        vec![],
    );
    tokio::time::timeout(Duration::from_secs(2), async {
        while fixture.polls.load(Ordering::SeqCst) < 2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the slot did not poll again after skipping the revoked assignment");
    assert!(fixture.handler_entered.try_acquire().is_err());
    assert!(fixture.completions.lock().unwrap().is_empty());
    shutdown.send(true).unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
    server.abort();
}

#[test]
fn only_a_poll_that_waited_counts_as_empty() {
    assert!(poll_returned_early(Duration::from_millis(40), 30_000));
    assert!(!poll_returned_early(Duration::from_secs(30), 30_000));
    assert!(!poll_returned_early(Duration::from_secs(16), 30_000));
}

#[test]
fn a_revocation_matches_an_assignment_only_on_its_own_lease() {
    let job = JobAssignment {
        run_id: "run".into(),
        lease_id: "lease".into(),
        ..Default::default()
    };
    let revoked = |run: &str, lease: &str| RevokedRun {
        run_id: run.into(),
        lease_id: lease.into(),
    };
    assert!(assignment_is_revoked(&job, &[revoked("run", "lease")]));
    assert!(!assignment_is_revoked(
        &job,
        &[revoked("run", "older-lease")]
    ));
    assert!(!assignment_is_revoked(
        &job,
        &[revoked("other-run", "lease")]
    ));
    assert!(!assignment_is_revoked(&job, &[]));
}

/// Pull one job through a real parked poll slot from a runtime that offers
/// `runtime_capabilities`, and return the metadata its dispatch carried.
async fn pulled_dispatch_metadata(
    runtime_capabilities: &[&str],
    job_metadata: &[(&str, &str)],
) -> HashMap<String, String> {
    let (fixture, worker, server) = fixture_worker().await;
    *fixture.runtime_capabilities.lock().unwrap() = runtime_capabilities
        .iter()
        .map(|capability| capability.to_string())
        .collect();
    fixture.job_metadata.lock().unwrap().extend(
        job_metadata
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string())),
    );
    let handler_fixture = fixture.clone();
    let handler = move |message, _| {
        let fixture = handler_fixture.clone();
        async move { fixture.handle(message).await }
    };
    let (shutdown, rx) = tokio::sync::watch::channel(false);
    // The worker offers both; what the session negotiates is up to the
    // runtime.
    let task = worker.spawn_parked_poll_task(
        flume::unbounded().0,
        handler,
        rx,
        1,
        Arc::new(AtomicUsize::new(0)),
        vec![
            crate::client::DURABLE_ACTIVATION_V1_CAPABILITY.to_string(),
            crate::client::ACTIVATION_WRITES_V1_CAPABILITY.to_string(),
        ],
        vec![],
    );
    tokio::time::timeout(Duration::from_secs(2), fixture.handler_entered.acquire())
        .await
        .expect("the job was dispatched")
        .unwrap()
        .forget();
    let metadata = fixture.dispatched.lock().unwrap()[0].clone();
    fixture.handler_release.add_permits(1);
    fixture.completion_release.add_permits(1);
    shutdown.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
    server.abort();
    metadata
}

#[tokio::test]
async fn a_run_has_its_signed_lease_while_it_runs_and_its_dispatch_never_does() {
    let (fixture, worker, server) = fixture_worker().await;
    *fixture.signed_run.lock().unwrap() = ("signed-lease-run".into(), "signed-proof".into());
    let handler_fixture = fixture.clone();
    let seen = Arc::new(std::sync::Mutex::new(None));
    let handler_seen = seen.clone();
    let handler = move |message: RuntimeMessage, _| {
        let fixture = handler_fixture.clone();
        *handler_seen.lock().unwrap() = Some((
            crate::credential_broker::run_lease("signed-lease-run"),
            format!("{message:?}"),
        ));
        async move { fixture.handle(message).await }
    };
    let (shutdown, rx) = tokio::sync::watch::channel(false);
    let task = worker.spawn_parked_poll_task(
        flume::unbounded().0,
        handler,
        rx,
        1,
        Arc::new(AtomicUsize::new(0)),
        vec![],
        vec![],
    );
    fixture.handler_release.add_permits(1);
    fixture.completion_release.add_permits(1);
    tokio::time::timeout(Duration::from_secs(2), fixture.completion_entered.acquire())
        .await
        .expect("the run completed")
        .unwrap()
        .forget();
    shutdown.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
    server.abort();

    let (lease, dispatch) = seen.lock().unwrap().take().expect("the handler ran");
    assert_eq!(lease.as_deref(), Some("signed-proof"));
    assert!(!dispatch.contains("signed-proof"), "{dispatch}");
    let completions = format!("{:?}", fixture.completions.lock().unwrap());
    assert!(!completions.contains("signed-proof"), "{completions}");
    assert_eq!(
        crate::credential_broker::run_lease("signed-lease-run"),
        None,
        "the lease outlived its run"
    );
}

fn step_write_keys(metadata: &HashMap<String, String>) -> (Option<&str>, Option<&str>) {
    (
        metadata.get("activation_writes_v1").map(String::as_str),
        metadata.get("activations_recorded").map(String::as_str),
    )
}

#[tokio::test]
async fn a_pulled_fresh_run_gets_step_writes_when_the_session_negotiated_them() {
    let metadata = pulled_dispatch_metadata(
        &[
            crate::client::DURABLE_ACTIVATION_V1_CAPABILITY,
            crate::client::ACTIVATION_WRITES_V1_CAPABILITY,
        ],
        &[("activations_recorded", "none")],
    )
    .await;
    assert_eq!(
        metadata.get("durable_activation_v1").map(String::as_str),
        Some("true")
    );
    assert_eq!(step_write_keys(&metadata), (Some("true"), Some("none")));
}

#[tokio::test]
async fn a_pulled_run_without_negotiated_durable_activation_gets_no_step_writes() {
    // The runtime offers step writes but not durable activation, and the
    // run's own metadata claims both: the dispatch must not write steps.
    let metadata = pulled_dispatch_metadata(
        &[crate::client::ACTIVATION_WRITES_V1_CAPABILITY],
        &[
            ("activations_recorded", "none"),
            ("durable_activation_v1", "true"),
            ("activation_writes_v1", "true"),
        ],
    )
    .await;
    assert_eq!(step_write_keys(&metadata), (None, Some("none")));
}

#[tokio::test]
async fn a_pulled_run_with_something_recorded_gets_no_step_writes() {
    // No mark on this assignment: keys a caller put in the run's metadata
    // are stripped, though the session negotiated everything.
    let metadata = pulled_dispatch_metadata(
        &[
            crate::client::DURABLE_ACTIVATION_V1_CAPABILITY,
            crate::client::ACTIVATION_WRITES_V1_CAPABILITY,
        ],
        &[("activation_writes_v1", "true")],
    )
    .await;
    assert_eq!(step_write_keys(&metadata), (None, None));
}

/// The runtime holds every CompleteJob without answering while a partition
/// has no leader. That can take longer than a few tries, but not longer than
/// the lease, so the result has to arrive once it answers again.
#[tokio::test]
async fn result_survives_a_leader_change_shorter_than_the_lease() {
    let (fixture, worker, server) = fixture_worker().await;
    let handler_fixture = fixture.clone();
    let handled = Arc::new(AtomicUsize::new(0));
    let runs = handled.clone();
    let handler = move |message, _| {
        let fixture = handler_fixture.clone();
        runs.fetch_add(1, Ordering::SeqCst);
        async move { fixture.handle(message).await }
    };
    let (_shutdown, rx) = tokio::sync::watch::channel(false);
    let task = worker.spawn_parked_poll_task(
        flume::unbounded().0,
        handler,
        rx,
        1,
        Arc::new(AtomicUsize::new(0)),
        vec![],
        vec![],
    );
    fixture.handler_release.add_permits(1);
    // Three tries of three seconds each are over by now.
    tokio::time::sleep(Duration::from_secs(10)).await;
    fixture.completion_release.add_permits(100);
    let deadline = Instant::now() + Duration::from_secs(6);
    while fixture.acknowledged.load(Ordering::SeqCst) == 0 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    task.abort();
    server.abort();
    let completions = fixture.completions.lock().unwrap();
    assert!(
        fixture.acknowledged.load(Ordering::SeqCst) > 0,
        "the worker dropped a finished run's result after {} tries, with its lease still valid",
        completions.len()
    );
    assert!(completions
        .iter()
        .all(|completion| *completion == completions[0]));
    assert_eq!(handled.load(Ordering::SeqCst), 1, "the run executed again");
}

/// A result the runtime won't take must not hold up a stopping worker.
#[tokio::test]
async fn pull_drain_deadline_ends_a_completion_the_runtime_never_answers() {
    let (fixture, worker, server) = fixture_worker().await;
    let handler_fixture = fixture.clone();
    let handler = move |message, _| {
        let fixture = handler_fixture.clone();
        async move { fixture.handle(message).await }
    };
    let (shutdown, rx) = tokio::sync::watch::channel(false);
    let task = worker.spawn_parked_poll_task(
        flume::unbounded().0,
        handler,
        rx,
        1,
        Arc::new(AtomicUsize::new(0)),
        vec![],
        vec![],
    );
    fixture.handler_release.add_permits(1);
    tokio::time::timeout(Duration::from_secs(5), fixture.completion_entered.acquire())
        .await
        .expect("no CompleteJob was sent")
        .unwrap()
        .forget();
    tokio::time::pause();
    let stopping = tokio::time::Instant::now();
    shutdown.send(true).unwrap();
    task.await.unwrap();
    assert!(stopping.elapsed() <= PULL_SHUTDOWN_DRAIN_TIMEOUT + Duration::from_secs(1));
    server.abort();
}

/// A session another slot replaces; this slot never can.
struct SharedSession(TokioMutex<String>);

#[async_trait::async_trait]
impl WorkerSessionSource for SharedSession {
    async fn current(&self) -> String {
        self.0.lock().await.clone()
    }

    async fn refresh(&self, observed: &str) -> bool {
        self.current().await != observed
    }
}

/// Another slot re-registers the worker while a completion is in flight. The
/// runtime then refuses the session the completion was built with.
#[tokio::test]
async fn result_survives_another_slot_refreshing_the_worker_session() {
    let (fixture, worker, server) = fixture_worker().await;
    let session = Arc::new(SharedSession(TokioMutex::new("session-1".to_string())));
    let mut client = WorkerCoordinatorClient::connect(worker.config.coordinator_endpoint.clone())
        .await
        .unwrap();
    let completing = {
        let session = session.clone();
        let (queue, locks) = (worker.journal_queue.clone(), RunFlushLocks::default());
        tokio::spawn(async move {
            complete_or_forward_parked_response(
                &mut client,
                ServiceMessage {
                    message_type: Some(service_message::MessageType::FunctionResponse(
                        DispatchComponentResponse {
                            success: true,
                            event_type: "run.completed".into(),
                            ..Default::default()
                        },
                    )),
                    ..Default::default()
                },
                "run",
                "lease",
                0,
                &HashMap::new(),
                "worker",
                session.as_ref(),
                "project",
                0,
                &flume::unbounded().0,
                &queue,
                &locks,
                &Default::default(),
            )
            .await
        })
    };
    fixture.completion_entered.acquire().await.unwrap().forget();
    // The first attempt is in flight under session-1 when the refresh lands.
    *fixture.current_session.lock().unwrap() = Some("session-2".into());
    *session.0.lock().await = "session-2".into();
    fixture.completion_release.add_permits(100);
    let started = Instant::now();
    let completed = completing.await.unwrap();
    let sent: Vec<_> = fixture
        .completions
        .lock()
        .unwrap()
        .iter()
        .map(|request| request.worker_session_id.clone())
        .collect();
    server.abort();
    assert!(
        completed,
        "the worker gave up {:?} after the refresh; it sent {sent:?}",
        started.elapsed()
    );
}
