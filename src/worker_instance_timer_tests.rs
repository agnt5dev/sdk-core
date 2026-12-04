//! Exercise instance-timer requests against a fake Engine service.
use super::*;
use crate::error::ErrorCode;
use crate::instance_timers::SetInstanceTimer;
use crate::pb::{InstanceTimer, SetInstanceTimerRequest};
use std::convert::Infallible;
use std::task::{Context, Poll};
use tonic::codegen::{BoxFuture, Service};

/// How the fake Engine answers every request.
#[derive(Clone)]
enum Answer {
    Timer(Box<InstanceTimer>),
    Refuse(tonic::Code),
}

#[derive(Clone)]
struct FakeEngine {
    answer: Answer,
    sets: Arc<std::sync::Mutex<Vec<SetInstanceTimerRequest>>>,
}

impl tonic::server::NamedService for FakeEngine {
    const NAME: &'static str = "api.v1.EngineService";
}

impl tonic::server::UnaryService<SetInstanceTimerRequest> for FakeEngine {
    type Response = InstanceTimer;
    type Future = BoxFuture<tonic::Response<InstanceTimer>, tonic::Status>;
    fn call(&mut self, request: tonic::Request<SetInstanceTimerRequest>) -> Self::Future {
        let engine = self.clone();
        Box::pin(async move {
            engine.sets.lock().unwrap().push(request.into_inner());
            match engine.answer {
                Answer::Timer(timer) => Ok(tonic::Response::new(*timer)),
                Answer::Refuse(code) => Err(tonic::Status::new(code, "refused by the fake")),
            }
        })
    }
}

impl Service<http::Request<tonic::body::Body>> for FakeEngine {
    type Response = http::Response<tonic::body::Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;
    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }
    fn call(&mut self, request: http::Request<tonic::body::Body>) -> Self::Future {
        let service = self.clone();
        Box::pin(async move {
            match request.uri().path() {
                "/api.v1.EngineService/SetInstanceTimer" => {
                    let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::<
                        InstanceTimer,
                        SetInstanceTimerRequest,
                    >::default());
                    Ok(grpc.unary(service, request).await)
                }
                _ => Ok(tonic::Status::unimplemented("test RPC").into_http()),
            }
        })
    }
}

async fn worker_against(engine: FakeEngine) -> (Worker, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let incoming = async_stream::stream! {
        loop { yield listener.accept().await.map(|(socket, _)| socket); }
    };
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(engine)
            .serve_with_incoming(incoming)
            .await
            .unwrap();
    });
    let worker = Worker::new(
        WorkerConfig {
            service_name: "instance-timers".into(),
            service_version: "test".into(),
            service_type: "standalone".into(),
            worker_id: "worker".into(),
            coordinator_endpoint: endpoint.clone(),
            ee_endpoint: "http://127.0.0.1:1".into(),
            engine_endpoint: Some(endpoint),
            max_retries: 0,
            max_concurrency: Some(4),
        },
        vec![],
        HashMap::from([("project_id".into(), "project".into())]),
    );
    (worker, server)
}

fn fake(answer: Answer) -> FakeEngine {
    FakeEngine {
        answer,
        sets: Arc::new(std::sync::Mutex::new(Vec::new())),
    }
}

fn pending_timer() -> InstanceTimer {
    InstanceTimer {
        timer_id: "timer-abc".into(),
        key: "check-ci".into(),
        state: "pending".into(),
        due_at_ns: 1_000,
        thread_id: "pr-42".into(),
        content: br#"{"message":"check CI"}"#.to_vec(),
        set_at_ns: 500,
        set_by_run_id: "run-1".into(),
        event_id: String::new(),
        taken_by_run_id: String::new(),
    }
}

fn dispatch_metadata() -> HashMap<String, String> {
    HashMap::from([
        ("lease_id".into(), "lease-7".into()),
        ("worker_session_id".into(), "session-1".into()),
        ("cid".into(), "correlation".into()),
    ])
}

fn set_request(key: Option<&str>) -> SetInstanceTimer {
    SetInstanceTimer {
        key: key.map(str::to_string),
        delay_ms: 60_000,
        content: br#"{"message":"check CI"}"#.to_vec(),
        step_key: "timer_set:timers:0".into(),
        thread_id: "pr-42".into(),
    }
}

#[tokio::test]
async fn set_sends_the_run_authority_and_decodes_the_answer() {
    let engine = fake(Answer::Timer(Box::new(pending_timer())));
    let sets = engine.sets.clone();
    let (worker, server) = worker_against(engine).await;
    worker.retain_connection_authority(HashMap::from([(
        "lease_id".to_string(),
        "lease-from-connection".to_string(),
    )]));

    let timer = worker
        .set_instance_timer(
            "run-1".into(),
            dispatch_metadata(),
            set_request(Some("check-ci")),
        )
        .await
        .unwrap();

    assert_eq!(timer.timer_id, "timer-abc");
    assert_eq!(timer.state, "pending");
    assert_eq!(timer.due_at_ns, 1_000);
    assert_eq!(timer.event_id, None);
    let sent = sets.lock().unwrap().pop().unwrap();
    assert_eq!(sent.project_id, "project");
    assert_eq!(sent.run_id, "run-1");
    assert_eq!(sent.key, "check-ci");
    assert_eq!(sent.delay_ms, 60_000);
    assert_eq!(sent.step_key, "timer_set:timers:0");
    assert_eq!(sent.thread_id, "pr-42");
    // The worker's own authority wins over what the caller passed, and
    // correlation ids stay out of a request that is not an event.
    assert_eq!(sent.metadata["lease_id"], "lease-from-connection");
    assert_eq!(sent.metadata["worker_session_id"], "session-1");
    assert!(!sent.metadata.contains_key("cid"));
    server.abort();
}

#[tokio::test]
async fn set_without_a_key_leaves_it_for_the_runtime_to_derive() {
    let engine = fake(Answer::Timer(Box::new(pending_timer())));
    let sets = engine.sets.clone();
    let (worker, server) = worker_against(engine).await;

    worker
        .set_instance_timer("run-1".into(), HashMap::new(), set_request(None))
        .await
        .unwrap();

    assert_eq!(sets.lock().unwrap().pop().unwrap().key, "");
    server.abort();
}

#[tokio::test]
async fn a_runtime_without_timer_keys_answers_a_typed_code() {
    let (worker, server) = worker_against(fake(Answer::Refuse(tonic::Code::Unimplemented))).await;

    let error = worker
        .set_instance_timer("run-1".into(), HashMap::new(), set_request(Some("k")))
        .await
        .unwrap_err();

    assert_eq!(error.code(), ErrorCode::InstanceTimersNotEnabled);
    server.abort();
}

#[tokio::test]
async fn a_stale_lease_is_refused_without_retrying() {
    let engine = fake(Answer::Refuse(tonic::Code::FailedPrecondition));
    let sets = engine.sets.clone();
    let (worker, server) = worker_against(engine).await;

    let error = worker
        .set_instance_timer("run-1".into(), HashMap::new(), set_request(Some("k")))
        .await
        .unwrap_err();

    assert_eq!(error.code(), ErrorCode::StaleAuthority);
    assert_eq!(sets.lock().unwrap().len(), 1);
    server.abort();
}
