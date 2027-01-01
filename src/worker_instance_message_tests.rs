//! Exercise instance-message sends against a fake Engine service.
use super::*;
use crate::error::ErrorCode;
use crate::instance_messages::{InstanceMessageOutcome, SendInstanceMessage};
use crate::pb::{
    send_instance_message_response, SendInstanceMessageRequest, SendInstanceMessageResponse,
    SendRefusal, SentInstanceMessage,
};
use std::convert::Infallible;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};
use tonic::codegen::{BoxFuture, Service};

/// How the fake Engine answers: `refuse_first` transient refusals, then
/// `answer`.
#[derive(Clone)]
struct FakeEngine {
    answer: std::result::Result<SendInstanceMessageResponse, tonic::Code>,
    refuse_first: Option<(tonic::Code, usize)>,
    calls: Arc<AtomicUsize>,
    sends: Arc<std::sync::Mutex<Vec<SendInstanceMessageRequest>>>,
}

impl tonic::server::NamedService for FakeEngine {
    const NAME: &'static str = "api.v1.EngineService";
}

impl tonic::server::UnaryService<SendInstanceMessageRequest> for FakeEngine {
    type Response = SendInstanceMessageResponse;
    type Future = BoxFuture<tonic::Response<SendInstanceMessageResponse>, tonic::Status>;
    fn call(&mut self, request: tonic::Request<SendInstanceMessageRequest>) -> Self::Future {
        let engine = self.clone();
        Box::pin(async move {
            engine.sends.lock().unwrap().push(request.into_inner());
            let call = engine.calls.fetch_add(1, Ordering::SeqCst);
            if let Some((code, times)) = engine.refuse_first {
                if call < times {
                    return Err(tonic::Status::new(code, "transient, from the fake"));
                }
            }
            match engine.answer {
                Ok(response) => Ok(tonic::Response::new(response)),
                Err(code) => Err(tonic::Status::new(code, "refused by the fake")),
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
                "/api.v1.EngineService/SendInstanceMessage" => {
                    let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::<
                        SendInstanceMessageResponse,
                        SendInstanceMessageRequest,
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
            service_name: "instance-messages".into(),
            service_version: "test".into(),
            service_type: "standalone".into(),
            worker_id: "worker".into(),
            coordinator_endpoint: endpoint.clone(),
            ee_endpoint: "http://127.0.0.1:1".into(),
            engine_endpoint: Some(endpoint),
            max_retries: 0,
            tool_policy_v1: false,
            resume_state_by_reference_v1: false,
            step_scoped_questions_v1: false,
            activation_replay_evidence_v1: false,
            injected_faults_v1: false,
            max_concurrency: Some(4),
        },
        vec![],
        HashMap::from([("project_id".into(), "project".into())]),
    );
    (worker, server)
}

fn fake(answer: std::result::Result<SendInstanceMessageResponse, tonic::Code>) -> FakeEngine {
    FakeEngine {
        answer,
        refuse_first: None,
        calls: Arc::new(AtomicUsize::new(0)),
        sends: Arc::new(std::sync::Mutex::new(Vec::new())),
    }
}

fn sent() -> SendInstanceMessageResponse {
    SendInstanceMessageResponse {
        outcome: Some(send_instance_message_response::Outcome::Sent(
            SentInstanceMessage {
                message_id: "msg-abc".into(),
                status: "queued".into(),
                recipient: "u_1".into(),
                thread_id: "pr-42".into(),
            },
        )),
    }
}

fn refused(code: &str, reason: &str) -> SendInstanceMessageResponse {
    SendInstanceMessageResponse {
        outcome: Some(send_instance_message_response::Outcome::Refused(
            SendRefusal {
                code: code.into(),
                reason: reason.into(),
            },
        )),
    }
}

fn request(to: Option<&str>, key: Option<&str>) -> SendInstanceMessage {
    SendInstanceMessage {
        text: "hi".into(),
        to: to.map(str::to_string),
        key: key.map(str::to_string),
        step_key: "act-1/send:abc:0".into(),
    }
}

fn dispatch_metadata() -> HashMap<String, String> {
    HashMap::from([
        ("lease_id".into(), "lease-7".into()),
        ("worker_session_id".into(), "session-1".into()),
        ("cid".into(), "correlation".into()),
    ])
}

#[tokio::test]
async fn send_carries_the_run_authority_and_decodes_the_message() {
    let engine = fake(Ok(sent()));
    let sends = engine.sends.clone();
    let (worker, server) = worker_against(engine).await;
    worker.retain_connection_authority(HashMap::from([(
        "lease_id".to_string(),
        "lease-from-connection".to_string(),
    )]));

    let outcome = worker
        .send_instance_message(
            "run-1".into(),
            dispatch_metadata(),
            request(Some("u_other"), Some("welcome")),
        )
        .await
        .unwrap();

    let InstanceMessageOutcome::Sent(message) = outcome else {
        panic!("expected a sent message, got {outcome:?}");
    };
    assert_eq!(message.message_id, "msg-abc");
    assert_eq!(message.status, "queued");
    assert_eq!(message.recipient, "u_1");
    assert_eq!(message.thread_id, "pr-42");
    let request = sends.lock().unwrap().pop().unwrap();
    assert_eq!(request.project_id, "project");
    assert_eq!(request.run_id, "run-1");
    assert_eq!(request.text, "hi");
    assert_eq!(request.to, "u_other");
    assert_eq!(request.key, "welcome");
    assert_eq!(request.step_key, "act-1/send:abc:0");
    // The worker's own lease wins over what the caller passed, and
    // correlation ids stay out of a request that is not an event.
    assert_eq!(request.metadata["lease_id"], "lease-from-connection");
    assert_eq!(request.metadata["worker_session_id"], "session-1");
    assert!(!request.metadata.contains_key("cid"));
    server.abort();
}

#[tokio::test]
async fn no_recipient_and_no_key_go_as_empty_strings() {
    let engine = fake(Ok(sent()));
    let sends = engine.sends.clone();
    let (worker, server) = worker_against(engine).await;

    worker
        .send_instance_message("run-1".into(), HashMap::new(), request(None, None))
        .await
        .unwrap();

    let request = sends.lock().unwrap().pop().unwrap();
    assert_eq!(request.to, "");
    assert_eq!(request.key, "");
    server.abort();
}

#[tokio::test]
async fn a_refusal_is_an_answer_with_its_code_and_reason() {
    let (worker, server) = worker_against(fake(Ok(refused(
        "waiting_limit",
        "too many messages are still being delivered; try again later",
    ))))
    .await;

    let outcome = worker
        .send_instance_message("run-1".into(), HashMap::new(), request(None, None))
        .await
        .unwrap();

    assert_eq!(
        outcome,
        InstanceMessageOutcome::Refused {
            code: "waiting_limit".into(),
            reason: "too many messages are still being delivered; try again later".into(),
        }
    );
    server.abort();
}

#[tokio::test]
async fn an_answer_with_no_outcome_is_an_error() {
    let (worker, server) =
        worker_against(fake(Ok(SendInstanceMessageResponse { outcome: None }))).await;

    let error = worker
        .send_instance_message("run-1".into(), HashMap::new(), request(None, None))
        .await
        .unwrap_err();

    assert_eq!(error.code(), ErrorCode::InternalError);
    server.abort();
}

#[tokio::test]
async fn a_runtime_without_sends_answers_a_typed_code() {
    let (worker, server) = worker_against(fake(Err(tonic::Code::Unimplemented))).await;

    let error = worker
        .send_instance_message("run-1".into(), HashMap::new(), request(None, None))
        .await
        .unwrap_err();

    assert_eq!(error.code(), ErrorCode::InstanceSendNotEnabled);
    assert!(!error.is_retryable());
    server.abort();
}

#[tokio::test]
async fn a_stale_lease_is_refused_without_retrying() {
    let engine = fake(Err(tonic::Code::FailedPrecondition));
    let sends = engine.sends.clone();
    let (worker, server) = worker_against(engine).await;

    let error = worker
        .send_instance_message("run-1".into(), HashMap::new(), request(None, None))
        .await
        .unwrap_err();

    assert_eq!(error.code(), ErrorCode::StaleAuthority);
    assert_eq!(sends.lock().unwrap().len(), 1);
    server.abort();
}

#[tokio::test]
async fn a_transient_status_retries_the_exact_request() {
    let mut engine = fake(Ok(sent()));
    engine.refuse_first = Some((tonic::Code::Unavailable, 1));
    let sends = engine.sends.clone();
    let (worker, server) = worker_against(engine).await;

    let outcome = worker
        .send_instance_message("run-1".into(), dispatch_metadata(), request(None, None))
        .await
        .unwrap();

    assert!(matches!(outcome, InstanceMessageOutcome::Sent(_)));
    let sends = sends.lock().unwrap();
    assert_eq!(sends.len(), 2);
    assert_eq!(sends[0], sends[1]);
    server.abort();
}
