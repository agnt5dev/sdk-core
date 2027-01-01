//! Exercise instance-state requests against a fake Engine service.
use super::*;
use crate::error::ErrorCode;
use crate::instance_state::{
    ChangeInstanceState, ChangeOutcome, Expect, InstanceStateHistoryQuery, KeptRead,
    ReadInstanceState, ReadSelector, StateOp,
};
use crate::pb::{
    ChangeInstanceStateRequest, ChangeInstanceStateResponse, InstanceStateEntry,
    InstanceStateHistoryRequest, InstanceStateHistoryResponse, InstanceStateVersion,
    KeepInstanceStateReadsRequest, KeepInstanceStateReadsResponse, ReadInstanceStateRequest,
    ReadInstanceStateResponse,
};
use std::convert::Infallible;
use std::task::{Context, Poll};
use tonic::codegen::{BoxFuture, Service};

type Log<T> = Arc<std::sync::Mutex<Vec<T>>>;

/// A fake Engine that refuses the first `refusals` calls with `refuse`, then
/// answers from its script.
#[derive(Clone, Default)]
struct FakeEngine {
    refuse: Option<tonic::Code>,
    refusals: Arc<std::sync::atomic::AtomicUsize>,
    change_answer: ChangeInstanceStateResponse,
    read_answer: ReadInstanceStateResponse,
    changes: Log<ChangeInstanceStateRequest>,
    reads: Log<ReadInstanceStateRequest>,
    keeps: Log<KeepInstanceStateReadsRequest>,
    histories: Log<InstanceStateHistoryRequest>,
}

impl FakeEngine {
    fn refusal(&self) -> Option<tonic::Status> {
        let code = self.refuse?;
        let left = self.refusals.load(std::sync::atomic::Ordering::SeqCst);
        if left == 0 {
            return None;
        }
        self.refusals
            .store(left - 1, std::sync::atomic::Ordering::SeqCst);
        Some(tonic::Status::new(code, "refused by the fake"))
    }
}

impl tonic::server::NamedService for FakeEngine {
    const NAME: &'static str = "api.v1.EngineService";
}

macro_rules! unary {
    ($request:ty, $response:ty, $log:ident, $answer:expr) => {
        impl tonic::server::UnaryService<$request> for FakeEngine {
            type Response = $response;
            type Future = BoxFuture<tonic::Response<$response>, tonic::Status>;
            fn call(&mut self, request: tonic::Request<$request>) -> Self::Future {
                let engine = self.clone();
                Box::pin(async move {
                    engine.$log.lock().unwrap().push(request.into_inner());
                    if let Some(status) = engine.refusal() {
                        return Err(status);
                    }
                    #[allow(clippy::redundant_closure_call)]
                    Ok(tonic::Response::new(($answer)(&engine)))
                })
            }
        }
    };
}

unary!(
    ChangeInstanceStateRequest,
    ChangeInstanceStateResponse,
    changes,
    |engine: &FakeEngine| engine.change_answer.clone()
);
unary!(
    ReadInstanceStateRequest,
    ReadInstanceStateResponse,
    reads,
    |engine: &FakeEngine| engine.read_answer.clone()
);
unary!(
    KeepInstanceStateReadsRequest,
    KeepInstanceStateReadsResponse,
    keeps,
    |_: &FakeEngine| KeepInstanceStateReadsResponse { offset: 42 }
);
unary!(
    InstanceStateHistoryRequest,
    InstanceStateHistoryResponse,
    histories,
    |_: &FakeEngine| InstanceStateHistoryResponse {
        versions: vec![InstanceStateVersion {
            number: 2,
            keys: vec!["notes".into()],
            actor: "run:run-1/actv1/state:set:notes:abc:0".into(),
            created_at_ns: 9,
            model_proposed: true,
            run_id: "run-1".into(),
            step: "actv1/tool:note:call_1".into(),
            ..Default::default()
        }],
        state_version: 2,
    }
);

impl Service<http::Request<tonic::body::Body>> for FakeEngine {
    type Response = http::Response<tonic::body::Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;
    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }
    fn call(&mut self, request: http::Request<tonic::body::Body>) -> Self::Future {
        let service = self.clone();
        macro_rules! route {
            ($request:ty, $response:ty) => {{
                let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::<
                    $response,
                    $request,
                >::default());
                Ok(grpc.unary(service, request).await)
            }};
        }
        Box::pin(async move {
            match request.uri().path() {
                "/api.v1.EngineService/ChangeInstanceState" => {
                    route!(ChangeInstanceStateRequest, ChangeInstanceStateResponse)
                }
                "/api.v1.EngineService/ReadInstanceState" => {
                    route!(ReadInstanceStateRequest, ReadInstanceStateResponse)
                }
                "/api.v1.EngineService/KeepInstanceStateReads" => {
                    route!(
                        KeepInstanceStateReadsRequest,
                        KeepInstanceStateReadsResponse
                    )
                }
                "/api.v1.EngineService/InstanceStateHistory" => {
                    route!(InstanceStateHistoryRequest, InstanceStateHistoryResponse)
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
            service_name: "instance-state".into(),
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

fn dispatch_metadata() -> HashMap<String, String> {
    HashMap::from([
        ("lease_id".into(), "lease-7".into()),
        ("worker_session_id".into(), "session-1".into()),
        ("cid".into(), "correlation".into()),
    ])
}

fn applied() -> ChangeInstanceStateResponse {
    ChangeInstanceStateResponse {
        outcome: crate::pb::InstanceStateChangeOutcome::Applied as i32,
        key: "notes".into(),
        value_version: Some(3),
        state_version: 7,
        offset: 120,
        ..Default::default()
    }
}

fn set_notes() -> ChangeInstanceState {
    ChangeInstanceState {
        key: "notes".into(),
        op: StateOp::Set {
            value: br#""remember the milk""#.to_vec(),
            ephemeral: false,
        },
        expect: Expect::Version(2),
        step_key: "actv1/state:set:notes:abc:0".into(),
        tool_step: Some("actv1/tool:note:call_1".into()),
        model_proposed: Some(true),
        reads: vec![KeptRead {
            read_id: "actv1/state:get:notes:0".into(),
            result: vec![1, 2, 3],
        }],
    }
}

#[tokio::test]
async fn a_change_sends_the_run_authority_and_decodes_the_answer() {
    let engine = FakeEngine {
        change_answer: applied(),
        ..Default::default()
    };
    let changes = engine.changes.clone();
    let (worker, server) = worker_against(engine).await;

    let result = worker
        .change_instance_state("run-1".into(), dispatch_metadata(), set_notes())
        .await
        .unwrap();

    assert_eq!(result.outcome, ChangeOutcome::Applied);
    assert_eq!(result.value_version, Some(3));
    assert_eq!(result.state_version, 7);
    assert_eq!(result.offset, 120);
    let sent = changes.lock().unwrap().pop().unwrap();
    assert_eq!(sent.project_id, "project");
    assert_eq!(sent.run_id, "run-1");
    assert_eq!(sent.key, "notes");
    assert_eq!(sent.expect_version, Some(2));
    assert_eq!(sent.step_key, "actv1/state:set:notes:abc:0");
    assert_eq!(sent.tool_step, "actv1/tool:note:call_1");
    assert_eq!(sent.model_proposed, Some(true));
    assert_eq!(sent.reads.len(), 1);
    assert_eq!(sent.reads[0].read_id, "actv1/state:get:notes:0");
    // A run's change names no instance and no API caller.
    assert!(sent.target.is_none());
    assert!(sent.api_actor.is_none());
    assert_eq!(sent.metadata["lease_id"], "lease-7");
    assert!(!sent.metadata.contains_key("cid"));
    server.abort();
}

#[tokio::test]
async fn a_conflict_is_an_answer_not_an_error() {
    let engine = FakeEngine {
        change_answer: ChangeInstanceStateResponse {
            outcome: crate::pb::InstanceStateChangeOutcome::Conflict as i32,
            reason: "stale_version".into(),
            key: "notes".into(),
            current_version: Some(5),
            ..Default::default()
        },
        ..Default::default()
    };
    let (worker, server) = worker_against(engine).await;

    let result = worker
        .change_instance_state("run-1".into(), HashMap::new(), set_notes())
        .await
        .unwrap();

    assert_eq!(result.outcome, ChangeOutcome::Conflict);
    assert_eq!(result.reason.as_deref(), Some("stale_version"));
    assert_eq!(result.current_version, Some(5));
    server.abort();
}

#[tokio::test]
async fn a_transient_status_retries_the_exact_change() {
    let engine = FakeEngine {
        refuse: Some(tonic::Code::Unavailable),
        refusals: Arc::new(2.into()),
        change_answer: applied(),
        ..Default::default()
    };
    let changes = engine.changes.clone();
    let (worker, server) = worker_against(engine).await;

    let result = worker
        .change_instance_state("run-1".into(), dispatch_metadata(), set_notes())
        .await
        .unwrap();

    assert_eq!(result.outcome, ChangeOutcome::Applied);
    let sent = changes.lock().unwrap();
    assert_eq!(sent.len(), 3);
    // The runtime names the change from the run and step, so only the same
    // request is safe to send again.
    assert!(sent.iter().all(|request| *request == sent[0]));
    server.abort();
}

#[tokio::test]
async fn a_runtime_without_state_answers_a_typed_code() {
    let engine = FakeEngine {
        refuse: Some(tonic::Code::Unimplemented),
        refusals: Arc::new(1.into()),
        ..Default::default()
    };
    let changes = engine.changes.clone();
    let (worker, server) = worker_against(engine).await;

    let error = worker
        .change_instance_state("run-1".into(), HashMap::new(), set_notes())
        .await
        .unwrap_err();

    assert_eq!(error.code(), ErrorCode::InstanceStateNotEnabled);
    assert!(!error.is_retryable());
    assert_eq!(changes.lock().unwrap().len(), 1);
    server.abort();
}

#[tokio::test]
async fn a_read_sends_its_id_and_offset_and_keeps_the_answers_bytes() {
    let answer = ReadInstanceStateResponse {
        entries: vec![InstanceStateEntry {
            key: "notes".into(),
            value: br#""hi""#.to_vec(),
            version: Some(2),
            label: "unknown".into(),
            size: 4,
            ..Default::default()
        }],
        state_version: 3,
        starting_version: Some(1),
        kept: false,
    };
    let engine = FakeEngine {
        read_answer: answer.clone(),
        ..Default::default()
    };
    let reads = engine.reads.clone();
    let (worker, server) = worker_against(engine).await;

    let read = worker
        .read_instance_state(
            "run-1".into(),
            dispatch_metadata(),
            ReadInstanceState {
                selector: ReadSelector::Key("notes".into()),
                with_values: true,
                read_id: "actv1/state:get:notes:0".into(),
                min_offset: 120,
            },
        )
        .await
        .unwrap();

    assert_eq!(read.entries[0].version, Some(2));
    assert_eq!(read.starting_version, Some(1));
    assert_eq!(read.encoded, prost::Message::encode_to_vec(&answer));
    let sent = reads.lock().unwrap().pop().unwrap();
    assert_eq!(sent.read_id, "actv1/state:get:notes:0");
    assert_eq!(sent.min_offset, 120);
    assert!(sent.with_values);
    assert_eq!(
        sent.selector,
        Some(crate::pb::read_instance_state_request::Selector::Key(
            "notes".into()
        ))
    );
    server.abort();
}

#[tokio::test]
async fn a_read_retries_while_the_node_catches_up() {
    let engine = FakeEngine {
        refuse: Some(tonic::Code::Unavailable),
        refusals: Arc::new(1.into()),
        ..Default::default()
    };
    let reads = engine.reads.clone();
    let (worker, server) = worker_against(engine).await;

    worker
        .read_instance_state(
            "run-1".into(),
            HashMap::new(),
            ReadInstanceState {
                selector: ReadSelector::Prefix("threads/".into()),
                with_values: false,
                read_id: "actv1/state:keys:threads/:0".into(),
                min_offset: 0,
            },
        )
        .await
        .unwrap();

    assert_eq!(reads.lock().unwrap().len(), 2);
    server.abort();
}

#[tokio::test]
async fn keeping_reads_sends_them_in_one_request() {
    let engine = FakeEngine::default();
    let keeps = engine.keeps.clone();
    let (worker, server) = worker_against(engine).await;

    let offset = worker
        .keep_instance_state_reads(
            "run-1".into(),
            dispatch_metadata(),
            vec![
                KeptRead {
                    read_id: "a".into(),
                    result: vec![1],
                },
                KeptRead {
                    read_id: "b".into(),
                    result: vec![2],
                },
            ],
        )
        .await
        .unwrap();

    assert_eq!(offset, 42);
    let sent = keeps.lock().unwrap().pop().unwrap();
    assert_eq!(sent.run_id, "run-1");
    assert_eq!(sent.reads.len(), 2);
    assert_eq!(sent.metadata["lease_id"], "lease-7");
    server.abort();
}

#[tokio::test]
async fn history_sends_its_filters_and_decodes_the_log() {
    let engine = FakeEngine::default();
    let histories = engine.histories.clone();
    let (worker, server) = worker_against(engine).await;

    let history = worker
        .instance_state_history(
            "run-1".into(),
            dispatch_metadata(),
            InstanceStateHistoryQuery {
                key: Some("notes".into()),
                by_run_id: None,
                limit: 50,
                before: Some(9),
            },
        )
        .await
        .unwrap();

    assert_eq!(history.state_version, 2);
    let version = &history.versions[0];
    assert!(version.model_proposed);
    assert_eq!(version.cause, None);
    assert_eq!(version.step.as_deref(), Some("actv1/tool:note:call_1"));
    let sent = histories.lock().unwrap().pop().unwrap();
    assert_eq!(sent.key, "notes");
    assert_eq!(sent.by_run_id, "");
    assert_eq!(sent.limit, 50);
    assert_eq!(sent.before, Some(9));
    server.abort();
}
