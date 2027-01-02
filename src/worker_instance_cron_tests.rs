//! Exercise instance-cron requests against a fake Engine service.
use super::*;
use crate::error::ErrorCode;
use crate::instance_crons::{
    InstanceCronCancelOutcome, InstanceCronSetOutcome, MissedFire, SetInstanceCron,
};
use crate::pb::{
    CancelInstanceCronRequest, CancelInstanceCronResponse, InstanceCron, ListInstanceCronsRequest,
    ListInstanceCronsResponse, SetInstanceCronRequest, SetInstanceCronResponse,
};
use std::convert::Infallible;
use std::task::{Context, Poll};
use tonic::codegen::{BoxFuture, Service};

/// How the fake Engine answers every request.
#[derive(Clone)]
enum Answer {
    Set(Box<SetInstanceCronResponse>),
    Cancel(Box<CancelInstanceCronResponse>),
    List(Vec<InstanceCron>),
    Refuse(tonic::Code),
}

#[derive(Clone)]
struct FakeEngine {
    answer: Answer,
    sets: Arc<std::sync::Mutex<Vec<SetInstanceCronRequest>>>,
    cancels: Arc<std::sync::Mutex<Vec<CancelInstanceCronRequest>>>,
    lists: Arc<std::sync::Mutex<Vec<ListInstanceCronsRequest>>>,
}

impl FakeEngine {
    fn refusal(&self) -> tonic::Status {
        match self.answer {
            Answer::Refuse(code) => tonic::Status::new(code, "refused by the fake"),
            _ => tonic::Status::internal("the fake has another answer"),
        }
    }
}

impl tonic::server::NamedService for FakeEngine {
    const NAME: &'static str = "api.v1.EngineService";
}

impl tonic::server::UnaryService<SetInstanceCronRequest> for FakeEngine {
    type Response = SetInstanceCronResponse;
    type Future = BoxFuture<tonic::Response<SetInstanceCronResponse>, tonic::Status>;
    fn call(&mut self, request: tonic::Request<SetInstanceCronRequest>) -> Self::Future {
        let engine = self.clone();
        Box::pin(async move {
            engine.sets.lock().unwrap().push(request.into_inner());
            match &engine.answer {
                Answer::Set(response) => Ok(tonic::Response::new(*response.clone())),
                _ => Err(engine.refusal()),
            }
        })
    }
}

impl tonic::server::UnaryService<CancelInstanceCronRequest> for FakeEngine {
    type Response = CancelInstanceCronResponse;
    type Future = BoxFuture<tonic::Response<CancelInstanceCronResponse>, tonic::Status>;
    fn call(&mut self, request: tonic::Request<CancelInstanceCronRequest>) -> Self::Future {
        let engine = self.clone();
        Box::pin(async move {
            engine.cancels.lock().unwrap().push(request.into_inner());
            match &engine.answer {
                Answer::Cancel(response) => Ok(tonic::Response::new(*response.clone())),
                _ => Err(engine.refusal()),
            }
        })
    }
}

impl tonic::server::UnaryService<ListInstanceCronsRequest> for FakeEngine {
    type Response = ListInstanceCronsResponse;
    type Future = BoxFuture<tonic::Response<ListInstanceCronsResponse>, tonic::Status>;
    fn call(&mut self, request: tonic::Request<ListInstanceCronsRequest>) -> Self::Future {
        let engine = self.clone();
        Box::pin(async move {
            engine.lists.lock().unwrap().push(request.into_inner());
            match &engine.answer {
                Answer::List(crons) => Ok(tonic::Response::new(ListInstanceCronsResponse {
                    crons: crons.clone(),
                })),
                _ => Err(engine.refusal()),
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
                "/api.v1.EngineService/SetInstanceCron" => {
                    let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::<
                        SetInstanceCronResponse,
                        SetInstanceCronRequest,
                    >::default());
                    Ok(grpc.unary(service, request).await)
                }
                "/api.v1.EngineService/CancelInstanceCron" => {
                    let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::<
                        CancelInstanceCronResponse,
                        CancelInstanceCronRequest,
                    >::default());
                    Ok(grpc.unary(service, request).await)
                }
                "/api.v1.EngineService/ListInstanceCrons" => {
                    let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::<
                        ListInstanceCronsResponse,
                        ListInstanceCronsRequest,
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
            service_name: "instance-crons".into(),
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

fn fake(answer: Answer) -> FakeEngine {
    FakeEngine {
        answer,
        sets: Arc::new(std::sync::Mutex::new(Vec::new())),
        cancels: Arc::new(std::sync::Mutex::new(Vec::new())),
        lists: Arc::new(std::sync::Mutex::new(Vec::new())),
    }
}

fn active_cron(key: &str) -> InstanceCron {
    InstanceCron {
        key: key.into(),
        cron: "0 9 * * 1".into(),
        timezone: "Europe/Berlin".into(),
        content: br#"{"message":"summarize"}"#.to_vec(),
        thread_id: String::new(),
        missed: "fire_once".into(),
        version: 1,
        next_occurrence_ns: 1_000,
        last_fired_ns: 0,
        set_by_run_id: "run-1".into(),
        set_at_ns: 500,
        state: "active".into(),
    }
}

fn dispatch_metadata() -> HashMap<String, String> {
    HashMap::from([
        ("lease_id".into(), "lease-7".into()),
        ("worker_session_id".into(), "session-1".into()),
        ("cid".into(), "correlation".into()),
    ])
}

fn set_request() -> SetInstanceCron {
    SetInstanceCron {
        key: "weekly-summary".into(),
        cron: "0 9 * * 1".into(),
        timezone: "Europe/Berlin".into(),
        content: br#"{"message":"summarize"}"#.to_vec(),
        thread_id: None,
        missed: MissedFire::Skip,
        step_key: "cron_set:weekly-summary:0".into(),
    }
}

fn set_answer(outcome: crate::pb::InstanceCronSetOutcome) -> SetInstanceCronResponse {
    SetInstanceCronResponse {
        outcome: outcome as i32,
        ..Default::default()
    }
}

#[tokio::test]
async fn set_sends_the_definition_and_run_authority_and_decodes_the_answer() {
    let engine = fake(Answer::Set(Box::new(SetInstanceCronResponse {
        cron: Some(active_cron("weekly-summary")),
        ..set_answer(crate::pb::InstanceCronSetOutcome::Set)
    })));
    let sets = engine.sets.clone();
    let (worker, server) = worker_against(engine).await;
    worker.retain_connection_authority(HashMap::from([(
        "lease_id".to_string(),
        "lease-from-connection".to_string(),
    )]));

    let set = worker
        .set_instance_cron("run-1".into(), dispatch_metadata(), set_request())
        .await
        .unwrap();

    assert_eq!(set.outcome, InstanceCronSetOutcome::Set);
    let cron = set.cron.unwrap();
    assert_eq!(cron.key, "weekly-summary");
    assert_eq!(cron.next_occurrence_ns, Some(1_000));
    assert_eq!(cron.thread_id, None);
    let sent = sets.lock().unwrap().pop().unwrap();
    assert_eq!(sent.project_id, "project");
    assert_eq!(sent.run_id, "run-1");
    assert_eq!(sent.key, "weekly-summary");
    assert_eq!(sent.cron, "0 9 * * 1");
    assert_eq!(sent.timezone, "Europe/Berlin");
    assert_eq!(sent.content, br#"{"message":"summarize"}"#);
    assert_eq!(sent.thread_id, "");
    assert_eq!(sent.missed, "skip");
    assert_eq!(sent.step_key, "cron_set:weekly-summary:0");
    // The worker's own authority wins over what the caller passed, and
    // correlation ids stay out of a request that is not an event.
    assert_eq!(sent.metadata["lease_id"], "lease-from-connection");
    assert_eq!(sent.metadata["worker_session_id"], "session-1");
    assert!(!sent.metadata.contains_key("cid"));
    server.abort();
}

#[tokio::test]
async fn set_sends_a_named_thread() {
    let engine = fake(Answer::Set(Box::new(SetInstanceCronResponse {
        cron: Some(active_cron("standup")),
        ..set_answer(crate::pb::InstanceCronSetOutcome::Unchanged)
    })));
    let sets = engine.sets.clone();
    let (worker, server) = worker_against(engine).await;

    let set = worker
        .set_instance_cron(
            "run-1".into(),
            HashMap::new(),
            SetInstanceCron {
                thread_id: Some("standup".into()),
                ..set_request()
            },
        )
        .await
        .unwrap();

    assert_eq!(set.outcome, InstanceCronSetOutcome::Unchanged);
    assert_eq!(sets.lock().unwrap().pop().unwrap().thread_id, "standup");
    server.abort();
}

#[tokio::test]
async fn a_refused_set_is_an_outcome_not_an_error() {
    let engine = fake(Answer::Set(Box::new(SetInstanceCronResponse {
        limit: 20,
        reason: "the instance has 20 active crons".into(),
        ..set_answer(crate::pb::InstanceCronSetOutcome::LimitReached)
    })));
    let (worker, server) = worker_against(engine).await;

    let set = worker
        .set_instance_cron("run-1".into(), HashMap::new(), set_request())
        .await
        .unwrap();

    assert_eq!(
        set.outcome,
        InstanceCronSetOutcome::LimitReached { limit: 20 }
    );
    assert_eq!(set.cron, None);
    server.abort();
}

#[tokio::test]
async fn a_runtime_without_crons_answers_a_typed_code() {
    for call in ["set", "cancel", "list"] {
        let (worker, server) =
            worker_against(fake(Answer::Refuse(tonic::Code::Unimplemented))).await;

        let error = match call {
            "set" => worker
                .set_instance_cron("run-1".into(), HashMap::new(), set_request())
                .await
                .unwrap_err(),
            "cancel" => worker
                .cancel_instance_cron(
                    "run-1".into(),
                    HashMap::new(),
                    "k".into(),
                    "cron_cancel:k:0".into(),
                )
                .await
                .unwrap_err(),
            _ => worker
                .list_instance_crons("run-1".into(), HashMap::new())
                .await
                .unwrap_err(),
        };

        assert_eq!(error.code(), ErrorCode::InstanceCronsNotEnabled, "{call}");
        assert!(!error.is_retryable());
        server.abort();
    }
}

#[tokio::test]
async fn a_stale_lease_is_refused_without_retrying() {
    let engine = fake(Answer::Refuse(tonic::Code::FailedPrecondition));
    let sets = engine.sets.clone();
    let (worker, server) = worker_against(engine).await;

    let error = worker
        .set_instance_cron("run-1".into(), HashMap::new(), set_request())
        .await
        .unwrap_err();

    assert_eq!(error.code(), ErrorCode::StaleAuthority);
    assert_eq!(sets.lock().unwrap().len(), 1);
    server.abort();
}

fn cancel_answer(outcome: crate::pb::InstanceCronCancelOutcome, state: Option<&str>) -> Answer {
    Answer::Cancel(Box::new(CancelInstanceCronResponse {
        outcome: outcome as i32,
        cron: state.map(|state| InstanceCron {
            state: state.into(),
            next_occurrence_ns: 0,
            ..active_cron("weekly-summary")
        }),
    }))
}

#[tokio::test]
async fn cancel_sends_the_key_and_authority_and_decodes_each_outcome() {
    use crate::pb::InstanceCronCancelOutcome as Wire;
    for (wire, state, outcome) in [
        (
            Wire::Cancelled,
            Some("cancelled"),
            InstanceCronCancelOutcome::Cancelled,
        ),
        (
            Wire::AlreadyCancelled,
            Some("cancelled"),
            InstanceCronCancelOutcome::AlreadyCancelled,
        ),
        (Wire::NotFound, None, InstanceCronCancelOutcome::NotFound),
    ] {
        let engine = fake(cancel_answer(wire, state));
        let cancels = engine.cancels.clone();
        let (worker, server) = worker_against(engine).await;

        let cancel = worker
            .cancel_instance_cron(
                "run-1".into(),
                dispatch_metadata(),
                "weekly-summary".into(),
                "cron_cancel:weekly-summary:0".into(),
            )
            .await
            .unwrap();

        assert_eq!(cancel.outcome, outcome);
        let cron = cancel.cron;
        assert_eq!(cron.as_ref().map(|cron| cron.state.as_str()), state);
        if let Some(cron) = cron {
            assert_eq!(cron.next_occurrence_ns, None);
        }
        let sent = cancels.lock().unwrap().pop().unwrap();
        assert_eq!(sent.project_id, "project");
        assert_eq!(sent.run_id, "run-1");
        assert_eq!(sent.key, "weekly-summary");
        assert_eq!(sent.step_key, "cron_cancel:weekly-summary:0");
        assert_eq!(sent.metadata["lease_id"], "lease-7");
        server.abort();
    }
}

#[tokio::test]
async fn list_sends_the_authority_and_answers_the_crons_in_order() {
    let engine = fake(Answer::List(vec![active_cron("a"), active_cron("b")]));
    let lists = engine.lists.clone();
    let (worker, server) = worker_against(engine).await;

    let crons = worker
        .list_instance_crons("run-1".into(), dispatch_metadata())
        .await
        .unwrap();

    assert_eq!(
        crons
            .iter()
            .map(|cron| cron.key.as_str())
            .collect::<Vec<_>>(),
        ["a", "b"]
    );
    let sent = lists.lock().unwrap().pop().unwrap();
    assert_eq!(sent.project_id, "project");
    assert_eq!(sent.run_id, "run-1");
    assert_eq!(sent.metadata["lease_id"], "lease-7");
    assert!(!sent.metadata.contains_key("cid"));
    server.abort();
}
