//! What an activation command does while the runtime can't be reached.
use super::*;
use crate::pb;
use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use tonic::codegen::{BoxFuture, Service};

/// Refuses every call with `away` until `back_at`, then answers each with the
/// default response. Keeps the path of every call.
#[derive(Clone)]
struct Runtime {
    back_at: tokio::time::Instant,
    away: tonic::Status,
    calls: Arc<Mutex<Vec<String>>>,
}

impl Runtime {
    fn calls(&self) -> usize {
        self.calls.lock().unwrap().len()
    }
}

impl tonic::server::NamedService for Runtime {
    const NAME: &'static str = "api.v1.EngineService";
}

struct Answer<Req, Resp>(
    tokio::time::Instant,
    tonic::Status,
    std::marker::PhantomData<(Req, Resp)>,
);

impl<Req, Resp: Default + Send + 'static> tonic::server::UnaryService<Req> for Answer<Req, Resp> {
    type Response = Resp;
    type Future = BoxFuture<tonic::Response<Resp>, tonic::Status>;

    fn call(&mut self, _request: tonic::Request<Req>) -> Self::Future {
        let back = tokio::time::Instant::now() >= self.0;
        let away = self.1.clone();
        Box::pin(async move {
            if back {
                Ok(tonic::Response::new(Resp::default()))
            } else {
                Err(away)
            }
        })
    }
}

impl Service<http::Request<tonic::body::Body>> for Runtime {
    type Response = http::Response<tonic::body::Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<std::result::Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<tonic::body::Body>) -> Self::Future {
        let path = request.uri().path().to_string();
        self.calls.lock().unwrap().push(path.clone());
        let (back_at, away) = (self.back_at, self.away.clone());
        macro_rules! answer {
            ($request:ty, $response:ty) => {{
                let codec = tonic_prost::ProstCodec::<$response, $request>::default();
                let service = Answer::<$request, $response>(back_at, away, Default::default());
                Ok(tonic::server::Grpc::new(codec)
                    .unary(service, request)
                    .await)
            }};
        }
        Box::pin(async move {
            match path.rsplit('/').next().unwrap() {
                "BeginActivation" => answer!(BeginActivationRequest, BeginActivationResponse),
                "CompleteActivation" => {
                    answer!(CompleteActivationRequest, CompleteActivationResponse)
                }
                "FailActivation" => answer!(FailActivationRequest, FailActivationResponse),
                "SuspendActivation" => answer!(SuspendActivationRequest, SuspendActivationResponse),
                "AppendBatch" => answer!(pb::AppendBatchRequest, pb::AppendBatchResponse),
                "CommitApprovalWait" => {
                    answer!(CommitApprovalWaitRequest, CommitApprovalWaitResponse)
                }
                "SetInstanceTimer" => answer!(pb::SetInstanceTimerRequest, pb::InstanceTimer),
                "CancelInstanceTimer" => answer!(
                    pb::CancelInstanceTimerRequest,
                    pb::CancelInstanceTimerResponse
                ),
                "SetInstanceCron" => {
                    answer!(pb::SetInstanceCronRequest, pb::SetInstanceCronResponse)
                }
                "CancelInstanceCron" => answer!(
                    pb::CancelInstanceCronRequest,
                    pb::CancelInstanceCronResponse
                ),
                "ListInstanceCrons" => {
                    answer!(pb::ListInstanceCronsRequest, pb::ListInstanceCronsResponse)
                }
                "SendInstanceMessage" => answer!(
                    pb::SendInstanceMessageRequest,
                    pb::SendInstanceMessageResponse
                ),
                "ChangeInstanceState" => answer!(
                    pb::ChangeInstanceStateRequest,
                    pb::ChangeInstanceStateResponse
                ),
                "ReadInstanceState" => {
                    answer!(pb::ReadInstanceStateRequest, pb::ReadInstanceStateResponse)
                }
                "KeepInstanceStateReads" => answer!(
                    pb::KeepInstanceStateReadsRequest,
                    pb::KeepInstanceStateReadsResponse
                ),
                "InstanceStateHistory" => answer!(
                    pb::InstanceStateHistoryRequest,
                    pb::InstanceStateHistoryResponse
                ),
                _ => Ok(tonic::Status::unimplemented("test RPC").into_http()),
            }
        })
    }
}

async fn runtime_back_after(outage: Duration) -> (EngineClient, Runtime) {
    runtime_answering(tonic::Status::unavailable("no healthy upstream"), outage).await
}

async fn runtime_answering(away: tonic::Status, outage: Duration) -> (EngineClient, Runtime) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let runtime = Runtime {
        back_at: tokio::time::Instant::now() + outage,
        away,
        calls: Arc::default(),
    };
    let service = runtime.clone();
    let incoming = async_stream::stream! {
        loop { yield listener.accept().await.map(|(socket, _)| socket); }
    };
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(service)
            .serve_with_incoming(incoming)
            .await
            .unwrap();
    });
    let client = EngineClient::connect(&endpoint).await.unwrap();
    (client, runtime)
}

#[tokio::test]
async fn activation_commands_outlast_a_coordinator_restart() {
    let (client, runtime) = runtime_back_after(Duration::from_secs(4)).await;
    let (mut begin, mut complete, mut fail, mut suspend) =
        (client.clone(), client.clone(), client.clone(), client);
    let (begin, complete, fail, suspend) = tokio::join!(
        begin.begin_activation(BeginActivationRequest::default()),
        complete.complete_activation(CompleteActivationRequest::default()),
        fail.fail_activation(FailActivationRequest::default()),
        suspend.suspend_activation(SuspendActivationRequest::default()),
    );
    begin.expect("begin");
    complete.expect("complete");
    fail.expect("fail");
    suspend.expect("suspend");
    assert!(runtime.calls() < 60, "{} sends", runtime.calls());
}

#[tokio::test]
async fn an_activation_command_stops_when_its_run_is_lost() {
    let (mut client, runtime) = runtime_back_after(Duration::from_secs(600)).await;
    let worker = crate::worker::worker_holding("lost-run", "lease-1");
    let request = CompleteActivationRequest {
        run_id: "lost-run".into(),
        ..Default::default()
    };
    let call = tokio::spawn(async move { client.complete_activation(request).await });
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!call.is_finished());

    worker.lose_run("lost-run", "lease-1");
    let error = tokio::time::timeout(Duration::from_secs(1), call)
        .await
        .expect("the command stops at once")
        .unwrap()
        .unwrap_err();
    assert!(
        matches!(
            error,
            SdkError::Activation {
                code: crate::error::ErrorCode::StaleAuthority,
                ..
            }
        ),
        "{error}"
    );
    let sent = runtime.calls();
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(runtime.calls(), sent, "it isn't sent again");
}

/// A binding without a cancel hook has its handler dropped. One with a hook
/// stops its own code, and a call that code made can still wait here.
#[tokio::test]
async fn an_activation_command_stops_when_a_pushed_run_is_cancelled() {
    for (run_id, with_cancel_hook) in [("cancelled-run", false), ("hooked-run", true)] {
        let (mut client, runtime) = runtime_back_after(Duration::from_secs(600)).await;
        let worker = crate::worker::PushWorker::holding(run_id, with_cancel_hook);
        let request = CompleteActivationRequest {
            run_id: run_id.into(),
            ..Default::default()
        };
        let call = tokio::spawn(async move { client.complete_activation(request).await });
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(!call.is_finished());

        worker.cancel(&format!("{run_id}:0"));
        let error = tokio::time::timeout(Duration::from_secs(1), call)
            .await
            .expect("the command stops at once")
            .unwrap()
            .unwrap_err();
        assert!(
            matches!(
                error,
                SdkError::Activation {
                    code: crate::error::ErrorCode::StaleAuthority,
                    ..
                }
            ),
            "{error}"
        );
        let sent = runtime.calls();
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(runtime.calls(), sent, "it isn't sent again");
    }
}

#[tokio::test]
async fn a_run_handed_to_another_worker_of_the_process_is_not_lost() {
    let old = crate::worker::worker_holding("moved-run", "lease-1");
    old.lose_run("moved-run", "lease-1");
    let _new = crate::worker::worker_holding("moved-run", "lease-2");
    let (mut client, _) = runtime_back_after(Duration::from_millis(800)).await;
    client
        .complete_activation(CompleteActivationRequest {
            run_id: "moved-run".into(),
            ..Default::default()
        })
        .await
        .unwrap();
}

fn typed(code: pb::ActivationErrorCode) -> tonic::Status {
    use prost::Message;
    let detail = pb::ActivationErrorDetail {
        code: code as i32,
        ..Default::default()
    };
    let details = detail.encode_to_vec().into();
    tonic::Status::with_details(tonic::Code::Unavailable, "typed answer", details)
}

/// A new leader answers this while it can't read a record the last one wrote.
#[tokio::test]
async fn an_activation_command_goes_again_when_its_outcome_is_unknown() {
    let away = typed(pb::ActivationErrorCode::UnknownWriteOutcome);
    let (client, _) = runtime_answering(away, Duration::from_millis(700)).await;
    let (mut begin, mut complete, mut fail, mut suspend) =
        (client.clone(), client.clone(), client.clone(), client);
    let (begin, complete, fail, suspend) = tokio::join!(
        begin.begin_activation(BeginActivationRequest::default()),
        complete.complete_activation(CompleteActivationRequest::default()),
        fail.fail_activation(FailActivationRequest::default()),
        suspend.suspend_activation(SuspendActivationRequest::default()),
    );
    begin.expect("begin");
    complete.expect("complete");
    fail.expect("fail");
    suspend.expect("suspend");
}

#[tokio::test]
async fn a_decided_answer_is_final() {
    let away = typed(pb::ActivationErrorCode::PayloadConflict);
    let (mut client, runtime) = runtime_answering(away, Duration::from_secs(600)).await;
    client
        .complete_activation(CompleteActivationRequest::default())
        .await
        .unwrap_err();
    assert_eq!(runtime.calls(), 1);
}

#[tokio::test]
async fn approval_waits_and_instance_requests_outlast_a_coordinator_restart() {
    let (client, runtime) = runtime_back_after(Duration::from_secs(4)).await;
    macro_rules! all {
        ($($method:ident $request:ident),* $(,)?) => {{
            let calls = ($({
                let mut client = client.clone();
                async move { client.$method(pb::$request::default()).await.map(|_| ()) }
            },)*);
            #[allow(non_snake_case)]
            let ($($request,)*) = calls;
            let ($($request,)*) = tokio::join!($($request),*);
            $($request.expect(stringify!($method));)*
        }};
    }
    all!(
        commit_approval_wait CommitApprovalWaitRequest,
        set_instance_timer SetInstanceTimerRequest,
        cancel_instance_timer CancelInstanceTimerRequest,
        set_instance_cron SetInstanceCronRequest,
        cancel_instance_cron CancelInstanceCronRequest,
        list_instance_crons ListInstanceCronsRequest,
        send_instance_message SendInstanceMessageRequest,
        change_instance_state ChangeInstanceStateRequest,
        read_instance_state ReadInstanceStateRequest,
        keep_instance_state_reads KeepInstanceStateReadsRequest,
        instance_state_history InstanceStateHistoryRequest,
    );
    assert!(runtime.calls() < 160, "{} sends", runtime.calls());
}

#[tokio::test]
async fn an_instance_request_stops_when_its_run_is_lost() {
    let (mut client, _) = runtime_back_after(Duration::from_secs(600)).await;
    let worker = crate::worker::worker_holding("lost-instance-run", "lease-1");
    let request = pb::ChangeInstanceStateRequest {
        run_id: "lost-instance-run".into(),
        ..Default::default()
    };
    let call = tokio::spawn(async move { client.change_instance_state(request).await });
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!call.is_finished());
    worker.lose_run("lost-instance-run", "lease-1");
    let error = tokio::time::timeout(Duration::from_secs(1), call)
        .await
        .expect("the request stops at once")
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code(), crate::error::ErrorCode::StaleAuthority);
}

/// What the runtime answers while a partition changes leader.
#[tokio::test]
async fn a_step_call_goes_again_when_the_segment_is_sealed() {
    let sealed = tonic::Status::failed_precondition("segment sealed");
    let (client, _) = runtime_answering(sealed, Duration::from_millis(700)).await;
    let (mut begin, mut complete, mut fail, mut suspend) =
        (client.clone(), client.clone(), client.clone(), client);
    let (begin, complete, fail, suspend) = tokio::join!(
        begin.begin_activation(BeginActivationRequest::default()),
        complete.complete_activation(CompleteActivationRequest::default()),
        fail.fail_activation(FailActivationRequest::default()),
        suspend.suspend_activation(SuspendActivationRequest::default()),
    );
    begin.expect("begin");
    complete.expect("complete");
    fail.expect("fail");
    suspend.expect("suspend");
}

#[tokio::test]
async fn every_other_failed_precondition_is_final() {
    use tonic::{Code, Status};
    let detail = Status::with_details(
        Code::FailedPrecondition,
        "segment sealed",
        typed(pb::ActivationErrorCode::StaleAuthority)
            .details()
            .to_vec()
            .into(),
    );
    for refused in [
        detail,
        Status::failed_precondition("segment sealed by another run"),
        Status::failed_precondition("Segment sealed"),
        Status::failed_precondition("the run's lease changed"),
        Status::failed_precondition(""),
        Status::invalid_argument("segment sealed"),
    ] {
        let (client, runtime) = runtime_answering(refused.clone(), Duration::from_secs(600)).await;
        let (mut begin, mut complete, mut fail, mut suspend) =
            (client.clone(), client.clone(), client.clone(), client);
        let (begin, complete, fail, suspend) = tokio::join!(
            begin.begin_activation(BeginActivationRequest::default()),
            complete.complete_activation(CompleteActivationRequest::default()),
            fail.fail_activation(FailActivationRequest::default()),
            suspend.suspend_activation(SuspendActivationRequest::default()),
        );
        begin.expect_err("begin");
        complete.expect_err("complete");
        fail.expect_err("fail");
        suspend.expect_err("suspend");
        assert_eq!(runtime.calls(), 4, "{refused:?} was sent again");
    }
}

/// The runtime doesn't tell a repeated event from a new one, and an earlier try
/// of the call can have written these before the segment was sealed.
#[tokio::test]
async fn events_are_not_sent_again_when_the_segment_is_sealed() {
    let sealed = tonic::Status::failed_precondition("segment sealed");
    let (mut client, runtime) = runtime_answering(sealed, Duration::from_secs(600)).await;
    let event = pb::Record {
        run_id: "run-a".into(),
        project_id: "project-a".into(),
        event_type: "custom.event".into(),
        ..Default::default()
    };
    client.append_batch(vec![event]).await.unwrap_err();
    assert_eq!(runtime.calls(), 1);
}

const LEASE_RECORD_SETTLING: &str =
    "storage error: lease authority has an uncommitted journal transition";

/// Just after a leader change, the run's latest lease renewal can still wait
/// for its replicas when the result of a model call arrives.
#[tokio::test]
async fn a_step_call_goes_again_while_the_lease_record_settles() {
    let settling = tonic::Status::internal(LEASE_RECORD_SETTLING);
    let (client, runtime) = runtime_answering(settling, Duration::from_millis(700)).await;
    let (mut complete, mut fail) = (client.clone(), client);
    let (complete, fail) = tokio::join!(
        complete.complete_activation(CompleteActivationRequest::default()),
        fail.fail_activation(FailActivationRequest::default()),
    );
    complete.expect("complete");
    fail.expect("fail");
    assert!(runtime.calls() >= 4);
}

#[tokio::test]
async fn every_other_internal_error_is_final() {
    use tonic::{Code, Status};
    let detail = Status::with_details(
        Code::Internal,
        LEASE_RECORD_SETTLING,
        typed(pb::ActivationErrorCode::StaleAuthority)
            .details()
            .to_vec()
            .into(),
    );
    for refused in [
        detail,
        Status::internal(""),
        Status::internal("storage error: disk full"),
        Status::internal("lease authority has an uncommitted journal transition"),
        Status::internal(format!("{LEASE_RECORD_SETTLING} at offset 7")),
        Status::internal(LEASE_RECORD_SETTLING.to_uppercase()),
        Status::data_loss(LEASE_RECORD_SETTLING),
    ] {
        let (client, runtime) = runtime_answering(refused.clone(), Duration::from_secs(600)).await;
        let (mut complete, mut fail) = (client.clone(), client);
        let (complete, fail) = tokio::join!(
            complete.complete_activation(CompleteActivationRequest::default()),
            fail.fail_activation(FailActivationRequest::default()),
        );
        complete.expect_err("complete");
        fail.expect_err("fail");
        assert_eq!(runtime.calls(), 2, "{refused:?} was sent again");
    }
}
