//! What an activation command does while the runtime can't be reached.
use super::*;
use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use tonic::codegen::{BoxFuture, Service};

/// Refuses every call until `back_at`, then answers each with the default
/// response. Keeps the path of every call.
#[derive(Clone)]
struct Runtime {
    back_at: tokio::time::Instant,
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

struct Answer<Req, Resp>(tokio::time::Instant, std::marker::PhantomData<(Req, Resp)>);

impl<Req, Resp: Default + Send + 'static> tonic::server::UnaryService<Req> for Answer<Req, Resp> {
    type Response = Resp;
    type Future = BoxFuture<tonic::Response<Resp>, tonic::Status>;

    fn call(&mut self, _request: tonic::Request<Req>) -> Self::Future {
        let back = tokio::time::Instant::now() >= self.0;
        Box::pin(async move {
            if back {
                Ok(tonic::Response::new(Resp::default()))
            } else {
                Err(tonic::Status::unavailable("no healthy upstream"))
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
        let back_at = self.back_at;
        macro_rules! answer {
            ($request:ty, $response:ty) => {{
                let codec = tonic_prost::ProstCodec::<$response, $request>::default();
                let service = Answer::<$request, $response>(back_at, Default::default());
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
                _ => Ok(tonic::Status::unimplemented("test RPC").into_http()),
            }
        })
    }
}

async fn runtime_back_after(outage: Duration) -> (EngineClient, Runtime) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let runtime = Runtime {
        back_at: tokio::time::Instant::now() + outage,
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
