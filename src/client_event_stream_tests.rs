//! What publishing live events does when the runtime can't take them.
use super::*;
use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use tonic::codegen::{BoxFuture, Service};

#[derive(Clone, Copy)]
enum Answer {
    Refuse(tonic::Code),
    /// Reads one event, then breaks, as a restart in the middle of a batch does.
    BreakAfterOne,
    Hang,
    Accept,
}

/// Answers its calls with `answers` in turn, the last one for good.
#[derive(Clone)]
struct Runtime {
    answers: Vec<Answer>,
    /// The events read in each call.
    calls: Arc<Mutex<Vec<Vec<String>>>>,
}

impl tonic::server::NamedService for Runtime {
    const NAME: &'static str = "api.v1.EngineService";
}

impl tonic::server::ClientStreamingService<EventStreamMessage> for Runtime {
    type Response = crate::pb::EventStreamAck;
    type Future = BoxFuture<tonic::Response<Self::Response>, tonic::Status>;

    fn call(
        &mut self,
        request: tonic::Request<tonic::Streaming<EventStreamMessage>>,
    ) -> Self::Future {
        let runtime = self.clone();
        Box::pin(async move {
            let call = {
                let mut calls = runtime.calls.lock().unwrap();
                calls.push(Vec::new());
                calls.len() - 1
            };
            let answer = runtime.answers[call.min(runtime.answers.len() - 1)];
            match answer {
                Answer::Refuse(code) => return Err(tonic::Status::new(code, "test answer")),
                Answer::Hang => std::future::pending::<()>().await,
                Answer::BreakAfterOne | Answer::Accept => {}
            }
            let mut events = request.into_inner();
            let mut events_received = 0;
            while let Some(event) = events.message().await? {
                events_received += 1;
                runtime.calls.lock().unwrap()[call].push(event.event_type);
                if matches!(answer, Answer::BreakAfterOne) {
                    return Err(tonic::Status::unavailable("restarting"));
                }
            }
            Ok(tonic::Response::new(crate::pb::EventStreamAck {
                success: true,
                events_received,
            }))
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
        let runtime = self.clone();
        Box::pin(async move {
            let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::<
                crate::pb::EventStreamAck,
                EventStreamMessage,
            >::default());
            Ok(grpc.client_streaming(runtime, request).await)
        })
    }
}

/// Publishes two events. Returns the outcome, the events each call read and
/// how long it took.
async fn publish(answers: Vec<Answer>) -> (Result<i64>, Vec<Vec<String>>, Duration) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let runtime = Runtime {
        answers,
        calls: Default::default(),
    };
    let calls = runtime.calls.clone();
    let incoming = async_stream::stream! {
        loop { yield listener.accept().await.map(|(socket, _)| socket); }
    };
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(runtime)
            .serve_with_incoming(incoming)
            .await
            .unwrap();
    });
    let mut client = EngineClient::connect(&endpoint).await.unwrap();
    let event = |event_type: &str| EventStreamMessage {
        project_id: "project".into(),
        run_id: "run".into(),
        event_type: event_type.into(),
        ..Default::default()
    };
    let started = tokio::time::Instant::now();
    let outcome = client
        .stream_events(vec![event("log.info"), event("output.delta")])
        .await;
    let elapsed = started.elapsed();
    server.abort();
    let calls = calls.lock().unwrap().clone();
    (outcome, calls, elapsed)
}

#[tokio::test]
async fn a_temporary_failure_is_retried() {
    for code in [
        tonic::Code::Unavailable,
        tonic::Code::DeadlineExceeded,
        tonic::Code::Cancelled,
    ] {
        let (outcome, calls, _) = publish(vec![
            Answer::Refuse(code),
            Answer::Refuse(code),
            Answer::Accept,
        ])
        .await;
        assert_eq!(outcome.unwrap(), 2, "{code:?}");
        assert_eq!(calls.len(), 3, "{code:?}");
        assert_eq!(calls[2], ["log.info", "output.delta"]);
    }
}

#[tokio::test]
async fn a_batch_that_breaks_partway_is_sent_again_whole() {
    let (outcome, calls, _) = publish(vec![Answer::BreakAfterOne, Answer::Accept]).await;
    assert_eq!(outcome.unwrap(), 2);
    assert_eq!(calls, [vec!["log.info"], vec!["log.info", "output.delta"]]);
}

#[tokio::test]
async fn a_refusal_is_not_retried() {
    for code in [
        tonic::Code::PermissionDenied,
        tonic::Code::FailedPrecondition,
        tonic::Code::InvalidArgument,
    ] {
        let (outcome, calls, _) = publish(vec![Answer::Refuse(code), Answer::Accept]).await;
        assert!(outcome.is_err(), "{code:?}");
        assert_eq!(calls.len(), 1, "{code:?}");
    }
}

#[tokio::test]
async fn retries_end_when_their_time_is_up() {
    for answers in [
        vec![Answer::Refuse(tonic::Code::Unavailable)],
        vec![Answer::Refuse(tonic::Code::Unavailable), Answer::Hang],
    ] {
        let (outcome, calls, elapsed) = publish(answers).await;
        assert!(outcome.is_err());
        assert!(calls.len() > 1);
        assert!(
            elapsed < ENGINE_EVENT_STREAM_RETRY_FOR + Duration::from_secs(2),
            "took {elapsed:?}"
        );
    }
}
