//! Exercise acknowledged lifecycle writes against the current Engine service.
use super::*;
use crate::pb::{AppendRequest, AppendResponse, Record};
use std::convert::Infallible;
use std::task::{Context, Poll};
use tonic::codegen::{BoxFuture, Service};

struct PendingAppend {
    records: Vec<Record>,
    ack: tokio::sync::oneshot::Sender<std::result::Result<(), tonic::Status>>,
}

#[derive(Clone)]
struct GatedEngine {
    calls: tokio::sync::mpsc::UnboundedSender<PendingAppend>,
    persisted: Arc<std::sync::Mutex<Vec<Record>>>,
    /// Without one, the engine doesn't serve EventStream.
    live: Option<Arc<LiveGate>>,
}

/// Takes each batch of live events once it has a permit for it, or at once if
/// it holds nothing but events whose ID starts with "quick".
struct LiveGate {
    permits: tokio::sync::Semaphore,
    /// The IDs of the events taken, in order.
    taken: std::sync::Mutex<Vec<String>>,
    /// Batches read but not yet taken or given up, and the most there were.
    open: std::sync::Mutex<(usize, usize)>,
    calls: std::sync::atomic::AtomicUsize,
    /// How many of the next calls find no runtime, as at a proxy whose runtime
    /// just stopped.
    unreachable: std::sync::atomic::AtomicUsize,
    /// Take events one by one, as the runtime does: a call that is given up
    /// has shown those before the first it waited at.
    one_by_one: std::sync::atomic::AtomicBool,
}

impl LiveGate {
    fn closed() -> Arc<Self> {
        Arc::new(Self {
            permits: tokio::sync::Semaphore::new(0),
            taken: Default::default(),
            open: Default::default(),
            calls: Default::default(),
            unreachable: Default::default(),
            one_by_one: Default::default(),
        })
    }

    fn open_after(self: &Arc<Self>, wait: Duration) {
        let gate = self.clone();
        tokio::spawn(async move {
            tokio::time::sleep(wait).await;
            gate.permits.add_permits(1_000);
        });
    }

    fn taken(&self) -> Vec<String> {
        self.taken.lock().unwrap().clone()
    }

    fn calls(&self) -> usize {
        self.calls.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn most_open(&self) -> usize {
        self.open.lock().unwrap().1
    }
}

struct OpenBatch(Arc<LiveGate>);

impl OpenBatch {
    fn new(gate: &Arc<LiveGate>) -> Self {
        let mut open = gate.open.lock().unwrap();
        open.0 += 1;
        open.1 = open.1.max(open.0);
        Self(gate.clone())
    }
}

impl Drop for OpenBatch {
    fn drop(&mut self) {
        self.0.open.lock().unwrap().0 -= 1;
    }
}

impl tonic::server::ClientStreamingService<EventStreamMessage> for GatedEngine {
    type Response = crate::pb::EventStreamAck;
    type Future = BoxFuture<tonic::Response<Self::Response>, tonic::Status>;
    fn call(
        &mut self,
        request: tonic::Request<tonic::Streaming<EventStreamMessage>>,
    ) -> Self::Future {
        let gate = self.live.clone().unwrap();
        Box::pin(async move {
            let _open = OpenBatch::new(&gate);
            let order = std::sync::atomic::Ordering::SeqCst;
            gate.calls.fetch_add(1, order);
            let fewer = |left: usize| left.checked_sub(1);
            if gate.unreachable.fetch_update(order, order, fewer).is_ok() {
                return Err(tonic::Status::unavailable("upstream connect error"));
            }
            let one_by_one = gate.one_by_one.load(std::sync::atomic::Ordering::SeqCst);
            let mut events = request.into_inner();
            let mut ids = Vec::new();
            let mut events_received = 0;
            while let Some(event) = events.message().await? {
                events_received += 1;
                if event.trace_id.starts_with("refuse") {
                    return Err(tonic::Status::permission_denied("test refusal"));
                }
                if one_by_one {
                    if !event.trace_id.starts_with("quick") {
                        gate.permits.acquire().await.unwrap().forget();
                    }
                    gate.taken.lock().unwrap().push(event.trace_id);
                } else {
                    ids.push(event.trace_id);
                }
            }
            if !ids.iter().all(|id| id.starts_with("quick")) {
                gate.permits.acquire().await.unwrap().forget();
            }
            gate.taken.lock().unwrap().extend(ids);
            Ok(tonic::Response::new(crate::pb::EventStreamAck {
                success: true,
                events_received,
            }))
        })
    }
}

impl GatedEngine {
    async fn persist(&self, records: Vec<Record>) -> std::result::Result<Vec<u64>, tonic::Status> {
        let (ack, response) = tokio::sync::oneshot::channel();
        self.calls
            .send(PendingAppend {
                records: records.clone(),
                ack,
            })
            .map_err(|_| tonic::Status::cancelled("test closed"))?;
        let outcome = response
            .await
            .map_err(|_| tonic::Status::cancelled("ack dropped"))?;
        let lost_ack = outcome
            .as_ref()
            .is_err_and(|status| status.message() == "lost acknowledgment after commit");
        if !lost_ack {
            outcome.as_ref().map_err(Clone::clone)?;
        }
        let mut persisted = self.persisted.lock().unwrap();
        let offsets = (persisted.len() + 1..=persisted.len() + records.len())
            .map(|offset| offset as u64)
            .collect();
        persisted.extend(records);
        if lost_ack {
            return Err(outcome.unwrap_err());
        }
        Ok(offsets)
    }
}

impl tonic::server::NamedService for GatedEngine {
    const NAME: &'static str = "api.v1.EngineService";
}

impl tonic::server::UnaryService<AppendRequest> for GatedEngine {
    type Response = AppendResponse;
    type Future = BoxFuture<tonic::Response<AppendResponse>, tonic::Status>;
    fn call(&mut self, request: tonic::Request<AppendRequest>) -> Self::Future {
        let engine = self.clone();
        Box::pin(async move {
            let record = request.into_inner().record.unwrap();
            let offsets = engine.persist(vec![record]).await?;
            Ok(tonic::Response::new(AppendResponse {
                offset: offsets[0],
                timestamp_ns: 1,
            }))
        })
    }
}

impl tonic::server::UnaryService<crate::pb::AppendBatchRequest> for GatedEngine {
    type Response = crate::pb::AppendBatchResponse;
    type Future = BoxFuture<tonic::Response<Self::Response>, tonic::Status>;
    fn call(&mut self, request: tonic::Request<crate::pb::AppendBatchRequest>) -> Self::Future {
        let engine = self.clone();
        Box::pin(async move {
            let records = request.into_inner().records;
            let malformed = records
                .iter()
                .any(|record| record.metadata.contains_key("malformed_ack"));
            let mut offsets = engine.persist(records).await?;
            if malformed {
                offsets.truncate(1);
            }
            Ok(tonic::Response::new(crate::pb::AppendBatchResponse {
                written_count: offsets.len() as i32,
                offsets,
            }))
        })
    }
}

impl Service<http::Request<tonic::body::Body>> for GatedEngine {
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
                "/api.v1.EngineService/Append" => {
                    let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::<
                        AppendResponse,
                        AppendRequest,
                    >::default());
                    Ok(grpc.unary(service, request).await)
                }
                "/api.v1.EngineService/AppendBatch" => {
                    let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::<
                        crate::pb::AppendBatchResponse,
                        crate::pb::AppendBatchRequest,
                    >::default());
                    Ok(grpc.unary(service, request).await)
                }
                "/api.v1.EngineService/EventStream" if service.live.is_some() => {
                    let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::<
                        crate::pb::EventStreamAck,
                        EventStreamMessage,
                    >::default());
                    Ok(grpc.client_streaming(service, request).await)
                }
                _ => Ok(tonic::Status::unimplemented("test RPC").into_http()),
            }
        })
    }
}

async fn gated_worker() -> (
    Worker,
    tokio::sync::mpsc::UnboundedReceiver<PendingAppend>,
    Arc<std::sync::Mutex<Vec<Record>>>,
    tokio::task::JoinHandle<()>,
) {
    gated_worker_from(None, None).await
}

/// With `away`, nothing listens at the worker's endpoint until then.
async fn gated_worker_from(
    away: Option<Duration>,
    live: Option<Arc<LiveGate>>,
) -> (
    Worker,
    tokio::sync::mpsc::UnboundedReceiver<PendingAppend>,
    Arc<std::sync::Mutex<Vec<Record>>>,
    tokio::task::JoinHandle<()>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let (calls, receiver) = tokio::sync::mpsc::unbounded_channel();
    let persisted = Arc::new(std::sync::Mutex::new(Vec::new()));
    let engine = GatedEngine {
        calls,
        persisted: persisted.clone(),
        live,
    };
    let address = listener.local_addr().unwrap();
    let listener = away.is_none().then_some(listener);
    let server = tokio::spawn(async move {
        let listener = match listener {
            Some(listener) => listener,
            None => {
                tokio::time::sleep(away.unwrap_or_default()).await;
                tokio::net::TcpListener::bind(address).await.unwrap()
            }
        };
        let incoming = async_stream::stream! {
            loop { yield listener.accept().await.map(|(socket, _)| socket); }
        };
        tonic::transport::Server::builder()
            .add_service(engine)
            .serve_with_incoming(incoming)
            .await
            .unwrap();
    });
    let worker = Worker::new(
        WorkerConfig {
            service_name: "checkpoint-batching".into(),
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
            max_concurrency: Some(32),
        },
        vec![],
        HashMap::from([
            ("project_id".into(), "project".into()),
            ("dispatch_mode".into(), "pull".into()),
        ]),
    );
    (worker, receiver, persisted, server)
}

fn checkpoint(worker: &Worker, run: &str, index: i64) -> tokio::task::JoinHandle<Result<()>> {
    let worker = worker.clone();
    let run = run.to_string();
    tokio::spawn(async move {
        worker
            .emit_checkpoint_sync(
                run,
                "function.started".into(),
                b"{}".to_vec(),
                index,
                HashMap::from([("cid".into(), index.to_string())]),
                index,
                5000,
            )
            .await
    })
}

async fn next_append(
    calls: &mut tokio::sync::mpsc::UnboundedReceiver<PendingAppend>,
) -> PendingAppend {
    tokio::time::timeout(Duration::from_secs(5), calls.recv())
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn concurrent_checkpoints_share_ack_roundtrip() {
    let (worker, mut calls, persisted, server) = gated_worker().await;
    let first = checkpoint(&worker, "run", 0);
    let first_call = next_append(&mut calls).await;
    let remaining: Vec<_> = (1..11).map(|i| checkpoint(&worker, "run", i)).collect();
    tokio::task::yield_now().await;
    assert!(!first.is_finished());
    assert!(remaining.iter().all(|task| !task.is_finished()));
    assert!(calls.try_recv().is_err(), "same-run writes stay ordered");
    first_call.ack.send(Ok(())).unwrap();
    first.await.unwrap().unwrap();
    let batch = next_append(&mut calls).await;
    assert_eq!(
        batch.records.len(),
        10,
        "waiting starts should share one durable batch"
    );
    assert!(
        remaining.iter().all(|task| !task.is_finished()),
        "no caller may pass its own ACK"
    );
    batch.ack.send(Ok(())).unwrap();
    for task in remaining {
        task.await.unwrap().unwrap();
    }
    assert_eq!(persisted.lock().unwrap().len(), 11);
    server.abort();
}

#[tokio::test]
async fn checkpoint_batch_cannot_cross_a_flush_barrier() {
    let (worker, mut calls, _, server) = gated_worker().await;
    let first = checkpoint(&worker, "run", 0);
    let first_call = next_append(&mut calls).await;
    let second = checkpoint(&worker, "run", 1);
    tokio::task::yield_now().await;
    let locks = worker.journal_flush_locks.clone();
    let barrier = tokio::spawn(async move { locks.lock_run("run").await });
    tokio::task::yield_now().await;
    let third = checkpoint(&worker, "run", 2);
    tokio::task::yield_now().await;
    first_call.ack.send(Ok(())).unwrap();
    first.await.unwrap().unwrap();
    let second_call = next_append(&mut calls).await;
    assert_eq!(second_call.records.len(), 1);
    assert_eq!(second_call.records[0].correlation_id, "1");
    second_call.ack.send(Ok(())).unwrap();
    second.await.unwrap().unwrap();
    let guard = barrier.await.unwrap();
    assert!(
        calls.try_recv().is_err(),
        "later checkpoint overtook the flush barrier"
    );
    drop(guard);
    let third_call = next_append(&mut calls).await;
    assert_eq!(third_call.records[0].correlation_id, "2");
    third_call.ack.send(Ok(())).unwrap();
    third.await.unwrap().unwrap();
    server.abort();
}

#[tokio::test]
async fn cancelled_checkpoint_settles_before_later_writes() {
    let (worker, mut calls, persisted, server) = gated_worker().await;
    let first = checkpoint(&worker, "run", 0);
    let first_call = next_append(&mut calls).await;
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    let later = checkpoint(&worker, "run", 1);
    tokio::task::yield_now().await;
    assert!(calls.try_recv().is_err());
    first_call.ack.send(Ok(())).unwrap();
    let later_call = next_append(&mut calls).await;
    later_call.ack.send(Ok(())).unwrap();
    later.await.unwrap().unwrap();
    assert_eq!(
        persisted
            .lock()
            .unwrap()
            .iter()
            .map(|r| r.correlation_id.as_str())
            .collect::<Vec<_>>(),
        ["0", "1"]
    );
    server.abort();
}

#[tokio::test]
async fn cancelled_queued_checkpoint_is_not_sent() {
    let (worker, mut calls, persisted, server) = gated_worker().await;
    let first = checkpoint(&worker, "run", 0);
    let first_call = next_append(&mut calls).await;
    let cancelled = checkpoint(&worker, "run", 1);
    tokio::task::yield_now().await;
    cancelled.abort();
    assert!(cancelled.await.unwrap_err().is_cancelled());
    let later = checkpoint(&worker, "run", 2);
    tokio::task::yield_now().await;
    first_call.ack.send(Ok(())).unwrap();
    first.await.unwrap().unwrap();
    let call = next_append(&mut calls).await;
    assert_eq!(call.records.len(), 1);
    assert_eq!(call.records[0].correlation_id, "2");
    call.ack.send(Ok(())).unwrap();
    later.await.unwrap().unwrap();
    assert_eq!(persisted.lock().unwrap().len(), 2);
    server.abort();
}

#[tokio::test]
async fn other_runs_progress_while_checkpoint_ack_is_pending() {
    let (worker, mut calls, _, server) = gated_worker().await;
    let first = checkpoint(&worker, "run-a", 0);
    let first_call = next_append(&mut calls).await;
    let second = checkpoint(&worker, "run-b", 1);
    let second_call = next_append(&mut calls).await;
    assert_eq!(second_call.records[0].run_id, "run-b");
    second_call.ack.send(Ok(())).unwrap();
    second.await.unwrap().unwrap();
    assert!(!first.is_finished());
    first_call.ack.send(Ok(())).unwrap();
    first.await.unwrap().unwrap();
    server.abort();
}

#[tokio::test]
async fn rejected_batch_reports_status_to_every_waiter() {
    let (worker, mut calls, persisted, server) = gated_worker().await;
    let first = checkpoint(&worker, "run", 0);
    let first_call = next_append(&mut calls).await;
    let tasks: Vec<_> = (1..4).map(|i| checkpoint(&worker, "run", i)).collect();
    tokio::task::yield_now().await;
    first_call.ack.send(Ok(())).unwrap();
    first.await.unwrap().unwrap();
    let batch = next_append(&mut calls).await;
    assert_eq!(batch.records.len(), 3);
    batch
        .ack
        .send(Err(tonic::Status::failed_precondition(
            "stale execution authority",
        )))
        .unwrap();
    for task in tasks {
        let error = task.await.unwrap().unwrap_err();
        let SdkError::Rejected { ref status, .. } = error else {
            panic!("lost Engine error type: {error:?}");
        };
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        assert!(!error.to_string().contains("Connection error"), "{error}");
    }
    assert_eq!(persisted.lock().unwrap().len(), 1);
    server.abort();
}

#[tokio::test]
async fn rejected_checkpoint_is_a_rejection_and_is_not_retried() {
    let (worker, mut calls, persisted, server) = gated_worker().await;
    let task = checkpoint(&worker, "run", 0);
    next_append(&mut calls)
        .await
        .ack
        .send(Err(tonic::Status::invalid_argument("event_data too large")))
        .unwrap();
    let error = task.await.unwrap().unwrap_err();
    assert_eq!(
        error.to_string(),
        "Engine Append rejected by the runtime (InvalidArgument): event_data too large"
    );
    assert_eq!(error.code(), crate::error::ErrorCode::InvalidInput);
    assert!(!error.is_retryable());
    // Longer than the engine client's first retry delay.
    assert!(
        tokio::time::timeout(Duration::from_millis(300), calls.recv())
            .await
            .is_err(),
        "a rejected append was sent again"
    );
    // The run can still checkpoint afterwards.
    let later = checkpoint(&worker, "run", 1);
    next_append(&mut calls).await.ack.send(Ok(())).unwrap();
    later.await.unwrap().unwrap();
    assert_eq!(persisted.lock().unwrap().len(), 1);
    server.abort();
}

#[tokio::test]
async fn unavailable_checkpoint_is_retried_as_a_connection_error() {
    let (worker, mut calls, persisted, server) = gated_worker().await;
    let task = checkpoint(&worker, "run", 0);
    next_append(&mut calls)
        .await
        .ack
        .send(Err(tonic::Status::unavailable("upstream connect error")))
        .unwrap();
    next_append(&mut calls).await.ack.send(Ok(())).unwrap();
    task.await.unwrap().unwrap();
    assert_eq!(persisted.lock().unwrap().len(), 1);
    server.abort();
}

#[tokio::test]
async fn queued_prefix_is_acknowledged_before_checkpoint() {
    let (worker, mut calls, persisted, server) = gated_worker().await;
    let mut older =
        JournalEventMessage::new("run".into(), "function.started".into(), b"{}".to_vec());
    older.correlation_id = "older".into();
    worker.journal_queue.push(older).unwrap();
    let later = checkpoint(&worker, "run", 1);
    let prefix = next_append(&mut calls).await;
    assert_eq!(prefix.records[0].correlation_id, "older");
    assert!(!later.is_finished());
    assert!(calls.try_recv().is_err());
    prefix.ack.send(Ok(())).unwrap();
    let checkpoint_call = next_append(&mut calls).await;
    assert_eq!(checkpoint_call.records[0].correlation_id, "1");
    checkpoint_call.ack.send(Ok(())).unwrap();
    later.await.unwrap().unwrap();
    assert_eq!(persisted.lock().unwrap().len(), 2);
    server.abort();
}

#[tokio::test]
async fn optional_logs_do_not_require_transport_ack_before_activation() {
    let (worker, mut calls, persisted, server) = gated_worker().await;
    let (logs, receiver) = flume::bounded(2);
    *worker.event_stream_tx.lock().unwrap() = Some(logs);
    worker
        .queue_event(JournalEventMessage::new(
            "run".into(),
            "log.debug".into(),
            b"diagnostic".to_vec(),
        ))
        .unwrap();

    worker
        .flush_run_events_before_durable_write("run")
        .await
        .expect("optional log delivery must not become an activation prerequisite");
    let log = receiver
        .try_recv()
        .expect("logs remain available to the live stream");
    assert_eq!(log.event_type, "log.debug");
    assert_eq!(log.data, b"diagnostic");
    assert_eq!(log.run_id, "run");
    assert_eq!(log.project_id, "project");
    assert!(persisted.lock().unwrap().is_empty());
    assert!(calls.try_recv().is_err());
    server.abort();
}

#[tokio::test]
async fn full_log_stream_does_not_block_checkpoint_or_its_ack() {
    let (worker, mut calls, persisted, server) = gated_worker().await;
    let (logs, receiver) = flume::bounded(1);
    *worker.event_stream_tx.lock().unwrap() = Some(logs);
    for message in ["first", "overflow"] {
        worker
            .queue_event(JournalEventMessage::new(
                "run".into(),
                "log.info".into(),
                message.as_bytes().to_vec(),
            ))
            .unwrap();
    }
    let boundary = checkpoint(&worker, "run", 1);
    let append = next_append(&mut calls).await;
    assert_eq!(append.records[0].event_type, "function.started");
    assert!(
        !boundary.is_finished(),
        "checkpoint still waits for its own durability ACK"
    );
    append.ack.send(Ok(())).unwrap();
    boundary.await.unwrap().unwrap();
    assert_eq!(persisted.lock().unwrap().len(), 1);
    assert_eq!(receiver.len(), 1, "diagnostic transport stays bounded");
    assert_eq!(worker.journal_queue.metrics().events_dropped, 1);
    server.abort();
}

#[tokio::test]
async fn explicit_streaming_logs_retain_the_ordered_prefix() {
    for run in ["run", "run:0"] {
        let (worker, mut calls, _, server) = gated_worker().await;
        worker
            .streaming_runs
            .lock()
            .unwrap()
            .insert("run".into(), true);
        let (logs, receiver) = flume::bounded(2);
        *worker.event_stream_tx.lock().unwrap() = Some(logs);
        worker
            .queue_event(JournalEventMessage::new(
                run.into(),
                "log.info".into(),
                b"ordered".to_vec(),
            ))
            .unwrap();
        assert!(
            receiver.is_empty(),
            "streamed logs must not overtake queued output"
        );
        assert!(worker.journal_queue.contains_run(run));
        assert!(
            worker
                .flush_run_events_before_durable_write(run)
                .await
                .is_err(),
            "an unavailable ordered stream must still block the following durable operation"
        );
        assert!(
            worker.journal_queue.contains_run(run),
            "unacknowledged prefix is retained"
        );
        assert!(calls.try_recv().is_err());
        server.abort();
    }
}

#[tokio::test]
async fn unavailable_log_stream_does_not_poison_other_runs_or_durable_prefixes() {
    let (worker, mut calls, _, server) = gated_worker().await;
    let (logs, receiver) = flume::bounded(1);
    drop(receiver);
    *worker.event_stream_tx.lock().unwrap() = Some(logs);
    for run in ["run-a", "run-b"] {
        worker
            .queue_event(JournalEventMessage::new(
                run.into(),
                "log.error".into(),
                b"observational".to_vec(),
            ))
            .unwrap();
    }
    let prefix =
        JournalEventMessage::new("run-a".into(), "workflow.started".into(), b"{}".to_vec());
    worker.queue_event(prefix).unwrap();
    let flushing = {
        let worker = worker.clone();
        tokio::spawn(async move { worker.flush_run_events_before_durable_write("run-a").await })
    };
    let pending = next_append(&mut calls).await;
    assert_eq!(pending.records[0].event_type, "workflow.started");
    assert!(
        !flushing.is_finished(),
        "durable prefix still needs its ACK"
    );
    worker
        .flush_run_events_before_durable_write("run-b")
        .await
        .unwrap();
    pending.ack.send(Ok(())).unwrap();
    flushing.await.unwrap().unwrap();
    assert_eq!(worker.journal_queue.metrics().events_dropped, 2);
    server.abort();
}

#[tokio::test]
async fn explicitly_durable_log_records_keep_their_ack_barrier() {
    let (worker, mut calls, persisted, server) = gated_worker().await;
    worker
        .queue_checkpoint(
            "run".into(),
            "log.info".into(),
            b"durable record".to_vec(),
            0,
            HashMap::new(),
            1,
            "log-record".into(),
            String::new(),
        )
        .unwrap();
    let flushing = {
        let worker = worker.clone();
        tokio::spawn(async move { worker.flush_run_events_before_durable_write("run").await })
    };
    let pending = next_append(&mut calls).await;
    assert_eq!(pending.records[0].event_type, "log.info");
    assert!(
        !flushing.is_finished(),
        "durability is independent of event name"
    );
    pending.ack.send(Ok(())).unwrap();
    flushing.await.unwrap().unwrap();
    assert_eq!(persisted.lock().unwrap().len(), 1);
    server.abort();
}

#[tokio::test]
async fn checkpoint_timeout_fails_all_waiters_and_blocks_later_boundaries() {
    let (worker, mut calls, _, server) = gated_worker().await;
    let first = checkpoint(&worker, "run", 0);
    let first_call = next_append(&mut calls).await;
    let mut tasks = Vec::new();
    for index in 1..4 {
        let worker = worker.clone();
        tasks.push(tokio::spawn(async move {
            worker
                .emit_checkpoint_sync(
                    "run".into(),
                    "function.started".into(),
                    b"{}".to_vec(),
                    index,
                    HashMap::from([("cid".into(), index.to_string())]),
                    index,
                    20,
                )
                .await
        }));
    }
    tokio::task::yield_now().await;
    first_call.ack.send(Ok(())).unwrap();
    first.await.unwrap().unwrap();
    let batch = next_append(&mut calls).await;
    assert_eq!(batch.records.len(), 3);
    for task in tasks {
        assert!(matches!(
            task.await.unwrap().unwrap_err(),
            SdkError::Timeout { .. }
        ));
    }
    assert!(checkpoint(&worker, "run", 4).await.unwrap().is_err());
    assert!(worker
        .flush_run_events_before_durable_write("run")
        .await
        .is_err());
    assert!(worker
        .emit_checkpoint_batch(vec![(
            "run".into(),
            "run.completed".into(),
            b"{}".to_vec(),
            5,
            HashMap::new(),
            5
        )])
        .await
        .is_err());
    assert!(calls.try_recv().is_err());
    drop(batch);
    server.abort();
}

#[tokio::test]
async fn checkpoints_with_different_authority_are_not_combined() {
    let (worker, mut calls, _, server) = gated_worker().await;
    let first = checkpoint(&worker, "run", 0);
    let first_call = next_append(&mut calls).await;
    let mut tasks = Vec::new();
    for authority in ["lease-a", "lease-b"] {
        let worker = worker.clone();
        tasks.push(tokio::spawn(async move {
            worker
                .emit_checkpoint_sync(
                    "run".into(),
                    "function.started".into(),
                    b"{}".to_vec(),
                    1,
                    HashMap::from([("lease_id".into(), authority.into())]),
                    1,
                    5000,
                )
                .await
        }));
    }
    tokio::task::yield_now().await;
    first_call.ack.send(Ok(())).unwrap();
    first.await.unwrap().unwrap();
    for authority in ["lease-a", "lease-b"] {
        let call = next_append(&mut calls).await;
        assert_eq!(call.records.len(), 1);
        assert_eq!(call.records[0].metadata.get("lease_id").unwrap(), authority);
        call.ack.send(Ok(())).unwrap();
    }
    for task in tasks {
        task.await.unwrap().unwrap();
    }
    server.abort();
}

#[tokio::test]
async fn malformed_batch_ack_never_releases_waiters_or_later_writes() {
    let (worker, mut calls, persisted, server) = gated_worker().await;
    let first = checkpoint(&worker, "run", 0);
    let first_call = next_append(&mut calls).await;
    let mut tasks = Vec::new();
    for index in 1..4 {
        let worker = worker.clone();
        tasks.push(tokio::spawn(async move {
            worker
                .emit_checkpoint_sync(
                    "run".into(),
                    "function.started".into(),
                    b"{}".to_vec(),
                    index,
                    HashMap::from([("malformed_ack".into(), "true".into())]),
                    index,
                    5000,
                )
                .await
        }));
    }
    tokio::task::yield_now().await;
    first_call.ack.send(Ok(())).unwrap();
    first.await.unwrap().unwrap();
    let batch = next_append(&mut calls).await;
    assert_eq!(batch.records.len(), 3);
    batch.ack.send(Ok(())).unwrap();
    for task in tasks {
        let error = task.await.unwrap().unwrap_err();
        assert!(error.to_string().contains("cardinality mismatch"));
    }
    assert_eq!(
        persisted.lock().unwrap().len(),
        4,
        "bad ACK does not establish that storage rejected the write"
    );
    assert!(worker
        .flush_run_events_before_durable_write("run")
        .await
        .is_err());
    server.abort();
}

#[tokio::test]
async fn cancelled_waiter_does_not_abandon_shared_batch() {
    let (worker, mut calls, persisted, server) = gated_worker().await;
    let first = checkpoint(&worker, "run", 0);
    let first_call = next_append(&mut calls).await;
    let cancelled = checkpoint(&worker, "run", 1);
    let survivor = checkpoint(&worker, "run", 2);
    tokio::task::yield_now().await;
    first_call.ack.send(Ok(())).unwrap();
    first.await.unwrap().unwrap();
    let batch = next_append(&mut calls).await;
    assert_eq!(batch.records.len(), 2);
    cancelled.abort();
    assert!(cancelled.await.unwrap_err().is_cancelled());
    let later = checkpoint(&worker, "run", 3);
    tokio::task::yield_now().await;
    assert!(!survivor.is_finished());
    assert!(calls.try_recv().is_err());
    batch.ack.send(Ok(())).unwrap();
    survivor.await.unwrap().unwrap();
    let final_call = next_append(&mut calls).await;
    final_call.ack.send(Ok(())).unwrap();
    later.await.unwrap().unwrap();
    assert_eq!(persisted.lock().unwrap().len(), 4);
    server.abort();
}

#[tokio::test]
async fn checkpoint_batches_obey_the_configured_record_limit() {
    let (mut worker, mut calls, _, server) = gated_worker().await;
    worker.journal_queue = JournalEventQueue::new(JournalQueueConfig {
        batch_size: 2,
        ..Default::default()
    });
    let first = checkpoint(&worker, "run", 0);
    let first_call = next_append(&mut calls).await;
    let tasks: Vec<_> = (1..6).map(|i| checkpoint(&worker, "run", i)).collect();
    tokio::task::yield_now().await;
    first_call.ack.send(Ok(())).unwrap();
    first.await.unwrap().unwrap();
    for expected in [2, 2, 1] {
        let batch = next_append(&mut calls).await;
        assert_eq!(batch.records.len(), expected);
        batch.ack.send(Ok(())).unwrap();
    }
    for task in tasks {
        task.await.unwrap().unwrap();
    }
    server.abort();
}

#[tokio::test]
async fn prefix_flush_rejection_never_acknowledges_the_waiting_checkpoint() {
    let (worker, mut calls, persisted, server) = gated_worker().await;
    worker
        .journal_queue
        .push(JournalEventMessage::new(
            "run".into(),
            "function.started".into(),
            b"{}".to_vec(),
        ))
        .unwrap();
    let first = checkpoint(&worker, "run", 1);
    let prefix = next_append(&mut calls).await;
    let second = checkpoint(&worker, "run", 2);
    tokio::task::yield_now().await;
    prefix
        .ack
        .send(Err(tonic::Status::failed_precondition("prefix rejected")))
        .unwrap();
    assert!(first
        .await
        .unwrap()
        .unwrap_err()
        .to_string()
        .contains("prefix rejected"));
    // A known rejection contains no uncertain write. The later independent
    // checkpoint may proceed, but cannot be acknowledged before its own RPC.
    let later = next_append(&mut calls).await;
    assert!(!second.is_finished());
    later.ack.send(Ok(())).unwrap();
    second.await.unwrap().unwrap();
    assert_eq!(persisted.lock().unwrap().len(), 1);
    server.abort();
}

#[tokio::test]
async fn lost_batch_ack_retries_identical_records_before_later_writes() {
    let (worker, mut calls, persisted, server) = gated_worker().await;
    let first = checkpoint(&worker, "run", 0);
    let first_call = next_append(&mut calls).await;
    let tasks: Vec<_> = (1..4).map(|i| checkpoint(&worker, "run", i)).collect();
    tokio::task::yield_now().await;
    first_call.ack.send(Ok(())).unwrap();
    first.await.unwrap().unwrap();
    let batch = next_append(&mut calls).await;
    let original = batch.records.clone();
    batch
        .ack
        .send(Err(tonic::Status::unavailable(
            "lost acknowledgment after commit",
        )))
        .unwrap();
    let later = checkpoint(&worker, "run", 4);
    let retry = next_append(&mut calls).await;
    assert_eq!(
        retry.records, original,
        "retry must retain every record's identity and payload"
    );
    assert!(tasks.iter().all(|task| !task.is_finished()));
    assert!(!later.is_finished());
    assert_eq!(
        persisted.lock().unwrap().len(),
        4,
        "first attempt committed despite its lost ACK"
    );
    retry.ack.send(Ok(())).unwrap();
    for task in tasks {
        task.await.unwrap().unwrap();
    }
    let final_call = next_append(&mut calls).await;
    assert_eq!(final_call.records.len(), 1);
    assert_eq!(final_call.records[0].correlation_id, "4");
    final_call.ack.send(Ok(())).unwrap();
    later.await.unwrap().unwrap();
    // Lifecycle record deduplication belongs to the engine. This transport
    // test deliberately records both attempts; it does not promise exactly-once effects.
    server.abort();
}

#[tokio::test]
async fn full_checkpoint_queue_rejects_without_dropping_accepted_writes() {
    let (mut worker, mut calls, persisted, server) = gated_worker().await;
    worker.journal_flush_locks = RunFlushLocks::with_capacity(2);
    let first = checkpoint(&worker, "run", 0);
    let first_call = next_append(&mut calls).await;
    let second = checkpoint(&worker, "run", 1);
    tokio::task::yield_now().await;
    let overflow = checkpoint(&worker, "run", 2).await.unwrap().unwrap_err();
    assert_eq!(overflow.code(), crate::error::ErrorCode::ResourceExhausted);
    assert!(!first.is_finished());
    assert!(!second.is_finished());
    first_call.ack.send(Ok(())).unwrap();
    first.await.unwrap().unwrap();
    let second_call = next_append(&mut calls).await;
    second_call.ack.send(Ok(())).unwrap();
    second.await.unwrap().unwrap();
    let fresh = checkpoint(&worker, "other-run", 3);
    let fresh_call = next_append(&mut calls).await;
    fresh_call.ack.send(Ok(())).unwrap();
    fresh.await.unwrap().unwrap();
    assert_eq!(persisted.lock().unwrap().len(), 3);
    server.abort();
}

#[tokio::test]
async fn large_records_remain_individual_and_keep_their_payloads() {
    let (worker, mut calls, persisted, server) = gated_worker().await;
    let first = checkpoint(&worker, "run", 0);
    let first_call = next_append(&mut calls).await;
    let payload = serde_json::to_vec(&serde_json::json!({"payload": "x".repeat(600_000)})).unwrap();
    let mut tasks = Vec::new();
    for index in 1..4 {
        let worker = worker.clone();
        let payload = payload.clone();
        tasks.push(tokio::spawn(async move {
            worker
                .emit_checkpoint_sync(
                    "run".into(),
                    "function.started".into(),
                    payload,
                    index,
                    HashMap::new(),
                    index,
                    5000,
                )
                .await
        }));
    }
    tokio::task::yield_now().await;
    first_call.ack.send(Ok(())).unwrap();
    first.await.unwrap().unwrap();
    for _ in 0..3 {
        let call = next_append(&mut calls).await;
        assert_eq!(call.records.len(), 1);
        assert_eq!(call.records[0].data, payload);
        call.ack.send(Ok(())).unwrap();
    }
    for task in tasks {
        task.await.unwrap().unwrap();
    }
    assert_eq!(persisted.lock().unwrap().len(), 4);
    server.abort();
}

#[tokio::test]
async fn run_completion_keeps_its_own_ack_barrier_after_function_batch() {
    let (worker, mut calls, persisted, server) = gated_worker().await;
    let first = checkpoint(&worker, "run", 0);
    let first_call = next_append(&mut calls).await;
    let tasks: Vec<_> = (1..3).map(|i| checkpoint(&worker, "run", i)).collect();
    let terminal_worker = worker.clone();
    let terminal = tokio::spawn(async move {
        terminal_worker
            .emit_checkpoint_sync(
                "run".into(),
                "run.completed".into(),
                b"{}".to_vec(),
                3,
                HashMap::new(),
                3,
                5000,
            )
            .await
    });
    tokio::task::yield_now().await;
    first_call.ack.send(Ok(())).unwrap();
    first.await.unwrap().unwrap();
    let batch = next_append(&mut calls).await;
    assert_eq!(batch.records.len(), 2);
    assert!(!terminal.is_finished());
    batch.ack.send(Ok(())).unwrap();
    for task in tasks {
        task.await.unwrap().unwrap();
    }
    let completion = next_append(&mut calls).await;
    assert_eq!(completion.records.len(), 1);
    assert_eq!(completion.records[0].event_type, "run.completed");
    assert!(!terminal.is_finished());
    completion.ack.send(Ok(())).unwrap();
    terminal.await.unwrap().unwrap();
    assert_eq!(
        persisted.lock().unwrap().last().unwrap().event_type,
        "run.completed"
    );
    server.abort();
}

#[tokio::test]
async fn acknowledged_checkpoint_preserves_subtenant_and_event_identity() {
    let (worker, mut calls, _, server) = gated_worker().await;
    let task = tokio::spawn(async move {
        worker
            .emit_checkpoint_sync(
                "run".into(),
                "function.started".into(),
                b"{\"event_id\":\"event\"}".to_vec(),
                7,
                HashMap::from([
                    ("tenant_id".into(), "customer".into()),
                    ("correlation_id".into(), "child".into()),
                    ("parent_correlation_id".into(), "parent".into()),
                    ("lease_id".into(), "lease".into()),
                ]),
                123,
                5000,
            )
            .await
    });
    let call = next_append(&mut calls).await;
    let record = &call.records[0];
    assert_eq!(record.project_id, "project");
    assert_eq!(
        record.metadata.get("tenant_id").map(String::as_str),
        Some("customer")
    );
    assert_eq!(
        record.metadata.get("lease_id").map(String::as_str),
        Some("lease")
    );
    assert_eq!(record.correlation_id, "child");
    assert_eq!(record.parent_event_id, "parent");
    assert_eq!(record.timestamp_ns, 123);
    assert_eq!(record.data, b"{\"event_id\":\"event\"}");
    call.ack.send(Ok(())).unwrap();
    task.await.unwrap().unwrap();
    server.abort();
}

#[tokio::test]
async fn uncertain_push_checkpoint_stops_lease_renewal_without_masking_timeout() {
    let (mut worker, mut calls, _, server) = gated_worker().await;
    worker
        .metadata
        .insert("dispatch_mode".into(), "push".into());
    let client = WorkerCoordinatorClient::connect(worker.config.coordinator_endpoint.clone())
        .await
        .unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel();
    worker
        .lease_renewal_stops
        .lock()
        .unwrap()
        .insert("run".into(), stop);
    let cancelled = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let cancelled_by_hook = cancelled.clone();
    worker.set_cancel_hook(move |_| {
        cancelled_by_hook.store(true, std::sync::atomic::Ordering::SeqCst);
    });
    let renewal = spawn_active_lease_renewal(
        client,
        ActiveLeaseAuthority {
            worker_id: "worker".into(),
            project_id: "project".into(),
            deployment_id: "deployment".into(),
            run_id: "run".into(),
            lease_id: "lease".into(),
            attempt: 0,
            lease_timeout_ms: 60_000,
            lease_expires_at_ms: current_time_ms() + 60_000,
            session: ActiveLeaseSession::Push,
        },
        worker.attempts.clone(),
        worker.cancel_hook.clone(),
        stopped,
    )
    .unwrap();
    let emitter = worker.clone();
    let checkpoint = tokio::spawn(async move {
        emitter
            .emit_checkpoint_sync(
                "run:child".into(),
                "function.started".into(),
                b"{}".to_vec(),
                1,
                HashMap::new(),
                1,
                20,
            )
            .await
    });
    let pending = next_append(&mut calls).await;
    assert!(matches!(
        checkpoint.await.unwrap().unwrap_err(),
        SdkError::Timeout { .. }
    ));
    assert!(
        !cancelled.load(std::sync::atomic::Ordering::SeqCst),
        "original checkpoint failure must reach its waiter"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(200), renewal)
            .await
            .is_ok(),
        "revoked push execution must stop renewing so its lease can expire for recovery"
    );
    assert!(!worker
        .lease_renewal_stops
        .lock()
        .unwrap()
        .contains_key("run"));
    drop(pending);
    server.abort();
}

#[derive(Clone, Default)]
struct RecordingEngine(Arc<std::sync::Mutex<Vec<Record>>>);

impl tonic::server::NamedService for RecordingEngine {
    const NAME: &'static str = "api.v1.EngineService";
}

impl tonic::server::UnaryService<AppendRequest> for RecordingEngine {
    type Response = AppendResponse;
    type Future = BoxFuture<tonic::Response<AppendResponse>, tonic::Status>;

    fn call(&mut self, request: tonic::Request<AppendRequest>) -> Self::Future {
        let records = self.0.clone();
        Box::pin(async move {
            let record = request
                .into_inner()
                .record
                .ok_or_else(|| tonic::Status::invalid_argument("missing record"))?;
            let mut records = records.lock().unwrap();
            records.push(record);
            Ok(tonic::Response::new(AppendResponse {
                offset: records.len() as u64,
                timestamp_ns: 1,
            }))
        })
    }
}

impl Service<http::Request<tonic::body::Body>> for RecordingEngine {
    type Response = http::Response<tonic::body::Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<tonic::body::Body>) -> Self::Future {
        let service = self.clone();
        Box::pin(async move {
            if request.uri().path() != "/api.v1.EngineService/Append" {
                return Ok(
                    tonic::Status::unimplemented("only current Engine Append is supported")
                        .into_http(),
                );
            }
            let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::default());
            Ok(grpc.unary(service, request).await)
        })
    }
}

#[tokio::test]
async fn lifecycle_checkpoints_use_current_engine_when_endpoint_is_derived() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let engine = RecordingEngine::default();
    let records = engine.0.clone();
    let incoming = async_stream::stream! {
        loop {
            yield listener.accept().await.map(|(socket, _)| socket);
        }
    };
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(engine)
            .serve_with_incoming(incoming)
            .await
            .unwrap();
    });
    let config = WorkerConfig {
        service_name: "checkpoint-contract".into(),
        service_version: "test".into(),
        service_type: "standalone".into(),
        worker_id: "worker".into(),
        coordinator_endpoint: endpoint.clone(),
        ee_endpoint: "http://127.0.0.1:1".into(), // A deprecated fallback cannot succeed.
        max_retries: 0,
        engine_endpoint: resolve_engine_endpoint(None, &endpoint),
        tool_policy_v1: false,
        resume_state_by_reference_v1: false,
        step_scoped_questions_v1: false,
        activation_replay_evidence_v1: false,
        injected_faults_v1: false,
        max_concurrency: Some(1),
    };
    let worker = Worker::new(
        config,
        vec![],
        HashMap::from([("project_id".into(), "project".into())]),
    );
    let events = [
        "run.started",
        "workflow.step.started",
        "workflow.step.completed",
        "run.completed",
    ];
    tokio::time::timeout(Duration::from_secs(5), async {
        for (sequence, event) in events.iter().enumerate() {
            worker
                .emit_checkpoint_sync(
                    "run".into(),
                    (*event).into(),
                    b"{}".to_vec(),
                    sequence as i64,
                    HashMap::new(),
                    1,
                    1000,
                )
                .await
                .unwrap();
        }
    })
    .await
    .unwrap();
    server.abort();
    let records = records.lock().unwrap();
    assert_eq!(
        records
            .iter()
            .map(|record| record.event_type.as_str())
            .collect::<Vec<_>>(),
        events
    );
    assert!(records
        .iter()
        .all(|record| record.run_id == "run" && record.project_id == "project"));
}

/// Takes every step write, and keeps how many events were recorded before it.
struct StepWrites {
    persisted: Arc<std::sync::Mutex<Vec<Record>>>,
    events_before: std::sync::Mutex<Vec<usize>>,
}

#[async_trait::async_trait]
impl crate::activation_writes::ActivationWriteTransport for StepWrites {
    async fn write_activations(
        &self,
        request: crate::pb::WriteActivationsRequest,
    ) -> std::result::Result<crate::pb::WriteActivationsResponse, tonic::Status> {
        let recorded = self.persisted.lock().unwrap().len();
        self.events_before.lock().unwrap().push(recorded);
        let written = crate::pb::ActivationWriteResult {
            outcome: crate::pb::ActivationWriteOutcome::Written as i32,
            ..Default::default()
        };
        Ok(crate::pb::WriteActivationsResponse {
            runs: request
                .runs
                .iter()
                .map(|run| crate::pb::RunActivationWriteResults {
                    run_id: run.run_id.clone(),
                    writes: vec![written.clone(); run.writes.len()],
                })
                .collect(),
        })
    }
}

struct StepRun {
    worker: Worker,
    queue: ActivationWriteQueue,
    writes: Arc<StepWrites>,
}

impl StepRun {
    fn new(worker: &Worker, persisted: &Arc<std::sync::Mutex<Vec<Record>>>) -> Self {
        worker.attempts.grant("run", "lease");
        let writes = Arc::new(StepWrites {
            persisted: persisted.clone(),
            events_before: Default::default(),
        });
        Self {
            worker: worker.clone(),
            queue: ActivationWriteQueue::new(writes.clone()),
            writes,
        }
    }

    fn emit(&self, event_type: &str, id: &str) {
        let mut event = JournalEventMessage::new("run".into(), event_type.into(), b"{}".to_vec());
        event.correlation_id = id.into();
        event.metadata = HashMap::from([("lease_id".into(), "lease".into())]);
        self.worker.journal_queue.push(event).unwrap();
    }

    fn write_step(&self) -> tokio::task::JoinHandle<Result<ActivationWriteReply>> {
        let (worker, queue) = (self.worker.clone(), self.queue.clone());
        tokio::spawn(async move {
            let scope = RunWriteScope {
                worker_session_id: "session".into(),
                project_id: "project".into(),
                run_id: "run".into(),
                run_authority: b"authority".to_vec(),
                lease_authority: b"lease".to_vec(),
            };
            let write = ActivationWrite {
                attempt: 1,
                ..Default::default()
            };
            worker.write_step(&queue, scope, write).await
        })
    }

    fn sent(&self) -> Vec<usize> {
        self.writes.events_before.lock().unwrap().clone()
    }

    fn queued(&self) -> Vec<String> {
        self.worker
            .journal_queue
            .drain_run_events("run")
            .into_iter()
            .map(|event| event.correlation_id)
            .collect()
    }
}

fn assert_attempt_over(error: SdkError) {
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
}

fn ids(records: &[Record]) -> Vec<&str> {
    records.iter().map(|r| r.correlation_id.as_str()).collect()
}

#[tokio::test]
async fn a_step_waits_for_a_runtime_that_is_away_and_keeps_its_events() {
    let (worker, mut calls, persisted, server) =
        gated_worker_from(Some(Duration::from_millis(1_500)), None).await;
    let run = StepRun::new(&worker, &persisted);
    for id in ["1", "2", "3"] {
        run.emit("workflow.note", id);
    }
    let step = run.write_step();
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert!(!step.is_finished(), "the step says nothing yet");
    assert!(run.sent().is_empty());

    let append = next_append(&mut calls).await;
    append.ack.send(Ok(())).unwrap();
    step.await.unwrap().unwrap();
    assert_eq!(ids(&persisted.lock().unwrap()), ["1", "2", "3"]);
    assert_eq!(run.sent(), [3], "the events are recorded before the step");
    server.abort();
}

#[tokio::test]
async fn a_stopped_attempt_puts_its_events_back_in_order() {
    let (worker, mut calls, persisted, server) = gated_worker().await;
    let run = StepRun::new(&worker, &persisted);
    run.emit("workflow.note", "1");
    run.emit("workflow.note", "2");
    let step = run.write_step();
    let _unanswered = next_append(&mut calls).await;
    run.emit("workflow.note", "3");
    run.queue.stop_attempt("run", b"lease");

    let error = tokio::time::timeout(Duration::from_secs(1), step)
        .await
        .expect("the step stops at once")
        .unwrap()
        .unwrap_err();
    assert_attempt_over(error);
    assert_eq!(run.queued(), ["1", "2", "3"]);
    assert!(run.sent().is_empty());
    server.abort();
}

#[tokio::test]
async fn a_step_of_a_lost_run_ends_its_attempt() {
    let (worker, mut calls, persisted, server) = gated_worker().await;
    let run = StepRun::new(&worker, &persisted);
    run.emit("workflow.note", "1");
    worker.attempts.revoke("run", "lease");
    assert_attempt_over(run.write_step().await.unwrap().unwrap_err());
    assert!(calls.try_recv().is_err());

    // The runtime can know first.
    worker.attempts.grant("run", "lease");
    let step = run.write_step();
    let refusal = "worker lifecycle mutation rejected: lease_expired";
    let append = next_append(&mut calls).await;
    append
        .ack
        .send(Err(tonic::Status::failed_precondition(refusal)))
        .unwrap();
    assert_attempt_over(step.await.unwrap().unwrap_err());
    assert!(run.sent().is_empty());
    server.abort();
}

/// The runtime has no identity to recognise a repeated event by, so one whose
/// answer was lost after it was recorded is recorded again. Losing it instead
/// would be worse.
#[tokio::test]
async fn events_whose_answer_was_lost_are_recorded_twice() {
    let (worker, mut calls, persisted, server) = gated_worker().await;
    let run = StepRun::new(&worker, &persisted);
    run.emit("workflow.note", "1");
    let step = run.write_step();
    let first = next_append(&mut calls).await;
    let lost = tonic::Status::unavailable("lost acknowledgment after commit");
    first.ack.send(Err(lost)).unwrap();
    next_append(&mut calls).await.ack.send(Ok(())).unwrap();
    step.await.unwrap().unwrap();
    assert_eq!(ids(&persisted.lock().unwrap()), ["1", "1"]);
    server.abort();
}

#[tokio::test]
async fn live_events_neither_fail_nor_hold_up_a_step() {
    // This engine doesn't serve EventStream.
    let (worker, mut calls, persisted, server) = gated_worker().await;
    let run = StepRun::new(&worker, &persisted);
    run.emit("output.delta", "live");
    run.emit("workflow.note", "1");
    assert_eq!(
        worker.journal_queue.peek_batch_run_ids(10).len(),
        1,
        "both are queued for the run"
    );
    let step = run.write_step();
    let append = next_append(&mut calls).await;
    assert_eq!(ids(&append.records), ["1"]);
    append.ack.send(Ok(())).unwrap();
    step.await.unwrap().unwrap();
    assert!(run.queued().is_empty());

    // One that never answers.
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", silent.local_addr().unwrap());
    tokio::spawn(async move {
        let mut open = Vec::new();
        while let Ok((socket, _)) = silent.accept().await {
            open.push(socket);
        }
    });
    *worker.engine_client.lock().await = Some(EngineClient::connect(&endpoint).await.unwrap());
    run.emit("output.delta", "live");
    let started = Instant::now();
    run.write_step().await.unwrap().unwrap();
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "{:?}",
        started.elapsed()
    );
    server.abort();
}

/// What sends or records something after a step went on without its slow live
/// events.
#[derive(Clone, Copy, Debug)]
enum After {
    Checkpoint(&'static str),
    Batch,
    Acknowledged,
}

async fn boundary_after(worker: &Worker, after: After) -> Result<()> {
    let metadata = HashMap::from([("lease_id".to_string(), "lease".to_string())]);
    match after {
        After::Checkpoint(event_type) => {
            worker
                .emit_checkpoint_sync(
                    "run".into(),
                    event_type.into(),
                    b"{}".to_vec(),
                    1,
                    metadata,
                    1,
                    5_000,
                )
                .await
        }
        After::Batch => {
            worker
                .emit_checkpoint_batch(vec![(
                    "run".into(),
                    "function.started".into(),
                    b"{}".to_vec(),
                    1,
                    metadata,
                    1,
                )])
                .await
        }
        After::Acknowledged => worker.flush_run_events_before_durable_write("run").await,
    }
}

/// Records one step whose live event the runtime doesn't take yet, and then
/// starts `after` with a newer live event queued.
async fn step_with_a_slow_live_event(
    gate: &Arc<LiveGate>,
    after: After,
) -> (
    tokio::sync::mpsc::UnboundedReceiver<PendingAppend>,
    tokio::task::JoinHandle<Result<()>>,
    tokio::task::JoinHandle<()>,
) {
    let (worker, calls, persisted, server) = gated_worker_from(None, Some(gate.clone())).await;
    let run = StepRun::new(&worker, &persisted);
    run.emit("output.delta", "live-1");
    let started = Instant::now();
    run.write_step().await.unwrap().unwrap();
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "the step waited {:?}",
        started.elapsed()
    );
    assert!(gate.taken().is_empty());

    run.emit("output.delta", "live-2");
    if matches!(after, After::Acknowledged) {
        run.emit("workflow.note", "1");
    }
    let boundary = tokio::spawn(async move { boundary_after(&worker, after).await });
    (calls, boundary, server)
}

#[tokio::test]
async fn nothing_overtakes_the_live_events_a_step_went_on_without() {
    for (after, slow_for) in [
        (After::Checkpoint("function.completed"), 100),
        (After::Batch, 100),
        (After::Acknowledged, 100),
        // Nothing can follow a run's end, so it gives its live events longer.
        (After::Checkpoint("run.completed"), 1_000),
        (After::Checkpoint("run.failed"), 1_000),
    ] {
        let gate = LiveGate::closed();
        let (mut calls, boundary, server) = step_with_a_slow_live_event(&gate, after).await;
        gate.open_after(Duration::from_millis(slow_for));
        let append = next_append(&mut calls).await;
        assert_eq!(gate.taken(), ["live-1", "live-2"], "{after:?}");
        assert_eq!(gate.most_open(), 1, "{after:?}: sent side by side");
        append.ack.send(Ok(())).unwrap();
        boundary.await.unwrap().unwrap();
        server.abort();
    }
}

/// The live events a step went on without are given up rather than let hold up
/// the next step behind what comes between, and they don't turn up late.
#[tokio::test]
async fn live_events_nobody_takes_are_given_up_before_the_next_ones() {
    for after in [
        After::Checkpoint("function.completed"),
        After::Batch,
        After::Acknowledged,
    ] {
        let gate = LiveGate::closed();
        let (mut calls, boundary, server) = step_with_a_slow_live_event(&gate, after).await;
        gate.open_after(Duration::from_millis(1_000));
        let append = next_append(&mut calls).await;
        append.ack.send(Ok(())).unwrap();
        boundary.await.unwrap().unwrap();
        assert_eq!(gate.taken(), ["live-2"], "{after:?}");
        assert_eq!(gate.most_open(), 1, "{after:?}: sent side by side");
        server.abort();
    }
}

#[tokio::test]
async fn the_background_flusher_leaves_a_run_alone_while_its_live_events_are_on_their_way() {
    let gate = LiveGate::closed();
    let (worker, mut calls, persisted, server) = gated_worker_from(None, Some(gate.clone())).await;
    worker
        .streaming_runs
        .lock()
        .unwrap()
        .insert("run".into(), true);
    let run = StepRun::new(&worker, &persisted);
    run.emit("output.delta", "live-1");
    run.write_step().await.unwrap().unwrap();

    run.emit("output.delta", "live-2");
    run.emit("workflow.note", "1");
    let mut other = JournalEventMessage::new("other".into(), "workflow.note".into(), vec![]);
    other.correlation_id = "other-1".into();
    worker.journal_queue.push(other).unwrap();
    let flusher = worker.spawn_journal_flush_task(flume::unbounded().0, None);

    // Another run's events don't wait for it.
    let append = next_append(&mut calls).await;
    assert_eq!(ids(&append.records), ["other-1"]);
    append.ack.send(Ok(())).unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(500), next_append(&mut calls))
            .await
            .is_err()
    );
    assert!(gate.taken().is_empty());

    gate.open_after(Duration::ZERO);
    let append = next_append(&mut calls).await;
    assert_eq!(gate.taken(), ["live-1", "live-2"]);
    assert_eq!(gate.most_open(), 1);
    assert_eq!(ids(&append.records), ["1"]);
    append.ack.send(Ok(())).unwrap();
    flusher.abort();
    server.abort();
}

#[tokio::test]
async fn a_step_does_not_wait_for_the_live_events_the_background_flusher_is_sending() {
    let gate = LiveGate::closed();
    let (worker, mut calls, persisted, server) = gated_worker_from(None, Some(gate.clone())).await;
    worker
        .streaming_runs
        .lock()
        .unwrap()
        .insert("run".into(), true);
    let run = StepRun::new(&worker, &persisted);
    run.emit("output.delta", "live-1");
    let flusher = worker.spawn_journal_flush_task(flume::unbounded().0, None);
    while gate.most_open() == 0 {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    run.emit("output.delta", "live-2");
    let started = Instant::now();
    run.write_step().await.unwrap().unwrap();
    let took = started.elapsed();
    assert!(took < Duration::from_secs(1), "the step waited {took:?}");

    // Nothing is lost or out of order once the runtime takes them.
    run.emit("output.delta", "live-3");
    run.emit("workflow.note", "1");
    gate.open_after(Duration::from_millis(300));
    let append = next_append(&mut calls).await;
    assert_eq!(gate.taken(), ["live-1", "live-2", "live-3"]);
    assert_eq!(gate.most_open(), 1);
    append.ack.send(Ok(())).unwrap();
    flusher.abort();
    server.abort();
}

fn event_of(run_id: &str, event_type: &str, id: &str) -> JournalEventMessage {
    let mut event = JournalEventMessage::new(run_id.into(), event_type.into(), b"{}".to_vec());
    event.correlation_id = id.into();
    event
}

fn streams(worker: &Worker, run_ids: &[&str]) {
    let mut streaming = worker.streaming_runs.lock().unwrap();
    streaming.extend(run_ids.iter().map(|run_id| (run_id.to_string(), true)));
}

/// More of one run's events than a flush takes at a time.
#[tokio::test]
async fn a_run_whose_live_events_are_slow_does_not_keep_other_runs_events_in_the_queue() {
    let gate = LiveGate::closed();
    let (worker, mut calls, persisted, server) = gated_worker_from(None, Some(gate.clone())).await;
    streams(&worker, &["run"]);
    let run = StepRun::new(&worker, &persisted);
    run.emit("output.delta", "live-1");
    run.write_step().await.unwrap().unwrap();
    for _ in 0..3_300 {
        run.emit("output.delta", "live-2");
    }
    let other = event_of("other", "workflow.note", "other-1");
    worker.journal_queue.push(other).unwrap();

    let flusher = worker.spawn_journal_flush_task(flume::unbounded().0, None);
    let append = next_append(&mut calls).await;
    assert_eq!(ids(&append.records), ["other-1"]);
    append.ack.send(Ok(())).unwrap();

    gate.open_after(Duration::ZERO);
    while gate.taken().len() < 3_301 {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(gate.taken()[0], "live-1");
    flusher.abort();
    server.abort();
}

/// Both runs' events leave the queue in one flush.
#[tokio::test]
async fn a_run_whose_live_events_are_slow_does_not_hold_up_another_runs_in_the_same_flush() {
    let gate = LiveGate::closed();
    let (worker, mut calls, _, server) = gated_worker_from(None, Some(gate.clone())).await;
    streams(&worker, &["slow", "other"]);
    for event in [
        event_of("slow", "output.delta", "live-1"),
        event_of("slow", "workflow.note", "slow-1"),
        event_of("other", "output.delta", "quick-1"),
        event_of("other", "workflow.note", "other-1"),
    ] {
        worker.journal_queue.push(event).unwrap();
    }
    let flusher = worker.spawn_journal_flush_task(flume::unbounded().0, None);

    let append = next_append(&mut calls).await;
    assert_eq!(ids(&append.records), ["other-1"]);
    assert_eq!(gate.taken(), ["quick-1"]);
    append.ack.send(Ok(())).unwrap();

    // What the slow run records comes after its live events.
    gate.open_after(Duration::from_millis(300));
    let append = next_append(&mut calls).await;
    assert_eq!(ids(&append.records), ["slow-1"]);
    assert_eq!(gate.taken(), ["quick-1", "live-1"]);
    append.ack.send(Ok(())).unwrap();
    flusher.abort();
    server.abort();
}

/// A run whose barrier somebody keeps, as a slow checkpoint of it does.
#[tokio::test]
async fn the_background_flusher_does_not_wait_for_a_busy_run() {
    let (worker, mut calls, _, server) = gated_worker().await;
    let busy = worker.journal_flush_locks.lock_run("busy").await;
    for run_id in ["busy", "other"] {
        let event = event_of(run_id, "workflow.note", run_id);
        worker.journal_queue.push(event).unwrap();
    }
    let flusher = worker.spawn_journal_flush_task(flume::unbounded().0, None);
    let append = next_append(&mut calls).await;
    assert_eq!(ids(&append.records), ["other"]);
    append.ack.send(Ok(())).unwrap();
    drop(busy);
    let append = next_append(&mut calls).await;
    assert_eq!(ids(&append.records), ["busy"]);
    append.ack.send(Ok(())).unwrap();
    flusher.abort();
    server.abort();
}

/// The flusher lets go of both runs so that one can go on with its next step,
/// and then nothing of the other is queued.
#[tokio::test]
async fn a_pull_result_waits_for_live_events_the_background_flusher_let_go_of() {
    let gate = LiveGate::closed();
    let (worker, _calls, persisted, server) = gated_worker_from(None, Some(gate.clone())).await;
    streams(&worker, &["ending", "run"]);
    worker.attempts.grant("ending", "lease");
    let run = StepRun::new(&worker, &persisted);
    worker
        .journal_queue
        .push(event_of("ending", "output.delta", "ending-1"))
        .unwrap();
    run.emit("output.delta", "live-1");
    let flusher = worker.spawn_journal_flush_task(flume::unbounded().0, None);
    while gate.most_open() == 0 {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    run.write_step().await.unwrap().unwrap();
    gate.open_after(Duration::from_millis(500));

    let lease = HeldLease::new(&worker.attempts, "ending", "lease");
    let (queue, locks) = (&worker.journal_queue, &worker.journal_flush_locks);
    assert!(wait_for_parked_run_events_flush(queue, locks, "ending", &lease).await);
    let taken = gate.taken();
    assert!(taken.contains(&"ending-1".into()), "the result went first");
    flusher.abort();
    server.abort();
}

/// Ends a pushed run with `event_type` while a step's live event is on its way
/// and a newer one is queued. Returns what the runtime had taken when the
/// worker sent the result, and how long the worker took.
async fn push_result_behind_a_slow_live_event(
    event_type: &'static str,
    opens_after: Option<Duration>,
) -> (Vec<String>, Duration) {
    let gate = LiveGate::closed();
    let (worker, mut calls, persisted, server) = gated_worker_from(None, Some(gate.clone())).await;
    let run = StepRun::new(&worker, &persisted);
    run.emit("output.delta", "live-1");
    run.write_step().await.unwrap().unwrap();
    run.emit("output.delta", "live-2");
    run.emit("workflow.note", "1");
    if let Some(wait) = opens_after {
        gate.open_after(wait);
    }
    tokio::spawn(async move {
        while let Some(append) = calls.recv().await {
            append.ack.send(Ok(())).ok();
        }
    });

    let (responses, sent) = flume::unbounded();
    let message = RuntimeMessage {
        message_data: Some(crate::pb::runtime_message::MessageData::DispatchComponent(
            crate::pb::DispatchComponentRequest {
                invocation_id: "run".into(),
                lease_id: "lease".into(),
                ..Default::default()
            },
        )),
        ..Default::default()
    };
    let started = Instant::now();
    execute_runtime_message(
        &worker,
        "worker",
        message,
        responses,
        move |_, _| async move {
            Ok(Some(ServiceMessage {
                message_type: Some(crate::pb::service_message::MessageType::FunctionResponse(
                    DispatchComponentResponse {
                        invocation_id: "run".into(),
                        event_type: event_type.into(),
                        ..Default::default()
                    },
                )),
                ..Default::default()
            }))
        },
        Default::default(),
    )
    .await;
    let taken = gate.taken();
    sent.try_recv().expect("the result is sent");
    assert_eq!(ids(&persisted.lock().unwrap()), ["1"]);
    server.abort();
    (taken, started.elapsed())
}

#[tokio::test]
async fn a_push_result_does_not_overtake_the_runs_last_events() {
    for event_type in ["run.completed", "run.failed", "workflow.paused"] {
        let opens = Some(Duration::from_millis(1_000));
        let (taken, _) = push_result_behind_a_slow_live_event(event_type, opens).await;
        assert_eq!(taken, ["live-1", "live-2"], "{event_type}");
    }
}

#[tokio::test]
async fn a_push_result_does_not_wait_forever_for_live_events_nobody_takes() {
    let (taken, took) = push_result_behind_a_slow_live_event("run.completed", None).await;
    assert!(taken.is_empty());
    assert!(took < Duration::from_secs(15), "the result waited {took:?}");
}

/// A step that has nothing but live events before it. Whatever connects to the
/// runtime, or waits for it, must not hold the step up or end its attempt.
async fn assert_live_events_hold_a_step_for_a_moment(run: &StepRun) {
    run.emit("output.delta", "live");
    let started = Instant::now();
    tokio::time::timeout(Duration::from_secs(5), run.write_step())
        .await
        .expect("the step waits for its live events")
        .unwrap()
        .unwrap();
    let took = started.elapsed();
    assert!(took < Duration::from_secs(1), "the step waited {took:?}");
}

#[tokio::test]
async fn a_step_does_not_wait_for_the_connection_its_live_events_need() {
    // Nothing listens yet.
    let gate = LiveGate::closed();
    gate.open_after(Duration::ZERO);
    let away = Duration::from_millis(1_500);
    let (worker, _calls, persisted, server) =
        gated_worker_from(Some(away), Some(gate.clone())).await;
    let run = StepRun::new(&worker, &persisted);
    assert_live_events_hold_a_step_for_a_moment(&run).await;
    // They still go once the runtime is there.
    while gate.taken().is_empty() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    server.abort();

    // Somebody else is connecting, and it takes long.
    let (worker, _calls, persisted, server) = gated_worker().await;
    let run = StepRun::new(&worker, &persisted);
    let _connecting = worker.engine_client.lock().await;
    assert_live_events_hold_a_step_for_a_moment(&run).await;
    server.abort();
}

/// An address where a connection is neither taken nor refused.
async fn silent_address() -> (String, Vec<tokio::task::JoinHandle<()>>) {
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let listener = socket.listen(1).unwrap();
    let address = listener.local_addr().unwrap();
    let mut open = vec![tokio::spawn(async move {
        let _listener = listener;
        std::future::pending().await
    })];
    loop {
        let connect = tokio::net::TcpStream::connect(address);
        match tokio::time::timeout(Duration::from_millis(300), connect).await {
            Ok(connected) => open.push(tokio::spawn(async move {
                let _connected = connected.unwrap();
                std::future::pending().await
            })),
            Err(_) => return (format!("http://{address}"), open),
        }
    }
}

#[tokio::test]
async fn a_step_does_not_wait_while_the_background_flusher_connects() {
    let gate = LiveGate::closed();
    gate.open_after(Duration::ZERO);
    let (mut worker, _calls, persisted, server) = gated_worker_from(None, Some(gate)).await;
    worker.ensure_engine_client().await.unwrap();
    let (silent, open) = silent_address().await;
    worker.config.engine_endpoint = Some(silent);
    streams(&worker, &["run"]);
    let run = StepRun::new(&worker, &persisted);
    run.emit("output.delta", "live-1");
    let flusher = worker.spawn_journal_flush_task(flume::unbounded().0, None);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_live_events_hold_a_step_for_a_moment(&run).await;
    flusher.abort();
    server.abort();
    for task in open {
        task.abort();
    }
}

#[tokio::test]
async fn a_step_does_not_wait_while_the_background_flusher_records_another_runs_events() {
    let gate = LiveGate::closed();
    let (worker, mut calls, persisted, server) = gated_worker_from(None, Some(gate)).await;
    streams(&worker, &["run"]);
    let run = StepRun::new(&worker, &persisted);
    run.emit("output.delta", "quick-1");
    let other = event_of("other", "workflow.note", "other-1");
    worker.journal_queue.push(other).unwrap();
    let flusher = worker.spawn_journal_flush_task(flume::unbounded().0, None);
    let append = next_append(&mut calls).await;
    assert_eq!(ids(&append.records), ["other-1"]);
    assert_live_events_hold_a_step_for_a_moment(&run).await;
    append.ack.send(Ok(())).unwrap();
    flusher.abort();
    server.abort();
}

#[tokio::test]
async fn a_pull_result_waits_for_its_runs_barrier_only_as_long_as_it_may_be_delivered() {
    let (worker, _calls, _, server) = gated_worker().await;
    worker.attempts.grant("run", "lease");
    let _busy = worker.journal_flush_locks.lock_run("run").await;
    let mut lease = HeldLease::new(&worker.attempts, "run", "lease");
    lease.give_up_at = tokio::time::Instant::now() + Duration::from_millis(300);
    let (queue, locks) = (&worker.journal_queue, &worker.journal_flush_locks);
    let delivers = wait_for_parked_run_events_flush(queue, locks, "run", &lease);
    let delivers = tokio::time::timeout(Duration::from_secs(3), delivers).await;
    assert_eq!(delivers, Ok(false));
    server.abort();
}

/// A runtime that stops refuses the calls a proxy still sends it.
#[tokio::test]
async fn live_events_no_runtime_can_be_reached_for_do_not_fail_the_run() {
    for after in [
        After::Checkpoint("function.completed"),
        After::Batch,
        After::Acknowledged,
    ] {
        let gate = LiveGate::closed();
        gate.unreachable
            .store(3, std::sync::atomic::Ordering::SeqCst);
        let (worker, calls, persisted, server) = gated_worker_from(None, Some(gate.clone())).await;
        let acks = tokio::spawn(async move {
            let mut calls = calls;
            while let Some(append) = calls.recv().await {
                append.ack.send(Ok(())).ok();
            }
        });
        let run = StepRun::new(&worker, &persisted);
        run.emit("output.delta", "quick-1");
        run.emit("workflow.note", "1");
        boundary_after(&worker, after).await.unwrap();
        assert_eq!(gate.taken(), ["quick-1"], "{after:?}");
        assert_eq!(gate.calls(), 4, "{after:?}");
        assert_eq!(ids(&persisted.lock().unwrap())[0], "1", "{after:?}");
        server.abort();
        acks.abort();
    }
}

#[tokio::test]
async fn runs_share_one_call_for_each_flush_of_live_events() {
    let gate = LiveGate::closed();
    let (worker, _calls, _, server) = gated_worker_from(None, Some(gate.clone())).await;
    let runs: Vec<String> = (0..50).map(|number| format!("quick-{number}")).collect();
    streams(
        &worker,
        &runs.iter().map(String::as_str).collect::<Vec<_>>(),
    );
    let flusher = worker.spawn_journal_flush_task(flume::unbounded().0, None);
    for round in 0..20 {
        for run in &runs {
            let event = event_of(run, "output.delta", &format!("{run}/{round}"));
            worker.journal_queue.push(event).unwrap();
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    while gate.taken().len() < 1_000 {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let taken = gate.taken();
    assert_eq!(taken.len(), 1_000, "nothing twice");
    for run in &runs {
        let of_run = taken
            .iter()
            .filter(|id| id.split('/').next() == Some(run.as_str()));
        let sent = (0..20).map(|round| format!("{run}/{round}"));
        assert!(of_run.cloned().eq(sent), "{run} is out of order");
    }
    let calls = gate.calls();
    assert!(calls <= 60, "{calls} calls for 50 runs in a second");
    assert_eq!(gate.most_open(), 1);
    flusher.abort();
    server.abort();
}

/// The runtime doesn't say how much of a call it took. Once a run is slow, the
/// others' events in that one call are sent again, and never after that.
#[tokio::test]
async fn a_slow_run_has_the_others_live_events_repeated_once() {
    let gate = LiveGate::closed();
    gate.one_by_one
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let (worker, _calls, _, server) = gated_worker_from(None, Some(gate.clone())).await;
    streams(&worker, &["slow", "other-1", "other-2"]);
    let send = |number: usize| {
        for (run, id) in [
            ("other-1", format!("quick-1/{number}")),
            ("slow", format!("slow/{number}")),
            ("other-2", format!("quick-2/{number}")),
        ] {
            let event = event_of(run, "output.delta", &id);
            worker.journal_queue.push(event).unwrap();
        }
    };
    let of_run = |run: &str| -> Vec<String> {
        let taken = gate.taken().into_iter();
        taken.filter(|id| id.starts_with(run)).collect()
    };
    send(0);
    let started = Instant::now();
    let flusher = worker.spawn_journal_flush_task(flume::unbounded().0, None);
    while of_run("quick-2").is_empty() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let waited = started.elapsed();
    assert!(waited < Duration::from_secs(1), "others waited {waited:?}");
    for number in 1..10 {
        send(number);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    gate.open_after(Duration::ZERO);
    while of_run("slow").len() < 10 || of_run("quick-2").len() < 10 {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let sent = |run: &str| -> Vec<String> { (0..10).map(|n| format!("{run}/{n}")).collect() };
    assert_eq!(of_run("slow"), sent("slow"));
    // Behind the slow run's in the call, so never shown by it.
    assert_eq!(of_run("quick-2"), sent("quick-2"));
    // Before them: shown by the call, and again.
    let mut shown = sent("quick-1");
    shown.insert(0, "quick-1/0".into());
    assert_eq!(of_run("quick-1"), shown);
    flusher.abort();
    server.abort();
}

/// Refused at once, and by itself from then on.
#[tokio::test]
async fn a_run_the_runtime_refuses_does_not_take_the_others_live_events_with_it() {
    let gate = LiveGate::closed();
    let (worker, _calls, _, server) = gated_worker_from(None, Some(gate.clone())).await;
    streams(&worker, &["refused", "other-1", "other-2"]);
    let flusher = worker.spawn_journal_flush_task(flume::unbounded().0, None);
    for number in 0..5 {
        for (run, id) in [
            ("refused", format!("refuse-{number}")),
            ("other-1", format!("quick-1/{number}")),
            ("other-2", format!("quick-2/{number}")),
        ] {
            let event = event_of(run, "output.delta", &id);
            worker.journal_queue.push(event).unwrap();
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    while gate.taken().len() < 10 {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    for run in ["quick-1", "quick-2"] {
        let taken = gate.taken().into_iter();
        let of_run: Vec<_> = taken.filter(|id| id.starts_with(run)).collect();
        let sent: Vec<_> = (0..5).map(|number| format!("{run}/{number}")).collect();
        assert_eq!(of_run, sent);
    }
    flusher.abort();
    server.abort();
}
