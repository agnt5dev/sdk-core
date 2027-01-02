//! A step write outlasts a leader change. 0.8.0 gave it up after 20 sends with
//! `UnknownOutcome`, which fails the run, and an SDK built on that version
//! still does.
use agnt5_sdk_core::activation_writes::{
    ActivationWriteQueue, ActivationWriteReply, ActivationWriteTransport, RunWriteScope,
};
use agnt5_sdk_core::pb::{
    ActivationWrite, ActivationWriteOutcome, ActivationWriteResult, RunActivationWriteResults,
    WriteActivationsRequest, WriteActivationsResponse,
};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

struct AwayUntil(Instant);

#[async_trait::async_trait]
impl ActivationWriteTransport for AwayUntil {
    async fn write_activations(
        &self,
        request: WriteActivationsRequest,
    ) -> Result<WriteActivationsResponse, tonic::Status> {
        if Instant::now() < self.0 {
            return Err(tonic::Status::unavailable("no healthy upstream"));
        }
        let written = ActivationWriteResult {
            outcome: ActivationWriteOutcome::Written as i32,
            ..Default::default()
        };
        Ok(WriteActivationsResponse {
            runs: vec![RunActivationWriteResults {
                run_id: request.runs[0].run_id.clone(),
                writes: vec![written],
            }],
        })
    }
}

#[tokio::test(start_paused = true)]
async fn a_step_write_outlasts_a_leader_change() {
    let transport = AwayUntil(Instant::now() + Duration::from_secs(60));
    let queue = ActivationWriteQueue::new(Arc::new(transport));
    let scope = RunWriteScope {
        worker_session_id: "session".into(),
        project_id: "project".into(),
        run_id: "run".into(),
        run_authority: b"authority".to_vec(),
        lease_authority: b"lease".to_vec(),
    };
    let reply = queue.submit(scope, ActivationWrite::default()).await;
    assert!(
        matches!(reply, Ok(ActivationWriteReply::Result(_))),
        "{reply:?}"
    );
}
