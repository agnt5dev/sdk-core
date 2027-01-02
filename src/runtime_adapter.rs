use crate::client::EngineClient;
use crate::error::{ErrorCode, Result, SdkError};
use crate::pb::{
    ActivationConflictReceipt, ActivationErrorCode, ActivationErrorDetail, ActivationEvidence,
    ActivationInjectedFaultReceipt, ActivationPayload, ActivationSpendReceipt, ActivationStatus,
    ActivationUnknownOutcomeReceipt, ActivationWaitReceipt, BeginActivationOutcome,
    BeginActivationRequest, BeginActivationResponse, CommitApprovalWaitRequest,
    CompleteActivationRequest, FailActivationRequest, SuspendActivationRequest,
};
use opentelemetry::trace::TraceContextExt;
use opentelemetry::Context;
use prost::Message;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{oneshot, Mutex};

/// Authority returned by an accepted EXECUTE decision.
#[derive(Debug, Clone, PartialEq)]
pub struct ActivationExecutionReceipt {
    pub activation_id: String,
    pub attempt: u32,
    pub fence_token: Vec<u8>,
    pub accepted_journal_offset: u64,
    /// The cost reservation the runtime holds for a model call on a run with
    /// a cost cap. When it is set, the worker must send its
    /// `max_output_tokens` to the provider, so the call can't spend more than
    /// was reserved. `None` for other activations and uncapped runs.
    pub spend: Option<ActivationSpendReceipt>,
}

/// Canonical output returned by an accepted REPLAY decision.
#[derive(Debug, Clone, PartialEq)]
pub struct ActivationReplayReceipt {
    pub activation_id: String,
    pub attempt: u32,
    pub result: ActivationPayload,
    pub accepted_journal_offset: u64,
    /// The evidence recorded with the result, as the runtime sent it. Empty
    /// when there was none, and from a runtime that never sends it.
    ///
    /// Ignore it unless the dispatch's metadata has
    /// `activation_replay_evidence_v1` set to `"true"`. This is a plain
    /// reading of the response, which doesn't know what the session agreed on
    /// or that `AGNT5_STEP_STATE_RECOVERY=off` turned recovery off, so it can
    /// hold evidence in those cases too.
    pub evidence: Vec<ActivationEvidence>,
}

/// Complete typed begin surface. Only Execute permits user code to run.
#[derive(Debug, Clone, PartialEq)]
pub enum ActivationDecision {
    Execute(ActivationExecutionReceipt),
    Replay(ActivationReplayReceipt),
    Wait {
        activation_id: String,
        receipt: ActivationWaitReceipt,
    },
    Conflict {
        activation_id: String,
        receipt: ActivationConflictReceipt,
    },
    Cancelled {
        activation_id: String,
        attempt: u32,
        accepted_journal_offset: u64,
    },
    UnknownOutcome {
        activation_id: String,
        receipt: ActivationUnknownOutcomeReceipt,
        /// The evidence recorded with a final failure, which gets this answer
        /// too. Ignore it in the same cases as
        /// [`ActivationReplayReceipt::evidence`].
        evidence: Vec<ActivationEvidence>,
    },
    /// The runtime's tool policy holds the call for a person's approval. The
    /// call never started; the worker commits the wait with
    /// `commit_approval_wait`, naming `request_id`.
    ApprovalRequired {
        activation_id: String,
        request_id: String,
    },
    /// The runtime's tool policy refused the call. `result` is JSON the
    /// worker returns as the call's result.
    Denied {
        activation_id: String,
        result: Vec<u8>,
        reason: String,
    },
    /// A fault takes this attempt. The worker must not run the call's code: it
    /// raises an error with the fault's `message` in its place, and reports
    /// that as it reports the code's own error, under `execution`'s authority.
    /// Only a worker with `WorkerConfig::injected_faults_v1` is answered so.
    InjectedFault {
        execution: ActivationExecutionReceipt,
        fault: ActivationInjectedFaultReceipt,
    },
}

/// The runtime's receipt for a committed approval wait.
#[derive(Debug, Clone, PartialEq)]
pub struct ApprovalWaitReceipt {
    pub wait_id: String,
    pub accepted_journal_offset: u64,
    pub replayed: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ActivationCompletionReceipt {
    pub activation_id: String,
    pub attempt: u32,
    pub accepted_journal_offset: u64,
    pub replayed: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ActivationFailureReceipt {
    pub activation_id: String,
    pub attempt: u32,
    pub status: ActivationStatus,
    pub accepted_journal_offset: u64,
    pub replayed: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ActivationSuspensionReceipt {
    pub activation_id: String,
    pub attempt: u32,
    pub accepted_journal_offset: u64,
    pub timer_id: String,
    pub replayed: bool,
}

/// Language-neutral durable activation adapter over the engine client.
#[derive(Debug, Clone)]
pub struct ActivationAdapter {
    client: EngineClient,
}

impl ActivationAdapter {
    pub fn new(client: EngineClient) -> Self {
        Self { client }
    }

    pub async fn begin(&mut self, request: BeginActivationRequest) -> Result<ActivationDecision> {
        let response = self.client.begin_activation(request).await?;
        activation_decision(response)
    }

    pub async fn complete(
        &mut self,
        request: CompleteActivationRequest,
    ) -> Result<ActivationCompletionReceipt> {
        let response = self.client.complete_activation(request).await?;
        if !response.accepted {
            return Err(activation_error(
                ErrorCode::UnknownOutcome,
                "CompleteActivation returned without an accepted durability receipt",
                &response.activation_id,
                response.attempt,
            ));
        }
        Ok(ActivationCompletionReceipt {
            activation_id: response.activation_id,
            attempt: response.attempt,
            accepted_journal_offset: response.accepted_journal_offset,
            replayed: response.replayed,
        })
    }

    pub async fn fail(
        &mut self,
        request: FailActivationRequest,
    ) -> Result<ActivationFailureReceipt> {
        let response = self.client.fail_activation(request).await?;
        if !response.accepted {
            return Err(activation_error(
                ErrorCode::UnknownOutcome,
                "FailActivation returned without an accepted durability receipt",
                &response.activation_id,
                response.attempt,
            ));
        }
        let status = ActivationStatus::try_from(response.status).map_err(|_| {
            activation_error(
                ErrorCode::InvalidState,
                "FailActivation returned an unknown activation status",
                &response.activation_id,
                response.attempt,
            )
        })?;
        Ok(ActivationFailureReceipt {
            activation_id: response.activation_id,
            attempt: response.attempt,
            status,
            accepted_journal_offset: response.accepted_journal_offset,
            replayed: response.replayed,
        })
    }

    pub async fn suspend(
        &mut self,
        request: SuspendActivationRequest,
    ) -> Result<ActivationSuspensionReceipt> {
        let response = self.client.suspend_activation(request).await?;
        if !response.accepted || response.timer_id.is_empty() {
            return Err(activation_error(
                ErrorCode::UnknownOutcome,
                "SuspendActivation returned without an accepted timer receipt",
                &response.activation_id,
                response.attempt,
            ));
        }
        Ok(ActivationSuspensionReceipt {
            activation_id: response.activation_id,
            attempt: response.attempt,
            accepted_journal_offset: response.accepted_journal_offset,
            timer_id: response.timer_id,
            replayed: response.replayed,
        })
    }
}

impl ActivationAdapter {
    /// Commit the approval wait for the requests this attempt got. A repeat
    /// of the same request ids replays the first commit.
    pub async fn commit_approval_wait(
        &mut self,
        request: CommitApprovalWaitRequest,
    ) -> Result<ApprovalWaitReceipt> {
        let response = self.client.commit_approval_wait(request).await?;
        approval_wait_receipt(
            response.wait_id,
            response.accepted_journal_offset,
            response.replayed,
        )
    }
}

pub fn approval_wait_receipt(
    wait_id: String,
    accepted_journal_offset: u64,
    replayed: bool,
) -> Result<ApprovalWaitReceipt> {
    if wait_id.is_empty() {
        return Err(activation_error(
            ErrorCode::UnknownOutcome,
            "CommitApprovalWait returned without a wait id",
            "",
            0,
        ));
    }
    Ok(ApprovalWaitReceipt {
        wait_id,
        accepted_journal_offset,
        replayed,
    })
}

pub fn activation_decision(response: BeginActivationResponse) -> Result<ActivationDecision> {
    let outcome = BeginActivationOutcome::try_from(response.outcome).map_err(|_| {
        activation_error(
            ErrorCode::InvalidState,
            "BeginActivation returned an unknown outcome",
            &response.activation_id,
            response.attempt,
        )
    })?;
    match outcome {
        BeginActivationOutcome::Execute => {
            Ok(ActivationDecision::Execute(execution_receipt(response)?))
        }
        BeginActivationOutcome::InjectedFault => {
            let mut response = response;
            let fault = response.injected_fault.take().ok_or_else(|| {
                activation_error(
                    ErrorCode::InvalidState,
                    "INJECTED_FAULT decision is missing its receipt",
                    &response.activation_id,
                    response.attempt,
                )
            })?;
            Ok(ActivationDecision::InjectedFault {
                execution: execution_receipt(response)?,
                fault,
            })
        }
        BeginActivationOutcome::Replay => {
            let result = response.replay_result.ok_or_else(|| {
                activation_error(
                    ErrorCode::InvalidState,
                    "REPLAY receipt is missing its canonical result",
                    &response.activation_id,
                    response.attempt,
                )
            })?;
            Ok(ActivationDecision::Replay(ActivationReplayReceipt {
                activation_id: response.activation_id,
                attempt: response.attempt,
                result,
                accepted_journal_offset: response.accepted_journal_offset,
                evidence: response.replay_evidence,
            }))
        }
        BeginActivationOutcome::Wait => Ok(ActivationDecision::Wait {
            activation_id: response.activation_id.clone(),
            receipt: response.wait.ok_or_else(|| {
                activation_error(
                    ErrorCode::InvalidState,
                    "WAIT decision is missing its receipt",
                    &response.activation_id,
                    response.attempt,
                )
            })?,
        }),
        BeginActivationOutcome::Conflict => Ok(ActivationDecision::Conflict {
            activation_id: response.activation_id.clone(),
            receipt: response.conflict.ok_or_else(|| {
                activation_error(
                    ErrorCode::InvalidState,
                    "CONFLICT decision is missing its receipt",
                    &response.activation_id,
                    response.attempt,
                )
            })?,
        }),
        BeginActivationOutcome::Cancelled => Ok(ActivationDecision::Cancelled {
            activation_id: response.activation_id,
            attempt: response.attempt,
            accepted_journal_offset: response.accepted_journal_offset,
        }),
        BeginActivationOutcome::UnknownOutcome => Ok(ActivationDecision::UnknownOutcome {
            activation_id: response.activation_id.clone(),
            receipt: response.unknown_outcome.ok_or_else(|| {
                activation_error(
                    ErrorCode::InvalidState,
                    "UNKNOWN_OUTCOME decision is missing its receipt",
                    &response.activation_id,
                    response.attempt,
                )
            })?,
            evidence: response.replay_evidence,
        }),
        BeginActivationOutcome::ApprovalRequired => {
            let request_id = response
                .approval
                .map(|approval| approval.request_id)
                .filter(|request_id| !request_id.is_empty())
                .ok_or_else(|| {
                    activation_error(
                        ErrorCode::InvalidState,
                        "APPROVAL_REQUIRED decision is missing its request id",
                        &response.activation_id,
                        response.attempt,
                    )
                })?;
            Ok(ActivationDecision::ApprovalRequired {
                activation_id: response.activation_id,
                request_id,
            })
        }
        BeginActivationOutcome::Denied => {
            let policy = response.policy.ok_or_else(|| {
                activation_error(
                    ErrorCode::InvalidState,
                    "DENIED decision is missing its receipt",
                    &response.activation_id,
                    response.attempt,
                )
            })?;
            Ok(ActivationDecision::Denied {
                activation_id: response.activation_id,
                result: policy.result,
                reason: policy.reason,
            })
        }
        BeginActivationOutcome::Unspecified => Err(activation_error(
            ErrorCode::InvalidState,
            "BeginActivation returned an unspecified outcome",
            &response.activation_id,
            response.attempt,
        )),
    }
}

/// The authority under which an attempt's outcome is reported.
fn execution_receipt(response: BeginActivationResponse) -> Result<ActivationExecutionReceipt> {
    if response.activation_id.is_empty() || response.attempt == 0 || response.fence_token.is_empty()
    {
        return Err(activation_error(
            ErrorCode::InvalidState,
            "the begin receipt is missing activation authority",
            &response.activation_id,
            response.attempt,
        ));
    }
    Ok(ActivationExecutionReceipt {
        activation_id: response.activation_id,
        attempt: response.attempt,
        fence_token: response.fence_token,
        accepted_journal_offset: response.accepted_journal_offset,
        spend: response.spend,
    })
}

fn activation_error(
    code: ErrorCode,
    message: impl Into<String>,
    activation_id: &str,
    attempt: u32,
) -> SdkError {
    SdkError::Activation {
        message: message.into(),
        code,
        activation_id: (!activation_id.is_empty()).then(|| activation_id.to_string()),
        attempt: (attempt != 0).then_some(attempt),
    }
}

#[derive(Clone, PartialEq, Message)]
struct GoogleRpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
    #[prost(message, repeated, tag = "3")]
    details: Vec<prost_types::Any>,
}

const ACTIVATION_ERROR_DETAIL_TYPE_URL: &str = "type.googleapis.com/api.v1.ActivationErrorDetail";

/// Whether the runtime said it can't tell if a write was recorded. It says so
/// when the append's answer was lost inside the runtime, or when a new leader
/// can't read the record yet, so nothing was decided about the activation.
pub(crate) fn write_outcome_is_unknown(status: &tonic::Status) -> bool {
    status.code() == tonic::Code::Unavailable
        && decode_activation_error_detail(status.details()).is_some_and(|detail| {
            ActivationErrorCode::try_from(detail.code)
                == Ok(ActivationErrorCode::UnknownWriteOutcome)
        })
}

fn decode_activation_error_detail(bytes: &[u8]) -> Option<ActivationErrorDetail> {
    if let Ok(envelope) = GoogleRpcStatus::decode(bytes) {
        if let Some(detail) = envelope
            .details
            .into_iter()
            .find(|detail| detail.type_url == ACTIVATION_ERROR_DETAIL_TYPE_URL)
        {
            if let Ok(detail) = ActivationErrorDetail::decode(detail.value.as_slice()) {
                return Some(detail);
            }
        }
    }
    // Backward compatibility for runtimes that emitted the detail directly
    // instead of wrapping it in google.rpc.Status.
    ActivationErrorDetail::decode(bytes).ok()
}

pub(crate) fn activation_status_error(operation: &str, status: tonic::Status) -> SdkError {
    if !status.details().is_empty() {
        if let Some(detail) = decode_activation_error_detail(status.details()) {
            let code = match ActivationErrorCode::try_from(detail.code).ok() {
                Some(ActivationErrorCode::NondeterministicReplay) => {
                    Some(ErrorCode::NondeterministicReplay)
                }
                Some(ActivationErrorCode::StaleAuthority) => Some(ErrorCode::StaleAuthority),
                Some(ActivationErrorCode::UnknownWriteOutcome) => Some(ErrorCode::UnknownOutcome),
                Some(ActivationErrorCode::PayloadConflict) => Some(ErrorCode::PayloadConflict),
                Some(ActivationErrorCode::IllegalTransition) => Some(ErrorCode::IllegalTransition),
                Some(ActivationErrorCode::StateVersionConflict) => {
                    Some(ErrorCode::StateVersionConflict)
                }
                Some(ActivationErrorCode::RequiredChildUnresolved) => {
                    Some(ErrorCode::RequiredChildUnresolved)
                }
                Some(ActivationErrorCode::InvalidArgument)
                | Some(ActivationErrorCode::InlinePayloadTooLarge)
                | Some(ActivationErrorCode::ReferenceRequired) => Some(ErrorCode::InvalidInput),
                Some(ActivationErrorCode::Unspecified) | None => None,
            };
            if let Some(code) = code {
                return activation_error(
                    code,
                    detail.message,
                    &detail.activation_id,
                    detail.attempt,
                );
            }
        }
    }

    let code = match status.code() {
        tonic::Code::Unimplemented => ErrorCode::DurabilityUnavailable,
        tonic::Code::Cancelled => ErrorCode::ActivationCancelled,
        tonic::Code::DeadlineExceeded | tonic::Code::Unavailable | tonic::Code::Unknown => {
            ErrorCode::UnknownOutcome
        }
        _ => ErrorCode::UnknownOutcome,
    };
    activation_error(
        code,
        format!("{operation} failed without a typed activation detail: {status}"),
        "",
        0,
    )
}

#[derive(Debug, Clone)]
pub struct InvocationRequest {
    pub run_id: String,
    pub service_name: String,
    pub handler_name: String,
    pub input_data: Vec<u8>,
    pub metadata: HashMap<String, String>,
}

#[derive(Debug, Clone)]
pub struct InvocationResponse {
    pub run_id: String,
    pub output_data: Vec<u8>,
    pub success: bool,
    pub error_message: Option<String>,
    pub metadata: HashMap<String, String>,
}

pub struct StreamingInvocationRequest {}

pub struct StreamingInvocationResponse {}

#[async_trait::async_trait]
pub trait StateManager: Send + Sync {
    async fn get(&self, key: String) -> Result<Vec<u8>>;
    async fn set(&self, key: String, value: Vec<u8>) -> Result<()>;
    async fn delete(&self, key: String) -> Result<()>;
}

pub struct RuntimeContext {
    pub run_id: String,
    pub service_name: String,
    pub component_name: String,
    pub tenant_id: String,
    pub deployment_id: String,
    pub metadata: HashMap<String, String>,
    pub state_manager: Arc<dyn StateManager>,

    // OpenTelemetry context for trace propagation
    pub otel_context: Option<Context>,

    // Pre-extracted correlation IDs for easy access in logging
    pub trace_id: Option<String>,
    pub span_id: Option<String>,

    // Whether this is a streaming request (for real-time SSE journal export)
    pub is_streaming: bool,
}

impl RuntimeContext {
    /// Create a new RuntimeContext with OpenTelemetry trace context
    pub fn with_trace_context(
        run_id: String,
        service_name: String,
        component_name: String,
        tenant_id: String,
        deployment_id: String,
        metadata: HashMap<String, String>,
        otel_context: Context,
        state_manager: Arc<dyn StateManager>,
        is_streaming: bool,
    ) -> Self {
        // Extract trace_id and span_id for logging correlation
        let (trace_id, span_id) = extract_trace_ids(&otel_context);

        Self {
            run_id,
            service_name,
            component_name,
            tenant_id,
            deployment_id,
            metadata,
            state_manager,
            otel_context: Some(otel_context),
            trace_id,
            span_id,
            is_streaming,
        }
    }

    /// Create a basic RuntimeContext without OpenTelemetry context
    pub fn new(
        run_id: String,
        service_name: String,
        component_name: String,
        tenant_id: String,
        deployment_id: String,
        metadata: HashMap<String, String>,
        state_manager: Arc<dyn StateManager>,
    ) -> Self {
        Self {
            run_id,
            service_name,
            component_name,
            tenant_id,
            deployment_id,
            metadata,
            state_manager,
            otel_context: None,
            trace_id: None,
            span_id: None,
            is_streaming: false,
        }
    }
}

/// Extract trace_id and span_id from OpenTelemetry context for logging
fn extract_trace_ids(ctx: &Context) -> (Option<String>, Option<String>) {
    let span = ctx.span();
    let span_ctx = span.span_context();

    if span_ctx.is_valid() {
        (
            Some(span_ctx.trace_id().to_string()),
            Some(span_ctx.span_id().to_string()),
        )
    } else {
        (None, None)
    }
}

pub struct RuntimeCapabilities {
    pub supports_websockets: bool,
    pub supports_sse: bool,
    pub supports_bidirectional: bool,
    pub max_payload_size: usize,
    pub timeout_seconds: u32,
}

#[async_trait::async_trait]
pub trait RuntimeAdapter: Send + Sync {
    async fn handle_request(
        &self,
        ctx: &RuntimeContext,
        request: InvocationRequest,
    ) -> Result<InvocationResponse>;

    async fn handle_stream(
        &self,
        ctx: &RuntimeContext,
        request: StreamingInvocationRequest,
    ) -> Result<StreamingInvocationResponse>;
}

/// Dummy state manager for basic testing
pub struct DummyStateManager;

#[async_trait::async_trait]
impl StateManager for DummyStateManager {
    async fn get(&self, _key: String) -> Result<Vec<u8>> {
        Err(crate::error::SdkError::Other(anyhow::anyhow!(
            "State management not implemented"
        )))
    }

    async fn set(&self, _key: String, _value: Vec<u8>) -> Result<()> {
        Err(crate::error::SdkError::Other(anyhow::anyhow!(
            "State management not implemented"
        )))
    }

    async fn delete(&self, _key: String) -> Result<()> {
        Err(crate::error::SdkError::Other(anyhow::anyhow!(
            "State management not implemented"
        )))
    }
}

/// Entity state load result
#[derive(Debug, Clone)]
pub struct EntityStateLoadResult {
    pub found: bool,
    pub state_json: Vec<u8>,
    pub version: i64,
}

/// Entity state save result
#[derive(Debug, Clone)]
pub struct EntityStateSaveResult {
    pub new_version: i64,
}

/// Entity state manager that communicates with Worker Coordinator via gRPC
/// Implements bulk load/save pattern for entity state operations
pub struct EntityStateManager {
    stream_sender: flume::Sender<crate::pb::ServiceMessage>,
    pending_requests:
        Arc<Mutex<HashMap<String, oneshot::Sender<crate::pb::RuntimeServiceResponse>>>>,
    _tenant_id: String,
    session_id: String,
}

#[cfg(test)]
mod activation_tests {
    use super::*;
    use crate::pb::activation_payload;
    use bytes::Bytes;

    #[test]
    fn execute_decision_requires_complete_fenced_authority() {
        let decision = activation_decision(BeginActivationResponse {
            outcome: BeginActivationOutcome::Execute as i32,
            activation_id: "actv1_example".into(),
            attempt: 1,
            fence_token: b"fence".to_vec(),
            accepted_journal_offset: 7,
            ..Default::default()
        })
        .unwrap();

        assert_eq!(
            decision,
            ActivationDecision::Execute(ActivationExecutionReceipt {
                activation_id: "actv1_example".into(),
                attempt: 1,
                fence_token: b"fence".to_vec(),
                accepted_journal_offset: 7,
                spend: None,
            })
        );

        let error = activation_decision(BeginActivationResponse {
            outcome: BeginActivationOutcome::Execute as i32,
            activation_id: "actv1_example".into(),
            attempt: 1,
            ..Default::default()
        })
        .unwrap_err();
        assert_eq!(error.code(), ErrorCode::InvalidState);
    }

    #[test]
    fn execute_decision_carries_the_spend_reservation() {
        let spend = ActivationSpendReceipt {
            max_output_tokens: 4096,
            reservation_micros: 61_440,
        };
        let decision = activation_decision(BeginActivationResponse {
            outcome: BeginActivationOutcome::Execute as i32,
            activation_id: "actv1_model".into(),
            attempt: 1,
            fence_token: b"fence".to_vec(),
            accepted_journal_offset: 3,
            spend: Some(spend),
            ..Default::default()
        })
        .unwrap();

        assert_eq!(
            decision,
            ActivationDecision::Execute(ActivationExecutionReceipt {
                activation_id: "actv1_model".into(),
                attempt: 1,
                fence_token: b"fence".to_vec(),
                accepted_journal_offset: 3,
                spend: Some(spend),
            })
        );
    }

    #[test]
    fn tool_policy_decisions_carry_their_receipts() {
        let held = activation_decision(BeginActivationResponse {
            outcome: BeginActivationOutcome::ApprovalRequired as i32,
            activation_id: "actv1_tool".into(),
            approval: Some(crate::pb::ActivationApprovalReceipt {
                request_id: "req-1".into(),
            }),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(
            held,
            ActivationDecision::ApprovalRequired {
                activation_id: "actv1_tool".into(),
                request_id: "req-1".into(),
            }
        );
        let missing = activation_decision(BeginActivationResponse {
            outcome: BeginActivationOutcome::ApprovalRequired as i32,
            activation_id: "actv1_tool".into(),
            ..Default::default()
        })
        .unwrap_err();
        assert_eq!(missing.code(), ErrorCode::InvalidState);

        let denied = activation_decision(BeginActivationResponse {
            outcome: BeginActivationOutcome::Denied as i32,
            activation_id: "actv1_tool".into(),
            policy: Some(crate::pb::ActivationPolicyReceipt {
                result: br#"{"error":"rejected"}"#.to_vec(),
                reason: "rejected".into(),
            }),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(
            denied,
            ActivationDecision::Denied {
                activation_id: "actv1_tool".into(),
                result: br#"{"error":"rejected"}"#.to_vec(),
                reason: "rejected".into(),
            }
        );
        let missing = activation_decision(BeginActivationResponse {
            outcome: BeginActivationOutcome::Denied as i32,
            activation_id: "actv1_tool".into(),
            ..Default::default()
        })
        .unwrap_err();
        assert_eq!(missing.code(), ErrorCode::InvalidState);
    }

    #[test]
    fn an_injected_fault_carries_its_error_and_the_attempts_authority() {
        let fault = crate::pb::ActivationInjectedFaultReceipt {
            fault_id: "fault-1".into(),
            kind: "error".into(),
            message: "429: rate limited".into(),
            retryable: true,
        };
        let response = BeginActivationResponse {
            outcome: BeginActivationOutcome::InjectedFault as i32,
            activation_id: "actv1_step".into(),
            attempt: 2,
            fence_token: b"fence".to_vec(),
            accepted_journal_offset: 7,
            injected_fault: Some(fault.clone()),
            ..Default::default()
        };
        assert_eq!(
            activation_decision(response.clone()).unwrap(),
            ActivationDecision::InjectedFault {
                execution: ActivationExecutionReceipt {
                    activation_id: "actv1_step".into(),
                    attempt: 2,
                    fence_token: b"fence".to_vec(),
                    accepted_journal_offset: 7,
                    spend: None,
                },
                fault,
            }
        );
        for broken in [
            BeginActivationResponse {
                injected_fault: None,
                ..response.clone()
            },
            BeginActivationResponse {
                fence_token: Vec::new(),
                ..response
            },
        ] {
            let error = activation_decision(broken).unwrap_err();
            assert_eq!(error.code(), ErrorCode::InvalidState);
        }
    }

    #[test]
    fn an_approval_wait_receipt_needs_its_wait_id() {
        assert_eq!(
            approval_wait_receipt("wait-1".into(), 9, true).unwrap(),
            ApprovalWaitReceipt {
                wait_id: "wait-1".into(),
                accepted_journal_offset: 9,
                replayed: true,
            }
        );
        assert_eq!(
            approval_wait_receipt(String::new(), 9, false)
                .unwrap_err()
                .code(),
            ErrorCode::UnknownOutcome
        );
    }

    fn state_changes() -> ActivationEvidence {
        ActivationEvidence {
            evidence_type: "workflow_state_changes_v1".into(),
            payload: Some(ActivationPayload {
                value: Some(activation_payload::Value::InlineData(b"{}".to_vec())),
            }),
            sha256: vec![7; 32],
        }
    }

    #[test]
    fn a_replayed_step_returns_the_evidence_recorded_with_its_result() {
        let decision = activation_decision(BeginActivationResponse {
            outcome: BeginActivationOutcome::Replay as i32,
            activation_id: "actv1_step".into(),
            attempt: 1,
            replay_result: Some(ActivationPayload::default()),
            replay_evidence: vec![state_changes()],
            ..Default::default()
        })
        .unwrap();
        let ActivationDecision::Replay(receipt) = decision else {
            panic!("expected a replay, got {decision:?}");
        };
        assert_eq!(receipt.evidence, vec![state_changes()]);
    }

    #[test]
    fn a_step_that_ended_in_failure_returns_the_evidence_recorded_with_it() {
        let decision = activation_decision(BeginActivationResponse {
            outcome: BeginActivationOutcome::UnknownOutcome as i32,
            activation_id: "actv1_step".into(),
            unknown_outcome: Some(ActivationUnknownOutcomeReceipt {
                error_code: "CARD_DECLINED".into(),
                ..Default::default()
            }),
            replay_evidence: vec![state_changes()],
            ..Default::default()
        })
        .unwrap();
        let ActivationDecision::UnknownOutcome {
            receipt, evidence, ..
        } = decision
        else {
            panic!("expected an unknown outcome, got {decision:?}");
        };
        assert_eq!(receipt.error_code, "CARD_DECLINED");
        assert_eq!(evidence, vec![state_changes()]);
    }

    #[test]
    fn a_runtime_that_returns_no_evidence_still_replays() {
        // An older runtime never sets the field, so it decodes as empty.
        let decision = activation_decision(BeginActivationResponse {
            outcome: BeginActivationOutcome::Replay as i32,
            activation_id: "actv1_step".into(),
            attempt: 1,
            replay_result: Some(ActivationPayload::default()),
            ..Default::default()
        })
        .unwrap();
        assert!(matches!(
            decision,
            ActivationDecision::Replay(receipt) if receipt.evidence.is_empty()
        ));
    }

    #[test]
    fn replay_decision_preserves_canonical_payload() {
        let payload = ActivationPayload {
            value: Some(activation_payload::Value::InlineData(b"result".to_vec())),
        };
        let decision = activation_decision(BeginActivationResponse {
            outcome: BeginActivationOutcome::Replay as i32,
            activation_id: "actv1_example".into(),
            attempt: 2,
            replay_result: Some(payload.clone()),
            accepted_journal_offset: 11,
            ..Default::default()
        })
        .unwrap();
        assert_eq!(
            decision,
            ActivationDecision::Replay(ActivationReplayReceipt {
                activation_id: "actv1_example".into(),
                attempt: 2,
                result: payload,
                accepted_journal_offset: 11,
                evidence: Vec::new(),
            })
        );
    }

    #[test]
    fn typed_runtime_error_detail_maps_without_parsing_message_text() {
        let detail = ActivationErrorDetail {
            code: ActivationErrorCode::NondeterministicReplay as i32,
            activation_id: "actv1_conflict".into(),
            attempt: 3,
            message: "definition changed".into(),
        };
        let status = tonic::Status::with_details(
            tonic::Code::FailedPrecondition,
            "text is not the contract",
            Bytes::from(detail.encode_to_vec()),
        );

        let error = activation_status_error("BeginActivation", status);

        assert_eq!(error.code(), ErrorCode::NondeterministicReplay);
        assert!(matches!(
            error,
            SdkError::Activation {
                activation_id: Some(ref id),
                attempt: Some(3),
                ..
            } if id == "actv1_conflict"
        ));
    }

    #[test]
    fn rich_runtime_error_detail_maps_without_parsing_message_text() {
        let detail = ActivationErrorDetail {
            code: ActivationErrorCode::IllegalTransition as i32,
            activation_id: "actv1_missing".into(),
            attempt: 1,
            message: "aggregate is not visible".into(),
        };
        let envelope = GoogleRpcStatus {
            code: tonic::Code::FailedPrecondition as i32,
            message: "text is not the contract".into(),
            details: vec![prost_types::Any {
                type_url: ACTIVATION_ERROR_DETAIL_TYPE_URL.into(),
                value: detail.encode_to_vec(),
            }],
        };
        let status = tonic::Status::with_details(
            tonic::Code::FailedPrecondition,
            "text is not the contract",
            Bytes::from(envelope.encode_to_vec()),
        );

        let error = activation_status_error("CompleteActivation", status);

        assert_eq!(error.code(), ErrorCode::IllegalTransition);
        assert!(matches!(
            error,
            SdkError::Activation {
                activation_id: Some(ref id),
                attempt: Some(1),
                ..
            } if id == "actv1_missing"
        ));
    }

    #[test]
    fn required_child_error_detail_is_preserved() {
        let detail = ActivationErrorDetail {
            code: ActivationErrorCode::RequiredChildUnresolved as i32,
            activation_id: "actv1_parent".into(),
            attempt: 0,
            message: "child remains active".into(),
        };
        let status = tonic::Status::with_details(
            tonic::Code::FailedPrecondition,
            "text is not the contract",
            Bytes::from(detail.encode_to_vec()),
        );

        let error = activation_status_error("CompleteActivation", status);

        assert_eq!(error.code(), ErrorCode::RequiredChildUnresolved);
        assert!(matches!(
            error,
            SdkError::Activation {
                activation_id: Some(ref id),
                attempt: None,
                ..
            } if id == "actv1_parent"
        ));
    }

    #[test]
    fn old_runtime_maps_to_durability_unavailable() {
        let error = activation_status_error(
            "BeginActivation",
            tonic::Status::unimplemented("method is unavailable"),
        );
        assert_eq!(error.code(), ErrorCode::DurabilityUnavailable);
        assert_eq!(error.retry_hint(), crate::error::RetryHint::NotRetryable);
    }
}

impl EntityStateManager {
    /// Create a new EntityStateManager with stream access
    pub fn new(
        stream_sender: flume::Sender<crate::pb::ServiceMessage>,
        tenant_id: String,
        session_id: String,
    ) -> Self {
        Self {
            stream_sender,
            pending_requests: Arc::new(Mutex::new(HashMap::new())),
            _tenant_id: tenant_id,
            session_id,
        }
    }

    /// Handle RuntimeServiceResponse from the worker stream
    /// This should be called by the worker when it receives a RuntimeServiceResponse
    pub async fn handle_response(&self, response: crate::pb::RuntimeServiceResponse) {
        let request_id = response.request_id.clone();

        let mut pending = self.pending_requests.lock().await;
        if let Some(sender) = pending.remove(&request_id) {
            let _ = sender.send(response);
        }
    }

    /// Load entire entity state from platform
    pub async fn load_state(
        &self,
        entity_type: String,
        entity_key: String,
    ) -> Result<EntityStateLoadResult> {
        use crate::pb::{
            runtime_service_request, EntityStateLoadRequest, RuntimeServiceRequest, ServiceMessage,
        };

        // Generate unique request ID
        let request_id = uuid::Uuid::new_v4().to_string();

        // Create oneshot channel for response
        let (response_tx, response_rx) = oneshot::channel();

        // Store in pending requests
        self.pending_requests
            .lock()
            .await
            .insert(request_id.clone(), response_tx);

        // Create RuntimeServiceRequest
        let request = RuntimeServiceRequest {
            request_id: request_id.clone(),
            session_id: self.session_id.clone(),
            // This manager serves a whole connection, not one run.
            run_id: String::new(),
            operation: Some(runtime_service_request::Operation::EntityStateLoad(
                EntityStateLoadRequest {
                    entity_type,
                    entity_key,
                    scope: String::new(),    // Default to global scope
                    scope_id: String::new(), // Empty for global scope
                },
            )),
        };

        // Send via worker stream
        let message = ServiceMessage {
            worker_id: String::new(), // Will be filled by worker
            metadata: HashMap::new(),
            message_type: Some(crate::pb::service_message::MessageType::RuntimeService(
                request,
            )),
        };

        self.stream_sender.send_async(message).await.map_err(|e| {
            crate::error::SdkError::Connection {
                message: format!("Failed to send load request: {}", e),
                code: crate::error::ErrorCode::ConnectionFailed,
                source: None,
            }
        })?;

        // Wait for response with timeout
        let response = tokio::time::timeout(std::time::Duration::from_secs(10), response_rx)
            .await
            .map_err(|_| {
                crate::error::SdkError::Other(anyhow::anyhow!("Entity state load timeout"))
            })?
            .map_err(|_| {
                crate::error::SdkError::Other(anyhow::anyhow!("Response channel closed"))
            })?;

        // Check if request succeeded
        if !response.success {
            return Err(crate::error::SdkError::Other(anyhow::anyhow!(
                "Entity state load failed: {}",
                response.error_message
            )));
        }

        // Extract result
        match response.result {
            Some(crate::pb::runtime_service_response::Result::EntityStateLoad(result)) => {
                Ok(EntityStateLoadResult {
                    found: result.found,
                    state_json: result.state_json,
                    version: result.version,
                })
            }
            _ => Err(crate::error::SdkError::Other(anyhow::anyhow!(
                "Unexpected response type for entity state load"
            ))),
        }
    }

    /// Save entire entity state to platform with optimistic locking
    pub async fn save_state(
        &self,
        entity_type: String,
        entity_key: String,
        state_json: Vec<u8>,
        expected_version: i64,
    ) -> Result<EntityStateSaveResult> {
        use crate::pb::{
            runtime_service_request, EntityStateSaveRequest, RuntimeServiceRequest, ServiceMessage,
        };

        // Generate unique request ID
        let request_id = uuid::Uuid::new_v4().to_string();

        // Create oneshot channel for response
        let (response_tx, response_rx) = oneshot::channel();

        // Store in pending requests
        self.pending_requests
            .lock()
            .await
            .insert(request_id.clone(), response_tx);

        // Create RuntimeServiceRequest
        let request = RuntimeServiceRequest {
            request_id: request_id.clone(),
            session_id: self.session_id.clone(),
            // This manager serves a whole connection, not one run.
            run_id: String::new(),
            operation: Some(runtime_service_request::Operation::EntityStateSave(
                EntityStateSaveRequest {
                    entity_type,
                    entity_key,
                    state_json,
                    expected_version,
                    scope: String::new(),    // Default to global scope
                    scope_id: String::new(), // Empty for global scope
                },
            )),
        };

        // Send via worker stream
        let message = ServiceMessage {
            worker_id: String::new(), // Will be filled by worker
            metadata: HashMap::new(),
            message_type: Some(crate::pb::service_message::MessageType::RuntimeService(
                request,
            )),
        };

        self.stream_sender.send_async(message).await.map_err(|e| {
            crate::error::SdkError::Connection {
                message: format!("Failed to send save request: {}", e),
                code: crate::error::ErrorCode::ConnectionFailed,
                source: None,
            }
        })?;

        // Wait for response with timeout
        let response = tokio::time::timeout(std::time::Duration::from_secs(10), response_rx)
            .await
            .map_err(|_| {
                crate::error::SdkError::Other(anyhow::anyhow!("Entity state save timeout"))
            })?
            .map_err(|_| {
                crate::error::SdkError::Other(anyhow::anyhow!("Response channel closed"))
            })?;

        // Check if request succeeded
        if !response.success {
            return Err(crate::error::SdkError::Other(anyhow::anyhow!(
                "Entity state save failed: {}",
                response.error_message
            )));
        }

        // Extract result
        match response.result {
            Some(crate::pb::runtime_service_response::Result::EntityStateSave(result)) => {
                Ok(EntityStateSaveResult {
                    new_version: result.new_version,
                })
            }
            _ => Err(crate::error::SdkError::Other(anyhow::anyhow!(
                "Unexpected response type for entity state save"
            ))),
        }
    }

    // -------------------------------------------------------------------
    // Session / Message operations
    // -------------------------------------------------------------------

    /// Send a message to a conversation thread
    pub async fn send_message(
        &self,
        correlation_id: String,
        message_type: String,
        payload: Vec<u8>,
        from_service: String,
    ) -> Result<String> {
        use crate::pb::{
            runtime_service_request, MessageSendRequest, RuntimeServiceRequest, ServiceMessage,
        };

        let request_id = uuid::Uuid::new_v4().to_string();
        let (response_tx, response_rx) = oneshot::channel();
        self.pending_requests
            .lock()
            .await
            .insert(request_id.clone(), response_tx);

        let request = RuntimeServiceRequest {
            request_id: request_id.clone(),
            session_id: self.session_id.clone(),
            // This manager serves a whole connection, not one run.
            run_id: String::new(),
            operation: Some(runtime_service_request::Operation::MessageSend(
                MessageSendRequest {
                    correlation_id,
                    message_type,
                    payload,
                    from_service,
                },
            )),
        };

        let message = ServiceMessage {
            worker_id: String::new(),
            metadata: HashMap::new(),
            message_type: Some(crate::pb::service_message::MessageType::RuntimeService(
                request,
            )),
        };

        self.stream_sender.send_async(message).await.map_err(|e| {
            crate::error::SdkError::Connection {
                message: format!("Failed to send message request: {}", e),
                code: crate::error::ErrorCode::ConnectionFailed,
                source: None,
            }
        })?;

        let response = tokio::time::timeout(std::time::Duration::from_secs(10), response_rx)
            .await
            .map_err(|_| crate::error::SdkError::Other(anyhow::anyhow!("Message send timeout")))?
            .map_err(|_| {
                crate::error::SdkError::Other(anyhow::anyhow!("Response channel closed"))
            })?;

        if !response.success {
            return Err(crate::error::SdkError::Other(anyhow::anyhow!(
                "Message send failed: {}",
                response.error_message
            )));
        }

        match response.result {
            Some(crate::pb::runtime_service_response::Result::MessageSend(result)) => {
                Ok(result.message_id)
            }
            _ => Err(crate::error::SdkError::Other(anyhow::anyhow!(
                "Unexpected response type for message send"
            ))),
        }
    }

    /// List messages in a conversation by correlation ID
    pub async fn list_messages(&self, correlation_id: String, limit: i32) -> Result<Vec<Vec<u8>>> {
        use crate::pb::{
            runtime_service_request, MessageListRequest, RuntimeServiceRequest, ServiceMessage,
        };

        let request_id = uuid::Uuid::new_v4().to_string();
        let (response_tx, response_rx) = oneshot::channel();
        self.pending_requests
            .lock()
            .await
            .insert(request_id.clone(), response_tx);

        let request = RuntimeServiceRequest {
            request_id: request_id.clone(),
            session_id: self.session_id.clone(),
            // This manager serves a whole connection, not one run.
            run_id: String::new(),
            operation: Some(runtime_service_request::Operation::MessageList(
                MessageListRequest {
                    correlation_id,
                    limit,
                    after_message_id: String::new(),
                },
            )),
        };

        let message = ServiceMessage {
            worker_id: String::new(),
            metadata: HashMap::new(),
            message_type: Some(crate::pb::service_message::MessageType::RuntimeService(
                request,
            )),
        };

        self.stream_sender.send_async(message).await.map_err(|e| {
            crate::error::SdkError::Connection {
                message: format!("Failed to send message list request: {}", e),
                code: crate::error::ErrorCode::ConnectionFailed,
                source: None,
            }
        })?;

        let response = tokio::time::timeout(std::time::Duration::from_secs(10), response_rx)
            .await
            .map_err(|_| crate::error::SdkError::Other(anyhow::anyhow!("Message list timeout")))?
            .map_err(|_| {
                crate::error::SdkError::Other(anyhow::anyhow!("Response channel closed"))
            })?;

        if !response.success {
            return Err(crate::error::SdkError::Other(anyhow::anyhow!(
                "Message list failed: {}",
                response.error_message
            )));
        }

        match response.result {
            Some(crate::pb::runtime_service_response::Result::MessageList(result)) => {
                Ok(result.messages)
            }
            _ => Err(crate::error::SdkError::Other(anyhow::anyhow!(
                "Unexpected response type for message list"
            ))),
        }
    }

    /// Create a session
    pub async fn create_session(
        &self,
        session_id: String,
        component_name: String,
        session_type: String,
    ) -> Result<String> {
        use crate::pb::{
            runtime_service_request, RuntimeServiceRequest, ServiceMessage, SessionCreateRequest,
        };

        let request_id = uuid::Uuid::new_v4().to_string();
        let (response_tx, response_rx) = oneshot::channel();
        self.pending_requests
            .lock()
            .await
            .insert(request_id.clone(), response_tx);

        let request = RuntimeServiceRequest {
            request_id: request_id.clone(),
            session_id: self.session_id.clone(),
            // This manager serves a whole connection, not one run.
            run_id: String::new(),
            operation: Some(runtime_service_request::Operation::SessionCreate(
                SessionCreateRequest {
                    session_id,
                    component_name,
                    session_type,
                    state: vec![],
                    metadata: vec![],
                    expires_at_ns: 0,
                },
            )),
        };

        let message = ServiceMessage {
            worker_id: String::new(),
            metadata: HashMap::new(),
            message_type: Some(crate::pb::service_message::MessageType::RuntimeService(
                request,
            )),
        };

        self.stream_sender.send_async(message).await.map_err(|e| {
            crate::error::SdkError::Connection {
                message: format!("Failed to send session create request: {}", e),
                code: crate::error::ErrorCode::ConnectionFailed,
                source: None,
            }
        })?;

        let response = tokio::time::timeout(std::time::Duration::from_secs(10), response_rx)
            .await
            .map_err(|_| crate::error::SdkError::Other(anyhow::anyhow!("Session create timeout")))?
            .map_err(|_| {
                crate::error::SdkError::Other(anyhow::anyhow!("Response channel closed"))
            })?;

        if !response.success {
            return Err(crate::error::SdkError::Other(anyhow::anyhow!(
                "Session create failed: {}",
                response.error_message
            )));
        }

        match response.result {
            Some(crate::pb::runtime_service_response::Result::SessionCreate(result)) => {
                Ok(result.session_id)
            }
            _ => Err(crate::error::SdkError::Other(anyhow::anyhow!(
                "Unexpected response type for session create"
            ))),
        }
    }
}
