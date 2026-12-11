//! Messages an agent instance's run sends out.
//!
//! A run of a keyed agent sends a message through the engine's
//! `SendInstanceMessage` RPC. The runtime answers once the message is
//! recorded, never waiting for a delivery, and names the message from the run
//! and the sending step, so a retry of the same step answers the message it
//! first recorded. A refusal, such as a limit being reached, is an answer the
//! caller shows its own code, not an error. These types are what the language
//! bindings see; the generated protobuf types stay behind them.

use crate::error::{ErrorCode, SdkError};
use crate::pb;

/// What a run asks for when it sends a message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SendInstanceMessage {
    /// What the message says.
    pub text: String,
    /// The recipient's user id. `None` sends to the instance's default
    /// recipient, which the runtime picks.
    pub to: Option<String>,
    /// An optional name the message history shows.
    pub key: Option<String>,
    /// The sending step's stable key within the run. Empty asks the runtime
    /// for the id an older SDK gets.
    pub step_key: String,
}

/// A message the runtime recorded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SentInstanceMessage {
    pub message_id: String,
    /// Always `queued`: the send never waits for a delivery.
    pub status: String,
    pub recipient: String,
    pub thread_id: String,
}

/// How the runtime answered a send. More outcomes may come, so a binding
/// matching on it needs an arm for one it doesn't know.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum InstanceMessageOutcome {
    /// The message is recorded.
    Sent(SentInstanceMessage),
    /// Nothing was recorded. `code` is stable, such as `waiting_limit`, and
    /// `reason` is one sentence saying what to do next.
    Refused { code: String, reason: String },
}

impl TryFrom<pb::SendInstanceMessageResponse> for InstanceMessageOutcome {
    type Error = SdkError;

    fn try_from(response: pb::SendInstanceMessageResponse) -> Result<Self, SdkError> {
        use pb::send_instance_message_response::Outcome;
        match response.outcome {
            Some(Outcome::Sent(sent)) => Ok(Self::Sent(SentInstanceMessage {
                message_id: sent.message_id,
                status: sent.status,
                recipient: sent.recipient,
                thread_id: sent.thread_id,
            })),
            Some(Outcome::Refused(refusal)) => Ok(Self::Refused {
                code: refusal.code,
                reason: refusal.reason,
            }),
            // An answer that says neither can't tell the caller whether a
            // message went out, so it must not read as either.
            None => Err(SdkError::InstanceMessage {
                message: "SendInstanceMessage answered with no outcome".into(),
                code: ErrorCode::InternalError,
                source: None,
            }),
        }
    }
}

/// Turn a failed send RPC into a typed error. Callers branch on
/// [`SdkError::code`], never on the message.
pub(crate) fn instance_message_status_error(status: tonic::Status) -> SdkError {
    let code = match status.code() {
        // The runtime has instance sends off, or predates them.
        tonic::Code::Unimplemented => ErrorCode::InstanceSendNotEnabled,
        tonic::Code::InvalidArgument => ErrorCode::InvalidInput,
        // The run's lease moved on: this attempt no longer speaks for it.
        tonic::Code::FailedPrecondition => ErrorCode::StaleAuthority,
        tonic::Code::Unavailable | tonic::Code::DeadlineExceeded => ErrorCode::ServiceUnavailable,
        _ => ErrorCode::InternalError,
    };
    SdkError::InstanceMessage {
        message: format!("SendInstanceMessage failed: {}", status.message()),
        code,
        source: Some(Box::new(status)),
    }
}
