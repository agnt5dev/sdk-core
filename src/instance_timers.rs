//! Timers on an agent instance, set and cancelled by key from one of the
//! instance's runs.
//!
//! A run of a keyed agent sets a timer on its own instance through the
//! engine's `SetInstanceTimer` RPC. The runtime fixes the due time from its
//! own clock and names the timer from the run and the setting step, so a
//! retry of the same step answers the timer it first set. These types are
//! what the language bindings see; the generated protobuf types stay behind
//! them.

use crate::error::{instance_rpc_code, ErrorCode, SdkError};
use crate::pb;

/// A timer on an agent instance, as the runtime answered it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstanceTimerInfo {
    pub timer_id: String,
    pub key: String,
    /// `pending`, `fired`, `taken`, `cancelled` or `replaced`.
    pub state: String,
    /// When it is due, by the runtime's clock, in nanoseconds since the epoch.
    pub due_at_ns: i64,
    pub thread_id: String,
    /// The event's data, as JSON.
    pub content: Vec<u8>,
    pub set_at_ns: i64,
    pub set_by_run_id: String,
    /// The id of its waiting event, once it has fired.
    pub event_id: Option<String>,
    /// The run that took its event, once taken.
    pub taken_by_run_id: Option<String>,
}

impl From<pb::InstanceTimer> for InstanceTimerInfo {
    fn from(timer: pb::InstanceTimer) -> Self {
        let present = |value: String| (!value.is_empty()).then_some(value);
        Self {
            timer_id: timer.timer_id,
            key: timer.key,
            state: timer.state,
            due_at_ns: timer.due_at_ns,
            thread_id: timer.thread_id,
            content: timer.content,
            set_at_ns: timer.set_at_ns,
            set_by_run_id: timer.set_by_run_id,
            event_id: present(timer.event_id),
            taken_by_run_id: present(timer.taken_by_run_id),
        }
    }
}

/// What a run asks for when it sets a timer on its own instance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SetInstanceTimer {
    /// The timer's key within the instance. `None` lets the runtime derive
    /// one from the step, so every step without a key sets its own timer.
    pub key: Option<String>,
    /// How long after the runtime accepts the request the timer is due.
    pub delay: std::time::Duration,
    /// The event's data, as JSON.
    pub content: Vec<u8>,
    /// The setting step's stable key within the run.
    pub step_key: String,
    /// The thread the timer's event joins.
    pub thread_id: String,
}

/// What cancelling a key found. Cancel wins over a fired event no run has
/// taken yet: that event is withdrawn and no run sees it. More outcomes may
/// come, so a binding matching on it needs an arm for one it doesn't know.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum InstanceTimerCancelOutcome {
    /// The timer had not fired; it never will.
    CancelledPending,
    /// The timer had fired and its event was waiting; the event is gone.
    CancelledFired,
    /// A run already took the timer's event, so it can't be withdrawn.
    AlreadyTaken,
    /// The key's timer was already cancelled.
    AlreadyCancelled,
    /// The instance has no timer with this key.
    NotFound,
}

/// The answer to a cancel: what it found, and the timer as it now stands
/// (`None` when no timer has the key).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstanceTimerCancel {
    pub outcome: InstanceTimerCancelOutcome,
    pub timer: Option<InstanceTimerInfo>,
}

impl TryFrom<pb::CancelInstanceTimerResponse> for InstanceTimerCancel {
    type Error = SdkError;

    fn try_from(response: pb::CancelInstanceTimerResponse) -> Result<Self, SdkError> {
        use pb::InstanceTimerCancelOutcome as Wire;
        let outcome = match Wire::try_from(response.outcome) {
            Ok(Wire::CancelledPending) => InstanceTimerCancelOutcome::CancelledPending,
            Ok(Wire::CancelledFired) => InstanceTimerCancelOutcome::CancelledFired,
            Ok(Wire::AlreadyTaken) => InstanceTimerCancelOutcome::AlreadyTaken,
            Ok(Wire::AlreadyCancelled) => InstanceTimerCancelOutcome::AlreadyCancelled,
            Ok(Wire::NotFound) => InstanceTimerCancelOutcome::NotFound,
            // An answer without an outcome can't say whether the timer is
            // still live, so it must not read as either.
            Ok(Wire::Unspecified) | Err(_) => {
                return Err(SdkError::InstanceTimer {
                    message: format!(
                        "CancelInstanceTimer answered an unknown outcome {}",
                        response.outcome
                    ),
                    code: ErrorCode::InternalError,
                    source: None,
                })
            }
        };
        let timer = response.timer.map(InstanceTimerInfo::from);
        if timer.is_none() && outcome != InstanceTimerCancelOutcome::NotFound {
            return Err(SdkError::InstanceTimer {
                message: format!("CancelInstanceTimer answered {outcome:?} without the timer"),
                code: ErrorCode::InternalError,
                source: None,
            });
        }
        Ok(Self { outcome, timer })
    }
}

/// Why the runtime refused a set under its timer limits, with the numbers the
/// limit's error names. Only the fields of its own reason are set.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct InstanceTimerRefusal {
    /// `TimerLimitReached`: how many timers an instance may have pending.
    pub limit: i64,
    /// `TimerTooLarge`: the content's size and the limit, in bytes.
    pub size_bytes: i64,
    pub limit_bytes: i64,
    /// `TimerTooFar`: when the timer would have been due, in nanoseconds
    /// since the epoch by the runtime's clock, and the longest delay.
    pub due_at_ns: i64,
    pub longest_delay_ms: i64,
}

impl InstanceTimerRefusal {
    /// The refusal a timer error carries, when the runtime refused a set
    /// under its limits. `None` for any other error.
    pub fn of(error: &SdkError) -> Option<Self> {
        match error {
            SdkError::InstanceTimer {
                source: Some(status),
                ..
            } => decode_refusal(status.details()).map(|(_, refusal)| refusal),
            _ => None,
        }
    }
}

#[derive(Clone, PartialEq, prost::Message)]
struct GoogleRpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
    #[prost(message, repeated, tag = "3")]
    details: Vec<prost_types::Any>,
}

const INSTANCE_TIMER_REFUSAL_TYPE_URL: &str = "type.googleapis.com/api.v1.InstanceTimerRefusal";

/// The limit's code and numbers from a refused set's status details. A
/// reason this SDK doesn't know reads as no refusal, so the status maps by
/// its code as before.
fn decode_refusal(details: &[u8]) -> Option<(ErrorCode, InstanceTimerRefusal)> {
    use pb::InstanceTimerRefusalReason as Reason;
    use prost::Message;
    let envelope = GoogleRpcStatus::decode(details).ok()?;
    let detail = envelope
        .details
        .into_iter()
        .find(|detail| detail.type_url == INSTANCE_TIMER_REFUSAL_TYPE_URL)?;
    let refusal = pb::InstanceTimerRefusal::decode(detail.value.as_slice()).ok()?;
    let code = match Reason::try_from(refusal.reason).ok()? {
        Reason::TooFar => ErrorCode::TimerTooFar,
        Reason::LimitReached => ErrorCode::TimerLimitReached,
        Reason::TooLarge => ErrorCode::TimerTooLarge,
        Reason::Unspecified => return None,
    };
    Some((
        code,
        InstanceTimerRefusal {
            limit: refusal.limit,
            size_bytes: refusal.size_bytes,
            limit_bytes: refusal.limit_bytes,
            due_at_ns: refusal.due_at_ns,
            longest_delay_ms: refusal.longest_delay_ms,
        },
    ))
}

/// Turn a refused instance-timer RPC into a typed error. Callers branch on
/// [`SdkError::code`], never on the message.
pub(crate) fn instance_timer_status_error(operation: &str, status: tonic::Status) -> SdkError {
    // A set the timer limits refused carries its reason; otherwise the
    // runtime has instance timer keys off, or predates them.
    let code = match decode_refusal(status.details()) {
        Some((code, _)) => code,
        None => instance_rpc_code(&status, ErrorCode::InstanceTimersNotEnabled),
    };
    SdkError::InstanceTimer {
        message: format!("{operation} failed: {}", status.message()),
        code,
        source: Some(Box::new(status)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_answer_maps_to_the_timer_with_empty_ids_as_none() {
        let info = InstanceTimerInfo::from(pb::InstanceTimer {
            timer_id: "timer-1".into(),
            key: "k1".into(),
            state: "pending".into(),
            due_at_ns: 7,
            thread_id: "pr-42".into(),
            content: br#"{"message":"check"}"#.to_vec(),
            set_at_ns: 3,
            set_by_run_id: "run-1".into(),
            event_id: String::new(),
            taken_by_run_id: String::new(),
        });
        assert_eq!(info.timer_id, "timer-1");
        assert_eq!(info.due_at_ns, 7);
        assert_eq!(info.event_id, None);
        assert_eq!(info.taken_by_run_id, None);
    }

    #[test]
    fn refusals_map_to_codes() {
        for (status, code) in [
            (
                tonic::Status::unimplemented("off"),
                ErrorCode::InstanceTimersNotEnabled,
            ),
            (
                tonic::Status::invalid_argument("bad key"),
                ErrorCode::InvalidInput,
            ),
            (
                tonic::Status::failed_precondition("stale"),
                ErrorCode::StaleAuthority,
            ),
            (
                tonic::Status::not_found("routed to the wrong node"),
                ErrorCode::InternalError,
            ),
        ] {
            let error = instance_timer_status_error("SetInstanceTimer", status);
            assert_eq!(error.code(), code);
            assert!(!error.is_retryable());
        }
    }

    /// A refused set as the runtime answers it: INVALID_ARGUMENT with the
    /// refusal in a google.rpc.Status's details.
    fn refused(refusal: pb::InstanceTimerRefusal) -> tonic::Status {
        use prost::Message;
        let envelope = GoogleRpcStatus {
            code: tonic::Code::InvalidArgument as i32,
            message: refusal.message.clone(),
            details: vec![prost_types::Any {
                type_url: INSTANCE_TIMER_REFUSAL_TYPE_URL.into(),
                value: refusal.encode_to_vec(),
            }],
        };
        tonic::Status::with_details(
            tonic::Code::InvalidArgument,
            refusal.message,
            envelope.encode_to_vec().into(),
        )
    }

    #[test]
    fn each_refusal_maps_to_its_code_and_numbers() {
        use pb::InstanceTimerRefusalReason as Reason;
        for (refusal, code, expected) in [
            (
                pb::InstanceTimerRefusal {
                    reason: Reason::TooFar as i32,
                    message: "too far".into(),
                    due_at_ns: 7,
                    longest_delay_ms: 34_560_000_000,
                    ..Default::default()
                },
                ErrorCode::TimerTooFar,
                InstanceTimerRefusal {
                    due_at_ns: 7,
                    longest_delay_ms: 34_560_000_000,
                    ..Default::default()
                },
            ),
            (
                pb::InstanceTimerRefusal {
                    reason: Reason::LimitReached as i32,
                    message: "limit".into(),
                    limit: 100,
                    ..Default::default()
                },
                ErrorCode::TimerLimitReached,
                InstanceTimerRefusal {
                    limit: 100,
                    ..Default::default()
                },
            ),
            (
                pb::InstanceTimerRefusal {
                    reason: Reason::TooLarge as i32,
                    message: "large".into(),
                    size_bytes: 17_000,
                    limit_bytes: 16_384,
                    ..Default::default()
                },
                ErrorCode::TimerTooLarge,
                InstanceTimerRefusal {
                    size_bytes: 17_000,
                    limit_bytes: 16_384,
                    ..Default::default()
                },
            ),
        ] {
            let error = instance_timer_status_error("SetInstanceTimer", refused(refusal));
            assert_eq!(error.code(), code);
            assert!(!error.is_retryable());
            assert_eq!(InstanceTimerRefusal::of(&error), Some(expected));
        }
    }

    #[test]
    fn a_status_without_a_refusal_maps_by_its_code() {
        let error = instance_timer_status_error(
            "SetInstanceTimer",
            tonic::Status::invalid_argument("bad key"),
        );
        assert_eq!(error.code(), ErrorCode::InvalidInput);
        assert_eq!(InstanceTimerRefusal::of(&error), None);
        // A reason this SDK doesn't know maps as the bare status does.
        let unknown = instance_timer_status_error(
            "SetInstanceTimer",
            refused(pb::InstanceTimerRefusal {
                reason: 99,
                ..Default::default()
            }),
        );
        assert_eq!(unknown.code(), ErrorCode::InvalidInput);
    }

    #[test]
    fn a_refusal_keeps_the_runtimes_answer_as_its_cause() {
        let error = instance_timer_status_error(
            "CancelInstanceTimer",
            tonic::Status::unavailable("not applied yet"),
        );
        assert!(error.is_retryable());
        let cause = std::error::Error::source(&error).expect("the status is the cause");
        assert!(cause.to_string().contains("not applied yet"));
    }

    fn timer(state: &str) -> pb::InstanceTimer {
        pb::InstanceTimer {
            timer_id: "timer-1".into(),
            key: "k1".into(),
            state: state.into(),
            ..Default::default()
        }
    }

    #[test]
    fn each_cancel_outcome_maps_to_its_variant() {
        use pb::InstanceTimerCancelOutcome as Wire;
        for (wire, outcome, state) in [
            (
                Wire::CancelledPending,
                InstanceTimerCancelOutcome::CancelledPending,
                "cancelled",
            ),
            (
                Wire::CancelledFired,
                InstanceTimerCancelOutcome::CancelledFired,
                "cancelled",
            ),
            (
                Wire::AlreadyTaken,
                InstanceTimerCancelOutcome::AlreadyTaken,
                "taken",
            ),
            (
                Wire::AlreadyCancelled,
                InstanceTimerCancelOutcome::AlreadyCancelled,
                "cancelled",
            ),
        ] {
            let cancel = InstanceTimerCancel::try_from(pb::CancelInstanceTimerResponse {
                outcome: wire as i32,
                timer: Some(timer(state)),
            })
            .unwrap();
            assert_eq!(cancel.outcome, outcome);
            assert_eq!(cancel.timer.unwrap().state, state);
        }
    }

    #[test]
    fn not_found_has_no_timer() {
        let cancel = InstanceTimerCancel::try_from(pb::CancelInstanceTimerResponse {
            outcome: pb::InstanceTimerCancelOutcome::NotFound as i32,
            timer: None,
        })
        .unwrap();
        assert_eq!(cancel.outcome, InstanceTimerCancelOutcome::NotFound);
        assert_eq!(cancel.timer, None);
    }

    #[test]
    fn an_answer_without_an_outcome_is_an_error() {
        for outcome in [0, 99] {
            let error = InstanceTimerCancel::try_from(pb::CancelInstanceTimerResponse {
                outcome,
                timer: Some(timer("pending")),
            })
            .unwrap_err();
            assert_eq!(error.code(), ErrorCode::InternalError);
        }
    }

    #[test]
    fn a_found_outcome_without_the_timer_is_an_error() {
        let error = InstanceTimerCancel::try_from(pb::CancelInstanceTimerResponse {
            outcome: pb::InstanceTimerCancelOutcome::CancelledPending as i32,
            timer: None,
        })
        .unwrap_err();
        assert_eq!(error.code(), ErrorCode::InternalError);
    }
}
