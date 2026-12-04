//! Timers on an agent instance, set by key from one of the instance's runs.
//!
//! A run of a keyed agent sets a timer on its own instance through the
//! engine's `SetInstanceTimer` RPC. The runtime fixes the due time from its
//! own clock and names the timer from the run and the setting step, so a
//! retry of the same step answers the timer it first set. These types are
//! what the language bindings see; the generated protobuf types stay behind
//! them.

use crate::error::{ErrorCode, SdkError};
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
    pub delay_ms: i64,
    /// The event's data, as JSON.
    pub content: Vec<u8>,
    /// The setting step's stable key within the run.
    pub step_key: String,
    /// The thread the timer's event joins.
    pub thread_id: String,
}

/// Turn a refused instance-timer RPC into a typed error. Callers branch on
/// [`SdkError::code`], never on the message.
pub(crate) fn instance_timer_status_error(operation: &str, status: tonic::Status) -> SdkError {
    let code = match status.code() {
        // The runtime has instance timer keys off, or predates them.
        tonic::Code::Unimplemented => ErrorCode::InstanceTimersNotEnabled,
        tonic::Code::InvalidArgument => ErrorCode::InvalidInput,
        // The run's lease moved on: this attempt no longer speaks for it.
        tonic::Code::FailedPrecondition => ErrorCode::StaleAuthority,
        tonic::Code::NotFound => ErrorCode::InvalidState,
        tonic::Code::ResourceExhausted => ErrorCode::ResourceExhausted,
        tonic::Code::Unavailable | tonic::Code::DeadlineExceeded => ErrorCode::ServiceUnavailable,
        _ => ErrorCode::InternalError,
    };
    SdkError::InstanceTimer {
        message: format!("{operation} failed: {}", status.message()),
        code,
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
        ] {
            let error = instance_timer_status_error("SetInstanceTimer", status);
            assert_eq!(error.code(), code);
            assert!(!error.is_retryable());
        }
    }
}
