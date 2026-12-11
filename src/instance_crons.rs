//! Crons on an agent instance, set, cancelled and listed by key from one of
//! the instance's runs.
//!
//! A cron is a recurring timer on one instance: a five-field expression in a
//! named time zone. A run sets one on its own instance through the engine's
//! `SetInstanceCron` RPC, which replaces the cron with that key from its next
//! occurrence. The runtime keeps one result per setting step, so a retry of
//! the same step answers what the first set decided. These types are what
//! the language bindings see; the generated protobuf types stay behind them.

use crate::error::{ErrorCode, SdkError};
use crate::pb;

/// A cron on an agent instance, as the runtime answered it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstanceCronInfo {
    /// The cron's key within the instance.
    pub key: String,
    /// Five fields: minute, hour, day of month, month and day of week.
    pub cron: String,
    /// An IANA time zone, such as `Europe/Berlin`.
    pub timezone: String,
    /// The content each occurrence's event carries, as JSON.
    pub content: Vec<u8>,
    /// The thread every occurrence joins; `None` starts a new one each time.
    pub thread_id: Option<String>,
    /// What happens to missed occurrences: `fire_once` or `skip`.
    pub missed: String,
    /// Goes up by one on each replacement; an identical set keeps it.
    pub version: i64,
    /// The next occurrence, in nanoseconds since the epoch; `None` when the
    /// expression has none ahead or the cron is cancelled.
    pub next_occurrence_ns: Option<i64>,
    /// The first scheduled occurrence of its last event, in nanoseconds
    /// since the epoch; `None` before its first fire.
    pub last_fired_ns: Option<i64>,
    /// The run that set it; `None` when the customer's backend set it.
    pub set_by_run_id: Option<String>,
    /// When it was set, or last replaced, in nanoseconds since the epoch.
    pub set_at_ns: i64,
    /// `active` or `cancelled`.
    pub state: String,
}

impl From<pb::InstanceCron> for InstanceCronInfo {
    fn from(cron: pb::InstanceCron) -> Self {
        // The wire marks "none" with an empty string or a zero instant.
        let present = |value: String| (!value.is_empty()).then_some(value);
        let instant = |ns: i64| (ns != 0).then_some(ns);
        Self {
            key: cron.key,
            cron: cron.cron,
            timezone: cron.timezone,
            content: cron.content,
            thread_id: present(cron.thread_id),
            missed: cron.missed,
            version: cron.version,
            next_occurrence_ns: instant(cron.next_occurrence_ns),
            last_fired_ns: instant(cron.last_fired_ns),
            set_by_run_id: present(cron.set_by_run_id),
            set_at_ns: cron.set_at_ns,
            state: cron.state,
        }
    }
}

/// What a cron does with occurrences it missed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum MissedFire {
    /// One event stands for all the missed occurrences.
    #[default]
    FireOnce,
    /// No event; the skipped stretch is recorded.
    Skip,
}

impl MissedFire {
    /// The name the runtime takes: `fire_once` or `skip`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::FireOnce => "fire_once",
            Self::Skip => "skip",
        }
    }
}

impl std::str::FromStr for MissedFire {
    type Err = SdkError;

    fn from_str(name: &str) -> Result<Self, SdkError> {
        match name {
            "fire_once" => Ok(Self::FireOnce),
            "skip" => Ok(Self::Skip),
            other => Err(SdkError::InstanceCron {
                message: format!("missed must be \"fire_once\" or \"skip\", not {other:?}"),
                code: ErrorCode::InvalidInput,
                source: None,
            }),
        }
    }
}

/// What a run asks for when it sets a cron on its own instance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SetInstanceCron {
    /// The cron's key within the instance. A key in use is replaced.
    pub key: String,
    /// Five fields: minute, hour, day of month, month and day of week.
    pub cron: String,
    /// An IANA time zone; there is no default.
    pub timezone: String,
    /// The content each occurrence's event carries, as JSON.
    pub content: Vec<u8>,
    /// The thread every occurrence joins; `None` starts a new one each time.
    pub thread_id: Option<String>,
    /// What happens to occurrences that fire late.
    pub missed: MissedFire,
    /// The setting step's stable key within the run.
    pub step_key: String,
}

/// What a set decided. The three refusals are answers, not errors, because
/// the runtime decides them from the request and keeps the limit refusal as
/// the step's result: a binding records them like a success, so a replay
/// refuses the same way. More outcomes may come, so a binding matching on it
/// needs an arm for one it doesn't know.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum InstanceCronSetOutcome {
    /// A new cron, or a replacement at the next version.
    Set,
    /// The cron already had this definition; nothing changed.
    Unchanged,
    /// The expression, time zone or key was refused; nothing was set.
    Invalid { reason: String },
    /// The instance has the cron limit; nothing was set.
    LimitReached { limit: u64 },
    /// The content is over the limit; nothing was set.
    TooLarge { size_bytes: u64, limit_bytes: u64 },
}

/// The answer to a set: what it decided, and the cron as it now stands
/// (`None` for a refusal).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstanceCronSet {
    /// What the set decided.
    pub outcome: InstanceCronSetOutcome,
    /// The cron as it now stands.
    pub cron: Option<InstanceCronInfo>,
}

fn unknown_answer(message: String) -> SdkError {
    SdkError::InstanceCron {
        message,
        code: ErrorCode::InternalError,
        source: None,
    }
}

/// A limit or size the runtime answered. A negative one is a broken answer,
/// not a zero.
fn byte_or_cron_count(field: &str, value: i64) -> Result<u64, SdkError> {
    u64::try_from(value).map_err(|_| {
        unknown_answer(format!(
            "SetInstanceCron answered a negative {field} ({value})"
        ))
    })
}

impl TryFrom<pb::SetInstanceCronResponse> for InstanceCronSet {
    type Error = SdkError;

    fn try_from(response: pb::SetInstanceCronResponse) -> Result<Self, SdkError> {
        use pb::InstanceCronSetOutcome as Wire;
        let outcome = match Wire::try_from(response.outcome) {
            Ok(Wire::Set) => InstanceCronSetOutcome::Set,
            Ok(Wire::Unchanged) => InstanceCronSetOutcome::Unchanged,
            Ok(Wire::Invalid) => InstanceCronSetOutcome::Invalid {
                reason: response.reason,
            },
            Ok(Wire::LimitReached) => InstanceCronSetOutcome::LimitReached {
                limit: byte_or_cron_count("limit", response.limit)?,
            },
            Ok(Wire::TooLarge) => InstanceCronSetOutcome::TooLarge {
                size_bytes: byte_or_cron_count("size_bytes", response.size_bytes)?,
                limit_bytes: byte_or_cron_count("limit_bytes", response.limit_bytes)?,
            },
            // An answer without an outcome can't say whether the cron is set,
            // so it must not read as either.
            Ok(Wire::Unspecified) | Err(_) => {
                return Err(unknown_answer(format!(
                    "SetInstanceCron answered an unknown outcome {}",
                    response.outcome
                )))
            }
        };
        let cron = response.cron.map(InstanceCronInfo::from);
        let committed = matches!(
            outcome,
            InstanceCronSetOutcome::Set | InstanceCronSetOutcome::Unchanged
        );
        if committed && cron.is_none() {
            return Err(unknown_answer(format!(
                "SetInstanceCron answered {outcome:?} without the cron"
            )));
        }
        Ok(Self { outcome, cron })
    }
}

/// What cancelling a key found. More outcomes may come, so a binding
/// matching on it needs an arm for one it doesn't know.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum InstanceCronCancelOutcome {
    /// It was active; no later occurrence fires, and its waiting events are
    /// withdrawn.
    Cancelled,
    /// The key's cron was already cancelled.
    AlreadyCancelled,
    /// The instance has no cron with this key.
    NotFound,
}

/// The answer to a cancel: what it found, and the cron as it now stands
/// (`None` when no cron has the key).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstanceCronCancel {
    /// What the cancel found.
    pub outcome: InstanceCronCancelOutcome,
    /// The cron as it now stands.
    pub cron: Option<InstanceCronInfo>,
}

impl TryFrom<pb::CancelInstanceCronResponse> for InstanceCronCancel {
    type Error = SdkError;

    fn try_from(response: pb::CancelInstanceCronResponse) -> Result<Self, SdkError> {
        use pb::InstanceCronCancelOutcome as Wire;
        let outcome = match Wire::try_from(response.outcome) {
            Ok(Wire::Cancelled) => InstanceCronCancelOutcome::Cancelled,
            Ok(Wire::AlreadyCancelled) => InstanceCronCancelOutcome::AlreadyCancelled,
            Ok(Wire::NotFound) => InstanceCronCancelOutcome::NotFound,
            // An answer without an outcome can't say whether the cron still
            // fires, so it must not read as either.
            Ok(Wire::Unspecified) | Err(_) => {
                return Err(unknown_answer(format!(
                    "CancelInstanceCron answered an unknown outcome {}",
                    response.outcome
                )))
            }
        };
        let cron = response.cron.map(InstanceCronInfo::from);
        if cron.is_none() && outcome != InstanceCronCancelOutcome::NotFound {
            return Err(unknown_answer(format!(
                "CancelInstanceCron answered {outcome:?} without the cron"
            )));
        }
        Ok(Self { outcome, cron })
    }
}

/// Turn a refused instance-cron RPC into a typed error. Callers branch on
/// [`SdkError::code`], never on the message.
pub(crate) fn instance_cron_status_error(operation: &str, status: tonic::Status) -> SdkError {
    let code = match status.code() {
        // The runtime has instance crons off, or predates them.
        tonic::Code::Unimplemented => ErrorCode::InstanceCronsNotEnabled,
        tonic::Code::InvalidArgument => ErrorCode::InvalidInput,
        // The run's lease moved on: this attempt no longer speaks for it.
        tonic::Code::FailedPrecondition => ErrorCode::StaleAuthority,
        tonic::Code::ResourceExhausted => ErrorCode::ResourceExhausted,
        tonic::Code::Unavailable | tonic::Code::DeadlineExceeded => ErrorCode::ServiceUnavailable,
        // A missing cron, a refused expression and the cron limit are
        // outcomes, not refusals. Anything else is a fault the caller's
        // request can't fix.
        _ => ErrorCode::InternalError,
    };
    SdkError::InstanceCron {
        message: format!("{operation} failed: {}", status.message()),
        code,
        source: Some(Box::new(status)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn active_cron() -> pb::InstanceCron {
        pb::InstanceCron {
            key: "weekly-summary".into(),
            cron: "0 9 * * 1".into(),
            timezone: "Europe/Berlin".into(),
            content: br#"{"message":"summarize"}"#.to_vec(),
            thread_id: String::new(),
            missed: "fire_once".into(),
            version: 1,
            next_occurrence_ns: 7,
            last_fired_ns: 0,
            set_by_run_id: "run-1".into(),
            set_at_ns: 3,
            state: "active".into(),
        }
    }

    #[test]
    fn an_answer_maps_to_the_cron_with_empty_values_as_none() {
        let info = InstanceCronInfo::from(active_cron());
        assert_eq!(info.key, "weekly-summary");
        assert_eq!(info.thread_id, None);
        assert_eq!(info.next_occurrence_ns, Some(7));
        assert_eq!(info.last_fired_ns, None);
        assert_eq!(info.set_by_run_id.as_deref(), Some("run-1"));

        let from_api = InstanceCronInfo::from(pb::InstanceCron {
            thread_id: "standup".into(),
            next_occurrence_ns: 0,
            last_fired_ns: 5,
            set_by_run_id: String::new(),
            ..active_cron()
        });
        assert_eq!(from_api.thread_id.as_deref(), Some("standup"));
        assert_eq!(from_api.next_occurrence_ns, None);
        assert_eq!(from_api.last_fired_ns, Some(5));
        assert_eq!(from_api.set_by_run_id, None);
    }

    #[test]
    fn missed_fire_names_round_trip() {
        for missed in [MissedFire::FireOnce, MissedFire::Skip] {
            assert_eq!(missed.as_str().parse::<MissedFire>().unwrap(), missed);
        }
        assert_eq!(MissedFire::default(), MissedFire::FireOnce);
        let error = "never".parse::<MissedFire>().unwrap_err();
        assert_eq!(error.code(), ErrorCode::InvalidInput);
    }

    #[test]
    fn refusals_map_to_codes() {
        for (status, code) in [
            (
                tonic::Status::unimplemented("off"),
                ErrorCode::InstanceCronsNotEnabled,
            ),
            (
                tonic::Status::invalid_argument("bad run"),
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
            let error = instance_cron_status_error("SetInstanceCron", status);
            assert_eq!(error.code(), code);
            assert!(!error.is_retryable());
        }
    }

    #[test]
    fn a_refusal_keeps_the_runtimes_answer_as_its_cause() {
        let error = instance_cron_status_error(
            "CancelInstanceCron",
            tonic::Status::unavailable("not applied yet"),
        );
        assert!(error.is_retryable());
        let cause = std::error::Error::source(&error).expect("the status is the cause");
        assert!(cause.to_string().contains("not applied yet"));
    }

    fn set_response(outcome: pb::InstanceCronSetOutcome) -> pb::SetInstanceCronResponse {
        pb::SetInstanceCronResponse {
            outcome: outcome as i32,
            ..Default::default()
        }
    }

    #[test]
    fn a_committed_set_carries_the_cron() {
        use pb::InstanceCronSetOutcome as Wire;
        for (wire, outcome) in [
            (Wire::Set, InstanceCronSetOutcome::Set),
            (Wire::Unchanged, InstanceCronSetOutcome::Unchanged),
        ] {
            let set = InstanceCronSet::try_from(pb::SetInstanceCronResponse {
                cron: Some(active_cron()),
                ..set_response(wire)
            })
            .unwrap();
            assert_eq!(set.outcome, outcome);
            assert_eq!(set.cron.unwrap().key, "weekly-summary");
        }
    }

    #[test]
    fn each_refused_set_carries_what_the_runtime_said() {
        use pb::InstanceCronSetOutcome as Wire;
        for (response, outcome) in [
            (
                pb::SetInstanceCronResponse {
                    reason: "unknown time zone".into(),
                    ..set_response(Wire::Invalid)
                },
                InstanceCronSetOutcome::Invalid {
                    reason: "unknown time zone".into(),
                },
            ),
            (
                pb::SetInstanceCronResponse {
                    limit: 20,
                    ..set_response(Wire::LimitReached)
                },
                InstanceCronSetOutcome::LimitReached { limit: 20 },
            ),
            (
                pb::SetInstanceCronResponse {
                    size_bytes: 70_000,
                    limit_bytes: 65_536,
                    ..set_response(Wire::TooLarge)
                },
                InstanceCronSetOutcome::TooLarge {
                    size_bytes: 70_000,
                    limit_bytes: 65_536,
                },
            ),
        ] {
            let set = InstanceCronSet::try_from(response).unwrap();
            assert_eq!(set.outcome, outcome);
            assert_eq!(set.cron, None);
        }
    }

    #[test]
    fn a_set_without_an_outcome_or_without_its_cron_is_an_error() {
        for response in [
            pb::SetInstanceCronResponse {
                outcome: 0,
                cron: Some(active_cron()),
                ..Default::default()
            },
            pb::SetInstanceCronResponse {
                outcome: 99,
                cron: Some(active_cron()),
                ..Default::default()
            },
            set_response(pb::InstanceCronSetOutcome::Set),
            // A negative limit or size is a broken answer, not a zero.
            pb::SetInstanceCronResponse {
                outcome: pb::InstanceCronSetOutcome::LimitReached as i32,
                limit: -1,
                ..Default::default()
            },
        ] {
            let error = InstanceCronSet::try_from(response).unwrap_err();
            assert_eq!(error.code(), ErrorCode::InternalError);
        }
    }

    #[test]
    fn each_cancel_outcome_maps_to_its_variant() {
        use pb::InstanceCronCancelOutcome as Wire;
        for (wire, outcome) in [
            (Wire::Cancelled, InstanceCronCancelOutcome::Cancelled),
            (
                Wire::AlreadyCancelled,
                InstanceCronCancelOutcome::AlreadyCancelled,
            ),
        ] {
            let cancel = InstanceCronCancel::try_from(pb::CancelInstanceCronResponse {
                outcome: wire as i32,
                cron: Some(pb::InstanceCron {
                    state: "cancelled".into(),
                    ..active_cron()
                }),
            })
            .unwrap();
            assert_eq!(cancel.outcome, outcome);
            assert_eq!(cancel.cron.unwrap().state, "cancelled");
        }
    }

    #[test]
    fn not_found_has_no_cron() {
        let cancel = InstanceCronCancel::try_from(pb::CancelInstanceCronResponse {
            outcome: pb::InstanceCronCancelOutcome::NotFound as i32,
            cron: None,
        })
        .unwrap();
        assert_eq!(cancel.outcome, InstanceCronCancelOutcome::NotFound);
        assert_eq!(cancel.cron, None);
    }

    #[test]
    fn a_cancel_without_an_outcome_or_without_its_cron_is_an_error() {
        for response in [
            pb::CancelInstanceCronResponse {
                outcome: 0,
                cron: Some(active_cron()),
            },
            pb::CancelInstanceCronResponse {
                outcome: 99,
                cron: Some(active_cron()),
            },
            pb::CancelInstanceCronResponse {
                outcome: pb::InstanceCronCancelOutcome::Cancelled as i32,
                cron: None,
            },
        ] {
            let error = InstanceCronCancel::try_from(response).unwrap_err();
            assert_eq!(error.code(), ErrorCode::InternalError);
        }
    }
}
