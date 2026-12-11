//! An agent instance's durable state, changed and read from one of the
//! instance's runs.
//!
//! A run of a keyed agent changes one value at a time through the engine's
//! `ChangeInstanceState` RPC and reads through `ReadInstanceState`. The
//! runtime names a change from the run and the step key the run sends, so a
//! retry of the same step answers the first result. A conflict or a refusal
//! is a result with a reason, not an error: the binding raises its own typed
//! error from it. These types are what the language bindings see; the
//! generated protobuf types stay behind them.

use std::collections::HashMap;

use crate::error::{instance_rpc_code, ErrorCode, SdkError};
use crate::pb;
use prost::Message;

/// The most kept reads, in bytes, that one request may carry: a
/// [`Worker::keep_instance_state_reads`](crate::worker::Worker::keep_instance_state_reads)
/// batch, or a change's [`ChangeInstanceState::reads`].
///
/// The runtime counts a batch as the sum, over its reads, of the `read_id`'s
/// length plus the `result`'s length, and refuses a larger one with
/// `ErrorCode::InvalidInput`. A binding sends its pending reads before
/// adding one would pass this.
pub const MAX_KEPT_READS_BYTES: usize = 1_048_576;

/// One change to a value of the instance's state. The key it applies to is
/// [`ChangeInstanceState::key`].
///
/// Non-exhaustive so a later release can add an operation without breaking
/// a binding that matches on it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum StateOp {
    /// Set the key to a value.
    Set {
        /// The new value, JSON-encoded.
        value: Vec<u8>,
        /// Keep the value only for the run that set it, outside the durable
        /// state and its versions.
        ephemeral: bool,
    },
    /// Remove the key's value.
    Delete,
    /// Replace the one exact occurrence of `old_text` in a text value.
    Edit {
        /// The text to find; it must occur exactly once in the value.
        old_text: String,
        /// The text that takes its place.
        new_text: String,
    },
    /// Add `text` to the end of a text value, creating it when there is none.
    Append {
        /// The text to add.
        text: String,
    },
    /// Remove the run's ephemeral values. Durable values are unchanged.
    ClearEphemeral,
}

/// The version a change expects the key to be at.
///
/// Non-exhaustive so a later release can add a kind of check without
/// breaking a binding that matches on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Expect {
    /// No check: a run's own change without `expect_version`.
    Any,
    /// Only if the key has no value.
    New,
    /// Only if the key's value version is this one.
    Version(u64),
}

/// A read the run made, carried to the journal so a later attempt gets the
/// same answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeptRead {
    /// The id the run gave the read, as sent in [`ReadInstanceState::read_id`].
    pub read_id: String,
    /// The answer the read got, as [`InstanceStateRead::encoded`] holds it.
    pub result: Vec<u8>,
}

impl From<KeptRead> for pb::InstanceStateKeptRead {
    fn from(read: KeptRead) -> Self {
        Self {
            read_id: read.read_id,
            result: read.result,
        }
    }
}

/// The request that keeps `reads` for `run_id` without a change.
pub(crate) fn keep_reads_request(
    reads: Vec<KeptRead>,
    project_id: String,
    run_id: String,
    metadata: HashMap<String, String>,
) -> pb::KeepInstanceStateReadsRequest {
    pb::KeepInstanceStateReadsRequest {
        project_id,
        run_id,
        metadata,
        reads: reads.into_iter().map(Into::into).collect(),
    }
}

/// What a run asks for when it changes its own instance's state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangeInstanceState {
    /// The key the change applies to. [`StateOp::ClearEphemeral`] ignores it.
    pub key: String,
    /// What to do to the key's value.
    pub op: StateOp,
    /// The version the key must be at for the change to apply; a mismatch
    /// is a [`ChangeOutcome::Conflict`].
    pub expect: Expect,
    /// The change's stable step key within the run. The runtime names the
    /// change from it, so a retry of the step gets the first result.
    pub step_key: String,
    /// The step of the tool call the change was made in, if any.
    pub tool_step: Option<String>,
    /// Whether the change was made inside a tool call the model proposed.
    /// `None` counts as the model's.
    pub model_proposed: Option<bool>,
    /// Reads the run made since its last change, kept with this one. Their
    /// size counts toward [`MAX_KEPT_READS_BYTES`].
    pub reads: Vec<KeptRead>,
}

impl ChangeInstanceState {
    pub(crate) fn into_request(
        self,
        project_id: String,
        run_id: String,
        metadata: HashMap<String, String>,
    ) -> pb::ChangeInstanceStateRequest {
        let mut request = pb::ChangeInstanceStateRequest {
            project_id,
            run_id,
            metadata,
            key: self.key,
            step_key: self.step_key,
            tool_step: self.tool_step.unwrap_or_default(),
            model_proposed: self.model_proposed,
            reads: self.reads.into_iter().map(Into::into).collect(),
            ..Default::default()
        };
        match self.op {
            StateOp::Set { value, ephemeral } => {
                request.set_op(pb::InstanceStateOp::Set);
                request.value = value;
                request.ephemeral = ephemeral;
            }
            StateOp::Delete => request.set_op(pb::InstanceStateOp::Delete),
            StateOp::Edit { old_text, new_text } => {
                request.set_op(pb::InstanceStateOp::Edit);
                request.old_text = old_text;
                request.new_text = new_text;
            }
            StateOp::Append { text } => {
                request.set_op(pb::InstanceStateOp::Append);
                request.text = text;
            }
            StateOp::ClearEphemeral => request.set_op(pb::InstanceStateOp::ClearEphemeral),
        }
        match self.expect {
            Expect::Any => {}
            Expect::New => request.expect_new = true,
            Expect::Version(version) => request.expect_version = Some(version),
        }
        request
    }
}

/// How a change was decided. More outcomes may come, so a binding matching
/// on it needs an arm for one it doesn't know.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ChangeOutcome {
    /// The change committed.
    Applied,
    /// Nothing to change: an equal set, or a delete of a missing key.
    Unchanged,
    /// The expected version is stale, or "new" names a key with a value.
    Conflict,
    /// A rule or limit refused the change; `reason` says which.
    Refused,
}

/// The runtime's answer to a change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstanceStateChangeResult {
    /// How the change was decided.
    pub outcome: ChangeOutcome,
    /// For a conflict or refusal, the runtime's reason, such as
    /// `stale_version` or `value_limit`.
    pub reason: Option<String>,
    /// The runtime's explanation, for people. Branch on `outcome` and
    /// `reason`, not on this.
    pub message: String,
    /// The key the value landed under.
    pub key: String,
    /// The key's value version after the change; `None` for an ephemeral
    /// value, a delete or a refusal.
    pub value_version: Option<u64>,
    /// The instance's state version after the change.
    pub state_version: u64,
    /// For a conflict, the key's current value version.
    pub current_version: Option<u64>,
    /// For a limit, its name: `value_limit`, `total_limit` or
    /// `run_change_limit`.
    pub limit: Option<String>,
    /// Whether the value is ephemeral, kept only for this run.
    pub ephemeral: bool,
    /// The change's journal offset: the run's next read waits for it.
    pub offset: u64,
}

fn present(value: String) -> Option<String> {
    (!value.is_empty()).then_some(value)
}

impl TryFrom<pb::ChangeInstanceStateResponse> for InstanceStateChangeResult {
    type Error = SdkError;

    fn try_from(response: pb::ChangeInstanceStateResponse) -> Result<Self, SdkError> {
        use pb::InstanceStateChangeOutcome as Wire;
        let outcome = match Wire::try_from(response.outcome) {
            Ok(Wire::Applied) => ChangeOutcome::Applied,
            Ok(Wire::Unchanged) => ChangeOutcome::Unchanged,
            Ok(Wire::Conflict) => ChangeOutcome::Conflict,
            Ok(Wire::Refused) => ChangeOutcome::Refused,
            // An answer without an outcome can't say whether the change
            // committed, so it must not read as either.
            Ok(Wire::Unspecified) | Err(_) => {
                return Err(SdkError::InstanceState {
                    message: format!(
                        "ChangeInstanceState answered an unknown outcome {}",
                        response.outcome
                    ),
                    code: ErrorCode::InternalError,
                    source: None,
                })
            }
        };
        Ok(Self {
            outcome,
            reason: present(response.reason),
            message: response.message,
            key: response.key,
            value_version: response.value_version,
            state_version: response.state_version,
            current_version: response.current_version,
            limit: present(response.limit),
            ephemeral: response.ephemeral,
            offset: response.offset,
        })
    }
}

/// What a read names: one key, or every key under a prefix.
///
/// Non-exhaustive so a later release can add a way to select keys without
/// breaking a binding that matches on it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ReadSelector {
    /// The value of this one key.
    Key(String),
    /// Every key that starts with this prefix, such as `notes/`.
    Prefix(String),
}

/// A run's read of its own instance's state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadInstanceState {
    /// The key or keys to read.
    pub selector: ReadSelector,
    /// Values, or only the listing's sizes, versions and labels.
    pub with_values: bool,
    /// The read's id. A read the run has kept answers the kept result.
    pub read_id: String,
    /// The newest offset the run's own changes returned.
    pub min_offset: u64,
}

impl ReadInstanceState {
    pub(crate) fn into_request(
        self,
        project_id: String,
        run_id: String,
        metadata: HashMap<String, String>,
    ) -> pb::ReadInstanceStateRequest {
        use pb::read_instance_state_request::Selector;
        let selector = match self.selector {
            ReadSelector::Key(key) => Selector::Key(key),
            ReadSelector::Prefix(prefix) => Selector::Prefix(prefix),
        };
        pb::ReadInstanceStateRequest {
            project_id,
            run_id,
            metadata,
            target: None,
            selector: Some(selector),
            with_values: self.with_values,
            read_id: self.read_id,
            min_offset: self.min_offset,
        }
    }
}

/// One value of the instance's state, or of the run's ephemeral ones.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstanceStateEntryInfo {
    /// The value's key.
    pub key: String,
    /// The value, as JSON; empty for a listing.
    pub value: Vec<u8>,
    /// The value version; `None` for an ephemeral value.
    pub version: Option<u64>,
    /// `trusted`, `untrusted` or `unknown`.
    pub label: String,
    /// Whether the value is ephemeral, kept only for the run that set it.
    pub ephemeral: bool,
    /// The size of the value's JSON encoding, in bytes. A listing has it
    /// even without the value.
    pub size: u64,
    /// The key a run asked for, when the runtime stored the value under a
    /// key of its own choosing instead (keys under `outside/` are the
    /// runtime's). Reserved for a later release: `None` for now.
    pub named_key: Option<String>,
    /// Whether the value's last change was made inside a tool call the
    /// model proposed.
    pub model_proposed: bool,
}

impl From<pb::InstanceStateEntry> for InstanceStateEntryInfo {
    fn from(entry: pb::InstanceStateEntry) -> Self {
        Self {
            key: entry.key,
            value: entry.value,
            version: entry.version,
            label: entry.label,
            ephemeral: entry.ephemeral,
            size: entry.size,
            named_key: present(entry.named_key),
            model_proposed: entry.model_proposed,
        }
    }
}

/// The runtime's answer to a read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstanceStateRead {
    /// The values the read found, durable and the run's ephemeral ones.
    pub entries: Vec<InstanceStateEntryInfo>,
    /// The instance's state version the read saw.
    pub state_version: u64,
    /// The run's starting version.
    pub starting_version: Option<u64>,
    /// Whether this is a kept read's answer.
    pub kept: bool,
    /// The answer as the runtime sent it. A read that isn't kept yet sends
    /// these bytes back as its [`KeptRead::result`].
    pub encoded: Vec<u8>,
}

impl From<pb::ReadInstanceStateResponse> for InstanceStateRead {
    fn from(response: pb::ReadInstanceStateResponse) -> Self {
        let encoded = response.encode_to_vec();
        Self {
            entries: response.entries.into_iter().map(Into::into).collect(),
            state_version: response.state_version,
            starting_version: response.starting_version,
            kept: response.kept,
            encoded,
        }
    }
}

/// Which changes a history request lists.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct InstanceStateHistoryQuery {
    /// Only changes to this key.
    pub key: Option<String>,
    /// Only changes this run made.
    pub by_run_id: Option<String>,
    /// The most versions to return. 0 asks for the runtime's default, 50;
    /// the runtime returns at most 200 whatever this asks.
    pub limit: u32,
    /// Only versions before this one.
    pub before: Option<u64>,
}

impl InstanceStateHistoryQuery {
    pub(crate) fn into_request(
        self,
        project_id: String,
        run_id: String,
        metadata: HashMap<String, String>,
    ) -> pb::InstanceStateHistoryRequest {
        pb::InstanceStateHistoryRequest {
            project_id,
            run_id,
            metadata,
            target: None,
            key: self.key.unwrap_or_default(),
            by_run_id: self.by_run_id.unwrap_or_default(),
            limit: self.limit,
            before: self.before,
        }
    }
}

/// One entry of the instance's change log: a durable change and what made
/// it. It holds no values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstanceStateVersionInfo {
    /// The state version this change made.
    pub number: u64,
    /// The keys the change touched.
    pub keys: Vec<String>,
    /// Who made the change: `run:{run_id}/{step}` for a run, or
    /// `api:{caller}` for an edit through the API.
    pub actor: String,
    /// Why, when the change says: the caller's reason for an API edit.
    pub cause: Option<String>,
    /// When the change was written, in nanoseconds since the Unix epoch.
    pub created_at_ns: i64,
    /// The API edit's id; `None` for a run's change.
    pub edit_id: Option<String>,
    /// Whether the change was made inside a tool call the model proposed.
    pub model_proposed: bool,
    /// The run that made the change; `None` for an API edit.
    pub run_id: Option<String>,
    /// The step the change was made in, or the tool call's step inside one;
    /// `None` for an API edit.
    pub step: Option<String>,
}

impl From<pb::InstanceStateVersion> for InstanceStateVersionInfo {
    fn from(version: pb::InstanceStateVersion) -> Self {
        Self {
            number: version.number,
            keys: version.keys,
            actor: version.actor,
            cause: present(version.cause),
            created_at_ns: version.created_at_ns,
            edit_id: present(version.edit_id),
            model_proposed: version.model_proposed,
            run_id: present(version.run_id),
            step: present(version.step),
        }
    }
}

/// The change log, newest first, and the instance's state version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstanceStateHistory {
    /// The changes the query matched, newest first.
    pub versions: Vec<InstanceStateVersionInfo>,
    /// The instance's current state version.
    pub state_version: u64,
}

impl From<pb::InstanceStateHistoryResponse> for InstanceStateHistory {
    fn from(response: pb::InstanceStateHistoryResponse) -> Self {
        Self {
            versions: response.versions.into_iter().map(Into::into).collect(),
            state_version: response.state_version,
        }
    }
}

/// Turn a refused instance-state RPC from `run_id` into a typed error,
/// naming the key when the request was a change. Callers branch on
/// [`SdkError::code`], never on the message.
pub(crate) fn instance_state_status_error(
    operation: &str,
    run_id: &str,
    key: Option<&str>,
    status: tonic::Status,
) -> SdkError {
    // The runtime doesn't serve state for this run, or predates it.
    let code = instance_rpc_code(&status, ErrorCode::InstanceStateNotEnabled);
    let subject = match key {
        Some(key) => format!("key {key:?} of run {run_id}"),
        None => format!("run {run_id}"),
    };
    SdkError::InstanceState {
        message: format!("{operation} for {subject} failed: {}", status.message()),
        code,
        source: Some(Box::new(status)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn change(op: StateOp, expect: Expect) -> pb::ChangeInstanceStateRequest {
        ChangeInstanceState {
            key: "notes".into(),
            op,
            expect,
            step_key: "actv1/state:set:notes:abc:0".into(),
            tool_step: None,
            model_proposed: Some(false),
            reads: vec![],
        }
        .into_request("project".into(), "run-1".into(), Default::default())
    }

    #[test]
    fn each_op_fills_its_own_fields() {
        let set = change(
            StateOp::Set {
                value: b"\"hi\"".to_vec(),
                ephemeral: true,
            },
            Expect::Any,
        );
        assert_eq!(set.op(), pb::InstanceStateOp::Set);
        assert_eq!(set.value, b"\"hi\"");
        assert!(set.ephemeral);

        let edit = change(
            StateOp::Edit {
                old_text: "a".into(),
                new_text: "b".into(),
            },
            Expect::Any,
        );
        assert_eq!(edit.op(), pb::InstanceStateOp::Edit);
        assert_eq!((edit.old_text.as_str(), edit.new_text.as_str()), ("a", "b"));

        let append = change(StateOp::Append { text: "x".into() }, Expect::Any);
        assert_eq!(append.op(), pb::InstanceStateOp::Append);
        assert_eq!(append.text, "x");

        assert_eq!(
            change(StateOp::Delete, Expect::Any).op(),
            pb::InstanceStateOp::Delete
        );
        assert_eq!(
            change(StateOp::ClearEphemeral, Expect::Any).op(),
            pb::InstanceStateOp::ClearEphemeral
        );
    }

    #[test]
    fn expect_maps_to_the_version_or_the_new_flag() {
        let any = change(StateOp::Delete, Expect::Any);
        assert_eq!((any.expect_version, any.expect_new), (None, false));
        let new = change(StateOp::Delete, Expect::New);
        assert_eq!((new.expect_version, new.expect_new), (None, true));
        let version = change(StateOp::Delete, Expect::Version(3));
        assert_eq!(
            (version.expect_version, version.expect_new),
            (Some(3), false)
        );
    }

    #[test]
    fn a_conflict_keeps_its_reason_and_current_version() {
        let result = InstanceStateChangeResult::try_from(pb::ChangeInstanceStateResponse {
            outcome: pb::InstanceStateChangeOutcome::Conflict as i32,
            reason: "stale_version".into(),
            key: "notes".into(),
            current_version: Some(4),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(result.outcome, ChangeOutcome::Conflict);
        assert_eq!(result.reason.as_deref(), Some("stale_version"));
        assert_eq!(result.current_version, Some(4));
        assert_eq!(result.limit, None);
    }

    #[test]
    fn an_answer_without_an_outcome_is_an_error() {
        for outcome in [0, 99] {
            let error = InstanceStateChangeResult::try_from(pb::ChangeInstanceStateResponse {
                outcome,
                ..Default::default()
            })
            .unwrap_err();
            assert_eq!(error.code(), ErrorCode::InternalError);
        }
    }

    #[test]
    fn a_read_keeps_the_bytes_it_was_sent_as() {
        let response = pb::ReadInstanceStateResponse {
            entries: vec![pb::InstanceStateEntry {
                key: "notes".into(),
                value: b"\"hi\"".to_vec(),
                version: Some(2),
                label: "unknown".into(),
                size: 4,
                ..Default::default()
            }],
            state_version: 5,
            starting_version: Some(4),
            kept: false,
        };
        let read = InstanceStateRead::from(response.clone());
        assert_eq!(read.entries[0].named_key, None);
        assert_eq!(read.starting_version, Some(4));
        let decoded = pb::ReadInstanceStateResponse::decode(read.encoded.as_slice()).unwrap();
        assert_eq!(decoded, response);
    }

    #[test]
    fn refusals_map_to_codes() {
        for (status, code, retryable) in [
            (
                tonic::Status::unimplemented("off"),
                ErrorCode::InstanceStateNotEnabled,
                false,
            ),
            (
                tonic::Status::failed_precondition("stale"),
                ErrorCode::StaleAuthority,
                false,
            ),
            (
                tonic::Status::unavailable("not applied yet"),
                ErrorCode::ServiceUnavailable,
                true,
            ),
            (
                tonic::Status::not_found("routed wrong"),
                ErrorCode::InternalError,
                false,
            ),
        ] {
            let error = instance_state_status_error("ReadInstanceState", "run-1", None, status);
            assert_eq!(error.code(), code);
            assert_eq!(error.is_retryable(), retryable);
        }
    }

    #[test]
    fn a_refusal_names_the_run_and_the_changed_key() {
        let error = instance_state_status_error(
            "ChangeInstanceState",
            "run-1",
            Some("notes"),
            tonic::Status::invalid_argument("bad value"),
        );
        assert_eq!(error.code(), ErrorCode::InvalidInput);
        let message = error.to_string();
        assert!(message.contains("run-1"), "{message}");
        assert!(message.contains("\"notes\""), "{message}");
        assert!(message.contains("bad value"), "{message}");
    }
}
