//! Error types for the AGNT5 SDK Core

use thiserror::Error;

/// Indicates whether an error is retryable
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryHint {
    /// Error is transient and can be retried immediately
    Retryable,
    /// Error is transient but should be retried with backoff
    RetryableWithBackoff,
    /// Error is permanent and should not be retried
    NotRetryable,
}

/// Error codes for programmatic error handling
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorCode {
    // Connection errors (retryable)
    ConnectionFailed,
    ConnectionTimeout,
    ServiceUnavailable,

    // Configuration errors (not retryable)
    InvalidConfiguration,
    MissingConfiguration,

    // Execution errors
    ExecutionFailed,
    ExecutionTimeout,
    ExecutionSuspended,
    DurabilityUnavailable,
    NondeterministicReplay,
    StaleAuthority,
    ActivationCancelled,
    ActivationContended,
    UnknownOutcome,
    PayloadConflict,
    IllegalTransition,
    StateVersionConflict,
    RequiredChildUnresolved,

    // Validation errors (not retryable)
    InvalidInput,
    InvalidMessage,
    InvalidState,

    // File parts in model messages (not retryable)
    InvalidDataContent,
    UnsupportedFunctionality,
    FileTooLarge,

    // Resource errors
    ResourceExhausted,
    QuotaExceeded,

    // Internal errors
    InternalError,
    NotImplemented,

    // Sandbox errors
    SandboxExecutionFailed,
    SandboxUnavailable,
    UnsupportedLanguage,
    UnsupportedOperation,

    // Agent instance timers
    /// The runtime doesn't offer timers by key: the feature is off there, or
    /// the runtime predates it. Callers may fall back to an older path.
    InstanceTimersNotEnabled,
    /// The timer would be due later than the longest delay a timer takes.
    TimerTooFar,
    /// The instance already has as many timers pending as it may.
    TimerLimitReached,
    /// The timer's content is over the content limit.
    TimerTooLarge,

    // Agent instance messages
    /// The runtime doesn't offer sends from an instance's run: the feature is
    /// off there, or the runtime predates it. Callers may fall back to an
    /// older path.
    InstanceSendNotEnabled,
    // Agent instance state
    /// The runtime doesn't serve durable state for this run: it isn't
    /// stamped durable, or the runtime predates instance state.
    InstanceStateNotEnabled,
    // Agent instance crons
    /// The runtime doesn't offer crons on an instance: the feature is off
    /// there, or the runtime predates it.
    InstanceCronsNotEnabled,
}

/// Non-exhaustive so a new error doesn't break bindings that match on
/// these; match the variants you handle and fall back on `code()`.
#[derive(Error, Debug)]
#[non_exhaustive]
pub enum SdkError {
    // External crate errors with automatic conversion
    #[error("gRPC transport error: {0}")]
    Transport(#[from] tonic::transport::Error),

    #[error("gRPC status error: {0}")]
    Status(#[from] tonic::Status),

    #[error("Serialization error: {0}")]
    Serialization(#[from] serde_json::Error),

    #[error("Other error: {0}")]
    Other(#[from] anyhow::Error),

    // AGNT5-specific errors with codes and context
    #[error("Connection error: {message}")]
    Connection {
        message: String,
        code: ErrorCode,
        #[source]
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },

    /// The runtime answered a request and refused it, for example with
    /// `INVALID_ARGUMENT` or `FAILED_PRECONDITION`. The connection worked;
    /// sending the same request again gets the same answer.
    #[error("{operation} rejected by the runtime ({:?}): {}", .status.code(), .status.message())]
    Rejected {
        operation: String,
        code: ErrorCode,
        /// The runtime's answer.
        #[source]
        status: Box<tonic::Status>,
    },

    #[error("Worker registration failed: {message}")]
    Registration { message: String, code: ErrorCode },

    #[error("Invalid configuration: {message}")]
    Configuration {
        message: String,
        field: Option<String>,
    },

    #[error("Function invocation error: {message}")]
    Invocation {
        message: String,
        function_name: Option<String>,
    },

    #[error("State management error: {message}")]
    State { message: String, code: ErrorCode },

    #[error("Timeout error: {message}")]
    Timeout {
        message: String,
        operation: String,
        duration_ms: Option<u64>,
    },

    #[error("Invalid message: {message}")]
    InvalidMessage {
        message: String,
        field: Option<String>,
    },

    #[error("Execution suspended: {message}")]
    SuspendedExecution { message: String, reason: String },

    #[error("Durable timer suspended: {}", suspension.timer_key)]
    DurableSuspension {
        suspension: Box<crate::pb::WorkerSuspension>,
    },

    #[error("Replay error: {message}")]
    ReplayError {
        message: String,
        step_id: Option<String>,
    },

    #[error("Durable activation error ({code:?}): {message}")]
    Activation {
        message: String,
        code: ErrorCode,
        activation_id: Option<String>,
        attempt: Option<u32>,
    },

    #[error("Service call error: {message}")]
    ServiceCallError { message: String, service: String },

    #[error("Telemetry error: {0}")]
    TelemetryError(String),

    #[error("Internal error: {0}")]
    Internal(String),

    #[error("Service unavailable: {message}")]
    Unavailable {
        message: String,
        service: Option<String>,
    },

    #[error("Invalid argument: {message}")]
    InvalidArgument {
        message: String,
        argument: Option<String>,
    },

    #[error("LM API error ({status}): {message}")]
    LmApiError {
        status: u16,
        provider: String,
        message: String,
        request_id: Option<String>,
    },

    #[error("Sandbox error ({operation}): {message}")]
    Sandbox {
        message: String,
        operation: String,
        code: ErrorCode,
    },

    /// A file part's media type or data can't be read: a missing or
    /// malformed media type, or base64 that doesn't decode.
    #[error("Invalid data content: {message}")]
    InvalidDataContent { message: String },

    /// The model, provider or message role can't take what the request
    /// holds, such as an image on a text-only model. Raised before any
    /// provider call, so nothing is dropped silently. `model` is set when
    /// the model is the reason, and empty when the provider or the message
    /// role is.
    #[error(
        "Unsupported functionality: {functionality} is not supported by {}",
        unsupported_target(.provider, .model.as_deref())
    )]
    UnsupportedFunctionality {
        functionality: String,
        provider: String,
        model: Option<String>,
        tool_name: Option<String>,
    },

    /// A file part, or all the file parts of one call, over AGNT5's limits.
    #[error("File too large: {size_bytes} bytes is over the {limit} limit of {limit_bytes} bytes")]
    FileTooLarge {
        limit: crate::lm::FileSizeLimit,
        limit_bytes: u64,
        size_bytes: u64,
    },

    #[error("Instance timer error ({code:?}): {message}")]
    InstanceTimer {
        message: String,
        code: ErrorCode,
        /// The runtime's answer, when the refusal came from it.
        #[source]
        source: Option<Box<tonic::Status>>,
    },

    /// A refused instance-state RPC. A conflict or a rule's refusal is not
    /// an error: it is the change's outcome.
    #[error("Instance state error ({code:?}): {message}")]
    InstanceState {
        message: String,
        code: ErrorCode,
        /// The runtime's answer, when the refusal came from it.
        #[source]
        source: Option<Box<tonic::Status>>,
    },

    /// A send from an instance's run that failed. A refusal is not an error:
    /// it is the send's outcome.
    #[error("Instance message error ({code:?}): {message}")]
    InstanceMessage {
        message: String,
        code: ErrorCode,
        /// The runtime's answer, when the failure came from it.
        #[source]
        source: Option<Box<tonic::Status>>,
    },

    /// A refused instance-cron RPC. A refused expression, the cron limit and
    /// content over it are not errors: they are the set's outcome.
    #[error("Instance cron error ({code:?}): {message}")]
    InstanceCron {
        message: String,
        code: ErrorCode,
        /// The runtime's answer, when the refusal came from it.
        #[source]
        source: Option<Box<tonic::Status>>,
    },
}

impl SdkError {
    /// Returns the error code for programmatic error handling
    pub fn code(&self) -> ErrorCode {
        match self {
            Self::Transport(_) | Self::Status(_) => ErrorCode::ConnectionFailed,
            Self::Connection { code, .. } => *code,
            Self::Rejected { code, .. } => *code,
            Self::Registration { code, .. } => *code,
            Self::Configuration { .. } => ErrorCode::InvalidConfiguration,
            Self::Invocation { .. } => ErrorCode::ExecutionFailed,
            Self::State { code, .. } => *code,
            Self::Timeout { .. } => ErrorCode::ExecutionTimeout,
            Self::InvalidMessage { .. } => ErrorCode::InvalidMessage,
            Self::SuspendedExecution { .. } => ErrorCode::ExecutionSuspended,
            Self::DurableSuspension { .. } => ErrorCode::ExecutionSuspended,
            Self::ReplayError { .. } => ErrorCode::ExecutionFailed,
            Self::Activation { code, .. } => *code,
            Self::ServiceCallError { .. } => ErrorCode::ServiceUnavailable,
            Self::TelemetryError(_) => ErrorCode::InternalError,
            Self::Internal(_) => ErrorCode::InternalError,
            Self::Unavailable { .. } => ErrorCode::ServiceUnavailable,
            Self::InvalidArgument { .. } => ErrorCode::InvalidInput,
            Self::Serialization(_) => ErrorCode::InvalidInput,
            Self::Other(_) => ErrorCode::InternalError,
            Self::LmApiError { status, .. } => match *status {
                401 | 403 => ErrorCode::InvalidConfiguration,
                429 => ErrorCode::ResourceExhausted,
                408 => ErrorCode::ExecutionTimeout,
                500 | 502 | 503 | 504 | 529 => ErrorCode::ServiceUnavailable,
                _ => ErrorCode::InvalidInput,
            },
            Self::Sandbox { code, .. } => *code,
            Self::InstanceTimer { code, .. }
            | Self::InstanceState { code, .. }
            | Self::InstanceMessage { code, .. }
            | Self::InstanceCron { code, .. } => *code,
            Self::InvalidDataContent { .. } => ErrorCode::InvalidDataContent,
            Self::UnsupportedFunctionality { .. } => ErrorCode::UnsupportedFunctionality,
            Self::FileTooLarge { .. } => ErrorCode::FileTooLarge,
        }
    }

    /// Returns a hint about whether this error is retryable
    pub fn retry_hint(&self) -> RetryHint {
        match self {
            // Network errors are retryable with backoff
            Self::Transport(_) | Self::Status(_) => RetryHint::RetryableWithBackoff,

            Self::Connection { code, .. } => match code {
                ErrorCode::ConnectionTimeout | ErrorCode::ServiceUnavailable => {
                    RetryHint::RetryableWithBackoff
                }
                _ => RetryHint::NotRetryable,
            },

            // The runtime refused the request: it gets the same answer again.
            Self::Rejected { .. } => RetryHint::NotRetryable,

            // Service unavailable is retryable
            Self::Unavailable { .. } => RetryHint::RetryableWithBackoff,
            Self::ServiceCallError { .. } => RetryHint::RetryableWithBackoff,

            // Timeouts are retryable
            Self::Timeout { .. } => RetryHint::Retryable,

            // Resource exhaustion might be retryable after backoff
            Self::State {
                code: ErrorCode::ResourceExhausted,
                ..
            } => RetryHint::RetryableWithBackoff,

            // Configuration, validation, and internal errors are not retryable
            Self::Configuration { .. }
            | Self::InvalidMessage { .. }
            | Self::InvalidArgument { .. }
            | Self::Serialization(_)
            | Self::Internal(_)
            | Self::TelemetryError(_) => RetryHint::NotRetryable,

            // A request with a bad or unsupported file fails the same way
            // on every attempt.
            Self::InvalidDataContent { .. }
            | Self::UnsupportedFunctionality { .. }
            | Self::FileTooLarge { .. } => RetryHint::NotRetryable,

            // Execution errors depend on the specific error
            Self::Invocation { .. } | Self::ReplayError { .. } => RetryHint::NotRetryable,

            // Activation decisions are journal-authoritative. Callers must
            // begin again or inspect the typed receipt instead of retrying a
            // failed correctness write generically.
            Self::Activation { .. } => RetryHint::NotRetryable,

            // Suspended execution is not an error to retry
            Self::SuspendedExecution { .. } => RetryHint::NotRetryable,
            Self::DurableSuspension { .. } => RetryHint::NotRetryable,

            // Registration errors are not retryable
            Self::Registration { .. } => RetryHint::NotRetryable,

            // Default for state errors
            Self::State { .. } => RetryHint::NotRetryable,

            // Unknown errors are not retryable by default
            Self::Other(_) => RetryHint::NotRetryable,

            // LM API errors: retry on transient HTTP status codes
            Self::LmApiError { status, .. } => match *status {
                408 | 429 | 500 | 502 | 503 | 504 | 529 => RetryHint::RetryableWithBackoff,
                _ => RetryHint::NotRetryable,
            },

            // Sandbox errors
            Self::Sandbox { code, .. } => match code {
                ErrorCode::SandboxUnavailable => RetryHint::RetryableWithBackoff,
                _ => RetryHint::NotRetryable,
            },

            // A timer, a state change, a send or a cron set or cancel is
            // named by its step, and a read or a list waits for nothing it
            // could change, so each can be sent again after a transient
            // refusal; every other refusal is final.
            Self::InstanceTimer { code, .. }
            | Self::InstanceState { code, .. }
            | Self::InstanceMessage { code, .. }
            | Self::InstanceCron { code, .. } => match code {
                ErrorCode::ServiceUnavailable => RetryHint::RetryableWithBackoff,
                _ => RetryHint::NotRetryable,
            },
        }
    }

    /// Returns true if this error suggests the operation should be retried
    pub fn is_retryable(&self) -> bool {
        matches!(
            self.retry_hint(),
            RetryHint::Retryable | RetryHint::RetryableWithBackoff
        )
    }
}

/// The code for a refused RPC a run sends about its own agent instance, a
/// timer or a state request. `not_enabled` is the feature's code for a
/// runtime that doesn't serve the RPC to this run.
pub(crate) fn instance_rpc_code(status: &tonic::Status, not_enabled: ErrorCode) -> ErrorCode {
    match status.code() {
        tonic::Code::Unimplemented => not_enabled,
        tonic::Code::InvalidArgument => ErrorCode::InvalidInput,
        // The run's lease moved on: this attempt no longer speaks for it.
        tonic::Code::FailedPrecondition => ErrorCode::StaleAuthority,
        tonic::Code::ResourceExhausted => ErrorCode::ResourceExhausted,
        tonic::Code::Unavailable | tonic::Code::DeadlineExceeded => ErrorCode::ServiceUnavailable,
        // A missing timer, a conflict or a rule's refusal is an outcome, not
        // a status. Anything else, such as NotFound from a request routed to
        // the wrong node, is a fault the caller's arguments can't fix.
        _ => ErrorCode::InternalError,
    }
}

/// The code for a request the runtime answered and refused.
pub(crate) fn rejection_code(status: &tonic::Status) -> ErrorCode {
    match status.code() {
        tonic::Code::InvalidArgument | tonic::Code::OutOfRange => ErrorCode::InvalidInput,
        tonic::Code::FailedPrecondition
        | tonic::Code::NotFound
        | tonic::Code::AlreadyExists
        | tonic::Code::Aborted => ErrorCode::InvalidState,
        tonic::Code::PermissionDenied | tonic::Code::Unauthenticated => {
            ErrorCode::InvalidConfiguration
        }
        tonic::Code::ResourceExhausted => ErrorCode::ResourceExhausted,
        tonic::Code::Unimplemented => ErrorCode::NotImplemented,
        _ => ErrorCode::InternalError,
    }
}

fn unsupported_target(provider: &str, model: Option<&str>) -> String {
    match model {
        Some(model) => format!("{model} on {provider}"),
        None => provider.to_string(),
    }
}

pub type Result<T> = std::result::Result<T, SdkError>;
