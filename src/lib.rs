// AGNT5 SDK Core - Simple, focused foundation for worker coordination

pub mod activation_writes;
pub mod adk;
pub mod chat;
pub mod client;
pub mod context;
pub mod core_metrics;
pub mod credential_broker;
pub mod error;
pub mod eval;
pub mod external_worker_identity;
mod hosted_worker_identity;
pub mod instance_crons;
pub mod instance_messages;
pub mod instance_state;
pub mod instance_timers;
pub mod journal_queue;
pub mod lm;
pub mod logging;
pub mod mcp;
pub mod memory_service;
mod redact;
mod resource_usage;
pub mod runtime_adapter;
pub mod sandbox;
mod slot_limit;
pub mod span_filter;
pub mod telemetry;
mod telemetry_auth;
pub mod webhook;
pub mod worker;

// Re-export main types
pub use adk::{
    AgentHandle, ContextHandle, DeterministicUtils, RuntimeControls, RuntimeServiceClient,
    SignalControls, TaskControls, TimerControls, ToolDefinition, ToolHandle, ToolRegistry,
};
pub use client::{build_engine_record, CheckpointResult, EngineClient, WorkerCoordinatorClient};
pub use context::{
    ContextConfig, CoreContext, FunctionCall, FunctionHandle, FunctionNamespace, FunctionRegistry,
    FunctionResult, FunctionStatus, LanguageModelNamespace, SignalNamespace, TimerActivationClient,
    TimerNamespace,
};
pub use error::{Result, SdkError};
pub use eval::{
    contains, exact_match, json_valid, levenshtein, llm_judge, regex_match, trace_score,
    ContainsConfig, ExactMatchConfig, LevenshteinConfig, LlmJudgeConfig, RegexConfig, ScorerInput,
    ScorerResult, TraceAssertion, TraceEvent,
};
pub use journal_queue::{
    JournalEventMessage, JournalEventQueue, JournalQueueConfig, JournalQueueMetrics,
};
pub use lm::{
    generate, stream, AnthropicConfig, AnthropicProvider, AzureOpenAiConfig, AzureOpenAiProvider,
    BasetenConfig, BasetenProvider, BedrockConfig, BedrockProvider, BuiltInTool, ContentPart,
    Embedder, EmbedderRegistry, FileData, FilePart, FileSizeLimit, FireworksConfig,
    FireworksProvider, GenerateRequest, GenerateResponse, GenerationConfig, GroqConfig,
    GroqProvider, JsonSchemaFormat, LanguageModel, LeptonConfig, LeptonProvider, Message,
    MessageRole, Modality, OpenAiChatConfig, OpenAiChatProvider, OpenAiConfig, OpenAiEmbedder,
    OpenAiEmbedderConfig, OpenAiEmbeddingModel, OpenAiProvider, OpenRouterConfig,
    OpenRouterProvider, PromptRef, ReasoningEffort, ResponseFormat, StreamChunk, StreamHandle,
    StreamRequest, TogetherConfig, TogetherProvider, TokenUsage, ToolChoice, MAX_FILE_BYTES,
    MAX_REQUEST_MEDIA_BYTES,
};
pub use logging::{clear_error_buffer, get_error_buffer, init_logging};
pub use runtime_adapter::{
    activation_decision, ActivationAdapter, ActivationCompletionReceipt, ActivationDecision,
    ActivationExecutionReceipt, ActivationFailureReceipt, ActivationReplayReceipt,
    ActivationSuspensionReceipt, DummyStateManager, EntityStateLoadResult, EntityStateManager,
    EntityStateSaveResult, InvocationRequest, InvocationResponse, RuntimeAdapter,
    RuntimeCapabilities, RuntimeContext, StateManager,
};
pub use sandbox::{
    CreateSandboxOptions, ExecuteCodeRequest, ExecuteCodeResult, FileInfo, Language,
    ListFilesResult, ReadFileResult, RemoteSandbox, RemoteSandboxConfig, SandboxAuth,
    SandboxBackend, SandboxBackendKind, SandboxCapabilities, SandboxExecutor, SandboxHealthResult,
    SandboxInfo, SandboxProvider, SandboxRegistry, SandboxWorkspace, StreamEvent, WriteFileRequest,
    WriteFileResult,
};
#[cfg(feature = "wasm-sandbox")]
pub use sandbox::{WasmSandbox, WasmSandboxConfig};
pub use slot_limit::RuntimeLagReporter;
pub use telemetry::{
    create_component_span, create_function_span, create_sandbox_span, end_span,
    extract_context_from_runtime_message, init_telemetry, record_execution_request,
    record_execution_request_with_attrs, record_sandbox_error, record_sandbox_success,
    record_span_error, record_span_success, record_worker_memory_bytes, shutdown_telemetry,
};
pub use worker::Worker;

// MCP (Model Context Protocol) support
pub use mcp::{
    McpClient, McpError, McpResult, McpTool, McpToolWithServer, ServerConfig, SseConfig,
    StdioConfig, Transport,
};

// Re-export flume for language bindings
pub use flume;

// Generated protobuf modules
pub mod pb {
    tonic::include_proto!("api.v1");
}

// Re-export checkpoint types for language bindings
pub use pb::CheckpointType;

#[cfg(test)]
mod trigger_spec_tests {
    use prost::Message;

    use crate::pb::TriggerSpec;

    // The runtime reads an agent trigger's routing fields from the bytes the
    // worker registers, so they must survive the encode and decode.
    #[test]
    fn routing_fields_survive_the_round_trip() {
        let declared = TriggerSpec {
            trigger_type: "event".into(),
            event_name: "github.pull_request.opened".into(),
            key_field: "sender.login".into(),
            mapping_provider: "github".into(),
            thread_field: "pull_request.id".into(),
            ..Default::default()
        };
        let decoded = TriggerSpec::decode(declared.encode_to_vec().as_slice()).unwrap();
        assert_eq!(decoded, declared);

        // A workflow's trigger names none of them and encodes as before.
        let workflow = TriggerSpec {
            trigger_type: "event".into(),
            event_name: "sentry.issue.created".into(),
            ..Default::default()
        };
        let decoded = TriggerSpec::decode(workflow.encode_to_vec().as_slice()).unwrap();
        assert!(decoded.key_field.is_empty() && decoded.mapping_provider.is_empty());
        assert!(decoded.thread_field.is_empty());
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn it_works() {
        let result = 2 + 2;
        assert_eq!(result, 4);
    }
}
