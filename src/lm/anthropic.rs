use std::env;
use std::pin::Pin;
use std::time::Duration;

use anyhow::anyhow;
use async_stream::try_stream;
use async_trait::async_trait;
use futures::StreamExt;
use opentelemetry::trace::Span;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{self, json, Value as JsonValue};

use crate::error::{Result as SdkResult, SdkError};

use super::http;
use super::interface::{
    generate as generate_via_model, stream as stream_via_model, BuiltInTool, Citation,
    ContentBlockType, GenerateRequest, GenerateResponse, GenerationConfig, LanguageModel, Message,
    MessageRole, ReasoningEffort, ResponseFormat, StreamChunk, StreamHandle, StreamRequest,
    TokenUsage, ToolCall, ToolChoice, ToolDefinition,
};
use super::kept_reasoning;
use super::key_source::{self, Route};
use super::media::{prepare_media, ContentPart, FileData, MediaKind, MediaProvider};
use super::model_caps;
use super::openai_common::{warn_dropped_param, warn_dropped_sampling_params};
use super::telemetry;

const DEFAULT_BASE_URL: &str = "https://api.anthropic.com";
const PROVIDER: &str = "anthropic";
const DEFAULT_VERSION: &str = "2023-06-01";
// 10 minutes, as in the official Anthropic SDK: a thinking model's non-streaming
// response at the default max_tokens can take several minutes.
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(600);

/// Configuration for the Anthropic provider.
#[derive(Clone)]
pub struct AnthropicConfig {
    pub api_key: String,
    pub base_url: String,
    pub version: String,
    pub timeout: Duration,
    pub retry_config: http::RetryConfig,
}

crate::redact::redacted_debug!(AnthropicConfig { base_url, version, timeout, retry_config } secret { api_key });

impl AnthropicConfig {
    pub fn new(api_key: impl Into<String>) -> Self {
        Self {
            api_key: api_key.into(),
            base_url: DEFAULT_BASE_URL.to_string(),
            version: DEFAULT_VERSION.to_string(),
            timeout: DEFAULT_TIMEOUT,
            retry_config: http::RetryConfig::from_env(),
        }
    }

    pub fn with_base_url(mut self, base_url: impl Into<String>) -> Self {
        self.base_url = base_url.into();
        self
    }

    pub fn with_version(mut self, version: impl Into<String>) -> Self {
        self.version = version.into();
        self
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn from_env() -> SdkResult<Self> {
        let key = key_source::from_env("anthropic", &["ANTHROPIC_API_KEY"], Route::Native)?;
        let mut config = AnthropicConfig::new(key.api_key());

        if let Ok(base_url) = env::var("ANTHROPIC_BASE_URL") {
            if !base_url.trim().is_empty() {
                config.base_url = base_url;
            }
        }
        key.apply_base_url(&mut config.base_url);

        if let Ok(version) = env::var("ANTHROPIC_API_VERSION") {
            if !version.trim().is_empty() {
                config.version = version;
            }
        }

        if let Ok(timeout) = env::var("ANTHROPIC_TIMEOUT_SECS") {
            if let Ok(secs) = timeout.parse::<u64>() {
                config.timeout = Duration::from_secs(secs);
            }
        }

        Ok(config)
    }
}

/// Minimal provider implementation for Anthropic models.
#[derive(Clone)]
pub struct AnthropicProvider {
    http: Client,
    config: AnthropicConfig,
}

impl AnthropicProvider {
    pub fn new(config: AnthropicConfig) -> SdkResult<Self> {
        let http = http::build_http_client(config.timeout)?;

        Ok(Self { http, config })
    }

    pub fn from_env() -> SdkResult<Self> {
        let config = AnthropicConfig::from_env()?;
        Self::new(config)
    }

    fn messages_endpoint(&self) -> String {
        let base = self.config.base_url.trim_end_matches('/');
        format!("{base}/v1/messages")
    }

    fn request(&self, api_key: &str) -> reqwest::RequestBuilder {
        self.http
            .post(self.messages_endpoint())
            .header("x-api-key", api_key)
            .header("anthropic-version", &self.config.version)
            .header("content-type", "application/json")
    }

    /// Sends the request, and sends it once more without the thinking of
    /// earlier steps if Claude refuses that. It does when the conversation
    /// before a thinking block changed, as when old messages are trimmed.
    async fn send(&self, request: &GenerateRequest, stream: bool) -> SdkResult<reqwest::Response> {
        let payload = MessagesPayload::from_request(request, stream)?;
        let api_key = key_source::resolve(&self.config.api_key).await?;
        let timeout = request.config.timeout;
        let refused = match self.send_payload(&payload, timeout, &api_key).await {
            Err(err) if kept_reasoning::is_refusal(&err, &["thinking"]) => err,
            sent => return sent,
        };
        let Some(request) = kept_reasoning::without(PROVIDER, request) else {
            return Err(refused);
        };
        kept_reasoning::warn_refused(PROVIDER, &refused);
        let payload = MessagesPayload::from_request(&request, stream)?;
        self.send_payload(&payload, timeout, &api_key).await
    }

    async fn send_payload(
        &self,
        payload: &MessagesPayload,
        timeout: Option<Duration>,
        api_key: &str,
    ) -> SdkResult<reqwest::Response> {
        http::send_with_retry(
            || {
                let mut builder = self.request(api_key);
                if payload.stream == Some(true) {
                    builder = builder.header("accept", "text/event-stream");
                }
                builder.json(payload)
            },
            &self.config.retry_config,
            PROVIDER,
            timeout,
        )
        .await
    }

    pub async fn generate(&self, request: GenerateRequest) -> SdkResult<GenerateResponse> {
        generate_via_model(self, request).await
    }

    pub async fn stream(&self, request: StreamRequest) -> SdkResult<StreamHandle> {
        stream_via_model(self, request).await
    }
}

#[async_trait]
impl LanguageModel for AnthropicProvider {
    async fn generate(&self, request: GenerateRequest) -> SdkResult<GenerateResponse> {
        // Create OpenTelemetry span for this LLM call as child of the current execution span
        let mut span = telemetry::create_gen_ai_span(
            "anthropic",
            &request.model,
            request.otel_context.clone(),
        );

        // Set request configuration attributes
        telemetry::set_request_attributes(&mut span, &request);

        // Optional content capture (enabled by default)
        let capture_content = telemetry::should_capture_content();

        // Capture tool definitions and tool choice
        telemetry::set_tool_request_attributes(&mut span, &request, capture_content);

        if capture_content {
            // Capture system instructions separately per OpenTelemetry spec
            if let Some(system_prompt) = &request.system_prompt {
                let system_instructions = telemetry::serialize_system_instructions(system_prompt);
                span.set_attribute(opentelemetry::KeyValue::new(
                    telemetry::attributes::SYSTEM_INSTRUCTIONS,
                    system_instructions.to_string(),
                ));
            }

            // Capture conversation messages (without system instructions)
            let input_messages = telemetry::serialize_input_messages(&request);
            span.set_attribute(opentelemetry::KeyValue::new(
                telemetry::attributes::INPUT_MESSAGES,
                input_messages.to_string(),
            ));
        }

        let start = std::time::Instant::now();

        let result: SdkResult<GenerateResponse> = async {
            validate_request(&request)?;
            let request = prepare_media(&request, MediaProvider::Anthropic, "anthropic")?;
            let response = self.send(&request, false).await?;

            let metadata = http::extract_metadata(&response);
            let body: JsonValue = response.json().await.map_err(|err| {
                SdkError::Other(anyhow!("failed to parse Anthropic response: {err}"))
            })?;

            let mut result =
                generate_response_from_body(body, request.config.response_format.clone())?;
            result.metadata = Some(metadata);
            Ok(result)
        }
        .await;

        let duration_ms = start.elapsed().as_millis();
        telemetry::set_duration(&mut span, duration_ms);

        match result {
            Ok(response) => {
                telemetry::set_response_attributes(&mut span, &response, capture_content);

                // Calculate and set cost if token usage is available
                if let Some(usage) = &response.usage {
                    if let (Some(input_tokens), Some(output_tokens)) =
                        (usage.prompt_tokens, usage.completion_tokens)
                    {
                        if let Some(cost) = telemetry::calculate_cost(
                            "anthropic",
                            &response.model,
                            input_tokens,
                            output_tokens,
                            usage.cached_tokens,
                        ) {
                            telemetry::set_cost_attributes(&mut span, cost);
                        }
                    }
                }

                span.end();
                Ok(response)
            }
            Err(err) => {
                telemetry::set_error_status(&mut span, &err.to_string());
                span.end();
                Err(err)
            }
        }
    }

    async fn stream(&self, request: StreamRequest) -> SdkResult<StreamHandle> {
        // Create OpenTelemetry span for streaming LLM call
        let mut span = telemetry::create_gen_ai_span(
            "anthropic",
            &request.model,
            request.otel_context.clone(),
        );

        telemetry::set_request_attributes(&mut span, &request);
        span.set_attribute(opentelemetry::KeyValue::new("llm.streaming", true));

        // Optional content capture (enabled by default)
        let capture_content = telemetry::should_capture_content();

        // Capture tool definitions and tool choice
        telemetry::set_tool_request_attributes(&mut span, &request, capture_content);

        if capture_content {
            // Capture system instructions separately per OpenTelemetry spec
            if let Some(system_prompt) = &request.system_prompt {
                let system_instructions = telemetry::serialize_system_instructions(system_prompt);
                span.set_attribute(opentelemetry::KeyValue::new(
                    telemetry::attributes::SYSTEM_INSTRUCTIONS,
                    system_instructions.to_string(),
                ));
            }

            // Capture conversation messages (without system instructions)
            let input_messages = telemetry::serialize_input_messages(&request);
            span.set_attribute(opentelemetry::KeyValue::new(
                telemetry::attributes::INPUT_MESSAGES,
                input_messages.to_string(),
            ));
        }

        let start = std::time::Instant::now();

        let result: SdkResult<StreamHandle> = async {
            validate_request(&request)?;
            let request = prepare_media(&request, MediaProvider::Anthropic, "anthropic")?;
            let response = self.send(&request, true).await?;

            let stream = build_stream(response, request.config.response_format.clone());
            Ok(StreamHandle::new(stream))
        }
        .await;

        let duration_ms = start.elapsed().as_millis();
        telemetry::set_duration(&mut span, duration_ms);

        match result {
            Ok(stream_handle) => {
                span.set_status(opentelemetry::trace::Status::Ok);
                span.end();
                Ok(stream_handle)
            }
            Err(err) => {
                telemetry::set_error_status(&mut span, &err.to_string());
                span.end();
                Err(err)
            }
        }
    }
}

fn validate_request(request: &GenerateRequest) -> SdkResult<()> {
    if request.model.trim().is_empty() {
        return Err(SdkError::Configuration {
            message: "model must be provided for Anthropic requests".to_string(),
            field: Some("model".to_string()),
        });
    }

    if request
        .messages
        .iter()
        .all(|message| message.role == MessageRole::System)
    {
        return Err(SdkError::Configuration {
            message: "at least one non-system message is required for Anthropic requests"
                .to_string(),
            field: None,
        });
    }

    if request.system_prompt.is_none() && request.messages.is_empty() {
        return Err(SdkError::Configuration {
            message: "at least a system prompt or one message is required for Anthropic requests"
                .to_string(),
            field: None,
        });
    }

    Ok(())
}

fn build_stream(
    response: reqwest::Response,
    response_format: ResponseFormat,
) -> Pin<Box<dyn futures::Stream<Item = SdkResult<StreamChunk>> + Send>> {
    let bytes_stream = response.bytes_stream();

    let stream = try_stream! {
        futures::pin_mut!(bytes_stream);
        let mut decoder = SseDecoder::default();
        let mut aggregate = String::new();
        let mut partial = PartialResponse::default();
        let mut blocks: Vec<StreamedBlock> = Vec::new();
        // Track current content block for proper typing of deltas
        let mut _current_block_index: u32 = 0;
        let mut current_block_type = ContentBlockType::Text;

        while let Some(chunk) = bytes_stream.next().await {
            let chunk = chunk.map_err(|err| SdkError::Other(anyhow!("error reading streaming chunk: {err}")))?;
            for event in decoder.ingest(chunk.as_ref())? {
                let trimmed = event.trim();
                if trimmed.is_empty() {
                    continue;
                }

                if trimmed == "[DONE]" {
                    let response = partial.clone().into_generate_response(
                        aggregate.clone(),
                        streamed_tool_calls(&blocks, &aggregate),
                        response_format.clone(),
                    )?;
                    yield StreamChunk::Completed(response);
                    return;
                }

                let parsed: StreamEvent = serde_json::from_str(trimmed)
                    .map_err(|err| SdkError::Other(anyhow!("failed to parse Anthropic stream event: {err}")))?;

                match parsed {
                    StreamEvent::MessageStart { message } => {
                        partial.id = Some(message.id);
                        partial.model = Some(message.model);
                        partial.usage = Some(message.usage);
                    }
                    StreamEvent::ContentBlockStart { index, content_block } => {
                        _current_block_index = index;
                        current_block_type = content_block.content_block_type();

                        // Emit content block start
                        yield StreamChunk::ContentBlockStart {
                            index,
                            block_type: current_block_type,
                        };

                        blocks.push(StreamedBlock::start(index, &content_block));

                        // Handle initial content (if any)
                        if let Some(initial) = content_block.initial_content() {
                            if !initial.is_empty() {
                                // Only aggregate text content (not thinking)
                                if current_block_type == ContentBlockType::Text {
                                    aggregate.push_str(&initial);
                                }
                                yield StreamChunk::Delta {
                                    content: initial,
                                    index,
                                    block_type: current_block_type,
                                };
                            }
                        } else if let Some(tool_json) = content_block.to_tool_use_json() {
                            yield StreamChunk::Delta {
                                content: tool_json,
                                index,
                                block_type: ContentBlockType::Text, // Tool calls are text blocks
                            };
                        }
                    }
                    StreamEvent::ContentBlockDelta { index, delta } => {
                        if let Some(block) = blocks.iter_mut().rfind(|block| block.index == index) {
                            block.add(&delta);
                        }
                        if let Some(text) = delta.text {
                            if !text.is_empty() {
                                // Only aggregate text content (not thinking)
                                if current_block_type == ContentBlockType::Text {
                                    aggregate.push_str(&text);
                                }
                                yield StreamChunk::Delta {
                                    content: text,
                                    index,
                                    block_type: current_block_type,
                                };
                            }
                        } else if let Some(thinking) = delta.thinking {
                            // Handle thinking content delta
                            if !thinking.is_empty() {
                                yield StreamChunk::Delta {
                                    content: thinking,
                                    index,
                                    block_type: ContentBlockType::Thinking,
                                };
                            }
                        } else if let Some(citation) = delta.citation {
                            // Citations arrive as their own deltas, beside
                            // the text they support, and only reach the
                            // caller on the completed response.
                            if let Some(citation) = citation.into_citation() {
                                Citation::push_unique(&mut partial.citations, citation);
                            }
                        } else if let Some(input) = delta.input {
                            let tool_delta = json!({
                                "type": "tool_use_delta",
                                "input": input,
                            })
                            .to_string();
                            yield StreamChunk::Delta {
                                content: tool_delta,
                                index,
                                block_type: ContentBlockType::Text,
                            };
                        }
                    }
                    StreamEvent::MessageDelta { delta, usage } => {
                        if let Some(reason) = delta.stop_reason {
                            partial.stop_reason = Some(reason);
                        }
                        if let Some(usage) = usage {
                            // Anthropic sends input + cache tokens in
                            // `message_start` and only `output_tokens` in
                            // `message_delta`. Merge field-by-field so the
                            // earlier prompt/cache counts are not lost.
                            merge_stream_usage(&mut partial.usage, usage);
                        }
                    }
                    StreamEvent::MessageStop => {
                        let response = partial.clone().into_generate_response(
                            aggregate.clone(),
                            streamed_tool_calls(&blocks, &aggregate),
                            response_format.clone(),
                        )?;
                        yield StreamChunk::Completed(response);
                        return;
                    }
                    StreamEvent::ContentBlockStop { index } => {
                        yield StreamChunk::ContentBlockStop { index };
                    }
                    StreamEvent::Unknown => {
                        // Silently ignore unknown events (ping, error, etc.)
                    }
                }
            }
        }

        Err(SdkError::Other(anyhow!("stream ended before termination signal")))?
    };

    Box::pin(stream)
}

#[derive(Serialize)]
struct MessagesPayload {
    model: String,
    messages: Vec<AnthropicMessage>,
    #[serde(skip_serializing_if = "Option::is_none")]
    system: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cache_control: Option<CacheControl>,
    max_tokens: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    temperature: Option<f32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    top_p: Option<f32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    stream: Option<bool>,
    // Mixed list: user-defined tools and provider-hosted built-ins (e.g. web_search_20250305).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    tools: Vec<JsonValue>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tool_choice: Option<JsonValue>,
    #[serde(skip_serializing_if = "Option::is_none")]
    output_config: Option<OutputConfig>,
}

#[derive(Serialize)]
struct OutputConfig {
    effort: &'static str,
}

/// The effort to ask Claude for, or `None` when the model takes no such
/// setting. Claude has no level under `low`, so the lower ones ask for that.
fn output_config(model: &str, effort: Option<&ReasoningEffort>) -> Option<OutputConfig> {
    let effort = match effort? {
        ReasoningEffort::None | ReasoningEffort::Minimal | ReasoningEffort::Low => "low",
        ReasoningEffort::Medium => "medium",
        ReasoningEffort::High => "high",
    };
    if !model_caps::claude_accepts_effort(model) {
        warn_dropped_param(model, "reasoning_effort");
        return None;
    }
    Some(OutputConfig { effort })
}

impl MessagesPayload {
    fn from_request(request: &GenerateRequest, stream: bool) -> SdkResult<Self> {
        let messages = request
            .messages
            .iter()
            .filter(|message| message.role != MessageRole::System)
            .map(AnthropicMessage::from_sdk_message)
            .collect::<Vec<_>>();
        let GenerationConfig {
            temperature,
            top_p,
            max_output_tokens,
            response_format,
            prompt_cache,
            reasoning_effort,
            modalities: _,
            built_in_tools,
            timeout: _,
        } = request.config.clone();

        let model = normalize_model(&request.model)?;

        let max_tokens = max_output_tokens
            .unwrap_or_else(|| model_caps::claude_default_max_tokens(&model))
            .max(1);

        // Claude after Opus 4.6 / Sonnet 4.6 rejects sampling parameters with a
        // 400, so drop them (with a one-time warning) rather than fail the call.
        let rejects_sampling = model_caps::claude_rejects_sampling_params(&model);
        if rejects_sampling {
            warn_dropped_sampling_params(&model, &request.config);
        }

        let output_config = output_config(&model, reasoning_effort.as_ref());

        let system = augment_system_prompt(request.system_prompt.clone(), &response_format);

        // Build a mixed tools array: user-defined function tools + Anthropic
        // server-side built-ins (web_search_20250305 today). The Agent loop
        // recognizes built-in names and skips local dispatch.
        let mut tools: Vec<JsonValue> = convert_tools(&request.tools)?
            .into_iter()
            .map(|t| serde_json::to_value(t).unwrap_or(JsonValue::Null))
            .collect();

        for built_in in &built_in_tools {
            if let Some(spec) = anthropic_built_in_spec(built_in) {
                tools.push(spec);
            }
        }

        let tool_choice = convert_tool_choice(request.tool_choice.as_ref());

        Ok(Self {
            model,
            messages,
            system,
            cache_control: build_cache_control(prompt_cache.as_ref()),
            max_tokens,
            temperature: temperature.filter(|_| !rejects_sampling),
            top_p: top_p.filter(|_| !rejects_sampling),
            stream: stream.then_some(true),
            tools,
            tool_choice,
            output_config,
        })
    }
}

#[derive(Serialize, Clone, Debug, PartialEq)]
struct CacheControl {
    #[serde(rename = "type")]
    kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    ttl: Option<String>,
}

fn build_cache_control(
    cache: Option<&super::interface::PromptCacheConfig>,
) -> Option<CacheControl> {
    let Some(cache) = cache else {
        return None;
    };
    if !cache.enabled && cache.ttl.is_none() {
        return None;
    }

    Some(CacheControl {
        kind: "ephemeral".to_string(),
        ttl: cache.ttl.as_ref().and_then(|value| {
            let trimmed = value.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_string())
            }
        }),
    })
}

/// Map a generic BuiltInTool to its Anthropic Messages-API tool spec, if any.
/// Returns None for variants Anthropic does not host (CodeInterpreter,
/// FileSearch are OpenAI-only today).
///
/// Versioning note: this defaults to the `web_search_20260209` /
/// `web_fetch_20260209` line, which supports dynamic filtering. Those tool
/// versions are model-gated to Mythos Preview / Opus 4.7 / Opus 4.6 / Sonnet
/// 4.6. Older Anthropic models will reject these and need the older
/// `web_search_20250305` / `web_fetch_20250910` versions; expose this as a
/// per-tool config knob if older-model support becomes a requirement.
///
/// Web search is called directly (`allowed_callers: ["direct"]`), not
/// through dynamic filtering. With dynamic filtering Claude searches from
/// inside code execution, reads the code's output, and writes an answer
/// with no citations, so callers can't tell which pages it relied on.
/// Direct calls cost more input tokens, because every result enters
/// Claude's context, but the answer cites its sources.
fn anthropic_built_in_spec(tool: &BuiltInTool) -> Option<JsonValue> {
    match tool {
        BuiltInTool::WebSearch => Some(json!({
            "type": "web_search_20260209",
            "name": "web_search",
            "allowed_callers": ["direct"],
        })),
        BuiltInTool::WebFetch => Some(json!({
            "type": "web_fetch_20260209",
            "name": "web_fetch",
        })),
        BuiltInTool::CodeInterpreter | BuiltInTool::FileSearch => None,
    }
}

#[derive(Serialize)]
struct AnthropicMessage {
    role: String,
    content: Vec<ContentBlock>,
}

impl AnthropicMessage {
    fn from_sdk_message(message: &Message) -> Self {
        let mut content = Vec::new();

        // Tool result message
        if let Some(tool_call_id) = &message.tool_call_id {
            content.push(ContentBlock::ToolResult {
                tool_use_id: tool_call_id.clone(),
                content: message.content.clone(),
            });
            return Self {
                role: "user".to_string(), // Tool results are always user role
                content,
            };
        }

        // Assistant message with tool calls
        if let Some(tool_calls) = &message.tool_calls {
            if let Some(content) = content_with_thinking(&message.content, tool_calls) {
                return Self {
                    role: "assistant".to_string(),
                    content,
                };
            }

            // Add text content if present
            if !message.content.is_empty() {
                content.push(ContentBlock::Text {
                    text: message.content.clone(),
                });
            }

            // Add tool_use blocks for each tool call
            for tc in tool_calls {
                content.push(ContentBlock::tool_use(tc));
            }

            return Self {
                role: "assistant".to_string(),
                content,
            };
        }

        // A message with parts sends each in order; validate_media has
        // already refused anything Anthropic can't take.
        if !message.parts.is_empty() {
            content.extend(message.parts.iter().map(ContentBlock::from_part));
            return Self {
                role: message.role.as_str().to_string(),
                content,
            };
        }

        // Regular message
        content.push(ContentBlock::Text {
            text: message.content.clone(),
        });

        Self {
            role: message.role.as_str().to_string(),
            content,
        }
    }
}

/// Content block types for Anthropic Messages API
#[derive(Serialize)]
#[serde(tag = "type")]
enum ContentBlock {
    #[serde(rename = "text")]
    Text { text: String },
    #[serde(rename = "tool_use")]
    ToolUse {
        id: String,
        name: String,
        input: JsonValue,
    },
    #[serde(rename = "tool_result")]
    ToolResult {
        tool_use_id: String,
        content: String,
    },
    #[serde(rename = "image")]
    Image { source: MediaSource },
    #[serde(rename = "document")]
    Document { source: MediaSource },
    /// A `thinking` or `redacted_thinking` block, exactly as Claude sent it.
    #[serde(untagged)]
    Thinking(JsonValue),
}

fn is_thinking_type(block_type: &str) -> bool {
    matches!(block_type, "thinking" | "redacted_thinking")
}

/// Keeps a reply's thinking with its tool calls, along with where the text
/// and the calls sit around it: Claude takes thinking back only in its place.
/// The calls are named by id, so their arguments aren't stored twice.
///
/// A reply that used a tool Claude hosts keeps none. The loop doesn't send
/// that tool's blocks back, and Claude refuses thinking that is missing them.
fn keep_thinking(content: &[JsonValue], text: &str, tool_calls: &mut [ToolCall]) {
    let block_type = |block: &JsonValue| block["type"].as_str().unwrap_or_default().to_string();
    if !content.iter().any(|b| is_thinking_type(&block_type(b))) {
        return;
    }
    let mut layout = Vec::with_capacity(content.len());
    for block in content {
        layout.push(match block_type(block).as_str() {
            kind if is_thinking_type(kind) => block.clone(),
            "text" => json!({"type": "text", "text": block["text"]}),
            "tool_use" => json!({"type": "tool_use", "id": block["id"]}),
            _ => return,
        });
    }
    kept_reasoning::keep(PROVIDER, layout, text, tool_calls);
}

/// A reply's content with its thinking back in place, or `None` when it kept
/// none or was edited since: Claude signs thinking for the reply it wrote.
fn content_with_thinking(text: &str, tool_calls: &[ToolCall]) -> Option<Vec<ContentBlock>> {
    let mut content = Vec::new();
    let mut kept_text = String::new();
    let mut calls = tool_calls.iter();
    for block in kept_reasoning::kept(PROVIDER, tool_calls)? {
        match block["type"].as_str()? {
            "text" => {
                let part = block["text"].as_str()?;
                kept_text.push_str(part);
                // Claude can write a blank text block but refuses one.
                if !part.trim().is_empty() {
                    content.push(ContentBlock::Text {
                        text: part.to_string(),
                    });
                }
            }
            "tool_use" => {
                let call = calls.next()?;
                if block["id"].as_str()? != call.id {
                    return None;
                }
                content.push(ContentBlock::tool_use(call));
            }
            _ => content.push(ContentBlock::Thinking(block.clone())),
        }
    }
    (kept_text == text && calls.next().is_none()).then_some(content)
}

/// Where an image or document's bytes come from.
#[derive(Serialize)]
#[serde(tag = "type")]
enum MediaSource {
    #[serde(rename = "base64")]
    Base64 { media_type: String, data: String },
    #[serde(rename = "url")]
    Url { url: String },
}

impl ContentBlock {
    fn tool_use(call: &ToolCall) -> Self {
        Self::ToolUse {
            id: call.id.clone(),
            name: call.name.clone(),
            input: serde_json::from_str(&call.arguments).unwrap_or_else(|_| json!({})),
        }
    }

    fn from_part(part: &ContentPart) -> Self {
        match part {
            ContentPart::Text(text) => Self::Text { text: text.clone() },
            ContentPart::File(file) => {
                let source = match &file.data {
                    FileData::Url(url) => MediaSource::Url { url: url.clone() },
                    FileData::Bytes(_) => MediaSource::Base64 {
                        media_type: file.wire_media_type(),
                        data: file.base64().unwrap_or_default(),
                    },
                };
                match file.kind() {
                    MediaKind::Image => Self::Image { source },
                    // PDFs and other documents; Anthropic decides which
                    // types it reads.
                    _ => Self::Document { source },
                }
            }
        }
    }
}

#[derive(Serialize)]
struct AnthropicTool {
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<String>,
    input_schema: JsonValue,
}

/// Builds the response from Anthropic's JSON body. The body itself becomes
/// `raw`, so fields this parser doesn't read, such as web search results,
/// stay available to callers.
fn generate_response_from_body(
    body: JsonValue,
    response_format: ResponseFormat,
) -> SdkResult<GenerateResponse> {
    let parsed = MessagesResponse::deserialize(&body)
        .map_err(|err| SdkError::Other(anyhow!("failed to parse Anthropic response: {err}")))?;
    parsed.into_generate_response(body, response_format)
}

#[derive(Deserialize)]
struct MessagesResponse {
    id: String,
    model: String,
    content: Vec<TextBlockResponse>,
    #[serde(rename = "stop_reason")]
    stop_reason: Option<String>,
    usage: Option<Usage>,
}

impl MessagesResponse {
    fn into_generate_response(
        self,
        raw: JsonValue,
        response_format: ResponseFormat,
    ) -> SdkResult<GenerateResponse> {
        let MessagesResponse {
            id,
            model,
            content,
            stop_reason,
            usage,
        } = self;

        let mut text_parts = Vec::new();
        let mut tool_calls = Vec::new();
        let mut citations = Vec::new();

        for block in content {
            match block.block_type.as_str() {
                "text" => {
                    if let Some(text) = &block.text {
                        text_parts.push(text.clone());
                    }
                    for citation in block.citations.into_iter().flatten() {
                        if let Some(citation) = citation.into_citation() {
                            Citation::push_unique(&mut citations, citation);
                        }
                    }
                }
                "tool_use" | "server_tool_use" => {
                    // Extract tool call information from tool_use block
                    if let (Some(id), Some(name), Some(input)) =
                        (&block.id, &block.name, &block.input)
                    {
                        tool_calls.push(ToolCall {
                            id: id.clone(),
                            name: name.clone(),
                            arguments: input.to_string(),
                            provider_data: None,
                        });
                    }
                }
                _ => {}
            }
        }

        let text = text_parts.join("");
        if let Some(content) = raw["content"].as_array() {
            keep_thinking(content, &text, &mut tool_calls);
        }

        let object = match response_format {
            ResponseFormat::Text => None,
            ResponseFormat::Json => Some(parse_json_value(&text)?),
            ResponseFormat::JsonSchema(_) => Some(parse_json_value(&text)?),
        };

        Ok(GenerateResponse {
            id,
            model,
            created: None,
            text,
            usage: usage_from_api(usage),
            finish_reason: stop_reason,
            tool_calls: if tool_calls.is_empty() {
                None
            } else {
                Some(tool_calls)
            },
            object,
            citations,
            raw: Some(raw),
            metadata: None,
        })
    }
}

#[derive(Deserialize)]
struct TextBlockResponse {
    #[serde(rename = "type")]
    block_type: String,
    #[serde(default)]
    text: Option<String>,
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    input: Option<JsonValue>,
    /// Sources a text block cites, sent when a built-in tool such as web
    /// search grounded the answer.
    #[serde(default)]
    citations: Option<Vec<AnthropicCitation>>,
}

/// One entry of a text block's `citations`. Web search citations carry a
/// URL; document citations don't, and are left out of `citations`.
#[derive(Deserialize)]
struct AnthropicCitation {
    #[serde(default)]
    url: Option<String>,
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    cited_text: Option<String>,
}

impl AnthropicCitation {
    fn into_citation(self) -> Option<Citation> {
        Some(Citation {
            url: self.url?,
            title: self.title,
            cited_text: self.cited_text,
        })
    }
}

#[derive(Deserialize, Serialize, Clone)]
struct Usage {
    input_tokens: Option<u32>,
    output_tokens: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cache_creation_input_tokens: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cache_read_input_tokens: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    server_tool_use: Option<ServerToolUsage>,
}

#[derive(Deserialize, Serialize, Clone)]
struct ServerToolUsage {
    web_search_requests: Option<u32>,
}

/// Merge a streaming usage update into the accumulated usage, overwriting only
/// the fields the update actually carries.
///
/// Anthropic streams report prompt and cache tokens once in `message_start` and
/// then send `message_delta` events that only contain the running
/// `output_tokens`. A naive replace would discard the prompt/cache counts, so
/// we merge per-field instead.
fn merge_stream_usage(target: &mut Option<Usage>, update: Usage) {
    match target {
        Some(existing) => {
            if update.input_tokens.is_some() {
                existing.input_tokens = update.input_tokens;
            }
            if update.output_tokens.is_some() {
                existing.output_tokens = update.output_tokens;
            }
            if update.cache_creation_input_tokens.is_some() {
                existing.cache_creation_input_tokens = update.cache_creation_input_tokens;
            }
            if update.cache_read_input_tokens.is_some() {
                existing.cache_read_input_tokens = update.cache_read_input_tokens;
            }
            if let Some(search_usage) = update
                .server_tool_use
                .filter(|usage| usage.web_search_requests.is_some())
            {
                existing.server_tool_use = Some(search_usage);
            }
        }
        None => *target = Some(update),
    }
}

fn usage_from_api(usage: Option<Usage>) -> Option<TokenUsage> {
    usage.map(|usage| {
        let cache_creation = usage.cache_creation_input_tokens;
        let cache_read = usage.cache_read_input_tokens;
        // Anthropic reports `input_tokens` as the cache-miss tokens only,
        // excluding cache reads and writes. Normalize to the OpenAI convention
        // where `prompt_tokens` counts all input tokens (misses + cache reads +
        // cache writes) so that `cached_tokens` is a subset of `prompt_tokens`.
        let prompt_tokens = usage
            .input_tokens
            .map(|input| input + cache_creation.unwrap_or(0) + cache_read.unwrap_or(0));
        let total_tokens = match (prompt_tokens, usage.output_tokens) {
            (Some(prompt), Some(output)) => Some(prompt + output),
            _ => None,
        };
        TokenUsage {
            prompt_tokens,
            completion_tokens: usage.output_tokens,
            total_tokens,
            cached_tokens: cache_read,
            cache_creation_tokens: cache_creation,
            web_search_requests: usage
                .server_tool_use
                .and_then(|usage| usage.web_search_requests)
                .unwrap_or(0),
        }
    })
}

fn parse_json_value(text: &str) -> SdkResult<JsonValue> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err(SdkError::Other(anyhow!(
            "expected JSON response but model returned empty content"
        )));
    }

    let json = markdown_fenced_json_body(trimmed).unwrap_or(trimmed);
    serde_json::from_str(json)
        .map_err(|err| SdkError::Other(anyhow!("failed to parse JSON response: {err}")))
}

/// Anthropic JSON mode is prompt-mediated, so otherwise valid responses can
/// arrive inside a single Markdown code fence. Accept only a fence that wraps
/// the entire response; extracting JSON from arbitrary prose would hide model
/// contract violations.
fn markdown_fenced_json_body(text: &str) -> Option<&str> {
    let fenced = text.strip_prefix("```")?;
    let (language, body) = fenced.split_once('\n')?;
    if !language.trim().is_empty() && !language.trim().eq_ignore_ascii_case("json") {
        return None;
    }

    body.trim_end().strip_suffix("```").map(str::trim)
}

fn augment_system_prompt(existing: Option<String>, format: &ResponseFormat) -> Option<String> {
    let mut system = existing.unwrap_or_default();
    if let Some(instruction) = response_format_instruction(format) {
        if !system.trim().is_empty() {
            system.push_str("\n\n");
        }
        system.push_str(&instruction);
    }

    if system.trim().is_empty() {
        None
    } else {
        Some(system)
    }
}

fn response_format_instruction(format: &ResponseFormat) -> Option<String> {
    match format {
        ResponseFormat::Text => None,
        ResponseFormat::Json => Some("Please respond with a valid JSON object.".to_string()),
        ResponseFormat::JsonSchema(schema) => {
            let schema_text = serde_json::to_string_pretty(&schema.schema)
                .unwrap_or_else(|_| schema.schema.to_string());
            Some(format!(
                "Respond with a JSON object matching the following schema (strict={}):\n{}",
                schema.strict, schema_text
            ))
        }
    }
}

fn convert_tools(tools: &[ToolDefinition]) -> SdkResult<Vec<AnthropicTool>> {
    let mut result = Vec::new();
    for tool in tools {
        let schema = tool.parameters.clone().unwrap_or_else(|| {
            json!({
                "type": "object",
                "properties": {},
            })
        });

        result.push(AnthropicTool {
            name: tool.name.clone(),
            description: tool.description.clone(),
            input_schema: schema,
        });
    }
    Ok(result)
}

fn convert_tool_choice(choice: Option<&ToolChoice>) -> Option<JsonValue> {
    match choice {
        None => None,
        Some(ToolChoice::Auto) => Some(json!({"type": "auto"})),
        Some(ToolChoice::None) => Some(json!({"type": "none"})),
        Some(ToolChoice::Required) => Some(json!({"type": "any"})), // Anthropic uses "any" for required
        Some(ToolChoice::Tool { name }) => Some(json!({"type": "tool", "name": name})),
    }
}

fn normalize_model(model: &str) -> SdkResult<String> {
    let trimmed = model.trim();
    if trimmed.is_empty() {
        return Err(SdkError::Configuration {
            message: "model id must not be empty for Anthropic requests".to_string(),
            field: Some("model".to_string()),
        });
    }

    if let Some((provider, rest)) = trimmed.split_once('/') {
        let rest = rest.trim();
        if provider != "anthropic" {
            return Err(SdkError::Configuration {
                message: format!(
                    "Anthropic provider expects model ids prefixed with `anthropic/`; got `{provider}`"
                ),
                field: Some("model".to_string()),
            });
        }
        if rest.is_empty() {
            return Err(SdkError::Configuration {
                message: "model id must be provided after `anthropic/` prefix".to_string(),
                field: Some("model".to_string()),
            });
        }
        Ok(rest.to_string())
    } else {
        Ok(trimmed.to_string())
    }
}

#[derive(Deserialize)]
#[serde(tag = "type")]
enum StreamEvent {
    #[serde(rename = "message_start")]
    MessageStart { message: StreamMessage },
    #[serde(rename = "content_block_start")]
    ContentBlockStart {
        #[allow(unused)]
        index: u32,
        content_block: StreamContentBlock,
    },
    #[serde(rename = "content_block_delta")]
    ContentBlockDelta {
        #[allow(unused)]
        index: u32,
        delta: StreamContentDelta,
    },
    #[serde(rename = "content_block_stop")]
    ContentBlockStop {
        #[allow(unused)]
        index: u32,
    },
    #[serde(rename = "message_delta")]
    MessageDelta {
        delta: StreamMessageDelta,
        usage: Option<Usage>,
    },
    #[serde(rename = "message_stop")]
    MessageStop,
    /// Catch-all for unknown events (e.g., "ping", "error")
    /// These are silently ignored to keep the stream alive.
    #[serde(other)]
    Unknown,
}

#[derive(Deserialize)]
struct StreamMessage {
    id: String,
    model: String,
    usage: Usage,
}

#[derive(Deserialize)]
struct StreamContentBlock {
    #[serde(rename = "type")]
    block_type: String,
    text: Option<String>,
    /// Thinking content (for extended thinking models)
    #[serde(default)]
    thinking: Option<String>,
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    input: Option<JsonValue>,
    #[serde(default)]
    signature: Option<String>,
    /// Encrypted reasoning, in a `redacted_thinking` block.
    #[serde(default)]
    data: Option<String>,
}

/// One content block put together from its stream events.
struct StreamedBlock {
    index: u32,
    block_type: String,
    id: Option<String>,
    name: Option<String>,
    text: String,
    thinking: String,
    signature: String,
    data: Option<String>,
    /// The input sent with the block's start, usually an empty object.
    input: Option<JsonValue>,
    /// The input sent as it was written, in pieces of JSON text.
    input_json: String,
}

impl StreamedBlock {
    fn start(index: u32, block: &StreamContentBlock) -> Self {
        Self {
            index,
            block_type: block.block_type.clone(),
            id: block.id.clone(),
            name: block.name.clone(),
            text: block.text.clone().unwrap_or_default(),
            thinking: block.thinking.clone().unwrap_or_default(),
            signature: block.signature.clone().unwrap_or_default(),
            data: block.data.clone(),
            input: block.input.clone(),
            input_json: String::new(),
        }
    }

    fn add(&mut self, delta: &StreamContentDelta) {
        for (whole, part) in [
            (&mut self.text, &delta.text),
            (&mut self.thinking, &delta.thinking),
            (&mut self.signature, &delta.signature),
            (&mut self.input_json, &delta.partial_json),
        ] {
            if let Some(part) = part {
                whole.push_str(part);
            }
        }
    }

    fn tool_call(&self) -> Option<ToolCall> {
        if !matches!(self.block_type.as_str(), "tool_use" | "server_tool_use") {
            return None;
        }
        let arguments = if self.input_json.is_empty() {
            self.input.clone().unwrap_or_else(|| json!({})).to_string()
        } else {
            self.input_json.clone()
        };
        Some(ToolCall {
            id: self.id.clone()?,
            name: self.name.clone()?,
            arguments,
            provider_data: None,
        })
    }

    /// The block as a complete response holds it, less a call's input.
    fn content(&self) -> JsonValue {
        match self.block_type.as_str() {
            "thinking" => json!({
                "type": "thinking",
                "thinking": self.thinking,
                "signature": self.signature,
            }),
            "redacted_thinking" => json!({"type": "redacted_thinking", "data": self.data}),
            "text" => json!({"type": "text", "text": self.text}),
            other => json!({"type": other, "id": self.id}),
        }
    }
}

fn streamed_tool_calls(blocks: &[StreamedBlock], text: &str) -> Vec<ToolCall> {
    let mut tool_calls: Vec<ToolCall> =
        blocks.iter().filter_map(StreamedBlock::tool_call).collect();
    let content: Vec<JsonValue> = blocks.iter().map(StreamedBlock::content).collect();
    keep_thinking(&content, text, &mut tool_calls);
    tool_calls
}

impl StreamContentBlock {
    /// Get the content block type for this block.
    fn content_block_type(&self) -> ContentBlockType {
        match self.block_type.as_str() {
            "thinking" => ContentBlockType::Thinking,
            _ => ContentBlockType::Text,
        }
    }

    /// Check if this is a thinking block.
    fn is_thinking(&self) -> bool {
        self.block_type == "thinking"
    }

    fn is_tool_use(&self) -> bool {
        matches!(self.block_type.as_str(), "tool_use" | "server_tool_use")
    }

    /// Get the initial content for this block (if any).
    fn initial_content(&self) -> Option<String> {
        if self.is_thinking() {
            self.thinking.clone()
        } else {
            self.text.clone()
        }
    }

    #[allow(dead_code)]
    fn to_text_delta(&self) -> Option<String> {
        if self.block_type == "text" {
            self.text.clone()
        } else {
            None
        }
    }

    #[allow(dead_code)]
    fn to_thinking_delta(&self) -> Option<String> {
        if self.block_type == "thinking" {
            self.thinking.clone()
        } else {
            None
        }
    }

    fn to_tool_use_json(&self) -> Option<String> {
        if self.is_tool_use() {
            let json = json!({
                "type": self.block_type,
                "id": self.id,
                "name": self.name,
                "input": self.input.clone().unwrap_or_else(|| json!({})),
            });
            Some(json.to_string())
        } else {
            None
        }
    }
}

#[derive(Deserialize)]
struct StreamContentDelta {
    #[serde(rename = "type")]
    #[allow(unused)]
    delta_type: String,
    text: Option<String>,
    /// Thinking content delta (for extended thinking models)
    #[serde(default)]
    thinking: Option<String>,
    #[serde(default)]
    input: Option<JsonValue>,
    /// The next piece of a tool call's input, as JSON text.
    #[serde(default)]
    partial_json: Option<String>,
    /// Sent at the end of a thinking block, and needed to send it back.
    #[serde(default)]
    signature: Option<String>,
    /// One source, sent as a `citations_delta` while a text block streams.
    #[serde(default)]
    citation: Option<AnthropicCitation>,
}

#[derive(Deserialize)]
struct StreamMessageDelta {
    stop_reason: Option<String>,
}

#[derive(Default, Clone)]
struct PartialResponse {
    id: Option<String>,
    model: Option<String>,
    usage: Option<Usage>,
    stop_reason: Option<String>,
    citations: Vec<Citation>,
}

impl PartialResponse {
    fn into_generate_response(
        self,
        text: String,
        tool_calls: Vec<ToolCall>,
        response_format: ResponseFormat,
    ) -> SdkResult<GenerateResponse> {
        let usage = usage_from_api(self.usage.clone());
        let object = match response_format {
            ResponseFormat::Text => None,
            ResponseFormat::Json => Some(parse_json_value(&text)?),
            ResponseFormat::JsonSchema(_) => Some(parse_json_value(&text)?),
        };

        Ok(GenerateResponse {
            id: self.id.unwrap_or_default(),
            model: self.model.unwrap_or_default(),
            created: None,
            text,
            usage,
            finish_reason: self.stop_reason,
            tool_calls: if tool_calls.is_empty() {
                None
            } else {
                Some(tool_calls)
            },
            object,
            citations: self.citations,
            raw: None,
            metadata: None,
        })
    }
}

#[derive(Default)]
struct SseDecoder {
    buffer: String,
    incomplete_utf8: Vec<u8>,
}

impl SseDecoder {
    fn ingest(&mut self, chunk: &[u8]) -> SdkResult<Vec<String>> {
        super::sse::append_utf8(&mut self.buffer, &mut self.incomplete_utf8, chunk)?;

        let mut events = Vec::new();
        loop {
            if let Some(idx) = find_event_delimiter(&self.buffer) {
                let (event, remaining) = self.buffer.split_at(idx);
                let delimiter_len = delimiter_length(remaining);
                let event = event.to_string();
                self.buffer = remaining[delimiter_len..].to_string();

                let mut data = String::new();
                for line in event.lines() {
                    if let Some(rest) = line.strip_prefix("data:") {
                        if !data.is_empty() {
                            data.push('\n');
                        }
                        data.push_str(rest.trim_start());
                    }
                }

                if !data.is_empty() {
                    events.push(data);
                }
            } else {
                break;
            }
        }

        Ok(events)
    }
}

fn find_event_delimiter(buffer: &str) -> Option<usize> {
    buffer.find("\n\n").or_else(|| buffer.find("\r\n\r\n"))
}

fn delimiter_length(remaining: &str) -> usize {
    if remaining.starts_with("\r\n\r\n") {
        4
    } else {
        2
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_parts_in_tool_calls_and_results_reach_anthropic() {
        use crate::lm::media::{prepare_media, ContentPart, MediaProvider};
        let mut assistant = Message::assistant_with_tool_calls(
            "",
            vec![crate::lm::ToolCall {
                id: "call-1".to_string(),
                name: "weather".to_string(),
                arguments: "{}".to_string(),
                provider_data: None,
            }],
        );
        assistant.parts = vec![ContentPart::text("Let me check.")];
        let mut result = Message::tool_result("call-1", "");
        result.parts = vec![ContentPart::text("sunny, 20C")];
        let mut request = GenerateRequest::new("claude-sonnet-4-6");
        request.messages = vec![Message::user("Weather?"), assistant, result];

        let prepared = prepare_media(&request, MediaProvider::Anthropic, "anthropic").unwrap();
        let body =
            serde_json::to_value(MessagesPayload::from_request(&prepared, false).unwrap()).unwrap();
        let text = body.to_string();
        assert!(text.contains("Let me check."), "{text}");
        assert!(text.contains("sunny, 20C"), "{text}");
    }

    #[test]
    fn file_parts_match_the_shared_fixture() {
        for (name, request, expected) in crate::lm::media::fixtures::request_cases("anthropic") {
            let request = crate::lm::media::prepare_media(
                &request,
                crate::lm::media::MediaProvider::Anthropic,
                "Anthropic",
            )
            .unwrap();
            let body =
                serde_json::to_value(MessagesPayload::from_request(&request, false).unwrap())
                    .unwrap();
            assert_eq!(body["messages"][0], expected, "{name}");
        }
    }

    #[test]
    fn json_response_accepts_markdown_fenced_object() {
        let parsed = parse_json_value("```json\n{\"city\":\"Paris\"}\n```").unwrap();

        assert_eq!(parsed, json!({"city": "Paris"}));
    }

    #[test]
    fn json_response_rejects_prose_wrapped_object() {
        let error = parse_json_value("Here is the result: {\"city\":\"Paris\"}").unwrap_err();

        assert!(error.to_string().contains("failed to parse JSON response"));
    }

    #[test]
    fn response_server_tool_use_surfaces_as_tool_call() {
        let json = r#"{
            "id": "msg_123",
            "model": "claude-sonnet-4-5",
            "content": [
                {
                    "type": "server_tool_use",
                    "id": "srvtoolu_1",
                    "name": "web_search",
                    "input": {"query": "AGNT5"}
                },
                {
                    "type": "text",
                    "text": "Search complete."
                }
            ],
            "stop_reason": "end_turn",
            "usage": {"input_tokens": 10, "output_tokens": 5}
        }"#;

        let body: JsonValue = serde_json::from_str(json).unwrap();
        let generated = generate_response_from_body(body, ResponseFormat::Text).unwrap();

        assert_eq!(generated.text, "Search complete.");
        let tool_calls = generated.tool_calls.unwrap();
        assert_eq!(tool_calls.len(), 1);
        assert_eq!(tool_calls[0].id, "srvtoolu_1");
        assert_eq!(tool_calls[0].name, "web_search");
        assert_eq!(tool_calls[0].arguments, r#"{"query":"AGNT5"}"#);
    }

    #[test]
    fn usage_normalizes_cache_tokens_into_prompt_total() {
        // Anthropic reports `input_tokens` as cache-miss tokens only. The
        // normalized usage should fold cache reads + writes into prompt_tokens
        // while surfacing them separately.
        let usage: Usage = serde_json::from_str(
            r#"{
                "input_tokens": 100,
                "output_tokens": 20,
                "cache_creation_input_tokens": 30,
                "cache_read_input_tokens": 50
            }"#,
        )
        .unwrap();

        let normalized = usage_from_api(Some(usage)).unwrap();
        // 100 misses + 30 writes + 50 reads = 180 total input tokens.
        assert_eq!(normalized.prompt_tokens, Some(180));
        assert_eq!(normalized.completion_tokens, Some(20));
        assert_eq!(normalized.total_tokens, Some(200));
        assert_eq!(normalized.cached_tokens, Some(50));
        assert_eq!(normalized.cache_creation_tokens, Some(30));
    }

    #[test]
    fn web_search_runs_directly_so_answers_cite_their_sources() {
        // With dynamic filtering, the default for web_search_20260209, Claude
        // searches from inside code execution, reads the code's output and
        // writes an answer with no citations. Calling web search directly
        // puts the results in Claude's context, so the answer cites them.
        let request = GenerateRequest::new("anthropic/claude-sonnet-5-5")
            .user_message("Which CRM suits a small accounting firm?")
            .configure(|c| c.built_in_tools = vec![BuiltInTool::WebSearch]);
        let payload =
            serde_json::to_value(MessagesPayload::from_request(&request, false).unwrap()).unwrap();

        let web_search = payload["tools"]
            .as_array()
            .unwrap()
            .iter()
            .find(|tool| tool["name"] == "web_search")
            .expect("web_search tool is sent");
        assert_eq!(web_search["type"], "web_search_20260209");
        assert_eq!(web_search["allowed_callers"], json!(["direct"]));
    }

    #[test]
    fn sampling_params_dropped_for_models_that_reject_them() {
        // Opus 4.7+, Sonnet 5, Opus 5 and Fable return a 400 for temperature
        // and top_p, so the Agent's default temperature must not reach them
        // (AGNT5-1403). Older models keep receiving both.
        let configured = |model: &str| {
            let request = GenerateRequest::new(model)
                .user_message("What is 17 x 23?")
                .configure(|c| {
                    c.temperature = Some(0.7);
                    c.top_p = Some(0.9);
                });
            serde_json::to_value(MessagesPayload::from_request(&request, false).unwrap()).unwrap()
        };

        for model in [
            "anthropic/claude-opus-4-7",
            "anthropic/claude-sonnet-5",
            "anthropic/claude-opus-5",
            "anthropic/claude-fable-5-1",
        ] {
            let value = configured(model);
            assert!(
                value.get("temperature").is_none(),
                "{model} got temperature"
            );
            assert!(value.get("top_p").is_none(), "{model} got top_p");
        }

        let value = configured("anthropic/claude-haiku-4-5");
        assert!((value["temperature"].as_f64().unwrap() - 0.7).abs() < 1e-6);
        assert!((value["top_p"].as_f64().unwrap() - 0.9).abs() < 1e-6);
    }

    #[test]
    fn default_max_tokens_leaves_room_for_thinking() {
        // max_tokens covers thinking plus the answer. The old 1024 default cut
        // Opus 5 answers off mid-sentence (AGNT5-1403).
        let max_tokens = |model: &str, explicit: Option<u32>| {
            let request = GenerateRequest::new(model)
                .user_message("Explain TCP congestion control.")
                .configure(|c| c.max_output_tokens = explicit);
            MessagesPayload::from_request(&request, false)
                .unwrap()
                .max_tokens
        };

        assert_eq!(max_tokens("anthropic/claude-opus-5", None), 16_384);
        assert_eq!(max_tokens("anthropic/claude-haiku-4-5", None), 4_096);
        assert_eq!(max_tokens("anthropic/claude-opus-5", Some(512)), 512);
    }

    #[test]
    fn request_payload_includes_top_level_cache_control() {
        let request = GenerateRequest::new("anthropic/claude-3-5-haiku-latest")
            .system_prompt("Stable instructions")
            .user_message("Summarize this")
            .configure(|config| {
                config.prompt_cache = Some(crate::lm::PromptCacheConfig::enabled().ttl("1h"));
            });

        let payload = MessagesPayload::from_request(&request, false).unwrap();
        let value = serde_json::to_value(payload).unwrap();

        assert_eq!(value["system"], "Stable instructions");
        assert_eq!(
            value["cache_control"],
            json!({"type": "ephemeral", "ttl": "1h"})
        );
    }

    #[test]
    fn streaming_usage_merge_preserves_prompt_and_cache_tokens() {
        // message_start carries input + cache tokens; message_delta only
        // carries the running output_tokens. The merged result must retain the
        // prompt/cache counts from message_start.
        let mut acc: Option<Usage> = Some(
            serde_json::from_str(
                r#"{"input_tokens": 100, "output_tokens": 1, "cache_read_input_tokens": 40}"#,
            )
            .unwrap(),
        );
        let delta: Usage = serde_json::from_str(r#"{"output_tokens": 25}"#).unwrap();
        merge_stream_usage(&mut acc, delta);

        let normalized = usage_from_api(acc).unwrap();
        // 100 misses + 40 reads folded into prompt_tokens; output from the delta.
        assert_eq!(normalized.prompt_tokens, Some(140));
        assert_eq!(normalized.completion_tokens, Some(25));
        assert_eq!(normalized.cached_tokens, Some(40));
    }

    #[test]
    fn usage_without_cache_fields_is_unchanged() {
        let usage: Usage =
            serde_json::from_str(r#"{"input_tokens": 10, "output_tokens": 5}"#).unwrap();
        let normalized = usage_from_api(Some(usage)).unwrap();
        assert_eq!(normalized.web_search_requests, 0);
        assert_eq!(normalized.prompt_tokens, Some(10));
        assert_eq!(normalized.total_tokens, Some(15));
        assert_eq!(normalized.cached_tokens, None);
        assert_eq!(normalized.cache_creation_tokens, None);
    }

    fn web_search_response_body() -> JsonValue {
        json!({
            "id": "msg_ws",
            "model": "claude-sonnet-5-5",
            "content": [
                {
                    "type": "server_tool_use",
                    "id": "srvtoolu_ws",
                    "name": "web_search",
                    "input": {"query": "best CRM for accountants"}
                },
                {
                    "type": "web_search_tool_result",
                    "tool_use_id": "srvtoolu_ws",
                    "content": [{
                        "type": "web_search_result",
                        "url": "https://example.com/crm",
                        "title": "CRM guide",
                        "encrypted_content": "opaque",
                        "page_age": "2 days ago"
                    }]
                },
                {
                    "type": "text",
                    "text": "Firms like it for billing.",
                    "citations": [
                        {
                            "type": "web_search_result_location",
                            "url": "https://example.com/crm",
                            "title": "CRM guide",
                            "encrypted_index": "opaque",
                            "cited_text": "Built for accounting firms."
                        },
                        {
                            "type": "web_search_result_location",
                            "url": "https://example.org/review",
                            "title": "Review",
                            "encrypted_index": "opaque",
                            "cited_text": "Billing is the standout."
                        }
                    ]
                },
                {
                    "type": "text",
                    "text": " It also syncs mail.",
                    "citations": [{
                        "type": "web_search_result_location",
                        "url": "https://example.com/crm",
                        "title": "CRM guide",
                        "encrypted_index": "opaque",
                        "cited_text": "Built for accounting firms."
                    }]
                }
            ],
            "stop_reason": "end_turn",
            "usage": {"input_tokens": 10, "output_tokens": 5, "server_tool_use": {"web_search_requests": 1}}
        })
    }

    #[test]
    fn web_search_response_surfaces_cited_sources() {
        let generated =
            generate_response_from_body(web_search_response_body(), ResponseFormat::Text).unwrap();

        assert_eq!(generated.usage.as_ref().unwrap().web_search_requests, 1);
        assert_eq!(
            generated.text,
            "Firms like it for billing. It also syncs mail."
        );
        assert_eq!(
            generated.citations,
            vec![
                Citation {
                    url: "https://example.com/crm".to_string(),
                    title: Some("CRM guide".to_string()),
                    cited_text: Some("Built for accounting firms.".to_string()),
                },
                Citation {
                    url: "https://example.org/review".to_string(),
                    title: Some("Review".to_string()),
                    cited_text: Some("Billing is the standout.".to_string()),
                },
            ]
        );
    }

    #[test]
    fn raw_is_the_provider_body_unchanged() {
        let body = web_search_response_body();
        let generated = generate_response_from_body(body.clone(), ResponseFormat::Text).unwrap();

        assert_eq!(generated.raw, Some(body));
    }

    #[tokio::test]
    async fn streaming_web_search_response_surfaces_cited_sources() {
        let events = [
            json!({"type": "message_start", "message": {
                "id": "msg_ws", "model": "claude-sonnet-5-5",
                "usage": {"input_tokens": 10, "output_tokens": 1}
            }}),
            json!({"type": "content_block_start", "index": 0, "content_block": {
                "type": "text", "text": "", "citations": []
            }}),
            json!({"type": "content_block_delta", "index": 0, "delta": {
                "type": "citations_delta",
                "citation": {
                    "type": "web_search_result_location",
                    "url": "https://example.com/crm",
                    "title": "CRM guide",
                    "encrypted_index": "opaque",
                    "cited_text": "Built for accounting firms."
                }
            }}),
            json!({"type": "content_block_delta", "index": 0, "delta": {
                "type": "text_delta", "text": "Firms like it."
            }}),
            json!({"type": "content_block_stop", "index": 0}),
            json!({"type": "message_delta", "delta": {"stop_reason": "end_turn"},
                "usage": {"output_tokens": 5, "server_tool_use": {"web_search_requests": 3}}}),
            json!({"type": "message_delta", "delta": {}, "usage": {"output_tokens": 6}}),
            json!({"type": "message_stop"}),
        ];
        let body: String = events
            .iter()
            .map(|event| {
                format!(
                    "event: {}\ndata: {}\n\n",
                    event["type"].as_str().unwrap(),
                    event
                )
            })
            .collect();
        let response = reqwest::Response::from(::http::Response::new(body));

        let mut stream = build_stream(response, ResponseFormat::Text);
        let mut completed = None;
        while let Some(chunk) = stream.next().await {
            if let StreamChunk::Completed(response) = chunk.unwrap() {
                completed = Some(response);
            }
        }
        let completed = completed.expect("stream should complete");

        assert_eq!(completed.text, "Firms like it.");
        assert_eq!(completed.usage.unwrap().web_search_requests, 3);
        assert_eq!(
            completed.citations,
            vec![Citation {
                url: "https://example.com/crm".to_string(),
                title: Some("CRM guide".to_string()),
                cited_text: Some("Built for accounting firms.".to_string()),
            }]
        );
    }

    #[test]
    fn streaming_server_tool_use_block_is_treated_as_tool_use() {
        let block: StreamContentBlock = serde_json::from_value(json!({
            "type": "server_tool_use",
            "id": "srvtoolu_1",
            "name": "web_fetch",
            "input": {"url": "https://example.com"}
        }))
        .unwrap();

        assert!(block.is_tool_use());
        let tool_json: JsonValue =
            serde_json::from_str(&block.to_tool_use_json().unwrap()).unwrap();
        assert_eq!(tool_json["type"], "server_tool_use");
        assert_eq!(tool_json["id"], "srvtoolu_1");
        assert_eq!(tool_json["name"], "web_fetch");
        assert_eq!(tool_json["input"]["url"], "https://example.com");
    }
}
