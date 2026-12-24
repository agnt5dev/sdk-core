use std::env;
use std::pin::Pin;
use std::time::Duration;

use anyhow::anyhow;
use async_stream::try_stream;
use async_trait::async_trait;
use futures::{Stream, StreamExt};
use opentelemetry::trace::Span;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::error::{Result as SdkResult, SdkError};

use super::decisions::{self, DecisionRequest, DecisionResponse};
use super::http;
use super::interface::{
    decide as decide_via_model, generate as generate_via_model, stream as stream_via_model,
    BuiltInTool, ContentBlockType, GenerateRequest, GenerateResponse, LanguageModel, Modality,
    ReasoningEffort, ResponseFormat, StreamChunk, StreamHandle, StreamRequest, TokenUsage,
    ToolCall,
};
use super::kept_reasoning;
use super::key_source::{self, Route};
use super::media::{default_filename, prepare_media, ContentPart, MediaKind, MediaProvider};
use super::telemetry;

const PROVIDER: &str = "openai";
const DEFAULT_BASE_URL: &str = "https://api.openai.com/v1";
const DEFAULT_RESPONSES_PATH: &str = "responses";
/// OpenAI's Decisions API, under the same base URL as Responses, so a proxy
/// or the credential broker set as the base URL serves it too.
const DECISIONS_PATH: &str = "decisions";
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(600); // 10 minutes to match official OpenAI SDK
const DEFAULT_MODEL_PREFIX: &str = "openai";

/// Configuration for OpenAI Responses API.
/// This is the default and recommended provider for OpenAI's official API.
/// For third-party OpenAI-compatible APIs, use `OpenAiChatProvider`.
#[derive(Clone)]
pub struct OpenAiConfig {
    pub api_key: String,
    pub base_url: String,
    pub responses_path: String,
    pub organization: Option<String>,
    pub project: Option<String>,
    pub timeout: Duration,
    pub extra_headers: Vec<(String, String)>,
    pub model_prefix: Option<String>,
    pub retry_config: http::RetryConfig,
}

crate::redact::redacted_debug!(OpenAiConfig { base_url, responses_path, organization, project, timeout, model_prefix, retry_config } secret { api_key, extra_headers });

impl OpenAiConfig {
    pub fn new(api_key: impl Into<String>) -> Self {
        Self {
            api_key: api_key.into(),
            base_url: DEFAULT_BASE_URL.to_string(),
            responses_path: DEFAULT_RESPONSES_PATH.to_string(),
            organization: None,
            project: None,
            timeout: DEFAULT_TIMEOUT,
            extra_headers: Vec::new(),
            model_prefix: Some(DEFAULT_MODEL_PREFIX.to_string()),
            retry_config: http::RetryConfig::from_env(),
        }
    }

    pub fn with_base_url(mut self, base_url: impl Into<String>) -> Self {
        self.base_url = base_url.into();
        self
    }

    pub fn with_responses_path(mut self, path: impl Into<String>) -> Self {
        self.responses_path = path.into();
        self
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn with_organization(mut self, organization: impl Into<String>) -> Self {
        self.organization = Some(organization.into());
        self
    }

    pub fn with_project(mut self, project: impl Into<String>) -> Self {
        self.project = Some(project.into());
        self
    }

    pub fn with_header(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.extra_headers.push((key.into(), value.into()));
        self
    }

    pub fn with_model_prefix(mut self, prefix: Option<impl Into<String>>) -> Self {
        self.model_prefix = prefix.map(Into::into);
        self
    }

    pub fn from_env() -> SdkResult<Self> {
        let key = key_source::from_env("openai", &["OPENAI_API_KEY"], Route::OpenAiStyle)?;
        let mut config = OpenAiConfig::new(key.api_key());

        if let Ok(base_url) = env::var("OPENAI_BASE_URL") {
            if !base_url.trim().is_empty() {
                config.base_url = base_url;
            }
        }
        key.apply_base_url(&mut config.base_url);

        if let Ok(organization) = env::var("OPENAI_ORGANIZATION") {
            if !organization.trim().is_empty() {
                config.organization = Some(organization);
            }
        }

        if let Ok(project) = env::var("OPENAI_PROJECT") {
            if !project.trim().is_empty() {
                config.project = Some(project);
            }
        }

        if let Ok(timeout) = env::var("OPENAI_REQUEST_TIMEOUT_SECS") {
            if let Ok(secs) = timeout.parse::<u64>() {
                config.timeout = Duration::from_secs(secs);
            }
        }

        Ok(config)
    }
}

/// Provider implementation for OpenAI Responses API.
/// This is the default and recommended provider for OpenAI's official API.
/// Uses the `/v1/responses` endpoint with support for built-in tools,
/// reasoning controls, and event-driven streaming.
#[derive(Clone)]
pub struct OpenAiProvider {
    http: Client,
    config: OpenAiConfig,
}

impl OpenAiProvider {
    pub fn new(config: OpenAiConfig) -> SdkResult<Self> {
        let http = http::build_http_client(config.timeout)?;

        Ok(Self { http, config })
    }

    pub fn from_env() -> SdkResult<Self> {
        let config = OpenAiConfig::from_env()?;
        Self::new(config)
    }

    fn request(&self, api_key: &str) -> reqwest::RequestBuilder {
        self.post(api_key, &self.config.responses_path)
    }

    fn post(&self, api_key: &str, path: &str) -> reqwest::RequestBuilder {
        let base = self.config.base_url.trim_end_matches('/');
        let path = path.trim_start_matches('/');
        let url = format!("{base}/{path}");

        let mut builder = self
            .http
            .post(url)
            .header("Authorization", format!("Bearer {api_key}"))
            .header("Content-Type", "application/json");

        if let Some(org) = &self.config.organization {
            builder = builder.header("OpenAI-Organization", org);
        }

        if let Some(project) = &self.config.project {
            builder = builder.header("OpenAI-Project", project);
        }

        for (key, value) in &self.config.extra_headers {
            builder = builder.header(key, value);
        }

        builder
    }

    fn normalize_model(&self, model: &str) -> SdkResult<String> {
        let trimmed = model.trim();
        if trimmed.is_empty() {
            return Err(SdkError::Configuration {
                message: "model id must not be empty for OpenAI Responses requests".to_string(),
                field: Some("model".to_string()),
            });
        }

        match &self.config.model_prefix {
            Some(prefix) => {
                if let Some((provider, rest)) = trimmed.split_once('/') {
                    let rest = rest.trim();
                    if provider != prefix {
                        return Err(SdkError::Configuration {
                            message: format!("expected model prefix `{prefix}/`, got `{provider}`"),
                            field: Some("model".to_string()),
                        });
                    }
                    if rest.is_empty() {
                        return Err(SdkError::Configuration {
                            message: format!("model id must follow `{prefix}/` prefix"),
                            field: Some("model".to_string()),
                        });
                    }
                    Ok(rest.to_string())
                } else {
                    Err(SdkError::Configuration {
                        message: format!("model should be prefixed with `{prefix}/`"),
                        field: Some("model".to_string()),
                    })
                }
            }
            None => Ok(trimmed.to_string()),
        }
    }

    /// Sends the request, and sends it once more without the reasoning of
    /// earlier steps if OpenAI refuses that, as when an endpoint in front of
    /// it doesn't take reasoning items.
    async fn send(
        &self,
        request: &GenerateRequest,
        model: String,
        stream: bool,
    ) -> SdkResult<reqwest::Response> {
        let mut payload = ResponsesApiRequest::from_request(request, model.clone());
        payload.stream = stream.then_some(true);
        let api_key = key_source::resolve(&self.config.api_key).await?;
        let timeout = request.config.timeout;
        let refused = match self.send_payload(&payload, timeout, &api_key).await {
            Err(err) if kept_reasoning::is_refusal(&err, REASONING_REFUSED) => err,
            sent => return sent,
        };
        let without = kept_reasoning::without(PROVIDER, request);
        if without.is_none() && !kept_reasoning::is_refusal(&refused, INCLUDE_REFUSED) {
            return Err(refused);
        }
        kept_reasoning::warn_refused(PROVIDER, &refused);
        let mut payload =
            ResponsesApiRequest::from_request(without.as_ref().unwrap_or(request), model);
        payload.stream = stream.then_some(true);
        payload.include = None;
        self.send_payload(&payload, timeout, &api_key).await
    }

    async fn send_payload(
        &self,
        payload: &ResponsesApiRequest,
        timeout: Option<Duration>,
        api_key: &str,
    ) -> SdkResult<reqwest::Response> {
        http::send_with_retry(
            || {
                let mut builder = self.request(api_key);
                if payload.stream == Some(true) {
                    builder = builder.header("Accept", "text/event-stream");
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

    /// Asks the request's questions through OpenAI's Decisions API.
    /// Experimental.
    pub async fn decide(&self, request: DecisionRequest) -> SdkResult<DecisionResponse> {
        decide_via_model(self, request).await
    }
}

// ============================================================================
// Responses API Request Types
// ============================================================================

/// Input for the Responses API - can be simple text or structured items
#[derive(Clone, Debug, Serialize)]
#[serde(untagged)]
pub enum InputType {
    /// Simple string input
    Simple(String),
    /// Structured item array (messages, function calls, function outputs)
    Items(Vec<InputItem>),
}

/// Input item types for Responses API
/// Supports messages, function calls, and function call outputs
#[derive(Clone, Debug, Serialize)]
#[serde(tag = "type")]
pub enum InputItem {
    /// Regular message item
    #[serde(rename = "message")]
    Message(ApiMessage),
    /// Function call (from assistant's tool calls)
    #[serde(rename = "function_call")]
    FunctionCall {
        /// OpenAI's own id for the item, sent back with the reasoning that
        /// led to the call.
        #[serde(skip_serializing_if = "Option::is_none")]
        id: Option<String>,
        call_id: String,
        name: String,
        arguments: String,
    },
    /// Function call output (tool result)
    #[serde(rename = "function_call_output")]
    FunctionCallOutput { call_id: String, output: String },
    /// A reasoning or message item, exactly as OpenAI sent it.
    #[serde(untagged)]
    AsSent(Value),
}

/// Asks for reasoning in a form that can be sent back whether or not OpenAI
/// stored the response.
const ENCRYPTED_REASONING: &str = "reasoning.encrypted_content";

/// What a refusal of reasoning items mentions: the reasoning, or an item by id.
const REASONING_REFUSED: &[&str] = &["reasoning", "encrypted", "'rs_", "'include'"];
/// What a refusal to return encrypted reasoning mentions.
const INCLUDE_REFUSED: &[&str] = &["encrypted", "'include'"];

/// Keeps a reply's reasoning with its tool calls, along with where the text
/// and the calls sit around it. The calls are named by id, so their arguments
/// aren't stored twice. `output` is read as JSON because the items go back
/// exactly as they came.
///
/// A reply that used a tool OpenAI hosts keeps none, because the loop doesn't
/// send that tool's items back.
fn keep_reasoning(output: &[Value], text: &str, tool_calls: &mut [ToolCall]) {
    if !output.iter().any(|item| item["type"] == "reasoning") {
        return;
    }
    let mut layout = Vec::with_capacity(output.len());
    for item in output {
        layout.push(match item["type"].as_str() {
            Some("reasoning" | "message") => item.clone(),
            Some("function_call") => serde_json::json!({
                "type": "function_call",
                "id": item["id"],
                "call_id": item["call_id"],
            }),
            _ => return,
        });
    }
    kept_reasoning::keep(PROVIDER, layout, text, tool_calls);
}

/// A reply's items with its reasoning back in place, or `None` when it kept
/// none or was edited since.
fn items_with_reasoning(text: &str, tool_calls: &[ToolCall]) -> Option<Vec<InputItem>> {
    let mut items = Vec::new();
    let mut texts = Vec::new();
    let mut calls = tool_calls.iter();
    for item in kept_reasoning::kept(PROVIDER, tool_calls)? {
        if item["type"] == "function_call" {
            let call = calls.next()?;
            if item["call_id"].as_str()? != call.id {
                return None;
            }
            items.push(InputItem::FunctionCall {
                id: item["id"].as_str().map(str::to_string),
                call_id: call.id.clone(),
                name: call.name.clone(),
                arguments: call.arguments.clone(),
            });
            continue;
        }
        if item["type"] == "message" {
            for part in item["content"].as_array()? {
                texts.extend(part["text"].as_str());
            }
        }
        items.push(InputItem::AsSent(item.clone()));
    }
    // A complete response joins its texts with a newline, a stream doesn't.
    let unchanged = texts.join("\n") == text || texts.concat() == text;
    (unchanged && calls.next().is_none()).then_some(items)
}

/// Message format for Responses API
#[derive(Clone, Debug, Serialize)]
pub struct ApiMessage {
    pub role: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content: Option<ApiMessageContent>,
}

/// A message's content: plain text, or input parts when it holds files.
#[derive(Clone, Debug, Serialize)]
#[serde(untagged)]
pub enum ApiMessageContent {
    Text(String),
    Parts(Vec<Value>),
}

impl From<String> for ApiMessageContent {
    fn from(text: String) -> Self {
        Self::Text(text)
    }
}

/// Maps parts to Responses API input parts. `validate_media` has already
/// refused anything this can't send.
fn input_parts(parts: &[ContentPart]) -> Vec<Value> {
    parts
        .iter()
        .map(|part| match part {
            ContentPart::Text(text) => serde_json::json!({"type": "input_text", "text": text}),
            ContentPart::File(file) => match file.kind() {
                MediaKind::Image => serde_json::json!({
                    "type": "input_image",
                    "image_url": file.url_or_data_url(),
                }),
                // PDFs and any other document go as files; the API decides
                // which types it reads.
                _ => serde_json::json!({
                    "type": "input_file",
                    "filename": default_filename(file),
                    "file_data": file.url_or_data_url(),
                }),
            },
        })
        .collect()
}

/// Convert SDK Message to InputItem(s)
/// A single message may produce multiple items (e.g., assistant + function calls)
fn message_to_input_items(msg: &super::interface::Message, with_reasoning: bool) -> Vec<InputItem> {
    let mut items = Vec::new();

    // Check if this is a tool result message
    if let Some(tool_call_id) = &msg.tool_call_id {
        items.push(InputItem::FunctionCallOutput {
            call_id: tool_call_id.clone(),
            output: msg.content.clone(),
        });
        return items;
    }

    // Check if this is an assistant message with tool calls
    if let Some(tool_calls) = &msg.tool_calls {
        if with_reasoning {
            if let Some(items) = items_with_reasoning(&msg.content, tool_calls) {
                return items;
            }
        }

        // Add assistant message with content (if any)
        if !msg.content.is_empty() {
            items.push(InputItem::Message(ApiMessage {
                role: "assistant".to_string(),
                content: Some(msg.content.clone().into()),
            }));
        }

        // Add function_call items for each tool call
        for tc in tool_calls {
            items.push(InputItem::FunctionCall {
                id: None,
                call_id: tc.id.clone(),
                name: tc.name.clone(),
                arguments: tc.arguments.clone(),
            });
        }
        return items;
    }

    // Regular message
    let role = match msg.role {
        super::interface::MessageRole::User => "user".to_string(),
        super::interface::MessageRole::Assistant => "assistant".to_string(),
        super::interface::MessageRole::System => "system".to_string(),
    };

    let content = if msg.parts.is_empty() {
        ApiMessageContent::Text(msg.content.clone())
    } else {
        ApiMessageContent::Parts(input_parts(&msg.parts))
    };
    items.push(InputItem::Message(ApiMessage {
        role,
        content: Some(content),
    }));

    items
}

/// Reasoning configuration for o-series models
#[derive(Clone, Debug, Serialize)]
pub struct ReasoningConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>, // "minimal", "medium", "high"
    #[serde(skip_serializing_if = "Option::is_none")]
    pub summary: Option<bool>,
}

/// API tool definition for Responses API (user-defined tools, not built-in)
/// Note: Responses API uses a flat structure, unlike Chat Completions API which nests under "function"
#[derive(Clone, Debug, Serialize)]
pub struct ApiTool {
    #[serde(rename = "type")]
    pub tool_type: String, // "function"
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub parameters: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub strict: Option<bool>,
}

/// Built-in tool for Responses API
#[derive(Clone, Debug, Serialize)]
pub struct ApiBuiltInTool {
    #[serde(rename = "type")]
    pub tool_type: String, // "web_search_preview", "code_interpreter", "file_search"
}

/// Complete Responses API request payload
#[derive(Clone, Debug, Serialize)]
pub struct ResponsesApiRequest {
    pub model: String,
    pub input: InputType,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub previous_response_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub store: Option<bool>, // Default: false (stateless)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stream: Option<bool>, // Enable streaming responses
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prompt_cache_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prompt_cache_retention: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub top_p: Option<f32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_output_tokens: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tools: Option<Vec<Value>>, // Mix of ApiTool and ApiBuiltInTool
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_choice: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub modalities: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning: Option<ReasoningConfig>,
    /// Structured output format for Responses API (replaces response_format)
    /// Uses text.format instead of response_format for the Responses API
    #[serde(skip_serializing_if = "Option::is_none")]
    pub text: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub include: Option<Vec<&'static str>>,
}

impl ResponsesApiRequest {
    pub fn from_request(req: &GenerateRequest, model: String) -> Self {
        // Build input
        let input = if req.messages.is_empty() {
            // Simple string input from system prompt
            InputType::Simple(req.system_prompt.clone().unwrap_or_default())
        } else {
            // Convert messages to input items (handles tool results)
            let items: Vec<InputItem> = req
                .messages
                .iter()
                // With a previous response OpenAI already has its reasoning,
                // and refuses to be sent the same item twice.
                .flat_map(|msg| message_to_input_items(msg, req.previous_response_id.is_none()))
                .collect();
            InputType::Items(items)
        };

        // System prompt becomes instructions (separate from messages)
        let instructions = req.system_prompt.clone();

        // Build tools array (mix of user-defined and built-in)
        let mut tools_array: Vec<Value> = Vec::new();

        // Add user-defined function tools (flat structure for Responses API)
        for tool in &req.tools {
            let api_tool = ApiTool {
                tool_type: "function".to_string(),
                name: tool.name.clone(),
                description: tool.description.clone(),
                parameters: super::strict_schema::tool_parameters(tool)
                    .unwrap_or(serde_json::json!({})),
                strict: tool.strict,
            };
            tools_array.push(serde_json::to_value(api_tool).unwrap());
        }

        // Add built-in tools
        for built_in_tool in &req.config.built_in_tools {
            let tool_type = match built_in_tool {
                BuiltInTool::WebSearch => "web_search_preview",
                BuiltInTool::CodeInterpreter => "code_interpreter",
                BuiltInTool::FileSearch => "file_search",
                // OpenAI's web_search_preview already returns fetched content;
                // there's no separate web_fetch built-in to wire.
                BuiltInTool::WebFetch => continue,
            };
            let api_built_in_tool = ApiBuiltInTool {
                tool_type: tool_type.to_string(),
            };
            tools_array.push(serde_json::to_value(api_built_in_tool).unwrap());
        }

        let tools = if tools_array.is_empty() {
            None
        } else {
            Some(tools_array)
        };

        // Convert tool_choice - Responses API uses flat format, not nested function object
        let tool_choice = req.tool_choice.as_ref().map(|choice| {
            use super::interface::ToolChoice;
            match choice {
                ToolChoice::Auto => serde_json::json!("auto"),
                ToolChoice::None => serde_json::json!("none"),
                ToolChoice::Required => serde_json::json!("required"),
                // Responses API format: {"type": "function", "name": "fn_name"}
                // NOT the Chat Completions format: {"type": "function", "function": {"name": "fn_name"}}
                ToolChoice::Tool { name } => serde_json::json!({
                    "type": "function",
                    "name": name
                }),
            }
        });

        // Convert modalities
        let modalities = req.config.modalities.as_ref().map(|mods| {
            mods.iter()
                .map(|m| match m {
                    Modality::Text => "text",
                    Modality::Audio => "audio",
                    Modality::Image => "image",
                })
                .map(String::from)
                .collect()
        });

        // Convert reasoning effort
        let reasoning = req.config.reasoning_effort.as_ref().map(|effort| {
            let effort_str = match effort {
                ReasoningEffort::None => "none",
                ReasoningEffort::Minimal => "minimal",
                ReasoningEffort::Low => "low",
                ReasoningEffort::Medium => "medium",
                ReasoningEffort::High => "high",
            };
            ReasoningConfig {
                effort: Some(effort_str.to_string()),
                summary: None,
            }
        });

        // Convert response format - Responses API uses text.format instead of response_format
        let text = match &req.config.response_format {
            super::interface::ResponseFormat::Text => None,
            super::interface::ResponseFormat::Json => Some(serde_json::json!({
                "format": {"type": "json_object"}
            })),
            super::interface::ResponseFormat::JsonSchema(schema) => Some(serde_json::json!({
                "format": {
                    "type": "json_schema",
                    "name": schema.name,
                    "schema": super::strict_schema::request_schema(schema),
                    "strict": schema.strict
                }
            })),
        };

        // Reasoning models don't support temperature/top_p; warn instead of
        // silently dropping the configured values.
        let is_reasoning_model = super::openai_common::is_reasoning_model(&model);
        if is_reasoning_model {
            super::openai_common::warn_dropped_sampling_params(&model, &req.config);
        }

        // Store responses when tools are provided (for agentic continuation)
        // or when explicitly continuing a conversation with previous_response_id.
        // This is required because previous_response_id only works if the original
        // response was stored.
        let include =
            (is_reasoning_model && !req.tools.is_empty()).then(|| vec![ENCRYPTED_REASONING]);
        let should_store = !req.tools.is_empty() || req.previous_response_id.is_some();

        Self {
            model,
            input,
            instructions,
            previous_response_id: req.previous_response_id.clone(),
            store: Some(should_store),
            stream: None, // Set to Some(true) for streaming
            prompt_cache_key: req
                .config
                .prompt_cache
                .as_ref()
                .and_then(|cache| cache.key.clone()),
            prompt_cache_retention: req
                .config
                .prompt_cache
                .as_ref()
                .and_then(|cache| cache.retention.clone()),
            temperature: if is_reasoning_model {
                None
            } else {
                req.config.temperature
            },
            top_p: if is_reasoning_model {
                None
            } else {
                req.config.top_p
            },
            max_output_tokens: req.config.max_output_tokens,
            tools,
            tool_choice,
            modalities,
            reasoning,
            text,
            include,
        }
    }
}

// ============================================================================
// Responses API Response Types
// ============================================================================

/// Content item within a message
#[derive(Clone, Debug, Deserialize)]
pub struct ContentItem {
    #[serde(rename = "type")]
    pub content_type: String, // "output_text", "text", "image", etc.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
}

/// Output item from the Responses API
#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "type")]
pub enum OutputItem {
    #[serde(rename = "message")]
    Message { content: Vec<ContentItem> },
    #[serde(rename = "function_call")]
    FunctionCall {
        arguments: String,
        call_id: String,
        name: String,
    },
    #[serde(rename = "tool_call")]
    ToolCall {
        #[serde(rename = "tool_name")]
        tool_name: String,
        arguments: Value,
    },
    #[serde(rename = "reasoning")]
    Reasoning {},
    #[serde(rename = "web_search_call")]
    WebSearchCall {
        id: String,
        #[serde(default)]
        status: String,
        #[serde(flatten)]
        provider_fields: Map<String, Value>,
    },
    #[serde(rename = "code_interpreter_call")]
    CodeInterpreterCall {
        id: String,
        #[serde(rename = "status", default)]
        _status: String,
        #[serde(flatten)]
        provider_fields: Map<String, Value>,
    },
    #[serde(rename = "file_search_call")]
    FileSearchCall {
        id: String,
        #[serde(rename = "status", default)]
        _status: String,
        #[serde(flatten)]
        provider_fields: Map<String, Value>,
    },
    /// Future built-in tool action items (image_generation_call, mcp_call, ...).
    /// OpenAI emits these to describe tool actions it took; tolerate unknown
    /// variants rather than failing the whole response.
    #[serde(other)]
    Unknown,
}

/// Usage statistics from the API
#[derive(Clone, Debug, Deserialize)]
pub struct ApiUsage {
    #[serde(rename = "input_tokens")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prompt_tokens: Option<u32>,
    #[serde(rename = "output_tokens")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub completion_tokens: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_tokens: Option<u32>,
    /// Breakdown of input tokens, including the cached (cache-hit) portion.
    #[serde(default)]
    pub input_tokens_details: Option<InputTokensDetails>,
}

/// Cached-token breakdown for the Responses API usage object.
#[derive(Clone, Debug, Default, Deserialize)]
pub struct InputTokensDetails {
    #[serde(default)]
    pub cached_tokens: Option<u32>,
}

/// Complete Responses API response
#[derive(Clone, Debug, Deserialize)]
pub struct ResponsesApiResponse {
    pub id: String,
    pub created_at: i64,
    pub model: String,
    pub status: String,
    #[serde(default)]
    pub output: Vec<OutputItem>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usage: Option<ApiUsage>,
    #[serde(default)]
    pub error: Option<Value>,
    #[serde(default)]
    pub incomplete_details: Option<Value>,
}

impl ResponsesApiResponse {
    fn status_error(&self) -> Option<SdkError> {
        if self.status == "completed" {
            return None;
        }

        let message = match self.status.as_str() {
            "failed" => self
                .error
                .as_ref()
                .and_then(extract_openai_error_message)
                .unwrap_or_else(|| "OpenAI Responses API response failed".to_string()),
            "incomplete" => {
                let details = self
                    .incomplete_details
                    .as_ref()
                    .and_then(extract_openai_error_message)
                    .unwrap_or_else(|| "unknown reason".to_string());
                format!("OpenAI Responses API response incomplete: {details}")
            }
            other => format!("OpenAI Responses API returned non-completed status `{other}`"),
        };

        Some(SdkError::LmApiError {
            status: 400,
            provider: "openai".to_string(),
            message,
            request_id: None,
        })
    }

    /// Convert to GenerateResponse (unified interface)
    ///
    /// When `response_format` requests JSON, the aggregated text is parsed into
    /// `object`. A parse failure is logged and leaves `object` as `None` so the
    /// caller still receives the raw `text`.
    pub fn into_generate_response(
        self,
        response_format: &ResponseFormat,
    ) -> SdkResult<GenerateResponse> {
        if let Some(err) = self.status_error() {
            return Err(err);
        }

        // Extract text content from output items
        let mut text_parts = Vec::new();
        let tool_calls = tool_calls_from_output(&self.output);

        for item in &self.output {
            match item {
                OutputItem::Message { content, .. } => {
                    for content_item in content {
                        // Check for both "output_text" (Responses API) and "text" (legacy)
                        if content_item.content_type == "output_text"
                            || content_item.content_type == "text"
                        {
                            if let Some(text) = &content_item.text {
                                text_parts.push(text.clone());
                            }
                        }
                    }
                }
                OutputItem::FunctionCall { .. } | OutputItem::ToolCall { .. } => {}
                OutputItem::Reasoning { .. } => {
                    // Reasoning items from GPT-5 models are tracked separately in usage stats
                    // We don't include them in the text output
                }
                OutputItem::WebSearchCall { .. }
                | OutputItem::CodeInterpreterCall { .. }
                | OutputItem::FileSearchCall { .. } => {
                    // Built-in tool action items are surfaced through tool_calls.
                }
                OutputItem::Unknown => {
                    // Unknown output items carry no content we can surface.
                }
            }
        }

        let text = text_parts.join("\n");
        let object = parse_structured_object(&text, response_format);

        // Convert usage
        let usage = responses_usage(self.usage, web_search_requests(&self.output));

        Ok(GenerateResponse {
            id: self.id,
            model: self.model,
            created: Some(self.created_at as u64),
            text,
            usage,
            finish_reason: Some(self.status),
            tool_calls: if tool_calls.is_empty() {
                None
            } else {
                Some(tool_calls)
            },
            object,
            citations: Vec::new(),
            raw: None,
            metadata: None,
        })
    }
}

/// Parse non-streaming response text into a structured object when JSON output
/// was requested. Invalid JSON is logged and yields `None` rather than an error.
fn parse_structured_object(text: &str, response_format: &ResponseFormat) -> Option<Value> {
    match response_format {
        ResponseFormat::Text => None,
        ResponseFormat::Json | ResponseFormat::JsonSchema(_) => {
            let trimmed = text.trim();
            if trimmed.is_empty() {
                return None;
            }
            match serde_json::from_str(trimmed) {
                Ok(value) => Some(value),
                Err(err) => {
                    tracing::warn!(
                        "OpenAI structured output was not valid JSON; leaving object unset: {}",
                        err
                    );
                    None
                }
            }
        }
    }
}

fn tool_calls_from_output(output: &[OutputItem]) -> Vec<ToolCall> {
    let mut tool_calls = Vec::new();

    for item in output {
        match item {
            OutputItem::FunctionCall {
                call_id,
                name,
                arguments,
                ..
            } => {
                tool_calls.push(ToolCall {
                    id: call_id.clone(),
                    name: name.clone(),
                    arguments: arguments.clone(),
                    provider_data: None,
                });
            }
            OutputItem::ToolCall {
                tool_name,
                arguments,
            } => {
                tool_calls.push(ToolCall {
                    id: format!("call_{}", tool_name),
                    name: tool_name.clone(),
                    arguments: arguments.to_string(),
                    provider_data: None,
                });
            }
            OutputItem::WebSearchCall {
                id,
                provider_fields,
                ..
            } => {
                tool_calls.push(ToolCall {
                    id: id.clone(),
                    name: "web_search_preview".to_string(),
                    arguments: built_in_tool_arguments(provider_fields),
                    provider_data: None,
                });
            }
            OutputItem::CodeInterpreterCall {
                id,
                provider_fields,
                ..
            } => {
                tool_calls.push(ToolCall {
                    id: id.clone(),
                    name: "code_interpreter".to_string(),
                    arguments: built_in_tool_arguments(provider_fields),
                    provider_data: None,
                });
            }
            OutputItem::FileSearchCall {
                id,
                provider_fields,
                ..
            } => {
                tool_calls.push(ToolCall {
                    id: id.clone(),
                    name: "file_search".to_string(),
                    arguments: built_in_tool_arguments(provider_fields),
                    provider_data: None,
                });
            }
            _ => {}
        }
    }

    tool_calls
}

fn built_in_tool_arguments(provider_fields: &Map<String, Value>) -> String {
    if provider_fields.is_empty() {
        "{}".to_string()
    } else {
        Value::Object(provider_fields.clone()).to_string()
    }
}

fn extract_openai_error_message(value: &Value) -> Option<String> {
    if let Some(message) = value.get("message").and_then(Value::as_str) {
        return Some(message.to_string());
    }

    if let Some(error) = value.get("error") {
        if let Some(message) = extract_openai_error_message(error) {
            return Some(message);
        }
    }

    if let Some(reason) = value.get("reason").and_then(Value::as_str) {
        return Some(reason.to_string());
    }

    if let Some(code) = value.get("code").and_then(Value::as_str) {
        return Some(code.to_string());
    }

    None
}

fn web_search_requests(output: &[OutputItem]) -> u32 {
    output
        .iter()
        .filter_map(|item| match item {
            OutputItem::WebSearchCall {
                id,
                status,
                provider_fields,
            } => {
                let is_search = match provider_fields.get("action") {
                    None | Some(Value::Null) => status == "completed",
                    Some(action) => action.get("type").and_then(Value::as_str) == Some("search"),
                };
                is_search.then_some(id)
            }
            _ => None,
        })
        .collect::<std::collections::HashSet<_>>()
        .len() as u32
}

fn responses_usage(usage: Option<ApiUsage>, web_search_requests: u32) -> Option<TokenUsage> {
    match usage {
        Some(u) => Some(TokenUsage {
            prompt_tokens: u.prompt_tokens,
            completion_tokens: u.completion_tokens,
            total_tokens: u.total_tokens,
            cached_tokens: u.input_tokens_details.and_then(|d| d.cached_tokens),
            cache_creation_tokens: None,
            web_search_requests,
        }),
        None if web_search_requests > 0 => Some(TokenUsage {
            web_search_requests,
            ..Default::default()
        }),
        None => None,
    }
}

fn openai_streaming_error(data: &str) -> SdkError {
    let message = serde_json::from_str::<Value>(data)
        .ok()
        .and_then(|value| extract_openai_error_message(&value))
        .unwrap_or_else(|| data.to_string());

    SdkError::LmApiError {
        status: 400,
        provider: "openai".to_string(),
        message,
        request_id: None,
    }
}

// ============================================================================
// Responses API Streaming Types
// ============================================================================

/// SSE decoder for Responses API streaming format.
/// Handles the `event:` and `data:` line format used by the Responses API.
#[derive(Default)]
struct ResponsesSseDecoder {
    buffer: String,
    incomplete_utf8: Vec<u8>,
}

impl ResponsesSseDecoder {
    /// Ingest raw bytes and return parsed SSE events.
    /// Each event is a tuple of (event_type, data_json).
    fn ingest(&mut self, chunk: &[u8]) -> SdkResult<Vec<(String, String)>> {
        super::sse::append_utf8(&mut self.buffer, &mut self.incomplete_utf8, chunk)?;

        let mut events = Vec::new();

        // Process complete events (separated by double newlines)
        while let Some(idx) = self.find_event_delimiter() {
            let (event_block, remaining) = self.buffer.split_at(idx);
            let delimiter_len = if remaining.starts_with("\r\n\r\n") {
                4
            } else {
                2
            };
            let event_block = event_block.to_string();
            self.buffer = remaining[delimiter_len..].to_string();

            // Parse event_type and data from the block
            let mut event_type = String::new();
            let mut data_parts = Vec::new();

            for line in event_block.lines() {
                if let Some(rest) = line.strip_prefix("event:") {
                    event_type = rest.trim().to_string();
                } else if let Some(rest) = line.strip_prefix("data:") {
                    data_parts.push(rest.trim_start().to_string());
                }
            }

            if !event_type.is_empty() || !data_parts.is_empty() {
                let data = data_parts.join("\n");
                events.push((event_type, data));
            }
        }

        Ok(events)
    }
    fn find_event_delimiter(&self) -> Option<usize> {
        self.buffer
            .find("\n\n")
            .or_else(|| self.buffer.find("\r\n\r\n"))
    }
}

/// Streaming delta event for text output
#[derive(Debug, Deserialize)]
struct OutputTextDelta {
    delta: String,
    #[allow(dead_code)]
    item_id: Option<String>,
    #[allow(dead_code)]
    output_index: Option<u32>,
    #[allow(dead_code)]
    content_index: Option<u32>,
}

/// Streaming delta event for reasoning/thinking output
#[derive(Debug, Deserialize)]
struct ReasoningTextDelta {
    delta: String,
    #[allow(dead_code)]
    item_id: Option<String>,
}

/// Response completed event with full response data
#[derive(Debug, Deserialize)]
struct ResponseCompletedEvent {
    response: ResponsesApiResponse,
}

/// A response's output items as OpenAI sent them.
#[derive(Deserialize)]
struct RawOutput {
    #[serde(default)]
    output: Vec<Value>,
}

#[derive(Deserialize)]
struct RawCompletedEvent {
    response: RawOutput,
}

/// Partial response state during streaming
#[derive(Default)]
struct StreamingState {
    text_started: bool,
    thinking_started: bool,
    text_aggregate: String,
    thinking_aggregate: String,
    response_id: Option<String>,
    model: Option<String>,
    created_at: Option<i64>,
    usage: Option<ApiUsage>,
    web_search_requests: u32,
    tool_calls: Vec<ToolCall>,
}

impl StreamingState {
    fn into_generate_response(
        self,
        response_format: ResponseFormat,
    ) -> SdkResult<GenerateResponse> {
        let text = self.text_aggregate;

        let object = match response_format {
            ResponseFormat::Text => None,
            ResponseFormat::Json | ResponseFormat::JsonSchema(_) => {
                if text.trim().is_empty() {
                    None
                } else {
                    Some(serde_json::from_str(text.trim()).map_err(|err| {
                        SdkError::Other(anyhow!("failed to parse JSON response: {err}"))
                    })?)
                }
            }
        };

        Ok(GenerateResponse {
            id: self.response_id.unwrap_or_default(),
            model: self.model.unwrap_or_default(),
            created: self.created_at.map(|t| t as u64),
            text,
            usage: responses_usage(self.usage, self.web_search_requests),
            finish_reason: Some("completed".to_string()),
            tool_calls: if self.tool_calls.is_empty() {
                None
            } else {
                Some(self.tool_calls)
            },
            object,
            citations: Vec::new(),
            raw: None,
            metadata: None,
        })
    }
}

/// Build a streaming response from the Responses API SSE format.
fn build_responses_stream(
    response: reqwest::Response,
    response_format: ResponseFormat,
    _timeout_secs: u64,
) -> SdkResult<Pin<Box<dyn Stream<Item = SdkResult<StreamChunk>> + Send>>> {
    let bytes_stream = response.bytes_stream();

    let stream = try_stream! {
            futures::pin_mut!(bytes_stream);
            let mut decoder = ResponsesSseDecoder::default();
            let mut state = StreamingState::default();

            while let Some(chunk) = bytes_stream.next().await {
                let chunk = chunk.map_err(|err| http::classify_reqwest_error(err, "openai"))?;

                for (event_type, data) in decoder.ingest(chunk.as_ref())? {
                    if data.is_empty() {
                        continue;
                    }

                    match event_type.as_str() {
                        // Response lifecycle events
                        "response.created" => {
                            // Extract response metadata
                            if let Ok(resp) = serde_json::from_str::<ResponsesApiResponse>(&data) {
                                state.response_id = Some(resp.id);
                                state.model = Some(resp.model);
                                state.created_at = Some(resp.created_at);
                            }
                        }

                        // Text output delta
                        "response.output_text.delta" => {
                            if let Ok(delta) = serde_json::from_str::<OutputTextDelta>(&data) {
                                if !delta.delta.is_empty() {
                                    // Emit ContentBlockStart on first text content
                                    if !state.text_started {
                                        yield StreamChunk::ContentBlockStart {
                                            index: 0,
                                            block_type: ContentBlockType::Text,
                                        };
                                        state.text_started = true;
                                    }
                                    state.text_aggregate.push_str(&delta.delta);
                                    yield StreamChunk::Delta {
                                        content: delta.delta,
                                        index: 0,
                                        block_type: ContentBlockType::Text,
                                    };
                                }
                            }
                        }

                        // Text output done - mark as closed but don't emit stop yet
                        // (we emit all stops together in response.completed)
                        "response.output_text.done" => {
                            // Text block is done, but we wait for response.completed to emit stop
                        }

                        // Reasoning/thinking delta (for o1, o3, gpt-5 models)
                        "response.reasoning_summary_text.delta" | "response.reasoning_text.delta" => {
                            if let Ok(delta) = serde_json::from_str::<ReasoningTextDelta>(&data) {
                                if !delta.delta.is_empty() {
                                    // Emit ContentBlockStart on first thinking content
                                    if !state.thinking_started {
                                        yield StreamChunk::ContentBlockStart {
                                            index: 1,
                                            block_type: ContentBlockType::Thinking,
                                        };
                                        state.thinking_started = true;
                                    }
                                    state.thinking_aggregate.push_str(&delta.delta);
                                    yield StreamChunk::Delta {
                                        content: delta.delta,
                                        index: 1,
                                        block_type: ContentBlockType::Thinking,
                                    };
                                }
                            }
                        }

                        // Reasoning done - mark as closed but don't emit stop yet
                        "response.reasoning_summary_text.done" | "response.reasoning_text.done" => {
                            // Thinking block is done, but we wait for response.completed to emit stop
                        }

                        // Response completed - final event
                        "response.completed" => {
                            if let Ok(completed) = serde_json::from_str::<ResponseCompletedEvent>(&data) {
                                let mut tool_calls = tool_calls_from_output(&completed.response.output);
                                if let Ok(raw) = serde_json::from_str::<RawCompletedEvent>(&data) {
                                    keep_reasoning(
    &raw.response.output,
    &state.text_aggregate,
    &mut tool_calls,
    );
                                }
                                state.web_search_requests = web_search_requests(&completed.response.output);
                                state.usage = completed.response.usage;
                                state.response_id = Some(completed.response.id);
                                state.model = Some(completed.response.model);
                                state.tool_calls = tool_calls;
                            }

                            // Close any open content blocks
                            if state.text_started {
                                yield StreamChunk::ContentBlockStop { index: 0 };
                            }
                            if state.thinking_started {
                                yield StreamChunk::ContentBlockStop { index: 1 };
                            }

                            let response = state.into_generate_response(response_format)?;
                            yield StreamChunk::Completed(response);
                            return;
                        }

                        "response.failed" | "response.incomplete" => {
                            let event = serde_json::from_str::<ResponseCompletedEvent>(&data)
                                .map_err(|err| {
                                    SdkError::Other(anyhow!(
                                        "failed to parse OpenAI Responses failure event: {err}"
                                    ))
                                })?;

                            if let Some(err) = event.response.status_error() {
                                Err(err)?;
                            }

                            Err(SdkError::LmApiError {
                                status: 400,
                                provider: "openai".to_string(),
                                message: format!(
                                    "OpenAI Responses API returned {} event without error details",
                                    event_type
                                ),
                                request_id: None,
                            })?;
                        }

                        // Error event
                        "error" => {
                            Err(openai_streaming_error(&data))?;
                        }

                        // Ignore other events (response.in_progress, response.output_item.added, etc.)
                        _ => {}
                    }
                }
            }

            // If we get here without a response.completed event, create response from state
            if state.text_started || state.thinking_started {
                let response = state.into_generate_response(response_format)?;
                yield StreamChunk::Completed(response);
            } else {
                Err(SdkError::Other(anyhow!("stream ended without response data")))?;
            }
        };

    Ok(Box::pin(stream))
}

/// Create a StreamHandle from a Responses API streaming response.
fn responses_stream_handle(
    response: reqwest::Response,
    response_format: ResponseFormat,
    timeout_secs: u64,
) -> SdkResult<StreamHandle> {
    let stream = build_responses_stream(response, response_format, timeout_secs)?;
    Ok(StreamHandle::new(stream))
}

// ============================================================================
// Error Handling Helpers
// ============================================================================

// ============================================================================
// LanguageModel Trait Implementation
// ============================================================================

fn validate_request(request: &GenerateRequest) -> SdkResult<()> {
    if request.system_prompt.is_none() && request.messages.is_empty() {
        return Err(SdkError::Configuration {
            message:
                "at least a system prompt or one message is required for OpenAI Responses requests"
                    .to_string(),
            field: None,
        });
    }
    Ok(())
}

#[async_trait]
impl LanguageModel for OpenAiProvider {
    async fn decide(&self, request: DecisionRequest) -> SdkResult<DecisionResponse> {
        // Request checks belong here, before the key is resolved, so a
        // request that breaks a rule never reaches the provider.
        let model = self.normalize_model(&request.model)?;
        let payload = decisions::openai_request_body(&request, &model);

        let api_key = key_source::resolve(&self.config.api_key).await?;
        // Retries on 408, 429 and 5xx happen inside this one call, so a
        // durable caller sees a single attempt.
        let response = http::send_with_retry(
            || self.post(&api_key, DECISIONS_PATH).json(&payload),
            &self.config.retry_config,
            "openai",
            request.timeout,
        )
        .await?;
        let body = response
            .text()
            .await
            .map_err(|err| http::classify_reqwest_error(err, "openai"))?;
        decisions::read_openai_response(&request, &body)
    }

    async fn generate(&self, request: GenerateRequest) -> SdkResult<GenerateResponse> {
        // Create OpenTelemetry span for this LLM call as child of the current execution span
        // request.otel_context is populated by the Python SDK with the current span context
        // (e.g., python_component_execution) to ensure proper parent-child relationships
        let mut span =
            telemetry::create_gen_ai_span("openai", &request.model, request.otel_context.clone());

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

        // Track request start time for latency measurement
        let start = std::time::Instant::now();

        // Execute the actual API call
        let result: SdkResult<GenerateResponse> = async {
            validate_request(&request)?;
            let request = prepare_media(&request, MediaProvider::OpenAiResponses, "openai")?;
            let model = self.normalize_model(&request.model)?;
            let response = self.send(&request, model, false).await?;

            let metadata = http::extract_metadata(&response);

            // Get response text for debugging
            let response_text = response
                .text()
                .await
                .map_err(|err| http::classify_reqwest_error(err, "openai"))?;

            tracing::debug!("OpenAI Responses API raw response: {}", response_text);

            let parsed: ResponsesApiResponse =
                serde_json::from_str(&response_text).map_err(|err| {
                    tracing::error!(
                        "Failed to parse OpenAI Responses response. Error: {}, Response body: {}",
                        err,
                        response_text
                    );
                    SdkError::Other(anyhow!("failed to parse OpenAI Responses response: {err}"))
                })?;

            let mut result = parsed.into_generate_response(&request.config.response_format)?;
            if let Some(tool_calls) = &mut result.tool_calls {
                if let Ok(raw) = serde_json::from_str::<RawOutput>(&response_text) {
                    keep_reasoning(&raw.output, &result.text, tool_calls);
                }
            }
            result.metadata = Some(metadata);
            Ok(result)
        }
        .await;

        // Record latency on the span
        let duration_ms = start.elapsed().as_millis();
        telemetry::set_duration(&mut span, duration_ms);

        // Handle result and set span attributes
        match result {
            Ok(response) => {
                telemetry::set_response_attributes(&mut span, &response, capture_content);

                // Calculate and set cost if token usage is available
                if let Some(usage) = &response.usage {
                    if let (Some(input_tokens), Some(output_tokens)) =
                        (usage.prompt_tokens, usage.completion_tokens)
                    {
                        if let Some(cost) = telemetry::calculate_cost(
                            "openai",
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
        // Create OpenTelemetry span for this streaming LLM call
        // request.otel_context contains the current execution span context
        let mut span =
            telemetry::create_gen_ai_span("openai", &request.model, request.otel_context.clone());

        // Set request configuration attributes
        telemetry::set_request_attributes(&mut span, &request);

        // Mark as streaming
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

        // Track request start time
        let start = std::time::Instant::now();

        // Execute the actual streaming API call using the Responses API
        let result = async {
            validate_request(&request)?;
            let request = prepare_media(&request, MediaProvider::OpenAiResponses, "openai")?;
            let model = self.normalize_model(&request.model)?;
            let response = self.send(&request, model, true).await?;
            responses_stream_handle(
                response,
                request.config.response_format.clone(),
                self.config.timeout.as_secs(),
            )
        }
        .await;

        // Record latency for stream initialization on the span
        let duration_ms = start.elapsed().as_millis();
        telemetry::set_duration(&mut span, duration_ms);

        // Handle result
        // Note: For streaming, we end the span immediately after stream starts
        // Individual chunks are not traced separately in this implementation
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

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_parts_match_the_shared_fixture() {
        for (name, request, expected) in
            crate::lm::media::fixtures::request_cases("openai_responses")
        {
            let request = super::super::media::prepare_media(
                &request,
                super::super::media::MediaProvider::OpenAiResponses,
                "openai",
            )
            .unwrap();
            let body = serde_json::to_value(ResponsesApiRequest::from_request(
                &request,
                request.model.clone(),
            ))
            .unwrap();
            assert_eq!(body["input"][0], expected, "{name}");
        }
    }

    // ========================================================================
    // ResponsesSseDecoder Tests
    // ========================================================================

    #[test]
    fn test_sse_decoder_basic_event() {
        let mut decoder = ResponsesSseDecoder::default();
        let chunk = b"event: response.created\ndata: {\"id\": \"resp_123\"}\n\n";

        let events = decoder.ingest(chunk).unwrap();

        assert_eq!(events.len(), 1);
        assert_eq!(events[0].0, "response.created");
        assert_eq!(events[0].1, "{\"id\": \"resp_123\"}");
    }

    #[test]
    fn test_sse_decoder_multiple_events() {
        let mut decoder = ResponsesSseDecoder::default();
        let chunk = b"event: response.output_text.delta\ndata: {\"delta\": \"Hello\"}\n\nevent: response.output_text.delta\ndata: {\"delta\": \" world\"}\n\n";

        let events = decoder.ingest(chunk).unwrap();

        assert_eq!(events.len(), 2);
        assert_eq!(events[0].0, "response.output_text.delta");
        assert_eq!(events[0].1, "{\"delta\": \"Hello\"}");
        assert_eq!(events[1].0, "response.output_text.delta");
        assert_eq!(events[1].1, "{\"delta\": \" world\"}");
    }

    #[test]
    fn test_sse_decoder_chunked_input() {
        let mut decoder = ResponsesSseDecoder::default();

        // First chunk - incomplete event
        let chunk1 = b"event: response.output_text.delta\ndata: {\"del";
        let events1 = decoder.ingest(chunk1).unwrap();
        assert_eq!(events1.len(), 0); // No complete events yet

        // Second chunk - completes the event
        let chunk2 = b"ta\": \"Hello\"}\n\n";
        let events2 = decoder.ingest(chunk2).unwrap();
        assert_eq!(events2.len(), 1);
        assert_eq!(events2[0].0, "response.output_text.delta");
        assert_eq!(events2[0].1, "{\"delta\": \"Hello\"}");
    }

    #[test]
    fn test_sse_decoder_multibyte_utf8_split_across_chunks() {
        let event = "event: response.output_text.delta\ndata: {\"delta\": \"hello—world\"}\n\n";
        let bytes = event.as_bytes();
        let em_dash_start = bytes
            .windows("—".len())
            .position(|window| window == "—".as_bytes())
            .unwrap();

        for split in (em_dash_start + 1)..(em_dash_start + "—".len()) {
            let mut decoder = ResponsesSseDecoder::default();

            assert!(decoder.ingest(&bytes[..split]).unwrap().is_empty());
            let events = decoder.ingest(&bytes[split..]).unwrap();

            assert_eq!(events.len(), 1, "failed at byte split {split}");
            assert_eq!(events[0].0, "response.output_text.delta");
            assert_eq!(events[0].1, "{\"delta\": \"hello—world\"}");
        }
    }

    #[test]
    fn test_sse_decoder_rejects_invalid_utf8() {
        let mut decoder = ResponsesSseDecoder::default();
        let err = decoder
            .ingest(b"event: response.output_text.delta\ndata: {\"delta\": \"\xff\"}\n\n")
            .unwrap_err();

        assert!(err.to_string().contains("invalid UTF-8 in SSE stream"));
    }

    #[test]
    fn test_sse_decoder_crlf_delimiter() {
        let mut decoder = ResponsesSseDecoder::default();
        let chunk = b"event: response.created\r\ndata: {\"id\": \"resp_123\"}\r\n\r\n";

        let events = decoder.ingest(chunk).unwrap();

        assert_eq!(events.len(), 1);
        assert_eq!(events[0].0, "response.created");
    }

    #[test]
    fn test_sse_decoder_empty_data() {
        let mut decoder = ResponsesSseDecoder::default();
        let chunk = b"event: response.in_progress\ndata: \n\n";

        let events = decoder.ingest(chunk).unwrap();

        assert_eq!(events.len(), 1);
        assert_eq!(events[0].0, "response.in_progress");
        assert_eq!(events[0].1, "");
    }

    #[test]
    fn test_sse_decoder_multiline_data() {
        let mut decoder = ResponsesSseDecoder::default();
        let chunk =
            b"event: response.completed\ndata: {\"response\":\ndata:  {\"id\": \"123\"}}\n\n";

        let events = decoder.ingest(chunk).unwrap();

        assert_eq!(events.len(), 1);
        assert_eq!(events[0].0, "response.completed");
        // Multiline data should be joined
        assert!(events[0].1.contains("{\"response\":"));
    }

    // ========================================================================
    // OutputTextDelta Parsing Tests
    // ========================================================================

    #[test]
    fn test_parse_output_text_delta() {
        let json = r#"{"delta": "Hello, world!", "item_id": "item_123", "output_index": 0, "content_index": 0}"#;
        let delta: OutputTextDelta = serde_json::from_str(json).unwrap();

        assert_eq!(delta.delta, "Hello, world!");
        assert_eq!(delta.item_id, Some("item_123".to_string()));
        assert_eq!(delta.output_index, Some(0));
        assert_eq!(delta.content_index, Some(0));
    }

    #[test]
    fn test_parse_output_text_delta_minimal() {
        let json = r#"{"delta": "Test"}"#;
        let delta: OutputTextDelta = serde_json::from_str(json).unwrap();

        assert_eq!(delta.delta, "Test");
        assert_eq!(delta.item_id, None);
    }

    // ========================================================================
    // ReasoningTextDelta Parsing Tests
    // ========================================================================

    #[test]
    fn test_parse_reasoning_text_delta() {
        let json = r#"{"delta": "Let me think about this...", "item_id": "reasoning_123"}"#;
        let delta: ReasoningTextDelta = serde_json::from_str(json).unwrap();

        assert_eq!(delta.delta, "Let me think about this...");
        assert_eq!(delta.item_id, Some("reasoning_123".to_string()));
    }

    // ========================================================================
    // ResponseCompletedEvent Parsing Tests
    // ========================================================================

    #[test]
    fn test_parse_response_completed_event() {
        let json = r#"{
            "response": {
                "id": "resp_abc123",
                "created_at": 1700000000,
                "model": "gpt-4o-mini",
                "status": "completed",
                "output": [
                    {
                        "type": "message",
                        "content": [
                            {"type": "output_text", "text": "Hello!"}
                        ]
                    }
                ],
                "usage": {
                    "input_tokens": 10,
                    "output_tokens": 5,
                    "total_tokens": 15
                }
            }
        }"#;

        let event: ResponseCompletedEvent = serde_json::from_str(json).unwrap();

        assert_eq!(event.response.id, "resp_abc123");
        assert_eq!(event.response.model, "gpt-4o-mini");
        assert_eq!(event.response.status, "completed");
        assert!(event.response.usage.is_some());
        let usage = event.response.usage.unwrap();
        assert_eq!(usage.prompt_tokens, Some(10));
        assert_eq!(usage.completion_tokens, Some(5));
    }

    #[test]
    fn test_failed_response_becomes_lm_api_error() {
        let json = r#"{
            "id": "resp_failed",
            "created_at": 1700000000,
            "model": "gpt-10-mini",
            "status": "failed",
            "error": {
                "code": "model_not_found",
                "message": "The requested model 'gpt-10-mini' does not exist."
            }
        }"#;

        let response: ResponsesApiResponse = serde_json::from_str(json).unwrap();
        let err = response
            .into_generate_response(&ResponseFormat::Text)
            .unwrap_err();

        match err {
            SdkError::LmApiError {
                status,
                provider,
                message,
                ..
            } => {
                assert_eq!(status, 400);
                assert_eq!(provider, "openai");
                assert!(message.contains("gpt-10-mini"));
            }
            other => panic!("expected LmApiError, got {other:?}"),
        }
    }

    #[test]
    fn test_incomplete_response_becomes_lm_api_error() {
        let json = r#"{
            "id": "resp_incomplete",
            "created_at": 1700000000,
            "model": "gpt-4o-mini",
            "status": "incomplete",
            "incomplete_details": {
                "reason": "max_output_tokens"
            }
        }"#;

        let response: ResponsesApiResponse = serde_json::from_str(json).unwrap();
        let err = response
            .into_generate_response(&ResponseFormat::Text)
            .unwrap_err();

        match err {
            SdkError::LmApiError { message, .. } => {
                assert!(message.contains("incomplete"));
                assert!(message.contains("max_output_tokens"));
            }
            other => panic!("expected LmApiError, got {other:?}"),
        }
    }

    #[test]
    fn responses_usage_reads_input_tokens_details_cached_tokens() {
        let json = r#"{
            "id": "resp_cached",
            "created_at": 1700000000,
            "model": "gpt-4o-mini",
            "status": "completed",
            "output": [
                {
                    "type": "message",
                    "content": [{"type": "output_text", "text": "Done."}]
                }
            ],
            "usage": {
                "input_tokens": 1500,
                "input_tokens_details": {"cached_tokens": 1024},
                "output_tokens": 200,
                "total_tokens": 1700
            }
        }"#;

        let response: ResponsesApiResponse = serde_json::from_str(json).unwrap();
        let generated = response
            .into_generate_response(&ResponseFormat::Text)
            .unwrap();
        let usage = generated.usage.unwrap();

        assert_eq!(usage.prompt_tokens, Some(1500));
        assert_eq!(usage.cached_tokens, Some(1024));
    }

    fn responses_api_response_with_text(text: &str) -> ResponsesApiResponse {
        let json = serde_json::json!({
            "id": "resp_structured",
            "created_at": 1700000000,
            "model": "gpt-4o-mini",
            "status": "completed",
            "output": [
                {"type": "message", "content": [{"type": "output_text", "text": text}]}
            ]
        });
        serde_json::from_value(json).unwrap()
    }

    fn person_schema_format() -> ResponseFormat {
        ResponseFormat::JsonSchema(super::super::interface::JsonSchemaFormat::new(
            "person",
            serde_json::json!({
                "type": "object",
                "properties": {"name": {"type": "string"}, "age": {"type": "integer"}},
                "required": ["name", "age"]
            }),
        ))
    }

    #[test]
    fn responses_request_sends_strict_schemas_in_the_form_openai_accepts() {
        let request = GenerateRequest::new("openai/gpt-4.1-mini")
            .user_message("Hi")
            .response_format(person_schema_format());

        let payload = ResponsesApiRequest::from_request(&request, "gpt-4.1-mini".to_string());
        let format = &payload.text.unwrap()["format"];

        assert_eq!(format["strict"], true);
        assert_eq!(
            format["schema"]["required"],
            serde_json::json!(["age", "name"])
        );
        assert_eq!(format["schema"]["additionalProperties"], false);
    }

    #[test]
    fn responses_request_sends_strict_tools_in_the_form_openai_accepts() {
        let mut tool = super::super::interface::ToolDefinition::new("get_weather");
        tool.parameters = Some(serde_json::json!({
            "type": "object",
            "properties": {"location": {"type": "string"}, "units": {"type": "string"}},
            "required": ["location"]
        }));
        tool.strict = Some(true);
        let request = GenerateRequest::new("openai/gpt-4.1-mini")
            .user_message("Hi")
            .tools(vec![tool]);

        let payload = ResponsesApiRequest::from_request(&request, "gpt-4.1-mini".to_string());
        let sent = &payload.tools.unwrap()[0]["parameters"];

        assert_eq!(sent["required"], serde_json::json!(["location", "units"]));
        assert_eq!(sent["additionalProperties"], false);
    }

    #[test]
    fn non_streaming_json_schema_populates_object() {
        let response = responses_api_response_with_text(r#"{"name": "Ada", "age": 36}"#);
        let generated = response
            .into_generate_response(&person_schema_format())
            .unwrap();

        assert_eq!(generated.text, r#"{"name": "Ada", "age": 36}"#);
        assert_eq!(
            generated.object,
            Some(serde_json::json!({"name": "Ada", "age": 36}))
        );
    }

    #[test]
    fn non_streaming_json_format_populates_object() {
        let response = responses_api_response_with_text(" {\"ok\": true}\n");
        let generated = response
            .into_generate_response(&ResponseFormat::Json)
            .unwrap();

        assert_eq!(generated.object, Some(serde_json::json!({"ok": true})));
    }

    #[test]
    fn non_streaming_invalid_json_leaves_object_none_without_error() {
        let response = responses_api_response_with_text("not json at all");
        let generated = response
            .into_generate_response(&person_schema_format())
            .unwrap();

        assert_eq!(generated.text, "not json at all");
        assert!(generated.object.is_none());
    }

    #[test]
    fn non_streaming_text_format_leaves_object_none() {
        let response = responses_api_response_with_text(r#"{"name": "Ada", "age": 36}"#);
        let generated = response
            .into_generate_response(&ResponseFormat::Text)
            .unwrap();

        assert_eq!(generated.text, r#"{"name": "Ada", "age": 36}"#);
        assert!(generated.object.is_none());
    }

    #[test]
    fn test_response_with_builtin_tool_output_items() {
        // OpenAI emits web_search_call (and other built-in tool action items)
        // alongside the message. Known built-ins should surface as tool calls,
        // while future unknown item types must not fail parsing.
        let json = r#"{
            "id": "resp_websearch",
            "created_at": 1700000000,
            "model": "gpt-4o-mini",
            "status": "completed",
            "output": [
                {
                    "type": "web_search_call",
                    "id": "ws_1",
                    "status": "completed",
                    "action": {"type": "search", "query": "AGNT5 built-in tools"}
                },
                {
                    "type": "code_interpreter_call",
                    "id": "ci_1",
                    "status": "completed",
                    "code": "print('hello')"
                },
                {
                    "type": "file_search_call",
                    "id": "fs_1",
                    "status": "completed",
                    "queries": ["AGNT5"],
                    "results": [{"file_id": "file_1"}]
                },
                {"type": "image_generation_call", "id": "ig_1", "status": "completed"},
                {"type": "message", "content": [{"type": "output_text", "text": "Done."}]}
            ]
        }"#;

        let response: ResponsesApiResponse = serde_json::from_str(json).unwrap();
        let generated = response
            .into_generate_response(&ResponseFormat::Text)
            .unwrap();
        assert_eq!(generated.text.trim(), "Done.");

        let tool_calls = generated.tool_calls.unwrap();
        assert_eq!(tool_calls.len(), 3);
        assert_eq!(tool_calls[0].id, "ws_1");
        assert_eq!(tool_calls[0].name, "web_search_preview");
        assert_eq!(
            serde_json::from_str::<Value>(&tool_calls[0].arguments).unwrap(),
            serde_json::json!({"action": {"type": "search", "query": "AGNT5 built-in tools"}})
        );
        assert_eq!(tool_calls[1].id, "ci_1");
        assert_eq!(tool_calls[1].name, "code_interpreter");
        assert_eq!(
            serde_json::from_str::<Value>(&tool_calls[1].arguments).unwrap(),
            serde_json::json!({"code": "print('hello')"})
        );
        assert_eq!(tool_calls[2].id, "fs_1");
        assert_eq!(tool_calls[2].name, "file_search");
        assert_eq!(
            serde_json::from_str::<Value>(&tool_calls[2].arguments).unwrap(),
            serde_json::json!({
                "queries": ["AGNT5"],
                "results": [{"file_id": "file_1"}]
            })
        );
    }

    #[tokio::test]
    async fn responses_count_search_actions_in_json_and_sse() {
        for (count, omit_action) in [(0, false), (1, false), (3, false), (1, true)] {
            let mut output = vec![
                serde_json::json!({"type": "web_search_call", "id": "page", "action": {"type": "open_page"}}),
                serde_json::json!({"type": "web_search_call", "id": "find", "action": {"type": "find_in_page"}}),
                serde_json::json!({"type": "web_search_call", "id": "pending", "status": "in_progress"}),
            ];
            if omit_action {
                output.push(serde_json::json!({
                    "type": "web_search_call", "id": "complete", "status": "completed"
                }));
            }
            for index in 0..(count - u32::from(omit_action)) {
                output.push(serde_json::json!({
                    "type": "web_search_call", "id": format!("search_{index}"),
                    "action": {"type": "search", "queries": ["one", "two"]}
                }));
            }
            let body = serde_json::json!({
                "id": "response", "created_at": 1, "model": "gpt-6-luna", "status": "completed",
                "output": output, "usage": {"input_tokens": 1, "output_tokens": 2, "total_tokens": 3}
            });
            let response: ResponsesApiResponse = serde_json::from_value(body.clone()).unwrap();
            assert_eq!(
                response
                    .into_generate_response(&ResponseFormat::Text)
                    .unwrap()
                    .usage
                    .unwrap()
                    .web_search_requests,
                count,
            );
            let event = serde_json::json!({"response": body});
            let response = reqwest::Response::from(::http::Response::new(format!(
                "event: response.completed\ndata: {event}\n\n"
            )));
            let mut stream = build_responses_stream(response, ResponseFormat::Text, 10).unwrap();
            let Some(Ok(StreamChunk::Completed(response))) = stream.next().await else {
                panic!("expected completion");
            };
            assert_eq!(response.usage.unwrap().web_search_requests, count);
        }
    }

    #[test]
    fn test_openai_streaming_error_extracts_message() {
        let err = openai_streaming_error(
            r#"{"error": {"message": "The requested model does not exist."}}"#,
        );

        match err {
            SdkError::LmApiError { message, .. } => {
                assert_eq!(message, "The requested model does not exist.");
            }
            other => panic!("expected LmApiError, got {other:?}"),
        }
    }

    // ========================================================================
    // StreamingState Tests
    // ========================================================================

    #[test]
    fn test_streaming_state_text_response() {
        let mut state = StreamingState::default();
        state.text_started = true;
        state.text_aggregate = "Hello, world!".to_string();
        state.response_id = Some("resp_123".to_string());
        state.model = Some("gpt-4o-mini".to_string());
        state.created_at = Some(1700000000);
        state.usage = Some(ApiUsage {
            prompt_tokens: Some(10),
            completion_tokens: Some(5),
            total_tokens: Some(15),
            input_tokens_details: None,
        });

        let response = state.into_generate_response(ResponseFormat::Text).unwrap();

        assert_eq!(response.id, "resp_123");
        assert_eq!(response.model, "gpt-4o-mini");
        assert_eq!(response.text, "Hello, world!");
        assert_eq!(response.finish_reason, Some("completed".to_string()));
        assert!(response.usage.is_some());
        let usage = response.usage.unwrap();
        assert_eq!(usage.prompt_tokens, Some(10));
        assert_eq!(usage.completion_tokens, Some(5));
    }

    #[test]
    fn test_streaming_state_preserves_tool_calls() {
        let mut state = StreamingState::default();
        state.response_id = Some("resp_tools".to_string());
        state.model = Some("gpt-4o-mini".to_string());
        state.tool_calls = vec![ToolCall {
            id: "call_123".to_string(),
            name: "lookup_weather".to_string(),
            arguments: "{\"city\":\"SF\"}".to_string(),
            provider_data: None,
        }];

        let response = state.into_generate_response(ResponseFormat::Text).unwrap();
        let tool_calls = response.tool_calls.unwrap();

        assert_eq!(tool_calls.len(), 1);
        assert_eq!(tool_calls[0].id, "call_123");
        assert_eq!(tool_calls[0].name, "lookup_weather");
        assert_eq!(tool_calls[0].arguments, "{\"city\":\"SF\"}");
    }

    #[test]
    fn test_streaming_state_json_response() {
        let mut state = StreamingState::default();
        state.text_started = true;
        state.text_aggregate = r#"{"name": "test", "value": 42}"#.to_string();
        state.response_id = Some("resp_456".to_string());
        state.model = Some("gpt-4o".to_string());

        let response = state.into_generate_response(ResponseFormat::Json).unwrap();

        assert_eq!(response.text, r#"{"name": "test", "value": 42}"#);
        assert!(response.object.is_some());
        let obj = response.object.unwrap();
        assert_eq!(obj["name"], "test");
        assert_eq!(obj["value"], 42);
    }

    #[test]
    fn test_streaming_state_empty_defaults() {
        let state = StreamingState::default();
        let response = state.into_generate_response(ResponseFormat::Text).unwrap();

        assert_eq!(response.id, "");
        assert_eq!(response.model, "");
        assert_eq!(response.text, "");
        assert!(response.usage.is_none());
    }

    // ========================================================================
    // ResponsesApiRequest Tests
    // ========================================================================

    #[test]
    fn test_responses_api_request_simple() {
        let request = GenerateRequest::new("openai/gpt-4o-mini")
            .system_prompt("You are a helpful assistant.")
            .user_message("Hello");

        let payload = ResponsesApiRequest::from_request(&request, "gpt-4o-mini".to_string());

        assert_eq!(payload.model, "gpt-4o-mini");
        assert_eq!(
            payload.instructions,
            Some("You are a helpful assistant.".to_string())
        );
        assert_eq!(payload.store, Some(false));
        assert!(payload.stream.is_none()); // Not set by from_request
    }

    #[test]
    fn test_responses_api_request_with_streaming() {
        let request = GenerateRequest::new("openai/gpt-4o-mini")
            .system_prompt("Test")
            .user_message("Hi");

        let mut payload = ResponsesApiRequest::from_request(&request, "gpt-4o-mini".to_string());
        payload.stream = Some(true);

        assert_eq!(payload.stream, Some(true));
    }

    #[test]
    fn test_responses_api_request_reasoning_model() {
        let request = GenerateRequest::new("openai/gpt-5")
            .system_prompt("Test")
            .user_message("Hi")
            .configure(|c| {
                c.temperature = Some(0.7);
                c.top_p = Some(0.9);
            });

        let payload = ResponsesApiRequest::from_request(&request, "gpt-5".to_string());

        // Reasoning models should NOT have temperature or top_p
        assert!(payload.temperature.is_none());
        assert!(payload.top_p.is_none());
    }

    #[test]
    fn test_responses_api_request_non_reasoning_model() {
        let request = GenerateRequest::new("openai/gpt-4o")
            .system_prompt("Test")
            .user_message("Hi")
            .configure(|c| {
                c.temperature = Some(0.7);
                c.top_p = Some(0.9);
            });

        let payload = ResponsesApiRequest::from_request(&request, "gpt-4o".to_string());

        // Non-reasoning models SHOULD have temperature and top_p
        assert_eq!(payload.temperature, Some(0.7));
        assert_eq!(payload.top_p, Some(0.9));
    }

    // ========================================================================
    // Model Normalization Tests
    // ========================================================================

    #[test]
    fn test_normalize_model_with_prefix() {
        let config = OpenAiConfig::new("test-key");
        let provider = OpenAiProvider::new(config).unwrap();

        let result = provider.normalize_model("openai/gpt-4o-mini");
        assert_eq!(result.unwrap(), "gpt-4o-mini");
    }

    #[test]
    fn test_normalize_model_wrong_prefix() {
        let config = OpenAiConfig::new("test-key");
        let provider = OpenAiProvider::new(config).unwrap();

        let result = provider.normalize_model("anthropic/claude-3");
        assert!(result.is_err());
    }

    #[test]
    fn test_normalize_model_no_prefix_required() {
        let config = OpenAiConfig::new("test-key").with_model_prefix(None::<String>);
        let provider = OpenAiProvider::new(config).unwrap();

        let result = provider.normalize_model("gpt-4o-mini");
        assert_eq!(result.unwrap(), "gpt-4o-mini");
    }

    #[test]
    fn test_normalize_model_empty() {
        let config = OpenAiConfig::new("test-key");
        let provider = OpenAiProvider::new(config).unwrap();

        let result = provider.normalize_model("");
        assert!(result.is_err());
    }
}

/// `decide` against a local stub: what it posts, what it reads back, and
/// how provider errors and retries come out.
#[cfg(test)]
mod decide_tests {
    use std::time::Duration;

    use serde_json::Value;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::{OpenAiConfig, OpenAiProvider};
    use crate::error::SdkError;
    use crate::lm::decisions::fixture;
    use crate::lm::http::RetryConfig;
    use crate::lm::key_source::{test_token, BROKER_KEY};

    /// One request as the stub saw it.
    struct Seen {
        request_line: String,
        headers: Vec<String>,
        body: Value,
    }

    /// Serves one reply per request, in order, and hands back what it got.
    async fn stub(replies: Vec<(u16, String)>) -> (String, tokio::task::JoinHandle<Vec<Seen>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let mut seen = Vec::new();
            for (status, body) in replies {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut raw = Vec::new();
                let mut buf = [0u8; 8192];
                let head_end = loop {
                    let n = socket.read(&mut buf).await.unwrap();
                    raw.extend_from_slice(&buf[..n]);
                    if let Some(at) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                        break at + 4;
                    }
                };
                let head = String::from_utf8_lossy(&raw[..head_end]).to_string();
                let length = head
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse::<usize>().unwrap())
                    })
                    .unwrap_or(0);
                while raw.len() < head_end + length {
                    let n = socket.read(&mut buf).await.unwrap();
                    raw.extend_from_slice(&buf[..n]);
                }
                let mut lines = head.lines();
                seen.push(Seen {
                    request_line: lines.next().unwrap_or_default().to_string(),
                    headers: lines.map(str::to_string).collect(),
                    body: serde_json::from_slice(&raw[head_end..head_end + length]).unwrap(),
                });
                let reply = format!(
                    "HTTP/1.1 {status} Stub\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                socket.write_all(reply.as_bytes()).await.unwrap();
            }
            seen
        });
        (base, server)
    }

    fn provider(base: &str, key: &str) -> OpenAiProvider {
        let mut config = OpenAiConfig::new(key).with_base_url(format!("{base}/v1"));
        config.retry_config = RetryConfig {
            max_retries: 2,
            initial_delay: Duration::from_millis(1),
            max_delay: Duration::from_millis(5),
            jitter_factor: 0.0,
        };
        OpenAiProvider::new(config).unwrap()
    }

    fn has_header(seen: &Seen, header: &str) -> bool {
        seen.headers
            .iter()
            .any(|line| line.eq_ignore_ascii_case(header))
    }

    #[tokio::test]
    async fn decide_posts_the_fixture_body_and_reads_the_recorded_answer() {
        let fixture = fixture::load();
        for case in fixture::cases(&fixture, "responses") {
            let name = case["name"].as_str().unwrap();
            let request_case = case["request"].as_str().unwrap();
            let (base, server) = stub(vec![(200, case["openai"].to_string())]).await;

            let response = provider(&base, "sk-test")
                .decide(fixture::request(&fixture, request_case))
                .await
                .unwrap_or_else(|err| panic!("response case {name}: {err}"));
            assert_eq!(
                response.to_recorded(),
                case["expect"],
                "response case {name}"
            );

            let seen = server.await.unwrap();
            assert_eq!(seen.len(), 1, "response case {name}");
            assert!(
                seen[0].request_line.starts_with("POST /v1/decisions "),
                "{}",
                seen[0].request_line
            );
            assert!(has_header(&seen[0], "authorization: Bearer sk-test"));
            let sent = fixture::cases(&fixture, "requests")
                .iter()
                .find(|r| r["name"] == request_case)
                .unwrap();
            assert_eq!(seen[0].body, sent["openai"], "response case {name}");
        }
    }

    #[tokio::test]
    async fn a_provider_error_keeps_its_status_and_is_not_retried() {
        let fixture = fixture::load();
        for case in fixture::cases(&fixture, "provider_errors") {
            let name = case["name"].as_str().unwrap();
            let status = case["status"].as_u64().unwrap() as u16;
            let (base, server) = stub(vec![(status, case["openai"].to_string())]).await;

            let err = provider(&base, "sk-test")
                .decide(fixture::request(&fixture, "text"))
                .await
                .expect_err(name);
            match &err {
                SdkError::LmApiError { status, .. } => {
                    assert_eq!(u64::from(*status), case["expect_error"]["status"], "{name}")
                }
                other => panic!("{name}: expected LmApiError, got {other:?}"),
            }
            assert_eq!(
                Value::Bool(err.is_retryable()),
                case["expect_error"]["retryable"],
                "{name}"
            );
            // The stub serves one reply: a retry would have found no one
            // listening and failed differently.
            assert_eq!(server.await.unwrap().len(), 1, "{name}");
        }
    }

    #[tokio::test]
    async fn a_429_then_an_answer_is_one_call() {
        let fixture = fixture::load();
        let ok = fixture::cases(&fixture, "responses")[0]["openai"].to_string();
        let limited = r#"{"error":{"message":"slow down","type":"rate_limit_error"}}"#;
        let (base, server) = stub(vec![(429, limited.to_string()), (200, ok)]).await;

        let response = provider(&base, "sk-test")
            .decide(fixture::request(&fixture, "text"))
            .await
            .unwrap();
        assert_eq!(
            response.to_recorded(),
            fixture::cases(&fixture, "responses")[0]["expect"]
        );
        assert_eq!(server.await.unwrap().len(), 2);
    }

    #[tokio::test]
    async fn a_brokered_worker_sends_its_token_to_the_brokers_decisions_path() {
        const WORKER_TOKEN: &str = "worker-credentials-jwt";
        test_token::set(WORKER_TOKEN);
        let fixture = fixture::load();
        let ok = fixture::cases(&fixture, "responses")[0]["openai"].to_string();
        let (base, server) = stub(vec![(200, ok)]).await;

        let mut config = OpenAiConfig::new(BROKER_KEY).with_base_url(format!("{base}/c/openai/v1"));
        config.retry_config = RetryConfig::disabled();
        OpenAiProvider::new(config)
            .unwrap()
            .decide(fixture::request(&fixture, "text"))
            .await
            .unwrap();

        let seen = server.await.unwrap();
        assert!(
            seen[0]
                .request_line
                .starts_with("POST /c/openai/v1/decisions "),
            "{}",
            seen[0].request_line
        );
        assert!(has_header(
            &seen[0],
            &format!("authorization: Bearer {WORKER_TOKEN}")
        ));
        assert!(!seen[0].headers.iter().any(|h| h.contains(BROKER_KEY)));
    }
}
