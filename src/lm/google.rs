use std::collections::HashMap;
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
use super::key_source::{self, Route};
use super::media::{prepare_media, ContentPart, MediaProvider};

use super::interface::{
    generate as generate_via_model, stream as stream_via_model, BuiltInTool, Citation,
    ContentBlockType, GenerateRequest, GenerateResponse, GenerationConfig, LanguageModel, Message,
    MessageRole, ReasoningEffort, ResponseFormat, StreamChunk, StreamHandle, StreamRequest,
    TokenUsage, ToolCall, ToolChoice, ToolDefinition,
};
use super::telemetry;

const DEFAULT_BASE_URL: &str = "https://generativelanguage.googleapis.com";
const DEFAULT_VERSION: &str = "v1beta";
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(60);

/// Configuration for the Google Gemini provider.
///
/// Google's Gemini models offer strong multimodal capabilities,
/// long context windows, and excellent cost-efficiency with Flash models.
#[derive(Clone)]
pub struct GoogleConfig {
    pub api_key: String,
    pub base_url: String,
    pub version: String,
    pub timeout: Duration,
    pub retry_config: http::RetryConfig,
}

crate::redact::redacted_debug!(GoogleConfig { base_url, version, timeout, retry_config } secret { api_key });

impl GoogleConfig {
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
        // Try GOOGLE_API_KEY first, then GEMINI_API_KEY for backwards compatibility
        let key = key_source::from_env(
            "google",
            &["GOOGLE_API_KEY", "GEMINI_API_KEY"],
            Route::Native,
        )?;
        let mut config = GoogleConfig::new(key.api_key());

        if let Ok(base_url) = env::var("GOOGLE_BASE_URL") {
            if !base_url.trim().is_empty() {
                config.base_url = base_url;
            }
        }
        key.apply_base_url(&mut config.base_url);

        if let Ok(version) = env::var("GOOGLE_API_VERSION") {
            if !version.trim().is_empty() {
                config.version = version;
            }
        }

        if let Ok(timeout) = env::var("GOOGLE_TIMEOUT_SECS") {
            if let Ok(secs) = timeout.parse::<u64>() {
                config.timeout = Duration::from_secs(secs);
            }
        }

        Ok(config)
    }
}

/// Provider implementation for Google Gemini models.
///
/// Supports the full Gemini model family including:
/// - Gemini 2.0 Flash (fast, cost-effective)
/// - Gemini 3.6 Flash (stable, tool-capable)
/// - Gemini 3.5 Flash Lite (cost-effective)
///
/// # Example
///
/// ```no_run
/// use agnt5_sdk_core::lm::{GoogleProvider, GenerateRequest};
///
/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
/// let provider = GoogleProvider::from_env()?;
/// let response = provider.generate(
///     GenerateRequest::new("google/gemini-3.6-flash")
///         .user_message("Explain neural networks")
/// ).await?;
/// println!("{}", response.text);
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct GoogleProvider {
    http: Client,
    config: GoogleConfig,
}

impl GoogleProvider {
    pub fn new(config: GoogleConfig) -> SdkResult<Self> {
        let http = http::build_http_client(config.timeout)?;

        Ok(Self { http, config })
    }

    pub fn from_env() -> SdkResult<Self> {
        let config = GoogleConfig::from_env()?;
        Self::new(config)
    }

    fn generate_endpoint(&self, model: &str) -> String {
        let base = self.config.base_url.trim_end_matches('/');
        format!(
            "{base}/{}/models/{}:generateContent",
            self.config.version, model
        )
    }

    fn stream_endpoint(&self, model: &str) -> String {
        let base = self.config.base_url.trim_end_matches('/');
        format!(
            "{base}/{}/models/{}:streamGenerateContent?alt=sse",
            self.config.version, model
        )
    }

    fn cached_contents_endpoint(&self) -> String {
        let base = self.config.base_url.trim_end_matches('/');
        format!("{base}/{}/cachedContents", self.config.version)
    }

    fn cached_content_resource_endpoint(&self, name: &str) -> String {
        let base = self.config.base_url.trim_end_matches('/');
        let name = name.trim_start_matches('/');
        format!("{base}/{}/{}", self.config.version, name)
    }

    // The key goes in a header, never the URL: HTTP client errors print the
    // URL, and those errors reach run events, spans and logs.
    fn request(&self, url: &str, api_key: &str) -> reqwest::RequestBuilder {
        self.http
            .post(url)
            .header("content-type", "application/json")
            .header("x-goog-api-key", api_key)
    }

    fn delete_request(&self, url: &str, api_key: &str) -> reqwest::RequestBuilder {
        self.http
            .delete(url)
            .header("content-type", "application/json")
            .header("x-goog-api-key", api_key)
    }

    pub async fn generate(&self, request: GenerateRequest) -> SdkResult<GenerateResponse> {
        generate_via_model(self, request).await
    }

    pub async fn stream(&self, request: StreamRequest) -> SdkResult<StreamHandle> {
        stream_via_model(self, request).await
    }

    pub async fn create_cached_content(
        &self,
        model: &str,
        system: Option<String>,
        contents: Vec<String>,
        ttl_seconds: Option<u32>,
    ) -> SdkResult<String> {
        if contents.is_empty() {
            return Err(SdkError::Configuration {
                message: "at least one content item is required for Gemini CachedContent"
                    .to_string(),
                field: Some("contents".to_string()),
            });
        }

        let model = normalize_model(model)?;
        let payload = GeminiCachedContentPayload::new(model, system, contents, ttl_seconds)?;
        let url = self.cached_contents_endpoint();

        let api_key = key_source::resolve(&self.config.api_key).await?;
        let response = http::send_with_retry(
            || self.request(&url, &api_key).json(&payload),
            &self.config.retry_config,
            "google",
            None,
        )
        .await?;

        let parsed: GeminiCachedContentResponse = response.json().await.map_err(|err| {
            SdkError::Other(anyhow!(
                "failed to parse Google CachedContent response: {err}"
            ))
        })?;

        Ok(parsed.name)
    }

    pub async fn delete_cached_content(&self, name: &str) -> SdkResult<()> {
        let trimmed = name.trim();
        if trimmed.is_empty() {
            return Err(SdkError::Configuration {
                message: "Gemini CachedContent name must not be empty".to_string(),
                field: Some("name".to_string()),
            });
        }

        let url = self.cached_content_resource_endpoint(trimmed);
        let api_key = key_source::resolve(&self.config.api_key).await?;
        http::send_with_retry(
            || self.delete_request(&url, &api_key),
            &self.config.retry_config,
            "google",
            None,
        )
        .await?;

        Ok(())
    }
}

#[async_trait]
impl LanguageModel for GoogleProvider {
    async fn generate(&self, request: GenerateRequest) -> SdkResult<GenerateResponse> {
        let mut span =
            telemetry::create_gen_ai_span("google", &request.model, request.otel_context.clone());
        telemetry::set_request_attributes(&mut span, &request);

        let capture_content = telemetry::should_capture_content();
        telemetry::set_tool_request_attributes(&mut span, &request, capture_content);

        if capture_content {
            if let Some(system_prompt) = &request.system_prompt {
                let system_instructions = telemetry::serialize_system_instructions(system_prompt);
                span.set_attribute(opentelemetry::KeyValue::new(
                    telemetry::attributes::SYSTEM_INSTRUCTIONS,
                    system_instructions.to_string(),
                ));
            }

            let input_messages = telemetry::serialize_input_messages(&request);
            span.set_attribute(opentelemetry::KeyValue::new(
                telemetry::attributes::INPUT_MESSAGES,
                input_messages.to_string(),
            ));
        }

        let start = std::time::Instant::now();

        let result: SdkResult<GenerateResponse> = async {
            validate_request(&request)?;
            let request = prepare_media(&request, MediaProvider::Google, "google")?;
            let model = normalize_model(&request.model)?;
            let payload = GeminiPayload::from_request(&request)?;
            let url = self.generate_endpoint(&model);

            let api_key = key_source::resolve(&self.config.api_key).await?;
            let response = http::send_with_retry(
                || self.request(&url, &api_key).json(&payload),
                &self.config.retry_config,
                "google",
                request.config.timeout,
            )
            .await?;

            let metadata = http::extract_metadata(&response);
            let body: JsonValue = response.json().await.map_err(|err| {
                SdkError::Other(anyhow!("failed to parse Google response: {err}"))
            })?;

            let mut result =
                generate_response_from_body(body, &model, request.config.response_format.clone())?;
            result.metadata = Some(metadata);
            Ok(result)
        }
        .await;

        let duration_ms = start.elapsed().as_millis();
        telemetry::set_duration(&mut span, duration_ms);

        match result {
            Ok(response) => {
                telemetry::set_response_attributes(&mut span, &response, capture_content);

                if let Some(usage) = &response.usage {
                    if let (Some(input_tokens), Some(output_tokens)) =
                        (usage.prompt_tokens, usage.completion_tokens)
                    {
                        if let Some(cost) = telemetry::calculate_cost(
                            "google",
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
        let mut span =
            telemetry::create_gen_ai_span("google", &request.model, request.otel_context.clone());
        telemetry::set_request_attributes(&mut span, &request);
        span.set_attribute(opentelemetry::KeyValue::new("llm.streaming", true));

        let capture_content = telemetry::should_capture_content();
        telemetry::set_tool_request_attributes(&mut span, &request, capture_content);

        if capture_content {
            if let Some(system_prompt) = &request.system_prompt {
                let system_instructions = telemetry::serialize_system_instructions(system_prompt);
                span.set_attribute(opentelemetry::KeyValue::new(
                    telemetry::attributes::SYSTEM_INSTRUCTIONS,
                    system_instructions.to_string(),
                ));
            }

            let input_messages = telemetry::serialize_input_messages(&request);
            span.set_attribute(opentelemetry::KeyValue::new(
                telemetry::attributes::INPUT_MESSAGES,
                input_messages.to_string(),
            ));
        }

        let start = std::time::Instant::now();

        let result: SdkResult<StreamHandle> = async {
            validate_request(&request)?;
            let request = prepare_media(&request, MediaProvider::Google, "google")?;
            let model = normalize_model(&request.model)?;
            let payload = GeminiPayload::from_request(&request)?;
            let url = self.stream_endpoint(&model);

            let api_key = key_source::resolve(&self.config.api_key).await?;
            let response = http::send_with_retry(
                || {
                    self.request(&url, &api_key)
                        .header("accept", "text/event-stream")
                        .json(&payload)
                },
                &self.config.retry_config,
                "google",
                request.config.timeout,
            )
            .await?;
            let stream = build_stream(response, model, request.config.response_format.clone());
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
            message: "model must be provided for Google requests".to_string(),
            field: Some("model".to_string()),
        });
    }

    if request.system_prompt.is_none() && request.messages.is_empty() {
        return Err(SdkError::Configuration {
            message: "at least a system prompt or one message is required for Google requests"
                .to_string(),
            field: None,
        });
    }

    Ok(())
}

fn normalize_model(model: &str) -> SdkResult<String> {
    let trimmed = model.trim();
    if trimmed.is_empty() {
        return Err(SdkError::Configuration {
            message: "model id must not be empty for Google requests".to_string(),
            field: Some("model".to_string()),
        });
    }

    // Strip the provider prefix if present. The SDKs offer Gemini models under
    // both names.
    if let Some((provider, rest)) = trimmed.split_once('/') {
        let rest = rest.trim();
        if !matches!(provider, "google" | "gemini") {
            return Err(SdkError::Configuration {
                message: format!(
                    "Google provider expects model ids prefixed with `google/` or `gemini/`; got `{provider}`"
                ),
                field: Some("model".to_string()),
            });
        }
        if rest.is_empty() {
            return Err(SdkError::Configuration {
                message: format!("model id must be provided after `{provider}/` prefix"),
                field: Some("model".to_string()),
            });
        }
        Ok(rest.to_string())
    } else {
        Ok(trimmed.to_string())
    }
}

fn build_stream(
    response: reqwest::Response,
    model: String,
    response_format: ResponseFormat,
) -> Pin<Box<dyn futures::Stream<Item = SdkResult<StreamChunk>> + Send>> {
    let bytes_stream = response.bytes_stream();

    let stream = try_stream! {
        futures::pin_mut!(bytes_stream);
        let mut decoder = SseDecoder::default();
        let mut aggregate = String::new();
        let mut partial = PartialResponse::new(model);
        let mut block_started = false;

        while let Some(chunk) = bytes_stream.next().await {
            let chunk = chunk.map_err(|err| SdkError::Other(anyhow!("error reading streaming chunk: {}", http::redact_url_secrets(err))))?;
            for event in decoder.ingest(chunk.as_ref())? {
                let trimmed = event.trim();
                if trimmed.is_empty() {
                    continue;
                }

                let parsed: GeminiStreamResponse = serde_json::from_str(trimmed)
                    .map_err(|err| SdkError::Other(anyhow!("failed to parse Google stream event: {err}")))?;

                for text in partial.absorb(parsed) {
                    if !text.is_empty() {
                        // Start content block on first text
                        if !block_started {
                            yield StreamChunk::ContentBlockStart {
                                index: 0,
                                block_type: ContentBlockType::Text,
                            };
                            block_started = true;
                        }

                        aggregate.push_str(&text);
                        yield StreamChunk::Delta {
                            content: text,
                            index: 0,
                            block_type: ContentBlockType::Text,
                        };
                    }
                }
            }
        }

        // End the content block
        if block_started {
            yield StreamChunk::ContentBlockStop { index: 0 };
        }

        // Emit completed response
        let response = partial.into_generate_response(aggregate, response_format)?;
        yield StreamChunk::Completed(response);
    };

    Box::pin(stream)
}

// Request structures
#[derive(Serialize)]
struct GeminiPayload {
    contents: Vec<GeminiContent>,
    #[serde(rename = "cachedContent", skip_serializing_if = "Option::is_none")]
    cached_content: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    system_instruction: Option<GeminiContent>,
    #[serde(skip_serializing_if = "Option::is_none")]
    generation_config: Option<GeminiGenerationConfig>,
    // Mixed list: function-declaration tool entries and provider-hosted built-ins
    // (e.g. `{"google_search": {}}` for Gemini 2.0+).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    tools: Vec<JsonValue>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tool_config: Option<GeminiToolConfig>,
}

impl GeminiPayload {
    fn from_request(request: &GenerateRequest) -> SdkResult<Self> {
        let mut contents = Vec::new();
        let mut tool_call_names = HashMap::new();
        for message in request
            .messages
            .iter()
            .filter(|msg| msg.role != MessageRole::System)
        {
            if let Some(tool_calls) = &message.tool_calls {
                for tool_call in tool_calls {
                    tool_call_names.insert(tool_call.id.clone(), tool_call.name.clone());
                }
            }

            let function_name = message
                .tool_call_id
                .as_ref()
                .and_then(|id| tool_call_names.get(id))
                .map(String::as_str);
            contents.push(GeminiContent::from_sdk_message(message, function_name));
        }

        let system_instruction = request.system_prompt.as_ref().map(|prompt| GeminiContent {
            role: Some("user".to_string()), // System instructions use user role in Gemini
            parts: vec![GeminiPart {
                text: Some(prompt.clone()),
                function_call: None,
                function_response: None,
                thought_signature: None,
                inline_data: None,
            }],
        });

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

        let generation_config = Some(GeminiGenerationConfig {
            temperature,
            top_p,
            // Left unset, Gemini applies the model's own output limit. Thinking
            // counts against this limit, so a small fixed default cut answers off.
            max_output_tokens,
            response_mime_type: response_mime_type(&response_format),
            response_json_schema: response_json_schema(&response_format),
            thinking_config: thinking_config(reasoning_effort.as_ref()),
        });

        // Build a mixed tools array: function-declaration tools + Gemini
        // server-side built-ins (google_search today).
        let mut tools: Vec<JsonValue> = convert_tools(&request.tools)?
            .into_iter()
            .map(|t| serde_json::to_value(t).unwrap_or(JsonValue::Null))
            .collect();

        for built_in in &built_in_tools {
            if let Some(spec) = gemini_built_in_spec(built_in) {
                tools.push(spec);
            }
        }

        let tool_config = convert_tool_choice(request.tool_choice.as_ref());

        Ok(Self {
            contents,
            cached_content: prompt_cache.and_then(|cache| {
                cache.resource.and_then(|resource| {
                    let trimmed = resource.trim();
                    if trimmed.is_empty() {
                        None
                    } else {
                        Some(trimmed.to_string())
                    }
                })
            }),
            system_instruction,
            generation_config,
            tools,
            tool_config,
        })
    }
}

#[derive(Serialize)]
struct GeminiCachedContentPayload {
    model: String,
    #[serde(rename = "systemInstruction", skip_serializing_if = "Option::is_none")]
    system_instruction: Option<GeminiContent>,
    contents: Vec<GeminiContent>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ttl: Option<String>,
}

impl GeminiCachedContentPayload {
    fn new(
        model: String,
        system: Option<String>,
        contents: Vec<String>,
        ttl_seconds: Option<u32>,
    ) -> SdkResult<Self> {
        let model = if model.starts_with("models/") {
            model
        } else {
            format!("models/{model}")
        };

        let system_instruction = system.and_then(|prompt| {
            let trimmed = prompt.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(GeminiContent::from_text(None, trimmed.to_string()))
            }
        });

        let mut cache_contents = Vec::with_capacity(contents.len());
        for content in contents {
            let trimmed = content.trim();
            if trimmed.is_empty() {
                continue;
            }
            cache_contents.push(GeminiContent::from_text(
                Some("user".to_string()),
                trimmed.to_string(),
            ));
        }

        if cache_contents.is_empty() {
            return Err(SdkError::Configuration {
                message: "Gemini CachedContent contents must include non-empty text".to_string(),
                field: Some("contents".to_string()),
            });
        }

        let ttl = ttl_seconds.map(|seconds| format!("{seconds}s"));

        Ok(Self {
            model,
            system_instruction,
            contents: cache_contents,
            ttl,
        })
    }
}

#[derive(Deserialize)]
struct GeminiCachedContentResponse {
    name: String,
}

/// Map a generic BuiltInTool to its Gemini API tool spec. Gemini 2.0+ accepts
/// `{"google_search": {}}` to enable server-side grounding. Returns None for
/// variants Gemini does not host server-side.
fn gemini_built_in_spec(tool: &BuiltInTool) -> Option<JsonValue> {
    match tool {
        BuiltInTool::WebSearch => Some(json!({"google_search": {}})),
        BuiltInTool::CodeInterpreter | BuiltInTool::FileSearch | BuiltInTool::WebFetch => None,
    }
}

#[derive(Serialize)]
struct GeminiContent {
    #[serde(skip_serializing_if = "Option::is_none")]
    role: Option<String>,
    parts: Vec<GeminiPart>,
}

impl GeminiContent {
    fn from_text(role: Option<String>, text: String) -> Self {
        Self {
            role,
            parts: vec![GeminiPart {
                text: Some(text),
                function_call: None,
                function_response: None,
                thought_signature: None,
                inline_data: None,
            }],
        }
    }

    fn from_sdk_message(message: &Message, function_name: Option<&str>) -> Self {
        let mut parts = Vec::new();

        // Tool result message (functionResponse)
        if let Some(tool_call_id) = &message.tool_call_id {
            // Parse the result content as JSON if possible, otherwise use as text
            let response_value = google_function_response(&message.content);

            parts.push(GeminiPart {
                text: None,
                function_call: None,
                function_response: Some(GeminiFunctionResponse {
                    name: function_name.unwrap_or(tool_call_id).to_string(),
                    response: response_value,
                    id: Some(tool_call_id.clone()),
                }),
                thought_signature: None,
                inline_data: None,
            });

            return Self {
                role: Some("user".to_string()), // Function responses are user role
                parts,
            };
        }

        // Assistant message with tool calls (functionCall)
        if let Some(tool_calls) = &message.tool_calls {
            // Add text content if present
            if !message.content.is_empty() {
                parts.push(GeminiPart {
                    text: Some(message.content.clone()),
                    function_call: None,
                    function_response: None,
                    thought_signature: None,
                    inline_data: None,
                });
            }

            // Add function calls
            for tc in tool_calls {
                let args: JsonValue =
                    serde_json::from_str(&tc.arguments).unwrap_or_else(|_| json!({}));
                parts.push(GeminiPart {
                    text: None,
                    function_call: Some(GeminiFunctionCall {
                        id: Some(tc.id.clone()),
                        name: tc.name.clone(),
                        args,
                    }),
                    function_response: None,
                    thought_signature: google_thought_signature(tc).map(str::to_owned),
                    inline_data: None,
                });
            }

            return Self {
                role: Some("model".to_string()),
                parts,
            };
        }

        // Regular message
        let role = match message.role {
            MessageRole::User => "user",
            MessageRole::Assistant => "model",
            MessageRole::System => "user", // System handled separately
        };

        if message.parts.is_empty() {
            parts.push(GeminiPart {
                text: Some(message.content.clone()),
                function_call: None,
                function_response: None,
                thought_signature: None,
                inline_data: None,
            });
        } else {
            parts.extend(message.parts.iter().map(GeminiPart::from_content_part));
        }

        Self {
            role: Some(role.to_string()),
            parts,
        }
    }
}

fn google_function_response(content: &str) -> JsonValue {
    match serde_json::from_str(content) {
        Ok(value @ JsonValue::Object(_)) => value,
        Ok(value) => json!({"result": value}),
        Err(_) => json!({"result": content}),
    }
}

#[derive(Serialize, Deserialize)]
struct GeminiPart {
    #[serde(skip_serializing_if = "Option::is_none")]
    text: Option<String>,
    #[serde(rename = "functionCall", skip_serializing_if = "Option::is_none")]
    function_call: Option<GeminiFunctionCall>,
    #[serde(rename = "functionResponse", skip_serializing_if = "Option::is_none")]
    function_response: Option<GeminiFunctionResponse>,
    #[serde(rename = "thoughtSignature", skip_serializing_if = "Option::is_none")]
    thought_signature: Option<String>,
    #[serde(
        rename = "inlineData",
        skip_serializing_if = "Option::is_none",
        default
    )]
    inline_data: Option<GeminiInlineData>,
}

/// A file's bytes inline in a Gemini part.
#[derive(Serialize, Deserialize)]
struct GeminiInlineData {
    #[serde(rename = "mimeType")]
    mime_type: String,
    data: String,
}

impl GeminiPart {
    /// Maps one content part. Gemini's `fileData` takes only Google-hosted
    /// URIs, so files always go inline; validate_media has already refused
    /// URL data.
    fn from_content_part(part: &ContentPart) -> Self {
        let (text, inline_data) = match part {
            ContentPart::Text(text) => (Some(text.clone()), None),
            ContentPart::File(file) => (
                None,
                Some(GeminiInlineData {
                    mime_type: file.wire_media_type(),
                    data: file.base64().unwrap_or_default(),
                }),
            ),
        };
        Self {
            text,
            function_call: None,
            function_response: None,
            thought_signature: None,
            inline_data,
        }
    }
}

#[derive(Serialize, Deserialize)]
struct GeminiFunctionCall {
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    name: String,
    args: JsonValue,
}

impl GeminiPart {
    fn to_tool_call(&self, response_id: &str, index: usize) -> Option<ToolCall> {
        self.function_call.as_ref().map(|function_call| ToolCall {
            // Gemini functionCall parts may omit IDs. Scope fallback IDs to the
            // response so indexes restarting at zero cannot collide across turns.
            id: function_call
                .id
                .clone()
                .unwrap_or_else(|| format!("call_{response_id}_{index}")),
            name: function_call.name.clone(),
            arguments: function_call.args.to_string(),
            provider_data: self
                .thought_signature
                .as_ref()
                .map(|signature| json!({"google": {"thought_signature": signature}})),
        })
    }
}

fn google_thought_signature(tool_call: &ToolCall) -> Option<&str> {
    tool_call
        .provider_data
        .as_ref()?
        .get("google")?
        .get("thought_signature")?
        .as_str()
}

#[derive(Serialize, Deserialize)]
struct GeminiFunctionResponse {
    name: String,
    response: JsonValue,
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<String>,
}

#[derive(Serialize)]
struct GeminiGenerationConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    temperature: Option<f32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    top_p: Option<f32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_output_tokens: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    response_mime_type: Option<String>,
    #[serde(rename = "responseJsonSchema", skip_serializing_if = "Option::is_none")]
    response_json_schema: Option<JsonValue>,
    #[serde(rename = "thinkingConfig", skip_serializing_if = "Option::is_none")]
    thinking_config: Option<GeminiThinkingConfig>,
}

#[derive(Serialize)]
struct GeminiThinkingConfig {
    #[serde(rename = "thinkingLevel")]
    thinking_level: &'static str,
}

#[derive(Serialize)]
struct GeminiTool {
    function_declarations: Vec<GeminiFunctionDeclaration>,
}

#[derive(Serialize)]
struct GeminiFunctionDeclaration {
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    parameters: Option<JsonValue>,
}

#[derive(Serialize)]
struct GeminiToolConfig {
    function_calling_config: GeminiFunctionCallingConfig,
}

#[derive(Serialize)]
struct GeminiFunctionCallingConfig {
    mode: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    allowed_function_names: Option<Vec<String>>,
}

fn response_mime_type(format: &ResponseFormat) -> Option<String> {
    match format {
        ResponseFormat::Text => None,
        ResponseFormat::Json | ResponseFormat::JsonSchema(_) => {
            Some("application/json".to_string())
        }
    }
}

fn response_json_schema(format: &ResponseFormat) -> Option<JsonValue> {
    match format {
        ResponseFormat::JsonSchema(schema) => Some(schema.schema.clone()),
        _ => None,
    }
}

fn thinking_config(effort: Option<&ReasoningEffort>) -> Option<GeminiThinkingConfig> {
    effort.map(|effort| GeminiThinkingConfig {
        thinking_level: match effort {
            // Gemini has no level that turns thinking off; minimal is closest.
            ReasoningEffort::None | ReasoningEffort::Minimal => "minimal",
            ReasoningEffort::Low => "low",
            ReasoningEffort::Medium => "medium",
            ReasoningEffort::High => "high",
        },
    })
}

fn convert_tools(tools: &[ToolDefinition]) -> SdkResult<Vec<GeminiTool>> {
    if tools.is_empty() {
        return Ok(Vec::new());
    }

    let function_declarations: Vec<GeminiFunctionDeclaration> = tools
        .iter()
        .map(|tool| GeminiFunctionDeclaration {
            name: tool.name.clone(),
            description: tool.description.clone(),
            parameters: tool.parameters.clone(),
        })
        .collect();

    Ok(vec![GeminiTool {
        function_declarations,
    }])
}

fn convert_tool_choice(choice: Option<&ToolChoice>) -> Option<GeminiToolConfig> {
    match choice {
        None => None,
        Some(ToolChoice::Auto) => Some(GeminiToolConfig {
            function_calling_config: GeminiFunctionCallingConfig {
                mode: "AUTO".to_string(),
                allowed_function_names: None,
            },
        }),
        Some(ToolChoice::None) => Some(GeminiToolConfig {
            function_calling_config: GeminiFunctionCallingConfig {
                mode: "NONE".to_string(),
                allowed_function_names: None,
            },
        }),
        Some(ToolChoice::Required) => Some(GeminiToolConfig {
            function_calling_config: GeminiFunctionCallingConfig {
                mode: "ANY".to_string(), // Forces tool use (any tool)
                allowed_function_names: None,
            },
        }),
        Some(ToolChoice::Tool { name }) => Some(GeminiToolConfig {
            function_calling_config: GeminiFunctionCallingConfig {
                mode: "ANY".to_string(),
                allowed_function_names: Some(vec![name.clone()]),
            },
        }),
    }
}

// Response structures

/// Builds the response from Gemini's JSON body. The body itself becomes
/// `raw`, so fields this parser doesn't read, such as the search queries
/// grounding ran, stay available to callers.
fn generate_response_from_body(
    body: JsonValue,
    model: &str,
    response_format: ResponseFormat,
) -> SdkResult<GenerateResponse> {
    let parsed = GeminiResponse::deserialize(&body)
        .map_err(|err| SdkError::Other(anyhow!("failed to parse Google response: {err}")))?;
    let mut response = parsed.into_generate_response(model, response_format)?;
    response.raw = Some(body);
    Ok(response)
}

#[derive(Deserialize)]
struct GeminiResponse {
    candidates: Option<Vec<GeminiCandidate>>,
    #[serde(rename = "usageMetadata")]
    usage_metadata: Option<GeminiUsageMetadata>,
}

fn grounding_usage(
    usage: Option<GeminiUsageMetadata>,
    query_count: usize,
    model: &str,
) -> Option<TokenUsage> {
    // Gemini 2 charges once per grounded prompt. Gemini 3 and newer charge
    // per query, and may omit uncited queries from the response.
    let model = model.rsplit('/').next().unwrap_or(model);
    let web_search_requests = if model.starts_with("gemini-2") {
        u32::from(query_count > 0)
    } else {
        query_count as u32
    };
    match usage {
        Some(u) => Some(TokenUsage {
            prompt_tokens: u.prompt_token_count,
            completion_tokens: u.candidates_token_count,
            total_tokens: u.total_token_count,
            cached_tokens: u.cached_content_token_count,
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

impl GeminiResponse {
    fn into_generate_response(
        self,
        model: &str,
        response_format: ResponseFormat,
    ) -> SdkResult<GenerateResponse> {
        let response_id = uuid::Uuid::new_v4().to_string();
        let mut text = String::new();
        let mut finish_reason = None;
        let mut tool_calls = Vec::new();
        let mut citations = Vec::new();
        let mut queries = std::collections::HashSet::new();

        if let Some(candidates) = &self.candidates {
            if let Some(candidate) = candidates.first() {
                finish_reason = candidate.finish_reason.clone();
                candidate.collect_citations(&mut citations);
                candidate.collect_search_queries(&mut queries);
                if let Some(content) = &candidate.content {
                    for part in &content.parts {
                        if let Some(t) = &part.text {
                            text.push_str(t);
                        }
                        if let Some(tool_call) = part.to_tool_call(&response_id, tool_calls.len()) {
                            tool_calls.push(tool_call);
                        }
                    }
                }
            }
        }

        let object = match &response_format {
            ResponseFormat::Text => None,
            ResponseFormat::Json | ResponseFormat::JsonSchema(_) => Some(parse_json_value(&text)?),
        };

        let usage = grounding_usage(self.usage_metadata, queries.len(), model);

        Ok(GenerateResponse {
            id: response_id,
            model: model.to_string(),
            created: None,
            text,
            usage,
            finish_reason,
            tool_calls: if tool_calls.is_empty() {
                None
            } else {
                Some(tool_calls)
            },
            object,
            citations,
            raw: None,
            metadata: None,
        })
    }
}

#[derive(Deserialize)]
struct GeminiCandidate {
    content: Option<GeminiContentResponse>,
    #[serde(rename = "finishReason")]
    finish_reason: Option<String>,
    /// Present when Google Search grounding ran. In a stream it arrives on
    /// the last chunk.
    #[serde(rename = "groundingMetadata", default)]
    grounding_metadata: Option<GeminiGroundingMetadata>,
}

impl GeminiCandidate {
    fn collect_search_queries(&self, queries: &mut std::collections::HashSet<String>) {
        if let Some(metadata) = &self.grounding_metadata {
            queries.extend(
                metadata
                    .web_search_queries
                    .iter()
                    .filter(|query| !query.trim().is_empty())
                    .cloned(),
            );
        }
    }

    fn collect_citations(&self, citations: &mut Vec<Citation>) {
        let Some(metadata) = &self.grounding_metadata else {
            return;
        };
        // Gemini lists one chunk per cited passage, so a page cited twice
        // shows up twice; keep one entry per page.
        for web in metadata
            .grounding_chunks
            .iter()
            .filter_map(|c| c.web.as_ref())
        {
            if let Some(uri) = &web.uri {
                Citation::push_unique(
                    citations,
                    Citation {
                        url: uri.clone(),
                        title: web.title.clone(),
                        cited_text: None,
                    },
                );
            }
        }
    }
}

#[derive(Deserialize)]
struct GeminiGroundingMetadata {
    #[serde(rename = "groundingChunks", default)]
    grounding_chunks: Vec<GeminiGroundingChunk>,
    #[serde(rename = "webSearchQueries", default)]
    web_search_queries: Vec<String>,
}

#[derive(Deserialize)]
struct GeminiGroundingChunk {
    #[serde(default)]
    web: Option<GeminiWebSource>,
}

/// A grounding source. `uri` is a vertexaisearch.cloud.google.com redirect
/// to the page, and `title` is usually the page's domain.
#[derive(Deserialize)]
struct GeminiWebSource {
    #[serde(default)]
    uri: Option<String>,
    #[serde(default)]
    title: Option<String>,
}

#[derive(Deserialize)]
struct GeminiContentResponse {
    parts: Vec<GeminiPart>,
}

#[derive(Deserialize, Serialize, Clone)]
struct GeminiUsageMetadata {
    #[serde(rename = "promptTokenCount")]
    prompt_token_count: Option<u32>,
    #[serde(rename = "candidatesTokenCount")]
    candidates_token_count: Option<u32>,
    #[serde(rename = "totalTokenCount")]
    total_token_count: Option<u32>,
    /// Tokens served from Gemini context caching. Subset of `promptTokenCount`.
    #[serde(rename = "cachedContentTokenCount", default)]
    cached_content_token_count: Option<u32>,
}

// Streaming response
#[derive(Deserialize)]
struct GeminiStreamResponse {
    candidates: Option<Vec<GeminiCandidate>>,
    #[serde(rename = "usageMetadata")]
    usage_metadata: Option<GeminiUsageMetadata>,
}

fn parse_json_value(text: &str) -> SdkResult<JsonValue> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err(SdkError::Other(anyhow!(
            "expected JSON response but model returned empty content"
        )));
    }

    serde_json::from_str(trimmed)
        .map_err(|err| SdkError::Other(anyhow!("failed to parse JSON response: {err}")))
}

#[derive(Clone)]
struct PartialResponse {
    id: String,
    model: String,
    usage: Option<GeminiUsageMetadata>,
    finish_reason: Option<String>,
    tool_calls: Vec<ToolCall>,
    citations: Vec<Citation>,
    search_queries: std::collections::HashSet<String>,
}

impl PartialResponse {
    fn new(model: String) -> Self {
        Self {
            id: uuid::Uuid::new_v4().to_string(),
            model,
            usage: None,
            finish_reason: None,
            tool_calls: Vec::new(),
            citations: Vec::new(),
            search_queries: Default::default(),
        }
    }

    fn absorb(&mut self, response: GeminiStreamResponse) -> Vec<String> {
        if let Some(usage) = response.usage_metadata {
            self.usage = Some(usage);
        }

        let mut text_parts = Vec::new();
        if let Some(candidates) = response.candidates {
            for candidate in candidates {
                if let Some(reason) = candidate.finish_reason.clone() {
                    self.finish_reason = Some(reason);
                }
                candidate.collect_citations(&mut self.citations);
                candidate.collect_search_queries(&mut self.search_queries);

                if let Some(content) = candidate.content {
                    for part in content.parts {
                        if let Some(tool_call) = part.to_tool_call(&self.id, self.tool_calls.len())
                        {
                            self.tool_calls.push(tool_call);
                        }
                        if let Some(text) = part.text {
                            text_parts.push(text);
                        }
                    }
                }
            }
        }

        text_parts
    }

    fn into_generate_response(
        self,
        text: String,
        response_format: ResponseFormat,
    ) -> SdkResult<GenerateResponse> {
        let object = match &response_format {
            ResponseFormat::Text => None,
            ResponseFormat::Json | ResponseFormat::JsonSchema(_) => {
                if text.trim().is_empty() {
                    None
                } else {
                    Some(parse_json_value(&text)?)
                }
            }
        };

        let usage = grounding_usage(self.usage, self.search_queries.len(), &self.model);

        Ok(GenerateResponse {
            id: self.id,
            model: self.model,
            created: None,
            text,
            usage,
            finish_reason: self.finish_reason,
            tool_calls: if self.tool_calls.is_empty() {
                None
            } else {
                Some(self.tool_calls)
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
    fn file_parts_match_the_shared_fixture() {
        for (name, request, expected) in crate::lm::media::fixtures::request_cases("google") {
            let request = crate::lm::media::prepare_media(
                &request,
                crate::lm::media::MediaProvider::Google,
                "Google",
            )
            .unwrap();
            let body =
                serde_json::to_value(GeminiPayload::from_request(&request).unwrap()).unwrap();
            assert_eq!(body["contents"][0], expected, "{name}");
        }
    }

    #[test]
    fn a_model_is_named_with_google_gemini_or_no_prefix() {
        for model in [
            "google/gemini-2.5-flash",
            "gemini/gemini-2.5-flash",
            "gemini-2.5-flash",
            " gemini/ gemini-2.5-flash ",
        ] {
            assert_eq!(
                normalize_model(model).unwrap(),
                "gemini-2.5-flash",
                "{model}"
            );
        }
        for (model, error) in [
            ("openai/gpt-5-mini", "got `openai`"),
            ("gemini/", "after `gemini/` prefix"),
            ("google/ ", "after `google/` prefix"),
            (" ", "must not be empty"),
        ] {
            let message = normalize_model(model).unwrap_err().to_string();
            assert!(message.contains(error), "{model:?}: {message}");
        }
    }

    #[test]
    fn generate_payload_includes_cached_content_reference() {
        let request = GenerateRequest::new("google/gemini-2.5-flash")
            .user_message("What are the termination clauses?")
            .configure(|config| {
                config.prompt_cache = Some(
                    crate::lm::PromptCacheConfig::enabled().resource("cachedContents/cache_123"),
                );
            });

        let payload = GeminiPayload::from_request(&request).unwrap();
        let value = serde_json::to_value(payload).unwrap();

        assert_eq!(value["cachedContent"], "cachedContents/cache_123");
        assert!(value.get("contents").is_some());
    }

    #[test]
    fn generate_payload_uses_json_schema_and_gemini_thinking_level() {
        let request = GenerateRequest::new("google/gemini-3.6-flash")
            .user_message("Return city facts.")
            .response_format(ResponseFormat::JsonSchema(
                crate::lm::JsonSchemaFormat::new(
                    "city_facts",
                    json!({
                        "type": "object",
                        "properties": {"city": {"type": "string"}},
                        "required": ["city"],
                        "additionalProperties": false
                    }),
                ),
            ))
            .configure(|config| {
                config.reasoning_effort = Some(crate::lm::ReasoningEffort::Minimal);
            });

        let payload = GeminiPayload::from_request(&request).unwrap();
        let value = serde_json::to_value(payload).unwrap();
        let generation_config = &value["generation_config"];

        assert!(generation_config.get("response_schema").is_none());
        assert_eq!(
            generation_config["responseJsonSchema"]["additionalProperties"],
            false
        );
        assert_eq!(
            generation_config["thinkingConfig"]["thinkingLevel"],
            "minimal"
        );
    }

    #[test]
    fn generate_payload_leaves_output_limit_to_gemini_when_unset() {
        let request = GenerateRequest::new("google/gemini-3.5-flash").user_message("Hello");

        let payload = GeminiPayload::from_request(&request).unwrap();
        let value = serde_json::to_value(payload).unwrap();

        assert!(value["generation_config"]
            .get("max_output_tokens")
            .is_none());
    }

    #[test]
    fn generate_payload_sends_explicit_output_limit() {
        let request = GenerateRequest::new("google/gemini-3.5-flash")
            .user_message("Hello")
            .configure(|config| config.max_output_tokens = Some(512));

        let payload = GeminiPayload::from_request(&request).unwrap();
        let value = serde_json::to_value(payload).unwrap();

        assert_eq!(value["generation_config"]["max_output_tokens"], 512);
    }

    #[test]
    fn cached_content_create_payload_uses_models_prefix_and_ttl() {
        let payload = GeminiCachedContentPayload::new(
            "gemini-2.5-flash".to_string(),
            Some("You are a legal analyst.".to_string()),
            vec!["Large stable document".to_string()],
            Some(3600),
        )
        .unwrap();

        let value = serde_json::to_value(payload).unwrap();

        assert_eq!(value["model"], "models/gemini-2.5-flash");
        assert_eq!(value["ttl"], "3600s");
        assert_eq!(
            value["systemInstruction"]["parts"][0]["text"],
            "You are a legal analyst."
        );
        assert_eq!(
            value["contents"][0]["parts"][0]["text"],
            "Large stable document"
        );
    }

    #[test]
    fn non_streaming_response_extracts_function_calls() {
        let fixture = json!({
            "candidates": [{
                "content": {
                    "parts": [
                        {"text": "I'll check."},
                        {
                            "functionCall": {
                                "id": "google-call-123",
                                "name": "lookup_weather",
                                "args": {"city": "San Francisco"}
                            },
                            "thoughtSignature": "opaque-google-signature"
                        }
                    ]
                },
                "finishReason": "STOP"
            }],
            "usageMetadata": {
                "promptTokenCount": 12,
                "candidatesTokenCount": 4,
                "totalTokenCount": 16
            }
        });
        let response: GeminiResponse = serde_json::from_value(fixture).unwrap();

        let response = response
            .into_generate_response("gemini-2.5-flash", ResponseFormat::Text)
            .unwrap();
        let tool_calls = response.tool_calls.unwrap();

        assert_eq!(response.text, "I'll check.");
        assert_eq!(tool_calls.len(), 1);
        assert_eq!(tool_calls[0].id, "google-call-123");
        assert_eq!(tool_calls[0].name, "lookup_weather");
        assert_eq!(tool_calls[0].arguments, r#"{"city":"San Francisco"}"#);
        assert_eq!(
            tool_calls[0].provider_data,
            Some(json!({"google": {"thought_signature": "opaque-google-signature"}}))
        );
    }

    #[test]
    fn non_streaming_synthetic_tool_call_ids_are_scoped_to_response() {
        let fixture = json!({
            "candidates": [{
                "content": {
                    "parts": [
                        {
                            "functionCall": {
                                "name": "lookup_weather",
                                "args": {"city": "San Francisco"}
                            }
                        },
                        {
                            "functionCall": {
                                "name": "lookup_weather",
                                "args": {"city": "Oakland"}
                            }
                        }
                    ]
                },
                "finishReason": "STOP"
            }]
        });
        let parse_response = || {
            serde_json::from_value::<GeminiResponse>(fixture.clone())
                .unwrap()
                .into_generate_response("gemini-2.5-flash", ResponseFormat::Text)
                .unwrap()
        };

        let first = parse_response();
        let second = parse_response();
        let first_tool_calls = first.tool_calls.as_ref().unwrap();
        let second_tool_calls = second.tool_calls.as_ref().unwrap();

        assert_eq!(first_tool_calls[0].id, format!("call_{}_0", first.id));
        assert_eq!(first_tool_calls[1].id, format!("call_{}_1", first.id));
        assert_eq!(second_tool_calls[0].id, format!("call_{}_0", second.id));
        assert_ne!(first_tool_calls[0].id, second_tool_calls[0].id);
    }

    #[test]
    fn google_thought_signature_survives_tool_call_replay() {
        let tool_call = ToolCall {
            id: "call_0".to_string(),
            name: "calculate".to_string(),
            arguments: r#"{"expression":"15 * 23"}"#.to_string(),
            provider_data: Some(
                json!({"google": {"thought_signature": "opaque-google-signature"}}),
            ),
        };
        let request = GenerateRequest::new("google/gemini-3.5-flash-lite")
            .message(Message::assistant_with_tool_calls("", vec![tool_call]))
            .message(Message::tool_result("call_0", "345"));

        let payload = GeminiPayload::from_request(&request).unwrap();
        let value = serde_json::to_value(payload).unwrap();

        assert_eq!(
            value["contents"][0]["parts"][0]["thoughtSignature"],
            "opaque-google-signature"
        );
    }

    #[test]
    fn streaming_response_accumulates_function_calls_in_completed_response() {
        let fixture = json!({
            "candidates": [{
                "content": {
                    "parts": [{
                        "functionCall": {
                            "id": "google-call-456",
                            "name": "calculate",
                            "args": {"expression": "15 * 7"}
                        }
                    }]
                },
                "finishReason": "STOP"
            }],
            "usageMetadata": {
                "promptTokenCount": 10,
                "candidatesTokenCount": 3,
                "totalTokenCount": 13
            }
        });
        let event: GeminiStreamResponse = serde_json::from_value(fixture).unwrap();
        let mut partial = PartialResponse::new("gemini-2.5-flash".to_string());

        let text = partial.absorb(event).join("");
        let response = partial
            .into_generate_response(text, ResponseFormat::Text)
            .unwrap();
        let tool_calls = response.tool_calls.unwrap();

        assert_eq!(tool_calls.len(), 1);
        assert_eq!(tool_calls[0].id, "google-call-456");
        assert_eq!(tool_calls[0].name, "calculate");
        assert_eq!(tool_calls[0].arguments, r#"{"expression":"15 * 7"}"#);
        assert_eq!(response.finish_reason.as_deref(), Some("STOP"));
    }

    #[test]
    fn streaming_synthetic_tool_call_id_uses_completed_response_id() {
        let fixture = json!({
            "candidates": [{
                "content": {
                    "parts": [{
                        "functionCall": {
                            "name": "calculate",
                            "args": {"expression": "15 * 7"}
                        }
                    }]
                },
                "finishReason": "STOP"
            }]
        });
        let event: GeminiStreamResponse = serde_json::from_value(fixture).unwrap();
        let mut partial = PartialResponse::new("gemini-2.5-flash".to_string());

        let text = partial.absorb(event).join("");
        let response = partial
            .into_generate_response(text, ResponseFormat::Text)
            .unwrap();
        let tool_calls = response.tool_calls.as_ref().unwrap();

        assert_eq!(tool_calls[0].id, format!("call_{}_0", response.id));
    }

    fn grounded_candidate() -> JsonValue {
        json!({
            "content": {"parts": [{"text": "Firms like it for billing."}], "role": "model"},
            "finishReason": "STOP",
            "groundingMetadata": {
                "webSearchQueries": ["best CRM for accountants"],
                "groundingChunks": [
                    {"web": {
                        "uri": "https://vertexaisearch.cloud.google.com/grounding-api-redirect/a",
                        "title": "example.com"
                    }},
                    {"web": {
                        "uri": "https://vertexaisearch.cloud.google.com/grounding-api-redirect/b",
                        "title": "example.org"
                    }},
                    {"web": {
                        "uri": "https://vertexaisearch.cloud.google.com/grounding-api-redirect/a",
                        "title": "example.com"
                    }}
                ],
                "groundingSupports": [{
                    "segment": {"startIndex": 0, "endIndex": 26, "text": "Firms like it for billing."},
                    "groundingChunkIndices": [0, 1]
                }]
            }
        })
    }

    fn grounded_citations() -> Vec<Citation> {
        vec![
            Citation {
                url: "https://vertexaisearch.cloud.google.com/grounding-api-redirect/a".to_string(),
                title: Some("example.com".to_string()),
                cited_text: None,
            },
            Citation {
                url: "https://vertexaisearch.cloud.google.com/grounding-api-redirect/b".to_string(),
                title: Some("example.org".to_string()),
                cited_text: None,
            },
        ]
    }

    #[test]
    fn grounded_response_surfaces_sources_and_keeps_provider_body() {
        let body = json!({
            "candidates": [grounded_candidate()],
            "usageMetadata": {"promptTokenCount": 12, "candidatesTokenCount": 4, "totalTokenCount": 16},
            "modelVersion": "gemini-3.5-flash"
        });

        let response =
            generate_response_from_body(body.clone(), "gemini-3.5-flash", ResponseFormat::Text)
                .unwrap();

        assert_eq!(response.usage.as_ref().unwrap().web_search_requests, 1);
        assert_eq!(response.text, "Firms like it for billing.");
        assert_eq!(response.citations, grounded_citations());
        assert_eq!(response.raw, Some(body));
    }

    #[test]
    fn streaming_grounded_response_surfaces_sources_from_last_chunk() {
        let mut partial = PartialResponse::new("gemini-3.5-flash".to_string());
        let first: GeminiStreamResponse = serde_json::from_value(json!({
            "candidates": [{"content": {"parts": [{"text": "Firms like it "}], "role": "model"}, "groundingMetadata": {"webSearchQueries": ["best CRM for accountants", "office billing", ""]}}]
        }))
        .unwrap();
        let mut last_candidate = grounded_candidate();
        last_candidate["content"] = json!({"parts": [{"text": "for billing."}], "role": "model"});
        last_candidate["groundingMetadata"]["webSearchQueries"] =
            json!(["best CRM for accountants", "software reviews"]);
        let last: GeminiStreamResponse =
            serde_json::from_value(json!({"candidates": [last_candidate]})).unwrap();

        let mut text = partial.absorb(first).join("");
        text.push_str(&partial.absorb(last).join(""));
        let response = partial
            .into_generate_response(text, ResponseFormat::Text)
            .unwrap();

        assert_eq!(response.usage.unwrap().web_search_requests, 3);
        assert_eq!(response.text, "Firms like it for billing.");
        assert_eq!(response.citations, grounded_citations());
    }

    #[test]
    fn text_only_response_keeps_tool_calls_empty() {
        let fixture = json!({
            "candidates": [{
                "content": {"parts": [{"text": "No tool needed."}]},
                "finishReason": "STOP"
            }]
        });
        let response: GeminiResponse = serde_json::from_value(fixture).unwrap();

        let response = response
            .into_generate_response("gemini-2.5-flash", ResponseFormat::Text)
            .unwrap();

        assert_eq!(response.text, "No tool needed.");
        assert!(response.tool_calls.is_none());
    }

    #[test]
    fn tool_result_resolves_synthetic_id_back_to_function_name() {
        let request = GenerateRequest::new("google/gemini-2.5-flash")
            .message(Message::assistant_with_tool_calls(
                "",
                vec![ToolCall {
                    id: "call_0".to_string(),
                    name: "calculate".to_string(),
                    arguments: r#"{"expression":"15 * 7"}"#.to_string(),
                    provider_data: None,
                }],
            ))
            .message(Message::tool_result("call_0", r#"{"value":105}"#));

        let payload = GeminiPayload::from_request(&request).unwrap();
        let value = serde_json::to_value(payload).unwrap();

        assert_eq!(
            value["contents"][1]["parts"][0]["functionResponse"]["name"],
            "calculate"
        );
        assert_eq!(
            value["contents"][1]["parts"][0]["functionResponse"]["id"],
            "call_0"
        );
        assert_eq!(
            value["contents"][1]["parts"][0]["functionResponse"]["response"]["value"],
            105
        );
    }

    #[test]
    fn scalar_tool_result_is_wrapped_as_a_google_struct() {
        let request = GenerateRequest::new("google/gemini-3.5-flash-lite")
            .message(Message::assistant_with_tool_calls(
                "",
                vec![ToolCall {
                    id: "call_0".to_string(),
                    name: "calculate".to_string(),
                    arguments: r#"{"expression":"15 * 23"}"#.to_string(),
                    provider_data: None,
                }],
            ))
            .message(Message::tool_result("call_0", "345"));

        let payload = GeminiPayload::from_request(&request).unwrap();
        let value = serde_json::to_value(payload).unwrap();

        assert_eq!(
            value["contents"][1]["parts"][0]["functionResponse"]["response"],
            json!({"result": 345})
        );
    }

    const TEST_KEY: &str = "AIzaTESTKEYshouldNeverAppear";

    fn provider_at(base_url: &str) -> GoogleProvider {
        let mut config = GoogleConfig::new(TEST_KEY).with_base_url(base_url);
        config.retry_config = http::RetryConfig::disabled();
        GoogleProvider::new(config).unwrap()
    }

    /// A base URL nothing listens on, so the request fails at connect time
    /// and reqwest's error carries the request URL.
    fn unreachable_base_url() -> String {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        format!("http://127.0.0.1:{port}")
    }

    #[tokio::test]
    async fn connection_errors_do_not_contain_the_api_key() {
        let provider = provider_at(&unreachable_base_url());

        let generate_err = provider
            .generate(GenerateRequest::new("google/gemini-2.5-flash").user_message("hi"))
            .await
            .unwrap_err();
        let stream_err = match provider
            .stream(GenerateRequest::new("google/gemini-2.5-flash").user_message("hi"))
            .await
        {
            Ok(_) => panic!("stream to an unreachable host should fail"),
            Err(err) => err,
        };
        let cache_err = provider
            .create_cached_content("gemini-2.5-flash", None, vec!["doc".to_string()], None)
            .await
            .unwrap_err();
        let delete_err = provider
            .delete_cached_content("cachedContents/abc")
            .await
            .unwrap_err();

        for err in [generate_err, stream_err, cache_err, delete_err] {
            let shown = format!(
                "{err} | {err:?} | {:?}",
                std::error::Error::source(&err).map(|s| s.to_string())
            );
            assert!(
                !shown.contains(TEST_KEY),
                "API key leaked into error: {shown}"
            );
        }
    }

    #[tokio::test]
    async fn api_key_is_sent_in_a_header_not_the_url() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 16 * 1024];
            let n = socket.read(&mut buf).await.unwrap();
            let body = r#"{"error":{"message":"bad request"}}"#;
            let reply = format!(
                "HTTP/1.1 400 Bad Request\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(reply.as_bytes()).await.unwrap();
            String::from_utf8_lossy(&buf[..n]).to_string()
        });

        let _ = provider_at(&base_url)
            .generate(GenerateRequest::new("google/gemini-2.5-flash").user_message("hi"))
            .await;
        let raw = server.await.unwrap();
        let request_line = raw.lines().next().unwrap_or_default().to_string();

        assert!(
            !request_line.contains(TEST_KEY),
            "API key in request URL: {request_line}"
        );
        assert!(
            raw.lines()
                .any(|line| line.eq_ignore_ascii_case(&format!("x-goog-api-key: {TEST_KEY}"))),
            "x-goog-api-key header missing from request:\n{raw}"
        );
    }

    #[tokio::test]
    async fn failed_request_spans_do_not_contain_the_api_key() {
        use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};

        let exporter = InMemorySpanExporter::default();
        let tracer_provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        opentelemetry::global::set_tracer_provider(tracer_provider.clone());

        // A model name no other test uses, so only this test's spans are checked
        // even if other tests emit spans through the same global provider.
        let marker = "gemini-span-key-check";
        let provider = provider_at(&unreachable_base_url());
        provider
            .generate(GenerateRequest::new(format!("google/{marker}")).user_message("hi"))
            .await
            .unwrap_err();
        if provider
            .stream(GenerateRequest::new(format!("google/{marker}")).user_message("hi"))
            .await
            .is_ok()
        {
            panic!("stream to an unreachable host should fail");
        }
        tracer_provider.force_flush().unwrap();

        let spans: Vec<String> = exporter
            .get_finished_spans()
            .unwrap()
            .iter()
            .map(|span| format!("{span:?}"))
            .filter(|shown| shown.contains(marker))
            .collect();
        assert_eq!(spans.len(), 2, "expected a generate and a stream span");
        for shown in spans {
            assert!(shown.contains("Error"), "span has no error status: {shown}");
            assert!(
                !shown.contains(TEST_KEY),
                "API key leaked into span: {shown}"
            );
        }
    }

    /// Answers one HTTP request per reply, in order, and returns the raw
    /// requests it read.
    fn serve_replies(
        listener: tokio::net::TcpListener,
        replies: Vec<String>,
    ) -> tokio::task::JoinHandle<Vec<String>> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        tokio::spawn(async move {
            let mut seen = Vec::new();
            for reply in replies {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 16 * 1024];
                let n = socket.read(&mut buf).await.unwrap();
                seen.push(String::from_utf8_lossy(&buf[..n]).to_string());
                socket.write_all(reply.as_bytes()).await.unwrap();
            }
            seen
        })
    }

    fn redirect_reply(location: &str) -> String {
        format!(
            "HTTP/1.1 307 Temporary Redirect\r\nlocation: {location}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
        )
    }

    fn bad_request_reply() -> String {
        let body = r#"{"error":{"message":"bad request"}}"#;
        format!(
            "HTTP/1.1 400 Bad Request\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        )
    }

    fn sends_the_key(raw: &str) -> bool {
        raw.lines()
            .any(|line| line.eq_ignore_ascii_case(&format!("x-goog-api-key: {TEST_KEY}")))
    }

    #[tokio::test]
    async fn api_key_is_not_forwarded_on_a_cross_origin_redirect() {
        let origin = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let other = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin_url = format!("http://{}", origin.local_addr().unwrap());
        let other_url = format!("http://{}/elsewhere", other.local_addr().unwrap());

        let origin_server = serve_replies(origin, vec![redirect_reply(&other_url)]);
        let other_server = serve_replies(other, vec![bad_request_reply()]);

        let result = provider_at(&origin_url)
            .generate(GenerateRequest::new("google/gemini-2.5-flash").user_message("hi"))
            .await;

        let first = origin_server.await.unwrap();
        assert!(
            sends_the_key(&first[0]),
            "first request should carry the key"
        );
        // reqwest would have finished the redirected request before generate
        // returned, so a short wait is enough to tell whether one was sent.
        match tokio::time::timeout(Duration::from_millis(500), other_server).await {
            Err(_) => {}
            Ok(seen) => {
                let seen = seen.unwrap();
                assert!(
                    !seen[0].contains(TEST_KEY),
                    "API key forwarded to another origin:\n{}",
                    seen[0]
                );
            }
        }
        // The redirect comes back as an error carrying its own status.
        match result {
            Err(SdkError::LmApiError { status, .. }) => assert_eq!(status, 307),
            other => panic!("expected the 307 as an API error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn same_origin_redirects_are_still_followed() {
        let origin = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin_url = format!("http://{}", origin.local_addr().unwrap());
        let moved = format!("{origin_url}/v1beta/models/gemini-2.5-flash:moved");

        let server = serve_replies(origin, vec![redirect_reply(&moved), bad_request_reply()]);

        let _ = provider_at(&origin_url)
            .generate(GenerateRequest::new("google/gemini-2.5-flash").user_message("hi"))
            .await;

        let seen = server.await.unwrap();
        assert_eq!(seen.len(), 2);
        assert!(
            seen[1].contains(":moved"),
            "redirect not followed:\n{}",
            seen[1]
        );
        assert!(sends_the_key(&seen[1]), "same-origin redirect lost the key");
    }
}
