use std::env;
use std::time::Duration;

use async_trait::async_trait;
use opentelemetry::trace::Span;
use reqwest::Client;

use crate::error::{Result as SdkResult, SdkError};

use super::http;
use super::interface::{
    generate as generate_via_model, stream as stream_via_model, GenerateRequest, GenerateResponse,
    LanguageModel, StreamHandle, StreamRequest,
};
use super::key_source::{self, Route};
use super::media::{prepare_media, MediaProvider};
use super::openai_common::{
    stream_handle_from_response, ChatCompletionPayload, ChatCompletionResponse,
};
use super::telemetry;

const DEFAULT_BASE_URL: &str = "https://api.openai.com/v1";
const DEFAULT_CHAT_PATH: &str = "chat/completions";
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(600); // 10 minutes to match official OpenAI SDK
const DEFAULT_MODEL_PREFIX: &str = "openai_chat";

/// Configuration for OpenAI-compatible chat completion endpoints.
/// This provider uses the legacy Chat Completions API and is primarily for
/// third-party OpenAI-compatible APIs (e.g., Together AI, Groq, etc.).
/// For OpenAI's official API, use `OpenAiProvider` which uses the Responses API.
#[derive(Clone)]
pub struct OpenAiChatConfig {
    pub api_key: String,
    pub base_url: String,
    pub chat_path: String,
    pub auth_scheme: String,
    pub organization: Option<String>,
    pub project: Option<String>,
    pub timeout: Duration,
    pub extra_headers: Vec<(String, String)>,
    pub model_prefix: Option<String>,
    pub retry_config: http::RetryConfig,
}

crate::redact::redacted_debug!(OpenAiChatConfig { base_url, chat_path, auth_scheme, organization, project, timeout, model_prefix, retry_config } secret { api_key, extra_headers });

impl OpenAiChatConfig {
    pub fn new(api_key: impl Into<String>) -> Self {
        Self {
            api_key: api_key.into(),
            base_url: DEFAULT_BASE_URL.to_string(),
            chat_path: DEFAULT_CHAT_PATH.to_string(),
            auth_scheme: "Bearer".to_string(),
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

    pub fn with_chat_path(mut self, chat_path: impl Into<String>) -> Self {
        self.chat_path = chat_path.into();
        self
    }

    pub fn with_auth_scheme(mut self, auth_scheme: impl Into<String>) -> Self {
        self.auth_scheme = auth_scheme.into();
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
        let mut config = OpenAiChatConfig::new(key.api_key());

        if let Ok(base_url) = env::var("OPENAI_BASE_URL") {
            if !base_url.trim().is_empty() {
                config.base_url = base_url;
            }
        }
        key.apply_base_url(&mut config.base_url);

        if let Ok(chat_path) = env::var("OPENAI_CHAT_PATH") {
            if !chat_path.trim().is_empty() {
                config.chat_path = chat_path;
            }
        }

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

/// Provider implementation for OpenAI Chat Completions API.
/// This provider uses the legacy `/v1/chat/completions` endpoint and is primarily
/// intended for third-party OpenAI-compatible APIs.
/// For OpenAI's official API, use `OpenAiProvider` which uses the Responses API.
#[derive(Clone)]
pub struct OpenAiChatProvider {
    http: Client,
    config: OpenAiChatConfig,
}

impl OpenAiChatProvider {
    pub fn new(config: OpenAiChatConfig) -> SdkResult<Self> {
        let http = http::build_http_client(config.timeout)?;

        Ok(Self { http, config })
    }

    pub fn from_env() -> SdkResult<Self> {
        let config = OpenAiChatConfig::from_env()?;
        Self::new(config)
    }

    /// Whether this provider talks to OpenAI's own API. Compatible backends
    /// (Groq, Ollama, Together, ...) use this provider with their own base
    /// URL and don't need OpenAI's strict-schema form.
    fn is_openai_api(&self) -> bool {
        if let Some(provider) = self.broker_provider() {
            return provider == "openai";
        }
        reqwest::Url::parse(&self.config.base_url)
            .is_ok_and(|url| url.host_str() == Some("api.openai.com"))
    }

    /// The provider a credential broker route names, when calls go through
    /// the broker: its host is the broker's, so the host can't say.
    fn broker_provider(&self) -> Option<String> {
        key_source::broker_provider(&self.config.base_url, &self.config.api_key)
    }

    /// A short id for the backend behind this base URL, for errors. The ids
    /// are the ones the Go SDK uses for the same hosts.
    fn provider_id(&self) -> &'static str {
        let broker = self.broker_provider();
        let host = reqwest::Url::parse(&self.config.base_url)
            .ok()
            .and_then(|url| {
                let host = url.host_str()?.to_ascii_lowercase();
                Some(match url.port() {
                    Some(port) => format!("{host}:{port}"),
                    None => host,
                })
            })
            .unwrap_or_default();
        const HOSTS: &[(&str, &str)] = &[
            ("api.openai.com", "openai"),
            ("azure.com", "azure-openai"),
            ("openrouter.ai", "openrouter"),
            ("groq.com", "groq"),
            ("deepseek.com", "deepseek"),
            ("mistral.ai", "mistral"),
            ("together.xyz", "together"),
            ("api.x.ai", "xai"),
            ("moonshot.ai", "moonshot"),
            ("fireworks.ai", "fireworks"),
            ("baseten.co", "baseten"),
            ("huggingface.co", "huggingface"),
            ("lepton.ai", "lepton"),
            ("localhost:11434", "ollama"),
        ];
        if let Some(provider) = broker {
            return HOSTS
                .iter()
                .find(|(_, id)| *id == provider)
                .map(|(_, id)| *id)
                .unwrap_or("openai-compatible");
        }
        HOSTS
            .iter()
            .find(|(suffix, _)| host == *suffix || host.ends_with(&format!(".{suffix}")))
            .map(|(_, id)| *id)
            .unwrap_or("openai-compatible")
    }

    /// Only OpenAI's own API takes file parts here; compatible backends
    /// differ too much to send them blind.
    fn media_provider(&self) -> MediaProvider {
        if self.is_openai_api() {
            MediaProvider::OpenAiChat
        } else {
            MediaProvider::Unsupported
        }
    }

    fn request(&self, api_key: &str) -> reqwest::RequestBuilder {
        let base = self.config.base_url.trim_end_matches('/');
        let path = self.config.chat_path.trim_start_matches('/');
        let url = format!("{base}/{path}");

        let mut builder = self
            .http
            .post(url)
            .header(
                "Authorization",
                format!("{} {api_key}", self.config.auth_scheme),
            )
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
                message: "model id must not be empty for OpenAI Chat requests".to_string(),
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

    pub async fn generate(&self, request: GenerateRequest) -> SdkResult<GenerateResponse> {
        generate_via_model(self, request).await
    }

    pub async fn stream(&self, request: StreamRequest) -> SdkResult<StreamHandle> {
        stream_via_model(self, request).await
    }
}

#[async_trait]
impl LanguageModel for OpenAiChatProvider {
    async fn generate(&self, request: GenerateRequest) -> SdkResult<GenerateResponse> {
        // Create OpenTelemetry span for this LLM call as child of the current execution span
        let mut span = telemetry::create_gen_ai_span(
            "openai_chat",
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

        // Track request start time for latency measurement
        let start = std::time::Instant::now();

        // Execute the actual API call (span is already linked to parent via create_gen_ai_span)
        let result: SdkResult<GenerateResponse> = async {
            validate_request(&request)?;
            let request = prepare_media(&request, self.media_provider(), self.provider_id())?;
            let model = self.normalize_model(&request.model)?;
            let mut payload = ChatCompletionPayload::from_request(&request, model, false);
            if self.is_openai_api() {
                payload = payload.with_openai_strict_schemas();
            }

            let api_key = key_source::resolve(&self.config.api_key).await?;
            let response = http::send_with_retry(
                || self.request(&api_key).json(&payload),
                &self.config.retry_config,
                "openai_chat",
                request.config.timeout,
            )
            .await?;

            let metadata = http::extract_metadata(&response);
            let parsed: ChatCompletionResponse = response
                .json()
                .await
                .map_err(|err| http::classify_reqwest_error(err, "openai_chat"))?;

            let mut result =
                parsed.into_generate_response(request.config.response_format.clone())?;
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
        let mut span = telemetry::create_gen_ai_span(
            "openai_chat",
            &request.model,
            request.otel_context.clone(),
        );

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

        // Execute the actual streaming API call (span is already linked to parent via create_gen_ai_span)
        let result = async {
            validate_request(&request)?;
            let request = prepare_media(&request, self.media_provider(), self.provider_id())?;
            let model = self.normalize_model(&request.model)?;
            let mut payload = ChatCompletionPayload::from_request(&request, model, true);
            if self.is_openai_api() {
                payload = payload.with_openai_strict_schemas();
            }

            let api_key = key_source::resolve(&self.config.api_key).await?;
            let response = http::send_with_retry(
                || {
                    self.request(&api_key)
                        .header("Accept", "text/event-stream")
                        .json(&payload)
                },
                &self.config.retry_config,
                "openai_chat",
                request.config.timeout,
            )
            .await?;
            stream_handle_from_response(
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

fn validate_request(request: &GenerateRequest) -> SdkResult<()> {
    if request.system_prompt.is_none() && request.messages.is_empty() {
        return Err(SdkError::Configuration {
            message: "at least a system prompt or one message is required for OpenAI Chat requests"
                .to_string(),
            field: None,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn provider_id_names_the_backend_like_the_go_sdk() {
        for (base_url, id) in [
            ("https://api.openai.com", "openai"),
            ("https://api.groq.com/openai", "groq"),
            ("https://my-resource.openai.azure.com", "azure-openai"),
            ("http://localhost:11434", "ollama"),
            ("https://api.openai.com.example.net", "openai-compatible"),
            ("https://llm.internal.example", "openai-compatible"),
        ] {
            let mut config = OpenAiChatConfig::new("key");
            config.base_url = base_url.to_string();
            let provider = OpenAiChatProvider::new(config).unwrap();
            assert_eq!(provider.provider_id(), id, "{base_url}");
        }
    }

    #[test]
    fn file_parts_match_the_shared_fixture() {
        for (name, request, expected) in crate::lm::media::fixtures::request_cases("openai_chat") {
            let request = crate::lm::media::prepare_media(
                &request,
                crate::lm::media::MediaProvider::OpenAiChat,
                "OpenAI",
            )
            .unwrap();
            let payload = crate::lm::openai_common::ChatCompletionPayload::from_request(
                &request,
                request.model.clone(),
                false,
            );
            let body = serde_json::to_value(payload).unwrap();
            assert_eq!(body["messages"][0], expected, "{name}");
        }
    }

    #[test]
    fn only_openai_itself_gets_the_strict_schema_rewrite() {
        for (base_url, expected) in [
            ("https://api.openai.com/v1", true),
            ("https://api.openai.com/v1/", true),
            ("https://api.groq.com/openai/v1", false),
            ("https://api.together.xyz/v1", false),
            ("http://localhost:11434/v1", false),
            ("not a url", false),
        ] {
            let provider =
                OpenAiChatProvider::new(OpenAiChatConfig::new("key").with_base_url(base_url))
                    .unwrap();
            assert_eq!(provider.is_openai_api(), expected, "{base_url}");
        }
    }

    #[test]
    fn the_credential_brokers_openai_route_keeps_openai_behavior() {
        let broker = |base_url: &str| {
            OpenAiChatProvider::new(
                OpenAiChatConfig::new(key_source::BROKER_KEY).with_base_url(base_url),
            )
            .unwrap()
        };

        let openai = broker("https://credentials.agnt5.test/c/openai/v1");
        assert!(openai.is_openai_api());
        assert_eq!(openai.provider_id(), "openai");
        assert!(matches!(openai.media_provider(), MediaProvider::OpenAiChat));

        let groq = broker("https://credentials.agnt5.test/c/groq/v1");
        assert!(!groq.is_openai_api());
        assert_eq!(groq.provider_id(), "groq");

        // The route alone means nothing without broker mode: a real key at a
        // look-alike path is an ordinary compatible backend.
        let lookalike = OpenAiChatProvider::new(
            OpenAiChatConfig::new("sk-own").with_base_url("https://proxy.example/c/openai/v1"),
        )
        .unwrap();
        assert!(!lookalike.is_openai_api());
        assert_eq!(lookalike.provider_id(), "openai-compatible");
    }
}
