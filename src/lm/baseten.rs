use std::env;

use async_trait::async_trait;

use crate::error::{Result as SdkResult, SdkError};

use super::interface::{
    GenerateRequest, GenerateResponse, LanguageModel, StreamHandle, StreamRequest,
};
use super::openai_chat::{OpenAiChatConfig, OpenAiChatProvider};

const DEFAULT_BASE_URL: &str = "https://inference.baseten.co/v1";
const MODEL_PREFIX: &str = "baseten";

#[derive(Clone)]
pub struct BasetenConfig {
    pub api_key: String,
    pub base_url: String,
    pub auth_scheme: String,
}

crate::redact::redacted_debug!(BasetenConfig { base_url, auth_scheme } secret { api_key });

impl BasetenConfig {
    pub fn new(api_key: impl Into<String>) -> Self {
        Self {
            api_key: api_key.into(),
            base_url: DEFAULT_BASE_URL.to_string(),
            auth_scheme: "Api-Key".to_string(),
        }
    }

    pub fn with_base_url(mut self, base_url: impl Into<String>) -> Self {
        self.base_url = base_url.into();
        self
    }

    pub fn with_auth_scheme(mut self, auth_scheme: impl Into<String>) -> Self {
        self.auth_scheme = auth_scheme.into();
        self
    }

    pub fn from_env() -> SdkResult<Self> {
        let api_key = env::var("BASETEN_API_KEY").map_err(|_| SdkError::Configuration {
            message: "BASETEN_API_KEY must be set".to_string(),
            field: Some("BASETEN_API_KEY".to_string()),
        })?;

        let mut config = BasetenConfig::new(api_key);

        if let Ok(base) = env::var("BASETEN_BASE_URL") {
            if !base.trim().is_empty() {
                config.base_url = base;
            }
        }

        if let Ok(auth_scheme) = env::var("BASETEN_AUTH_SCHEME") {
            if !auth_scheme.trim().is_empty() {
                config.auth_scheme = auth_scheme;
            }
        }

        Ok(config)
    }
}

#[derive(Clone)]
pub struct BasetenProvider {
    inner: OpenAiChatProvider,
}

impl BasetenProvider {
    pub fn new(config: BasetenConfig) -> SdkResult<Self> {
        let inner_config = OpenAiChatConfig::new(config.api_key)
            .with_base_url(config.base_url)
            .with_auth_scheme(config.auth_scheme)
            .with_model_prefix(Some(MODEL_PREFIX));

        let inner = OpenAiChatProvider::new(inner_config)?;
        Ok(Self { inner })
    }

    pub fn from_env() -> SdkResult<Self> {
        let config = BasetenConfig::from_env()?;
        Self::new(config)
    }

    pub async fn generate(&self, request: GenerateRequest) -> SdkResult<GenerateResponse> {
        self.inner.generate(request).await
    }

    pub async fn stream(&self, request: StreamRequest) -> SdkResult<StreamHandle> {
        self.inner.stream(request).await
    }
}

#[async_trait]
impl LanguageModel for BasetenProvider {
    async fn generate(&self, request: GenerateRequest) -> SdkResult<GenerateResponse> {
        self.inner.generate(request).await
    }

    async fn stream(&self, request: StreamRequest) -> SdkResult<StreamHandle> {
        self.inner.stream(request).await
    }
}
