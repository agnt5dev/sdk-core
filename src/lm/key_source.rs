//! Where a model provider's key comes from.
//!
//! Usually it is the provider's own variable, such as `ANTHROPIC_API_KEY`. A
//! worker AGNT5 runs for a project whose model keys are brokered has no key at
//! all: its environment says `AGNT5_MODEL_KEYS=broker` and names the credential
//! broker, and each model call goes to the broker with the worker's own
//! short-lived token where the key would go. The broker checks that token and
//! adds the project's current key, so a key replaced in Studio takes effect
//! without a deploy and never sits in the worker.

use std::borrow::Cow;

use crate::error::{Result, SdkError};
use crate::hosted_worker_identity::{self, HostedWorkloadIdentity};

pub(crate) const MODEL_KEYS_ENV: &str = "AGNT5_MODEL_KEYS";
pub(crate) const CREDENTIAL_BROKER_URL_ENV: &str = "AGNT5_CREDENTIAL_BROKER_URL";

/// Stands in for a provider key when calls go through the credential broker.
///
/// The public provider configs hold their key as a plain string, so broker
/// mode keeps that shape: `from_env()` puts this marker there, and the request
/// path swaps it for the worker's current token on every call. Nothing sends
/// the marker itself anywhere.
pub(crate) const BROKER_KEY: &str = "agnt5-credential-broker:worker-token";

/// How the broker's route for a provider is shaped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Route {
    /// The provider's own API, whose client adds the version path itself
    /// (Anthropic's `/v1/messages`, Google's `/v1beta/...`).
    Native,
    /// An OpenAI-style API, whose base URL ends in `/v1`.
    OpenAiStyle,
}

/// A provider's key as the environment gives it.
#[derive(Clone, PartialEq, Eq)]
pub(crate) enum EnvKey {
    Key(String),
    Broker { base_url: String },
}

// Hand-written so a key never reaches a log through `{:?}`.
impl std::fmt::Debug for EnvKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            EnvKey::Key(_) => f.write_str("Key(<redacted>)"),
            EnvKey::Broker { base_url } => f
                .debug_struct("Broker")
                .field("base_url", base_url)
                .finish(),
        }
    }
}

impl EnvKey {
    /// The string to put in the provider config's key field.
    pub(crate) fn api_key(&self) -> String {
        match self {
            EnvKey::Key(key) => key.clone(),
            EnvKey::Broker { .. } => BROKER_KEY.to_string(),
        }
    }

    /// In broker mode the broker's route replaces any base URL, including one
    /// the environment set: the worker's token must only ever go to the broker.
    pub(crate) fn apply_base_url(&self, base_url: &mut String) {
        if let EnvKey::Broker { base_url: broker } = self {
            *base_url = broker.clone();
        }
    }
}

/// Read a provider's key, or broker mode, from the process environment.
pub(crate) fn from_env(provider: &str, key_vars: &[&str], route: Route) -> Result<EnvKey> {
    from_lookup(|name| std::env::var(name).ok(), provider, key_vars, route)
}

/// A key in the environment always wins. Without one, broker mode applies
/// when the environment asks for it and names the broker. Otherwise the
/// provider's usual "must be set" error stands.
pub(crate) fn from_lookup(
    lookup: impl Fn(&str) -> Option<String>,
    provider: &str,
    key_vars: &[&str],
    route: Route,
) -> Result<EnvKey> {
    let set: Vec<String> = key_vars.iter().filter_map(|name| lookup(name)).collect();
    if let Some(key) = set.iter().find(|key| !key.trim().is_empty()) {
        return Ok(EnvKey::Key(key.clone()));
    }
    if let Some(base_url) = broker_base_url(&lookup, provider, route) {
        return Ok(EnvKey::Broker { base_url });
    }
    // A variable set but empty keeps today's behavior: the provider is built
    // and the provider refuses the call.
    if let Some(key) = set.into_iter().next() {
        return Ok(EnvKey::Key(key));
    }
    let first = key_vars.first().copied().unwrap_or_default();
    Err(SdkError::Configuration {
        message: format!("{} must be set", key_vars.join(" or ")),
        field: Some(first.to_string()),
    })
}

fn broker_base_url(
    lookup: &impl Fn(&str) -> Option<String>,
    provider: &str,
    route: Route,
) -> Option<String> {
    let mode = lookup(MODEL_KEYS_ENV)?;
    if !mode.trim().eq_ignore_ascii_case("broker") {
        return None;
    }
    let broker = lookup(CREDENTIAL_BROKER_URL_ENV)?;
    let broker = broker.trim().trim_end_matches('/');
    if broker.is_empty() {
        return None;
    }
    Some(match route {
        Route::Native => format!("{broker}/c/{provider}"),
        Route::OpenAiStyle => format!("{broker}/c/{provider}/v1"),
    })
}

/// The provider a broker route names (`{broker}/c/{provider}/...`), when the
/// config is in broker mode.
pub(crate) fn broker_provider(base_url: &str, api_key: &str) -> Option<String> {
    if api_key != BROKER_KEY {
        return None;
    }
    let url = reqwest::Url::parse(base_url).ok()?;
    let mut segments = url.path_segments()?;
    (segments.next()? == "c")
        .then(|| segments.next())
        .flatten()
        .filter(|provider| !provider.is_empty())
        .map(str::to_string)
}

/// The key to send on this request: the configured key, or in broker mode the
/// worker's current credentials token, read fresh so a rotated token is used.
pub(crate) async fn resolve(configured: &str) -> Result<Cow<'_, str>> {
    if configured != BROKER_KEY {
        return Ok(Cow::Borrowed(configured));
    }
    broker_token().await.map(Cow::Owned)
}

async fn broker_token() -> Result<String> {
    #[cfg(test)]
    if let Some(token) = test_token::get() {
        return Ok(token);
    }
    let identity = HostedWorkloadIdentity::from_lookup(|name| std::env::var(name).ok())
        .ok_or_else(|| SdkError::Configuration {
            message: format!(
                "{MODEL_KEYS_ENV}=broker, but this worker has no AGNT5 workload identity to show the credential broker"
            ),
            field: Some(MODEL_KEYS_ENV.to_string()),
        })?;
    hosted_worker_identity::credentials_token(identity).await
}

/// Lets provider tests stand in for the workload broker.
#[cfg(test)]
pub(crate) mod test_token {
    use std::sync::Mutex;

    static TOKEN: Mutex<Option<String>> = Mutex::new(None);

    pub(crate) fn set(token: &str) {
        *TOKEN.lock().unwrap() = Some(token.to_string());
    }

    pub(super) fn get() -> Option<String> {
        TOKEN.lock().unwrap().clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env(pairs: &'static [(&'static str, &'static str)]) -> impl Fn(&str) -> Option<String> {
        move |name| {
            pairs
                .iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| value.to_string())
        }
    }

    const BROKER: &[(&str, &str)] = &[
        (MODEL_KEYS_ENV, "broker"),
        (CREDENTIAL_BROKER_URL_ENV, "https://credentials.agnt5.test/"),
    ];

    #[test]
    fn broker_mode_routes_each_provider_through_the_broker() {
        let key = from_lookup(
            env(BROKER),
            "anthropic",
            &["ANTHROPIC_API_KEY"],
            Route::Native,
        )
        .unwrap();
        assert_eq!(
            key,
            EnvKey::Broker {
                base_url: "https://credentials.agnt5.test/c/anthropic".into()
            }
        );
        assert_eq!(key.api_key(), BROKER_KEY);

        let key = from_lookup(env(BROKER), "groq", &["GROQ_API_KEY"], Route::OpenAiStyle).unwrap();
        assert_eq!(
            key,
            EnvKey::Broker {
                base_url: "https://credentials.agnt5.test/c/groq/v1".into()
            }
        );
    }

    #[test]
    fn a_key_in_the_environment_always_wins() {
        const WITH_KEY: &[(&str, &str)] = &[
            (MODEL_KEYS_ENV, "broker"),
            (CREDENTIAL_BROKER_URL_ENV, "https://credentials.agnt5.test"),
            ("GEMINI_API_KEY", "own-key"),
        ];
        let key = from_lookup(
            env(WITH_KEY),
            "google",
            &["GOOGLE_API_KEY", "GEMINI_API_KEY"],
            Route::Native,
        )
        .unwrap();
        assert_eq!(key, EnvKey::Key("own-key".into()));
        let mut base = "https://example.test".to_string();
        key.apply_base_url(&mut base);
        assert_eq!(base, "https://example.test");
    }

    #[test]
    fn broker_mode_needs_both_the_mode_and_the_broker() {
        for pairs in [
            &[(MODEL_KEYS_ENV, "broker")][..],
            &[(CREDENTIAL_BROKER_URL_ENV, "https://credentials.agnt5.test")][..],
            &[
                (MODEL_KEYS_ENV, "direct"),
                (CREDENTIAL_BROKER_URL_ENV, "https://b.test"),
            ][..],
            &[
                (MODEL_KEYS_ENV, "broker"),
                (CREDENTIAL_BROKER_URL_ENV, "  "),
            ][..],
        ] {
            let pairs: &'static [(&'static str, &'static str)] =
                Box::leak(pairs.to_vec().into_boxed_slice());
            let err = from_lookup(
                env(pairs),
                "openai",
                &["OPENAI_API_KEY"],
                Route::OpenAiStyle,
            )
            .unwrap_err();
            assert!(
                err.to_string().contains("OPENAI_API_KEY must be set"),
                "{err}"
            );
        }
    }

    #[test]
    fn an_empty_key_keeps_todays_behavior_outside_broker_mode() {
        let key = from_lookup(
            env(&[("OPENAI_API_KEY", "")]),
            "openai",
            &["OPENAI_API_KEY"],
            Route::OpenAiStyle,
        )
        .unwrap();
        assert_eq!(key, EnvKey::Key(String::new()));
        let key = from_lookup(
            env(&[
                ("OPENAI_API_KEY", ""),
                (MODEL_KEYS_ENV, "broker"),
                (CREDENTIAL_BROKER_URL_ENV, "https://b.test"),
            ]),
            "openai",
            &["OPENAI_API_KEY"],
            Route::OpenAiStyle,
        )
        .unwrap();
        assert!(matches!(key, EnvKey::Broker { .. }));
    }

    #[test]
    fn broker_mode_replaces_a_base_url_from_the_environment() {
        let key = from_lookup(
            env(BROKER),
            "openai",
            &["OPENAI_API_KEY"],
            Route::OpenAiStyle,
        )
        .unwrap();
        let mut base = "https://my-proxy.example".to_string();
        key.apply_base_url(&mut base);
        assert_eq!(base, "https://credentials.agnt5.test/c/openai/v1");
    }

    #[tokio::test]
    async fn resolve_passes_a_real_key_through_untouched() {
        assert_eq!(resolve("sk-own").await.unwrap(), "sk-own");
    }
}

/// Each provider family, in broker mode, sends the worker's token to the
/// broker's route for it, and never the stand-in marker.
#[cfg(test)]
mod broker_requests {
    use super::{test_token, BROKER_KEY};
    use crate::lm::{
        AnthropicConfig, AnthropicProvider, Embedder, GenerateRequest, GoogleConfig,
        GoogleProvider, GroqConfig, GroqProvider, OpenAiConfig, OpenAiEmbedder,
        OpenAiEmbedderConfig, OpenAiProvider,
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    const WORKER_TOKEN: &str = "worker-credentials-jwt";

    /// A one-request server that refuses the call and hands back what it got.
    async fn stub() -> (String, tokio::task::JoinHandle<String>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 64 * 1024];
            let n = socket.read(&mut buf).await.unwrap();
            let body = r#"{"error":{"message":"refused by the test"}}"#;
            let reply = format!(
                "HTTP/1.1 400 Bad Request\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(reply.as_bytes()).await.unwrap();
            String::from_utf8_lossy(&buf[..n]).to_string()
        });
        (base, server)
    }

    fn assert_sent(raw: &str, path: &str, header: &str) {
        let request_line = raw.lines().next().unwrap_or_default();
        assert!(
            request_line.starts_with(&format!("POST {path}")),
            "request line {request_line:?}, want POST {path}"
        );
        assert!(
            raw.lines().any(|line| line.eq_ignore_ascii_case(header)),
            "header {header:?} missing from:\n{raw}"
        );
        assert!(!raw.contains(BROKER_KEY), "the marker was sent:\n{raw}");
    }

    #[tokio::test]
    async fn anthropic_sends_the_worker_token_to_the_broker() {
        test_token::set(WORKER_TOKEN);
        let (base, server) = stub().await;
        let provider = AnthropicProvider::new(
            AnthropicConfig::new(BROKER_KEY).with_base_url(format!("{base}/c/anthropic")),
        )
        .unwrap();
        let _ = provider
            .generate(GenerateRequest::new("anthropic/claude-sonnet-4-5").user_message("hi"))
            .await;
        assert_sent(
            &server.await.unwrap(),
            "/c/anthropic/v1/messages",
            &format!("x-api-key: {WORKER_TOKEN}"),
        );
    }

    #[tokio::test]
    async fn openai_sends_the_worker_token_to_the_broker() {
        test_token::set(WORKER_TOKEN);
        let (base, server) = stub().await;
        let provider = OpenAiProvider::new(
            OpenAiConfig::new(BROKER_KEY).with_base_url(format!("{base}/c/openai/v1")),
        )
        .unwrap();
        let _ = provider
            .generate(GenerateRequest::new("openai/gpt-4.1-mini").user_message("hi"))
            .await;
        assert_sent(
            &server.await.unwrap(),
            "/c/openai/v1/responses",
            &format!("authorization: Bearer {WORKER_TOKEN}"),
        );
    }

    #[tokio::test]
    async fn the_embedder_sends_the_worker_token_to_the_broker() {
        test_token::set(WORKER_TOKEN);
        let (base, server) = stub().await;
        let embedder = OpenAiEmbedder::new(
            OpenAiEmbedderConfig::new(BROKER_KEY).with_base_url(format!("{base}/c/openai/v1")),
        )
        .unwrap();
        let _ = embedder.embed("hi").await;
        assert_sent(
            &server.await.unwrap(),
            "/c/openai/v1/embeddings",
            &format!("authorization: Bearer {WORKER_TOKEN}"),
        );
    }

    #[tokio::test]
    async fn openai_compatible_providers_send_the_worker_token_to_the_broker() {
        test_token::set(WORKER_TOKEN);
        let (base, server) = stub().await;
        let provider = GroqProvider::new(
            GroqConfig::new(BROKER_KEY).with_base_url(format!("{base}/c/groq/v1")),
        )
        .unwrap();
        let _ = provider
            .generate(GenerateRequest::new("groq/llama-3.1-8b-instant").user_message("hi"))
            .await;
        assert_sent(
            &server.await.unwrap(),
            "/c/groq/v1/chat/completions",
            &format!("authorization: Bearer {WORKER_TOKEN}"),
        );
    }

    #[tokio::test]
    async fn google_sends_the_worker_token_to_the_broker() {
        test_token::set(WORKER_TOKEN);
        let (base, server) = stub().await;
        let provider = GoogleProvider::new(
            GoogleConfig::new(BROKER_KEY).with_base_url(format!("{base}/c/google")),
        )
        .unwrap();
        let _ = provider
            .generate(GenerateRequest::new("google/gemini-2.5-flash").user_message("hi"))
            .await;
        assert_sent(
            &server.await.unwrap(),
            "/c/google/",
            &format!("x-goog-api-key: {WORKER_TOKEN}"),
        );
    }
}
