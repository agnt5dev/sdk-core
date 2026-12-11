//! `Debug` output that leaves credentials out.
//!
//! Config and request types are printed with `{:?}` in logs, panics and
//! error messages. A derived `Debug` would print API keys, tokens and private
//! keys with them, so types that hold one implement `Debug` through
//! [`redacted_debug!`], which prints every other field as usual.

use std::collections::HashMap;
use std::fmt;

const REDACTED: &str = "<redacted>";

/// A value whose `Debug` output hides what it holds.
///
/// Empty strings still print as `""`, so a missing key stays visible when
/// debugging configuration.
pub(crate) trait RedactDebug {
    fn fmt_redacted(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result;
}

impl RedactDebug for String {
    fn fmt_redacted(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.is_empty() {
            f.write_str("\"\"")
        } else {
            f.write_str(REDACTED)
        }
    }
}

impl<T: RedactDebug> RedactDebug for Option<T> {
    fn fmt_redacted(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Some(value) => f.debug_tuple("Some").field(&Redacted(value)).finish(),
            None => f.write_str("None"),
        }
    }
}

/// Environment variables and headers: names stay visible, values do not.
impl RedactDebug for HashMap<String, String> {
    fn fmt_redacted(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut names: Vec<&String> = self.keys().collect();
        names.sort();
        f.debug_map()
            .entries(names.into_iter().map(|name| (name, Redacted(&self[name]))))
            .finish()
    }
}

impl RedactDebug for Vec<(String, String)> {
    fn fmt_redacted(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list()
            .entries(self.iter().map(|(name, value)| (name, Redacted(value))))
            .finish()
    }
}

/// Wraps a reference so `Debug` prints it through [`RedactDebug`].
pub(crate) struct Redacted<'a, T: RedactDebug>(pub(crate) &'a T);

impl<T: RedactDebug> fmt::Debug for Redacted<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt_redacted(f)
    }
}

/// Implement `Debug` for a struct, printing the `secret` fields redacted.
///
/// Every field must be listed: the impl destructures the struct, so a new
/// field fails to compile until someone decides whether it is a secret.
macro_rules! redacted_debug {
    ($ty:ident $(<$lt:lifetime>)? { $($field:ident),* $(,)? } secret { $($secret:ident),* $(,)? }) => {
        impl $(<$lt>)? ::std::fmt::Debug for $ty $(<$lt>)? {
            fn fmt(&self, f: &mut ::std::fmt::Formatter<'_>) -> ::std::fmt::Result {
                let $ty { $($field,)* $($secret,)* } = self;
                f.debug_struct(stringify!($ty))
                    $(.field(stringify!($field), $field))*
                    $(.field(stringify!($secret), &$crate::redact::Redacted($secret)))*
                    .finish()
            }
        }
    };
}
pub(crate) use redacted_debug;

#[cfg(test)]
mod tests {
    use crate::lm;
    use crate::mcp::{SseConfig, StdioConfig, StreamableHttpConfig};

    const SECRET: &str = "sk-test-SECRETVALUE";

    fn assert_hidden(what: &str, shown: String) {
        assert!(!shown.contains(SECRET), "{what} printed a secret: {shown}");
    }

    #[test]
    fn lm_configs_hide_api_keys() {
        assert_hidden("Google", format!("{:?}", lm::GoogleConfig::new(SECRET)));
        assert_hidden(
            "Anthropic",
            format!("{:?}", lm::AnthropicConfig::new(SECRET)),
        );
        assert_hidden("OpenAI", format!("{:?}", lm::OpenAiConfig::new(SECRET)));
        assert_hidden(
            "OpenAI chat",
            format!("{:?}", lm::OpenAiChatConfig::new(SECRET)),
        );
        assert_hidden(
            "Azure",
            format!("{:?}", lm::AzureOpenAiConfig::new(SECRET, "https://x")),
        );
        assert_hidden("Groq", format!("{:?}", lm::GroqConfig::new(SECRET)));
        assert_hidden("Mistral", format!("{:?}", lm::MistralConfig::new(SECRET)));
        assert_hidden("DeepSeek", format!("{:?}", lm::DeepSeekConfig::new(SECRET)));
        assert_hidden("xAI", format!("{:?}", lm::XaiConfig::new(SECRET)));
        assert_hidden(
            "OpenRouter",
            format!("{:?}", lm::OpenRouterConfig::new(SECRET)),
        );
        assert_hidden(
            "Lepton",
            format!("{:?}", lm::LeptonConfig::new(SECRET, "https://x")),
        );
        assert_hidden(
            "HuggingFace",
            format!("{:?}", lm::HuggingFaceConfig::new(SECRET)),
        );
        assert_hidden("Moonshot", format!("{:?}", lm::MoonshotConfig::new(SECRET)));
        assert_hidden(
            "Fireworks",
            format!("{:?}", lm::FireworksConfig::new(SECRET)),
        );
        assert_hidden("Baseten", format!("{:?}", lm::BasetenConfig::new(SECRET)));
        assert_hidden("Together", format!("{:?}", lm::TogetherConfig::new(SECRET)));
        assert_hidden(
            "OpenAI embedder",
            format!("{:?}", lm::OpenAiEmbedderConfig::new(SECRET)),
        );
        let mut ollama = lm::OllamaConfig::new();
        ollama.api_key = Some(SECRET.to_string());
        assert_hidden("Ollama", format!("{ollama:?}"));
    }

    #[test]
    fn openai_extra_headers_hide_values() {
        let mut config = lm::OpenAiConfig::new("");
        config.extra_headers = vec![("Authorization".to_string(), SECRET.to_string())];
        let shown = format!("{config:?}");
        assert_hidden("OpenAI extra headers", shown.clone());
        assert!(
            shown.contains("Authorization"),
            "header name hidden: {shown}"
        );
        assert!(
            shown.contains("api_key: \"\""),
            "empty key not shown: {shown}"
        );
    }

    #[test]
    fn mcp_configs_hide_env_and_header_values() {
        let stdio = StdioConfig::new("npx", vec![]).with_env("GITHUB_TOKEN", SECRET);
        let shown = format!("{stdio:?}");
        assert_hidden("MCP stdio", shown.clone());
        assert!(shown.contains("GITHUB_TOKEN"), "env name hidden: {shown}");

        assert_hidden(
            "MCP SSE",
            format!("{:?}", SseConfig::new("https://x").with_api_key(SECRET)),
        );
        assert_hidden(
            "MCP streamable HTTP",
            format!(
                "{:?}",
                StreamableHttpConfig::new("https://x").with_header("Authorization", SECRET)
            ),
        );
    }

    #[test]
    fn sandbox_git_requests_hide_credentials() {
        let clone: crate::sandbox::GitCloneRequest = serde_json::from_value(serde_json::json!({
            "url": "https://example.com/repo.git",
            "password": SECRET,
            "ssh_key": SECRET,
        }))
        .unwrap();
        assert_hidden("git clone", format!("{clone:?}"));

        let push: crate::sandbox::GitPushRequest = serde_json::from_value(serde_json::json!({
            "password": SECRET,
            "ssh_key": SECRET,
        }))
        .unwrap();
        assert_hidden("git push", format!("{push:?}"));
    }

    #[test]
    fn sandbox_env_maps_hide_values() {
        let env = serde_json::json!({ "OPENAI_API_KEY": SECRET });
        let code: crate::sandbox::ExecuteCodeRequest = serde_json::from_value(
            serde_json::json!({ "code": "1", "language": "python", "env": env }),
        )
        .unwrap();
        let shown = format!("{code:?}");
        assert_hidden("execute code", shown.clone());
        assert!(shown.contains("OPENAI_API_KEY"), "env name hidden: {shown}");

        let command: crate::sandbox::RunCommandRequest =
            serde_json::from_value(serde_json::json!({ "command": "ls", "env": env })).unwrap();
        assert_hidden("run command", format!("{command:?}"));

        let options: crate::sandbox::CreateSandboxOptions =
            serde_json::from_value(serde_json::json!({ "env": env })).unwrap();
        assert_hidden("create sandbox", format!("{options:?}"));
    }

    #[test]
    fn remote_sandbox_auth_hides_credentials() {
        use crate::sandbox::{RemoteSandboxConfig, SandboxAuth};
        for auth in [
            SandboxAuth::ApiKey(SECRET.to_string()),
            SandboxAuth::BearerToken(SECRET.to_string()),
            SandboxAuth::CustomHeader {
                name: "X-Token".to_string(),
                value: SECRET.to_string(),
            },
        ] {
            assert_hidden("sandbox auth", format!("{auth:?}"));
            let config = RemoteSandboxConfig {
                endpoint: "http://sandbox".to_string(),
                sandbox_id: "sb".to_string(),
                auth,
                timeout: std::time::Duration::from_secs(1),
                api_prefix: String::new(),
            };
            assert_hidden("remote sandbox config", format!("{config:?}"));
        }
    }

    #[test]
    fn chat_platform_requests_hide_header_values() {
        let request = crate::chat::request_builder::slack_post_message(SECRET, "C1", "hi", None);
        let shown = format!("{request:?}");
        assert_hidden("Slack request", shown.clone());
        assert!(
            shown.contains("Authorization"),
            "header name hidden: {shown}"
        );
    }
}
