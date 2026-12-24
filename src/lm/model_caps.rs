//! What a model accepts, decided from its id.
//!
//! Newer reasoning models reject sampling parameters (`temperature`, `top_p`)
//! with a 400 instead of ignoring them: OpenAI gpt-5 and later and the o-series,
//! and Claude models after Opus 4.6 / Sonnet 4.6 (AGNT5-1403, AGNT5-1456).
//! Each provider asks here rather than keeping its own model list.

use super::media::{normalize_media_type, MediaKind, MediaProvider};

/// Strip routing decoration so only the model name is left: a `provider/`
/// prefix, Bedrock region and vendor prefixes (`us.anthropic.`), a Vertex
/// `@version` suffix and a Bedrock `-v1:0` suffix.
fn bare_model(model: &str) -> &str {
    let mut name = model.trim();
    if let Some((_, rest)) = name.rsplit_once('/') {
        name = rest;
    }
    if let Some(idx) = name.find("anthropic.") {
        name = &name[idx + "anthropic.".len()..];
    }
    if let Some((head, _)) = name.split_once('@') {
        name = head;
    }
    if let Some(idx) = name.rfind("-v") {
        let suffix = &name[idx + 2..];
        if suffix.starts_with(|c: char| c.is_ascii_digit()) && suffix.contains(':') {
            name = &name[..idx];
        }
    }
    name
}

/// OpenAI reasoning models: gpt-5 and every later `gpt-N`, and the o-series
/// (o1, o3, o4, ...). They reject `temperature`/`top_p` and take
/// `max_completion_tokens` instead of `max_tokens`. gpt-4o and gpt-4.1 still
/// accept sampling parameters; gpt-oss is not a numbered gpt.
pub(crate) fn is_openai_reasoning_model(model: &str) -> bool {
    let name = bare_model(model);
    if let Some(rest) = name.strip_prefix("gpt-") {
        let major: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
        return major.parse::<u32>().is_ok_and(|major| major >= 5);
    }
    if let Some(rest) = name.strip_prefix('o') {
        let digits = rest.chars().take_while(|c| c.is_ascii_digit()).count();
        return digits > 0 && matches!(rest[digits..].chars().next(), None | Some('-'));
    }
    false
}

/// Claude models that reject `temperature`, `top_p` and `top_k`: everything
/// after Opus 4.6 / Sonnet 4.6 / Haiku 4.5, including Fable. Only versions we
/// know accept sampling are allowed through, so a new or unrecognised Claude
/// model defaults to rejecting: dropping a sampling parameter is a quiet
/// degradation, sending one to a model that rejects it fails the call. The
/// cutoff is per family: Opus and Sonnet accept up to 4.6, Haiku up to 4.5.
pub(crate) fn claude_rejects_sampling_params(model: &str) -> bool {
    claude_is_newer_than(model, |family| match family {
        Some("haiku") => (4, 5),
        _ => (4, 6),
    })
}

/// Claude models that take `output_config.effort`: Opus from 4.5, Sonnet from
/// 4.6, Haiku from 5, and every later family. Older ones fail the call.
pub(crate) fn claude_accepts_effort(model: &str) -> bool {
    claude_is_newer_than(model, |family| match family {
        Some("opus") => (4, 4),
        _ => (4, 5),
    })
}

/// Whether a Claude model is newer than its family's `cutoff` version. A new
/// or unrecognised Claude model counts as newer; any other model doesn't.
fn claude_is_newer_than(model: &str, cutoff: impl Fn(Option<&str>) -> (u32, u32)) -> bool {
    let name = bare_model(model);
    let Some(rest) = name.strip_prefix("claude-") else {
        return false;
    };

    // Ids look like claude-3-5-sonnet-20241022, claude-sonnet-4-6,
    // claude-opus-4-20250514, claude-2.1 or claude-instant-1.2.
    let mut version: Vec<u32> = Vec::new();
    let mut family: Option<&str> = None;
    for token in rest.split(['-', '.']) {
        let is_version_part =
            !token.is_empty() && token.len() <= 2 && token.chars().all(|c| c.is_ascii_digit());
        if is_version_part {
            version.push(token.parse().unwrap_or(0));
            continue;
        }
        let known_family = matches!(token, "opus" | "sonnet" | "haiku" | "instant");
        if version.is_empty() && !known_family {
            return true;
        }
        if !version.is_empty() {
            break;
        }
        family = Some(token);
    }

    // Version-first ids (claude-3-5-haiku) are all 3.x or older, so they
    // fall under any family's cutoff.
    let cutoff = cutoff(family);
    match version.as_slice() {
        [] => true,
        [major] => (*major, 0) > cutoff,
        [major, minor, ..] => (*major, *minor) > cutoff,
    }
}

/// Default output token budget for a Claude model when the caller sets none.
/// `max_tokens` covers thinking plus the answer, and models that think by
/// default exhaust a small budget before answering.
pub(crate) fn claude_default_max_tokens(model: &str) -> u32 {
    if claude_rejects_sampling_params(model) {
        16_384
    } else {
        4_096
    }
}

/// The output-token limit sdk-core sends to a provider when the caller sets
/// none, or `None` where it sends no limit and leaves it to the provider.
///
/// `provider` is the provider name, as in `anthropic/claude-opus-5`, and is
/// matched without regard to case. `model` is the model id the call is made
/// with, with or without its provider prefix. A worker reports this limit as
/// a model call's bound, so it must be what the provider is really sent: the
/// Anthropic and Bedrock providers read their defaults from the same helpers.
pub fn default_max_output_tokens(provider: &str, model: &str) -> Option<u32> {
    let provider = provider.trim();
    if provider.eq_ignore_ascii_case("anthropic") {
        Some(claude_default_max_tokens(model))
    } else if provider.eq_ignore_ascii_case("bedrock") {
        super::bedrock::default_max_tokens(model)
    } else {
        None
    }
}

/// Whether a model accepts a file of a given media type in a user message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MediaSupport {
    Yes,
    No,
    /// A model id these rules don't know. The call goes through and the
    /// provider decides, so new models aren't blocked on an SDK release.
    Unknown,
}

/// What a model accepts as file input, by provider and model family. Go,
/// TypeScript's edge providers and `test-fixtures/lm/media_caps.json` mirror
/// these rules; the fixture keeps them in step.
pub(crate) fn accepts_media(
    provider: MediaProvider,
    model: &str,
    media_type: &str,
) -> MediaSupport {
    let media_type = normalize_media_type(media_type);
    let kind = MediaKind::of(&media_type);
    // Model ids are matched without regard to case, as Go and the
    // TypeScript edge providers match them.
    let lowered = model.to_ascii_lowercase();
    let name = bare_model(&lowered);
    let support = match provider {
        MediaProvider::Unsupported => MediaSupport::No,
        MediaProvider::Anthropic => claude_accepts(name, kind),
        MediaProvider::Google => gemini_accepts(name),
        MediaProvider::OpenAiResponses | MediaProvider::OpenAiChat => {
            openai_accepts(provider, name, kind, &media_type)
        }
    };
    // The rules only vouch for the media types providers document. Any
    // other type on a model that takes files goes through, and the
    // provider decides, as with a model id we don't know.
    if support == MediaSupport::Yes && !DOCUMENTED_MEDIA_TYPES.contains(&media_type.as_str()) {
        MediaSupport::Unknown
    } else {
        support
    }
}

/// The media types every provider that takes files documents.
const DOCUMENTED_MEDIA_TYPES: &[&str] = &[
    "image/png",
    "image/jpeg",
    "image/gif",
    "image/webp",
    "application/pdf",
    "audio/wav",
    "audio/mpeg",
];

fn claude_accepts(name: &str, kind: MediaKind) -> MediaSupport {
    // Claude takes no audio, whatever the model.
    if kind == MediaKind::Audio {
        return MediaSupport::No;
    }
    if !name.starts_with("claude-") {
        return MediaSupport::Unknown;
    }
    if name.starts_with("claude-2") || name.starts_with("claude-instant") {
        return MediaSupport::No;
    }
    let Some(version) = claude_version(name) else {
        return MediaSupport::Unknown;
    };
    // Documents beyond images arrived with Claude 3.5.
    let needs = match kind {
        MediaKind::Pdf | MediaKind::Other => (3, 5),
        _ => (3, 0),
    };
    if version >= needs {
        MediaSupport::Yes
    } else {
        MediaSupport::No
    }
}

/// The (major, minor) version in a Claude id: claude-3-5-sonnet-20241022 is
/// 3.5, claude-3-opus-20240229 is 3.0, claude-sonnet-4-6 is 4.6.
fn claude_version(name: &str) -> Option<(u32, u32)> {
    let rest = name.strip_prefix("claude-")?;
    let mut numbers = Vec::new();
    for token in rest.split('-') {
        let is_version =
            !token.is_empty() && token.len() <= 2 && token.chars().all(|c| c.is_ascii_digit());
        if is_version {
            numbers.push(token.parse().ok()?);
            if numbers.len() == 2 {
                break;
            }
        } else if !numbers.is_empty() {
            break;
        }
    }
    match numbers.as_slice() {
        [major] => Some((*major, 0)),
        [major, minor] => Some((*major, *minor)),
        _ => None,
    }
}

fn gemini_accepts(name: &str) -> MediaSupport {
    if name.starts_with("gemini-") {
        MediaSupport::Yes
    } else {
        MediaSupport::Unknown
    }
}

fn openai_accepts(
    provider: MediaProvider,
    name: &str,
    kind: MediaKind,
    media_type: &str,
) -> MediaSupport {
    if kind == MediaKind::Audio {
        // Chat's input_audio part names its format, and takes only these two.
        if !matches!(media_type, "audio/wav" | "audio/mpeg") {
            return MediaSupport::No;
        }
        // Audio input goes only to the audio models, on Chat Completions.
        return match provider {
            MediaProvider::OpenAiChat if name.contains("-audio") => MediaSupport::Yes,
            _ if openai_known_family(name) => MediaSupport::No,
            MediaProvider::OpenAiResponses => MediaSupport::No,
            _ => MediaSupport::Unknown,
        };
    }
    let text_only = name.starts_with("gpt-3.5")
        || name == "gpt-4"
        || name.starts_with("gpt-4-0")
        || name.starts_with("o1-mini")
        || name.starts_with("o3-mini")
        || name.contains("-audio");
    if text_only {
        return MediaSupport::No;
    }
    let vision = name.starts_with("gpt-4o")
        || name.starts_with("gpt-4.1")
        || name.starts_with("gpt-4-turbo")
        || (is_openai_reasoning_model(name) && name.starts_with("gpt-"))
        || name == "o1"
        || name.starts_with("o1-2")
        || name.starts_with("o3")
        || name.starts_with("o4");
    if vision {
        MediaSupport::Yes
    } else {
        MediaSupport::Unknown
    }
}

fn openai_known_family(name: &str) -> bool {
    name.starts_with("gpt-") || is_openai_reasoning_model(name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn media_support_matches_the_shared_fixture() {
        let doc = crate::lm::media::fixtures::load("media_caps.json");
        for row in doc["rows"].as_array().unwrap() {
            let provider = match row["provider"].as_str().unwrap() {
                "openai_responses" => MediaProvider::OpenAiResponses,
                "openai_chat" => MediaProvider::OpenAiChat,
                "anthropic" => MediaProvider::Anthropic,
                "google" => MediaProvider::Google,
                _ => MediaProvider::Unsupported,
            };
            let expected = match row["support"].as_str().unwrap() {
                "yes" => MediaSupport::Yes,
                "no" => MediaSupport::No,
                _ => MediaSupport::Unknown,
            };
            let model = row["model"].as_str().unwrap();
            let media_type = row["mediaType"].as_str().unwrap();
            assert_eq!(
                accepts_media(provider, model, media_type),
                expected,
                "{row}"
            );
        }
    }

    #[test]
    fn openai_reasoning_models() {
        for model in [
            "gpt-5",
            "gpt-5-mini",
            "gpt-5.5",
            "gpt-6",
            "gpt-6-luna",
            "openai/gpt-6-luna",
            "gpt-7",
            "o1",
            "o1-preview",
            "o3-mini",
            "o4-mini",
        ] {
            assert!(
                is_openai_reasoning_model(model),
                "{model} should be reasoning"
            );
        }
        for model in [
            "gpt-4o",
            "gpt-4o-mini",
            "gpt-4.1",
            "gpt-4-turbo",
            "gpt-3.5-turbo",
            "gpt-oss-120b",
            "openai/gpt-oss-20b",
            "omni-moderation-latest",
            "claude-opus-5",
        ] {
            assert!(
                !is_openai_reasoning_model(model),
                "{model} should not be reasoning"
            );
        }
    }

    #[test]
    fn claude_models_that_reject_sampling() {
        for model in [
            "claude-opus-4-7",
            "claude-opus-4-8",
            "anthropic/claude-opus-5",
            "claude-opus-5-5",
            "claude-sonnet-5",
            "claude-sonnet-5-5",
            "claude-fable-5",
            "claude-fable-5-1",
            "claude-opus-4-7-20260115",
            "anthropic.claude-opus-4-7-v1:0",
            "us.anthropic.claude-sonnet-5-20260301-v1:0",
            "claude-opus-4-7@20260115",
            "claude-newfamily-1",
            "claude-haiku-4-6",
            "claude-haiku-5",
        ] {
            assert!(
                claude_rejects_sampling_params(model),
                "{model} should reject sampling"
            );
        }
    }

    #[test]
    fn claude_models_that_accept_sampling() {
        for model in [
            "claude-haiku-4-5",
            "claude-haiku-4-5-20251001",
            "claude-sonnet-4-6",
            "claude-opus-4-6",
            "claude-sonnet-4-5-20250929",
            "claude-opus-4-1",
            "claude-opus-4-20250514",
            "claude-sonnet-4-20250514",
            "claude-3-7-sonnet-20250219",
            "claude-3-5-haiku-20241022",
            "claude-3-opus-20240229",
            "claude-2.1",
            "claude-instant-1.2",
            "anthropic/claude-sonnet-4-6",
            "anthropic.claude-3-5-sonnet-20240620-v1:0",
            "us.anthropic.claude-haiku-4-5-20251001-v1:0",
            "claude-sonnet-4-5@20250929",
        ] {
            assert!(
                !claude_rejects_sampling_params(model),
                "{model} should accept sampling"
            );
        }
        assert!(!claude_rejects_sampling_params("gpt-6-luna"));
    }

    #[test]
    fn default_max_output_tokens_matches_what_providers_send() {
        // Claude models that reject sampling think by default and get room.
        assert_eq!(
            default_max_output_tokens("anthropic", "claude-opus-5"),
            Some(16_384)
        );
        assert_eq!(
            default_max_output_tokens("Anthropic", "anthropic/claude-sonnet-5"),
            Some(16_384)
        );
        assert_eq!(
            default_max_output_tokens("anthropic", "claude-haiku-4-5"),
            Some(4_096)
        );
        assert_eq!(
            default_max_output_tokens("anthropic", "claude-3-5-sonnet-20241022"),
            Some(4_096)
        );

        // Bedrock Claude follows the Anthropic API, with or without the
        // `bedrock/<region>/` prefix.
        assert_eq!(
            default_max_output_tokens(
                "bedrock",
                "bedrock/us-east-1/us.anthropic.claude-opus-4-7-20260115-v1:0"
            ),
            Some(16_384)
        );
        assert_eq!(
            default_max_output_tokens("BEDROCK", "anthropic.claude-3-5-sonnet-20240620-v1:0"),
            Some(4_096)
        );
        // Other Bedrock families get Bedrock's fixed default, and a family
        // Bedrock calls refuse has none.
        assert_eq!(
            default_max_output_tokens(
                "bedrock",
                "bedrock/us-west-2/meta.llama3-1-70b-instruct-v1:0"
            ),
            Some(1_024)
        );
        assert_eq!(
            default_max_output_tokens("bedrock", "bedrock/mistral.mistral-large-2407-v1:0"),
            Some(1_024)
        );
        assert_eq!(
            default_max_output_tokens("bedrock", "bedrock/us-east-1/us.unknown.model-v1:0"),
            None
        );

        // Providers that leave the limit to the model's own default.
        assert_eq!(default_max_output_tokens("openai", "gpt-5"), None);
        assert_eq!(default_max_output_tokens("google", "gemini-2.5-pro"), None);
        assert_eq!(
            default_max_output_tokens("openrouter", "anthropic/claude-opus-5"),
            None
        );
    }

    #[test]
    fn claude_max_tokens_default_depends_on_generation() {
        assert_eq!(claude_default_max_tokens("anthropic/claude-opus-5"), 16_384);
        assert_eq!(claude_default_max_tokens("claude-haiku-4-5"), 4_096);
    }
}
