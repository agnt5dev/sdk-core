//! File parts in model messages: their types, how string data is read, and
//! the checks every provider runs before it sends a request that holds them.
//!
//! The shapes follow the Vercel AI SDK's: a message's content is text or an
//! ordered list of text and file parts, and a file part carries its data, a
//! required media type and an optional filename. Checking here, before any
//! provider call, is what keeps a file from being dropped silently by a
//! provider that can't take it.

use base64::Engine as _;

use crate::error::{Result as SdkResult, SdkError};

use super::interface::{GenerateRequest, MessageRole};
use super::model_caps::{accepts_media, MediaSupport};

/// Largest file part AGNT5 sends, in bytes.
pub const MAX_FILE_BYTES: usize = 20 * 1024 * 1024;

/// Largest total of file parts in one model call, in bytes.
pub const MAX_REQUEST_MEDIA_BYTES: usize = 50 * 1024 * 1024;

/// One item of a message's content.
#[derive(Clone, Debug, PartialEq)]
pub enum ContentPart {
    Text(String),
    File(FilePart),
}

/// A file in a message: its bytes or a URL to them, with a media type such
/// as `image/png`.
#[derive(Clone, Debug, PartialEq)]
pub struct FilePart {
    pub data: FileData,
    pub media_type: String,
    pub filename: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum FileData {
    Bytes(Vec<u8>),
    Url(String),
}

impl FileData {
    /// Reads string data the way the AI SDK does: an `http(s)` URL, a base64
    /// `data:` URL, or plain base64.
    pub fn from_string(value: &str) -> SdkResult<Self> {
        let trimmed = value.trim();
        if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
            return Ok(Self::Url(trimmed.to_string()));
        }
        if let Some(rest) = trimmed.strip_prefix("data:") {
            let Some((header, payload)) = rest.split_once(',') else {
                return Err(invalid_data("a data URL has no comma before its data"));
            };
            if !header.ends_with(";base64") {
                return Err(invalid_data("only base64 data URLs are supported"));
            }
            return decode_base64(payload).map(Self::Bytes);
        }
        decode_base64(trimmed).map(Self::Bytes)
    }

    fn len(&self) -> usize {
        match self {
            Self::Bytes(bytes) => bytes.len(),
            Self::Url(_) => 0,
        }
    }
}

impl FilePart {
    pub fn new(data: FileData, media_type: impl Into<String>) -> Self {
        Self {
            data,
            media_type: media_type.into(),
            filename: None,
        }
    }

    pub fn with_filename(mut self, filename: impl Into<String>) -> Self {
        self.filename = Some(filename.into());
        self
    }

    /// The bytes as standard base64, or `None` for URL data.
    pub fn base64(&self) -> Option<String> {
        match &self.data {
            FileData::Bytes(bytes) => Some(base64::engine::general_purpose::STANDARD.encode(bytes)),
            FileData::Url(_) => None,
        }
    }

    /// A `data:` URL for the bytes, or the URL itself.
    pub fn url_or_data_url(&self) -> String {
        match &self.data {
            FileData::Bytes(_) => format!(
                "data:{};base64,{}",
                self.media_type,
                self.base64().unwrap_or_default()
            ),
            FileData::Url(url) => url.clone(),
        }
    }

    pub fn kind(&self) -> MediaKind {
        MediaKind::of(&self.media_type)
    }
}

/// The groups of media types providers treat alike.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MediaKind {
    Image,
    Pdf,
    Audio,
    Other,
}

impl MediaKind {
    pub fn of(media_type: &str) -> Self {
        match media_type.trim().to_ascii_lowercase().as_str() {
            "image/png" | "image/jpeg" | "image/jpg" | "image/gif" | "image/webp" => Self::Image,
            "application/pdf" => Self::Pdf,
            "audio/wav" | "audio/x-wav" | "audio/wave" | "audio/mpeg" | "audio/mp3" => Self::Audio,
            _ => Self::Other,
        }
    }
}

/// Which request format a provider speaks, for media purposes. Every
/// provider outside these takes no file parts in this release.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MediaProvider {
    OpenAiResponses,
    OpenAiChat,
    Anthropic,
    Google,
    Unsupported,
}

/// Checks a request's file parts before any provider call. A request with
/// no file parts passes untouched, so text-only calls behave exactly as
/// before. `provider_name` names the provider in errors when it takes no
/// files at all.
pub(crate) fn validate_media(
    request: &GenerateRequest,
    provider: MediaProvider,
    provider_name: &str,
) -> SdkResult<()> {
    if request
        .messages
        .iter()
        .all(|message| message.parts.is_empty())
    {
        return Ok(());
    }

    let mut total = 0usize;
    for message in &request.messages {
        if message.parts.is_empty() {
            continue;
        }
        if !message.content.is_empty() {
            return Err(SdkError::InvalidArgument {
                message: "a message has both text content and parts; put the text in a text part"
                    .to_string(),
                argument: Some("content".to_string()),
            });
        }
        let has_file = message
            .parts
            .iter()
            .any(|part| matches!(part, ContentPart::File(_)));
        if !has_file {
            continue;
        }
        if message.role == MessageRole::System {
            return Err(unsupported("file parts in system messages", &request.model));
        }
        if message.tool_call_id.is_some() {
            return Err(unsupported("file parts in tool results", &request.model));
        }
        if message.role == MessageRole::Assistant {
            return Err(unsupported(
                "file parts in assistant messages",
                &request.model,
            ));
        }

        for part in &message.parts {
            let ContentPart::File(file) = part else {
                continue;
            };
            check_media_type(&file.media_type)?;
            if let FileData::Url(_) = file.data {
                return Err(unsupported("file parts with URL data", &request.model));
            }
            let size = file.data.len();
            if size > MAX_FILE_BYTES {
                return Err(SdkError::FileTooLarge {
                    limit: "per-file".to_string(),
                    limit_bytes: MAX_FILE_BYTES as u64,
                    size_bytes: size as u64,
                });
            }
            total += size;
            if total > MAX_REQUEST_MEDIA_BYTES {
                return Err(SdkError::FileTooLarge {
                    limit: "per-call".to_string(),
                    limit_bytes: MAX_REQUEST_MEDIA_BYTES as u64,
                    size_bytes: total as u64,
                });
            }

            let functionality = format!("{} input", file.media_type);
            if provider == MediaProvider::Unsupported {
                return Err(unsupported(&functionality, provider_name));
            }
            // Unknown lets the provider decide, so a model id we haven't
            // listed yet isn't blocked on an SDK release.
            if accepts_media(provider, &request.model, &file.media_type) == MediaSupport::No {
                return Err(unsupported(&functionality, &request.model));
            }
        }
    }
    Ok(())
}

/// Media types are `type/subtype`, both IANA tokens.
fn check_media_type(media_type: &str) -> SdkResult<()> {
    let valid_token = |token: &str| {
        !token.is_empty()
            && token
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || "!#$&-^_.+".contains(c))
    };
    match media_type.split_once('/') {
        Some((kind, subtype)) if valid_token(kind) && valid_token(subtype) => Ok(()),
        _ if media_type.is_empty() => Err(invalid_data("a file part has no media type")),
        _ => Err(invalid_data(&format!(
            "'{media_type}' is not a media type such as image/png"
        ))),
    }
}

fn decode_base64(value: &str) -> SdkResult<Vec<u8>> {
    let compact: String = value.chars().filter(|c| !c.is_ascii_whitespace()).collect();
    base64::engine::general_purpose::STANDARD
        .decode(compact.as_bytes())
        .or_else(|_| base64::engine::general_purpose::URL_SAFE.decode(compact.as_bytes()))
        .map_err(|_| invalid_data("file data is not valid base64"))
}

fn invalid_data(message: &str) -> SdkError {
    SdkError::InvalidDataContent {
        message: message.to_string(),
    }
}

fn unsupported(functionality: &str, model: &str) -> SdkError {
    SdkError::UnsupportedFunctionality {
        functionality: functionality.to_string(),
        model: model.to_string(),
        tool_name: None,
    }
}

/// Loads the shared fixtures in `test-fixtures/lm/`, which sdk-go and
/// sdk-typescript's edge providers test against too.
#[cfg(test)]
pub(crate) mod fixtures {
    use serde_json::Value;

    use super::{ContentPart, FileData, FilePart};
    use crate::error::SdkError;
    use crate::lm::interface::{GenerateRequest, Message, MessageRole};

    pub(crate) fn load(name: &str) -> Value {
        let path = format!("{}/test-fixtures/lm/{name}", env!("CARGO_MANIFEST_DIR"));
        let text = std::fs::read_to_string(&path).unwrap_or_else(|err| panic!("{path}: {err}"));
        serde_json::from_str(&text).unwrap_or_else(|err| panic!("{path}: {err}"))
    }

    /// The request cases for one provider: (name, request, expected message).
    pub(crate) fn request_cases(provider: &str) -> Vec<(String, GenerateRequest, Value)> {
        load("media_requests.json")["cases"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|case| case["provider"] == provider && case.get("expect").is_some())
            .map(|case| {
                let request = request(case);
                (
                    case["name"].as_str().unwrap().to_string(),
                    request,
                    case["expect"].clone(),
                )
            })
            .collect()
    }

    /// Builds the request a case describes. Data that doesn't decode
    /// becomes an empty file, so the case's expected error comes from
    /// validation rather than from the fixture loader.
    pub(crate) fn request(case: &Value) -> GenerateRequest {
        let message = &case["message"];
        let parts = message["parts"]
            .as_array()
            .unwrap()
            .iter()
            .map(|part| match part["type"].as_str().unwrap() {
                "text" => ContentPart::Text(part["text"].as_str().unwrap().to_string()),
                _ => {
                    let data = FileData::from_string(part["data"].as_str().unwrap());
                    let mut file = FilePart::new(
                        data.unwrap_or(FileData::Bytes(Vec::new())),
                        part["mediaType"].as_str().unwrap(),
                    );
                    file.filename = part["filename"].as_str().map(str::to_string);
                    ContentPart::File(file)
                }
            })
            .collect();
        let mut sdk_message = Message::user_parts(parts);
        sdk_message.role = match message["role"].as_str().unwrap() {
            "system" => MessageRole::System,
            "assistant" => MessageRole::Assistant,
            _ => MessageRole::User,
        };
        let mut request = GenerateRequest::new(case["model"].as_str().unwrap());
        request.messages.push(sdk_message);
        request
    }

    pub(crate) fn error_code(err: &SdkError) -> &'static str {
        match err {
            SdkError::InvalidDataContent { .. } => "invalid_data_content",
            SdkError::UnsupportedFunctionality { .. } => "unsupported_functionality",
            SdkError::FileTooLarge { .. } => "file_too_large",
            _ => "other",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lm::interface::Message;

    fn png(len: usize) -> FilePart {
        FilePart::new(FileData::Bytes(vec![0x89; len]), "image/png")
    }

    fn request(model: &str, message: Message) -> GenerateRequest {
        let mut request = GenerateRequest::new(model);
        request.messages.push(message);
        request
    }

    fn user_parts(parts: Vec<ContentPart>) -> Message {
        Message::user_parts(parts)
    }

    #[test]
    fn fixture_error_cases_raise_their_codes() {
        let doc = fixtures::load("media_requests.json");
        for case in doc["cases"].as_array().unwrap() {
            let Some(expected) = case["expect_error"].as_str() else {
                continue;
            };
            let request = fixtures::request(case);
            // Undecodable data never reaches validation: the bindings read
            // string data with FileData::from_string first.
            let decode_error = case["message"]["parts"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|part| part["data"].as_str())
                .find_map(|data| FileData::from_string(data).err());
            let provider = match case["provider"].as_str().unwrap() {
                "openai_responses" => MediaProvider::OpenAiResponses,
                "openai_chat" => MediaProvider::OpenAiChat,
                "anthropic" => MediaProvider::Anthropic,
                "google" => MediaProvider::Google,
                _ => MediaProvider::Unsupported,
            };
            let err = decode_error
                .or_else(|| validate_media(&request, provider, "provider").err())
                .unwrap_or_else(|| panic!("{} should fail", case["name"]));
            assert_eq!(fixtures::error_code(&err), expected, "{}", case["name"]);
        }
    }

    #[test]
    fn string_data_is_read_as_url_data_url_or_base64() {
        assert_eq!(
            FileData::from_string("https://example.com/a.png").unwrap(),
            FileData::Url("https://example.com/a.png".to_string())
        );
        assert_eq!(
            FileData::from_string("data:image/png;base64,aGk=").unwrap(),
            FileData::Bytes(b"hi".to_vec())
        );
        assert_eq!(
            FileData::from_string("aGk=").unwrap(),
            FileData::Bytes(b"hi".to_vec())
        );
    }

    #[test]
    fn undecodable_base64_is_invalid_data_content() {
        let err = FileData::from_string("not base64!!").unwrap_err();
        assert!(matches!(err, SdkError::InvalidDataContent { .. }));
        let err = FileData::from_string("data:image/png,raw").unwrap_err();
        assert!(matches!(err, SdkError::InvalidDataContent { .. }));
    }

    #[test]
    fn text_only_requests_pass_untouched() {
        let request = request("mistral-large", Message::user("hello"));
        validate_media(&request, MediaProvider::Unsupported, "Mistral").unwrap();
    }

    #[test]
    fn missing_or_malformed_media_type_is_invalid_data_content() {
        for media_type in ["", "png", "image/", "image png/x"] {
            let mut file = png(4);
            file.media_type = media_type.to_string();
            let request = request("gpt-5", user_parts(vec![ContentPart::File(file)]));
            let err =
                validate_media(&request, MediaProvider::OpenAiResponses, "OpenAI").unwrap_err();
            assert!(
                matches!(err, SdkError::InvalidDataContent { .. }),
                "{media_type:?}: {err:?}"
            );
        }
    }

    #[test]
    fn file_in_system_message_is_unsupported() {
        let mut message = Message::system("");
        message.parts = vec![ContentPart::File(png(4))];
        let request = request("gpt-5", message);
        let err = validate_media(&request, MediaProvider::OpenAiResponses, "OpenAI").unwrap_err();
        assert!(matches!(
            err,
            SdkError::UnsupportedFunctionality { ref functionality, .. }
                if functionality == "file parts in system messages"
        ));
    }

    #[test]
    fn provider_without_file_support_refuses_any_file() {
        let request = request("mistral-large", user_parts(vec![ContentPart::File(png(4))]));
        let err = validate_media(&request, MediaProvider::Unsupported, "Mistral").unwrap_err();
        assert!(matches!(
            err,
            SdkError::UnsupportedFunctionality { ref model, .. } if model == "Mistral"
        ));
    }

    #[test]
    fn model_that_refuses_the_media_type_is_unsupported() {
        let file = FilePart::new(FileData::Bytes(vec![1; 4]), "audio/wav");
        let request = request(
            "claude-sonnet-4-6",
            user_parts(vec![ContentPart::File(file)]),
        );
        let err = validate_media(&request, MediaProvider::Anthropic, "Anthropic").unwrap_err();
        assert!(matches!(
            err,
            SdkError::UnsupportedFunctionality { ref functionality, ref model, .. }
                if functionality == "audio/wav input" && model == "claude-sonnet-4-6"
        ));
        assert!(!err.is_retryable());
    }

    #[test]
    fn unknown_model_is_left_to_the_provider() {
        let request = request(
            "claude-future-9",
            user_parts(vec![ContentPart::File(png(4))]),
        );
        validate_media(&request, MediaProvider::Anthropic, "Anthropic").unwrap();
    }

    #[test]
    fn files_over_the_limits_are_too_large() {
        let request_one = request(
            "gpt-5",
            user_parts(vec![ContentPart::File(png(MAX_FILE_BYTES + 1))]),
        );
        let err =
            validate_media(&request_one, MediaProvider::OpenAiResponses, "OpenAI").unwrap_err();
        assert!(matches!(err, SdkError::FileTooLarge { ref limit, .. } if limit == "per-file"));

        let parts = (0..3)
            .map(|_| ContentPart::File(png(MAX_FILE_BYTES)))
            .collect();
        let request_many = request("gpt-5", user_parts(parts));
        let err =
            validate_media(&request_many, MediaProvider::OpenAiResponses, "OpenAI").unwrap_err();
        assert!(matches!(err, SdkError::FileTooLarge { ref limit, .. } if limit == "per-call"));
    }
}
