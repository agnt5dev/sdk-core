//! File parts in model messages: their types, how string data is read, and
//! the checks every provider runs before it sends a request that holds them.
//!
//! The shapes follow the Vercel AI SDK's: a message's content is text or an
//! ordered list of text and file parts, and a file part carries its data, a
//! required media type and an optional filename. Checking here, before any
//! provider call, is what keeps a file from being dropped silently by a
//! provider that can't take it.

use std::borrow::Cow;
use std::fmt;

use base64::Engine as _;

use crate::error::{Result as SdkResult, SdkError};

use super::interface::{GenerateRequest, Message, MessageRole};
use super::model_caps::{accepts_media, MediaSupport};

/// Largest file part AGNT5 sends, in bytes.
pub const MAX_FILE_BYTES: usize = 20 * 1024 * 1024;

/// Largest total of file parts in one model call, in bytes.
pub const MAX_REQUEST_MEDIA_BYTES: usize = 50 * 1024 * 1024;

/// One item of a message's content. Non-exhaustive because more part
/// kinds will come, such as a reference to a stored file.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum ContentPart {
    Text(String),
    File(FilePart),
}

impl ContentPart {
    pub fn text(text: impl Into<String>) -> Self {
        Self::Text(text.into())
    }

    pub fn file(file: FilePart) -> Self {
        Self::File(file)
    }
}

/// A file in a message: its bytes or a URL to them, with a media type such
/// as `image/png`. Built with [`FilePart::new`] or [`FilePart::from_string`]
/// so fields can be added later without breaking callers.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct FilePart {
    pub data: FileData,
    pub media_type: String,
    pub filename: Option<String>,
}

/// Where a file part's bytes are. Non-exhaustive because a reference to a
/// file AGNT5 stores is planned.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum FileData {
    Bytes(Vec<u8>),
    Url(String),
}

impl FileData {
    /// Reads string data the way the AI SDK does: an `http(s)` URL, a base64
    /// `data:` URL, or plain base64. A data URL's own media type is dropped
    /// here; [`FilePart::from_string`] checks it against the part's.
    pub fn from_string(value: &str) -> SdkResult<Self> {
        parse_string_data(value).map(|(data, _)| data)
    }

    fn len(&self) -> usize {
        match self {
            Self::Bytes(bytes) => bytes.len(),
            Self::Url(_) => 0,
        }
    }
}

/// Reads string data and, for a data URL, the media type in its header.
fn parse_string_data(value: &str) -> SdkResult<(FileData, Option<String>)> {
    let trimmed = value.trim();
    let lower_prefix = trimmed
        .get(..8)
        .map(str::to_ascii_lowercase)
        .unwrap_or_default();
    if lower_prefix.starts_with("http://") || lower_prefix.starts_with("https://") {
        return Ok((FileData::Url(trimmed.to_string()), None));
    }
    if let Some(rest) = trimmed
        .get(..5)
        .filter(|prefix| prefix.eq_ignore_ascii_case("data:"))
        .map(|_| &trimmed[5..])
    {
        let Some((header, payload)) = rest.split_once(',') else {
            return Err(invalid_data("a data URL has no comma before its data"));
        };
        let Some(media_type) = header.strip_suffix(";base64") else {
            return Err(invalid_data("only base64 data URLs are supported"));
        };
        let bytes = decode_base64(payload)?;
        let media_type = (!media_type.is_empty()).then(|| media_type.to_string());
        return Ok((FileData::Bytes(bytes), media_type));
    }
    decode_base64(trimmed).map(|bytes| (FileData::Bytes(bytes), None))
}

impl FilePart {
    pub fn new(data: FileData, media_type: impl Into<String>) -> Self {
        Self {
            data,
            media_type: media_type.into(),
            filename: None,
        }
    }

    /// Builds a part from string data, as the bindings receive it. A data
    /// URL's media type fills an empty `media_type`, and one that names a
    /// different type than `media_type` is refused rather than guessed at.
    pub fn from_string(data: &str, media_type: &str) -> SdkResult<Self> {
        let (data, data_url_type) = parse_string_data(data)?;
        let media_type = match data_url_type {
            Some(from_url) if media_type.trim().is_empty() => from_url,
            Some(from_url)
                if normalize_media_type(&from_url) != normalize_media_type(media_type) =>
            {
                return Err(invalid_data(&format!(
                    "the data URL says '{from_url}' but the part says '{media_type}'"
                )));
            }
            _ => media_type.to_string(),
        };
        Ok(Self::new(data, media_type))
    }

    pub fn with_filename(mut self, filename: impl Into<String>) -> Self {
        self.filename = Some(filename.into());
        self
    }

    /// The media type as providers expect it: lower case, no parameters,
    /// and common aliases mapped to their registered names.
    pub(crate) fn wire_media_type(&self) -> String {
        normalize_media_type(&self.media_type)
    }

    /// The bytes as standard base64, or `None` for URL data.
    pub(crate) fn base64(&self) -> Option<String> {
        match &self.data {
            FileData::Bytes(bytes) => Some(base64::engine::general_purpose::STANDARD.encode(bytes)),
            FileData::Url(_) => None,
        }
    }

    /// A `data:` URL for the bytes, or the URL itself.
    pub(crate) fn url_or_data_url(&self) -> String {
        match &self.data {
            FileData::Bytes(_) => format!(
                "data:{};base64,{}",
                self.wire_media_type(),
                self.base64().unwrap_or_default()
            ),
            FileData::Url(url) => url.clone(),
        }
    }

    pub(crate) fn kind(&self) -> MediaKind {
        MediaKind::of(&self.media_type)
    }
}

/// The filename OpenAI requires on a file part when the caller gave none.
pub(crate) fn default_filename(file: &FilePart) -> String {
    file.filename.clone().unwrap_or_else(|| match file.kind() {
        MediaKind::Pdf => "file.pdf".to_string(),
        _ => "file".to_string(),
    })
}

/// Lower-cases a media type, drops parameters such as `; charset=utf-8`,
/// and maps aliases some tools write to the names providers accept:
/// Anthropic, for one, refuses `image/jpg`.
pub(crate) fn normalize_media_type(media_type: &str) -> String {
    let bare = media_type
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    match bare.as_str() {
        "image/jpg" | "image/pjpeg" => "image/jpeg".to_string(),
        "audio/mp3" | "audio/mpeg3" | "audio/x-mp3" => "audio/mpeg".to_string(),
        "audio/x-wav" | "audio/wave" | "audio/vnd.wave" => "audio/wav".to_string(),
        _ => bare,
    }
}

/// The groups of media types providers treat alike.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MediaKind {
    Image,
    Pdf,
    Audio,
    Other,
}

impl MediaKind {
    pub(crate) fn of(media_type: &str) -> Self {
        let media_type = normalize_media_type(media_type);
        if media_type == "application/pdf" {
            Self::Pdf
        } else if media_type.starts_with("image/") {
            Self::Image
        } else if media_type.starts_with("audio/") {
            Self::Audio
        } else {
            Self::Other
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

/// Which of AGNT5's file size limits a request went over.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FileSizeLimit {
    /// One file part, [`MAX_FILE_BYTES`].
    PerFile,
    /// All the file parts of one model call, [`MAX_REQUEST_MEDIA_BYTES`].
    PerCall,
}

impl fmt::Display for FileSizeLimit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::PerFile => "per-file",
            Self::PerCall => "per-call",
        })
    }
}

/// Checks a request's file parts before any provider call. A request with
/// no file parts passes untouched, so text-only calls behave exactly as
/// before. `provider_name` names the provider in errors.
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
    let unsupported =
        |functionality: &str, model: Option<&str>| SdkError::UnsupportedFunctionality {
            functionality: functionality.to_string(),
            provider: provider_name.to_string(),
            model: model.map(str::to_string),
            tool_name: None,
        };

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
            return Err(unsupported("file parts in system messages", None));
        }
        if message.tool_call_id.is_some() {
            return Err(unsupported("file parts in tool results", None));
        }
        if message.role == MessageRole::Assistant {
            return Err(unsupported("file parts in assistant messages", None));
        }

        for part in &message.parts {
            let ContentPart::File(file) = part else {
                continue;
            };
            check_media_type(&file.media_type)?;
            match &file.data {
                FileData::Url(_) => return Err(unsupported("file parts with URL data", None)),
                // An empty file is a mistake upstream, not something to
                // send a provider.
                FileData::Bytes(bytes) if bytes.is_empty() => {
                    return Err(invalid_data("a file part has no data"));
                }
                FileData::Bytes(_) => {}
            }
            let size = file.data.len();
            if size > MAX_FILE_BYTES {
                return Err(SdkError::FileTooLarge {
                    limit: FileSizeLimit::PerFile,
                    limit_bytes: MAX_FILE_BYTES as u64,
                    size_bytes: size as u64,
                });
            }
            total += size;
            if total > MAX_REQUEST_MEDIA_BYTES {
                return Err(SdkError::FileTooLarge {
                    limit: FileSizeLimit::PerCall,
                    limit_bytes: MAX_REQUEST_MEDIA_BYTES as u64,
                    size_bytes: total as u64,
                });
            }

            let functionality = format!("{} input", file.wire_media_type());
            if provider == MediaProvider::Unsupported {
                return Err(unsupported(&functionality, None));
            }
            // Unknown lets the provider decide, so a model id or media type
            // we haven't listed yet isn't blocked on an SDK release.
            if accepts_media(provider, &request.model, &file.media_type) == MediaSupport::No {
                return Err(unsupported(&functionality, Some(&request.model)));
            }
        }
    }
    Ok(())
}

/// Checks a request's media, then folds the text parts of every message
/// that holds no file into its `content`. Providers read tool results,
/// tool calls and whole conversations (Bedrock) from `content` only, so text
/// sent as parts would otherwise go out empty. After this, only user
/// messages with files keep parts, and every provider that takes files maps
/// those. A request without parts is returned as it was, uncopied.
pub(crate) fn prepare_media<'a>(
    request: &'a GenerateRequest,
    provider: MediaProvider,
    provider_name: &str,
) -> SdkResult<Cow<'a, GenerateRequest>> {
    validate_media(request, provider, provider_name)?;
    let text_only = |message: &Message| {
        !message.parts.is_empty()
            && message
                .parts
                .iter()
                .all(|part| matches!(part, ContentPart::Text(_)))
    };
    if !request.messages.iter().any(text_only) {
        return Ok(Cow::Borrowed(request));
    }
    let mut folded = request.clone();
    for message in &mut folded.messages {
        if text_only(message) {
            message.content = message.text();
            message.parts.clear();
        }
    }
    Ok(Cow::Owned(folded))
}

/// Media types are `type/subtype`, both IANA tokens, with optional
/// parameters after a `;`.
fn check_media_type(media_type: &str) -> SdkResult<()> {
    let valid_token = |token: &str| {
        !token.is_empty()
            && token
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || "!#$&-^_.+".contains(c))
    };
    let bare = media_type.split(';').next().unwrap_or_default().trim();
    match bare.split_once('/') {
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
                    let data = part["data"].as_str().unwrap();
                    let media_type = part["mediaType"].as_str().unwrap();
                    let mut file = FilePart::from_string(data, media_type)
                        .unwrap_or_else(|_| FilePart::new(FileData::Bytes(Vec::new()), media_type));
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
            // string data with FilePart::from_string first.
            let decode_error = case["message"]["parts"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|part| part["type"] == "file")
                .find_map(|part| {
                    FilePart::from_string(
                        part["data"].as_str().unwrap(),
                        part["mediaType"].as_str().unwrap(),
                    )
                    .err()
                });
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
    fn text_only_parts_are_folded_into_content_for_every_provider() {
        let mut tool_result = Message::tool_result("call-1", "");
        tool_result.parts = vec![ContentPart::text("sunny"), ContentPart::text("20C")];
        let mut request = request(
            "claude-sonnet-4-6",
            user_parts(vec![ContentPart::text("look"), ContentPart::File(png(4))]),
        );
        request.messages.push(tool_result);

        let prepared = prepare_media(&request, MediaProvider::Anthropic, "Anthropic").unwrap();
        assert_eq!(
            prepared.messages[0].parts.len(),
            2,
            "a message with a file keeps its parts"
        );
        assert_eq!(prepared.messages[1].content, "sunny\n20C");
        assert!(prepared.messages[1].parts.is_empty());

        // Bedrock takes no files, but text parts still reach it.
        let mut text_only = GenerateRequest::new("anthropic.claude-sonnet-4-6");
        text_only
            .messages
            .push(user_parts(vec![ContentPart::text("hello")]));
        let prepared = prepare_media(&text_only, MediaProvider::Unsupported, "Bedrock").unwrap();
        assert_eq!(prepared.messages[0].content, "hello");
    }

    #[test]
    fn requests_without_parts_are_not_copied() {
        let request = request("gpt-5", Message::user("hello"));
        let prepared = prepare_media(&request, MediaProvider::OpenAiResponses, "OpenAI").unwrap();
        assert!(matches!(prepared, Cow::Borrowed(_)));
    }

    #[test]
    fn message_text_reads_content_or_text_parts() {
        assert_eq!(Message::user("hello").text(), "hello");
        let message = Message::from_parts(
            MessageRole::User,
            vec![
                ContentPart::text("first"),
                ContentPart::file(png(1)),
                ContentPart::text("second"),
            ],
        );
        assert_eq!(message.text(), "first\nsecond");
        assert!(message.content.is_empty());
    }

    #[test]
    fn data_url_media_type_fills_or_must_match_the_part() {
        let file = FilePart::from_string("data:image/png;base64,aGk=", "").unwrap();
        assert_eq!(file.media_type, "image/png");
        let file = FilePart::from_string("data:image/jpg;base64,aGk=", "IMAGE/JPEG").unwrap();
        assert_eq!(file.wire_media_type(), "image/jpeg");
        let err = FilePart::from_string("data:image/png;base64,aGk=", "image/jpeg").unwrap_err();
        assert!(matches!(err, SdkError::InvalidDataContent { .. }));
    }

    #[test]
    fn url_and_data_url_prefixes_ignore_case() {
        assert!(matches!(
            FileData::from_string("HTTPS://example.com/a.png").unwrap(),
            FileData::Url(_)
        ));
        assert_eq!(
            FileData::from_string("DATA:image/png;base64,aGk=").unwrap(),
            FileData::Bytes(b"hi".to_vec())
        );
    }

    #[test]
    fn media_types_are_normalized_for_providers() {
        for (given, wire) in [
            ("image/jpg", "image/jpeg"),
            ("IMAGE/PNG", "image/png"),
            ("text/plain; charset=utf-8", "text/plain"),
            ("audio/mp3", "audio/mpeg"),
            ("audio/x-wav", "audio/wav"),
        ] {
            assert_eq!(normalize_media_type(given), wire, "{given}");
        }
        assert_eq!(MediaKind::of("image/heic"), MediaKind::Image);
        assert_eq!(MediaKind::of("audio/ogg"), MediaKind::Audio);
        assert_eq!(MediaKind::of("text/csv"), MediaKind::Other);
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
            SdkError::UnsupportedFunctionality { ref provider, ref model, .. }
                if provider == "Mistral" && model.is_none()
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
                if functionality == "audio/wav input"
                    && model.as_deref() == Some("claude-sonnet-4-6")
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
        assert!(matches!(
            err,
            SdkError::FileTooLarge {
                limit: FileSizeLimit::PerFile,
                ..
            }
        ));

        let parts = (0..3)
            .map(|_| ContentPart::File(png(MAX_FILE_BYTES)))
            .collect();
        let request_many = request("gpt-5", user_parts(parts));
        let err =
            validate_media(&request_many, MediaProvider::OpenAiResponses, "OpenAI").unwrap_err();
        assert!(matches!(
            err,
            SdkError::FileTooLarge {
                limit: FileSizeLimit::PerCall,
                ..
            }
        ));
    }
}
