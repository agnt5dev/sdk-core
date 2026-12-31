//! What a model call puts in its trace span, by default and opted in.
//!
//! One test, because it sets process-wide state: the environment and the
//! global tracer provider.

use std::io::{Read, Write};

use agnt5_sdk_core::lm::{
    AnthropicConfig, AnthropicProvider, GenerateRequest, GoogleConfig, GoogleProvider,
    LanguageModel, OpenAiChatConfig, OpenAiChatProvider, OpenAiConfig, OpenAiProvider, RetryConfig,
    SpanContentRedactor, ToolDefinition,
};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};

const SYSTEM: &str = "private-system-prompt";
const PROMPT: &str = "private-user-prompt";
const ANSWER: &str = "private-model-answer";
const TOOL: &str = "private-tool-description";

const SETTINGS: &[&str] = &[
    "AGNT5_CAPTURE",
    "AGNT5_CAPTURE_CONTENT_MODE",
    "AGNT5_LLM_CAPTURE_CONTENT",
];

/// Answers every request with the reply of the API its path belongs to.
fn serve() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for socket in listener.incoming() {
            let mut socket = socket.unwrap();
            let mut request = vec![0u8; 64 * 1024];
            let read = socket.read(&mut request).unwrap();
            let line = String::from_utf8_lossy(&request[..read]);
            let path = line.split_whitespace().nth(1).unwrap_or_default();
            let body = if path.ends_with("/responses") {
                format!(
                    r#"{{"id":"r","object":"response","created_at":0,"model":"m","status":"completed","output":[{{"type":"message","id":"o","status":"completed","role":"assistant","content":[{{"type":"output_text","text":"{ANSWER}","annotations":[]}}]}}]}}"#
                )
            } else if path.ends_with("/chat/completions") {
                format!(
                    r#"{{"id":"r","object":"chat.completion","created":0,"model":"m","choices":[{{"index":0,"message":{{"role":"assistant","content":"{ANSWER}"}},"finish_reason":"stop"}}]}}"#
                )
            } else if path.contains("generateContent") || path.contains("GenerateContent") {
                format!(
                    r#"{{"candidates":[{{"content":{{"role":"model","parts":[{{"text":"{ANSWER}"}}]}},"finishReason":"STOP"}}]}}"#
                )
            } else {
                format!(
                    r#"{{"id":"r","type":"message","role":"assistant","model":"m","content":[{{"type":"text","text":"{ANSWER}"}}],"stop_reason":"end_turn","usage":{{"input_tokens":1,"output_tokens":1}}}}"#
                )
            };
            let _ = write!(
                socket,
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    format!("http://{address}")
}

fn providers(base_url: &str) -> Vec<(&'static str, Box<dyn LanguageModel>)> {
    let mut openai = OpenAiConfig::new("key").with_base_url(base_url);
    openai.retry_config = RetryConfig::disabled();
    let mut chat = OpenAiChatConfig::new("key").with_base_url(base_url);
    chat.retry_config = RetryConfig::disabled();
    let mut anthropic = AnthropicConfig::new("key").with_base_url(base_url);
    anthropic.retry_config = RetryConfig::disabled();
    let mut google = GoogleConfig::new("key").with_base_url(base_url);
    google.retry_config = RetryConfig::disabled();
    vec![
        (
            "openai/gpt-4o",
            Box::new(OpenAiProvider::new(openai).unwrap()),
        ),
        (
            "openai_chat/gpt-4o",
            Box::new(OpenAiChatProvider::new(chat).unwrap()),
        ),
        (
            "anthropic/claude-sonnet-4",
            Box::new(AnthropicProvider::new(anthropic).unwrap()),
        ),
        (
            "google/gemini-2.0-flash",
            Box::new(GoogleProvider::new(google).unwrap()),
        ),
    ]
}

fn request(model: &str) -> GenerateRequest {
    GenerateRequest::new(model)
        .system_prompt(SYSTEM)
        .user_message(PROMPT)
        .tools(vec![ToolDefinition {
            name: "refund".to_string(),
            description: Some(TOOL.to_string()),
            parameters: None,
            strict: None,
        }])
}

/// The spans of one complete and one streamed call to every provider, under
/// the given settings, as text.
async fn spans(
    base_url: &str,
    settings: &[(&str, &str)],
    prepare: impl Fn(GenerateRequest) -> GenerateRequest,
) -> Vec<String> {
    for name in SETTINGS {
        std::env::remove_var(name);
    }
    for (name, value) in settings {
        std::env::set_var(name, value);
    }
    let exporter = InMemorySpanExporter::default();
    let tracer_provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    opentelemetry::global::set_tracer_provider(tracer_provider.clone());
    for (model, provider) in providers(base_url) {
        let response = provider.generate(prepare(request(model))).await.unwrap();
        assert_eq!(response.text, ANSWER, "{model}");
        drop(provider.stream(prepare(request(model))).await.unwrap());
    }
    tracer_provider.force_flush().unwrap();
    let spans: Vec<String> = exporter
        .get_finished_spans()
        .unwrap()
        .iter()
        .map(|span| format!("{span:?}"))
        .filter(|span| span.contains("gen_ai.request.model"))
        .collect();
    assert_eq!(spans.len(), 8, "a complete and a streamed call each");
    spans
}

fn count(spans: &[String], text: &str) -> usize {
    spans.iter().filter(|span| span.contains(text)).count()
}

#[tokio::test(flavor = "multi_thread")]
async fn model_call_spans_carry_prompts_and_answers_only_when_opted_in() {
    let base_url = serve();
    let unchanged = |request| request;

    let off: &[&[(&str, &str)]] = &[
        &[],
        &[("AGNT5_LLM_CAPTURE_CONTENT", "false")],
        &[("AGNT5_LLM_CAPTURE_CONTENT", "off")],
        &[("AGNT5_LLM_CAPTURE_CONTENT", "maybe")],
        &[("AGNT5_CAPTURE_CONTENT_MODE", "metadata-only")],
        &[("AGNT5_CAPTURE_CONTENT_MODE", "invalid")],
        &[
            ("AGNT5_CAPTURE_CONTENT_MODE", "metadata-only"),
            ("AGNT5_LLM_CAPTURE_CONTENT", "true"),
        ],
        &[
            ("AGNT5_CAPTURE", "off"),
            ("AGNT5_LLM_CAPTURE_CONTENT", "true"),
        ],
    ];
    for settings in off {
        let spans = spans(&base_url, settings, unchanged).await;
        for private in [SYSTEM, PROMPT, ANSWER, TOOL] {
            assert_eq!(count(&spans, private), 0, "{settings:?} recorded {private}");
        }
        // What identifies the call is still there.
        assert_eq!(count(&spans, "gen_ai.request.tools_count"), 8);
    }

    let on: &[&[(&str, &str)]] = &[
        &[("AGNT5_LLM_CAPTURE_CONTENT", "true")],
        &[("AGNT5_LLM_CAPTURE_CONTENT", " On ")],
        &[("AGNT5_LLM_CAPTURE_CONTENT", "1")],
        &[("AGNT5_CAPTURE_CONTENT_MODE", "full")],
    ];
    for settings in on {
        let spans = spans(&base_url, settings, unchanged).await;
        for private in [SYSTEM, PROMPT, TOOL] {
            assert_eq!(count(&spans, private), 8, "{settings:?} missed {private}");
        }
        // A streamed call's span ends before its answer arrives.
        assert_eq!(count(&spans, ANSWER), 4, "{settings:?} missed the answer");
    }

    // "redacted" promises that something rewrote the content, so with nothing
    // to do that it records none.
    let redacted = &[("AGNT5_CAPTURE_CONTENT_MODE", "redacted")];
    let recorded = spans(&base_url, redacted, unchanged).await;
    for private in [SYSTEM, PROMPT, ANSWER, TOOL] {
        assert_eq!(count(&recorded, private), 0, "recorded {private}");
    }

    let with_redactor = |redactor: SpanContentRedactor| {
        move |mut request: GenerateRequest| {
            request.otel_context = Some(opentelemetry::Context::new().with_value(redactor.clone()));
            request
        }
    };
    let opted_in: &[&[(&str, &str)]] = &[
        redacted,
        &[("AGNT5_CAPTURE_CONTENT_MODE", "full")],
        &[("AGNT5_LLM_CAPTURE_CONTENT", "true")],
    ];
    for settings in opted_in {
        let rewrite = SpanContentRedactor::new(|text| Some(text.replace("private", "hidden")));
        let rewritten = spans(&base_url, settings, with_redactor(rewrite)).await;
        assert_eq!(count(&rewritten, "private-"), 0, "{settings:?}");
        for hidden in ["hidden-system-prompt", "hidden-user-prompt"] {
            assert_eq!(count(&rewritten, hidden), 8, "{settings:?} lost {hidden}");
        }
        assert_eq!(count(&rewritten, "hidden-model-answer"), 4);

        let omit = SpanContentRedactor::new(|_| None);
        let omitted = spans(&base_url, settings, with_redactor(omit)).await;
        assert_eq!(count(&omitted, "private-"), 0, "{settings:?}");
        assert_eq!(count(&omitted, "gen_ai.input.messages"), 0);
    }

    // A redactor on its own doesn't opt in.
    let rewrite = SpanContentRedactor::new(|text| Some(text.replace("private", "hidden")));
    let still_off = spans(&base_url, &[], with_redactor(rewrite)).await;
    assert_eq!(count(&still_off, "hidden-"), 0);
}
