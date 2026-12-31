//! A model call whose text is longer than its trace span keeps.
//!
//! One test, because it sets process-wide state: the environment and the
//! global tracer provider.

use std::io::{Read, Write};

use agnt5_sdk_core::lm::{
    AnthropicConfig, AnthropicProvider, GenerateRequest, GoogleConfig, GoogleProvider,
    LanguageModel, OpenAiChatConfig, OpenAiChatProvider, OpenAiConfig, OpenAiProvider, RetryConfig,
    ToolDefinition,
};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};

/// Reads the whole request, so a long one isn't cut off by an early close,
/// then answers with the reply of the API its path belongs to.
fn answer(mut socket: std::net::TcpStream) {
    let mut request = Vec::new();
    let mut chunk = vec![0u8; 64 * 1024];
    let head_end = loop {
        let read = socket.read(&mut chunk).unwrap();
        if read == 0 {
            return;
        }
        request.extend_from_slice(&chunk[..read]);
        if let Some(end) = request.windows(4).position(|part| part == b"\r\n\r\n") {
            break end + 4;
        }
    };
    let head = String::from_utf8_lossy(&request[..head_end]).to_lowercase();
    let length: usize = head
        .lines()
        .find_map(|line| line.strip_prefix("content-length:"))
        .map_or(0, |value| value.trim().parse().unwrap());
    while request.len() < head_end + length {
        let read = socket.read(&mut chunk).unwrap();
        if read == 0 {
            return;
        }
        request.extend_from_slice(&chunk[..read]);
    }
    let path = head.split_whitespace().nth(1).unwrap_or_default();
    let body = if path.ends_with("/responses") {
        r#"{"id":"r","object":"response","created_at":0,"model":"m","status":"completed","output":[{"type":"message","id":"o","status":"completed","role":"assistant","content":[{"type":"output_text","text":"ok","annotations":[]}]}]}"#
    } else if path.ends_with("/chat/completions") {
        r#"{"id":"r","object":"chat.completion","created":0,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}"#
    } else if path.contains("generatecontent") {
        r#"{"candidates":[{"content":{"role":"model","parts":[{"text":"ok"}]},"finishReason":"STOP"}]}"#
    } else {
        r#"{"id":"r","type":"message","role":"assistant","model":"m","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}"#
    };
    let _ = write!(
        socket,
        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
}

fn serve() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for socket in listener.incoming() {
            answer(socket.unwrap());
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

#[tokio::test(flavor = "multi_thread")]
async fn a_long_non_english_message_does_not_fail_the_model_call() {
    // The text is only cut when it is recorded.
    std::env::set_var("AGNT5_LLM_CAPTURE_CONTENT", "true");
    let exporter = InMemorySpanExporter::default();
    let tracer_provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    opentelemetry::global::set_tracer_provider(tracer_provider.clone());

    // 3 bytes a character, so byte 10,000 is inside the 3,334th.
    let message = "日".repeat(4_000);
    let base_url = serve();
    for (model, provider) in providers(&base_url) {
        let request = GenerateRequest::new(model)
            .system_prompt(message.clone())
            .user_message(message.clone())
            .tools(vec![ToolDefinition {
                name: "refund".to_string(),
                description: Some("説".repeat(200)),
                parameters: Some(serde_json::json!({
                    "type": "object",
                    "description": "明".repeat(1_000),
                })),
                strict: None,
            }]);
        let response = provider.generate(request.clone()).await.unwrap();
        assert_eq!(response.text, "ok", "{model}");
        drop(provider.stream(request).await.unwrap());
    }

    tracer_provider.force_flush().unwrap();
    let kept = format!("{}... [truncated 2001 bytes]", "日".repeat(3_333));
    let spans = exporter.get_finished_spans().unwrap();
    let recorded = |key: &str| {
        spans
            .iter()
            .flat_map(|span| &span.attributes)
            .filter(|attribute| {
                attribute.key.as_str() == key && attribute.value.as_str().contains(&kept)
            })
            .count()
    };
    assert_eq!(recorded("gen_ai.input.messages"), 8);
    assert_eq!(recorded("gen_ai.system_instructions"), 8);
}
