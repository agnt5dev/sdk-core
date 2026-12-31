//! A model's reasoning across the steps of a tool loop, end to end: each test
//! takes a provider's reply, sends it back the way an agent loop does, and
//! looks at the request the provider then gets.

use futures::StreamExt;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::http::RetryConfig;
use super::{
    AnthropicConfig, AnthropicProvider, BuiltInTool, GenerateRequest, GenerateResponse,
    LanguageModel, Message, OpenAiConfig, OpenAiProvider, ReasoningEffort, ResponseFormat,
    StreamChunk, ToolDefinition,
};

/// Serves one reply per request, in order, and hands back the bodies it got.
async fn stub(replies: Vec<(u16, String)>) -> (String, tokio::task::JoinHandle<Vec<Value>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let mut seen = Vec::new();
        for (status, body) in replies {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut raw = Vec::new();
            let mut buf = [0u8; 8192];
            let head_end = loop {
                let n = socket.read(&mut buf).await.unwrap();
                raw.extend_from_slice(&buf[..n]);
                if let Some(at) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                    break at + 4;
                }
            };
            let head = String::from_utf8_lossy(&raw[..head_end]).to_lowercase();
            let length: usize = head
                .lines()
                .find_map(|line| line.strip_prefix("content-length:"))
                .map(|value| value.trim().parse().unwrap())
                .unwrap_or(0);
            while raw.len() < head_end + length {
                let n = socket.read(&mut buf).await.unwrap();
                raw.extend_from_slice(&buf[..n]);
            }
            seen.push(serde_json::from_slice(&raw[head_end..head_end + length]).unwrap());
            let reply = format!(
                "HTTP/1.1 {status} Stub\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(reply.as_bytes()).await.unwrap();
        }
        seen
    });
    (base, server)
}

fn claude(base: &str) -> AnthropicProvider {
    let mut config = AnthropicConfig::new("test").with_base_url(base);
    config.retry_config = RetryConfig::disabled();
    AnthropicProvider::new(config).unwrap()
}

fn openai(base: &str) -> OpenAiProvider {
    let mut config = OpenAiConfig::new("test")
        .with_base_url(format!("{base}/v1"))
        .with_model_prefix(None::<String>);
    config.retry_config = RetryConfig::disabled();
    OpenAiProvider::new(config).unwrap()
}

fn weather_request(model: &str) -> GenerateRequest {
    let mut request = GenerateRequest::new(model);
    request.messages = vec![Message::user("Weather in Paris?")];
    request.tools = vec![ToolDefinition {
        name: "weather".to_string(),
        description: Some("Weather for a city".to_string()),
        parameters: Some(json!({"type": "object", "properties": {"city": {"type": "string"}}})),
        strict: None,
    }];
    request
}

/// The next request of the loop: the reply, then a result for each call.
fn next_step(mut request: GenerateRequest, reply: &GenerateResponse) -> GenerateRequest {
    let calls = reply.tool_calls.clone().unwrap();
    let ids: Vec<String> = calls.iter().map(|call| call.id.clone()).collect();
    request
        .messages
        .push(Message::assistant_with_tool_calls(&reply.text, calls));
    for id in ids {
        request.messages.push(Message::tool_result(&id, "20C"));
    }
    request
}

async fn completed(model: &dyn LanguageModel, request: GenerateRequest) -> GenerateResponse {
    let mut stream = model.stream(request).await.unwrap();
    while let Some(chunk) = stream.next().await {
        if let StreamChunk::Completed(response) = chunk.unwrap() {
            return response;
        }
    }
    panic!("stream ended without a completed response");
}

fn claude_body(content: Value) -> String {
    json!({
        "id": "msg_1", "model": "claude-opus-5-6", "stop_reason": "tool_use", "content": content,
        "usage": {"input_tokens": 1, "output_tokens": 1}
    })
    .to_string()
}

/// Newer Claude models leave the thinking text empty by default; the
/// signature alone carries the reasoning.
fn claude_tool_turn() -> Value {
    json!([
        {"type": "thinking", "thinking": "", "signature": "sig-1"},
        {"type": "redacted_thinking", "data": "redacted-1"},
        {"type": "text", "text": "Checking."},
        {"type": "thinking", "thinking": "Paris, France.", "signature": "sig-2"},
        {"type": "tool_use", "id": "toolu_1", "name": "weather", "input": {"city": "Paris"}},
        {"type": "tool_use", "id": "toolu_2", "name": "weather", "input": {"city": "Lyon"}}
    ])
}

fn claude_answer() -> String {
    claude_body(json!([{"type": "text", "text": "20C."}]))
}

fn sse(events: &[Value]) -> String {
    events
        .iter()
        .map(|event| {
            format!(
                "event: {}\ndata: {event}\n\n",
                event["type"].as_str().unwrap()
            )
        })
        .collect()
}

fn claude_tool_turn_events() -> Vec<Value> {
    let start = |index: u32, block: Value| json!({"type": "content_block_start", "index": index, "content_block": block});
    let delta = |index: u32, delta: Value| json!({"type": "content_block_delta", "index": index, "delta": delta});
    let stop = |index: u32| json!({"type": "content_block_stop", "index": index});
    vec![
        json!({"type": "message_start", "message": {
            "id": "msg_1", "model": "claude-opus-5-6", "usage": {"input_tokens": 1, "output_tokens": 1}
        }}),
        start(
            0,
            json!({"type": "thinking", "thinking": "", "signature": ""}),
        ),
        delta(0, json!({"type": "signature_delta", "signature": "sig-1"})),
        stop(0),
        start(
            1,
            json!({"type": "redacted_thinking", "data": "redacted-1"}),
        ),
        stop(1),
        start(2, json!({"type": "text", "text": ""})),
        delta(2, json!({"type": "text_delta", "text": "Check"})),
        delta(2, json!({"type": "text_delta", "text": "ing."})),
        stop(2),
        start(
            3,
            json!({"type": "thinking", "thinking": "", "signature": ""}),
        ),
        delta(3, json!({"type": "thinking_delta", "thinking": "Paris, "})),
        delta(3, json!({"type": "thinking_delta", "thinking": "France."})),
        delta(3, json!({"type": "signature_delta", "signature": "sig-2"})),
        stop(3),
        start(
            4,
            json!({"type": "tool_use", "id": "toolu_1", "name": "weather", "input": {}}),
        ),
        delta(
            4,
            json!({"type": "input_json_delta", "partial_json": "{\"city\": \"Pa"}),
        ),
        delta(
            4,
            json!({"type": "input_json_delta", "partial_json": "ris\"}"}),
        ),
        stop(4),
        start(
            5,
            json!({"type": "tool_use", "id": "toolu_2", "name": "weather", "input": {}}),
        ),
        delta(
            5,
            json!({"type": "input_json_delta", "partial_json": "{\"city\": \"Lyon\"}"}),
        ),
        stop(5),
        json!({"type": "message_delta", "delta": {"stop_reason": "tool_use"}, "usage": {"output_tokens": 5}}),
        json!({"type": "message_stop"}),
    ]
}

#[tokio::test]
async fn claude_gets_its_thinking_back_unchanged_and_in_order() {
    let (base, server) = stub(vec![
        (200, claude_body(claude_tool_turn())),
        (200, claude_answer()),
    ])
    .await;
    let model = claude(&base);
    let request = weather_request("claude-opus-5-6");
    let reply = model.generate(request.clone()).await.unwrap();
    model.generate(next_step(request, &reply)).await.unwrap();

    let seen = server.await.unwrap();
    assert_eq!(seen[1]["messages"][1]["role"], "assistant");
    assert_eq!(seen[1]["messages"][1]["content"], claude_tool_turn());
}

#[tokio::test]
async fn claude_gets_streamed_thinking_and_arguments_back() {
    let (base, server) = stub(vec![
        (200, sse(&claude_tool_turn_events())),
        (200, claude_answer()),
    ])
    .await;
    let model = claude(&base);
    let request = weather_request("claude-opus-5-6");
    let reply = completed(&model, request.clone()).await;

    let calls = reply.tool_calls.as_ref().unwrap();
    let arguments: Value = serde_json::from_str(&calls[0].arguments).unwrap();
    assert_eq!(arguments, json!({"city": "Paris"}));
    model.generate(next_step(request, &reply)).await.unwrap();

    let seen = server.await.unwrap();
    assert_eq!(seen[1]["messages"][1]["content"], claude_tool_turn());
}

/// Claude refuses thinking whose earlier history changed, and sending the
/// same request again can't succeed. The run goes on without the thinking.
#[tokio::test]
async fn claude_refusing_old_thinking_does_not_fail_the_run() {
    let refusal = json!({"type": "error", "error": {"type": "invalid_request_error", "message":
        "messages.1.content.0: Invalid `signature` in `thinking` block. The block is bound to a different conversation."
    }})
    .to_string();
    for stream in [false, true] {
        let answer = if stream {
            sse(&claude_tool_turn_events())
        } else {
            claude_answer()
        };
        let (base, server) = stub(vec![
            (200, claude_body(claude_tool_turn())),
            (400, refusal.clone()),
            (200, answer),
        ])
        .await;
        let model = claude(&base);
        let request = weather_request("claude-opus-5-6");
        let reply = model.generate(request.clone()).await.unwrap();
        let next = next_step(request, &reply);
        if stream {
            completed(&model, next).await;
        } else {
            model.generate(next).await.unwrap();
        }

        let seen = server.await.unwrap();
        assert!(seen[1].to_string().contains("sig-1"));
        assert_eq!(
            seen[2]["messages"][1]["content"],
            json!([
                {"type": "text", "text": "Checking."},
                {"type": "tool_use", "id": "toolu_1", "name": "weather", "input": {"city": "Paris"}},
                {"type": "tool_use", "id": "toolu_2", "name": "weather", "input": {"city": "Lyon"}}
            ])
        );
    }
}

#[tokio::test]
async fn another_claude_400_is_not_sent_again() {
    let refusal = json!({"type": "error", "error": {"type": "invalid_request_error",
        "message": "prompt is too long: 1000001 tokens > 1000000 maximum"}})
    .to_string();
    let (base, server) = stub(vec![(200, claude_body(claude_tool_turn())), (400, refusal)]).await;
    let model = claude(&base);
    let request = weather_request("claude-opus-5-6");
    let reply = model.generate(request.clone()).await.unwrap();
    let err = model
        .generate(next_step(request, &reply))
        .await
        .expect_err("the 400 should reach the caller");
    assert!(err.to_string().contains("prompt is too long"), "{err}");
    assert_eq!(server.await.unwrap().len(), 2);
}

/// A run saved by an SDK that kept no reasoning resumes with the request that
/// SDK would have sent.
#[tokio::test]
async fn calls_without_kept_reasoning_send_what_they_always_sent() {
    let (base, server) = stub(vec![
        (200, claude_body(claude_tool_turn())),
        (200, claude_answer()),
    ])
    .await;
    let model = claude(&base);
    let request = weather_request("claude-opus-5-6");
    let mut reply = model.generate(request.clone()).await.unwrap();
    for call in reply.tool_calls.iter_mut().flatten() {
        call.provider_data = None;
    }
    model.generate(next_step(request, &reply)).await.unwrap();
    assert_eq!(
        server.await.unwrap()[1]["messages"][1]["content"],
        json!([
            {"type": "text", "text": "Checking."},
            {"type": "tool_use", "id": "toolu_1", "name": "weather", "input": {"city": "Paris"}},
            {"type": "tool_use", "id": "toolu_2", "name": "weather", "input": {"city": "Lyon"}}
        ])
    );
}

/// Thinking is only valid in the reply it came with. A callback may have
/// rewritten the text, or dropped a call.
#[tokio::test]
async fn an_edited_claude_reply_goes_back_without_its_thinking() {
    let (base, server) = stub(vec![
        (200, claude_body(claude_tool_turn())),
        (200, claude_answer()),
        (200, claude_answer()),
    ])
    .await;
    let model = claude(&base);
    let request = weather_request("claude-opus-5-6");
    let reply = model.generate(request.clone()).await.unwrap();

    let mut reworded = reply.clone();
    reworded.text = "Looking.".to_string();
    model
        .generate(next_step(request.clone(), &reworded))
        .await
        .unwrap();
    let mut fewer_calls = reply;
    fewer_calls.tool_calls.as_mut().unwrap().pop();
    model
        .generate(next_step(request, &fewer_calls))
        .await
        .unwrap();

    let seen = server.await.unwrap();
    assert_eq!(seen[1]["messages"][1]["content"][0]["text"], "Looking.");
    assert!(!seen[1].to_string().contains("sig-1"));
    assert!(!seen[2].to_string().contains("sig-1"));
}

/// The runtime refuses a recorded result over 256 KiB, so reasoning too big
/// to record must not fail a run that worked without it.
#[tokio::test]
async fn oversized_reasoning_is_not_kept() {
    let big = "s".repeat(240 * 1024);
    let turn = json!([
        {"type": "thinking", "thinking": "", "signature": big},
        {"type": "tool_use", "id": "toolu_1", "name": "weather", "input": {"city": "Paris"}}
    ]);
    let (base, server) = stub(vec![(200, claude_body(turn))]).await;
    let reply = claude(&base)
        .generate(weather_request("claude-opus-5-6"))
        .await
        .unwrap();
    server.await.unwrap();
    assert_eq!(reply.tool_calls.unwrap()[0].provider_data, None);
}

/// A reply that isn't streamed carries the reasoning in `raw` too, and an SDK
/// that records both must stay under the runtime's limit.
#[tokio::test]
async fn both_copies_of_the_reasoning_count_towards_the_limit() {
    for (kib, kept) in [(60, true), (130, false)] {
        let turn = json!([
            {"type": "thinking", "thinking": "", "signature": "s".repeat(kib * 1024)},
            {"type": "tool_use", "id": "toolu_1", "name": "weather", "input": {"city": "Paris"}}
        ]);
        let (base, server) = stub(vec![(200, claude_body(turn))]).await;
        let reply = claude(&base)
            .generate(weather_request("claude-opus-5-6"))
            .await
            .unwrap();
        server.await.unwrap();
        let calls = reply.tool_calls.unwrap();
        assert_eq!(calls[0].provider_data.is_some(), kept, "{kib} KiB");
    }
}

/// A structured reply is recorded with its text and with the object parsed
/// from it, so both count.
#[tokio::test]
async fn a_structured_replys_object_counts_towards_the_limit() {
    for (kib, kept) in [(20, true), (80, false)] {
        let text = json!({ "note": "n".repeat(kib * 1024) }).to_string();
        let output = json!([
            {"type": "reasoning", "id": "rs_1", "summary": [], "encrypted_content": "s".repeat(50 * 1024)},
            {"type": "message", "id": "msg_1", "role": "assistant", "status": "completed",
             "content": [{"type": "output_text", "text": text, "annotations": []}]},
            {"type": "function_call", "id": "fc_1", "call_id": "call_1", "name": "weather",
             "arguments": "{}", "status": "completed"}
        ]);
        let (base, server) = stub(vec![(200, openai_response(output).to_string())]).await;
        let mut request = weather_request("gpt-5");
        request.config.response_format = ResponseFormat::Json;
        let reply = openai(&base).generate(request).await.unwrap();
        server.await.unwrap();
        assert!(reply.object.is_some());
        let calls = reply.tool_calls.unwrap();
        assert_eq!(calls[0].provider_data.is_some(), kept, "{kib} KiB");
    }
}

/// A search Claude ran itself isn't in the history the loop sends, so its
/// thinking would refer to content that is missing.
#[tokio::test]
async fn claude_thinking_around_a_hosted_tool_is_not_kept() {
    let turn = json!([
        {"type": "thinking", "thinking": "", "signature": "sig-1"},
        {"type": "server_tool_use", "id": "srvtoolu_1", "name": "web_search", "input": {"query": "x"}},
        {"type": "web_search_tool_result", "tool_use_id": "srvtoolu_1", "content": []},
        {"type": "tool_use", "id": "toolu_1", "name": "weather", "input": {"city": "Paris"}}
    ]);
    let (base, server) = stub(vec![(200, claude_body(turn))]).await;
    let mut request = weather_request("claude-opus-5-6");
    request.config.built_in_tools = vec![BuiltInTool::WebSearch];
    let reply = claude(&base).generate(request).await.unwrap();
    server.await.unwrap();
    assert!(reply
        .tool_calls
        .unwrap()
        .iter()
        .all(|call| call.provider_data.is_none()));
}

#[tokio::test]
async fn effort_reaches_the_claude_models_that_take_it() {
    for (model, effort, sent) in [
        ("claude-opus-5-6", ReasoningEffort::High, json!("high")),
        (
            "claude-sonnet-4-6",
            ReasoningEffort::Medium,
            json!("medium"),
        ),
        ("claude-opus-4-5", ReasoningEffort::Low, json!("low")),
        ("claude-haiku-5-5", ReasoningEffort::Minimal, json!("low")),
        ("claude-fable-5-2", ReasoningEffort::None, json!("low")),
        // These refuse the setting, so the call goes out without it.
        ("claude-haiku-4-5", ReasoningEffort::High, Value::Null),
        ("claude-sonnet-4-5", ReasoningEffort::High, Value::Null),
        ("claude-opus-4-1", ReasoningEffort::High, Value::Null),
    ] {
        let (base, server) = stub(vec![(200, claude_answer())]).await;
        let mut request = weather_request(model);
        request.config.reasoning_effort = Some(effort);
        claude(&base).generate(request).await.unwrap();
        let seen = server.await.unwrap();
        assert_eq!(seen[0]["output_config"]["effort"], sent, "{model}");
    }
}

fn openai_output() -> Value {
    json!([
        {"type": "reasoning", "id": "rs_1", "summary": [], "encrypted_content": "enc-1"},
        {"type": "message", "id": "msg_1", "role": "assistant", "status": "completed",
         "content": [{"type": "output_text", "text": "Checking.", "annotations": []}]},
        {"type": "function_call", "id": "fc_1", "call_id": "call_1", "name": "weather",
         "arguments": "{\"city\": \"Paris\"}", "status": "completed"},
        {"type": "reasoning", "id": "rs_2", "summary": [], "encrypted_content": "enc-2"},
        {"type": "function_call", "id": "fc_2", "call_id": "call_2", "name": "weather",
         "arguments": "{\"city\": \"Lyon\"}", "status": "completed"}
    ])
}

fn openai_response(output: Value) -> Value {
    json!({"id": "resp_1", "created_at": 1, "model": "gpt-6-luna", "status": "completed",
           "output": output, "usage": {"input_tokens": 1, "output_tokens": 1, "total_tokens": 2}})
}

fn openai_answer() -> String {
    openai_response(
        json!([{"type": "message", "id": "msg_2", "role": "assistant",
        "content": [{"type": "output_text", "text": "20C."}]}]),
    )
    .to_string()
}

fn openai_stream(output: Value) -> String {
    sse(&[
        json!({"type": "response.output_text.delta", "delta": "Checking."}),
        json!({"type": "response.completed", "response": openai_response(output)}),
    ])
}

#[tokio::test]
async fn openai_gets_its_reasoning_back_unchanged_and_in_order() {
    for stream in [false, true] {
        let first = if stream {
            openai_stream(openai_output())
        } else {
            openai_response(openai_output()).to_string()
        };
        let (base, server) = stub(vec![(200, first), (200, openai_answer())]).await;
        let model = openai(&base);
        let request = weather_request("gpt-6-luna");
        let reply = if stream {
            completed(&model, request.clone()).await
        } else {
            model.generate(request.clone()).await.unwrap()
        };
        model.generate(next_step(request, &reply)).await.unwrap();

        let seen = server.await.unwrap();
        assert_eq!(seen[0]["include"], json!(["reasoning.encrypted_content"]));
        assert_eq!(seen[0]["store"], json!(true));
        let input = seen[1]["input"].as_array().unwrap();
        let mut sent = openai_output();
        for item in sent.as_array_mut().unwrap() {
            if item["type"] == "function_call" {
                item.as_object_mut().unwrap().remove("status");
            }
        }
        assert_eq!(json!(input[1..6]), sent, "stream: {stream}");
        assert_eq!(input[6]["type"], "function_call_output");
        assert_eq!(input[7]["type"], "function_call_output");
    }
}

#[tokio::test]
async fn openai_refusing_old_reasoning_does_not_fail_the_run() {
    let refusal = json!({"error": {"type": "invalid_request_error", "message":
        "The encrypted content for item rs_1 could not be verified."}})
    .to_string();
    for stream in [false, true] {
        let answer = if stream {
            openai_stream(openai_output())
        } else {
            openai_answer()
        };
        let (base, server) = stub(vec![
            (200, openai_response(openai_output()).to_string()),
            (400, refusal.clone()),
            (200, answer),
        ])
        .await;
        let model = openai(&base);
        let request = weather_request("gpt-6-luna");
        let reply = model.generate(request.clone()).await.unwrap();
        let next = next_step(request, &reply);
        if stream {
            completed(&model, next).await;
        } else {
            model.generate(next).await.unwrap();
        }
        let seen = server.await.unwrap();
        assert!(seen[1].to_string().contains("enc-1"));
        assert_eq!(
            json!(seen[2]["input"].as_array().unwrap()[1..4]),
            json!([
                {"type": "message", "role": "assistant", "content": "Checking."},
                {"type": "function_call", "call_id": "call_1", "name": "weather",
                 "arguments": "{\"city\": \"Paris\"}"},
                {"type": "function_call", "call_id": "call_2", "name": "weather",
                 "arguments": "{\"city\": \"Lyon\"}"}
            ])
        );
    }
}

/// With `previous_response_id` OpenAI already has the reasoning, and refuses
/// the same item twice.
#[tokio::test]
async fn openai_reasoning_is_not_repeated_beside_a_previous_response_id() {
    let (base, server) = stub(vec![
        (200, openai_response(openai_output()).to_string()),
        (200, openai_answer()),
    ])
    .await;
    let model = openai(&base);
    let request = weather_request("gpt-6-luna");
    let reply = model.generate(request.clone()).await.unwrap();
    let mut next = next_step(request, &reply);
    next.previous_response_id = Some("resp_1".to_string());
    model.generate(next).await.unwrap();
    assert!(!server.await.unwrap()[1].to_string().contains("enc-1"));
}

#[tokio::test]
async fn only_openai_reasoning_models_with_tools_are_asked_for_reasoning() {
    let mut no_tools = weather_request("gpt-6-luna");
    no_tools.tools.clear();
    for request in [weather_request("gpt-4o-mini"), no_tools] {
        let (base, server) = stub(vec![(200, openai_answer())]).await;
        openai(&base).generate(request).await.unwrap();
        assert!(server.await.unwrap()[0].get("include").is_none());
    }
}

/// An agent may change provider between steps.
#[tokio::test]
async fn one_providers_reasoning_is_not_sent_to_another() {
    let (base, server) = stub(vec![
        (200, claude_body(claude_tool_turn())),
        (200, openai_answer()),
        (200, openai_response(openai_output()).to_string()),
        (200, claude_answer()),
    ])
    .await;
    let request = weather_request("claude-opus-5-6");
    let from_claude = claude(&base).generate(request.clone()).await.unwrap();
    let mut next = next_step(request, &from_claude);
    next.model = "gpt-6-luna".to_string();
    openai(&base).generate(next).await.unwrap();

    let request = weather_request("gpt-6-luna");
    let from_openai = openai(&base).generate(request.clone()).await.unwrap();
    let mut next = next_step(request, &from_openai);
    next.model = "claude-opus-5-6".to_string();
    claude(&base).generate(next).await.unwrap();

    let seen = server.await.unwrap();
    assert!(!seen[1].to_string().contains("sig-1"));
    assert!(!seen[3].to_string().contains("enc-1"));
}
