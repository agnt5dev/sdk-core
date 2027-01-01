//! Keeps a model's reasoning between the steps of a tool loop.
//!
//! Claude and OpenAI return the reasoning behind a tool call as opaque blocks
//! and expect them back, unchanged and in place, with the call's result.
//! Without them the model starts each step having forgotten why it made the
//! call. The blocks travel in the first tool call's `provider_data`, which
//! callers already store and send back, as the reply's ordered layout.

use serde_json::{json, Value};

use super::interface::{GenerateRequest, ToolCall};
use crate::error::SdkError;

/// The runtime refuses a recorded model result over 256 KiB. Reasoning is kept
/// only while the reply stays clear of that, so it can't fail a run that
/// worked without it.
const MAX_REPLY_BYTES: usize = 224 * 1024;

const LAYOUT: &str = "layout";

/// Keeps `layout` with the reply's `text` and tool calls. `provider` names who can read
/// it back, so a loop that changes provider doesn't send it to the wrong one.
/// `raw` is the provider's whole response when the reply carries it. A language
/// SDK can record it as a JSON string, which holds the reasoning a second time.
pub(crate) fn keep(
    provider: &str,
    layout: Vec<Value>,
    text: &str,
    tool_calls: &mut [ToolCall],
    raw: Option<&Value>,
) {
    let layout = Value::Array(layout);
    // Sizes as JSON, which is how the reply is recorded. The text counts twice
    // because a structured reply is recorded with its parsed `object` too.
    let bytes = layout.to_string().len()
        + 2 * json!(text).to_string().len()
        + raw.map_or(0, |raw| json!(raw.to_string()).to_string().len())
        + tool_calls
            .iter()
            .map(|call| json!(call.arguments).to_string().len())
            .sum::<usize>();
    if bytes > MAX_REPLY_BYTES {
        tracing::warn!(
            provider,
            bytes,
            limit = MAX_REPLY_BYTES,
            "The model's reasoning is too large to record, so the next step goes without it"
        );
        return;
    }
    if let Some(first) = tool_calls.first_mut() {
        first.provider_data = Some(json!({ provider: { LAYOUT: layout } }));
    }
}

/// The layout `provider` kept with these calls, if any.
pub(crate) fn kept<'a>(provider: &str, tool_calls: &'a [ToolCall]) -> Option<&'a [Value]> {
    tool_calls
        .first()?
        .provider_data
        .as_ref()?
        .get(provider)?
        .get(LAYOUT)?
        .as_array()
        .map(Vec::as_slice)
}

/// The request without the reasoning `provider` kept, or `None` when it has
/// none to remove.
pub(crate) fn without(provider: &str, request: &GenerateRequest) -> Option<GenerateRequest> {
    let has_kept = |calls: &Option<Vec<ToolCall>>| {
        calls
            .as_deref()
            .is_some_and(|calls| kept(provider, calls).is_some())
    };
    if !request.messages.iter().any(|m| has_kept(&m.tool_calls)) {
        return None;
    }
    let mut request = request.clone();
    for message in &mut request.messages {
        if has_kept(&message.tool_calls) {
            for call in message.tool_calls.iter_mut().flatten() {
                call.provider_data = None;
            }
        }
    }
    Some(request)
}

/// Whether a provider refused the reasoning a request sent back. Both
/// providers report it as a plain invalid request, with no code of its own,
/// so the message is all there is to go on. A wrong guess costs one more
/// refused request.
pub(crate) fn is_refusal(err: &SdkError, mentions: &[&str]) -> bool {
    let SdkError::LmApiError {
        status: 400,
        message,
        ..
    } = err
    else {
        return false;
    };
    let message = message.to_ascii_lowercase();
    mentions.iter().any(|mention| message.contains(mention))
}

pub(crate) fn warn_refused(provider: &str, err: &SdkError) {
    tracing::warn!(
        provider,
        error = %err,
        "The provider refused the reasoning from earlier steps; sending the request without it"
    );
}
