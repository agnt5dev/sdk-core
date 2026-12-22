//! Decisions: typed questions a model answers with probabilities.
//!
//! A decision asks a model one or more named questions about some evidence:
//! a predicate (is a statement true), a choice (which of its named options)
//! or a score (where on its ordered levels). The answer to each is a
//! probability the caller compares with a threshold of its own, never a
//! yes or no picked for them.
//!
//! This module owns the contract every SDK shares, held by the fixture in
//! `conformance/contracts/decisions-v1.json`: the request types, the body
//! sent to OpenAI's `/v1/decisions`, how OpenAI's answers read into a
//! [`DecisionResponse`], and the JSON a completed decision records
//! ([`DecisionResponse::to_recorded`]). Go and the TypeScript edge runtime
//! port it by hand against the same fixture.
//!
//! Experimental: the shapes here may still change before they are stable.

use std::time::Duration;

use anyhow::anyhow;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::error::{Result as SdkResult, SdkError};

use super::interface::TokenUsage;

/// The version of the recorded shape this crate writes and reads. The shape
/// is only ever extended under this version: readers ignore keys they don't
/// know, and refuse a version they don't know.
pub const RECORDED_DECISION_VERSION: u32 = 1;

/// The provider name a confidence from OpenAI carries.
const OPENAI: &str = "openai";

/// OpenAI's own term for the confidence it attaches to choice and score
/// answers.
const OPENAI_CONFIDENCE_TERM: &str = "confidence";

// ============================================================================
// Request
// ============================================================================

/// A decision to ask a model: evidence, optional instructions and the
/// questions.
///
/// Experimental.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct DecisionRequest {
    /// Provider and model, as for `generate`, such as `openai/gpt-6-luna`.
    pub model: String,
    /// The questions, answered in this order.
    pub questions: Vec<Question>,
    /// Text evidence every question is about.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    /// JSON evidence every question is about, sent unchanged. `None` is no
    /// JSON evidence; `Some(Value::Null)` is the JSON value null.
    #[serde(
        default,
        deserialize_with = "present_value",
        skip_serializing_if = "Option::is_none"
    )]
    pub data: Option<Value>,
    /// Text that applies to every question, such as a short rubric.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
    /// Per-request timeout, overriding the provider's.
    #[serde(skip)]
    pub timeout: Option<Duration>,
}

/// Reads a key that is present as `Some`, whatever its value. Serde alone
/// reads an explicit null as `None`, which would drop null evidence. An
/// absent key never gets here and stays `None`.
fn present_value<'de, D>(deserializer: D) -> Result<Option<Value>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Value::deserialize(deserializer).map(Some)
}

impl DecisionRequest {
    pub fn new(model: impl Into<String>, questions: Vec<Question>) -> Self {
        Self {
            model: model.into(),
            questions,
            text: None,
            data: None,
            instructions: None,
            timeout: None,
        }
    }

    pub fn text(mut self, text: impl Into<String>) -> Self {
        self.text = Some(text.into());
        self
    }

    pub fn data(mut self, data: Value) -> Self {
        self.data = Some(data);
        self
    }

    pub fn instructions(mut self, instructions: impl Into<String>) -> Self {
        self.instructions = Some(instructions.into());
        self
    }

    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }
}

/// One question: a name unique in the call, the text asked, and its kind.
///
/// Experimental.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Question {
    pub name: String,
    pub question: String,
    #[serde(flatten)]
    pub kind: QuestionKind,
}

impl Question {
    /// Is a statement true? Answered with the probability that it is.
    pub fn predicate(name: impl Into<String>, question: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            question: question.into(),
            kind: QuestionKind::Predicate,
        }
    }

    /// Which one of its options? Answered with an option name and the
    /// distribution over all of them.
    pub fn choice(
        name: impl Into<String>,
        question: impl Into<String>,
        options: Vec<ChoiceOption>,
    ) -> Self {
        Self {
            name: name.into(),
            question: question.into(),
            kind: QuestionKind::Choice { options },
        }
    }

    /// Where on its levels, lowest first? Answered with the expected level,
    /// from 0 to the number of levels minus 1, and the distribution by label.
    pub fn score(name: impl Into<String>, question: impl Into<String>, levels: Vec<Level>) -> Self {
        Self {
            name: name.into(),
            question: question.into(),
            kind: QuestionKind::Score { levels },
        }
    }

    fn answer_kind(&self) -> AnswerKind {
        match self.kind {
            QuestionKind::Predicate => AnswerKind::Predicate,
            QuestionKind::Choice { .. } => AnswerKind::Choice,
            QuestionKind::Score { .. } => AnswerKind::Score,
        }
    }
}

/// What kind of question it is, with the options or levels it declares.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum QuestionKind {
    Predicate,
    Choice { options: Vec<ChoiceOption> },
    Score { levels: Vec<Level> },
}

/// One option of a choice question, sent to the provider with its
/// description.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ChoiceOption {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

impl ChoiceOption {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            description: None,
        }
    }

    pub fn description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }
}

/// One level of a score question's scale.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Level {
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

impl Level {
    pub fn new(label: impl Into<String>) -> Self {
        Self {
            label: label.into(),
            description: None,
        }
    }

    pub fn description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }
}

// ============================================================================
// Response, and the shape a completed decision records
// ============================================================================

/// The answers to a decision, one per question in the order asked.
///
/// Its JSON form is the recorded shape a completed decision stores, with
/// `"v": 1`; see [`DecisionResponse::to_recorded`].
///
/// Experimental.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(into = "RecordedV1", try_from = "RecordedV1")]
#[non_exhaustive]
pub struct DecisionResponse {
    /// The model the call asked for, as the caller named it.
    pub requested_model: String,
    /// The model the provider reports answered; `None` when it reported
    /// none, never copied from the requested model.
    pub served_model: Option<String>,
    /// One answer per question, in question order.
    pub answers: Vec<Answer>,
    /// The provider's own usage figures.
    pub usage: Option<TokenUsage>,
}

impl DecisionResponse {
    /// The JSON a completed decision records, versioned `"v": 1`.
    pub fn to_recorded(&self) -> Value {
        // Every field is plain data, so serializing can't fail.
        serde_json::to_value(RecordedV1::from(self.clone())).unwrap_or(Value::Null)
    }

    /// Reads a recorded decision back, refusing a version this crate
    /// doesn't know.
    pub fn from_recorded(recorded: &Value) -> SdkResult<Self> {
        let recorded = RecordedV1::deserialize(recorded)?;
        Self::try_from(recorded).map_err(|message| SdkError::InvalidArgument {
            message,
            argument: Some("v".to_string()),
        })
    }

    /// The answer to the named question.
    pub fn answer(&self, name: &str) -> Option<&Answer> {
        self.answers.iter().find(|answer| answer.name == name)
    }
}

/// The answer to one question, or its refusal.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Answer {
    pub name: String,
    pub kind: AnswerKind,
    /// The probability of true for a predicate, the winning option's name
    /// for a choice, the expected level for a score; `None` when refused.
    pub value: Option<AnswerValue>,
    /// Set when the provider declined to answer this question.
    pub refusal: Option<Refusal>,
    /// The provider's probability for each option or level, in its order,
    /// unchanged. `None` for a predicate, and when the provider gave none.
    pub distribution: Option<Vec<DistributionEntry>>,
    /// The provider's own confidence, when it gave one.
    pub confidence: Option<ProviderConfidence>,
}

impl Answer {
    /// Whether the provider declined to answer this question.
    pub fn refused(&self) -> bool {
        self.refusal.is_some()
    }
}

/// The kind of question an answer is for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum AnswerKind {
    Predicate,
    Choice,
    Score,
}

/// An answer's value: a number for a predicate or a score, an option name
/// for a choice.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
#[non_exhaustive]
pub enum AnswerValue {
    Number(f64),
    Name(String),
}

/// The provider declined to answer one question. OpenAI gives no reason.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Refusal {
    pub reason: Option<String>,
}

/// One entry of a distribution: an option name or a level label, and the
/// probability the provider gave it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct DistributionEntry {
    pub name: String,
    pub probability: f64,
}

/// A number the provider attached to an answer, kept with the provider's
/// name and its own term for the number. Never rescaled, and not comparable
/// across providers.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ProviderConfidence {
    pub provider: String,
    pub name: String,
    pub value: f64,
}

/// The recorded shape, version 1.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct RecordedV1 {
    v: u32,
    requested_model: String,
    #[serde(default)]
    served_model: Option<String>,
    answers: Vec<Answer>,
    #[serde(default)]
    usage: Option<RecordedUsage>,
}

/// Usage as recorded, named as `generate`'s usage is.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct RecordedUsage {
    #[serde(default)]
    prompt_tokens: Option<u32>,
    #[serde(default)]
    completion_tokens: Option<u32>,
    #[serde(default)]
    total_tokens: Option<u32>,
    #[serde(default)]
    cached_tokens: Option<u32>,
}

impl From<DecisionResponse> for RecordedV1 {
    fn from(response: DecisionResponse) -> Self {
        Self {
            v: RECORDED_DECISION_VERSION,
            requested_model: response.requested_model,
            served_model: response.served_model,
            answers: response.answers,
            usage: response.usage.map(|usage| RecordedUsage {
                prompt_tokens: usage.prompt_tokens,
                completion_tokens: usage.completion_tokens,
                total_tokens: usage.total_tokens,
                cached_tokens: usage.cached_tokens,
            }),
        }
    }
}

impl TryFrom<RecordedV1> for DecisionResponse {
    type Error = String;

    fn try_from(recorded: RecordedV1) -> Result<Self, Self::Error> {
        if recorded.v != RECORDED_DECISION_VERSION {
            return Err(format!(
                "recorded decision version {} is not one this SDK reads (it reads {RECORDED_DECISION_VERSION}); upgrade the SDK to replay this run",
                recorded.v
            ));
        }
        Ok(Self {
            requested_model: recorded.requested_model,
            served_model: recorded.served_model,
            answers: recorded.answers,
            usage: recorded.usage.map(|usage| TokenUsage {
                prompt_tokens: usage.prompt_tokens,
                completion_tokens: usage.completion_tokens,
                total_tokens: usage.total_tokens,
                cached_tokens: usage.cached_tokens,
                cache_creation_tokens: None,
                web_search_requests: 0,
            }),
        })
    }
}

// ============================================================================
// OpenAI: the request body and reading its answers
// ============================================================================

/// The body POSTed to OpenAI's `/v1/decisions` for `model`, the model id
/// without its `openai/` prefix.
///
/// The input is always a list of messages: the call's instructions once, as
/// a developer message, then one user message holding the evidence, the
/// text as an `input_text` part and the JSON value, unchanged, as an
/// `input_json` part. Each question's text goes as its own `instructions`.
pub(crate) fn openai_request_body(request: &DecisionRequest, model: &str) -> Value {
    let mut input = Vec::new();
    if let Some(instructions) = &request.instructions {
        input.push(json!({
            "role": "developer",
            "content": [{"type": "input_text", "text": instructions}],
        }));
    }
    let mut evidence = Vec::new();
    if let Some(text) = &request.text {
        evidence.push(json!({"type": "input_text", "text": text}));
    }
    if let Some(data) = &request.data {
        evidence.push(json!({"type": "input_json", "data": data}));
    }
    input.push(json!({"role": "user", "content": evidence}));

    let questions: Vec<Value> = request.questions.iter().map(openai_question).collect();
    json!({"model": model, "input": input, "questions": questions})
}

fn openai_question(question: &Question) -> Value {
    let mut out = json!({
        "type": question.answer_kind(),
        "name": question.name,
        "instructions": question.question,
    });
    let with_description = |key: &str, name: &str, description: &Option<String>| {
        let mut entry = json!({ key: name });
        if let Some(description) = description {
            entry["description"] = json!(description);
        }
        entry
    };
    match &question.kind {
        QuestionKind::Predicate => {}
        QuestionKind::Choice { options } => {
            out["choices"] = options
                .iter()
                .map(|o| with_description("value", &o.name, &o.description))
                .collect();
        }
        QuestionKind::Score { levels } => {
            out["levels"] = levels
                .iter()
                .map(|l| with_description("label", &l.label, &l.description))
                .collect();
        }
    }
    out
}

/// OpenAI's response, read loosely so each problem with it can be named.
#[derive(Deserialize)]
struct OpenAiResponse {
    #[serde(default)]
    model: Option<String>,
    answers: Vec<OpenAiAnswer>,
    #[serde(default)]
    usage: Option<OpenAiUsage>,
}

#[derive(Deserialize)]
struct OpenAiAnswer {
    #[serde(rename = "type")]
    kind: String,
    name: String,
    #[serde(default)]
    probability: Option<f64>,
    #[serde(default)]
    choice: Option<String>,
    #[serde(default)]
    score: Option<f64>,
    #[serde(default)]
    probabilities: Option<Vec<OpenAiProbability>>,
    #[serde(default)]
    confidence: Option<f64>,
}

#[derive(Deserialize)]
struct OpenAiProbability {
    /// The option name for a choice; the level index for a score.
    value: Value,
    /// The level label, for a score.
    #[serde(default)]
    label: Option<String>,
    probability: f64,
}

#[derive(Deserialize)]
struct OpenAiUsage {
    #[serde(default)]
    input_tokens: Option<u32>,
    #[serde(default)]
    output_tokens: Option<u32>,
    #[serde(default)]
    total_tokens: Option<u32>,
    #[serde(default)]
    input_tokens_details: Option<OpenAiInputTokensDetails>,
}

#[derive(Deserialize)]
struct OpenAiInputTokensDetails {
    #[serde(default)]
    cached_tokens: Option<u32>,
}

/// Reads OpenAI's response body into the answers to `request`'s questions.
///
/// Answers are matched to questions by name and returned in question order.
/// A response missing a question, naming one that wasn't asked, or holding
/// an answer of the wrong kind fails whole: no partial answers.
pub(crate) fn read_openai_response(
    request: &DecisionRequest,
    body: &str,
) -> SdkResult<DecisionResponse> {
    let parsed: OpenAiResponse = serde_json::from_str(body)
        .map_err(|err| response_problem(None, &format!("unreadable response: {err}")))?;

    let mut by_name = std::collections::HashMap::new();
    for answer in parsed.answers {
        if !request.questions.iter().any(|q| q.name == answer.name) {
            return Err(response_problem(Some(&answer.name), "unexpected_answer"));
        }
        if by_name.insert(answer.name.clone(), answer).is_some() {
            return Err(response_problem(None, "duplicate_answer"));
        }
    }

    let answers = request
        .questions
        .iter()
        .map(|question| {
            let answer = by_name
                .remove(&question.name)
                .ok_or_else(|| response_problem(Some(&question.name), "missing"))?;
            read_openai_answer(question, answer)
        })
        .collect::<SdkResult<Vec<_>>>()?;

    Ok(DecisionResponse {
        requested_model: request.model.clone(),
        served_model: parsed.model,
        answers,
        usage: parsed.usage.map(|usage| TokenUsage {
            prompt_tokens: usage.input_tokens,
            completion_tokens: usage.output_tokens,
            total_tokens: usage.total_tokens,
            cached_tokens: usage.input_tokens_details.and_then(|d| d.cached_tokens),
            cache_creation_tokens: None,
            web_search_requests: 0,
        }),
    })
}

fn read_openai_answer(question: &Question, answer: OpenAiAnswer) -> SdkResult<Answer> {
    let kind = question.answer_kind();
    let mut out = Answer {
        name: question.name.clone(),
        kind,
        value: None,
        refusal: None,
        distribution: None,
        confidence: answer.confidence.map(|value| ProviderConfidence {
            provider: OPENAI.to_string(),
            name: OPENAI_CONFIDENCE_TERM.to_string(),
            value,
        }),
    };
    if answer.kind == "refusal" {
        // OpenAI gives no reason, and nothing else on a refused question.
        out.refusal = Some(Refusal::default());
        out.confidence = None;
        return Ok(out);
    }
    let wrong_kind = || response_problem(Some(&question.name), "wrong_kind");
    match (kind, answer.kind.as_str()) {
        (AnswerKind::Predicate, "predicate") => {
            let probability = answer.probability.ok_or_else(wrong_kind)?;
            out.value = Some(AnswerValue::Number(probability));
        }
        (AnswerKind::Choice, "choice") => {
            out.value = Some(AnswerValue::Name(answer.choice.ok_or_else(wrong_kind)?));
            out.distribution = answer
                .probabilities
                .map(|entries| {
                    entries
                        .into_iter()
                        .map(|entry| match entry.value {
                            Value::String(name) => Ok(DistributionEntry {
                                name,
                                probability: entry.probability,
                            }),
                            _ => Err(wrong_kind()),
                        })
                        .collect::<SdkResult<Vec<_>>>()
                })
                .transpose()?;
        }
        (AnswerKind::Score, "score") => {
            out.value = Some(AnswerValue::Number(answer.score.ok_or_else(wrong_kind)?));
            out.distribution = answer
                .probabilities
                .map(|entries| {
                    entries
                        .into_iter()
                        .map(|entry| {
                            let name = entry.label.ok_or_else(wrong_kind)?;
                            Ok(DistributionEntry {
                                name,
                                probability: entry.probability,
                            })
                        })
                        .collect::<SdkResult<Vec<_>>>()
                })
                .transpose()?;
        }
        _ => return Err(wrong_kind()),
    }
    Ok(out)
}

/// The error for a response that doesn't fit the questions. The provider
/// answered, so the request may succeed if asked again.
///
/// This is the one place a typed, retryable decision-response error with
/// its question and problem replaces today's generic error, together with
/// the range and declared-name checks on each answer.
fn response_problem(question: Option<&str>, problem: &str) -> SdkError {
    let question = question.map_or(String::new(), |q| format!(" for question `{q}`"));
    SdkError::Other(anyhow!(
        "OpenAI decisions response doesn't fit the questions{question}: {problem}"
    ))
}

/// The error a provider that doesn't serve decisions returns, before any
/// call. The provider is the model's `provider/` prefix.
pub(crate) fn unsupported(model: &str) -> SdkError {
    let model = model.trim();
    let (provider, model) = match model.split_once('/') {
        Some((provider, rest)) => (provider, rest),
        None => ("", model),
    };
    SdkError::UnsupportedFunctionality {
        functionality: "decisions".to_string(),
        provider: provider.to_string(),
        model: Some(model.to_string()),
        tool_name: None,
    }
}

#[cfg(test)]
pub(crate) mod fixture {
    use serde_json::Value;

    use super::DecisionRequest;

    /// The shared contract, read from disk so a test always sees the copy
    /// the other SDKs vendor.
    pub(crate) fn load() -> Value {
        let path = format!(
            "{}/conformance/contracts/decisions-v1.json",
            env!("CARGO_MANIFEST_DIR")
        );
        let text = std::fs::read_to_string(&path).unwrap_or_else(|err| panic!("{path}: {err}"));
        serde_json::from_str(&text).unwrap_or_else(|err| panic!("{path}: {err}"))
    }

    pub(crate) fn cases<'a>(fixture: &'a Value, section: &str) -> &'a Vec<Value> {
        fixture[section]
            .as_array()
            .unwrap_or_else(|| panic!("fixture section {section} is missing"))
    }

    /// The neutral decision of the named request case.
    pub(crate) fn request(fixture: &Value, name: &str) -> DecisionRequest {
        let case = cases(fixture, "requests")
            .iter()
            .find(|case| case["name"] == name)
            .unwrap_or_else(|| panic!("no request case {name}"));
        serde_json::from_value(case["decision"].clone())
            .unwrap_or_else(|err| panic!("request case {name}: {err}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_request_builds_the_fixture_body() {
        let fixture = fixture::load();
        for case in fixture::cases(&fixture, "requests") {
            let name = case["name"].as_str().unwrap();
            let request = fixture::request(&fixture, name);
            let model = request.model.split_once('/').unwrap().1.to_string();
            assert_eq!(
                openai_request_body(&request, &model),
                case["openai"],
                "request case {name}"
            );
        }
    }

    #[test]
    fn each_request_round_trips_its_neutral_form() {
        let fixture = fixture::load();
        for case in fixture::cases(&fixture, "requests") {
            let request: DecisionRequest =
                serde_json::from_value(case["decision"].clone()).unwrap();
            assert_eq!(
                serde_json::to_value(&request).unwrap(),
                case["decision"],
                "request case {}",
                case["name"]
            );
        }
    }

    #[test]
    fn each_recorded_response_reads_into_its_answer() {
        let fixture = fixture::load();
        for case in fixture::cases(&fixture, "responses") {
            let name = case["name"].as_str().unwrap();
            let request = fixture::request(&fixture, case["request"].as_str().unwrap());
            let body = serde_json::to_string(&case["openai"]).unwrap();
            let response = read_openai_response(&request, &body)
                .unwrap_or_else(|err| panic!("response case {name}: {err}"));
            assert_eq!(
                response.to_recorded(),
                case["expect"],
                "response case {name}"
            );
        }
    }

    #[test]
    fn recorded_shapes_round_trip() {
        let fixture = fixture::load();
        let from_responses = fixture::cases(&fixture, "responses")
            .iter()
            .map(|case| (case["name"].clone(), case["expect"].clone()));
        let from_recorded = fixture::cases(&fixture, "recorded")
            .iter()
            .map(|case| (case["name"].clone(), case["recorded"].clone()));
        for (name, recorded) in from_responses.chain(from_recorded) {
            let response = DecisionResponse::from_recorded(&recorded)
                .unwrap_or_else(|err| panic!("recorded case {name}: {err}"));
            assert_eq!(response.to_recorded(), recorded, "recorded case {name}");
            // Serde reads and writes the same shape, for bindings that
            // decode with it directly.
            let via_serde: DecisionResponse = serde_json::from_value(recorded.clone()).unwrap();
            assert_eq!(serde_json::to_value(&via_serde).unwrap(), recorded);
        }
    }

    #[test]
    fn an_unknown_recorded_version_is_refused() {
        let fixture = fixture::load();
        for case in fixture::cases(&fixture, "recorded_rejects") {
            assert!(
                DecisionResponse::from_recorded(&case["recorded"]).is_err(),
                "recorded reject {}",
                case["name"]
            );
        }
    }

    #[test]
    fn a_reader_ignores_keys_it_does_not_know() {
        let fixture = fixture::load();
        let mut recorded = fixture::cases(&fixture, "responses")[0]["expect"].clone();
        let expected = recorded.clone();
        recorded["added_later"] = json!({"any": "thing"});
        recorded["answers"][0]["added_later"] = json!(1);
        let response = DecisionResponse::from_recorded(&recorded).unwrap();
        assert_eq!(response.to_recorded(), expected);
    }

    #[test]
    fn answers_read_by_name_and_keep_question_order() {
        let fixture = fixture::load();
        let request = fixture::request(&fixture, "text");
        // The same answers in reverse: the result still follows the
        // questions.
        let mut body = fixture::cases(&fixture, "responses")[0]["openai"].clone();
        body["answers"].as_array_mut().unwrap().reverse();
        let response = read_openai_response(&request, &body.to_string()).unwrap();
        let names: Vec<&str> = response.answers.iter().map(|a| a.name.as_str()).collect();
        assert_eq!(names, ["is_refund", "team", "urgency"]);
        assert_eq!(
            response.answer("urgency").unwrap().value,
            Some(AnswerValue::Number(1.98))
        );
    }

    #[test]
    fn a_missing_or_extra_answer_is_an_error_not_a_partial_result() {
        let fixture = fixture::load();
        let request = fixture::request(&fixture, "text");
        let full = fixture::cases(&fixture, "responses")[0]["openai"].clone();

        let mut missing = full.clone();
        missing["answers"].as_array_mut().unwrap().pop();
        assert!(read_openai_response(&request, &missing.to_string()).is_err());

        let mut extra = full.clone();
        extra["answers"]
            .as_array_mut()
            .unwrap()
            .push(json!({"type": "predicate", "name": "other", "probability": 0.5}));
        assert!(read_openai_response(&request, &extra.to_string()).is_err());

        let mut wrong_kind = full;
        wrong_kind["answers"][0] = json!({"type": "score", "name": "is_refund", "score": 1.0});
        assert!(read_openai_response(&request, &wrong_kind.to_string()).is_err());
    }

    #[test]
    fn a_served_model_is_never_copied_from_the_request() {
        let fixture = fixture::load();
        let request = fixture::request(&fixture, "text");
        let mut body = fixture::cases(&fixture, "responses")[0]["openai"].clone();
        body.as_object_mut().unwrap().remove("model");
        let response = read_openai_response(&request, &body.to_string()).unwrap();
        assert_eq!(response.requested_model, "openai/gpt-6-luna");
        assert_eq!(response.served_model, None);
    }

    #[tokio::test]
    async fn a_provider_without_decisions_refuses_before_any_call() {
        use crate::lm::{AnthropicConfig, AnthropicProvider, LanguageModel};
        // Nothing listens on this base URL, so a call would fail differently.
        let provider = AnthropicProvider::new(
            AnthropicConfig::new("sk-test").with_base_url("http://127.0.0.1:9"),
        )
        .unwrap();
        let request = DecisionRequest::new(
            "anthropic/claude-sonnet-4-5",
            vec![Question::predicate("is_refund", "Is it a refund?")],
        )
        .text("Refund me.");
        match provider.decide(request).await {
            Err(SdkError::UnsupportedFunctionality { functionality, .. }) => {
                assert_eq!(functionality, "decisions")
            }
            other => panic!("expected UnsupportedFunctionality, got {other:?}"),
        }
    }

    #[test]
    fn unsupported_names_decisions_the_provider_and_the_model() {
        match unsupported("anthropic/claude-sonnet-4-5") {
            SdkError::UnsupportedFunctionality {
                functionality,
                provider,
                model,
                tool_name,
            } => {
                assert_eq!(functionality, "decisions");
                assert_eq!(provider, "anthropic");
                assert_eq!(model.as_deref(), Some("claude-sonnet-4-5"));
                assert_eq!(tool_name, None);
            }
            other => panic!("expected UnsupportedFunctionality, got {other:?}"),
        }
    }
}
