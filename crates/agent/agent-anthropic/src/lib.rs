//! The production [`Model`]: the Anthropic Messages API, over a socket the
//! deployment supplies as an [`HttpPost`]. Specified by `docs/agent-spec.md`
//! §3.1 and §3.2.

use std::sync::Arc;
use std::time::Duration;

use agent::BoxFuture;
use agent::CallId;
use agent::Clock;
use agent::Entropy;
use agent::Model;
use agent::ModelError;
use agent::ModelRequest;
use agent::ModelResponse;
use agent::ToolCall;
use agent::TranscriptEntry;
use agent::Usage;
use agent::WORKSPACE_RESET_NOTICE;
use serde::Deserialize;
use serde::Deserializer;
use serde::Serialize;
use serde::de::Error as _;
use serde_json::Value;
use serde_json::json;

#[derive(Clone, Debug)]
pub struct HttpResponse {
    pub status: u16,
    /// Names in whatever case the server sent.
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl HttpResponse {
    fn header(&self, name: &str) -> Option<&str> {
        let named = |(n, _): &&(String, String)| n.eq_ignore_ascii_case(name);
        self.headers.iter().find(named).map(|(_, v)| v.trim())
    }

    /// The seconds a server asks its caller to wait. The header's other form,
    /// a date, reads as absent: this API sends seconds.
    fn retry_after(&self) -> Option<Duration> {
        let seconds = self.header("retry-after")?.parse().ok()?;
        Some(Duration::from_secs(seconds))
    }
}

/// The exchange did not complete: no connection, a TLS failure, a timeout.
#[derive(Clone, Debug)]
pub struct HttpError(pub String);

/// The socket (§3.2): POST `body` with `headers` to `path` under the
/// implementation's base URL, bounded by its own timeout and without retries.
pub trait HttpPost: Send + Sync + 'static {
    fn post(
        &self,
        path: &str,
        headers: &[(String, String)],
        body: Vec<u8>,
    ) -> BoxFuture<'static, Result<HttpResponse, HttpError>>;
}

const PATH: &str = "/v1/messages";
const VERSION: &str = "2026-10-21";

/// The first retry's backoff. Each later one doubles it, up to `MAX_BACKOFF`.
const BACKOFF: Duration = Duration::from_millis(500);
const MAX_BACKOFF: Duration = Duration::from_secs(32);

/// The most retries of one call, whatever it failed of.
const RETRIES: u32 = 8;

/// The most retries after a fault: a failed exchange or a server error. Fewer
/// than under pressure, since each can take the socket's whole timeout.
const FAULT_RETRIES: u32 = 3;

/// The most one call waits between its attempts, in all. The API's rate limits
/// are per minute and refill continuously, so two minutes outlast a burst, and
/// a longer shortage is better reported than waited out.
const MAX_WAIT: Duration = Duration::from_secs(120);

/// What stands in for a user entry without text: the API refuses a blank text
/// block, and a transcript that held one would fail every later call.
const EMPTY_PROMPT: &str = "(The user sent an empty message.)";

/// The most of an error's message kept, in characters. It is journaled with
/// the run's end, and a proxy's error page can be long.
const MAX_MESSAGE: usize = 1024;

/// Why a call failed, and whether the same request can fare better.
struct Failure {
    error: ModelError,
    retry: Retry,
}

#[derive(Clone, Copy)]
enum Retry {
    /// The same request fails again.
    Never,
    /// The exchange or the server failed. The API can say how long to wait,
    /// here and under pressure.
    Fault(Option<Duration>),
    /// The API is limiting this caller or is overloaded.
    Pressure(Option<Duration>),
}

fn never(error: ModelError) -> Failure {
    Failure {
        error,
        retry: Retry::Never,
    }
}

fn fault(error: String) -> Failure {
    Failure {
        error: ModelError::Other(error),
        retry: Retry::Fault(None),
    }
}

pub struct AnthropicModel<C: Clock, E: Entropy> {
    http: Arc<dyn HttpPost>,
    api_key: String,
    clock: C,
    entropy: Arc<E>,
}

impl<C: Clock, E: Entropy> AnthropicModel<C, E> {
    pub fn new(
        http: Arc<dyn HttpPost>,
        api_key: impl Into<String>,
        clock: C,
        entropy: Arc<E>,
    ) -> Self {
        AnthropicModel {
            http,
            api_key: api_key.into(),
            clock,
            entropy,
        }
    }
}

impl<C: Clock, E: Entropy> Model for AnthropicModel<C, E> {
    fn complete(&self, req: ModelRequest) -> BoxFuture<'static, Result<ModelResponse, ModelError>> {
        let (body, sent) = encode(&req);
        let body = serde_json::to_vec(&body).expect("request encodes");
        let headers = [
            ("x-api-key", self.api_key.as_str()),
            ("anthropic-version", VERSION),
            ("content-type", "application/json"),
        ]
        .map(|(name, value)| (name.to_string(), value.to_string()));
        let http = Arc::clone(&self.http);
        let clock = self.clock.clone();
        // Drawn before the future exists, so the schedule depends on the seed
        // and the order of calls, never on how the future is polled. The
        // jitter is up to the backoff itself: one limit stops many agents at
        // once, and they must not all come back at once.
        let backoffs: Vec<(Duration, Duration)> = (0..RETRIES)
            .map(|n| {
                let backoff = (BACKOFF * (1 << n)).min(MAX_BACKOFF);
                let jitter = self.entropy.next_u64() % backoff.as_nanos() as u64;
                (backoff, Duration::from_nanos(jitter))
            })
            .collect();
        Box::pin(async move {
            let mut waited = Duration::ZERO;
            let mut faults = 0;
            for (backoff, jitter) in backoffs {
                let failure = match attempt(&*http, &headers, body.clone(), sent).await {
                    Ok(response) => return Ok(response),
                    Err(failure) => failure,
                };
                let asked = match failure.retry {
                    Retry::Never => return Err(failure.error),
                    Retry::Fault(_) if faults == FAULT_RETRIES => return Err(failure.error),
                    Retry::Fault(asked) => {
                        faults += 1;
                        asked
                    }
                    Retry::Pressure(asked) => asked,
                };
                // Never sooner than asked: an earlier retry is refused too.
                let delay = backoff
                    .max(asked.unwrap_or_default())
                    .saturating_add(jitter);
                waited = waited.saturating_add(delay);
                if waited > MAX_WAIT {
                    return Err(failure.error);
                }
                clock.sleep(delay).await;
            }
            attempt(&*http, &headers, body, sent)
                .await
                .map_err(|failure| failure.error)
        })
    }
}

async fn attempt(
    http: &dyn HttpPost,
    headers: &[(String, String)],
    body: Vec<u8>,
    sent: u64,
) -> Result<ModelResponse, Failure> {
    match http.post(PATH, headers, body).await {
        Ok(response) => classify(&response, sent),
        Err(HttpError(e)) => Err(fault(format!("transport: {e}"))),
    }
}

/// What this adapter keeps of a response that thought, as its
/// [`ModelResponse::provider_data`]. The API wants thinking blocks back as it
/// sent them, in their places among the other blocks.
///
/// It accepts them only behind the request that produced them: on recent
/// models a changed system prompt, tool, or earlier message fails the whole
/// request. A new build of a kind changes the first two, and a workspace reset
/// journaled while the call was out is an earlier message the model never saw.
/// So the blocks go back only behind `sent`, and are otherwise left out, which
/// the API allows of all the thinking of a message. A change of model leaves
/// them in: the API drops the blocks a model cannot read, and wants them again
/// when the first model returns.
#[derive(Serialize, Deserialize)]
struct Kept {
    /// The [`Messages::sent`] of the request this answered.
    #[serde(rename = "anthropic_sent")]
    sent: u64,
    /// The response's blocks in order, less what the response holds already: a
    /// `text` block has its length in bytes for its text, and a `tool_use`
    /// block lacks its id, name, and input.
    blocks: Vec<Value>,
}

impl Kept {
    /// The blocks of the response that `content` and `calls` came from, or
    /// `None` if they came from another.
    fn restore(self, content: &str, calls: &[ToolCall]) -> Option<Vec<Value>> {
        let mut content = content;
        let mut calls = calls.iter();
        let mut restored = Vec::new();
        for mut block in self.blocks {
            match block["type"].as_str()? {
                "text" => {
                    let len = usize::try_from(block["text"].as_u64()?).ok()?;
                    let (text, rest) = content.split_at_checked(len)?;
                    content = rest;
                    // The API refuses a blank text block, even its own.
                    if text.trim().is_empty() {
                        continue;
                    }
                    block["text"] = text.into();
                }
                "tool_use" => {
                    let call = calls.next()?;
                    block["id"] = call.id.as_str().into();
                    block["name"] = call.name.as_str().into();
                    block["input"] = call.input.clone();
                }
                _ => {}
            }
            restored.push(block);
        }
        (content.is_empty() && calls.next().is_none()).then_some(restored)
    }
}

/// The messages of a request as they are built.
struct Messages {
    messages: Vec<(&'static str, Vec<Value>)>,
    /// A fingerprint of the system prompt, the tools, and every block so far:
    /// all that the API holds a thinking block to.
    sent: u64,
}

impl Messages {
    /// Consecutive blocks of one role merge into one message, which the API
    /// requires of tool results answering one assistant turn.
    fn push(&mut self, role: &'static str, block: Value) {
        self.sent = fingerprint(self.sent, &format!("{role}{block}"));
        match self.messages.last_mut() {
            Some((last, blocks)) if *last == role => blocks.push(block),
            _ => self.messages.push((role, vec![block])),
        }
    }
}

/// FNV-1a 64 of `text`, continued from `hash`. Journaled in [`Kept`], so the
/// algorithm is fixed, which the standard library's hasher is not.
fn fingerprint(hash: u64, text: &str) -> u64 {
    text.bytes().fold(hash, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
    })
}

/// The request body, and the fingerprint of what the response answers.
fn encode(req: &ModelRequest) -> (Value, u64) {
    let tools: Value = req
        .tools
        .iter()
        .map(|tool| {
            json!({
                "name": tool.name,
                "description": tool.description,
                "input_schema": tool.input_schema,
            })
        })
        .collect();
    let mut messages = Messages {
        messages: Vec::new(),
        sent: fingerprint(
            0xcbf2_9ce4_8422_2325,
            &json!([req.system_prompt, tools]).to_string(),
        ),
    };
    for entry in req.transcript.iter() {
        match entry {
            TranscriptEntry::User(text) => {
                let text = match text.trim() {
                    "" => EMPTY_PROMPT,
                    _ => text,
                };
                messages.push("user", json!({"type": "text", "text": text}));
            }
            TranscriptEntry::Assistant {
                content,
                calls,
                provider_data,
            } => {
                let kept = provider_data
                    .as_deref()
                    // Another model's data does not parse as this one's.
                    .and_then(|data| serde_json::from_str::<Kept>(data).ok())
                    .filter(|kept| kept.sent == messages.sent)
                    .and_then(|kept| kept.restore(content, calls));
                if let Some(blocks) = kept {
                    for block in blocks {
                        messages.push("assistant", block);
                    }
                    continue;
                }
                if !content.trim().is_empty() {
                    messages.push("assistant", json!({"type": "text", "text": content}));
                }
                for call in calls {
                    messages.push(
                        "assistant",
                        json!({
                            "type": "tool_use",
                            "id": call.id.as_str(),
                            "name": call.name,
                            "input": call.input,
                        }),
                    );
                }
            }
            TranscriptEntry::ToolOutcome { call, outcome } => {
                let content = match outcome {
                    Ok(Value::String(text)) => text.clone(),
                    Ok(value) => value.to_string(),
                    Err(error) => error.to_string(),
                };
                messages.push(
                    "user",
                    json!({
                        "type": "tool_result",
                        "tool_use_id": call.as_str(),
                        "content": content,
                        "is_error": outcome.is_err(),
                    }),
                );
            }
            // Runtime-authored input, never a tool result: it answers no call.
            TranscriptEntry::WorkspaceReset => messages.push(
                "user",
                json!({"type": "text", "text": WORKSPACE_RESET_NOTICE}),
            ),
        }
    }
    let Messages { messages, sent } = messages;
    let messages: Vec<Value> = messages
        .into_iter()
        .map(|(role, content)| json!({"role": role, "content": content}))
        .collect();
    let mut body = json!({
        "model": req.config.id,
        "max_tokens": req.config.max_tokens,
        "system": req.system_prompt,
        "messages": messages,
        // Each step resends the transcript the last one sent and adds to its
        // end. This caches the request up to its last block, so the next step
        // reads it back at a fraction of the price and outside the input rate
        // limit.
        "cache_control": {"type": "ephemeral"},
    });
    if !req.tools.is_empty() {
        body["tools"] = tools;
    }
    (body, sent)
}

#[derive(Deserialize)]
struct ApiResponse {
    content: Vec<Received>,
    stop_reason: Option<String>,
    stop_details: Option<StopDetails>,
    usage: ApiUsage,
}

/// What a refusal says of itself. Either field can be null.
#[derive(Default, Deserialize)]
struct StopDetails {
    category: Option<String>,
    explanation: Option<String>,
}

#[derive(Deserialize)]
struct ApiUsage {
    /// The input past the cached prefix alone.
    input_tokens: u64,
    cache_creation_input_tokens: Option<u64>,
    cache_read_input_tokens: Option<u64>,
    output_tokens: u64,
}

impl ApiUsage {
    /// The whole input, cached or not: a budget bounds what the model reads
    /// (§8.1), which must not depend on whether a cache entry had expired.
    fn usage(&self) -> Usage {
        Usage {
            input_tokens: self.input_tokens
                + self.cache_creation_input_tokens.unwrap_or(0)
                + self.cache_read_input_tokens.unwrap_or(0),
            cached_input_tokens: self.cache_read_input_tokens.unwrap_or(0),
            output_tokens: self.output_tokens,
        }
    }
}

/// One block of a response: what this adapter reads of it, and all of it.
struct Received {
    block: ContentBlock,
    raw: Value,
}

impl<'de> Deserialize<'de> for Received {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Received, D::Error> {
        let raw = Value::deserialize(d)?;
        let block = ContentBlock::deserialize(&raw).map_err(D::Error::custom)?;
        Ok(Received { block, raw })
    }
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum ContentBlock {
    Text {
        text: String,
    },
    ToolUse {
        id: String,
        name: String,
        input: Value,
    },
    /// Reasoning, in the clear or encrypted. Only the API reads it.
    #[serde(alias = "redacted_thinking")]
    Thinking,
    #[serde(other)]
    Other,
}

#[derive(Deserialize)]
struct ApiError {
    error: ApiErrorBody,
}

#[derive(Deserialize)]
struct ApiErrorBody {
    #[serde(rename = "type")]
    kind: String,
    message: String,
    /// An object whose fields depend on the error, or absent.
    #[serde(default)]
    details: Value,
}

/// The start of `message`, at most [`MAX_MESSAGE`] characters of it.
fn brief(message: String) -> String {
    match message.char_indices().nth(MAX_MESSAGE) {
        Some((cut, _)) => format!("{}…", &message[..cut]),
        None => message,
    }
}

/// Map a completed exchange onto a response or the `ModelError` taxonomy
/// (§3.1). A response that says it must not be retried is not, whatever it is.
fn classify(response: &HttpResponse, sent: u64) -> Result<ModelResponse, Failure> {
    if response.status == 200 {
        let parsed: ApiResponse = serde_json::from_slice(&response.body)
            .map_err(|e| fault(format!("malformed response body: {e}")))?;
        return finished(parsed, sent).map_err(never);
    }
    let mut failure = refused(response);
    if response.header("x-should-retry") == Some("false") {
        failure.retry = Retry::Never;
    }
    Err(failure)
}

/// The failure an error response reports.
fn refused(response: &HttpResponse) -> Failure {
    let detail = serde_json::from_slice::<ApiError>(&response.body)
        .map(|e| e.error)
        .unwrap_or(ApiErrorBody {
            kind: format!("http_{}", response.status),
            message: String::from_utf8_lossy(&response.body).into_owned(),
            details: Value::Null,
        });
    // The API reports an over-long prompt as an invalid request, and a body over
    // its limit by the status alone.
    let too_long = response.status == 413
        || (response.status == 400 && detail.message.contains("prompt is too long"));
    let message = brief(detail.message);
    let other = || ModelError::Other(format!("{}: {message}", detail.kind));
    let pressure = |error| Failure {
        error,
        retry: Retry::Pressure(response.retry_after()),
    };
    match (response.status, detail.kind.as_str()) {
        _ if too_long => never(ModelError::ContextOverflow),
        // The monthly spend cap: access resumes next month, not in a minute.
        (429, _) if detail.details["error_code"] == "enforced_spend_limit_reached" => {
            never(other())
        }
        (429, _) => pressure(ModelError::RateLimited),
        (529, _) | (_, "overloaded_error") => pressure(ModelError::Overloaded),
        (400, _) | (_, "invalid_request_error") => never(ModelError::InvalidRequest(message)),
        (408 | 409 | 500.., _) => Failure {
            error: other(),
            retry: Retry::Fault(response.retry_after()),
        },
        // A bad key or an unknown model, which no retry mends.
        _ => never(other()),
    }
}

/// The response, if the model finished it (§3.1). One cut short is an error,
/// because it reads like a finished one: its text as the run's answer, and its
/// last tool call as a call with part of its input missing. `sent` is the
/// fingerprint of the request it answers.
fn finished(parsed: ApiResponse, sent: u64) -> Result<ModelResponse, ModelError> {
    let usage = parsed.usage.usage();
    match parsed.stop_reason.as_deref() {
        Some("end_turn" | "tool_use" | "stop_sequence") => {}
        Some("max_tokens") => {
            return Err(ModelError::Other(format!(
                "response cut off at the output ceiling, after {} tokens",
                usage.output_tokens
            )));
        }
        Some("model_context_window_exceeded") => return Err(ModelError::ContextOverflow),
        Some("refusal") => {
            let details = parsed.stop_details.unwrap_or_default();
            let category = details.category.as_deref().unwrap_or("no category");
            let explanation = details.explanation.as_deref().unwrap_or("no explanation");
            return Err(ModelError::Other(format!(
                "the model refused ({category}): {explanation}"
            )));
        }
        other => {
            return Err(ModelError::Other(format!(
                "unexpected stop reason: {}",
                other.unwrap_or("none")
            )));
        }
    }
    let mut content = String::new();
    let mut calls = Vec::new();
    let mut blocks = Vec::new();
    let mut thought = false;
    for Received { block, mut raw } in parsed.content {
        match block {
            ContentBlock::Text { text } => {
                raw["text"] = text.len().into();
                content.push_str(&text);
            }
            ContentBlock::ToolUse { id, name, input } => {
                if let Some(fields) = raw.as_object_mut() {
                    fields.retain(|field, _| !matches!(field.as_str(), "id" | "name" | "input"));
                }
                calls.push(ToolCall {
                    id: CallId::new(id),
                    name,
                    input,
                });
            }
            ContentBlock::Thinking => thought = true,
            ContentBlock::Other => continue,
        }
        blocks.push(raw);
    }
    // Without thinking, the content and the calls say all there is to send.
    let provider_data = thought
        .then(|| serde_json::to_string(&Kept { sent, blocks }).expect("a kept response encodes"));
    Ok(ModelResponse {
        content,
        calls,
        usage,
        provider_data,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use actor_simulation::SimEntropy;
    use actor_simulation::Simulation;
    use agent::ModelConfig;
    use agent::ToolError;
    use agent::ToolSpec;

    use super::*;

    /// Pops the next canned reply per post, and counts the posts.
    struct ScriptedHttp {
        replies: Mutex<Vec<Result<HttpResponse, HttpError>>>,
        posts: Mutex<usize>,
    }

    impl HttpPost for ScriptedHttp {
        fn post(
            &self,
            path: &str,
            headers: &[(String, String)],
            body: Vec<u8>,
        ) -> BoxFuture<'static, Result<HttpResponse, HttpError>> {
            assert_eq!(path, "/v1/messages");
            assert!(
                headers
                    .iter()
                    .any(|(k, v)| k == "x-api-key" && v == "sk-test")
            );
            serde_json::from_slice::<Value>(&body).expect("json body");
            *self.posts.lock().expect("posts") += 1;
            let reply = self.replies.lock().expect("replies").remove(0);
            Box::pin(async move { reply })
        }
    }

    fn reply(status: u16, body: Value) -> Result<HttpResponse, HttpError> {
        Ok(HttpResponse {
            status,
            headers: Vec::new(),
            body: serde_json::to_vec(&body).expect("encode"),
        })
    }

    /// A 200 that stopped for `reason`, with one text block and one call.
    fn stopped(reason: Value, details: Value) -> Result<HttpResponse, HttpError> {
        reply(
            200,
            json!({
                "content": [
                    {"type": "text", "text": "half an ans"},
                    {"type": "tool_use", "id": "tu_9", "name": "shell", "input": {}}
                ],
                "stop_reason": reason,
                "stop_details": details,
                "usage": {"input_tokens": 50, "output_tokens": 1234}
            }),
        )
    }

    fn limited(retry_after: &str) -> Result<HttpResponse, HttpError> {
        let limited = error(429, "rate_limit_error", "slow down");
        with_header(limited, "Retry-After", retry_after)
    }

    fn with_header(
        reply: Result<HttpResponse, HttpError>,
        name: &str,
        value: &str,
    ) -> Result<HttpResponse, HttpError> {
        let mut reply = reply?;
        reply.headers.push((name.to_string(), value.to_string()));
        Ok(reply)
    }

    fn done() -> Result<HttpResponse, HttpError> {
        reply(
            200,
            json!({
                "content": [
                    {"type": "text", "text": "running it"},
                    {"type": "thinking", "thinking": "skipped"},
                    {"type": "tool_use", "id": "tu_9", "name": "shell", "input": {"cmd": "ls"}}
                ],
                "stop_reason": "tool_use",
                "stop_details": null,
                "usage": {"input_tokens": 50, "output_tokens": 9}
            }),
        )
    }

    fn error(status: u16, kind: &str, message: &str) -> Result<HttpResponse, HttpError> {
        reply(status, json!({"error": {"type": kind, "message": message}}))
    }

    fn request() -> ModelRequest {
        ModelRequest {
            system_prompt: "be terse".to_string(),
            config: ModelConfig {
                id: "claude-sonnet-4-6".to_string(),
                max_tokens: 1234,
            },
            tools: vec![ToolSpec {
                name: "shell".to_string(),
                description: "run".to_string(),
                input_schema: json!({"type": "object"}),
            }],
            transcript: Arc::new(vec![
                TranscriptEntry::User("hello".to_string()),
                TranscriptEntry::Assistant {
                    content: "using a tool".to_string(),
                    calls: vec![ToolCall {
                        id: CallId::new("tu_1"),
                        name: "shell".to_string(),
                        input: json!({"cmd": "ls"}),
                    }],
                    provider_data: None,
                },
                TranscriptEntry::ToolOutcome {
                    call: CallId::new("tu_1"),
                    outcome: Err(ToolError::Timeout),
                },
                TranscriptEntry::WorkspaceReset,
            ]),
        }
    }

    /// Complete `request()` against the scripted replies: the outcome, the
    /// number of posts, and the logical time taken.
    fn complete(
        replies: Vec<Result<HttpResponse, HttpError>>,
    ) -> (Result<ModelResponse, ModelError>, usize, Duration) {
        let sim = Simulation::new(7);
        let http = Arc::new(ScriptedHttp {
            replies: Mutex::new(replies),
            posts: Mutex::new(0),
        });
        let model = AnthropicModel::new(
            Arc::clone(&http) as Arc<dyn HttpPost>,
            "sk-test",
            sim.clock(),
            Arc::new(SimEntropy::new(7)),
        );
        let started = sim.now();
        let outcome = sim.block_on(model.complete(request()));
        let posts = *http.posts.lock().expect("posts");
        (outcome, posts, sim.now().duration_since(started))
    }

    #[test]
    fn the_request_encoding_matches_the_messages_api() {
        assert_eq!(
            encode(&request()).0,
            json!({
                "model": "claude-sonnet-4-6",
                "max_tokens": 1234,
                "system": "be terse",
                "messages": [
                    {"role": "user", "content": [{"type": "text", "text": "hello"}]},
                    {"role": "assistant", "content": [
                        {"type": "text", "text": "using a tool"},
                        {"type": "tool_use", "id": "tu_1", "name": "shell", "input": {"cmd": "ls"}},
                    ]},
                    {"role": "user", "content": [
                        {"type": "tool_result", "tool_use_id": "tu_1",
                         "content": "tool call timed out", "is_error": true},
                        {"type": "text", "text": WORKSPACE_RESET_NOTICE},
                    ]},
                ],
                "tools": [{"name": "shell", "description": "run", "input_schema": {"type": "object"}}],
                "cache_control": {"type": "ephemeral"},
            })
        );
    }

    /// The messages `encode` makes of a transcript.
    fn messages(transcript: Vec<TranscriptEntry>) -> Value {
        let transcript = Arc::new(transcript);
        let (mut body, _) = encode(&ModelRequest {
            transcript,
            ..request()
        });
        body["messages"].take()
    }

    /// The API refuses a blank text block, and the entry stays in the
    /// transcript for good.
    #[test]
    fn a_blank_entry_is_never_sent_as_blank_text() {
        let user = |text: &str| TranscriptEntry::User(text.to_string());
        let assistant = |content: &str| TranscriptEntry::Assistant {
            content: content.to_string(),
            calls: Vec::new(),
            provider_data: None,
        };
        let placeholder = json!({"type": "text", "text": EMPTY_PROMPT});
        for blank in ["", " \n\t"] {
            assert_eq!(
                messages(vec![user(blank), assistant(blank), user("hello")]),
                json!([{"role": "user", "content": [
                    placeholder, {"type": "text", "text": "hello"},
                ]}])
            );
        }
    }

    /// Every entry is presented in transcript order, with the results of
    /// parallel calls in one message.
    #[test]
    fn parallel_results_and_consecutive_prompts_keep_their_order() {
        let call = |id: &str| ToolCall {
            id: CallId::new(id),
            name: "shell".to_string(),
            input: json!({}),
        };
        let result = |id: &str, value: Value| TranscriptEntry::ToolOutcome {
            call: CallId::new(id),
            outcome: Ok(value),
        };
        let sent = messages(vec![
            TranscriptEntry::User("failed run".to_string()),
            TranscriptEntry::User("again".to_string()),
            TranscriptEntry::Assistant {
                content: String::new(),
                calls: vec![call("a"), call("b")],
                provider_data: None,
            },
            result("a", json!("text")),
            result("b", json!({"n": 1})),
        ]);
        assert_eq!(
            sent,
            json!([
                {"role": "user", "content": [
                    {"type": "text", "text": "failed run"},
                    {"type": "text", "text": "again"},
                ]},
                {"role": "assistant", "content": [
                    {"type": "tool_use", "id": "a", "name": "shell", "input": {}},
                    {"type": "tool_use", "id": "b", "name": "shell", "input": {}},
                ]},
                {"role": "user", "content": [
                    {"type": "tool_result", "tool_use_id": "a", "content": "text", "is_error": false},
                    {"type": "tool_result", "tool_use_id": "b", "content": "{\"n\":1}", "is_error": false},
                ]},
            ])
        );
    }

    #[test]
    fn a_response_decodes_and_errors_classify() {
        let (outcome, posts, _) = complete(vec![done()]);
        let response = outcome.expect("completes");
        assert_eq!(response.content, "running it");
        assert_eq!(response.calls.len(), 1);
        assert_eq!(response.calls[0].id, CallId::new("tu_9"));
        assert_eq!(response.usage.total(), 59);
        assert_eq!(posts, 1);

        // Neither is retried (§3.1).
        let long = "prompt is too long: 250000 tokens > 200000";
        let (outcome, posts, _) = complete(vec![error(400, "invalid_request_error", long)]);
        assert_eq!((outcome, posts), (Err(ModelError::ContextOverflow), 1));
        let (outcome, posts, _) = complete(vec![error(400, "invalid_request_error", "bad field")]);
        let invalid = Err(ModelError::InvalidRequest("bad field".to_string()));
        assert_eq!((outcome, posts), (invalid, 1));
    }

    /// Each fails the call at once: the same request would stop the same way.
    #[test]
    fn a_response_the_model_did_not_finish_is_an_error() {
        let other = |text: &str| Err(ModelError::Other(text.to_string()));
        let refusal = json!({"type": "refusal", "category": "cyber", "explanation": "no"});
        let bare = json!({"type": "refusal", "category": null, "explanation": null});
        for (reason, details, expected) in [
            (
                json!("max_tokens"),
                Value::Null,
                other("response cut off at the output ceiling, after 1234 tokens"),
            ),
            (
                json!("model_context_window_exceeded"),
                Value::Null,
                Err(ModelError::ContextOverflow),
            ),
            (
                json!("refusal"),
                refusal,
                other("the model refused (cyber): no"),
            ),
            (
                json!("refusal"),
                bare,
                other("the model refused (no category): no explanation"),
            ),
            (
                json!("pause_turn"),
                Value::Null,
                other("unexpected stop reason: pause_turn"),
            ),
            (
                Value::Null,
                Value::Null,
                other("unexpected stop reason: none"),
            ),
        ] {
            let (outcome, posts, _) = complete(vec![stopped(reason, details)]);
            assert_eq!((outcome, posts), (expected, 1));
        }
        for reason in ["end_turn", "tool_use", "stop_sequence"] {
            let (outcome, _, _) = complete(vec![stopped(json!(reason), Value::Null)]);
            assert_eq!(outcome.expect("finished").content, "half an ans");
        }
    }

    /// A budget counts what the model read (§8.1), so a cache hit and a miss
    /// on the same request report the same input.
    #[test]
    fn cached_input_counts_as_input_and_is_told_apart() {
        for (fresh, written, read) in [(60, 0, 0), (10, 50, 0), (10, 0, 50)] {
            let (outcome, _, _) = complete(vec![reply(
                200,
                json!({
                    "content": [{"type": "text", "text": "ok"}],
                    "stop_reason": "end_turn",
                    "usage": {
                        "input_tokens": fresh,
                        "cache_creation_input_tokens": written,
                        "cache_read_input_tokens": read,
                        "output_tokens": 9
                    }
                }),
            )]);
            let usage = outcome.expect("completes").usage;
            assert_eq!((usage.input_tokens, usage.output_tokens), (60, 9));
            // The part read from the cache, never the part written to it.
            assert_eq!((usage.cached_input_tokens, usage.total()), (read, 69));
        }
    }

    /// A response's blocks as the API sends them: reasoning in both forms,
    /// two texts with an update between them, and two calls.
    fn thinking_blocks() -> Value {
        json!([
            {"type": "thinking", "thinking": "", "signature": "EqQBCgIYAhIM+/=="},
            {"type": "redacted_thinking", "data": "EmwKAhgBEgy3va3p"},
            {"type": "text", "text": "Voilà: ", "citations": null},
            {"type": "thinking", "thinking": "two files", "signature": "EqMBCkYICxIM"},
            {"type": "text", "text": "both at once."},
            {"type": "tool_use", "id": "tu_1", "name": "shell",
             "input": {"cmd": "ls", "n": 1.5}, "caller": {"type": "direct"}},
            {"type": "tool_use", "id": "tu_2", "name": "shell", "input": {}},
        ])
    }

    /// The step after `first`: its request, given the entries in the
    /// transcript by the time the response to `first` was journaled.
    fn after(first: &ModelRequest, blocks: Value, meanwhile: &[TranscriptEntry]) -> ModelRequest {
        let body = json!({
            "content": blocks,
            "stop_reason": "tool_use",
            "usage": {"input_tokens": 50, "output_tokens": 9}
        });
        let response = HttpResponse {
            status: 200,
            headers: Vec::new(),
            body: serde_json::to_vec(&body).expect("encode"),
        };
        let Ok(response) = classify(&response, encode(first).1) else {
            panic!("a finished response");
        };
        let results = response
            .calls
            .iter()
            .map(|call| TranscriptEntry::ToolOutcome {
                call: call.id.clone(),
                outcome: Ok(json!("ok")),
            });
        let results: Vec<TranscriptEntry> = results.collect();
        let mut transcript = first.transcript.to_vec();
        transcript.extend_from_slice(meanwhile);
        transcript.push(TranscriptEntry::Assistant {
            content: response.content,
            calls: response.calls,
            provider_data: response.provider_data,
        });
        transcript.extend(results);
        ModelRequest {
            transcript: Arc::new(transcript),
            ..first.clone()
        }
    }

    /// The content of each assistant message a request sends.
    fn assistant(req: &ModelRequest) -> Vec<Value> {
        let (body, _) = encode(req);
        let messages = body["messages"].as_array().expect("messages").iter();
        messages
            .filter(|message| message["role"] == "assistant")
            .map(|message| message["content"].clone())
            .collect()
    }

    fn thoughts(blocks: &Value) -> usize {
        let blocks = blocks.as_array().expect("blocks").iter();
        let thinks = |block: &&Value| block.get("signature").or(block.get("data")).is_some();
        blocks.filter(thinks).count()
    }

    #[test]
    fn a_response_that_thought_goes_back_as_it_came() {
        let second = after(&request(), thinking_blocks(), &[]);
        assert_eq!(assistant(&second)[1], thinking_blocks());

        // And on every later request, whichever model it names.
        let one_more = json!([
            {"type": "thinking", "thinking": "", "signature": "EpIC"},
            {"type": "tool_use", "id": "tu_3", "name": "shell", "input": {}},
        ]);
        let mut third = after(&second, one_more.clone(), &[]);
        third.config.id = "claude-opus-5-6".to_string();
        assert_eq!(assistant(&third)[1..], [thinking_blocks(), one_more]);
    }

    /// The journal pays only for a response that thought, and never twice for
    /// its text and its inputs.
    #[test]
    fn only_what_the_response_does_not_hold_is_kept() {
        let kept = |blocks: Value| {
            let next = after(&request(), blocks, &[]);
            let data = next.transcript.iter().rev().find_map(|entry| match entry {
                TranscriptEntry::Assistant { provider_data, .. } => Some(provider_data.clone()),
                _ => None,
            });
            data.expect("an assistant entry")
        };
        let data = kept(thinking_blocks()).expect("it thought");
        assert!(data.contains("EqQBCgIYAhIM+/=="));
        for held in ["Voil", "at once", "cmd", "tu_1"] {
            assert!(!data.contains(held), "{held} is journaled twice: {data}");
        }
        let plain = json!([{"type": "tool_use", "id": "tu_1", "name": "shell", "input": {}}]);
        assert_eq!(kept(plain), None);
    }

    /// The API refuses a request whose thinking follows anything but what it
    /// followed when the model wrote it.
    #[test]
    fn thinking_is_left_out_behind_a_changed_request() {
        let second = after(&request(), thinking_blocks(), &[]);
        let mut prompt = second.clone();
        prompt.system_prompt.push_str(" and kind");
        let mut tools = second.clone();
        tools.tools[0].description.push('.');
        let mut history = second.clone();
        Arc::make_mut(&mut history.transcript)[0] = TranscriptEntry::User("bye".to_string());
        // Journaled while the model was answering, which never saw it.
        let reset = after(
            &request(),
            thinking_blocks(),
            &[TranscriptEntry::WorkspaceReset],
        );
        for changed in [&prompt, &tools, &history, &reset] {
            let sent = assistant(changed);
            assert_eq!(thoughts(&sent[1]), 0);
            assert_eq!(
                sent[1][0],
                json!({"type": "text", "text": "Voilà: both at once."})
            );
            assert_eq!(sent[1].as_array().expect("blocks").len(), 3);
        }

        // What the model thinks behind the changed request is kept again.
        let third = after(&prompt, thinking_blocks(), &[]);
        let sent = assistant(&third);
        assert_eq!((thoughts(&sent[1]), &sent[2]), (0, &thinking_blocks()));
    }

    #[test]
    fn provider_data_of_another_model_is_ignored() {
        let foreign = [
            "not json",
            "null",
            r#"{"id": "rs_1", "encrypted_content": "gAAA"}"#,
            r#"{"sent": 0, "blocks": []}"#,
        ];
        let with = |data: Option<&str>| {
            let mut req = request();
            for entry in Arc::make_mut(&mut req.transcript) {
                if let TranscriptEntry::Assistant { provider_data, .. } = entry {
                    *provider_data = data.map(str::to_string);
                }
            }
            encode(&req)
        };
        for data in foreign {
            assert_eq!(with(Some(data)), with(None), "{data}");
        }

        // This adapter's own form, over a response it does not describe.
        let call = ToolCall {
            id: CallId::new("tu_1"),
            name: "shell".to_string(),
            input: json!({}),
        };
        for blocks in [
            json!([{"type": "text", "text": 1}]),
            json!([{"type": "text", "text": 9}, {"type": "tool_use"}]),
            json!([{"type": "text", "text": 2}]),
            json!([{"type": "text", "text": 2}, {"type": "tool_use"}, {"type": "tool_use"}]),
            json!([7]),
        ] {
            let blocks = blocks.as_array().expect("blocks").clone();
            let kept = Kept { sent: 0, blocks };
            assert_eq!(kept.restore("é", std::slice::from_ref(&call)), None);
        }
    }

    #[test]
    fn pressure_and_faults_are_retried_with_backoff() {
        let (outcome, posts, took) = complete(vec![
            error(429, "rate_limit_error", "slow down"),
            error(529, "overloaded_error", "busy"),
            Err(HttpError("connection reset".to_string())),
            done(),
        ]);
        assert!(outcome.is_ok());
        assert_eq!(posts, 4);
        // 0.5 s, 1 s, and 2 s, each with jitter under itself.
        assert!(took >= Duration::from_millis(3_500) && took < Duration::from_secs(7));
    }

    #[test]
    fn every_retry_is_bounded() {
        // Pressure by the total wait, whatever the jitter adds up to.
        let limited_for_good = || error(429, "rate_limit_error", "slow down");
        let replies = (0..=RETRIES).map(|_| limited_for_good()).collect();
        let (outcome, posts, took) = complete(replies);
        assert_eq!(outcome, Err(ModelError::RateLimited));
        assert!(posts > 1 + FAULT_RETRIES as usize, "{posts} posts");
        assert!(
            took > Duration::from_secs(30) && took <= MAX_WAIT,
            "{took:?}"
        );

        // A fault by its count.
        let down = || error(500, "api_error", "down");
        let (outcome, posts, _) = complete(vec![down(), down(), down(), down()]);
        let expected = Err(ModelError::Other("api_error: down".to_string()));
        assert_eq!((outcome, posts), (expected, 4));

        // A conflict and a timeout are the server's too, though they are 4xx.
        for status in [408, 409] {
            let (outcome, posts, _) = complete(vec![error(status, "conflict", "busy"), done()]);
            assert!(outcome.is_ok(), "{status}: {outcome:?}");
            assert_eq!(posts, 2);
        }
    }

    #[test]
    fn a_retry_waits_as_long_as_the_api_asks() {
        let (outcome, posts, took) = complete(vec![limited("20"), done()]);
        assert!(outcome.is_ok());
        assert_eq!(posts, 2);
        assert!(took >= Duration::from_secs(20) && took < Duration::from_secs(21));

        // After a server error too, as long as it asks.
        let down = with_header(error(503, "api_error", "down"), "retry-after", "20");
        let (outcome, posts, took) = complete(vec![down, done()]);
        assert!(outcome.is_ok());
        assert_eq!(posts, 2);
        assert!(took >= Duration::from_secs(20) && took < Duration::from_secs(21));

        // Longer than a call waits at all: it fails now, not after the wait.
        for long in ["600", "18446744073709551615"] {
            let (outcome, posts, took) = complete(vec![limited(long)]);
            assert_eq!((outcome, posts), (Err(ModelError::RateLimited), 1));
            assert_eq!(took, Duration::ZERO);
        }

        // Not a number of seconds: the backoff alone decides.
        let (outcome, _, took) = complete(vec![limited("Sun, 20 Dec 2026 18:00:00 GMT"), done()]);
        assert!(outcome.is_ok() && took < Duration::from_secs(1));
    }

    /// The jitter of each wait comes from the seed alone.
    #[test]
    fn one_seed_gives_one_retry_schedule() {
        let took = || {
            let busy = || error(529, "overloaded_error", "busy");
            complete(vec![busy(), busy(), busy(), done()]).2
        };
        assert_eq!(took(), took());
    }

    #[test]
    fn a_body_over_the_apis_limit_is_an_overflow() {
        // A proxy ahead of the API answers it, and not always in JSON.
        for too_large in [
            error(413, "request_too_large", "Request exceeds the maximum size"),
            reply(413, json!("<html>413</html>")),
        ] {
            let (outcome, posts, _) = complete(vec![too_large]);
            assert_eq!((outcome, posts), (Err(ModelError::ContextOverflow), 1));
        }
    }

    #[test]
    fn a_long_error_page_is_cut() {
        let page = Ok(HttpResponse {
            status: 403,
            headers: Vec::new(),
            body: "é".repeat(100_000).into_bytes(),
        });
        let Err(ModelError::Other(message)) = complete(vec![page]).0 else {
            panic!("an error page is an error");
        };
        let kept = "é".repeat(MAX_MESSAGE);
        assert_eq!(message, format!("http_403: {kept}…"));
    }

    #[test]
    fn what_no_retry_mends_is_not_retried() {
        let down = error(500, "api_error", "down");
        let (outcome, posts, _) = complete(vec![with_header(down, "X-Should-Retry", "false")]);
        let expected = "api_error: down".to_string();
        assert_eq!((outcome, posts), (Err(ModelError::Other(expected)), 1));

        let (outcome, posts, _) = complete(vec![error(
            401,
            "authentication_error",
            "invalid x-api-key",
        )]);
        let expected = "authentication_error: invalid x-api-key".to_string();
        assert_eq!((outcome, posts), (Err(ModelError::Other(expected)), 1));

        let (outcome, posts, _) = complete(vec![reply(
            429,
            json!({"error": {
                "type": "rate_limit_error",
                "message": "usage limits reached",
                "details": {"error_code": "enforced_spend_limit_reached"}
            }}),
        )]);
        let expected = "rate_limit_error: usage limits reached".to_string();
        assert_eq!((outcome, posts), (Err(ModelError::Other(expected)), 1));
    }
}
