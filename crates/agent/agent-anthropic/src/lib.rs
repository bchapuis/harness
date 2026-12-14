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
use serde_json::Value;
use serde_json::json;

#[derive(Clone, Debug)]
pub struct HttpResponse {
    pub status: u16,
    pub body: Vec<u8>,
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
const VERSION: &str = "2023-06-01";

/// A failed call is retried after 0.5 s, 1 s, and 2 s, each plus up to one
/// `BACKOFF` of jitter, then its error is returned.
const RETRIES: u32 = 3;
const BACKOFF: Duration = Duration::from_millis(500);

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
        let body = serde_json::to_vec(&encode(&req)).expect("request encodes");
        let headers = [
            ("x-api-key", self.api_key.as_str()),
            ("anthropic-version", VERSION),
            ("content-type", "application/json"),
        ]
        .map(|(name, value)| (name.to_string(), value.to_string()));
        let http = Arc::clone(&self.http);
        let clock = self.clock.clone();
        // Drawn before the future exists, so the schedule depends on the seed
        // and the order of calls, never on how the future is polled.
        let mut backoffs = Vec::new();
        for n in 0..RETRIES {
            let jitter = self.entropy.next_u64() % BACKOFF.as_nanos() as u64;
            backoffs.push(BACKOFF * (1 << n) + Duration::from_nanos(jitter));
        }
        let mut backoffs = backoffs.into_iter();
        Box::pin(async move {
            loop {
                let outcome = match http.post(PATH, &headers, body.clone()).await {
                    Ok(response) => classify(&response),
                    Err(HttpError(e)) => Err(ModelError::Other(format!("transport: {e}"))),
                };
                // A completion has no side effect, so retrying one is safe;
                // a request the API refuses as malformed or too long would be
                // refused again (§3.1).
                match (outcome, backoffs.next()) {
                    (
                        Err(
                            ModelError::RateLimited | ModelError::Overloaded | ModelError::Other(_),
                        ),
                        Some(delay),
                    ) => clock.sleep(delay).await,
                    (outcome, _) => return outcome,
                }
            }
        })
    }
}

/// The request body. Consecutive blocks of one role merge into one message,
/// which the API requires of tool results answering one assistant turn.
fn encode(req: &ModelRequest) -> Value {
    let mut messages: Vec<(&str, Vec<Value>)> = Vec::new();
    let mut push = |role: &'static str, block: Value| match messages.last_mut() {
        Some((last, blocks)) if *last == role => blocks.push(block),
        _ => messages.push((role, vec![block])),
    };
    for entry in req.transcript.iter() {
        match entry {
            TranscriptEntry::User(text) => push("user", json!({"type": "text", "text": text})),
            TranscriptEntry::Assistant { content, calls } => {
                if !content.is_empty() {
                    push("assistant", json!({"type": "text", "text": content}));
                }
                for call in calls {
                    push(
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
                push(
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
            TranscriptEntry::WorkspaceReset => push(
                "user",
                json!({"type": "text", "text": WORKSPACE_RESET_NOTICE}),
            ),
        }
    }
    let messages: Vec<Value> = messages
        .into_iter()
        .map(|(role, content)| json!({"role": role, "content": content}))
        .collect();
    let mut body = json!({
        "model": req.config.id,
        "max_tokens": req.config.max_tokens,
        "system": req.system_prompt,
        "messages": messages,
    });
    if !req.tools.is_empty() {
        body["tools"] = req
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
    }
    body
}

#[derive(Deserialize)]
struct ApiResponse {
    content: Vec<ContentBlock>,
    usage: ApiUsage,
}

#[derive(Deserialize)]
struct ApiUsage {
    input_tokens: u64,
    output_tokens: u64,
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
}

/// Map a completed exchange onto a response or the `ModelError` taxonomy
/// (§3.1).
fn classify(response: &HttpResponse) -> Result<ModelResponse, ModelError> {
    if response.status == 200 {
        let parsed: ApiResponse = serde_json::from_slice(&response.body)
            .map_err(|e| ModelError::Other(format!("malformed response body: {e}")))?;
        let mut content = String::new();
        let mut calls = Vec::new();
        for block in parsed.content {
            match block {
                ContentBlock::Text { text } => content.push_str(&text),
                ContentBlock::ToolUse { id, name, input } => calls.push(ToolCall {
                    id: CallId::new(id),
                    name,
                    input,
                }),
                ContentBlock::Other => {}
            }
        }
        return Ok(ModelResponse {
            content,
            calls,
            usage: Usage {
                input_tokens: parsed.usage.input_tokens,
                output_tokens: parsed.usage.output_tokens,
            },
        });
    }
    let detail = serde_json::from_slice::<ApiError>(&response.body)
        .map(|e| e.error)
        .unwrap_or(ApiErrorBody {
            kind: format!("http_{}", response.status),
            message: String::from_utf8_lossy(&response.body).into_owned(),
        });
    Err(match (response.status, detail.kind.as_str()) {
        (429, _) => ModelError::RateLimited,
        (529, _) | (_, "overloaded_error") => ModelError::Overloaded,
        // The API reports an over-long prompt as an invalid request.
        (400, _) if detail.message.contains("prompt is too long") => ModelError::ContextOverflow,
        (400, _) | (_, "invalid_request_error") => ModelError::InvalidRequest(detail.message),
        _ => ModelError::Other(format!("{}: {}", detail.kind, detail.message)),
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
            body: serde_json::to_vec(&body).expect("encode"),
        })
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
            encode(&request()),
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
            })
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

    #[test]
    fn pressure_and_transport_failures_are_retried_with_backoff_up_to_a_bound() {
        let (outcome, posts, took) = complete(vec![
            error(429, "rate_limit_error", "slow down"),
            error(529, "overloaded_error", "busy"),
            Err(HttpError("connection reset".to_string())),
            done(),
        ]);
        assert!(outcome.is_ok());
        assert_eq!(posts, 4);
        // 0.5 s, 1 s, and 2 s, each with under 0.5 s of jitter.
        assert!(took >= Duration::from_millis(3_500) && took < Duration::from_secs(5));

        let limited = || error(429, "rate_limit_error", "slow down");
        let (outcome, posts, _) = complete(vec![limited(), limited(), limited(), limited()]);
        assert_eq!((outcome, posts), (Err(ModelError::RateLimited), 4));
    }
}
