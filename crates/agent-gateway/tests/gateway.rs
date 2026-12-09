//! The edge's obligations (`docs/edge-spec.md`), driven through the router
//! with no socket. One `LocalSystem` both hosts the session and directory
//! entities and serves as the gateway's client system: the single-node
//! analogue of nodes that host and a gateway that routes.

use std::sync::Arc;
use std::time::Duration;

use actor_core::BoxFuture;
use actor_core::LocalSystem;
use actor_runtime::OsEntropy;
use actor_runtime::TokioClock;
use actor_runtime::TokioSpawner;
use agent::Budget;
use agent::Harness;
use agent::Kind;
use agent::KindId;
use agent::Kinds;
use agent::Model;
use agent::ModelError;
use agent::ModelParams;
use agent::ModelRequest;
use agent::ModelResponse;
use agent::Sandbox;
use agent::SandboxError;
use agent::SandboxProfile;
use agent::SandboxProvider;
use agent::Seq;
use agent::SessionId;
use agent::TurnId;
use agent::Usage;
use agent_gateway::Gateway;
use agent_gateway::Limits;
use agent_gateway::auth::InsecureTokens;
use agent_gateway::wire;
use axum::body::Body;
use axum::body::to_bytes;
use axum::http::Request;
use entity::Entities;
use entity::EntityConfig;
use entity::EntityExt;
use serde_json::Value;
use serde_json::json;
use tenancy::Directory;
use tower::ServiceExt;

type Sys = LocalSystem<TokioClock, OsEntropy, TokioSpawner>;

/// Ends every run with one final message and no tool call, so the sandbox is
/// never opened.
struct DoneModel;
impl Model for DoneModel {
    fn complete(&self, _: ModelRequest) -> BoxFuture<'static, Result<ModelResponse, ModelError>> {
        Box::pin(async {
            Ok(ModelResponse {
                content: "done".to_string(),
                calls: Vec::new(),
                usage: Usage {
                    input_tokens: 1,
                    output_tokens: 1,
                },
            })
        })
    }
}

struct NoSandbox;
impl SandboxProvider for NoSandbox {
    fn open(
        &self,
        _: &SessionId,
        _: &SandboxProfile,
        _: &std::path::Path,
    ) -> BoxFuture<'static, Result<Arc<dyn Sandbox>, SandboxError>> {
        Box::pin(async { unreachable!("the model calls no tool") })
    }
}

/// A gateway over a system hosting two kinds and the directory. `worker`
/// snapshots every six records, so four turns compact its journal.
async fn gateway(limits: Limits) -> Arc<Gateway<Sys>> {
    let kind = |entity: EntityConfig| {
        Kind::new("a prompt")
            .model(ModelParams {
                model: "test-model".to_string(),
                max_tokens: 64,
            })
            .entity(entity)
            .budget(Budget::new(1_000_000, 100))
    };
    let kinds = Kinds::new()
        .register(KindId::new("assistant"), kind(EntityConfig::default()))
        .register(
            KindId::new("worker"),
            kind(EntityConfig {
                snapshot_every: 6,
                ..EntityConfig::default()
            }),
        );
    let system = LocalSystem::new(TokioClock, OsEntropy, TokioSpawner::current());
    let _hosted = Harness::cluster(
        system.clone(),
        &kinds,
        Arc::new(DoneModel),
        Arc::new(NoSandbox),
    );
    let _directory: Entities<Directory<Sys>> = system.entities(EntityConfig::default());
    let kinds = [KindId::new("assistant"), KindId::new("worker")];
    agent_gateway::connect(system, &kinds, Arc::new(InsecureTokens), limits)
        .await
        .expect("discovery on one system is immediate")
}

const ALICE: (&str, &str) = ("authorization", "Bearer alice");
const BOB: (&str, &str) = ("authorization", "Bearer bob");
const SSE: (&str, &str) = ("accept", "text/event-stream");

/// One request through the router: the status, the `WWW-Authenticate` header,
/// and the whole body, which a stream must end within ten seconds.
async fn send(
    gw: &Arc<Gateway<Sys>>,
    method: &str,
    uri: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> (u16, Option<String>, String) {
    let mut request = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json");
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let request = request.body(Body::from(body.to_string())).unwrap();
    let response = agent_gateway::router(gw.clone())
        .oneshot(request)
        .await
        .unwrap();
    let status = response.status().as_u16();
    let challenge = response
        .headers()
        .get("www-authenticate")
        .map(|v| v.to_str().unwrap().to_string());
    let body = to_bytes(response.into_body(), usize::MAX);
    let body = tokio::time::timeout(Duration::from_secs(10), body)
        .await
        .expect("the response ends")
        .unwrap();
    (status, challenge, String::from_utf8(body.to_vec()).unwrap())
}

/// Submit turn `t-1` of the `assistant` session `session` with `content`.
async fn prompt(
    gw: &Arc<Gateway<Sys>>,
    session: &str,
    headers: &[(&str, &str)],
    content: &str,
) -> (u16, String) {
    let uri = format!("/v1/assistant/{session}/prompt");
    let body = json!({ "turn": "t-1", "content": content, "within_secs": 30 }).to_string();
    let (status, _, body) = send(gw, "POST", &uri, headers, &body).await;
    (status, body)
}

async fn get(gw: &Arc<Gateway<Sys>>, uri: &str, headers: &[(&str, &str)]) -> Value {
    let (status, _, body) = send(gw, "GET", uri, headers, "").await;
    assert_eq!(status, 200, "{uri}: {body}");
    serde_json::from_str(&body).unwrap()
}

fn code(body: &str) -> Value {
    serde_json::from_str::<Value>(body).unwrap()["error"]["code"].take()
}

/// Edge §4.3, §4.7, §4.8: a prompt runs under the scoped key and records its
/// root session, and another principal reaches neither.
#[tokio::test]
async fn a_prompt_runs_its_session_under_its_principal() {
    let gw = gateway(Limits::default()).await;
    let (status, body) = prompt(&gw, "demo", &[ALICE], "hi").await;
    assert_eq!(status, 200, "{body}");
    let outcome: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(outcome["outcome"]["Ok"]["content"], "done", "{body}");

    let listing = get(&gw, "/v1/sessions?kind=assistant", &[ALICE]).await;
    assert_eq!(
        listing,
        json!({ "sessions": [{ "session": "demo", "label": "demo" }] })
    );
    let listing = get(&gw, "/v1/sessions?kind=assistant", &[BOB]).await;
    assert_eq!(listing, json!({ "sessions": [] }));
    let theirs = get(&gw, "/v1/assistant/demo/records", &[BOB]).await;
    assert_eq!(theirs, json!({ "records": [], "base": 0 }));

    // A turn id reused for other content is the client's permanent mistake:
    // a `409`, never a retryable status.
    let (status, body) = prompt(&gw, "demo", &[ALICE], "something else").await;
    assert_eq!((status, code(&body)), (409, json!("turn_conflict")));
}

/// Edge §5.1: the target a client writes for each route reaches it, and the
/// reply reads back as the body the edge declares.
#[tokio::test]
async fn a_client_target_reaches_its_route() {
    let gw = gateway(Limits::default()).await;
    let (kind, turn) = (KindId::new("assistant"), TurnId::new("t-1"));
    let body = serde_json::to_string(&wire::Prompt::new(turn.clone(), "hi")).unwrap();
    let target = wire::target::prompt(&kind, "de mo", Seq::ZERO);
    let (status, _, reply) = send(&gw, "POST", &target, &[ALICE], &body).await;
    assert_eq!(status, 200, "{reply}");
    let reply: wire::Outcome = serde_json::from_str(&reply).unwrap();
    assert_eq!(reply.outcome.unwrap().text(), "done");

    let target = wire::target::records(&kind, "de mo", Seq::ZERO);
    let (_, _, page) = send(&gw, "GET", &target, &[ALICE], "").await;
    let page: wire::Records = serde_json::from_str(&page).unwrap();
    let last = &page.records.last().expect("the run's records").1;
    assert!(matches!(&last.body, wire::RecordBody::RunEnded { turn: t, .. } if t == &turn));

    let target = wire::target::cancel(&kind, "de mo", &turn);
    assert_eq!(send(&gw, "POST", &target, &[ALICE], "").await.0, 204);

    let target = wire::target::sessions(&kind);
    let (_, _, listing) = send(&gw, "GET", &target, &[ALICE], "").await;
    let listing: wire::Sessions = serde_json::from_str(&listing).unwrap();
    let entry = wire::SessionEntry {
        label: "de mo".to_string(),
        session: "de mo".to_string(),
    };
    assert_eq!(listing.sessions, [entry]);
}

/// Edge §3.1, §4.2: no route under `/v1` answers without a verified token.
#[tokio::test]
async fn every_v1_route_requires_a_token() {
    let gw = gateway(Limits::default()).await;
    let routes = [
        ("POST", "/v1/assistant/demo/prompt"),
        ("GET", "/v1/assistant/demo/records"),
        ("GET", "/v1/assistant/demo/stream?turn=t-1"),
        ("POST", "/v1/assistant/demo/cancel?turn=t-1"),
        ("GET", "/v1/sessions?kind=assistant"),
    ];
    let rejected = ("authorization", "Bearer not/a/principal");
    for (method, uri) in routes {
        for headers in [&[][..], &[rejected]] {
            let body = r#"{"turn":"t-1","content":"hi"}"#;
            let (status, challenge, body) = send(&gw, method, uri, headers, body).await;
            assert_eq!(status, 401, "{method} {uri}: {body}");
            assert_eq!(challenge.as_deref(), Some("Bearer"), "{method} {uri}");
            assert_eq!(code(&body), "unauthorized", "{method} {uri}");
        }
    }
    let listing = get(&gw, "/v1/sessions?kind=assistant", &[ALICE]).await;
    assert_eq!(
        listing,
        json!({ "sessions": [] }),
        "a refusal has no effect"
    );
}

/// Edge §4.1, §4.3: an unknown kind, a malformed session id, and a malformed
/// body each fail in the envelope before anything is recorded.
#[tokio::test]
async fn a_malformed_or_unknown_request_records_nothing() {
    let gw = gateway(Limits::default()).await;
    let prompt = r#"{"turn":"t-1","content":"hi"}"#;
    for (uri, body, status, expected) in [
        ("/v1/nope/demo/prompt", prompt, 404, "unknown_kind"),
        ("/v1/assistant/a%2Fb/prompt", prompt, 400, "bad_request"),
        (
            "/v1/assistant/demo/prompt",
            r#"{"turn":"t-1""#,
            400,
            "bad_request",
        ),
    ] {
        let (got, _, body) = send(&gw, "POST", uri, &[ALICE], body).await;
        assert_eq!((got, code(&body)), (status, json!(expected)), "{uri}");
    }
    let listing = get(&gw, "/v1/sessions?kind=assistant", &[ALICE]).await;
    assert_eq!(listing, json!({ "sessions": [] }));
}

/// Edge §4.5: a requested wait is clamped to the ceiling, and the body is
/// bounded.
#[tokio::test]
async fn the_limits_bound_the_wait_and_the_body() {
    let gw = gateway(Limits {
        max_within_secs: 0,
        max_body_bytes: 64,
    })
    .await;
    let (status, body) = prompt(&gw, "demo", &[ALICE], "hi").await;
    assert_eq!((status, code(&body)), (504, json!("timeout")));
    let (status, body) = prompt(&gw, "demo", &[ALICE], &"x".repeat(64)).await;
    assert_eq!((status, code(&body)), (400, json!("bad_request")));
}

#[tokio::test]
async fn readiness_fails_once_draining_and_liveness_does_not() {
    let gw = gateway(Limits::default()).await;
    assert_eq!(send(&gw, "GET", "/readyz", &[], "").await.0, 200);
    gw.drain();
    assert_eq!(send(&gw, "GET", "/readyz", &[], "").await.0, 503);
    assert_eq!(send(&gw, "GET", "/healthz", &[], "").await.0, 200);
}

/// Edge §4.6: a streamed prompt ends with `outcome` after the run's records,
/// with `outcome` alone when the run ended behind the cursor, and with
/// `error` when its submit is refused.
#[tokio::test]
async fn a_streamed_prompt_ends_with_its_outcome_or_its_error() {
    let gw = gateway(Limits::default()).await;
    let (status, stream) = prompt(&gw, "demo", &[ALICE, SSE], "hi").await;
    assert_eq!(status, 200);
    let records = stream.find("event: records").expect("the run's records");
    let ended = stream.find("RunEnded").expect("the batch ending the run");
    let id = stream.find("\nid: ").expect("the batch's sequence number");
    let outcome = stream.find("event: outcome").expect("the last event");
    assert!(records < ended && ended < id && id < outcome, "{stream}");

    // `Last-Event-ID` is the cursor, and `RunEnded` lies behind it.
    let behind = [ALICE, SSE, ("last-event-id", "1000")];
    let (_, stream) = prompt(&gw, "demo", &behind, "hi").await;
    assert!(stream.starts_with("event: outcome"), "{stream}");
    assert!(stream.contains("done"), "{stream}");
    assert!(!stream.contains("event: records"), "{stream}");

    let (_, stream) = prompt(&gw, "demo", &behind, "something else").await;
    assert!(stream.starts_with("event: error"), "{stream}");
    assert!(stream.contains("turn_conflict"), "{stream}");
    assert!(!stream.contains("event: outcome"), "{stream}");
}

/// Edge §4.6: a follow stream ends after the batch holding its turn's
/// `RunEnded`, or at once when the turn ended behind the cursor.
#[tokio::test]
async fn a_follow_stream_ends_once_its_turn_has() {
    let gw = gateway(Limits::default()).await;
    let (status, _) = prompt(&gw, "demo", &[ALICE], "hi").await;
    assert_eq!(status, 200);

    let (_, _, stream) = send(
        &gw,
        "GET",
        "/v1/assistant/demo/stream?turn=t-1",
        &[ALICE],
        "",
    )
    .await;
    let ended = stream.find("RunEnded").expect("the run's records replay");
    let end = stream.find("event: end").expect("the stream ends");
    assert!(ended < end, "{stream}");

    let uri = "/v1/assistant/demo/stream?turn=t-1&from=1000";
    let (_, _, stream) = send(&gw, "GET", uri, &[ALICE], "").await;
    assert!(stream.starts_with("event: end"), "{stream}");
}

/// Edge §4.6, §5.1: once a snapshot subsumes a session's oldest records, a
/// page reports the base and a stream says `truncated` before the records
/// that survive; neither passes the gap off as the whole history.
#[tokio::test]
async fn compaction_is_reported_never_skipped_silently() {
    let gw = gateway(Limits::default()).await;
    for turn in ["t-1", "t-2", "t-3", "t-4"] {
        let body = json!({ "turn": turn, "content": "hi" }).to_string();
        let (status, _, body) = send(&gw, "POST", "/v1/worker/demo/prompt", &[ALICE], &body).await;
        assert_eq!(status, 200, "{body}");
    }

    let page = get(&gw, "/v1/worker/demo/records?from=0", &[ALICE]).await;
    let base = page["base"].as_u64().unwrap();
    assert!(base > 0, "compaction ran: {page}");
    let first = page["records"][0][0].as_u64().expect("a surviving record");
    assert!(first > base, "{page}");

    let uri = "/v1/worker/demo/stream?turn=t-4&from=0";
    let (_, _, stream) = send(&gw, "GET", uri, &[ALICE], "").await;
    let truncated = format!("event: truncated\ndata: {{\"base\":{base}}}\nid: {base}\n");
    assert!(stream.starts_with(&truncated), "{stream}");
    assert!(stream.contains("event: records"), "{stream}");
}
