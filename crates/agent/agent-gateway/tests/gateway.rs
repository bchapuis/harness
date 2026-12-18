//! The gateway's obligations (`docs/agent-gateway-spec.md`), driven through the router
//! with no socket. One `LocalSystem` both hosts the agent entities and
//! serves as the gateway's client system: the single-node analogue of nodes
//! that host and a gateway that routes.

use std::sync::Arc;
use std::time::Duration;

use actor::BoxFuture;
use actor::Codec;
use actor::LocalConfig;
use actor::LocalSystem;
use actor_runtime::OsEntropy;
use actor_runtime::TokioClock;
use actor_runtime::TokioSpawner;
use agent::AgentId;
use agent::AgentSystem;
use agent::Budget;
use agent::Kind;
use agent::KindId;
use agent::Kinds;
use agent::Model;
use agent::ModelConfig;
use agent::ModelError;
use agent::ModelRequest;
use agent::ModelResponse;
use agent::Sandbox;
use agent::SandboxConfig;
use agent::SandboxError;
use agent::SandboxProvider;
use agent::Seq;
use agent::TurnId;
use agent::Usage;
use agent_gateway::Gateway;
use agent_gateway::GatewayConfig;
use agent_gateway::auth::InsecureTokens;
use agent_gateway::wire;
use axum::body::Body;
use axum::body::to_bytes;
use axum::http::Request;
use entity::EntityConfig;
use serde_json::Value;
use serde_json::json;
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
        _: &AgentId,
        _: &SandboxConfig,
        _: &std::path::Path,
    ) -> BoxFuture<'static, Result<Arc<dyn Sandbox>, SandboxError>> {
        Box::pin(async { unreachable!("the model calls no tool") })
    }
}

/// A gateway over a system hosting two kinds. `worker`
/// snapshots every six records, so four turns compact its journal.
async fn gateway(config: GatewayConfig) -> Arc<Gateway<Sys>> {
    let kind = |entity: EntityConfig| {
        Kind::new("a prompt")
            .model(ModelConfig {
                id: "test-model".to_string(),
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
                snapshot_every: 10,
                ..EntityConfig::default()
            }),
        );
    let system = LocalSystem::start(
        TokioClock,
        OsEntropy,
        TokioSpawner::current(),
        // The binaries' codec.
        LocalConfig {
            codec: Codec::Postcard,
            ..LocalConfig::default()
        },
    );
    let _hosted = AgentSystem::cluster(
        system.clone(),
        &kinds,
        Arc::new(DoneModel),
        Arc::new(NoSandbox),
    );
    let kinds = [KindId::new("assistant"), KindId::new("worker")];
    agent_gateway::connect(system, &kinds, Arc::new(InsecureTokens), config)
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

/// Submit turn `t-1` of `agent`, of kind `assistant`, with `content`.
async fn prompt(
    gw: &Arc<Gateway<Sys>>,
    agent: &str,
    headers: &[(&str, &str)],
    content: &str,
) -> (u16, String) {
    let uri = format!("/v1/assistant/{agent}/prompt");
    let body = json!({ "turn": "t-1", "content": content, "timeout_secs": 30 }).to_string();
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

/// Agent-gateway §5, §3.1: a prompt runs under the scoped key, and another principal
/// does not reach it.
#[tokio::test]
async fn a_prompt_runs_its_agent_under_its_principal() {
    let gw = gateway(GatewayConfig::default()).await;
    let (status, body) = prompt(&gw, "demo", &[ALICE], "hi").await;
    assert_eq!(status, 200, "{body}");
    let outcome: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(outcome["outcome"]["Ok"]["content"], "done", "{body}");

    let theirs = get(&gw, "/v1/assistant/demo/records", &[BOB]).await;
    assert_eq!(theirs, json!({ "records": [], "base": 0 }));

    // A turn id reused for other content is the client's permanent mistake:
    // a `409`, never a retryable status.
    let (status, body) = prompt(&gw, "demo", &[ALICE], "something else").await;
    assert_eq!((status, code(&body)), (409, json!("turn_conflict")));
}

/// Agent-gateway §7.1: the target a client writes for each route reaches it, and the
/// reply reads back as the body the gateway declares.
#[tokio::test]
async fn a_client_target_reaches_its_route() {
    let gw = gateway(GatewayConfig::default()).await;
    let (kind, turn) = (KindId::new("assistant"), TurnId::new("t-1"));
    let body = serde_json::to_string(&wire::Prompt::new(turn.clone(), "hi")).unwrap();
    let target = wire::target::prompt(&kind, "de mo", Seq::ZERO);
    let (status, _, reply) = send(&gw, "POST", &target, &[ALICE], &body).await;
    assert_eq!(status, 200, "{reply}");
    let reply: wire::Outcome = serde_json::from_str(&reply).unwrap();
    assert_eq!(reply.outcome.unwrap().content(), "done");

    let target = wire::target::records(&kind, "de mo", Seq::ZERO);
    let (_, _, page) = send(&gw, "GET", &target, &[ALICE], "").await;
    let page: wire::Records = serde_json::from_str(&page).unwrap();
    let last = &page.records.last().expect("the run's records").1;
    assert!(matches!(&last.body, wire::RecordBody::RunEnded { turn: t, .. } if t == &turn));

    let target = wire::target::cancel(&kind, "de mo", &turn);
    assert_eq!(send(&gw, "POST", &target, &[ALICE], "").await.0, 204);
}

/// Agent-gateway §5, agent §4.5: an archived agent refuses a new turn with
/// `409 archived` and still answers its ended one, and an archive of an agent
/// no turn created is `404 unknown_agent`.
#[tokio::test]
async fn an_archived_agent_refuses_new_turns_until_it_is_unarchived() {
    let gw = gateway(GatewayConfig::default()).await;
    let kind = KindId::new("assistant");
    let archive = wire::target::archive(&kind, "demo");
    let unarchive = wire::target::unarchive(&kind, "demo");

    let (status, _, body) = send(&gw, "POST", &archive, &[ALICE], "").await;
    assert_eq!((status, code(&body)), (404, json!("unknown_agent")));

    assert_eq!(prompt(&gw, "demo", &[ALICE], "hi").await.0, 200);
    assert_eq!(send(&gw, "POST", &archive, &[ALICE], "").await.0, 204);
    // Another principal's `demo` is another agent, which no turn created.
    assert_eq!(send(&gw, "POST", &archive, &[BOB], "").await.0, 404);

    let next = json!({ "turn": "t-2", "content": "more" }).to_string();
    let uri = "/v1/assistant/demo/prompt";
    let (status, _, body) = send(&gw, "POST", uri, &[ALICE], &next).await;
    assert_eq!((status, code(&body)), (409, json!("archived")));
    let (status, body) = prompt(&gw, "demo", &[ALICE], "hi").await;
    assert_eq!(status, 200, "an ended turn still answers: {body}");

    assert_eq!(send(&gw, "POST", &unarchive, &[ALICE], "").await.0, 204);
    let (status, _, body) = send(&gw, "POST", uri, &[ALICE], &next).await;
    assert_eq!(status, 200, "{body}");
}

/// Agent-gateway §5, agent §4.5: a deleted agent is gone for good. Its journal
/// reads as one tombstone, and a prompt, an archive, and an unarchive each
/// answer `410 deleted`, while a repeated delete succeeds.
#[tokio::test]
async fn a_deleted_agent_is_gone_and_its_id_is_retired() {
    let gw = gateway(GatewayConfig::default()).await;
    let kind = KindId::new("assistant");
    let agent = wire::target::agent(&kind, "demo");
    assert_eq!(prompt(&gw, "demo", &[ALICE], "hi").await.0, 200);
    assert_eq!(prompt(&gw, "demo", &[BOB], "hi").await.0, 200);

    assert_eq!(send(&gw, "DELETE", &agent, &[ALICE], "").await.0, 204);
    assert_eq!(send(&gw, "DELETE", &agent, &[ALICE], "").await.0, 204);

    let (status, body) = prompt(&gw, "demo", &[ALICE], "hi").await;
    assert_eq!((status, code(&body)), (410, json!("deleted")));
    for target in [
        wire::target::archive(&kind, "demo"),
        wire::target::unarchive(&kind, "demo"),
    ] {
        let (status, _, body) = send(&gw, "POST", &target, &[ALICE], "").await;
        assert_eq!((status, code(&body)), (410, json!("deleted")), "{target}");
    }
    // The delete compacted the journal: nothing of the run is left to read.
    let page = get(&gw, "/v1/assistant/demo/records", &[ALICE]).await;
    assert_eq!(page["records"], json!([]), "{page}");
    assert_ne!(page["base"], json!(0), "{page}");

    // Another principal's agent of the same name is untouched.
    let (status, body) = prompt(&gw, "demo", &[BOB], "hi").await;
    assert_eq!(status, 200, "{body}");
}

/// Agent-gateway §3.1, §5: no route under `/v1` answers without a verified token.
#[tokio::test]
async fn every_v1_route_requires_a_token() {
    let gw = gateway(GatewayConfig::default()).await;
    let routes = [
        ("POST", "/v1/assistant/demo/prompt"),
        ("GET", "/v1/assistant/demo/records"),
        ("GET", "/v1/assistant/demo/stream?turn=t-1"),
        ("POST", "/v1/assistant/demo/cancel?turn=t-1"),
        ("POST", "/v1/assistant/demo/archive"),
        ("POST", "/v1/assistant/demo/unarchive"),
        ("DELETE", "/v1/assistant/demo"),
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
    let records = get(&gw, "/v1/assistant/demo/records", &[ALICE]).await;
    assert_eq!(
        records,
        json!({ "records": [], "base": 0 }),
        "a refusal has no effect"
    );
}

/// Agent-gateway §5, §3.1: the token is checked before anything is parsed or
/// routed, so a request that is also malformed, or names no route or a method
/// its route does not take, is answered `401` without one.
#[tokio::test]
async fn a_request_without_a_token_is_refused_before_it_is_parsed_or_routed() {
    let gw = gateway(GatewayConfig::default()).await;
    for (method, uri) in [
        ("GET", "/v1/assistant/demo/records?from=minus-one"),
        ("GET", "/v1/assistant/demo/stream"),
        ("POST", "/v1/assistant/demo/cancel"),
        ("GET", "/v1/assistant/%FF/records"),
        ("GET", "/v1/assistant/demo/nope"),
        ("GET", "/v1"),
        ("PUT", "/v1/assistant/demo/records"),
    ] {
        let (status, challenge, body) = send(&gw, method, uri, &[], "").await;
        assert_eq!(status, 401, "{method} {uri}: {body}");
        assert_eq!(challenge.as_deref(), Some("Bearer"), "{method} {uri}");
        assert_eq!(code(&body), "unauthorized", "{method} {uri}");
    }
}

/// Agent-gateway §3.1, §7.3: a query or path that does not parse, a path that
/// names no route, and a method a route does not take each fail in the
/// envelope under a registered code.
#[tokio::test]
async fn an_unparsed_or_unrouted_request_fails_in_the_envelope() {
    let gw = gateway(GatewayConfig::default()).await;
    for (method, uri, headers, status, expected) in [
        (
            "GET",
            "/v1/assistant/demo/records?from=minus-one",
            &[ALICE][..],
            400,
            "bad_request",
        ),
        (
            "GET",
            "/v1/assistant/demo/stream",
            &[ALICE],
            400,
            "bad_request",
        ),
        (
            "POST",
            "/v1/assistant/demo/cancel",
            &[ALICE],
            400,
            "bad_request",
        ),
        (
            "GET",
            "/v1/assistant/%FF/records",
            &[ALICE],
            400,
            "bad_request",
        ),
        ("GET", "/v1/assistant/demo/nope", &[ALICE], 404, "not_found"),
        ("GET", "/v1", &[ALICE], 404, "not_found"),
        (
            "PUT",
            "/v1/assistant/demo/records",
            &[ALICE],
            405,
            "method_not_allowed",
        ),
        ("GET", "/nope", &[], 404, "not_found"),
        ("GET", "/v10", &[], 404, "not_found"),
        ("POST", "/healthz", &[], 405, "method_not_allowed"),
    ] {
        let (got, _, body) = send(&gw, method, uri, headers, "").await;
        assert_eq!(
            (got, code(&body)),
            (status, json!(expected)),
            "{method} {uri}"
        );
    }

    // A `405` names the methods the route does take.
    let request = Request::builder()
        .method("PUT")
        .uri("/v1/assistant/demo/records")
        .header(ALICE.0, ALICE.1)
        .body(Body::empty())
        .unwrap();
    let response = agent_gateway::router(gw.clone())
        .oneshot(request)
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), 405);
    let allow = response.headers().get("allow").expect("an Allow header");
    assert_eq!(allow, "GET,HEAD");
}

/// Agent-gateway §4, §5: an unknown kind, a malformed agent id, and a malformed
/// body each fail in the envelope before anything is recorded.
#[tokio::test]
async fn a_malformed_or_unknown_request_records_nothing() {
    let gw = gateway(GatewayConfig::default()).await;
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
    let records = get(&gw, "/v1/assistant/demo/records", &[ALICE]).await;
    assert_eq!(records, json!({ "records": [], "base": 0 }));
}

/// Agent-gateway §6: a requested wait is clamped to the ceiling, and the body is
/// bounded.
#[tokio::test]
async fn the_limits_bound_the_wait_and_the_body() {
    let gw = gateway(GatewayConfig {
        max_timeout_secs: 0,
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
    let gw = gateway(GatewayConfig::default()).await;
    assert_eq!(send(&gw, "GET", "/readyz", &[], "").await.0, 200);
    gw.drain();
    assert_eq!(send(&gw, "GET", "/readyz", &[], "").await.0, 503);
    assert_eq!(send(&gw, "GET", "/healthz", &[], "").await.0, 200);
}

/// Agent-gateway §6: a streamed prompt ends with `outcome` after the run's records,
/// with `outcome` alone when the run ended behind the cursor, and with
/// `error` when its submit is refused.
#[tokio::test]
async fn a_streamed_prompt_ends_with_its_outcome_or_its_error() {
    let gw = gateway(GatewayConfig::default()).await;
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

/// Agent-gateway §6: a follow stream ends after the batch holding its turn's
/// `RunEnded`, or at once when the turn ended behind the cursor.
#[tokio::test]
async fn a_follow_stream_ends_once_its_turn_has() {
    let gw = gateway(GatewayConfig::default()).await;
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

/// Agent-gateway §6, §7.1: once a snapshot subsumes an agent's oldest records, a
/// page reports the base and a stream says `truncated` before the records
/// that survive; neither passes the gap off as the whole history.
#[tokio::test]
async fn compaction_is_reported_never_skipped_silently() {
    let gw = gateway(GatewayConfig::default()).await;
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
