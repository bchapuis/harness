//! The HTTP/SSE gateway of an agent cluster, specified by `docs/agent-gateway-spec.md`.
//!
//! On a system that has joined the cluster transport as a client, [`connect`]
//! resolves the kinds through discovery, and [`router`] serves the routes of
//! agent-gateway §7.1 over them. A request under `/v1` has its bearer token
//! verified before it is routed. An agent route then scopes the agent id under
//! the token's principal ([`auth`]) and calls the agent's entity directly
//! through an agent system (agent §3.4); a stream follows one turn there. The
//! gateway hosts no entity and holds no durable state. What it puts on the
//! wire is declared in [`wire`], for it and for its clients.

pub mod auth;
pub mod wire;

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::RwLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use actor::CallError;
use agent::AgentId;
use agent::AgentRef;
use agent::AgentSystem;
use agent::ArchiveError;
use agent::EntityError;
use agent::Followed;
use agent::KindId;
use agent::PromptError;
use agent::RunOutcome;
use agent::Seq;
use agent::SubmitError;
use agent::Turn;
use agent::TurnFollower;
use agent::TurnId;
use axum::Json;
use axum::Router;
use axum::extract::DefaultBodyLimit;
use axum::extract::FromRequestParts;
use axum::extract::Path;
use axum::extract::Query;
use axum::extract::Request;
use axum::extract::State;
use axum::extract::rejection::JsonRejection;
use axum::http::HeaderMap;
use axum::http::StatusCode;
use axum::http::header::ACCEPT;
use axum::http::header::AUTHORIZATION;
use axum::http::header::WWW_AUTHENTICATE;
use axum::http::request::Parts;
use axum::middleware::Next;
use axum::response::IntoResponse;
use axum::response::Response;
use axum::response::Sse;
use axum::response::sse::Event;
use axum::response::sse::KeepAlive;
use axum::routing::delete;
use axum::routing::get;
use axum::routing::post;
use entity::EntitySystem;
use futures::future::Either;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use tokio::task::JoinError;
use tokio::task::JoinHandle;

use crate::auth::PrincipalId;
use crate::auth::TokenVerifier;
use crate::wire::StreamEvent;

/// What one request may hold (agent-gateway §6).
pub struct GatewayConfig {
    /// The ceiling on a prompt's wait: a larger `timeout_secs` is clamped to it.
    pub max_timeout_secs: u64,
    /// The largest request body accepted, in bytes.
    pub max_body_bytes: usize,
}

impl Default for GatewayConfig {
    fn default() -> GatewayConfig {
        GatewayConfig {
            max_timeout_secs: 3600,
            max_body_bytes: 1 << 20,
        }
    }
}

/// The state every request shares.
pub struct Gateway<S: EntitySystem> {
    agent_system: AgentSystem<S>,
    tokens: RwLock<Arc<dyn TokenVerifier>>,
    config: GatewayConfig,
    ready: AtomicBool,
}

impl<S: EntitySystem> Gateway<S> {
    /// Replace the token verifier while serving: a rotation drops no
    /// connection (agent-gateway §3.2).
    pub fn reload_tokens(&self, tokens: Arc<dyn TokenVerifier>) {
        *self.tokens.write().expect("the lock is never poisoned") = tokens;
    }

    /// Fail `/readyz` from now on, so a load balancer stops routing here
    /// before the server drains.
    pub fn drain(&self) {
        self.ready.store(false, Ordering::Relaxed);
    }
}

/// How long [`connect`] waits for discovery.
const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(30);

/// Wait until every kind in `kinds` has resolved through discovery (agent-gateway §4),
/// then build the [`Gateway`].
pub async fn connect<S: EntitySystem>(
    system: S,
    kinds: &[KindId],
    tokens: Arc<dyn TokenVerifier>,
    config: GatewayConfig,
) -> Result<Arc<Gateway<S>>, String> {
    let deadline = system.now() + DISCOVERY_TIMEOUT;
    loop {
        if let Some(agent_system) = AgentSystem::client(system.clone(), kinds) {
            return Ok(Arc::new(Gateway {
                agent_system,
                tokens: RwLock::new(tokens),
                config,
                ready: AtomicBool::new(true),
            }));
        }
        if system.now() >= deadline {
            return Err(
                "no host's activator gossiped into the client within the discovery timeout: is the \
                 cluster up, the --secret matching, and this client admitted with --client on the \
                 nodes?"
                    .to_string(),
            );
        }
        system.sleep(Duration::from_millis(200)).await;
    }
}

/// The routes of agent-gateway §7.1 over a connected gateway.
pub fn router<S: EntitySystem>(gateway: Arc<Gateway<S>>) -> Router {
    Router::new()
        .route(wire::PROMPT, post(prompt::<S>))
        .route(wire::RECORDS, get(records::<S>))
        .route(wire::STREAM, get(stream::<S>))
        .route(wire::CANCEL, post(cancel::<S>))
        .route(wire::ARCHIVE, post(archive::<S>))
        .route(wire::UNARCHIVE, post(unarchive::<S>))
        .route(wire::AGENT, delete(delete_agent::<S>))
        .route(wire::HEALTHZ, get(|| async { "ok" }))
        .route(wire::READYZ, get(readyz::<S>))
        .fallback(no_route)
        .method_not_allowed_fallback(wrong_method)
        .layer(DefaultBodyLimit::max(gateway.config.max_body_bytes))
        .layer(axum::middleware::from_fn_with_state(
            gateway.clone(),
            authenticate::<S>,
        ))
        .layer(axum::middleware::from_fn(log_request))
        .with_state(gateway)
}

/// A path no route matches. Under `/v1` its token was verified first.
async fn no_route() -> GatewayError {
    GatewayError::new(StatusCode::NOT_FOUND, "not_found", "no such route")
}

/// A route asked with a method it does not take.
async fn wrong_method() -> GatewayError {
    let message = "the route does not take this method";
    GatewayError::new(
        StatusCode::METHOD_NOT_ALLOWED,
        "method_not_allowed",
        message,
    )
}

async fn readyz<S: EntitySystem>(State(gw): State<Arc<Gateway<S>>>) -> (StatusCode, &'static str) {
    if gw.ready.load(Ordering::Relaxed) {
        (StatusCode::OK, "ready")
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "draining")
    }
}

/// One line per request, the probes excepted. The path never carries the
/// token (agent-gateway §8), and latency is left out: time is read through the clock
/// seam only (actor §10).
async fn log_request(req: Request, next: Next) -> Response {
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let resp = next.run(req).await;
    if path != wire::HEALTHZ && path != wire::READYZ {
        eprintln!("[gateway] {method} {path} -> {}", resp.status().as_u16());
    }
    resp
}

/// A failure as a client sees it: the envelope of agent-gateway §7.1 and the codes
/// of agent-gateway §7.3. A run that ran and failed is never one (agent-gateway §3.1).
struct GatewayError {
    status: StatusCode,
    code: &'static str,
    message: String,
}

impl GatewayError {
    fn new(status: StatusCode, code: &'static str, message: impl ToString) -> GatewayError {
        let message = message.to_string();
        GatewayError {
            status,
            code,
            message,
        }
    }

    fn bad_request(message: impl ToString) -> GatewayError {
        GatewayError::new(StatusCode::BAD_REQUEST, "bad_request", message)
    }

    fn failure(&self) -> wire::Failure {
        wire::Failure {
            code: self.code.to_string(),
            message: self.message.clone(),
        }
    }
}

impl From<EntityError> for GatewayError {
    fn from(e: EntityError) -> GatewayError {
        let (status, code) = match &e {
            EntityError::Call(CallError::Timeout) => (StatusCode::GATEWAY_TIMEOUT, "timeout"),
            EntityError::Call(CallError::Unreachable | CallError::MailboxFull)
            | EntityError::Unavailable(_)
            | EntityError::NotLeader(_) => (StatusCode::SERVICE_UNAVAILABLE, "unavailable"),
            EntityError::Call(_) => (StatusCode::BAD_GATEWAY, "upstream"),
        };
        GatewayError::new(status, code, e)
    }
}

impl From<PromptError> for GatewayError {
    fn from(e: PromptError) -> GatewayError {
        let reject = match e {
            PromptError::Entity(e) => return e.into(),
            PromptError::Rejected(reject) => reject,
        };
        let (status, code) = match reject {
            SubmitError::ContentConflict { .. } => (StatusCode::CONFLICT, "turn_conflict"),
            SubmitError::KindMismatch { .. } => (StatusCode::CONFLICT, "kind_mismatch"),
            SubmitError::Archived => (StatusCode::CONFLICT, "archived"),
            SubmitError::Deleted => (StatusCode::GONE, "deleted"),
        };
        GatewayError::new(status, code, reject)
    }
}

impl From<ArchiveError> for GatewayError {
    fn from(e: ArchiveError) -> GatewayError {
        let (status, code) = match e {
            ArchiveError::Absent => (StatusCode::NOT_FOUND, "unknown_agent"),
            ArchiveError::Deleted => (StatusCode::GONE, "deleted"),
        };
        GatewayError::new(status, code, e)
    }
}

impl IntoResponse for GatewayError {
    fn into_response(self) -> Response {
        let body = Json(wire::Envelope {
            error: self.failure(),
        });
        if self.status == StatusCode::UNAUTHORIZED {
            (self.status, [(WWW_AUTHENTICATE, "Bearer")], body).into_response()
        } else {
            (self.status, body).into_response()
        }
    }
}

/// The prefix every authenticated route sits under (agent-gateway §3.1).
const V1: &str = "/v1";

/// Verify the bearer token of every request under `/v1` before the request is
/// routed or any of it parsed, so no other answer precedes the `401` of
/// agent-gateway §5. The principal the token proves rides the request to its
/// route.
async fn authenticate<S: EntitySystem>(
    State(gw): State<Arc<Gateway<S>>>,
    mut req: Request,
    next: Next,
) -> Response {
    let under_v1 = req
        .uri()
        .path()
        .strip_prefix(V1)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'));
    if under_v1 {
        match principal(&gw, req.headers()) {
            Ok(principal) => req.extensions_mut().insert(principal),
            Err(refusal) => return refusal.into_response(),
        };
    }
    next.run(req).await
}

fn unauthorized(message: &str) -> GatewayError {
    GatewayError::new(StatusCode::UNAUTHORIZED, "unauthorized", message)
}

/// The principal the request's bearer token proves (agent-gateway §5).
fn principal<S: EntitySystem>(
    gw: &Gateway<S>,
    headers: &HeaderMap,
) -> Result<PrincipalId, GatewayError> {
    let token = headers
        .get(AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .ok_or_else(|| unauthorized("missing bearer token"))?;
    let tokens = gw.tokens.read().expect("the lock is never poisoned");
    tokens
        .verify(token)
        .ok_or_else(|| unauthorized("invalid token"))
}

/// A route without a query.
#[derive(Deserialize)]
struct NoQuery {}

/// The preamble of every agent route, in the order agent-gateway §5 fixes:
/// the principal [`authenticate`] verified, then the agent id, then the kind,
/// then the query, all before any side effect. Yields the agent the scoped
/// key names. Each refusal is the envelope (agent-gateway §3.1).
struct Addressed<S: EntitySystem, Q = NoQuery> {
    agent: AgentRef<S>,
    query: Q,
}

impl<S, Q> FromRequestParts<Arc<Gateway<S>>> for Addressed<S, Q>
where
    S: EntitySystem,
    Q: DeserializeOwned + Send,
{
    type Rejection = GatewayError;

    async fn from_request_parts(
        parts: &mut Parts,
        gw: &Arc<Gateway<S>>,
    ) -> Result<Self, GatewayError> {
        // Absent only on a route mounted outside `/v1`, which then refuses.
        let principal = parts.extensions.get::<PrincipalId>().cloned();
        let principal = principal.ok_or_else(|| unauthorized("missing bearer token"))?;
        let Path((kind, id)) = Path::<(KindId, String)>::from_request_parts(parts, gw)
            .await
            .map_err(|e| GatewayError::bad_request(e.body_text()))?;
        let key = principal.scope(&id).ok_or_else(|| {
            GatewayError::bad_request("agent id must be non-empty and must not contain '/'")
        })?;
        let agent = gw
            .agent_system
            .agent(kind, AgentId::new(key))
            .map_err(|e| GatewayError::new(StatusCode::NOT_FOUND, "unknown_kind", e))?;
        let Query(query) = Query::<Q>::from_request_parts(parts, gw)
            .await
            .map_err(|e| GatewayError::bad_request(e.body_text()))?;
        Ok(Addressed { agent, query })
    }
}

/// The cursor a stream resumes after: `Last-Event-ID` when it is a number,
/// else `from` (agent-gateway §6).
fn resume_from(headers: &HeaderMap, from: u64) -> Seq {
    let last = headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse().ok());
    Seq::new(last.unwrap_or(from))
}

fn default_limit() -> u32 {
    wire::DEFAULT_LIMIT
}

#[derive(Deserialize)]
struct PromptQuery {
    #[serde(default)]
    from: u64,
}

#[derive(Deserialize)]
struct RecordsQuery {
    #[serde(default)]
    from: u64,
    #[serde(default = "default_limit")]
    limit: u32,
}

#[derive(Deserialize)]
struct StreamQuery {
    turn: TurnId,
    #[serde(default)]
    from: u64,
}

#[derive(Deserialize)]
struct CancelQuery {
    turn: TurnId,
}

async fn prompt<S: EntitySystem>(
    State(gw): State<Arc<Gateway<S>>>,
    Addressed { agent, query: q }: Addressed<S, PromptQuery>,
    headers: HeaderMap,
    body: Result<Json<wire::Prompt>, JsonRejection>,
) -> Result<Response, GatewayError> {
    let Json(body) = body.map_err(|e| GatewayError::bad_request(e.body_text()))?;
    let turn = Turn::new(body.turn, body.content);
    let wait = Duration::from_secs(body.timeout_secs.min(gw.config.max_timeout_secs));
    let wants_stream = headers
        .get(ACCEPT)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.contains("text/event-stream"));
    if !wants_stream {
        let outcome = agent.prompt_timeout(turn, wait).await?;
        return Ok(Json(wire::Outcome { outcome }).into_response());
    }
    let cursor = resume_from(&headers, q.from);
    let submit = agent.clone();
    Ok(sse(Live {
        records: agent.follow_turn(&turn.id, cursor),
        agent,
        cursor,
        turn: turn.id.clone(),
        last: Last::Prompt(tokio::spawn(async move {
            submit.prompt_timeout(turn, wait).await
        })),
    }))
}

async fn records<S: EntitySystem>(
    Addressed { agent, query: q }: Addressed<S, RecordsQuery>,
) -> Result<Response, GatewayError> {
    let page = agent.records(Seq::new(q.from), q.limit).await?;
    let page = wire::Records {
        base: page.base,
        records: wire::served(page.events),
    };
    Ok(Json(page).into_response())
}

async fn cancel<S: EntitySystem>(
    Addressed { agent, query: q }: Addressed<S, CancelQuery>,
) -> Result<StatusCode, GatewayError> {
    agent.cancel(&q.turn).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn archive<S: EntitySystem>(
    Addressed { agent, .. }: Addressed<S>,
) -> Result<StatusCode, GatewayError> {
    agent.archive().await??;
    Ok(StatusCode::NO_CONTENT)
}

async fn unarchive<S: EntitySystem>(
    Addressed { agent, .. }: Addressed<S>,
) -> Result<StatusCode, GatewayError> {
    agent.unarchive().await??;
    Ok(StatusCode::NO_CONTENT)
}

async fn delete_agent<S: EntitySystem>(
    Addressed { agent, .. }: Addressed<S>,
) -> Result<StatusCode, GatewayError> {
    agent.delete().await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn stream<S: EntitySystem>(
    Addressed { agent, query: q }: Addressed<S, StreamQuery>,
    headers: HeaderMap,
) -> Result<Response, GatewayError> {
    let cursor = resume_from(&headers, q.from);
    Ok(sse(Live {
        records: agent.follow_turn(&q.turn, cursor),
        agent,
        cursor,
        turn: q.turn,
        last: Last::Event(StreamEvent::End),
    }))
}

/// One turn's stream (agent-gateway §6): the agent's records until the turn has
/// ended, then the last event.
struct Live<S: EntitySystem> {
    agent: AgentRef<S>,
    turn: TurnId,
    records: TurnFollower<S>,
    /// The last sequence number delivered, or the cursor the stream began at.
    cursor: Seq,
    last: Last,
}

/// A stream's last event.
enum Last {
    /// Known: `end` on a follow stream, a settled prompt's `outcome`.
    Event(StreamEvent),
    /// A streamed prompt's submit, still awaited.
    Prompt(JoinHandle<Result<RunOutcome, PromptError>>),
}

fn sse<S: EntitySystem>(live: Live<S>) -> Response {
    Sse::new(futures::stream::unfold(Some(live), next_event))
        .keep_alive(KeepAlive::default())
        .into_response()
}

async fn next_event<S: EntitySystem>(
    live: Option<Live<S>>,
) -> Option<(Result<Event, Infallible>, Option<Live<S>>)> {
    let mut live = live?;
    let closing = |event: &StreamEvent| Some((Ok(sse_event(event)), None));
    loop {
        // A streamed prompt races the turn's records against its own submit:
        // a refused submit runs nothing, so the records may never arrive, and
        // the caller's wait is bounded either way.
        let woke = match &mut live.last {
            Last::Prompt(prompt) => tokio::select! {
                // A batch that is ready wins a tie.
                biased;
                followed = live.records.next() => Either::Left(followed),
                joined = prompt => Either::Right(joined),
            },
            Last::Event(_) => Either::Left(live.records.next().await),
        };
        let event = match woke {
            Either::Left(Ok(Some(Followed::Batch(records)))) => {
                StreamEvent::Records(wire::served(records))
            }
            Either::Left(Ok(Some(Followed::Truncated { base }))) => StreamEvent::Truncated { base },
            Either::Left(Ok(None)) => {
                return match live.last {
                    Last::Event(event) => closing(&event),
                    Last::Prompt(prompt) => closing(&prompt_event(prompt.await)),
                };
            }
            Either::Left(Err(e)) => {
                return closing(&StreamEvent::Error(GatewayError::from(e).failure()));
            }
            // The outcome is in before the stream delivered the turn's
            // `RunEnded`. The turn has ended, so following it anew from the
            // cursor ends: after that record when it is ahead, and at once
            // when it is behind, where nothing more of the run arrives.
            Either::Right(Ok(Ok(outcome))) => {
                live.records = live.agent.follow_turn(&live.turn, live.cursor);
                live.last = Last::Event(StreamEvent::Outcome(outcome));
                continue;
            }
            Either::Right(joined) => return closing(&prompt_event(joined)),
        };
        // The id is the cursor a reconnect resumes after: past a batch, and
        // past a compaction gap too.
        live.cursor = event.id().unwrap_or(live.cursor);
        return Some((Ok(sse_event(&event)), Some(live)));
    }
}

fn sse_event(event: &StreamEvent) -> Event {
    let sse = Event::default().event(event.name()).data(event.data());
    match event.id() {
        Some(seq) => sse.id(seq.value().to_string()),
        None => sse,
    }
}

/// A streamed prompt's last event, from its submit's result.
fn prompt_event(joined: Result<Result<RunOutcome, PromptError>, JoinError>) -> StreamEvent {
    let error = match joined {
        Ok(Ok(outcome)) => return StreamEvent::Outcome(outcome),
        Ok(Err(e)) => GatewayError::from(e),
        Err(e) => {
            let message = format!("prompt task failed: {e}");
            GatewayError::new(StatusCode::INTERNAL_SERVER_ERROR, "internal", message)
        }
    };
    StreamEvent::Error(error.failure())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(e: impl Into<GatewayError>) -> (u16, &'static str) {
        let e = e.into();
        (e.status.as_u16(), e.code)
    }

    /// The rows of agent-gateway §7.3 that an in-process cluster does not produce on
    /// demand.
    #[test]
    fn a_failure_reaching_the_cluster_maps_to_its_registered_code() {
        let call = EntityError::Call;
        assert_eq!(row(call(CallError::Timeout)), (504, "timeout"));
        for transient in [
            call(CallError::Unreachable),
            call(CallError::MailboxFull),
            EntityError::Unavailable("no quorum".into()),
            EntityError::NotLeader(actor::NodeId::new(2)),
        ] {
            assert_eq!(row(transient), (503, "unavailable"));
        }
        assert_eq!(row(call(CallError::Unhandled)), (502, "upstream"));
        let kind = || KindId::new("assistant");
        let mismatch = SubmitError::KindMismatch {
            addressed: kind(),
            submitted: kind(),
        };
        assert_eq!(row(PromptError::Rejected(mismatch)), (409, "kind_mismatch"));
        assert_eq!(row(ArchiveError::Deleted), (410, "deleted"));
    }
}
