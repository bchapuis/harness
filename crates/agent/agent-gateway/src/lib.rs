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
use serde::Deserialize;
use serde::de::DeserializeOwned;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::sync::watch;
use tokio::task::JoinError;
use tokio::task::JoinHandle;

use crate::auth::PrincipalId;
use crate::auth::TokenVerifier;
use crate::wire::StreamEvent;

/// What one request may hold, and how long a stop takes (agent-gateway §6).
pub struct GatewayConfig {
    /// The ceiling on a prompt's wait: a larger `timeout_secs` is clamped to it.
    pub max_timeout_secs: u64,
    /// The largest request body accepted, in bytes.
    pub max_body_bytes: usize,
    /// How long a stopping gateway still accepts requests while `/readyz`
    /// fails, for a load balancer to notice.
    pub stop_notice: Duration,
    /// How long after that the open requests have to end by themselves. The
    /// defaults of both, and the second a cut stream has for its last event,
    /// fit in the 10 seconds of grace that `k8s/agent.yaml` gives a pod.
    pub stop_drain: Duration,
}

impl Default for GatewayConfig {
    fn default() -> GatewayConfig {
        GatewayConfig {
            max_timeout_secs: 3600,
            max_body_bytes: 1 << 20,
            stop_notice: Duration::from_secs(3),
            stop_drain: Duration::from_secs(4),
        }
    }
}

/// The state every request shares.
pub struct Gateway<S: EntitySystem> {
    agent_system: AgentSystem<S>,
    tokens: RwLock<Arc<dyn TokenVerifier>>,
    config: GatewayConfig,
    ready: AtomicBool,
    /// Whether a stop has ended its drain: every prompt and stream still open
    /// ends now.
    closing: watch::Sender<bool>,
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
                closing: watch::Sender::new(false),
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

/// How long the streams a stop cuts have to send their last event.
const LAST_EVENTS: Duration = Duration::from_secs(1);

/// Serve [`router`] on `listener` until `stop` resolves and the drain after it
/// ends, within the bounds of [`GatewayConfig`] (agent-gateway §6): a stream can
/// follow a turn that never comes, and a prompt can wait for an hour.
pub async fn serve<S: EntitySystem>(
    listener: TcpListener,
    gateway: Arc<Gateway<S>>,
    stop: impl Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    let (accepted_last, draining) = oneshot::channel();
    let stopping = gateway.clone();
    let noticed = async move {
        stop.await;
        stopping.drain();
        tokio::time::sleep(stopping.config.stop_notice).await;
        let _ = accepted_last.send(());
    };
    let server = axum::serve(listener, router(gateway.clone())).with_graceful_shutdown(noticed);
    let cut = async {
        if draining.await.is_err() {
            // The server ended without a stop, and says why.
            return std::future::pending().await;
        }
        tokio::time::sleep(gateway.config.stop_drain).await;
        gateway.closing.send_replace(true);
        tokio::time::sleep(LAST_EVENTS).await;
    };
    tokio::select! {
        served = server.into_future() => served,
        () = cut => Ok(()),
    }
}

/// Resolves once the gateway ends the requests still open.
async fn closed(closing: &mut watch::Receiver<bool>) {
    if closing.wait_for(|closing| *closing).await.is_err() {
        // The gateway is gone without a stop, which cuts nothing.
        std::future::pending().await
    }
}

/// What a request a stop cut answers. Its run goes on, and a re-submit
/// through any gateway re-attaches (agent §4.3).
fn stopping() -> GatewayError {
    let message = "the gateway is stopping; the run continues";
    GatewayError::new(StatusCode::SERVICE_UNAVAILABLE, "unavailable", message)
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
            SubmitError::EmptyContent => (StatusCode::BAD_REQUEST, "bad_request"),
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
    let mut closing = gw.closing.subscribe();
    if !wants_stream {
        let outcome = tokio::select! {
            outcome = agent.prompt_timeout(turn, wait) => outcome?,
            () = closed(&mut closing) => return Err(stopping()),
        };
        return Ok(Json(wire::Outcome { outcome }).into_response());
    }
    let cursor = resume_from(&headers, q.from);
    Ok(sse(Live {
        records: agent.follow_turn(&turn.id, cursor),
        cursor,
        turn: turn.id.clone(),
        last: Last::Prompt(Submit::new(agent.clone(), turn, wait)),
        agent,
        closing,
    }))
}

async fn records<S: EntitySystem>(
    Addressed { agent, query: q }: Addressed<S, RecordsQuery>,
) -> Result<Response, GatewayError> {
    // A page cut to the maximum in silence would read as the journal's end, and
    // an empty one would not carry the base.
    if !(1..=wire::MAX_LIMIT).contains(&q.limit) {
        let message = format!("limit must be from 1 to {}", wire::MAX_LIMIT);
        return Err(GatewayError::bad_request(message));
    }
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
    State(gw): State<Arc<Gateway<S>>>,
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
        closing: gw.closing.subscribe(),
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
    last: Last<S>,
    closing: watch::Receiver<bool>,
}

/// A stream's last event.
enum Last<S: EntitySystem> {
    /// Known: `end` on a follow stream, a settled prompt's `outcome`.
    Event(StreamEvent),
    /// A streamed prompt's submit, still awaited.
    Prompt(Submit<S>),
}

type Submitted = Result<Result<RunOutcome, PromptError>, JoinError>;

/// A streamed prompt's submit, awaited in a task of its own so that a slow
/// client does not hold it up, and given up with the stream.
struct Submit<S: EntitySystem> {
    agent: AgentRef<S>,
    turn: Turn,
    wait: Duration,
    task: JoinHandle<Result<RunOutcome, PromptError>>,
}

impl<S: EntitySystem> Submit<S> {
    fn new(agent: AgentRef<S>, turn: Turn, wait: Duration) -> Submit<S> {
        let task = {
            let (agent, turn) = (agent.clone(), turn.clone());
            tokio::spawn(async move { agent.prompt_timeout(turn, wait).await })
        };
        Submit {
            agent,
            turn,
            wait,
            task,
        }
    }

    /// The submit's result once the turn has ended. The reply to the first
    /// submit can be lost, as when the agent's shard moved during the run
    /// (agent §4.3). Submitting the turn again answers at once: with the recorded
    /// outcome, or with the refusal the first one drew.
    async fn settle(mut self) -> Submitted {
        let again = self.agent.prompt_timeout(self.turn.clone(), self.wait);
        tokio::select! {
            biased;
            joined = &mut self.task => joined,
            again = again => Ok(again),
        }
    }
}

impl<S: EntitySystem> Drop for Submit<S> {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// What a stream waits for.
enum Woke {
    Followed(Result<Option<Followed>, EntityError>),
    Submitted(Submitted),
    Closing,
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
                followed = live.records.next() => Woke::Followed(followed),
                joined = &mut prompt.task => Woke::Submitted(joined),
                () = closed(&mut live.closing) => Woke::Closing,
            },
            Last::Event(_) => tokio::select! {
                biased;
                followed = live.records.next() => Woke::Followed(followed),
                () = closed(&mut live.closing) => Woke::Closing,
            },
        };
        let event = match woke {
            Woke::Followed(Ok(Some(Followed::Batch(records)))) => {
                StreamEvent::Records(wire::served(records))
            }
            Woke::Followed(Ok(Some(Followed::Truncated { base }))) => {
                StreamEvent::Truncated { base }
            }
            Woke::Followed(Ok(None)) => {
                return match live.last {
                    Last::Event(event) => closing(&event),
                    Last::Prompt(prompt) => closing(&prompt_event(prompt.settle().await)),
                };
            }
            Woke::Followed(Err(e)) => return closing(&cut_short(live.last, e.into())),
            Woke::Closing => return closing(&cut_short(live.last, stopping())),
            // The outcome is in before the stream delivered the turn's
            // `RunEnded`. The turn has ended, so following it anew from the
            // cursor ends: after that record when it is ahead, and at once
            // when it is behind, where nothing more of the run arrives.
            Woke::Submitted(Ok(Ok(outcome))) => {
                live.records = live.agent.follow_turn(&live.turn, live.cursor);
                live.last = Last::Event(StreamEvent::Outcome(outcome));
                continue;
            }
            Woke::Submitted(joined) => return closing(&prompt_event(joined)),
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

/// The last event of a stream that `error` ends before its turn's records do.
/// An outcome already in is worth more to the client than the error: the
/// records can be read later.
fn cut_short<S: EntitySystem>(last: Last<S>, error: GatewayError) -> StreamEvent {
    match last {
        Last::Event(outcome @ StreamEvent::Outcome(_)) => outcome,
        _ => StreamEvent::Error(error.failure()),
    }
}

/// A streamed prompt's last event, from its submit's result.
fn prompt_event(joined: Submitted) -> StreamEvent {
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
    use actor::BoxFuture;
    use actor::LocalConfig;
    use actor::LocalSystem;
    use actor_runtime::OsEntropy;
    use actor_runtime::TokioClock;
    use actor_runtime::TokioSpawner;
    use agent::Kind;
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
    use agent::Usage;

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
        assert_eq!(row(stopping()), (503, "unavailable"));
        let kind = || KindId::new("assistant");
        let mismatch = SubmitError::KindMismatch {
            addressed: kind(),
            submitted: kind(),
        };
        assert_eq!(row(PromptError::Rejected(mismatch)), (409, "kind_mismatch"));
        let empty = PromptError::Rejected(SubmitError::EmptyContent);
        assert_eq!(row(empty), (400, "bad_request"));
        assert_eq!(row(ArchiveError::Deleted), (410, "deleted"));
    }

    type Sys = LocalSystem<TokioClock, OsEntropy, TokioSpawner>;

    struct DoneModel;
    impl Model for DoneModel {
        fn complete(
            &self,
            _: ModelRequest,
        ) -> BoxFuture<'static, Result<ModelResponse, ModelError>> {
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

    fn agent() -> AgentRef<Sys> {
        let system = LocalSystem::start(
            TokioClock,
            OsEntropy,
            TokioSpawner::current(),
            LocalConfig::default(),
        );
        let kind = Kind::new("a prompt").model(ModelConfig {
            id: "test-model".to_string(),
            max_tokens: 64,
        });
        let kinds = Kinds::new().register(KindId::new("assistant"), kind);
        AgentSystem::cluster(system, &kinds, Arc::new(DoneModel), Arc::new(NoSandbox))
            .agent(KindId::new("assistant"), AgentId::new("alice/demo"))
            .expect("the kind is hosted")
    }

    /// A streamed prompt of `turn` whose submit is `task`.
    fn streamed(
        agent: &AgentRef<Sys>,
        turn: &Turn,
        task: JoinHandle<Result<RunOutcome, PromptError>>,
        closing: watch::Receiver<bool>,
    ) -> Live<Sys> {
        Live {
            records: agent.follow_turn(&turn.id, Seq::ZERO),
            cursor: Seq::ZERO,
            turn: turn.id.clone(),
            last: Last::Prompt(Submit {
                agent: agent.clone(),
                turn: turn.clone(),
                wait: Duration::from_secs(600),
                task,
            }),
            agent: agent.clone(),
            closing,
        }
    }

    /// The whole body a stream sends, which must end by itself.
    async fn body(live: Live<Sys>) -> String {
        let body = axum::body::to_bytes(sse(live).into_body(), usize::MAX);
        let body = tokio::time::timeout(Duration::from_secs(10), body).await;
        String::from_utf8(body.expect("the stream ends").unwrap().to_vec()).unwrap()
    }

    /// Agent-gateway §6: a run whose reply was lost, as when its shard moved, still
    /// ends its stream with the outcome, or with the refusal of a reused id.
    #[tokio::test]
    async fn a_streamed_prompt_ends_though_its_submit_never_answers() {
        let agent = agent();
        let turn = Turn::new(TurnId::new("t-1"), "hi");
        agent.prompt(turn.clone()).await.unwrap().unwrap();
        let (_open, closing) = watch::channel(false);
        let lost = || tokio::spawn(std::future::pending());

        let sent = body(streamed(&agent, &turn, lost(), closing.clone())).await;
        let ended = sent.find("RunEnded").expect("the run's records");
        let outcome = sent.find("event: outcome").expect("the last event");
        assert!(ended < outcome, "{sent}");

        let reused = Turn::new(TurnId::new("t-1"), "something else");
        let sent = body(streamed(&agent, &reused, lost(), closing)).await;
        assert!(sent.contains("event: error"), "{sent}");
        assert!(sent.contains("turn_conflict"), "{sent}");
    }

    #[tokio::test]
    async fn a_dropped_stream_gives_its_submit_up() {
        let (held, given_up) = oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            let _held = held;
            std::future::pending().await
        });
        let (_open, closing) = watch::channel(false);
        let turn = Turn::new(TurnId::new("t-1"), "hi");
        drop(streamed(&agent(), &turn, task, closing));
        let given_up = tokio::time::timeout(Duration::from_secs(10), given_up).await;
        assert!(given_up.expect("the task ends").is_err());
    }

    /// What ends a stream early does not lose an outcome already in.
    #[test]
    fn an_outcome_already_in_outlives_an_error() {
        let outcome = StreamEvent::Outcome(Err(agent::RunError::Canceled));
        let last = Last::<Sys>::Event(outcome.clone());
        assert_eq!(cut_short(last, stopping()), outcome);
        let last = Last::<Sys>::Event(StreamEvent::End);
        let StreamEvent::Error(failure) = cut_short(last, stopping()) else {
            panic!("a follow stream has no outcome");
        };
        assert_eq!(failure.code, "unavailable");
    }
}
