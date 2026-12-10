//! The HTTP/SSE edge of an agent cluster, specified by `docs/agent-gateway-spec.md`.
//!
//! On a system that has joined the cluster transport as a client, [`connect`]
//! resolves the kinds through discovery, and [`router`] serves the routes of
//! agent-gateway §7.1 over them. Every session route verifies the bearer token, scopes
//! the session id under its principal ([`auth`]), and calls the session's
//! entity directly through the agent's client view (agent §3.4); a stream
//! follows one turn there. The gateway
//! hosts no entity and holds no durable state. What it puts on the wire is
//! declared in [`wire`], for it and for its clients.

pub mod auth;
pub mod wire;

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::RwLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use actor_core::CallError;
use agent_core::EntityError;
use agent_core::Followed;
use agent_core::Harness;
use agent_core::KindId;
use agent_core::PromptError;
use agent_core::RunOutcome;
use agent_core::Seq;
use agent_core::SessionId;
use agent_core::SessionRef;
use agent_core::SubmitReject;
use agent_core::Turn;
use agent_core::TurnFollower;
use agent_core::TurnId;
use axum::Json;
use axum::Router;
use axum::extract::DefaultBodyLimit;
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
use axum::middleware::Next;
use axum::response::IntoResponse;
use axum::response::Response;
use axum::response::Sse;
use axum::response::sse::Event;
use axum::response::sse::KeepAlive;
use axum::routing::get;
use axum::routing::post;
use entity::EntitySystem;
use futures::future::Either;
use serde::Deserialize;
use tokio::task::JoinError;
use tokio::task::JoinHandle;

use crate::auth::PrincipalId;
use crate::auth::TokenVerifier;
use crate::wire::StreamEvent;

/// What one request may hold (agent-gateway §6).
pub struct Limits {
    /// The ceiling on a prompt's wait: a larger `within_secs` is clamped to it.
    pub max_within_secs: u64,
    /// The largest request body accepted, in bytes.
    pub max_body_bytes: usize,
}

impl Default for Limits {
    fn default() -> Limits {
        Limits {
            max_within_secs: 3600,
            max_body_bytes: 1 << 20,
        }
    }
}

/// The state every request shares.
pub struct Gateway<S: EntitySystem> {
    harness: Harness<S>,
    tokens: RwLock<Arc<dyn TokenVerifier>>,
    limits: Limits,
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
    limits: Limits,
) -> Result<Arc<Gateway<S>>, String> {
    let deadline = system.now() + DISCOVERY_TIMEOUT;
    loop {
        if let Some(harness) = Harness::client(system.clone(), kinds) {
            return Ok(Arc::new(Gateway {
                harness,
                tokens: RwLock::new(tokens),
                limits,
                ready: AtomicBool::new(true),
            }));
        }
        if system.now() >= deadline {
            return Err(
                "no host gateway gossiped into the client within the discovery timeout: is the \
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
        .route(wire::HEALTHZ, get(|| async { "ok" }))
        .route(wire::READYZ, get(readyz::<S>))
        .layer(DefaultBodyLimit::max(gateway.limits.max_body_bytes))
        .layer(axum::middleware::from_fn(log_request))
        .with_state(gateway)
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

/// A failure as a front end sees it: the envelope of agent-gateway §7.1 and the codes
/// of agent-gateway §7.3. A run that ran and failed is never one (agent-gateway §3.1).
struct Error {
    status: StatusCode,
    code: &'static str,
    message: String,
}

impl Error {
    fn new(status: StatusCode, code: &'static str, message: impl ToString) -> Error {
        let message = message.to_string();
        Error {
            status,
            code,
            message,
        }
    }

    fn bad_request(message: impl ToString) -> Error {
        Error::new(StatusCode::BAD_REQUEST, "bad_request", message)
    }

    fn failure(&self) -> wire::Failure {
        wire::Failure {
            code: self.code.to_string(),
            message: self.message.clone(),
        }
    }
}

impl From<EntityError> for Error {
    fn from(e: EntityError) -> Error {
        let (status, code) = match &e {
            EntityError::Call(CallError::Timeout) => (StatusCode::GATEWAY_TIMEOUT, "timeout"),
            EntityError::Call(CallError::Unreachable | CallError::MailboxFull)
            | EntityError::Unavailable(_)
            | EntityError::NotLeader(_) => (StatusCode::SERVICE_UNAVAILABLE, "unavailable"),
            EntityError::Call(_) => (StatusCode::BAD_GATEWAY, "upstream"),
        };
        Error::new(status, code, e)
    }
}

impl From<PromptError> for Error {
    fn from(e: PromptError) -> Error {
        let reject = match e {
            PromptError::Entity(e) => return e.into(),
            PromptError::Rejected(reject) => reject,
        };
        let code = match reject {
            SubmitReject::ContentConflict { .. } => "turn_conflict",
            SubmitReject::KindMismatch { .. } => "kind_mismatch",
        };
        Error::new(StatusCode::CONFLICT, code, reject)
    }
}

impl IntoResponse for Error {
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

/// The principal the request's bearer token proves (agent-gateway §5).
fn authenticate<S: EntitySystem>(
    gw: &Gateway<S>,
    headers: &HeaderMap,
) -> Result<PrincipalId, Error> {
    let unauthorized =
        |message: &str| Error::new(StatusCode::UNAUTHORIZED, "unauthorized", message);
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

/// The preamble of every session route, in the order agent-gateway §5 fixes:
/// the token, then the session id, then the kind, all before any side effect.
/// Yields the session the scoped key names.
fn open<S: EntitySystem>(
    gw: &Gateway<S>,
    headers: &HeaderMap,
    kind: KindId,
    id: &str,
) -> Result<SessionRef<S>, Error> {
    let principal = authenticate(gw, headers)?;
    let key = principal.scope(id).ok_or_else(|| {
        Error::bad_request("session id must be non-empty and must not contain '/'")
    })?;
    let session = gw
        .harness
        .session(kind, SessionId::new(key))
        .map_err(|e| Error::new(StatusCode::NOT_FOUND, "unknown_kind", e))?;
    Ok(session)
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
    Path((kind, id)): Path<(KindId, String)>,
    Query(q): Query<PromptQuery>,
    headers: HeaderMap,
    body: Result<Json<wire::Prompt>, JsonRejection>,
) -> Result<Response, Error> {
    let session = open(&gw, &headers, kind, &id)?;
    let Json(body) = body.map_err(|e| Error::bad_request(e.body_text()))?;
    let turn = Turn::new(body.turn, body.content);
    let wait = Duration::from_secs(body.within_secs.min(gw.limits.max_within_secs));
    let wants_stream = headers
        .get(ACCEPT)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.contains("text/event-stream"));
    if !wants_stream {
        let outcome = session.prompt_within(turn, wait).await?;
        return Ok(Json(wire::Outcome { outcome }).into_response());
    }
    let cursor = resume_from(&headers, q.from);
    let submit = session.clone();
    Ok(sse(Live {
        records: session.follow_turn(&turn.id, cursor),
        session,
        cursor,
        turn: turn.id.clone(),
        last: Last::Prompt(tokio::spawn(async move {
            submit.prompt_within(turn, wait).await
        })),
    }))
}

async fn records<S: EntitySystem>(
    State(gw): State<Arc<Gateway<S>>>,
    Path((kind, id)): Path<(KindId, String)>,
    Query(q): Query<RecordsQuery>,
    headers: HeaderMap,
) -> Result<Response, Error> {
    let session = open(&gw, &headers, kind, &id)?;
    let page = session.tail(Seq::new(q.from), q.limit).await?;
    let page = wire::Records {
        base: page.base,
        records: wire::served(page.events),
    };
    Ok(Json(page).into_response())
}

async fn cancel<S: EntitySystem>(
    State(gw): State<Arc<Gateway<S>>>,
    Path((kind, id)): Path<(KindId, String)>,
    Query(q): Query<CancelQuery>,
    headers: HeaderMap,
) -> Result<StatusCode, Error> {
    let session = open(&gw, &headers, kind, &id)?;
    session.cancel(&q.turn).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn stream<S: EntitySystem>(
    State(gw): State<Arc<Gateway<S>>>,
    Path((kind, id)): Path<(KindId, String)>,
    Query(q): Query<StreamQuery>,
    headers: HeaderMap,
) -> Result<Response, Error> {
    let session = open(&gw, &headers, kind, &id)?;
    let cursor = resume_from(&headers, q.from);
    Ok(sse(Live {
        records: session.follow_turn(&q.turn, cursor),
        session,
        cursor,
        turn: q.turn,
        last: Last::Event(StreamEvent::End),
    }))
}

/// One turn's stream (agent-gateway §6): the session's records until the turn has
/// ended, then the last event.
struct Live<S: EntitySystem> {
    session: SessionRef<S>,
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
            Either::Left(Err(e)) => return closing(&StreamEvent::Error(Error::from(e).failure())),
            // The outcome is in before the stream delivered the turn's
            // `RunEnded`. The turn has ended, so following it anew from the
            // cursor ends: after that record when it is ahead, and at once
            // when it is behind, where nothing more of the run arrives.
            Either::Right(Ok(Ok(outcome))) => {
                live.records = live.session.follow_turn(&live.turn, live.cursor);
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
        Ok(Err(e)) => Error::from(e),
        Err(e) => {
            let message = format!("prompt task failed: {e}");
            Error::new(StatusCode::INTERNAL_SERVER_ERROR, "internal", message)
        }
    };
    StreamEvent::Error(error.failure())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(e: impl Into<Error>) -> (u16, &'static str) {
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
            EntityError::NotLeader(actor_core::NodeId::new(2)),
        ] {
            assert_eq!(row(transient), (503, "unavailable"));
        }
        assert_eq!(row(call(CallError::Unhandled)), (502, "upstream"));
        let kind = || KindId::new("assistant");
        let mismatch = SubmitReject::KindMismatch {
            addressed: kind(),
            submitted: kind(),
        };
        assert_eq!(row(PromptError::Rejected(mismatch)), (409, "kind_mismatch"));
    }
}
