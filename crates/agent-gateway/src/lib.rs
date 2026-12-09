//! The HTTP/SSE edge of an agent cluster, specified by `docs/edge-spec.md`.
//!
//! On a system that has joined the cluster transport as a client, [`connect`]
//! resolves the kinds and the tenancy directory through discovery, and
//! [`router`] serves the routes of edge §5.1 over them. Every session route
//! verifies the bearer token, scopes the session id under its principal
//! ([`auth`]), and calls the session's entity directly through the agent's
//! client view (agent §3.4); a stream rides the session's follower. The
//! gateway hosts no entity and holds no durable state.

pub mod auth;

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::RwLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use actor_core::CallError;
use agent::EntityError;
use agent::Followed;
use agent::Follower;
use agent::Harness;
use agent::HarnessSystem;
use agent::PromptError;
use agent::Record;
use agent::RecordBody;
use agent::RunOutcome;
use agent::Seq;
use agent::SessionId;
use agent::SessionRef;
use agent::SubmitReject;
use agent::Turn;
use agent::TurnId;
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
use entity::Entities;
use entity::Entity;
use entity::EntityExt;
use entity::EntityName;
use futures::future::Either;
use serde::Deserialize;
use serde::Serialize;
use serde_json::json;
use tenancy::Directory;
use tokio::task::JoinError;
use tokio::task::JoinHandle;

use crate::auth::PrincipalId;
use crate::auth::TokenVerifier;

/// What one request may hold (edge §4.5).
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
pub struct Gateway<S: HarnessSystem> {
    harness: Harness<S>,
    directory: Entities<Directory<S>>,
    tokens: RwLock<Arc<dyn TokenVerifier>>,
    limits: Limits,
    ready: AtomicBool,
}

impl<S: HarnessSystem> Gateway<S> {
    /// Replace the token verifier while serving: a rotation drops no
    /// connection (edge §3.2).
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

/// Wait until every kind in `kinds` and the directory have resolved through
/// discovery (edge §4.1), then build the [`Gateway`].
pub async fn connect<S: HarnessSystem>(
    system: S,
    kinds: &[String],
    tokens: Arc<dyn TokenVerifier>,
    limits: Limits,
) -> Result<Arc<Gateway<S>>, String> {
    let deadline = system.now() + DISCOVERY_TIMEOUT;
    loop {
        let harness = Harness::client(system.clone(), kinds);
        let directory = system.entities_client(<Directory<S> as Entity>::ENTITY_TYPE);
        if let (Some(harness), Some(directory)) = (harness, directory) {
            return Ok(Arc::new(Gateway {
                harness,
                directory,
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

/// The routes of edge §5.1 over a connected gateway.
pub fn router<S: HarnessSystem>(gateway: Arc<Gateway<S>>) -> Router {
    Router::new()
        .route("/v1/sessions", get(sessions::<S>))
        .route("/v1/{kind}/{session}/prompt", post(prompt::<S>))
        .route("/v1/{kind}/{session}/records", get(records::<S>))
        .route("/v1/{kind}/{session}/stream", get(stream::<S>))
        .route("/v1/{kind}/{session}/cancel", post(cancel::<S>))
        .route("/healthz", get(|| async { "ok" }))
        .route("/readyz", get(readyz::<S>))
        .layer(DefaultBodyLimit::max(gateway.limits.max_body_bytes))
        .layer(axum::middleware::from_fn(log_request))
        .with_state(gateway)
}

async fn readyz<S: HarnessSystem>(State(gw): State<Arc<Gateway<S>>>) -> (StatusCode, &'static str) {
    if gw.ready.load(Ordering::Relaxed) {
        (StatusCode::OK, "ready")
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "draining")
    }
}

/// One line per request, the probes excepted. The path never carries the
/// token (edge §6), and latency is left out: time is read through the clock
/// seam only (actor §11).
async fn log_request(req: Request, next: Next) -> Response {
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let resp = next.run(req).await;
    if path != "/healthz" && path != "/readyz" {
        eprintln!("[gateway] {method} {path} -> {}", resp.status().as_u16());
    }
    resp
}

/// A failure as a front end sees it: the envelope of edge §5.1 and the codes
/// of edge §5.4. A run that ran and failed is never one (edge §4.8).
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

    /// The stream form of the envelope.
    fn event(&self) -> Event {
        json_event(
            "error",
            &json!({ "code": self.code, "message": self.message }),
        )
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
        let body = Json(json!({ "error": { "code": self.code, "message": self.message } }));
        if self.status == StatusCode::UNAUTHORIZED {
            (self.status, [(WWW_AUTHENTICATE, "Bearer")], body).into_response()
        } else {
            (self.status, body).into_response()
        }
    }
}

/// The principal the request's bearer token proves (edge §4.2).
fn authenticate<S: HarnessSystem>(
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

/// The preamble of every session route, in the order edge §4.2 and §4.3 fix:
/// the token, then the session id, then the kind, all before any side effect.
/// Yields the principal, the scoped session key, and the session it names.
fn open<S: HarnessSystem>(
    gw: &Gateway<S>,
    headers: &HeaderMap,
    kind: &str,
    id: &str,
) -> Result<(PrincipalId, String, SessionRef<S>), Error> {
    let principal = authenticate(gw, headers)?;
    let key = principal.scope(id).ok_or_else(|| {
        Error::bad_request("session id must be non-empty and must not contain '/'")
    })?;
    let session = gw
        .harness
        .session(kind, SessionId::new(key.clone()))
        .map_err(|e| Error::new(StatusCode::NOT_FOUND, "unknown_kind", e))?;
    Ok((principal, key, session))
}

/// The cursor a stream resumes after: `Last-Event-ID` when it is a number,
/// else `from` (edge §4.6).
fn resume_from(headers: &HeaderMap, from: u64) -> Seq {
    let last = headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse().ok());
    Seq::new(last.unwrap_or(from))
}

fn default_within() -> u64 {
    600
}

fn default_limit() -> u32 {
    500
}

#[derive(Deserialize)]
struct PromptBody {
    turn: String,
    content: String,
    #[serde(default = "default_within")]
    within_secs: u64,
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
    turn: String,
    #[serde(default)]
    from: u64,
}

#[derive(Deserialize)]
struct CancelQuery {
    turn: String,
}

#[derive(Deserialize)]
struct SessionsQuery {
    kind: String,
}

async fn prompt<S: HarnessSystem>(
    State(gw): State<Arc<Gateway<S>>>,
    Path((kind, id)): Path<(String, String)>,
    Query(q): Query<PromptQuery>,
    headers: HeaderMap,
    body: Result<Json<PromptBody>, JsonRejection>,
) -> Result<Response, Error> {
    let (principal, key, session) = open(&gw, &headers, &kind, &id)?;
    let Json(body) = body.map_err(|e| Error::bad_request(e.body_text()))?;
    let turn = Turn::new(TurnId::new(body.turn.clone()), body.content);
    let wait = Duration::from_secs(body.within_secs.min(gw.limits.max_within_secs));
    // Best-effort (edge §4.7): the run proceeds without the record, and the
    // next prompt records the session again.
    let record = tenancy::Record {
        name: EntityName::new(kind.clone(), key.clone()),
        meta: tenancy::Meta {
            label: Some(id),
            ..tenancy::Meta::default()
        },
    };
    if let Err(e) = gw.directory.entity(principal.as_str()).ask(record).await {
        eprintln!("[tenancy] record {kind}/{key} failed (will retry next turn): {e:?}");
    }
    let wants_stream = headers
        .get(ACCEPT)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.contains("text/event-stream"));
    if !wants_stream {
        let outcome = session.prompt_within(turn, wait).await?;
        return Ok(Json(json!({ "outcome": outcome })).into_response());
    }
    let cursor = resume_from(&headers, q.from);
    let submit = session.clone();
    Ok(sse(Live {
        follower: session.follow(cursor),
        session,
        cursor,
        turn: body.turn,
        tail: Tail::Prompt(tokio::spawn(async move {
            submit.prompt_within(turn, wait).await
        })),
        ended: false,
    }))
}

async fn records<S: HarnessSystem>(
    State(gw): State<Arc<Gateway<S>>>,
    Path((kind, id)): Path<(String, String)>,
    Query(q): Query<RecordsQuery>,
    headers: HeaderMap,
) -> Result<Response, Error> {
    let (_, _, session) = open(&gw, &headers, &kind, &id)?;
    let page = session.tail(Seq::new(q.from), q.limit).await?;
    Ok(Json(json!({ "records": page.events, "base": page.base })).into_response())
}

async fn cancel<S: HarnessSystem>(
    State(gw): State<Arc<Gateway<S>>>,
    Path((kind, id)): Path<(String, String)>,
    Query(q): Query<CancelQuery>,
    headers: HeaderMap,
) -> Result<StatusCode, Error> {
    let (_, _, session) = open(&gw, &headers, &kind, &id)?;
    session.cancel(&TurnId::new(q.turn)).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn sessions<S: HarnessSystem>(
    State(gw): State<Arc<Gateway<S>>>,
    Query(q): Query<SessionsQuery>,
    headers: HeaderMap,
) -> Result<Response, Error> {
    let principal = authenticate(&gw, &headers)?;
    let entries = gw
        .directory
        .entity(principal.as_str())
        .ask(tenancy::ListByType {
            entity_type: q.kind,
        })
        .await?;
    // An entry outside the principal's prefix is dropped (edge §4.7).
    let sessions: Vec<_> = entries
        .iter()
        .filter_map(|entry| {
            let session = principal.unscope(entry.name.key())?;
            Some(json!({ "session": session, "label": entry.meta.label }))
        })
        .collect();
    Ok(Json(json!({ "sessions": sessions })).into_response())
}

async fn stream<S: HarnessSystem>(
    State(gw): State<Arc<Gateway<S>>>,
    Path((kind, id)): Path<(String, String)>,
    Query(q): Query<StreamQuery>,
    headers: HeaderMap,
) -> Result<Response, Error> {
    let (_, _, session) = open(&gw, &headers, &kind, &id)?;
    let cursor = resume_from(&headers, q.from);
    // Asked once, before following: a turn that ends after this answer
    // commits its `RunEnded` past the cursor, where the follower delivers it.
    // A failed read streams on, and the follower reports the failure.
    let ended = matches!(
        session.outcome(&TurnId::new(q.turn.clone())).await,
        Ok(Some(_))
    ) && !ends_ahead(&session, cursor, &q.turn).await;
    Ok(sse(Live {
        follower: session.follow(cursor),
        session,
        cursor,
        turn: q.turn,
        tail: Tail::Event(Event::default().event("end").data("")),
        ended,
    }))
}

/// One turn's stream (edge §4.6): record batches up to the one holding the
/// turn's `RunEnded`, then the tail.
struct Live<S: HarnessSystem> {
    session: SessionRef<S>,
    follower: Follower<S>,
    /// The last sequence number delivered, or the cursor the stream began at.
    cursor: Seq,
    turn: String,
    tail: Tail,
    /// The turn's `RunEnded` went out or lies behind the cursor: only the
    /// tail is left.
    ended: bool,
}

/// A stream's last event.
enum Tail {
    /// Known: `end` on a follow stream, a settled prompt's `outcome`.
    Event(Event),
    /// A streamed prompt's submit, still awaited.
    Prompt(JoinHandle<Result<RunOutcome, PromptError>>),
}

fn sse<S: HarnessSystem>(live: Live<S>) -> Response {
    Sse::new(futures::stream::unfold(Some(live), next_event))
        .keep_alive(KeepAlive::default())
        .into_response()
}

async fn next_event<S: HarnessSystem>(
    live: Option<Live<S>>,
) -> Option<(Result<Event, Infallible>, Option<Live<S>>)> {
    let mut live = live?;
    if live.ended {
        let last = match live.tail {
            Tail::Event(event) => event,
            Tail::Prompt(prompt) => prompt_event(prompt.await),
        };
        return Some((Ok(last), None));
    }
    loop {
        // A streamed prompt races the follower against its own submit: the
        // turn's records may never arrive (a refused submit runs nothing, and
        // a turn that ended behind the cursor is not replayed), and the
        // caller's wait is bounded either way.
        let woke = match &mut live.tail {
            Tail::Prompt(prompt) => tokio::select! {
                // A batch that is ready wins a tie.
                biased;
                followed = live.follower.next() => Either::Left(followed),
                joined = prompt => Either::Right(joined),
            },
            Tail::Event(_) => Either::Left(live.follower.next().await),
        };
        let event = match woke {
            Either::Left(Ok(Followed::Batch(records))) => {
                let mut event = json_event("records", &records);
                if let Some((seq, _)) = records.last() {
                    live.cursor = *seq;
                    event = event.id(seq.value().to_string());
                }
                live.ended = ends_turn(&records, &live.turn);
                event
            }
            // The id is the base, so a reconnect resumes past the gap too.
            Either::Left(Ok(Followed::Truncated { base })) => {
                live.cursor = base;
                json_event("truncated", &json!({ "base": base })).id(base.value().to_string())
            }
            Either::Left(Err(e)) => return Some((Ok(Error::from(e).event()), None)),
            // The run ended before the stream delivered its `RunEnded`. Ahead
            // of the cursor, the stream runs on to it, so the outcome follows
            // the run's records; behind it, nothing more of the run arrives,
            // and the outcome is the last word.
            Either::Right(joined) => {
                if let Ok(Ok(outcome)) = &joined
                    && ends_ahead(&live.session, live.cursor, &live.turn).await
                {
                    live.tail = Tail::Event(json_event("outcome", outcome));
                    continue;
                }
                return Some((Ok(prompt_event(joined)), None));
            }
        };
        return Some((Ok(event), Some(live)));
    }
}

/// An event carrying `data` as JSON.
fn json_event(name: &str, data: &impl Serialize) -> Event {
    Event::default()
        .event(name)
        .data(serde_json::to_string(data).unwrap_or_default())
}

/// A streamed prompt's last event, from its submit's result.
fn prompt_event(joined: Result<Result<RunOutcome, PromptError>, JoinError>) -> Event {
    match joined {
        Ok(Ok(outcome)) => json_event("outcome", &outcome),
        Ok(Err(e)) => Error::from(e).event(),
        Err(e) => {
            let message = format!("prompt task failed: {e}");
            Error::new(StatusCode::INTERNAL_SERVER_ERROR, "internal", message).event()
        }
    }
}

/// Whether `turn`'s `RunEnded` is committed after `cursor`, read page by
/// page. A failed read answers `false`: the outcome is already in hand, and
/// the client can page the records it missed.
async fn ends_ahead<S: HarnessSystem>(
    session: &SessionRef<S>,
    mut cursor: Seq,
    turn: &str,
) -> bool {
    loop {
        let Ok(page) = session.tail(cursor, agent::TAIL_PAGE).await else {
            return false;
        };
        let Some((last, _)) = page.events.last() else {
            return false;
        };
        if ends_turn(&page.events, turn) {
            return true;
        }
        cursor = *last;
    }
}

fn ends_turn(records: &[(Seq, Record)], turn: &str) -> bool {
    records
        .iter()
        .any(|(_, r)| matches!(&r.body, RecordBody::RunEnded { turn: t, .. } if t.as_str() == turn))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(e: impl Into<Error>) -> (u16, &'static str) {
        let e = e.into();
        (e.status.as_u16(), e.code)
    }

    /// The rows of edge §5.4 that an in-process cluster does not produce on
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
        let kind = || agent::KindId::new("assistant");
        let mismatch = SubmitReject::KindMismatch {
            addressed: kind(),
            submitted: kind(),
        };
        assert_eq!(row(PromptError::Rejected(mismatch)), (409, "kind_mismatch"));
    }
}
