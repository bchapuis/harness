# Agent Gateway: Specification

The key words **MUST**, **MUST NOT**, **SHOULD**, and **MAY** carry the meanings defined in RFC 2119.

## 1. Scope

**Layer:** Gateway ([architecture](architecture.md) §1.2).

The gateway, served by the agent gateway, is the public HTTP/SSE front of an agent cluster, and its trust boundary. It joins the actor transport (actor-cluster §4) as a non-voting member hosting no entity, and addresses each caller's agent directly (§4). It scopes every agent a request names under the principal its bearer token proves.

Principals exist only at the gateway; the entity layer carries none. A gateway holds no durable state: a deployment MAY run any number of gateways, each joined under its own node id.

### 1.1 Non-goals

- Per-tenant budgets and quotas: a budget bounds a run (agent §8.1).
- A list of a principal's agents: an agent is reached by its id alone.
- Token formats and introspection: a token means what the verifier says (§3.2).
- Any transport but HTTP and Server-Sent Events.

### 1.2 Conformance classes

- A **gateway**: §3.1, §4, §5, §6, §8, and the caller's side of §3.2.
- A **token verifier**: §3.2.
- A **deployment**: §4, §8.

## 2. Model

- **Client**: an HTTP client of the gateway.
- **Principal**: the tenant identity a request acts as, named by a **principal id** (§5).
- **Kind**, **agent**, **record**, **turn**, **run**, **run outcome**: the agent's terms (agent §2).
- **Client agent id**: the agent id a client names in a request path, beside a kind. The **scoped agent key** is the key the gateway addresses for it (§5).
- **Root agent**: an agent a client names. A **child agent** is one a delegation derived (agent §7).
- **Cursor**: a journal sequence number (agent §3.4). A read or a stream yields only records strictly after it, and none at or below the **compaction base**.
- **Prompt**, **follow stream**: a request on the prompt route, and the response of the stream route (§7.1). A **streamed prompt** is one answered as a stream.
- **Wait**: how long a prompt holds its caller for the run outcome.
- **Development verifier**: a token verifier that takes the token itself as the principal id.

## 3. Seams

### 3.1 The HTTP/SSE surface

A boundary: the gateway implements it, and clients consume it. Its routes, bodies, headers, events, and codes are registered in §7.

- Every route under `/v1` MUST authenticate (§5).
- The gateway MUST answer every failure with the error envelope (§7.1) carrying a stable code (§7.3), and on a stream with the `error` event (§7.2).
- A run that ran and failed MUST answer `200` with an outcome carrying the run's error, never an error status (agent §4.3).
- The JSON of a served record (§7.1) belongs to this surface, not to the agent's journal: a change to how an agent stores its records (agent §2) MUST NOT by itself change what the gateway serves.

### 3.2 Token verification (`TokenVerifier`)

A plug point: a deployment supplies the verifier, and the gateway consults it on every authenticated request.

```rust
pub trait TokenVerifier: Send + Sync {
    fn verify(&self, token: &str) -> Option<PrincipalId>;
}
```

`verify` maps a bearer token to the `PrincipalId` it authenticates, or to nothing when the token is unknown or malformed.

- A verifier MUST return only well-formed principal ids (§5).
- A verifier MAY be stateful and impure.
- The gateway MUST consult the verifier outside any entity.
- The gateway MUST NOT drop a connection when the verifier is replaced while serving (a token rotation).

## 4. Cluster membership

- The gateway MUST reach agents through a routing-only agent system (agent §3.4), resolved through discovery (actor §3.7).
- The gateway's node id MUST lie outside the voter roster, and each node MUST admit it explicitly.
- The gateway MUST NOT vote, and MUST NOT host an entity.
- The gateway MUST route only kinds the nodes host.
- The gateway MUST NOT serve before every kind it routes has resolved.
- A request naming a kind the gateway does not route MUST fail with `404` (§7.3).

## 5. Identity and agent keys

- A request names its principal by a bearer token (§7.1): one without a token, or with one the verifier rejects, MUST fail with `401` and the bearer challenge (§7.1), before any other effect.
- The gateway MUST verify the token of a request under `/v1` before it matches the request's route or parses its path, query, or body: a request without a verified token draws `401` whatever else is wrong with it.
- For a request authenticated as principal `P` naming client agent id `s`, the gateway MUST address the agent `(kind, P/s)`.
- The gateway MUST take the prefix from the verified principal alone, never from the client.
- A principal id MUST be non-empty and consist of ASCII letters and digits, `_`, `-`, and `.` only.
- A client agent id MUST be non-empty and free of `/`; a request naming any other MUST fail with `400`.
- The gateway MUST validate the agent id and resolve the kind before any side effect.
- A child agent id (agent §7) MUST differ from every scoped agent key a gateway can admit.
- The gateway MUST NOT address a child agent for a client. A client's delete of an agent reaches that agent's children through the agent itself (agent §4.5).
- Children of distinct principals have distinct ids (agent §7).

## 6. Prompts and streams

A stream carries committed records as Server-Sent Events (§7.2).

- The gateway MUST bound a prompt's wait by a configured ceiling, clamping a larger requested wait to it.
- The gateway MUST bound the request body.
- A stream MUST resume strictly after the cursor its request presents: the last event id when it is a sequence number, else `from` (§7.1).
- A stream MUST emit `truncated` before resuming past a compaction gap.
- A follow stream MUST end with `end` once its turn has ended, as following a turn does (agent §3.4): after the batch holding the turn's `RunEnded`, or at once when the turn's recorded outcome shows it ended and no such record is left after the cursor. The record can lie behind the cursor, or compaction can have removed it; the stream then ends without `truncated`, since it resumes past nothing.
- A follow stream MUST stay open on a turn not yet accepted.
- A streamed prompt MUST end with `outcome` once its run has ended: after the batch holding the turn's `RunEnded`, or alone, without waiting for that record, when it lies behind the cursor. This holds when the reply to its submit is lost (agent §4.3): the gateway then submits the turn again, which answers from the recorded outcome. If the records cannot be read once the outcome is known, `outcome` ends the stream all the same.
- A streamed prompt MUST end with `error` once its submit is refused (a `409` or `410` code, §7.3) or the caller's wait ends.
- A gateway MUST stop waiting for a streamed prompt's outcome once its client has gone. The run continues.
- A gateway asked to stop MUST fail its readiness (§7.1) first, and MUST end within a fixed bound whatever is still open. A prompt or a stream it cuts MUST fail with `unavailable`, unless its outcome is known; the run continues, and a client resumes through any gateway.

## 7. Registries

### 7.1 Routes, bodies, and headers

`{kind}` is a kind and `{agent}` a client agent id. `from` is a cursor (0 when absent), `limit` a page size from 1 to 1024 (500 when absent; any other draws `400`), and `turn` a turn id (agent §4.3).

| Route | Query | Effect |
|---|---|---|
| `POST /v1/{kind}/{agent}/prompt` | `from` | Submit a turn and answer its run outcome, or stream the run from `from` (§6). |
| `GET /v1/{kind}/{agent}/records` | `from`, `limit` | One page of committed records after `from`. |
| `GET /v1/{kind}/{agent}/stream` | `turn`, `from` | Stream committed records after `from` until `turn` has ended (§6). |
| `POST /v1/{kind}/{agent}/cancel` | `turn` | Cancel the named run (agent §8.2); `204` on success. |
| `POST /v1/{kind}/{agent}/archive` | none | Archive the agent (agent §4.5); `204` on success, and again when it is already archived. |
| `POST /v1/{kind}/{agent}/unarchive` | none | Unarchive the agent (agent §4.5); `204` on success, and again when it is not archived. |
| `DELETE /v1/{kind}/{agent}` | none | Delete the agent for good (agent §4.5); `204` on success, and again when it is already deleted or was never created. |
| `GET /healthz`, `GET /readyz` | none | Unauthenticated liveness, and readiness (`503` once the drain of a stop begins). |

| Body | JSON |
|---|---|
| a prompt's request | `{"turn": …, "content": …, "timeout_secs": …}`, the wait optional and 600 seconds when absent |
| a prompt's reply | `{"outcome": …}` |
| a page of records | `{"records": […], "base": …}`: (sequence number, record) pairs, and the compaction base |
| a record | `{"at_nanos": …, "body": …}`: the writing leader's clock reading, and one of the record kinds of agent §9.2 |
| the error envelope | `{"error": {"code": …, "message": …}}` (§3.1) |

A record's `body` is the JSON string of its kind's name for a kind without fields, else an object whose one member, named for the kind, holds an object of its fields. An outcome is `{"Ok": …}` or `{"Err": …}`: a run's success holds `content` and `tokens`, and an error is the JSON string of its name, or an object whose one member, named for the error, holds its detail.

| Record kind | Fields |
|---|---|
| `AgentCreated` | `kind`, `digest`, `parent` (null, or `agent`, `turn`, and `root`), `root` |
| `TurnSubmitted` | `turn`, `content`, `budget` (`tokens` and `steps`), `explicit` |
| `RunStarted` | `turn` |
| `ModelResponse` | `turn`, `content`, `calls` (each `id`, `name`, and `input`), `usage` (`input_tokens`, `cached_input_tokens`, and `output_tokens`, agent §3.1) |
| `ToolOutcome` | `turn`, `call`, `outcome` |
| `ChildRun` | `turn`, `call`, `child_kind`, `child_agent`, `child_turn`, `budget` |
| `WorkspaceReset` | none |
| `TierAcquired` | `turn`, `tier` (the tier's name) |
| `RunEnded` | `turn`, `outcome` |
| `CancelDelivered` | `turn`, `call` |
| `AgentArchived` | none |
| `AgentUnarchived` | none |
| `AgentDeleted` | none |
| `DeleteDelivered` | `child` |

A `ModelResponse` is served without its provider data, which only the model reads (agent §3.1).

| Header | On | Meaning |
|---|---|---|
| `Authorization: Bearer <token>` | every authenticated request | the bearer token (§5) |
| `WWW-Authenticate: Bearer` | every `401` response | the bearer challenge |
| `Accept: text/event-stream` | a prompt | answer with a stream |
| `Last-Event-ID` | a stream request | the reconnect cursor (§6) |

### 7.2 Stream events

| Event | Data | `id` |
|---|---|---|
| `records` | a batch of (sequence number, record) pairs | the batch's last sequence number |
| `truncated` | `{"base": …}`: compaction outran the cursor, and the records up to `base` cannot be replayed | `base` |
| `outcome` | the run outcome (a streamed prompt only, §6) | none |
| `end` | empty (a follow stream only, §6) | none |
| `error` | `{"code": …, "message": …}` (§3.1) | none |

### 7.3 Error codes

| Status | `code` | Cause |
|---|---|---|
| `400` | `bad_request` | malformed path, query, agent id, or body, a prompt whose content is empty or only white space (agent §4.3), a page size out of range (§7.1), or a body over the bound (§6) |
| `401` | `unauthorized` | missing or rejected token |
| `404` | `unknown_kind` | a kind the gateway does not route |
| `404` | `unknown_agent` | an archive or unarchive of an agent no turn created |
| `404` | `not_found` | a path that names no route (§7.1) |
| `405` | `method_not_allowed` | a route asked with a method it does not take; the answer's allow header names those it does |
| `409` | `turn_conflict` | the turn id is held with different content or budget |
| `409` | `kind_mismatch` | the agent is not of the named kind |
| `409` | `archived` | a new turn for an archived agent: refused until it is unarchived |
| `410` | `deleted` | a prompt, archive, or unarchive of a deleted agent |
| `500` | `internal` | a fault inside the gateway, such as a streamed prompt whose submit did not return |
| `502` | `upstream` | any other failure reaching the cluster |
| `503` | `unavailable` | unreachable, backpressure, no quorum, a leadership move, or a gateway that is stopping (§6): retryable |
| `504` | `timeout` | the wait lapsed: re-submitting the same turn id re-attaches. A wait of 0 lapses before the turn is submitted |

`turn_conflict`, `kind_mismatch`, and `deleted` are permanent rejections, which a client MUST NOT retry (agent §4.3, §4.5).

## 8. Security considerations

- **Trust boundary:** holding agent references and the cluster secret, the gateway sits inside the cluster's trust boundary; untrusted callers reach it only over HTTP.
- **Identity and isolation:** the gateway alone decides identity, and key prefixing isolates principals (§5).
- **Tokens:** the gateway MUST NOT log tokens, which holds for an error in a token file too, and MUST refuse to serve a development verifier on a non-loopback bind. A deployment SHOULD supply tokens by file or secret store, not on a command line.
- **Transport:** public TLS terminates in front of the gateway: a bearer token is readable over plaintext. The cluster transport is plaintext on a trusted network, guarded by the cluster secret, without which the gateway starts only when its transport listens on loopback (actor-cluster §10); a deployment whose transport crosses untrusted links MUST provision mutual TLS on it.
