# Edge: Specification

The key words **MUST**, **MUST NOT**, **SHOULD**, and **MAY** carry the meanings defined in RFC 2119.

## 1. Scope

The edge is the public HTTP/SSE front of an agent cluster, and its trust boundary. It joins the actor transport (cluster §4) as a non-voting member hosting no entity, and addresses each caller's session directly (§4). It scopes every session a request names under the principal its bearer token proves, and records ownership in the tenancy directory, an entity (entity §3) specified here by its observable behavior.

Tenancy exists only at the edge and in the directory; the entity layer carries none. An edge holds no durable state: a deployment MAY run any number of edges, each joined under its own node id.

### 1.1 Non-goals

- Per-tenant budgets and quotas: a budget bounds a run (agent §8.1).
- Session deletion.
- Token formats and introspection: a token means what the verifier says (§3.2).
- Any transport but HTTP and Server-Sent Events.

### 1.2 Conformance classes

- An **edge**: §3.1, §4, §5, §6, §7, §9, and the caller's side of §3.2 and §3.3.
- A **token verifier**: §3.2.
- A **directory**: §3.3, §8.4.
- A **deployment**: §4, §9.

## 2. Model

- **Front end**: an HTTP client of the edge.
- **Principal**: the tenant identity a request acts as, named by a **principal id** (§5).
- **Kind**, **session**, **record**, **turn**, **run**, **run outcome**: the agent's terms (agent §2).
- **Client session id**: the session id a front end names in a request path, beside a kind. The **scoped session key** is the key the edge addresses for it (§5).
- **Root session**: a session a front end names. A **child session** is one a delegation derived (agent §7).
- **Cursor**: a journal sequence number (agent §3.4). A read or a stream yields only records strictly after it, and none at or below the **compaction base**.
- **Prompt**, **follow stream**, **listing**: a request on the prompt route, the response of the stream route, and that of the sessions route (§8.1). A **streamed prompt** is one answered as a stream.
- **Wait**: how long a prompt holds its caller for the run outcome.
- **Tenancy directory**: one entity per principal, keyed by the principal id, that indexes the entity names the principal owns (§3.3). Each **entry** is a name with a display **label**.
- **Development verifier**: a token verifier that takes the token itself as the principal id.

## 3. Seams

### 3.1 The HTTP/SSE surface

A boundary: the edge implements it, and front ends consume it. Its routes, bodies, headers, events, and codes are registered in §8.

- Every route under `/v1` MUST authenticate (§5).
- The edge MUST answer every failure with the error envelope (§8.1) carrying a stable code (§8.3), and on a stream with the `error` event (§8.2).
- A run that ran and failed MUST answer `200` with an outcome carrying the run's error, never an error status (agent §4.3).
- The JSON of a served record (§8.1) belongs to this surface, not to the session's journal: a change to how a session stores its records (agent §2) MUST NOT by itself change what the edge serves.

### 3.2 Token verification (`TokenVerifier`)

A plug point: a deployment supplies the verifier, and the edge consults it on every authenticated request.

```rust
pub trait TokenVerifier: Send + Sync {
    fn verify(&self, token: &str) -> Option<PrincipalId>;
}
```

`verify` maps a bearer token to the `PrincipalId` it authenticates, or to nothing when the token is unknown or malformed.

- A verifier MUST return only well-formed principal ids (§5).
- A verifier MAY be stateful and impure.
- The edge MUST consult the verifier outside any entity.
- The edge MUST NOT drop a connection when the verifier is replaced while serving (a token rotation).

### 3.3 The tenancy directory

A boundary: the edge calls it, and the directory (§2) implements it. Its manifests are registered in §8.4.

| Command | Reply | Commits |
|---|---|---|
| record (a name and a label) | created, updated, or unchanged | the entry, unless the name is already held under that label |
| forget (a name) | whether an entry was removed | the removal, if any |
| list by type (an entity type) | every entry of that type, in key order | nothing |

- A directory MUST NOT reach into the entities it names.
- A reference to a directory is an in-cluster capability, never a tenant credential.
- A caller MUST NOT record a label that mirrors the named entity's live state.

## 4. Cluster membership

- The edge MUST reach sessions through a routing-only client view (agent §3.4), and the directory as a client of its entity type (§8.4), both resolved through discovery (actor §3.7).
- The edge's node id MUST lie outside the voter roster, and each node MUST admit it explicitly.
- The edge MUST NOT vote, and MUST NOT host an entity.
- The edge MUST route only kinds the nodes host.
- The edge MUST NOT serve before every kind it routes and the directory have resolved.
- A request naming a kind the edge does not route MUST fail with `404` (§8.3).

## 5. Identity and session keys

- A request names its principal by a bearer token (§8.1): one without a token, or with one the verifier rejects, MUST fail with `401` and the bearer challenge (§8.1), before any other effect.
- For a request authenticated as principal `P` naming client session id `s`, the edge MUST address the session `(kind, P/s)`.
- The edge MUST take the prefix from the verified principal alone, never from the front end.
- A principal id MUST be non-empty and consist of ASCII letters and digits, `_`, `-`, and `.` only.
- A client session id MUST be non-empty and free of `/`; a request naming any other MUST fail with `400`.
- The edge MUST validate the session id and resolve the kind before any side effect, the directory record of §7 included.
- A child session id (agent §7) MUST differ from every scoped session key an edge can admit.
- The edge MUST NOT address a child session for a front end, and a listing MUST NOT return one.
- Children of distinct principals have distinct ids (agent §7).

## 6. Prompts and streams

A stream carries committed records as Server-Sent Events (§8.2).

- The edge MUST bound a prompt's wait by a configured ceiling, clamping a larger requested wait to it.
- The edge MUST bound the request body.
- A stream MUST resume strictly after the cursor its request presents: the last event id when it is a sequence number, else `from` (§8.1).
- A stream MUST emit `truncated` before resuming past a compaction gap.
- A follow stream MUST end with `end` once its turn has ended, as following a turn does (agent §3.4): after the batch holding the turn's `RunEnded`, or at once when the turn's recorded outcome shows it ended behind the cursor.
- A follow stream MUST stay open on a turn not yet accepted.
- A streamed prompt MUST end with `outcome` once its run has ended: after the batch holding the turn's `RunEnded`, or alone, without waiting for that record, when it lies behind the cursor.
- A streamed prompt MUST end with `error` once its submit is refused (a `409` code, §8.3) or the caller's wait ends.

## 7. The ownership index

- Before submitting each prompt, the edge MUST record the root session in its principal's directory, under the entity name of its kind and scoped session key, labelled with the client session id.
- A failed record MUST NOT fail the prompt.
- The edge MUST record only root sessions.
- A listing MUST read the principal's own directory (list by type, for the requested kind) and return each entry's client session id, dropping any entry whose key is not a scoped session key of the principal (§5).
- The edge MUST NOT gate a read of records, a follow stream, or a cancel on the directory.

## 8. Registries

### 8.1 Routes, bodies, and headers

`{kind}` is a kind and `{session}` a client session id. `from` is a cursor (0 when absent), `limit` a page size (500 when absent), and `turn` a turn id (agent §4.3).

| Route | Query | Effect |
|---|---|---|
| `POST /v1/{kind}/{session}/prompt` | `from` | Submit a turn and answer its run outcome, or stream the run from `from` (§6). |
| `GET /v1/{kind}/{session}/records` | `from`, `limit` | One page of committed records after `from`. |
| `GET /v1/{kind}/{session}/stream` | `turn`, `from` | Stream committed records after `from` until `turn` has ended (§6). |
| `POST /v1/{kind}/{session}/cancel` | `turn` | Cancel the named run (agent §8.2); `204` on success. |
| `GET /v1/sessions` | `kind` | The principal's root sessions of one kind, from its directory (§7). |
| `GET /healthz`, `GET /readyz` | none | Unauthenticated liveness, and readiness (`503` once a shutdown drain begins). |

| Body | JSON |
|---|---|
| a prompt's request | `{"turn": …, "content": …, "within_secs": …}`, the wait optional and 600 seconds when absent |
| a prompt's reply | `{"outcome": …}` |
| a page of records | `{"records": […], "base": …}`: (sequence number, record) pairs, and the compaction base |
| a record | `{"at_nanos": …, "body": …}`: the writing leader's clock reading, and one of the record kinds of agent §9.2 |
| a listing | `{"sessions": [{"session": …, "label": …}]}` |
| the error envelope | `{"error": {"code": …, "message": …}}` (§3.1) |

A record's `body` is the JSON string of its kind's name for a kind without fields, else an object whose one member, named for the kind, holds an object of its fields. An outcome is `{"Ok": …}` or `{"Err": …}`: a run's success holds `content` and `tokens`, and an error is the JSON string of its name, or an object whose one member, named for the error, holds its detail.

| Record kind | Fields |
|---|---|
| `SessionCreated` | `kind`, `digest`, `parent` (null, or `session`, `turn`, and `root`), `root` |
| `TurnSubmitted` | `turn`, `content`, `budget` (`tokens` and `steps`), `explicit` |
| `TurnStarted` | `turn` |
| `ModelResponse` | `turn`, `content`, `calls` (each `id`, `name`, and `input`), `usage` (`input_tokens` and `output_tokens`) |
| `ToolOutcome` | `turn`, `call`, `outcome` |
| `ChildRun` | `turn`, `call`, `child_kind`, `child_session`, `child_turn`, `budget` |
| `WorkspaceReset` | none |
| `TierAcquired` | `turn`, `tier` (the tier's name) |
| `RunEnded` | `turn`, `outcome` |
| `CancelDelivered` | `turn`, `call` |

| Header | On | Meaning |
|---|---|---|
| `Authorization: Bearer <token>` | every authenticated request | the bearer token (§5) |
| `WWW-Authenticate: Bearer` | every `401` response | the bearer challenge |
| `Accept: text/event-stream` | a prompt | answer with a stream |
| `Last-Event-ID` | a stream request | the reconnect cursor (§6) |

### 8.2 Stream events

| Event | Data | `id` |
|---|---|---|
| `records` | a batch of (sequence number, record) pairs | the batch's last sequence number |
| `truncated` | `{"base": …}`: compaction outran the cursor, and the records up to `base` cannot be replayed | `base` |
| `outcome` | the run outcome (a streamed prompt only, §6) | none |
| `end` | empty (a follow stream only, §6) | none |
| `error` | `{"code": …, "message": …}` (§3.1) | none |

### 8.3 Error codes

| Status | `code` | Cause |
|---|---|---|
| `400` | `bad_request` | malformed session id or body, or a body over the bound (§6) |
| `401` | `unauthorized` | missing or rejected token |
| `404` | `unknown_kind` | a kind the edge does not route |
| `409` | `turn_conflict` | the turn id is held with different content or budget |
| `409` | `kind_mismatch` | the session is not of the named kind |
| `502` | `upstream` | any other failure reaching the cluster |
| `503` | `unavailable` | unreachable, backpressure, no quorum, or a leadership move: retryable |
| `504` | `timeout` | the wait lapsed: re-submitting the same turn id re-attaches |

Both `409` codes are permanent submit rejections, which a front end MUST NOT retry (agent §4.3).

### 8.4 Directory manifests

The directory's entity type is `tenancy.Directory`. Its commands (§3.3):

| Command | Manifest |
|---|---|
| record | `tenancy.Record` |
| forget | `tenancy.Forget` |
| list by type | `tenancy.ListByType` |

## 9. Security considerations

- **Trust boundary:** holding session references and the cluster secret, the edge sits inside the cluster's trust boundary; untrusted callers reach it only over HTTP.
- **Identity and isolation:** the edge alone decides identity, and key prefixing, not the directory, isolates principals (§5, §3.3).
- **Tokens:** the edge MUST NOT log tokens, and MUST refuse to serve a development verifier on a non-loopback bind. A deployment SHOULD supply tokens by file or secret store, not on a command line.
- **Transport:** public TLS terminates in front of the edge: a bearer token is readable over plaintext. The cluster transport is plaintext on a trusted network, guarded by the cluster secret; a deployment whose transport crosses untrusted links MUST provision mutual TLS on it.
