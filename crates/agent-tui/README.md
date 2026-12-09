# agent-tui

A terminal client of an `agent-gateway`. It lists a tenant's sessions, opens one, sends it a turn, shows the records the run commits as they stream in, and cancels the run.

It speaks the gateway's HTTP and Server-Sent Events surface ([edge spec](../../docs/edge-spec.md)) and nothing else: it joins no cluster and keeps no state on disk. It depends on `agent-gateway` for its `wire` module alone: the routes, bodies, and stream events the gateway serves, so the client cannot drift from the server.

## Run

Start a cluster and a gateway first. From the repository root, `./demo-agent.sh` boots three `agent-standalone` nodes and a gateway on `127.0.0.1:8080`; it needs `ANTHROPIC_API_KEY` and Docker. Then:

```sh
cargo run -p agent-tui
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `--url <base>` | `http://127.0.0.1:8080` | Gateway base URL, `http(s)://host[:port]` |
| `--token <t>` | `$AGENT_TOKEN`, else `anonymous` | Tenant bearer token |
| `--kind <k>` | `assistant` | Agent kind to address |
| `--session <s>` | `demo` | Session to open on start |

The defaults match the demo, whose gateway takes the bearer token as the tenant without verifying it. Against a gateway that verifies tokens, pass a real one, over `https://`.

## Keys

| Key | Effect | Request |
| --- | --- | --- |
| `Enter` | Send the prompt as a new turn and stream its run | `POST /v1/{kind}/{session}/prompt`, accepting `text/event-stream` |
| `Esc` | Cancel the run in flight | `POST /v1/{kind}/{session}/cancel` |
| `Up`, `Down` | Open the previous or next session | `GET /v1/{kind}/{session}/records` |
| `PgUp`, `PgDn` | Scroll the transcript | |
| `Ctrl-C` | Quit | |

The session list is `GET /v1/sessions?kind={kind}`, read at start and after each run.

## Layout

| File | Role |
| --- | --- |
| `src/main.rs` | The flags, and the loop that draws and reads keys |
| `src/app.rs` | The state, and how a key or a gateway reply changes it |
| `src/client.rs` | The four gateway calls, over `agent-http` |
| `src/ui.rs` | The screen |

## Limits

- A session is created only by naming it in `--session`. The gateway lists it once its first prompt is recorded.
- No other session opens while a run is in flight, and quitting does not cancel the run.
- Opening a session reads one page of its records, 500 by the gateway's default. The rest appear with the next run.
- The prompt is one line, edited at its end.
- The transcript is plain text. A tool's input and result are cut to 160 characters, and a record outside the conversation shows in its debug form. Width is counted in characters, so a wide one pushes its row past the edge.
- The tests cover the requests, the state, and the screen as drawn into a buffer. Nothing drives the client through a real terminal.
