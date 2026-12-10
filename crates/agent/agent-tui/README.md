# agent-tui

A terminal client of an `agent-gateway`. It opens one session, the one its argument names or a new one, sends it a turn, shows the records the run commits as they stream in, and cancels the run.

It speaks the gateway's HTTP and Server-Sent Events surface ([agent gateway spec](../../../docs/agent-gateway-spec.md)) and nothing else: it joins no cluster and keeps no state on disk. It depends on `agent-gateway` for its `wire` module alone: the routes, bodies, and stream events the gateway serves, so the client cannot drift from the server.

## Run

Start a cluster and a gateway first. From the repository root, `./demo-agent.sh` boots three `agent-node` nodes and a gateway on `127.0.0.1:8080`; it needs `ANTHROPIC_API_KEY` and Docker. Then:

```sh
cargo run -p agent-tui -- demo
```

The argument is the session to open. Without one, the client makes up a random id, shown as the transcript's title, and the first prompt creates that session. To come back to a session, pass its id.

| Flag | Default | Meaning |
| --- | --- | --- |
| `--url <base>` | `http://127.0.0.1:8080` | Gateway base URL, `http(s)://host[:port]` |
| `--token <t>` | `$AGENT_TOKEN`, else `anonymous` | Tenant bearer token |
| `--kind <k>` | `assistant` | Agent kind to address |

The defaults match the demo, whose gateway takes the bearer token as the tenant without verifying it. Against a gateway that verifies tokens, pass a real one, over `https://`.

## Keys

| Key | Effect | Request |
| --- | --- | --- |
| `Enter` | Send the prompt as a new turn and stream its run | `POST /v1/{kind}/{session}/prompt`, accepting `text/event-stream` |
| `Esc` | Cancel the run in flight | `POST /v1/{kind}/{session}/cancel` |
| `PgUp`, `PgDn` | Scroll the transcript | |
| `Ctrl-C` | Quit | |

Opening the session reads its records with `GET /v1/{kind}/{session}/records`.

## Layout

| File | Role |
| --- | --- |
| `src/main.rs` | The flags, and the loop that draws and reads keys |
| `src/app.rs` | The state, and how a key or a gateway reply changes it |
| `src/client.rs` | The three gateway calls, over `agent-http` |
| `src/ui.rs` | The screen |

## Limits

- The client keeps no list of sessions, and the gateway offers none: a session is reached by its id alone.
- One session per run of the client, and quitting does not cancel the run in flight.
- Opening a session reads one page of its records, 500 by the gateway's default. The rest appear with the next run.
- The prompt is one line, edited at its end.
- The transcript is plain text. A tool's input and result are cut to 160 characters, and a record outside the conversation shows in its debug form. Width is counted in characters, so a wide one pushes its row past the edge.
- The tests cover the requests, the state, and the screen as drawn into a buffer. Nothing drives the client through a real terminal.
