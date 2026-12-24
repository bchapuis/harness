# agent-tui

A terminal client of an `agent-gateway`. It opens one agent, the one its argument names or a new one, sends it a turn, shows the records the run commits as they stream in, cancels the run, and archives or deletes the agent.

It speaks the gateway's HTTP and Server-Sent Events surface ([agent gateway spec](../../../docs/agent-gateway-spec.md)) and nothing else: it joins no cluster and keeps no state on disk. It depends on `agent-gateway` for its `wire` module alone: the routes, bodies, and stream events the gateway serves, so the client cannot drift from the server.

## Run

Start a cluster and a gateway first. From the repository root, `./demo-agent.sh` boots three `agent-node` nodes and a gateway on `127.0.0.1:8080`; it needs `ANTHROPIC_API_KEY` and Docker. Then:

```sh
cargo run -p agent-tui -- demo
```

The argument is the agent to open. Without one, the client makes up a random id, shown as the transcript's title, and the first prompt creates that agent. To come back to an agent, pass its id.

| Flag | Default | Meaning |
| --- | --- | --- |
| `--url <base>` | `http://127.0.0.1:8080` | Gateway base URL, `http(s)://host[:port]` |
| `--token <t>` | `$AGENT_TOKEN`, else `anonymous` | Tenant bearer token |
| `--kind <k>` | `assistant` | Agent kind to address |

The defaults match the demo, whose gateway takes the bearer token as the tenant without verifying it. Against a gateway that verifies tokens, pass a real one, over `https://`.

## Keys

| Key | Effect | Request |
| --- | --- | --- |
| `Enter` | Send the prompt as a new turn and stream its run | `POST /v1/{kind}/{agent}/prompt`, accepting `text/event-stream` |
| `Esc` | Cancel the run in flight | `POST /v1/{kind}/{agent}/cancel` |
| `PgUp`, `PgDn` | Scroll the transcript | |
| `Ctrl-C` | Quit | |

Opening the agent reads its records with `GET /v1/{kind}/{agent}/records`.

## Commands

A prompt that is one of these words alone is a command on the open agent, not a turn. A command is taken during a run too.

| Command | Effect | Request |
| --- | --- | --- |
| `/archive` | End the agent's runs as canceled and close it to new turns. Its records stay readable. | `POST /v1/{kind}/{agent}/archive` |
| `/unarchive` | Open an archived agent to new turns again | `POST /v1/{kind}/{agent}/unarchive` |
| `/delete` | Delete the agent for good: its records, workspace, and stored files go, and its id is never usable again. The client asks first: `Enter` deletes, any other key keeps the agent. | `DELETE /v1/{kind}/{agent}` |

## Layout

| File | Role |
| --- | --- |
| `src/main.rs` | The flags, and the loop that draws and reads keys |
| `src/app.rs` | The state, and how a key or a gateway reply changes it |
| `src/client.rs` | The gateway calls, over `http-client` |
| `src/ui.rs` | The screen |

## Limits

- The client keeps no list of agents, and the gateway offers none: an agent is reached by its id alone.
- One agent per run of the client, and quitting does not cancel the run in flight.
- Opening an agent reads one page of its records, 500 by the gateway's default. The rest appear with the next run.
- A stream that is lost, or whose wait lapsed, is taken up again from the last record shown, by sending the same turn. After about a minute of attempts that bring nothing new, the client gives up and `Esc` no longer reaches the run, which may still go on: open the agent again to read what it did.
- The prompt is one line, edited at its end.
- The transcript is plain text. A tool's input and result are cut to 160 characters, and a record outside the conversation shows in its debug form. Width is counted in characters, so a wide one pushes its row past the edge.
- A control character in a record, such as the escape that starts a terminal command, is drawn as `�`, and a tab as four spaces: a model can quote text that nobody here vouches for.
- The tests cover the requests, the state, and the screen as drawn into a buffer. Nothing drives the client through a real terminal.
