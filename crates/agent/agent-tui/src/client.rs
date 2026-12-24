//! The calls the client makes on the gateway's HTTP/SSE surface
//! (agent-gateway §7.1), as one principal and for one agent kind. The requests and
//! the replies are the gateway's own declarations, [`agent_gateway::wire`].

use std::time::Duration;

use agent_gateway::wire;
use agent_gateway::wire::KindId;
use agent_gateway::wire::Record;
use agent_gateway::wire::RunOutcome;
use agent_gateway::wire::Seq;
use agent_gateway::wire::StreamEvent;
use agent_gateway::wire::TurnId;
use http_client::Origin;

/// What a streamed run yields before its outcome (agent-gateway §7.2).
pub enum StreamUpdate {
    /// Records committed after the stream's cursor, in order.
    Records(Vec<(Seq, Record)>),
    /// Compaction outran the cursor: the records up to here cannot be served.
    Truncated(Seq),
    /// The stream was lost, for this reason, and is being taken up again.
    Lost(String),
}

/// Bound on a whole call. A streamed prompt is not bound by it: a run can take
/// minutes.
const CALL_TIMEOUT: Duration = Duration::from_secs(30);

/// How long a streamed prompt can stay silent before it is taken for lost. The
/// gateway sends a keep-alive every 15 seconds.
const IDLE_TIMEOUT: Duration = Duration::from_secs(60);

/// How often in a row a lost stream is taken up again with nothing new heard
/// from it, and the first wait between two attempts. Each later wait doubles it,
/// up to `MAX_BACKOFF`: about a minute in all.
const REATTACHES: u32 = 10;
const BACKOFF: Duration = Duration::from_millis(500);
const MAX_BACKOFF: Duration = Duration::from_secs(10);

/// Why a prompt's stream ended without the run's outcome.
struct Interruption {
    why: String,
    /// Whether the run may go on, so that submitting the turn again re-attaches.
    /// Never for a refusal (agent-gateway §7.3).
    reattach: bool,
}

impl Interruption {
    /// The connection failed, which says nothing of the run.
    fn lost(why: String) -> Interruption {
        Interruption {
            why,
            reattach: true,
        }
    }

    fn failed(failure: wire::Failure) -> Interruption {
        let wire::Failure { code, message } = failure;
        Interruption {
            reattach: matches!(code.as_str(), "timeout" | "unavailable"),
            why: format!("{code}: {message}"),
        }
    }
}

#[derive(Clone)]
pub struct GatewayClient {
    origin: Origin,
    authorization: String,
    kind: KindId,
    idle: Duration,
    backoff: Duration,
}

impl GatewayClient {
    /// A client of the gateway at `base` (`http(s)://host[:port]`), acting as
    /// the principal `token` proves and addressing agents of `kind`.
    pub fn new(base: &str, token: &str, kind: &str) -> Result<GatewayClient, String> {
        // Refused here, not on each call that would send it.
        if token.contains(char::is_control) {
            return Err("the token holds a control character".to_string());
        }
        Ok(GatewayClient {
            idle: IDLE_TIMEOUT,
            backoff: BACKOFF,
            origin: Origin::parse(base)?,
            authorization: format!("Bearer {token}"),
            kind: KindId::new(kind),
        })
    }

    /// The first page of an agent's records, and its compaction base: the
    /// records up to the base cannot be served.
    pub async fn records(&self, agent: &str) -> Result<(Seq, Vec<(Seq, Record)>), String> {
        let target = wire::target::records(&self.kind, agent, Seq::ZERO);
        let page = self.call("GET", &target).await?;
        let page: wire::Records = serde_json::from_slice(&page).map_err(undecodable)?;
        Ok((page.base, page.records))
    }

    /// Cancel a run. Canceling one that has ended is not an error.
    pub async fn cancel(&self, agent: &str, turn: &str) -> Result<(), String> {
        let target = wire::target::cancel(&self.kind, agent, &TurnId::new(turn));
        self.call("POST", &target).await.map(drop)
    }

    /// Archive the agent: its runs end as canceled and it takes no new turn
    /// until it is unarchived (agent §4.5).
    pub async fn archive(&self, agent: &str) -> Result<(), String> {
        let target = wire::target::archive(&self.kind, agent);
        self.call("POST", &target).await.map(drop)
    }

    pub async fn unarchive(&self, agent: &str) -> Result<(), String> {
        let target = wire::target::unarchive(&self.kind, agent);
        self.call("POST", &target).await.map(drop)
    }

    /// Delete the agent for good. Deleting one already deleted is not an
    /// error.
    pub async fn delete(&self, agent: &str) -> Result<(), String> {
        let target = wire::target::agent(&self.kind, agent);
        self.call("DELETE", &target).await.map(drop)
    }

    /// Submit a turn and follow its run to the outcome, passing `on` what the
    /// agent commits after `from` on the way. The run outlives the stream
    /// (agent §4.3), so a stream that is lost, or whose wait lapsed, is taken up
    /// again from the last record heard, by submitting the same turn.
    pub async fn prompt(
        &self,
        agent: &str,
        turn: &str,
        content: &str,
        from: Seq,
        mut on: impl FnMut(StreamUpdate),
    ) -> Result<RunOutcome, String> {
        let body = wire::Prompt::new(TurnId::new(turn), content);
        let body = serde_json::to_string(&body).map_err(undecodable)?;
        let mut cursor = from;
        let mut attempts = 0;
        loop {
            let heard = cursor;
            let mut follow = |event: StreamEvent| {
                cursor = event.id().unwrap_or(cursor);
                match event {
                    StreamEvent::Records(records) => on(StreamUpdate::Records(records)),
                    StreamEvent::Truncated { base } => on(StreamUpdate::Truncated(base)),
                    _ => {}
                }
            };
            let Interruption { why, reattach } =
                match self.stream(agent, &body, heard, &mut follow).await {
                    Ok(outcome) => return Ok(outcome),
                    Err(interruption) => interruption,
                };
            if cursor > heard {
                attempts = 0;
            }
            if !reattach || attempts == REATTACHES {
                return Err(why);
            }
            on(StreamUpdate::Lost(why));
            tokio::time::sleep((self.backoff * (1 << attempts)).min(MAX_BACKOFF)).await;
            attempts += 1;
        }
    }

    /// One submit of a prompt's `body`, streamed from `from` to its end.
    async fn stream(
        &self,
        agent: &str,
        body: &str,
        from: Seq,
        on: &mut impl FnMut(StreamEvent),
    ) -> Result<RunOutcome, Interruption> {
        let path = wire::target::prompt(&self.kind, agent, from);
        let headers = [
            ("authorization", self.authorization.as_str()),
            ("content-type", "application/json"),
            ("accept", "text/event-stream"),
        ];
        let exchange = self
            .origin
            .exchange("POST", &path, &headers, body.as_bytes());
        let (status, mut reader) = self.heard(exchange).await?;
        if status != 200 {
            let body = self.heard(reader.read_body()).await?;
            return Err(match serde_json::from_slice::<wire::Envelope>(&body) {
                Ok(envelope) => Interruption::failed(envelope.error),
                // Not the gateway's answer: a proxy's, for a gateway that is
                // away, or a permanent refusal.
                Err(_) => Interruption {
                    why: refusal(status, &body),
                    reattach: (502..=504).contains(&status),
                },
            });
        }
        let broken = |e| Interruption {
            why: undecodable(e),
            reattach: false,
        };
        let mut pending = Vec::new();
        while let Some(chunk) = self.heard(reader.next_chunk()).await? {
            pending.extend_from_slice(&chunk);
            // A blank line ends a frame, and a chunk can end inside one.
            while let Some(end) = pending.windows(2).position(|pair| pair == b"\n\n") {
                let frame: Vec<u8> = pending.drain(..end + 2).collect();
                let frame = String::from_utf8_lossy(&frame);
                let field = |name: &str| frame.lines().find_map(|line| line.strip_prefix(name));
                let data = field("data:").unwrap_or_default().trim();
                let name = field("event:").unwrap_or_default().trim();
                match StreamEvent::parse(name, data).map_err(broken)? {
                    Some(StreamEvent::Outcome(outcome)) => return Ok(outcome),
                    Some(StreamEvent::Error(failure)) => return Err(Interruption::failed(failure)),
                    Some(event) => on(event),
                    None => {}
                }
            }
        }
        let closed = "the stream closed before the run's outcome";
        Err(Interruption::lost(closed.to_string()))
    }

    /// One wait on a streamed prompt's connection, which a live gateway ends
    /// within the idle timeout.
    async fn heard<T>(
        &self,
        wait: impl Future<Output = Result<T, String>>,
    ) -> Result<T, Interruption> {
        tokio::time::timeout(self.idle, wait)
            .await
            .unwrap_or_else(|_| Err("the gateway went silent".to_string()))
            .map_err(Interruption::lost)
    }

    /// One bodiless request, answered whole: the reply's body on a 2xx.
    async fn call(&self, method: &str, path: &str) -> Result<Vec<u8>, String> {
        let headers = [
            ("authorization", self.authorization.as_str()),
            ("content-type", "application/json"),
        ];
        let exchange = async {
            let (status, mut reader) = self.origin.exchange(method, path, &headers, b"").await?;
            Ok::<_, String>((status, reader.read_body().await?))
        };
        let (status, body) = tokio::time::timeout(CALL_TIMEOUT, exchange)
            .await
            .map_err(|_| format!("request to {path} timed out"))??;
        if (200..300).contains(&status) {
            Ok(body)
        } else {
            Err(refusal(status, &body))
        }
    }
}

/// A failed reply as `code: message`, or as it came if it is not the gateway's
/// envelope.
fn refusal(status: u16, body: &[u8]) -> String {
    match serde_json::from_slice::<wire::Envelope>(body) {
        Ok(wire::Envelope { error }) => format!("{}: {}", error.code, error.message),
        Err(_) => {
            let body = String::from_utf8_lossy(body);
            format!("gateway returned {status}: {body}")
        }
    }
}

fn undecodable(e: serde_json::Error) -> String {
    format!("undecodable reply: {e}")
}

#[cfg(test)]
mod tests {
    use super::*;

    use agent_gateway::wire::Completion;
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;
    use tokio::task::JoinHandle;

    /// A gateway that answers one request with `response`, in the pieces
    /// given, and yields the request it read.
    async fn serve(response: &[&str]) -> (String, JoinHandle<String>) {
        let (url, served) = serve_each(&[response]).await;
        let first = async move { served.await.expect("served").remove(0) };
        (url, tokio::spawn(first))
    }

    /// Ends a response without closing its connection.
    const SILENCE: &str = "";

    /// A gateway that answers one request after another, each on a connection of
    /// its own, and yields the requests.
    async fn serve_each(responses: &[&[&str]]) -> (String, JoinHandle<Vec<String>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let url = format!("http://{}", listener.local_addr().expect("addr"));
        let owned = |response: &&[&str]| response.iter().map(|piece| piece.to_string()).collect();
        let responses: Vec<Vec<String>> = responses.iter().map(owned).collect();
        let served = tokio::spawn(async move {
            let (mut requests, mut silent) = (Vec::new(), Vec::new());
            for response in responses {
                let (mut socket, _) = listener.accept().await.expect("accept");
                let mut request = [0u8; 4096];
                let n = socket.read(&mut request).await.expect("read");
                requests.push(String::from_utf8_lossy(&request[..n]).into_owned());
                let holds = response.iter().any(|piece| piece == SILENCE);
                for piece in response {
                    socket.write_all(piece.as_bytes()).await.expect("write");
                    socket.flush().await.expect("flush");
                }
                if holds {
                    silent.push(socket);
                }
            }
            requests
        });
        (url, served)
    }

    /// A client that waits milliseconds where the real one waits seconds.
    fn hasty(url: &str) -> GatewayClient {
        GatewayClient {
            idle: Duration::from_millis(300),
            backoff: Duration::from_millis(1),
            ..GatewayClient::new(url, "alice", "assistant").unwrap()
        }
    }

    fn json_reply(status: &str, body: &str) -> String {
        format!(
            "HTTP/1.1 {status}\r\ncontent-length: {}\r\n\r\n{body}",
            body.len()
        )
    }

    fn chunk(data: &str) -> String {
        format!("{:x}\r\n{data}\r\n", data.len())
    }

    const HEAD: &str = "host: 127.0.0.1\r\nconnection: close\r\n";
    const AUTH: &str = "authorization: Bearer alice\r\ncontent-type: application/json\r\n";

    #[tokio::test]
    async fn reads_and_cancels_with_the_gateways_requests() {
        let (url, served) = serve(&[&json_reply(
            "200 OK",
            r#"{"base":3,"records":[[4,{"at_nanos":7,"body":"WorkspaceReset"}]]}"#,
        )])
        .await;
        let gateway = GatewayClient::new(&url, "alice", "assist ant").unwrap();
        let (base, records) = gateway.records("de mo/é").await.unwrap();
        assert_eq!(
            (base, records.len(), records[0].0),
            (Seq::new(3), 1, Seq::new(4))
        );
        assert_eq!(
            served.await.unwrap(),
            format!(
                "GET /v1/assist%20ant/de%20mo%2F%C3%A9/records?from=0 HTTP/1.1\r\n{HEAD}content-length: 0\r\n{AUTH}\r\n"
            )
        );

        let (url, served) = serve(&["HTTP/1.1 204 No Content\r\n\r\n"]).await;
        let gateway = GatewayClient::new(&url, "alice", "assistant").unwrap();
        gateway.cancel("demo", "t-12-3?&").await.unwrap();
        assert_eq!(
            served.await.unwrap(),
            format!(
                "POST /v1/assistant/demo/cancel?turn=t-12-3%3F%26 HTTP/1.1\r\n{HEAD}content-length: 0\r\n{AUTH}\r\n"
            )
        );

        for (call, request) in [
            ("archive", "POST /v1/assistant/de%20mo/archive"),
            ("unarchive", "POST /v1/assistant/de%20mo/unarchive"),
            ("delete", "DELETE /v1/assistant/de%20mo"),
        ] {
            let (url, served) = serve(&["HTTP/1.1 204 No Content\r\n\r\n"]).await;
            let gateway = GatewayClient::new(&url, "alice", "assistant").unwrap();
            match call {
                "archive" => gateway.archive("de mo").await,
                "unarchive" => gateway.unarchive("de mo").await,
                _ => gateway.delete("de mo").await,
            }
            .unwrap();
            assert_eq!(
                served.await.unwrap(),
                format!("{request} HTTP/1.1\r\n{HEAD}content-length: 0\r\n{AUTH}\r\n")
            );
        }

        let (url, _) = serve(&[&json_reply(
            "401 Unauthorized",
            r#"{"error":{"code":"unauthorized","message":"no"}}"#,
        )])
        .await;
        let gateway = GatewayClient::new(&url, "alice", "assistant").unwrap();
        let refused = gateway.records("demo").await.unwrap_err();
        assert_eq!(refused, "unauthorized: no");
        assert!(GatewayClient::new(&url, "alice\n", "assistant").is_err());
    }

    /// The frames are a real gateway's, cut into chunks mid-frame.
    #[tokio::test]
    async fn streams_a_prompt_to_its_outcome() {
        let frames = concat!(
            ": keep-alive\n\n",
            "event: truncated\ndata: {\"base\":5}\nid: 5\n\n",
            "event: records\n",
            "data: [[6,{\"at_nanos\":1,\"body\":{\"RunStarted\":{\"turn\":\"t-12-3\"}}}],",
            "[7,{\"at_nanos\":2,\"body\":\"WorkspaceReset\"}]]\nid: 7\n\n",
            "event: outcome\ndata: {\"Ok\":{\"content\":\"smoke-ok\",\"tokens\":15}}\n\n",
        );
        let (first, rest) = frames.split_at(40);
        let (url, served) = serve(&[
            "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\n\r\n",
            &chunk(first),
            &chunk(rest),
            "0\r\n\r\n",
        ])
        .await;
        let gateway = GatewayClient::new(&url, "alice", "assistant").unwrap();
        let mut events = Vec::new();
        let outcome = gateway
            .prompt(
                "demo",
                "t-12-3",
                "say \"hi\"\nplease",
                Seq::new(17),
                |event| events.push(event),
            )
            .await;
        assert_eq!(outcome, Ok(Ok(Completion::new("smoke-ok", 15))));
        assert!(matches!(&events[0], StreamUpdate::Truncated(base) if *base == Seq::new(5)));
        assert!(
            matches!(&events[1], StreamUpdate::Records(records) if records.len() == 2 && records[1].0 == Seq::new(7))
        );
        assert_eq!(events.len(), 2);
        assert_eq!(
            served.await.unwrap(),
            format!(
                "POST /v1/assistant/demo/prompt?from=17 HTTP/1.1\r\n{HEAD}content-length: 48\r\n{AUTH}\
                 accept: text/event-stream\r\n\r\n{}",
                r#"{"content":"say \"hi\"\nplease","turn":"t-12-3"}"#
            )
        );
    }

    const STREAM: &str = "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n";

    /// Agent-gateway §7.3: a permanent rejection is never sent again.
    #[tokio::test]
    async fn a_refused_prompt_fails_at_once() {
        let conflict = r#"{"code":"turn_conflict","message":"turn t-9 re-submitted"}"#;
        let event = chunk(&format!("event: error\ndata: {conflict}\n\n"));
        let refused = json_reply("409 Conflict", &format!(r#"{{"error":{conflict}}}"#));
        let broken = chunk("event: records\ndata: {}\n\n");
        for (response, error) in [
            (
                &[STREAM, &event, "0\r\n\r\n"][..],
                "turn_conflict: turn t-9 re-submitted",
            ),
            (&[&refused], "turn_conflict: turn t-9 re-submitted"),
            (
                &[&json_reply("404 Not Found", "nope")],
                "gateway returned 404: nope",
            ),
            (&[STREAM, &broken], "undecodable reply: "),
        ] {
            let (url, served) = serve(response).await;
            let on = |event| assert!(!matches!(event, StreamUpdate::Lost(_)));
            let got = hasty(&url).prompt("demo", "t-9", "hi", Seq::ZERO, on).await;
            let got = got.expect_err("refused");
            assert!(got.starts_with(error), "{got}");
            served.await.unwrap();
        }
    }

    /// Agent-gateway §7.3: the run outlives its stream, so each way to lose the
    /// stream submits the same turn again, from the last record heard.
    #[tokio::test]
    async fn a_lost_stream_is_taken_up_where_it_ended() {
        let record = chunk(
            "event: records\ndata: [[6,{\"at_nanos\":1,\"body\":\"WorkspaceReset\"}]]\nid: 6\n\n",
        );
        let timeout = chunk("event: error\ndata: {\"code\":\"timeout\",\"message\":\"late\"}\n\n");
        let away = r#"{"error":{"code":"unavailable","message":"no quorum"}}"#;
        let outcome = chunk("event: outcome\ndata: {\"Ok\":{\"content\":\"ok\",\"tokens\":2}}\n\n");
        let (url, served) = serve_each(&[
            &[STREAM, &record, &timeout],
            &[&json_reply("503 Service Unavailable", away)],
            &[&json_reply("502 Bad Gateway", "<html>")],
            // Cut between two chunks, then silent before and inside the reply.
            &[STREAM],
            &[SILENCE],
            &[STREAM, SILENCE],
            &[STREAM, &outcome],
        ])
        .await;
        let (mut records, mut lost) = (0, Vec::new());
        let on = |event| match event {
            StreamUpdate::Records(batch) => records += batch.len(),
            StreamUpdate::Lost(why) => lost.push(why),
            StreamUpdate::Truncated(_) => panic!("nothing was compacted"),
        };
        let gateway = hasty(&url);
        let got = gateway.prompt("demo", "t-9", "hi", Seq::new(5), on).await;
        assert_eq!(got, Ok(Ok(Completion::new("ok", 2))));
        assert_eq!(records, 1);
        assert_eq!(
            lost,
            [
                "timeout: late",
                "unavailable: no quorum",
                "gateway returned 502: <html>",
                "connection closed before the chunk size completed",
                "the gateway went silent",
                "the gateway went silent",
            ]
        );
        let requests = served.await.unwrap();
        assert!(requests[0].starts_with("POST /v1/assistant/demo/prompt?from=5 "));
        for again in &requests[1..] {
            assert!(again.starts_with("POST /v1/assistant/demo/prompt?from=6 "));
            assert!(again.ends_with(r#"{"content":"hi","turn":"t-9"}"#));
        }
    }

    #[tokio::test]
    async fn a_gateway_that_stays_away_ends_the_prompt() {
        let mut lost = 0;
        let on = |_| lost += 1;
        let gateway = hasty("http://127.0.0.1:1");
        let got = gateway.prompt("demo", "t-9", "hi", Seq::ZERO, on).await;
        let error = got.expect_err("given up");
        assert!(error.starts_with("connect 127.0.0.1:1: "), "{error}");
        assert_eq!(lost, REATTACHES);
    }
}
