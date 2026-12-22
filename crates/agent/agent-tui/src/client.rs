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
use agent_http::Origin;

/// What a streamed run yields before its outcome (agent-gateway §7.2).
pub enum StreamUpdate {
    /// Records committed after the stream's cursor, in order.
    Records(Vec<(Seq, Record)>),
    /// Compaction outran the cursor: the records up to here cannot be served.
    Truncated(Seq),
}

/// Bound on a whole call. A streamed prompt is not bound by it: a run can take
/// minutes.
const CALL_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone)]
pub struct GatewayClient {
    origin: Origin,
    authorization: String,
    kind: KindId,
}

impl GatewayClient {
    /// A client of the gateway at `base` (`http(s)://host[:port]`), acting as
    /// the principal `token` proves and addressing agents of `kind`.
    pub fn new(base: &str, token: &str, kind: &str) -> Result<GatewayClient, String> {
        Ok(GatewayClient {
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
    /// agent commits after `from` on the way.
    pub async fn prompt(
        &self,
        agent: &str,
        turn: &str,
        content: &str,
        from: Seq,
        mut on: impl FnMut(StreamUpdate),
    ) -> Result<RunOutcome, String> {
        let path = wire::target::prompt(&self.kind, agent, from);
        let body = wire::Prompt::new(TurnId::new(turn), content);
        let body = serde_json::to_string(&body).map_err(undecodable)?;
        let headers = [
            ("authorization", self.authorization.as_str()),
            ("content-type", "application/json"),
            ("accept", "text/event-stream"),
        ];
        let (status, mut reader) = self
            .origin
            .exchange("POST", &path, &headers, body.as_bytes())
            .await?;
        if status != 200 {
            return Err(refusal(status, &reader.read_body().await?));
        }
        let mut pending = Vec::new();
        while let Some(chunk) = reader.next_chunk().await? {
            pending.extend_from_slice(&chunk);
            // A blank line ends a frame, and a chunk can end inside one.
            while let Some(end) = pending.windows(2).position(|pair| pair == b"\n\n") {
                let frame: Vec<u8> = pending.drain(..end + 2).collect();
                let frame = String::from_utf8_lossy(&frame);
                let field = |name: &str| frame.lines().find_map(|line| line.strip_prefix(name));
                let data = field("data:").unwrap_or_default().trim();
                let name = field("event:").unwrap_or_default().trim();
                match StreamEvent::parse(name, data).map_err(undecodable)? {
                    Some(StreamEvent::Records(records)) => on(StreamUpdate::Records(records)),
                    Some(StreamEvent::Truncated { base }) => on(StreamUpdate::Truncated(base)),
                    Some(StreamEvent::Outcome(outcome)) => return Ok(outcome),
                    Some(StreamEvent::Error(_)) => return Err(data.to_string()),
                    Some(StreamEvent::End) | None => {}
                }
            }
        }
        Err("the stream closed before the run's outcome".to_string())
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

fn refusal(status: u16, body: &[u8]) -> String {
    format!(
        "gateway returned {status}: {}",
        String::from_utf8_lossy(body)
    )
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
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let url = format!("http://{}", listener.local_addr().expect("addr"));
        let response: Vec<String> = response.iter().map(|piece| piece.to_string()).collect();
        let served = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("accept");
            let mut request = [0u8; 4096];
            let n = socket.read(&mut request).await.expect("read");
            for piece in response {
                socket.write_all(piece.as_bytes()).await.expect("write");
                socket.flush().await.expect("flush");
            }
            String::from_utf8_lossy(&request[..n]).into_owned()
        });
        (url, served)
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
                "GET /v1/assist%20ant/de%20mo/%C3%A9/records?from=0 HTTP/1.1\r\n{HEAD}content-length: 0\r\n{AUTH}\r\n"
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
        assert!(refused.starts_with("gateway returned 401: "), "{refused}");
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

    #[tokio::test]
    async fn a_prompt_fails_on_an_error_event_a_refusal_or_a_cut_stream() {
        let head = "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n";
        let conflict = r#"{"code":"turn_conflict","message":"turn t-9 re-submitted"}"#;
        let (url, _) = serve(&[
            head,
            &chunk(&format!("event: error\ndata: {conflict}\n\n")),
            "0\r\n\r\n",
        ])
        .await;
        let prompt = |url: String| async move {
            let gateway = GatewayClient::new(&url, "alice", "assistant").unwrap();
            gateway.prompt("demo", "t-9", "hi", Seq::ZERO, |_| {}).await
        };
        assert_eq!(prompt(url).await, Err(conflict.to_string()));

        let (url, _) = serve(&[&json_reply("503 Service Unavailable", "busy")]).await;
        assert_eq!(
            prompt(url).await,
            Err("gateway returned 503: busy".to_string())
        );

        let (url, _) = serve(&[head, &chunk("event: records\ndata: []\n\n")]).await;
        assert_eq!(
            prompt(url).await,
            Err("connection closed before the chunk size completed".to_string())
        );
    }
}
