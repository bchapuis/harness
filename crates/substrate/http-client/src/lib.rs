//! A hand-rolled HTTP/1.1 client: one request per connection, the response
//! read whole or chunk by chunk.
//!
//! Its callers are the terminal client's gateway connection, the agent node's
//! model socket, and the machine node's image store. Everything above the
//! framing (paths, auth, retries, SSE) is theirs. Deliberate limitations: no
//! connection reuse, no redirects, and no trailers.

use std::sync::Arc;

use rustls::pki_types::ServerName;
use tokio::io::AsyncRead;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWrite;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

/// The most a response head can take, and a chunk's size line. Real ones are a
/// few kilobytes and a few bytes.
const MAX_HEAD: usize = 64 * 1024;
const MAX_LINE: usize = 4 * 1024;

/// The most a whole body can take, and one chunk of a streamed body. A stream
/// read by [`Reader::next_chunk`] has no bound on its sum.
const MAX_BODY: usize = 64 * 1024 * 1024;

trait Io: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Io for T {}

/// A server to send requests to: `https://host[:port]`, verified against the
/// `webpki` roots, or plain `http://host[:port]` for a local fake.
#[derive(Clone)]
pub struct Origin {
    host: String,
    port: u16,
    tls: Option<(TlsConnector, ServerName<'static>)>,
}

impl Origin {
    /// Parse a base URL: a scheme and a bare `host[:port]`, no path. An IPv6
    /// address stands in brackets.
    pub fn parse(base: &str) -> Result<Origin, String> {
        let (secure, rest) = if let Some(rest) = base.strip_prefix("https://") {
            (true, rest)
        } else if let Some(rest) = base.strip_prefix("http://") {
            (false, rest)
        } else {
            return Err(format!("unsupported url (expected http(s)://host): {base}"));
        };
        let rest = rest.trim_end_matches('/');
        if rest.is_empty() || rest.contains('/') {
            return Err(format!("expected a bare host[:port], got: {base}"));
        }
        // The colons inside an IPv6 address's brackets are not the port's.
        let after_address = rest.rfind(']').map_or(0, |end| end + 1);
        let (host, port) = match rest[after_address..].rfind(':') {
            Some(colon) => {
                let (host, port) = rest.split_at(after_address + colon);
                let port = port[1..].parse().map_err(|e| format!("bad port: {e}"))?;
                (host, port)
            }
            None => (rest, if secure { 443 } else { 80 }),
        };
        // `connect` and the certificate check take the address bare.
        let host = host
            .strip_prefix('[')
            .and_then(|host| host.strip_suffix(']'))
            .unwrap_or(host)
            .to_string();
        if host.is_empty() {
            return Err(format!("expected a host, got: {base}"));
        }
        let tls = if secure {
            let roots = rustls::RootCertStore {
                roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
            };
            let config = rustls::ClientConfig::builder()
                .with_root_certificates(roots)
                .with_no_client_auth();
            let name =
                ServerName::try_from(host.clone()).map_err(|e| format!("bad server name: {e}"))?;
            Some((TlsConnector::from(Arc::new(config)), name))
        } else {
            None
        };
        Ok(Origin { host, port, tls })
    }

    /// Send one request on a fresh connection and read the response head.
    /// Returns the status and a [`Reader`] positioned at the body.
    pub async fn exchange(
        &self,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: &[u8],
    ) -> Result<(u16, Reader), String> {
        // A line break in a header would end it early and start another.
        for (name, value) in headers {
            if name.contains(char::is_control) || value.contains(char::is_control) {
                return Err(format!("the {name:?} header holds a control character"));
            }
        }
        let tcp = TcpStream::connect((self.host.as_str(), self.port))
            .await
            .map_err(|e| format!("connect {}:{}: {e}", self.host, self.port))?;
        let stream: Box<dyn Io> = match &self.tls {
            Some((connector, name)) => Box::new(
                connector
                    .connect(name.clone(), tcp)
                    .await
                    .map_err(|e| format!("tls: {e}"))?,
            ),
            None => Box::new(tcp),
        };
        send(stream, &self.request(method, path, headers, body)).await
    }

    /// The request's bytes. `connection: close` lets a response without a
    /// length end at EOF.
    fn request(&self, method: &str, path: &str, headers: &[(&str, &str)], body: &[u8]) -> Vec<u8> {
        let mut head = format!(
            "{method} {path} HTTP/1.1\r\nhost: {}\r\nconnection: close\r\ncontent-length: {}\r\n",
            self.host,
            body.len()
        );
        for (name, value) in headers {
            head.push_str(&format!("{name}: {value}\r\n"));
        }
        head.push_str("\r\n");
        [head.as_bytes(), body].concat()
    }
}

/// Send a request's bytes and read the response head. A server can refuse a
/// request before it has read all of it, and close: the send then fails, and
/// the refusal is the answer if it still arrives.
async fn send(mut stream: Box<dyn Io>, request: &[u8]) -> Result<(u16, Reader), String> {
    let sent = async {
        stream.write_all(request).await?;
        // A TLS stream can still hold the request's tail in memory here, and
        // reading the response does not write it out.
        stream.flush().await
    };
    match sent.await {
        Ok(()) => Reader::open(stream).await,
        Err(e) => Reader::open(stream).await.map_err(|_| format!("send: {e}")),
    }
}

/// A response body, read after its head.
pub struct Reader {
    stream: Box<dyn Io>,
    headers: Vec<(String, String)>,
    /// Bytes received and not yet consumed.
    buf: Vec<u8>,
    chunked: bool,
    content_length: Option<usize>,
}

impl Reader {
    /// Read up to the final response's body, past the interim (1xx) responses
    /// that can precede it.
    async fn open(stream: Box<dyn Io>) -> Result<(u16, Reader), String> {
        let mut reader = Reader {
            stream,
            headers: Vec::new(),
            buf: Vec::new(),
            chunked: false,
            content_length: None,
        };
        // The bound is on all the heads together.
        let mut left = MAX_HEAD;
        let (status, head) = loop {
            let end = reader.find(b"\r\n\r\n", left, "response head").await?;
            left -= end;
            let head: Vec<u8> = reader.buf.drain(..end + 4).collect();
            let head = String::from_utf8_lossy(&head).into_owned();
            let status_line = head.lines().next().unwrap_or_default();
            let status: u16 = status_line
                .split_whitespace()
                .nth(1)
                .and_then(|code| code.parse().ok())
                .ok_or_else(|| format!("malformed status line: {status_line}"))?;
            if !(100..200).contains(&status) {
                break (status, head);
            }
        };
        for line in head.split("\r\n").skip(1) {
            let Some((name, value)) = line.split_once(':') else {
                continue;
            };
            let value = value.trim();
            if name.eq_ignore_ascii_case("transfer-encoding") {
                reader.chunked |= value.to_ascii_lowercase().contains("chunked");
            } else if name.eq_ignore_ascii_case("content-length") {
                let len = value
                    .parse()
                    .map_err(|e| format!("bad content length {value:?}: {e}"))?;
                reader.content_length = Some(len);
            }
            reader.headers.push((name.to_string(), value.to_string()));
        }
        Ok((status, reader))
    }

    /// The response's headers, in order and as sent: a name's case is the
    /// server's.
    pub fn headers(&self) -> &[(String, String)] {
        &self.headers
    }

    /// The whole body: chunked, by its content length, or to EOF. An error if
    /// it was cut short or is larger than [`MAX_BODY`].
    pub async fn read_body(&mut self) -> Result<Vec<u8>, String> {
        if self.chunked {
            let mut body = Vec::new();
            while let Some(chunk) = self.next_chunk().await? {
                bounded(body.len() + chunk.len(), MAX_BODY, "body")?;
                body.extend_from_slice(&chunk);
            }
            return Ok(body);
        }
        let Some(len) = self.content_length else {
            while self.fill().await? {
                bounded(self.buf.len(), MAX_BODY, "body")?;
            }
            return Ok(std::mem::take(&mut self.buf));
        };
        bounded(len, MAX_BODY, "body")?;
        while self.buf.len() < len {
            if !self.fill().await? {
                return Err(format!("truncated body: {} of {len} bytes", self.buf.len()));
            }
        }
        Ok(self.buf.drain(..len).collect())
    }

    /// The next chunk of a chunked body, or `None` at the zero-length chunk
    /// that ends it. A connection that closes before that chunk is an error,
    /// since the body was cut short. A body that is not chunked, as a proxy
    /// can pass on a stream, comes in the pieces received.
    pub async fn next_chunk(&mut self) -> Result<Option<Vec<u8>>, String> {
        if !self.chunked {
            return self.next_piece().await;
        }
        let end = self.find(b"\r\n", MAX_LINE, "chunk size").await?;
        let line: Vec<u8> = self.buf.drain(..end + 2).collect();
        let line = String::from_utf8_lossy(&line[..end]);
        let size = line.split(';').next().unwrap_or_default().trim();
        let size =
            usize::from_str_radix(size, 16).map_err(|e| format!("bad chunk size {size:?}: {e}"))?;
        if size == 0 {
            return Ok(None);
        }
        bounded(size, MAX_BODY, "chunk")?;
        // The chunk's bytes, then its CRLF.
        while self.buf.len() < size + 2 {
            if !self.fill().await? {
                return Err("truncated chunk".to_string());
            }
        }
        let chunk = self.buf.drain(..size).collect();
        if self.buf.drain(..2).ne(*b"\r\n") {
            return Err("a chunk is longer than its stated size".to_string());
        }
        Ok(Some(chunk))
    }

    /// The next bytes of a body framed by its content length or by EOF.
    async fn next_piece(&mut self) -> Result<Option<Vec<u8>>, String> {
        if self.content_length == Some(0) {
            return Ok(None);
        }
        if self.buf.is_empty() && !self.fill().await? {
            return match self.content_length {
                Some(left) => Err(format!("truncated body: {left} bytes missing")),
                None => Ok(None),
            };
        }
        let len = self
            .buf
            .len()
            .min(self.content_length.unwrap_or(usize::MAX));
        if let Some(left) = &mut self.content_length {
            *left -= len;
        }
        Ok(Some(self.buf.drain(..len).collect()))
    }

    /// Where `delimiter` first is in the bytes received, which must be within
    /// `max` bytes, receiving until it is there. `what` it ends names it in an
    /// error.
    async fn find(&mut self, delimiter: &[u8], max: usize, what: &str) -> Result<usize, String> {
        loop {
            let window = &self.buf[..self.buf.len().min(max)];
            let found = window
                .windows(delimiter.len())
                .position(|bytes| bytes == delimiter);
            if let Some(end) = found {
                return Ok(end);
            }
            // At `max` the window is full and holds no delimiter.
            bounded(self.buf.len() + 1, max, what)?;
            if !self.fill().await? {
                return Err(format!("connection closed before the {what} completed"));
            }
        }
    }

    /// Receive more bytes into `buf`; `false` at EOF. A peer that closes
    /// without a TLS `close_notify` is an error, not an EOF: anyone on the path
    /// can cut a connection that way, and a body that ends at EOF would read as
    /// complete. A complete response is never read this far.
    async fn fill(&mut self) -> Result<bool, String> {
        let mut tmp = [0u8; 8192];
        let n = self
            .stream
            .read(&mut tmp)
            .await
            .map_err(|e| format!("receive: {e}"))?;
        self.buf.extend_from_slice(&tmp[..n]);
        Ok(n > 0)
    }
}

fn bounded(len: usize, max: usize, what: &str) -> Result<(), String> {
    if len > max {
        return Err(format!("{what} over {max} bytes"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn response(raw: &[u8]) -> Result<(u16, Vec<u8>), String> {
        let (client, mut server) = tokio::io::duplex(64 * 1024);
        server.write_all(raw).await.expect("write");
        drop(server);
        let (status, mut reader) = Reader::open(Box::new(client)).await?;
        Ok((status, reader.read_body().await?))
    }

    #[tokio::test]
    async fn reads_a_body_by_length_by_chunks_and_to_eof() {
        let by_length = b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhellotrailing-junk";
        assert_eq!(response(by_length).await, Ok((200, b"hello".to_vec())));

        let chunked = b"HTTP/1.1 429 Too Many\r\nTransfer-Encoding: chunked\r\n\r\n4\r\nwait\r\n3;ext=1\r\n...\r\n0\r\n\r\n";
        assert_eq!(response(chunked).await, Ok((429, b"wait...".to_vec())));

        let to_eof = b"HTTP/1.1 502 Bad Gateway\r\n\r\nupstream died";
        assert_eq!(response(to_eof).await, Ok((502, b"upstream died".to_vec())));

        let short = b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nshort";
        assert!(
            response(short).await.is_err(),
            "a truncated body is an error"
        );
        let cut = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n9\r\nshort";
        assert!(
            response(cut).await.is_err(),
            "a truncated chunk is an error"
        );
    }

    /// Every way a chunked body can end without its last chunk is an error, as
    /// is a chunk whose size its bytes do not match.
    #[tokio::test]
    async fn a_chunked_body_cut_anywhere_is_an_error() {
        let head = "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n";
        for (body, why) in [
            ("4\r\nwait\r\n", "between chunks"),
            ("4\r\nwait\r\n3", "inside a size line"),
            ("", "before the first chunk"),
            ("4\r\nwaiting\r\n0\r\n\r\n", "a wrong size"),
        ] {
            let got = response(format!("{head}{body}").as_bytes()).await;
            assert!(got.is_err(), "{why}: {got:?}");
        }
    }

    /// The pieces [`Reader::next_chunk`] yields, joined.
    async fn streamed(raw: &[u8]) -> Result<Vec<u8>, String> {
        let (client, mut server) = tokio::io::duplex(64 * 1024);
        server.write_all(raw).await.expect("write");
        drop(server);
        let (_, mut reader) = Reader::open(Box::new(client)).await?;
        let mut body = Vec::new();
        while let Some(piece) = reader.next_chunk().await? {
            body.extend(piece);
        }
        Ok(body)
    }

    #[tokio::test]
    async fn a_body_that_is_not_chunked_streams_too() {
        let to_eof = b"HTTP/1.0 200 OK\r\n\r\nevent: end\n\n";
        assert_eq!(streamed(to_eof).await, Ok(b"event: end\n\n".to_vec()));
        let by_length = b"HTTP/1.1 200 OK\r\ncontent-length: 5\r\n\r\nhellojunk";
        assert_eq!(streamed(by_length).await, Ok(b"hello".to_vec()));
        let cut = b"HTTP/1.1 200 OK\r\ncontent-length: 9\r\n\r\nhello";
        assert!(streamed(cut).await.is_err());
    }

    #[tokio::test]
    async fn an_interim_response_is_not_the_answer() {
        let raw = b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 103 Early Hints\r\n\
                    content-length: 99\r\n\r\nHTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok";
        assert_eq!(response(raw).await, Ok((200, b"ok".to_vec())));
    }

    /// The refusal reaches the caller, not the broken send behind it.
    #[tokio::test]
    async fn a_refusal_sent_before_the_whole_request_is_read_is_the_answer() {
        let (client, mut server) = tokio::io::duplex(1024);
        let serve = async move {
            let mut buf = [0u8; 16];
            server.read_exact(&mut buf).await.expect("read");
            let refusal = b"HTTP/1.1 413 Too Large\r\ncontent-length: 2\r\n\r\nno";
            server.write_all(refusal).await.expect("refuse");
        };
        let (got, ()) = tokio::join!(send(Box::new(client), &[b'x'; 4096]), serve);
        let (status, mut reader) = got.expect("the refusal");
        assert_eq!(
            (status, reader.read_body().await),
            (413, Ok(b"no".to_vec()))
        );

        // With no answer behind it, the send's own error is reported.
        let (client, server) = tokio::io::duplex(1024);
        drop(server);
        let error = send(Box::new(client), b"x").await.err().expect("fails");
        assert!(error.starts_with("send: "), "{error}");
    }

    #[tokio::test]
    async fn a_header_holding_a_line_break_is_refused() {
        // Nothing listens there, and the refusal comes before the connection.
        let origin = Origin::parse("http://127.0.0.1:1").expect("parses");
        let headers = [("x-api-key", "sk-secret\n")];
        let refused = origin.exchange("GET", "/", &headers, b"").await.err();
        let refused = refused.expect("refused");
        assert_eq!(
            refused,
            "the \"x-api-key\" header holds a control character"
        );
    }

    /// A certificate no `webpki` root signed ends the exchange before the
    /// request is sent.
    #[tokio::test]
    async fn an_untrusted_certificate_is_refused() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await;
        let listener = listener.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let serve = async {
            let (tcp, _) = listener.accept().await.expect("accept");
            acceptor("127.0.0.1").0.accept(tcp).await.is_err()
        };
        let origin = Origin::parse(&format!("https://127.0.0.1:{port}")).expect("parses");
        let (got, refused) = tokio::join!(origin.exchange("GET", "/", &[], b""), serve);
        let error = got.err().expect("refused");
        assert!(error.starts_with("tls: ") && refused, "{error}");
    }

    /// A size no chunk can have is refused, not added to or allocated.
    #[tokio::test]
    async fn an_absurd_size_is_an_error() {
        for size in ["ffffffffffffffff", "fffffffffffffffe", "7fffffffffffffff"] {
            let raw = format!(
                "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n{size}\r\nx\r\n0\r\n\r\n"
            );
            let got = response(raw.as_bytes()).await;
            assert_eq!(got, Err(format!("chunk over {MAX_BODY} bytes")));
        }
        for length in ["18446744073709551615", "many", "-1"] {
            let raw = format!("HTTP/1.1 200 OK\r\ncontent-length: {length}\r\n\r\nx");
            let got = response(raw.as_bytes()).await;
            assert!(got.is_err(), "{length}: {got:?}");
        }
    }

    /// A server that sends `head` and then `filler` for as long as it is read.
    /// The client must give up by itself.
    async fn endless(head: &str, filler: Vec<u8>) -> String {
        let (client, mut server) = tokio::io::duplex(1024 * 1024);
        let head = head.to_string();
        let serve = async move {
            server.write_all(head.as_bytes()).await.expect("head");
            // Four times the bound, so that a client without one ends too, at EOF.
            for _ in 0..4 * MAX_BODY / filler.len() {
                if server.write_all(&filler).await.is_err() {
                    return;
                }
            }
        };
        let read = async move {
            let (_, mut reader) = Reader::open(Box::new(client)).await?;
            reader.read_body().await
        };
        let (got, ()) = tokio::join!(read, serve);
        got.expect_err("a response without an end is refused")
    }

    #[tokio::test]
    async fn a_head_a_line_and_a_body_are_bounded() {
        let chunked = "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n";
        let run = |byte: &[u8]| byte.repeat(64 * 1024);
        let chunk = [b"10000\r\n", run(b"x").as_slice(), b"\r\n"].concat();
        for (head, filler, what) in [
            ("HTTP/1.1 200 OK\r\nx: ", run(b"x"), "response head"),
            (chunked, run(b"0"), "chunk size"),
            (chunked, chunk, "body"),
            ("HTTP/1.1 200 OK\r\n\r\n", run(b"x"), "body"),
        ] {
            let error = endless(head, filler).await;
            assert!(error.starts_with(&format!("{what} over ")), "{error}");
        }
    }

    /// A TLS server for `name` under a new self-signed certificate.
    fn acceptor(
        name: &str,
    ) -> (
        tokio_rustls::TlsAcceptor,
        rustls::pki_types::CertificateDer<'static>,
    ) {
        let cert = rcgen::generate_simple_self_signed([name.to_string()]).expect("cert");
        let key = rustls::pki_types::PrivatePkcs8KeyDer::from(cert.key_pair.serialize_der());
        let der = cert.cert.der().clone();
        let config = rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![der.clone()], key.into())
            .expect("server config");
        (tokio_rustls::TlsAcceptor::from(Arc::new(config)), der)
    }

    /// A TLS connection over an in-memory pipe that holds `buffer` bytes.
    async fn tls(
        buffer: usize,
    ) -> (
        tokio_rustls::client::TlsStream<tokio::io::DuplexStream>,
        tokio_rustls::server::TlsStream<tokio::io::DuplexStream>,
    ) {
        let (server, der) = acceptor("api.test");
        let mut roots = rustls::RootCertStore::empty();
        roots.add(der).expect("root");
        let client = rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let (near, far) = tokio::io::duplex(buffer);
        let name = ServerName::try_from("api.test").expect("name");
        let (client, server) = tokio::join!(
            TlsConnector::from(Arc::new(client)).connect(name, near),
            server.accept(far),
        );
        (client.expect("connect"), server.expect("accept"))
    }

    /// The server reads slowly over a pipe far smaller than the request, so the
    /// last write leaves ciphertext in the TLS session. All of it must reach
    /// the server, which answers only then.
    #[tokio::test(start_paused = true)]
    async fn a_large_request_over_tls_reaches_a_slow_reader() {
        let (client, mut server) = tls(4 * 1024).await;
        let origin = Origin::parse("http://api.test").expect("parses");
        let request = origin.request("POST", "/", &[], &vec![b'x'; 300_000]);
        let expected = request.len();
        let serve = async move {
            let (mut received, mut buf) = (0, [0u8; 4096]);
            while received < expected {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                received += server.read(&mut buf).await.expect("read");
            }
            let reply = b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok";
            server.write_all(reply).await.expect("reply");
            server.flush().await.expect("flush");
            // Held open: the response alone ends the exchange.
            server
        };
        let exchange = async {
            let (status, mut reader) = send(Box::new(client), &request).await?;
            Ok::<_, String>((status, reader.read_body().await?))
        };
        let both = async { tokio::join!(exchange, serve).0 };
        let got = tokio::time::timeout(std::time::Duration::from_secs(60), both).await;
        assert_eq!(got.expect("no stall"), Ok((200, b"ok".to_vec())));
    }

    /// Over TLS, only a `close_notify` ends a body that has no length.
    #[tokio::test]
    async fn a_tls_body_to_eof_needs_the_servers_goodbye() {
        for (goodbye, whole) in [(true, true), (false, false)] {
            let (client, mut server) = tls(64 * 1024).await;
            let reply = b"HTTP/1.1 200 OK\r\n\r\npart";
            server.write_all(reply).await.expect("reply");
            server.flush().await.expect("flush");
            if goodbye {
                server.shutdown().await.expect("close_notify");
            }
            drop(server);
            let (_, mut reader) = Reader::open(Box::new(client)).await.expect("head");
            assert_eq!(reader.read_body().await.is_ok(), whole);
        }
    }

    #[test]
    fn parses_an_origin_and_frames_a_request() {
        assert!(Origin::parse("https://api.example.com").is_ok());
        assert!(Origin::parse("https://api.example.com:8443").is_ok());
        assert!(Origin::parse("ftp://x").is_err());
        assert!(Origin::parse("https://host/path").is_err());
        assert!(Origin::parse("http://host:port").is_err());

        for (base, host, port) in [
            ("http://[::1]:8080", "::1", 8080),
            ("http://[::1]", "::1", 80),
            ("https://[2001:db8::1]", "2001:db8::1", 443),
        ] {
            let origin = Origin::parse(base).expect(base);
            assert_eq!((origin.host.as_str(), origin.port), (host, port));
        }
        assert!(Origin::parse("http://:8080").is_err());

        let origin = Origin::parse("http://gw:8080/").expect("parses");
        assert_eq!((origin.host.as_str(), origin.port), ("gw", 8080));
        assert_eq!(
            origin.request("POST", "/v1/x?a=1", &[("accept", "json")], b"{}"),
            b"POST /v1/x?a=1 HTTP/1.1\r\nhost: gw\r\nconnection: close\r\n\
              content-length: 2\r\naccept: json\r\n\r\n{}"
        );
    }
}
