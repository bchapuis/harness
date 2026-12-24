//! The node's model socket: `HttpPost` over `http-client`, one connection per
//! request. Retries and the error taxonomy live above the seam, so every
//! failure here is an `HttpError`.

use std::time::Duration;

use actor::BoxFuture;
use agent_anthropic::HttpError;
use agent_anthropic::HttpPost;
use agent_anthropic::HttpResponse;
use http_client::Origin;

/// Bound on one request, connect to last byte. Generous: a large completion
/// can take minutes.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(300);

/// One origin to POST to: `https://`, or plain `http://` for a local fake.
pub struct OriginPost(pub Origin);

impl HttpPost for OriginPost {
    fn post(
        &self,
        path: &str,
        headers: &[(String, String)],
        body: Vec<u8>,
    ) -> BoxFuture<'static, Result<HttpResponse, HttpError>> {
        let origin = self.0.clone();
        let path = path.to_string();
        let headers = headers.to_vec();
        Box::pin(async move {
            let headers: Vec<(&str, &str)> = headers
                .iter()
                .map(|(name, value)| (name.as_str(), value.as_str()))
                .collect();
            let exchange = async {
                let (status, mut reader) = origin.exchange("POST", &path, &headers, &body).await?;
                let body = reader.read_body().await?;
                Ok(HttpResponse {
                    status,
                    headers: reader.headers().to_vec(),
                    body,
                })
            };
            tokio::time::timeout(REQUEST_TIMEOUT, exchange)
                .await
                .unwrap_or_else(|_| Err("request timed out".to_string()))
                .map_err(HttpError)
        })
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;

    use super::*;

    #[tokio::test]
    async fn posts_to_a_local_fake_and_reads_the_reply() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let url = format!("http://{}", listener.local_addr().expect("addr"));
        let served = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("accept");
            let mut request = vec![0u8; 4096];
            let n = socket.read(&mut request).await.expect("read");
            socket
                .write_all(b"HTTP/1.1 429 Slow\r\nRetry-After: 7\r\ncontent-length: 2\r\n\r\nok")
                .await
                .expect("write");
            String::from_utf8_lossy(&request[..n]).into_owned()
        });
        let response = OriginPost(Origin::parse(&url).expect("origin"))
            .post(
                "/v1/messages",
                &[("x-api-key".to_string(), "sk-test".to_string())],
                b"{\"hi\":1}".to_vec(),
            )
            .await
            .expect("post");
        assert_eq!(
            (response.status, response.body.as_slice()),
            (429, &b"ok"[..])
        );
        let retry_after = ("Retry-After".to_string(), "7".to_string());
        assert!(response.headers.contains(&retry_after));
        assert_eq!(
            served.await.expect("server"),
            "POST /v1/messages HTTP/1.1\r\nhost: 127.0.0.1\r\nconnection: close\r\n\
             content-length: 8\r\nx-api-key: sk-test\r\n\r\n{\"hi\":1}"
        );
    }
}
