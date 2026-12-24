//! The image stores a node can fetch from (machine §3.6): a directory, or a
//! web server. In both an image's name is its id.
//!
//! A node only reads. An operator puts an image there with any tool, under the
//! name the `image-id` subcommand prints. The server needs no trust and no
//! credentials: whatever it answers is checked against the id.

use std::path::PathBuf;
use std::sync::Arc;

use actor::BoxFuture;
use futures::StreamExt;
use futures::stream;
use http_client::Origin;
use machine::ImageBytes;
use machine::ImageId;
use machine::ImageStore;
use machine::ProviderError;
use tokio::fs::File;
use tokio::io::AsyncReadExt;

/// The store at `source`: the URL that an image's id completes, or a directory.
pub fn open(source: &str) -> Result<Arc<dyn ImageStore>, String> {
    let Some((scheme, rest)) = source.split_once("://") else {
        return Ok(Arc::new(Directory(source.into())));
    };
    let (host, path) = rest.split_once('/').unwrap_or((rest, ""));
    let origin = Origin::parse(&format!("{scheme}://{host}"))
        .map_err(|e| format!("--image-store {source}: {e}"))?;
    // The path goes into a request as it is, and the id goes at its end.
    if !path
        .chars()
        .all(|c| c.is_ascii_graphic() && !"?#".contains(c))
    {
        return Err(format!(
            "--image-store {source}: expected a URL with no query, its path percent-encoded"
        ));
    }
    let path = match path.trim_end_matches('/') {
        "" => "/".to_string(),
        path => format!("/{path}/"),
    };
    Ok(Arc::new(Server { origin, path }))
}

struct Directory(PathBuf);

/// The most of a file one piece holds.
const PIECE_BYTES: usize = 1024 * 1024;

impl ImageStore for Directory {
    fn open<'a>(&'a self, image: &'a ImageId) -> BoxFuture<'a, Result<ImageBytes, ProviderError>> {
        let path = self.0.join(image.to_string());
        Box::pin(async move {
            let failed = |e| ProviderError(format!("image store: {}: {e}", path.display()));
            let file = File::open(&path).await.map_err(failed)?;
            let pieces = stream::try_unfold(file, |mut file| async {
                let mut piece = Vec::with_capacity(PIECE_BYTES);
                let read = file.read_buf(&mut piece).await?;
                Ok((read > 0).then_some((piece, file)))
            });
            Ok(pieces.boxed())
        })
    }
}

struct Server {
    origin: Origin,
    /// Ahead of an image's id: it starts and ends with a slash.
    path: String,
}

impl ImageStore for Server {
    fn open<'a>(&'a self, image: &'a ImageId) -> BoxFuture<'a, Result<ImageBytes, ProviderError>> {
        Box::pin(async move {
            let path = format!("{}{image}", self.path);
            let exchange = self.origin.exchange("GET", &path, &[], b"");
            let (status, body) = exchange.await.map_err(failed)?;
            if status != 200 {
                return Err(failed(format!("{path} was answered with status {status}")));
            }
            let pieces = stream::try_unfold(body, |mut body| async {
                let piece = body.next_chunk().await.map_err(failed)?;
                Ok(piece.map(|piece| (piece, body)))
            });
            Ok(pieces.boxed())
        })
    }
}

fn failed(e: String) -> ProviderError {
    ProviderError(format!("image store: {e}"))
}

#[cfg(test)]
mod tests {
    use futures::TryStreamExt;
    use tokio::io::AsyncWriteExt;

    use super::*;

    #[test]
    fn a_source_that_is_neither_a_directory_nor_a_plain_url_is_refused() {
        for source in [
            "./images",
            "/srv/images",
            "https://images.example.com/machine",
        ] {
            assert!(open(source).is_ok(), "{source}");
        }
        for source in [
            "s3://images",
            "https://",
            "http://images:port",
            "https://images.example.com/a b",
            "https://images.example.com/machine?token=1",
        ] {
            let refused = open(source).err().expect("refused");
            assert!(refused.contains(source), "{refused}");
        }
    }

    async fn whole(store: &dyn ImageStore, image: &ImageId) -> Result<Vec<u8>, ProviderError> {
        let mut bytes = store.open(image).await?;
        let mut whole = Vec::new();
        while let Some(piece) = bytes.try_next().await? {
            whole.extend(piece);
        }
        Ok(whole)
    }

    #[tokio::test]
    async fn a_directory_yields_an_image_whole_and_refuses_one_it_lacks() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = open(dir.path().to_str().expect("UTF-8")).expect("a store");
        for content in [vec![7; 2 * PIECE_BYTES + 3], Vec::new()] {
            let image = ImageId::of(&content[..]).expect("read");
            let missing = whole(&*store, &image).await.expect_err("not there");
            assert!(missing.0.contains(&image.to_string()), "{missing}");
            std::fs::write(dir.path().join(image.to_string()), &content).expect("write");
            assert_eq!(whole(&*store, &image).await, Ok(content));
        }
    }

    /// Answer one request with `response`, and yield the request's head.
    async fn serve(response: Vec<u8>) -> (String, tokio::task::JoinHandle<String>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await;
        let listener = listener.expect("bind");
        let server = format!("http://{}", listener.local_addr().expect("address"));
        let served = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept");
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") {
                head.push(stream.read_u8().await.expect("the request"));
            }
            stream.write_all(&response).await.expect("respond");
            String::from_utf8(head).expect("UTF-8")
        });
        (server, served)
    }

    fn response(status: &str, length: usize, body: &[u8]) -> Vec<u8> {
        let head = format!("HTTP/1.1 {status}\r\ncontent-length: {length}\r\n\r\n");
        [head.as_bytes(), body].concat()
    }

    #[tokio::test]
    async fn a_server_is_asked_for_the_id_under_the_stores_path() {
        let content = vec![9; 100_000];
        let image = ImageId::of(&content[..]).expect("read");
        for (path, asked) in [
            ("", "/"),
            ("/", "/"),
            ("/machine", "/machine/"),
            ("/machine/v1/", "/machine/v1/"),
        ] {
            let (server, served) = serve(response("200 OK", content.len(), &content)).await;
            let store = open(&format!("{server}{path}")).expect("a store");
            assert_eq!(whole(&*store, &image).await.as_ref(), Ok(&content));
            let head = served.await.expect("served");
            assert!(
                head.starts_with(&format!("GET {asked}{image} HTTP/1.1\r\n")),
                "{head}"
            );
        }
    }

    #[tokio::test]
    async fn a_server_that_refuses_or_stops_short_fails_and_says_why() {
        let image = ImageId::of(&b"image"[..]).expect("read");
        for (response, why) in [
            (response("404 Not Found", 4, b"gone"), "status 404"),
            (response("301 Moved Permanently", 0, b""), "status 301"),
            (response("200 OK", 5, b"ima"), "truncated"),
        ] {
            let (server, _served) = serve(response).await;
            let store = open(&server).expect("a store");
            let failed = whole(&*store, &image).await.expect_err("no image");
            assert!(failed.0.contains(why), "{failed}");
        }
    }
}
