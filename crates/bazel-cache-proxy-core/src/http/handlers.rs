use axum::{
    body::Body,
    extract::State,
    http::{header, HeaderMap, StatusCode},
    response::IntoResponse,
};
use futures::TryStreamExt;
use std::sync::Arc;
use tokio::io::BufReader;
use tokio_util::io::ReaderStream;

use super::{
    extractors::{CacheKey, ContentLength},
    server::AppState,
};
use crate::{digest::EMPTY_SHA256, error::CacheError};

pub async fn head_cache(State(state): State<AppState>, key: CacheKey) -> impl IntoResponse {
    // Empty blob short-circuit
    if key.hash == EMPTY_SHA256 {
        return (StatusCode::OK, [(header::CONTENT_LENGTH, "0")]).into_response();
    }

    let result = state.backend.contains(key.kind, &key.hash, -1).await;
    record_lookup("head", key.kind, matches!(result, Ok(Some(_))));
    match result {
        Ok(Some(size)) => {
            (StatusCode::OK, [(header::CONTENT_LENGTH, size.to_string())]).into_response()
        }
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(CacheError::BackendUnavailable(msg)) => {
            (StatusCode::SERVICE_UNAVAILABLE, msg).into_response()
        }
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

pub async fn get_cache(
    State(state): State<AppState>,
    headers: HeaderMap,
    key: CacheKey,
) -> impl IntoResponse {
    // Empty blob short-circuit
    if key.hash == EMPTY_SHA256 {
        return (StatusCode::OK, Body::empty()).into_response();
    }

    let result = state.backend.get(key.kind, &key.hash, -1).await;
    record_lookup("get", key.kind, matches!(result, Ok(Some(_))));
    match result {
        Ok(Some(reader)) => {
            if accepts_zstd(&headers) {
                use async_compression::tokio::bufread::ZstdEncoder;
                let encoder = ZstdEncoder::new(BufReader::new(reader));
                let stream = ReaderStream::new(encoder);
                (
                    StatusCode::OK,
                    [(header::CONTENT_ENCODING, "zstd")],
                    Body::from_stream(stream),
                )
                    .into_response()
            } else {
                let stream = ReaderStream::new(reader);
                (StatusCode::OK, Body::from_stream(stream)).into_response()
            }
        }
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(CacheError::BackendUnavailable(msg)) => {
            (StatusCode::SERVICE_UNAVAILABLE, msg).into_response()
        }
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

pub async fn put_cache(
    State(state): State<AppState>,
    key: CacheKey,
    content_length: ContentLength,
    request: axum::extract::Request,
) -> impl IntoResponse {
    let size = content_length.0;
    let body = request.into_body();
    let stream = body.into_data_stream();

    use tokio_util::io::StreamReader;
    let reader = StreamReader::new(stream.map_err(|e| std::io::Error::other(e.to_string())));
    let unread = Arc::new(std::sync::Mutex::new(reader));

    match state
        .backend
        .put(
            key.kind,
            &key.hash,
            size,
            Box::new(SharedReader(unread.clone())),
        )
        .await
    {
        Ok(()) => {
            metrics::counter!("bazel_cache_put_total", "kind" => key.kind.to_string()).increment(1);
            metrics::counter!("bazel_cache_put_bytes_total", "kind" => key.kind.to_string())
                .increment(size.max(0) as u64);
            StatusCode::OK.into_response()
        }
        Err(CacheError::HashMismatch { expected, actual }) => (
            StatusCode::BAD_REQUEST,
            format!("hash mismatch: expected {expected}, got {actual}"),
        )
            .into_response(),
        Err(CacheError::SizeMismatch { expected, actual }) => (
            StatusCode::BAD_REQUEST,
            format!("size mismatch: expected {expected}, got {actual}"),
        )
            .into_response(),
        // Bazel does not retry a 413 (permanent failure) but still counts it toward its circuit
        // breaker. Not 200: an action result could then reference a blob that was dropped.
        Err(e @ CacheError::TooLarge { .. }) => {
            drain_body(&unread).await;
            (StatusCode::PAYLOAD_TOO_LARGE, e.to_string()).into_response()
        }
        Err(CacheError::BackendUnavailable(msg)) => {
            (StatusCode::SERVICE_UNAVAILABLE, msg).into_response()
        }
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

/// The request body, shared so the handler can still reach what a rejected put left unread.
struct SharedReader<R>(Arc<std::sync::Mutex<R>>);

impl<R: tokio::io::AsyncRead + Unpin> tokio::io::AsyncRead for SharedReader<R> {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let mut r = self.0.lock().unwrap_or_else(|e| e.into_inner());
        std::pin::Pin::new(&mut *r).poll_read(cx, buf)
    }
}

/// Most of a rejected upload's body that is read and discarded, and for how long.
const DRAIN_LIMIT_BYTES: u64 = 1 << 30;
const DRAIN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Reads off what the backend left unread so the client finishes sending and sees the 413,
/// instead of a connection reset (which Bazel treats as transient and retries).
async fn drain_body<R: tokio::io::AsyncRead + Unpin>(body: &Arc<std::sync::Mutex<R>>) {
    let mut limited = tokio::io::AsyncReadExt::take(SharedReader(body.clone()), DRAIN_LIMIT_BYTES);
    let mut sink = tokio::io::sink();
    let drain = tokio::io::copy(&mut limited, &mut sink);
    let _ = tokio::time::timeout(DRAIN_TIMEOUT, drain).await;
}

fn record_lookup(op: &'static str, kind: crate::entry_kind::EntryKind, hit: bool) {
    metrics::counter!(
        "bazel_cache_lookups_total",
        "op" => op,
        "kind" => kind.to_string(),
        "result" => if hit { "hit" } else { "miss" }
    )
    .increment(1);
}

/// `GET /admin/stats`: the same JSON the proxy logs at shutdown (see `docs/reference/stats.md`).
pub async fn stats() -> impl IntoResponse {
    axum::Json(crate::stats::global().snapshot())
}

/// `POST /admin/flush`: publish pending writes now and report what was uploaded.
pub async fn flush(State(state): State<AppState>) -> impl IntoResponse {
    match state.backend.flush().await {
        Ok(report) => {
            if report.partial {
                tracing::warn!(?report.warnings, "flush published only part of the cache");
            }
            axum::Json(report).into_response()
        }
        Err(e) => {
            // The body is hidden by `curl -f`, so the log is where the real cause shows up.
            tracing::error!("flush failed: {e}");
            let status = match e {
                CacheError::BackendUnavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
                _ => StatusCode::INTERNAL_SERVER_ERROR,
            };
            (status, e.to_string()).into_response()
        }
    }
}

fn accepts_zstd(headers: &HeaderMap) -> bool {
    headers
        .get(header::ACCEPT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .map(|v| v.split(',').any(|enc| enc.trim() == "zstd"))
        .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::super::server::build_router;
    use super::*;
    use crate::{backend::StorageBackend, entry_kind::EntryKind, error::CacheError};
    use async_trait::async_trait;
    use axum::http::header;
    use axum::{
        body::Body,
        http::{Method, Request, StatusCode},
    };
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};
    use tower::ServiceExt;

    type Store = Arc<Mutex<HashMap<(EntryKind, String), Vec<u8>>>>;

    /// Simple in-memory backend for testing.
    #[derive(Clone, Default)]
    struct InMemoryBackend {
        store: Store,
    }

    #[async_trait]
    impl StorageBackend for InMemoryBackend {
        async fn contains(
            &self,
            kind: EntryKind,
            hash: &str,
            _size: i64,
        ) -> Result<Option<i64>, CacheError> {
            let store = self.store.lock().unwrap();
            Ok(store.get(&(kind, hash.to_string())).map(|v| v.len() as i64))
        }

        async fn get(
            &self,
            kind: EntryKind,
            hash: &str,
            _size: i64,
        ) -> Result<Option<Box<dyn tokio::io::AsyncRead + Send + Unpin>>, CacheError> {
            let store = self.store.lock().unwrap();
            match store.get(&(kind, hash.to_string())) {
                Some(data) => {
                    let cursor = std::io::Cursor::new(data.clone());
                    Ok(Some(Box::new(cursor)))
                }
                None => Ok(None),
            }
        }

        async fn put(
            &self,
            kind: EntryKind,
            hash: &str,
            _logical_size: i64,
            mut data: Box<dyn tokio::io::AsyncRead + Send + Unpin>,
        ) -> Result<(), CacheError> {
            use tokio::io::AsyncReadExt;
            let mut buf = Vec::new();
            data.read_to_end(&mut buf)
                .await
                .map_err(|e| CacheError::Io(e.to_string()))?;
            let mut store = self.store.lock().unwrap();
            store.insert((kind, hash.to_string()), buf);
            Ok(())
        }

        async fn delete(&self, kind: EntryKind, hash: &str) -> Result<(), CacheError> {
            let mut store = self.store.lock().unwrap();
            store.remove(&(kind, hash.to_string()));
            Ok(())
        }
    }

    fn test_hash() -> &'static str {
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    }

    fn make_app() -> axum::Router {
        let backend = Arc::new(InMemoryBackend::default());
        build_router(backend, None)
    }

    #[tokio::test]
    async fn get_miss_returns_404() {
        let app = make_app();
        let req = Request::builder()
            .method(Method::GET)
            .uri(format!("/cache/cas/{}", test_hash()))
            .body(Body::empty())
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn put_without_content_length_returns_411() {
        let app = make_app();
        let req = Request::builder()
            .method(Method::PUT)
            .uri(format!("/cache/cas/{}", test_hash()))
            .body(Body::empty())
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::LENGTH_REQUIRED);
    }

    #[tokio::test]
    async fn get_empty_blob_returns_200_without_backend_call() {
        let app = make_app();
        let req = Request::builder()
            .method(Method::GET)
            .uri(format!("/cache/cas/{}", EMPTY_SHA256))
            .body(Body::empty())
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn head_empty_blob_returns_200_without_backend_call() {
        let app = make_app();
        let req = Request::builder()
            .method(Method::HEAD)
            .uri(format!("/cache/cas/{}", EMPTY_SHA256))
            .body(Body::empty())
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers()
                .get(header::CONTENT_LENGTH)
                .unwrap()
                .to_str()
                .unwrap(),
            "0"
        );
    }

    #[tokio::test]
    async fn cache_key_extraction_works_for_cas_and_ac() {
        let app = make_app();

        // CAS
        let req = Request::builder()
            .method(Method::GET)
            .uri(format!("/cache/cas/{}", test_hash()))
            .body(Body::empty())
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        // 404 means key was parsed OK, backend just doesn't have it
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);

        // AC
        let req = Request::builder()
            .method(Method::GET)
            .uri(format!("/cache/ac/{}", test_hash()))
            .body(Body::empty())
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn put_then_get_round_trips() {
        let app = make_app();
        let hash = test_hash();
        let payload = b"hello bazel cache";

        // PUT
        let put_req = Request::builder()
            .method(Method::PUT)
            .uri(format!("/cache/cas/{hash}"))
            .header(header::CONTENT_LENGTH, payload.len().to_string())
            .body(Body::from(payload.as_slice()))
            .unwrap();
        let put_resp = app.clone().oneshot(put_req).await.unwrap();
        assert_eq!(put_resp.status(), StatusCode::OK);

        // GET
        let get_req = Request::builder()
            .method(Method::GET)
            .uri(format!("/cache/cas/{hash}"))
            .body(Body::empty())
            .unwrap();
        let get_resp = app.oneshot(get_req).await.unwrap();
        assert_eq!(get_resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(get_resp.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(&body[..], payload);
    }

    #[tokio::test]
    async fn invalid_hash_returns_400() {
        let app = make_app();
        let req = Request::builder()
            .method(Method::GET)
            .uri("/cache/cas/not-a-valid-hash")
            .body(Body::empty())
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn invalid_kind_returns_404() {
        // Routes only exist for /cache/cas/{hash} and /cache/ac/{hash}.
        // An unknown kind like "blob" matches no route and returns 404 at the router level.
        let app = make_app();
        let req = Request::builder()
            .method(Method::GET)
            .uri(format!("/cache/blob/{}", test_hash()))
            .body(Body::empty())
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn admin_stats_returns_the_documented_json() {
        let req = Request::builder()
            .uri("/admin/stats")
            .body(Body::empty())
            .unwrap();
        let resp = make_app().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), 1 << 20)
            .await
            .unwrap();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["schema"], crate::stats::SCHEMA_VERSION);
        assert!(v["ac_get"].is_object());
    }

    /// Only `flush` is meaningful here; the entry methods are never reached.
    struct FlushStub(Result<crate::backend::FlushReport, CacheError>);

    #[async_trait]
    impl StorageBackend for FlushStub {
        async fn contains(&self, _: EntryKind, _: &str, _: i64) -> Result<Option<i64>, CacheError> {
            Ok(None)
        }
        async fn get(
            &self,
            _: EntryKind,
            _: &str,
            _: i64,
        ) -> Result<Option<Box<dyn tokio::io::AsyncRead + Send + Unpin>>, CacheError> {
            Ok(None)
        }
        async fn put(
            &self,
            _: EntryKind,
            _: &str,
            _: i64,
            _: Box<dyn tokio::io::AsyncRead + Send + Unpin>,
        ) -> Result<(), CacheError> {
            Ok(())
        }
        async fn delete(&self, _: EntryKind, _: &str) -> Result<(), CacheError> {
            Ok(())
        }
        async fn flush(&self) -> Result<crate::backend::FlushReport, CacheError> {
            self.0.clone()
        }
    }

    async fn post_flush(stub: FlushStub) -> (StatusCode, Vec<u8>) {
        let app = build_router(Arc::new(stub), None);
        let req = Request::builder()
            .method(Method::POST)
            .uri("/admin/flush")
            .body(Body::empty())
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        let status = resp.status();
        let body = axum::body::to_bytes(resp.into_body(), 1 << 20)
            .await
            .unwrap();
        (status, body.to_vec())
    }

    #[tokio::test]
    async fn a_partial_flush_is_200_with_its_warnings_in_the_body() {
        let report = crate::backend::FlushReport {
            partial: true,
            packs_uploaded: 3,
            packs_failed: 1,
            blobs_pending: 9,
            warnings: vec!["pack k not published: quota".into()],
            ..Default::default()
        };
        let (status, body) = post_flush(FlushStub(Ok(report))).await;
        assert_eq!(status, StatusCode::OK);
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["partial"], true);
        assert_eq!(v["blobs_pending"], 9);
        assert_eq!(v["warnings"][0], "pack k not published: quota");
    }

    #[tokio::test]
    async fn a_flush_that_published_nothing_says_why() {
        let (status, body) = post_flush(FlushStub(Err(CacheError::BackendUnavailable(
            "no pack could be published: quota".into(),
        ))))
        .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(String::from_utf8_lossy(&body).contains("quota"));
        let (status, _) = post_flush(FlushStub(Err(CacheError::Io("disk".into())))).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    }

    /// Rejects every put as too large.
    struct TooLargeStub;

    #[async_trait]
    impl StorageBackend for TooLargeStub {
        async fn contains(&self, _: EntryKind, _: &str, _: i64) -> Result<Option<i64>, CacheError> {
            Ok(None)
        }
        async fn get(
            &self,
            _: EntryKind,
            _: &str,
            _: i64,
        ) -> Result<Option<Box<dyn tokio::io::AsyncRead + Send + Unpin>>, CacheError> {
            Ok(None)
        }
        async fn put(
            &self,
            _: EntryKind,
            _: &str,
            _: i64,
            _: Box<dyn tokio::io::AsyncRead + Send + Unpin>,
        ) -> Result<(), CacheError> {
            Err(CacheError::TooLarge { size: 9, max: 5 })
        }
        async fn delete(&self, _: EntryKind, _: &str) -> Result<(), CacheError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn a_blob_too_large_for_the_store_is_413_not_a_retriable_error() {
        let app = build_router(Arc::new(TooLargeStub), None);
        let req = Request::builder()
            .method(Method::PUT)
            .uri(format!("/cache/cas/{}", "a".repeat(64)))
            .header(header::CONTENT_LENGTH, "9")
            .body(Body::from("123456789"))
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);
    }

    #[tokio::test]
    async fn a_rejected_upload_is_drained_so_the_client_sees_413_not_a_reset() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let app = build_router(Arc::new(TooLargeStub), None);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await });

        let body_len = 64usize << 20;
        let mut sock = tokio::net::TcpStream::connect(addr).await.unwrap();
        let head = format!(
            "PUT /cache/cas/{} HTTP/1.1\r\nHost: x\r\nContent-Length: {body_len}\r\n\r\n",
            "a".repeat(64)
        );
        sock.write_all(head.as_bytes()).await.unwrap();
        let (mut rd, mut wr) = sock.into_split();
        let writer = tokio::spawn(async move {
            let chunk = vec![0u8; 1 << 20];
            for _ in 0..(body_len >> 20) {
                wr.write_all(&chunk).await?;
            }
            // Returned, not dropped: hyper cancels a request whose client half-closes.
            std::io::Result::Ok(wr)
        });
        // Keep-alive: read the status line, not to EOF.
        let mut resp = vec![0u8; 12];
        let got = rd.read_exact(&mut resp).await;
        got.expect("connection reset while reading the response");
        assert!(
            resp.starts_with(b"HTTP/1.1 413"),
            "{:?}",
            String::from_utf8_lossy(&resp[..40.min(resp.len())])
        );
        writer
            .await
            .unwrap()
            .expect("client write failed: connection closed mid-upload");
    }
}
