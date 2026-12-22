//! Whole-entry save/restore against the GitHub Actions cache service.
//!
//! Entries above [`Tuning::single_shot_max`] are uploaded in blocks, as `actions/toolkit` does:
//! `uploadCacheArchiveSDK` hands the signed URL to the Azure SDK's `BlockBlobClient.uploadFile`
//! (32 MiB blocks and concurrency 4 by default, 128 MiB single-shot threshold; this crate uses
//! 32 MiB for both the block and the single-shot size). `Put Block` is sent for each block, then
//! one `Put Block List` commits them in order. Sources:
//! <https://github.com/actions/toolkit/blob/ae29a2751b6d0fe32eae88ebb45b35cad5d9769f/packages/cache/src/internal/uploadUtils.ts#L132>
//! and the defaults in `packages/cache/src/options.ts` (same commit); the Azure operations are
//! documented at <https://learn.microsoft.com/rest/api/storageservices/put-block> and
//! `.../put-block-list`. Block ids must be base64 and equal-length within a blob, a blob has at
//! most 50,000 blocks, and the larger block / single-shot limits need `x-ms-version >=
//! 2019-12-12`, so the version header is always sent. Whether the live cache service accepts
//! exactly this request shape is exercised by the `gha-cache-proof` workflow's large-blob job.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use base64::Engine;
use bazel_cache_proxy_core::error::CacheError;
use bytes::Bytes;
use futures::{stream, StreamExt, TryStreamExt};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

use crate::client::GhaClient;

/// Azure Blob service version sent on every blob request.
const AZURE_VERSION: &str = "2021-08-06";

pub struct RestoredEntry {
    pub matched_key: String,
    pub data: Vec<u8>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum SaveOutcome {
    Saved,
    /// The key already exists (entries are immutable); nothing was written.
    AlreadyExists,
}

/// Immutable key/value entries with exact-key-or-newest-prefix lookup, as the GitHub
/// Actions cache offers. Abstracted so the pack logic is testable without the service.
#[async_trait]
pub trait CacheTransport: Send + Sync + 'static {
    /// Looks up `key`, then each prefix in `restore_prefixes` (newest match wins).
    async fn restore(
        &self,
        key: &str,
        restore_prefixes: &[String],
    ) -> Result<Option<RestoredEntry>, CacheError>;

    async fn save(&self, key: &str, data: Vec<u8>) -> Result<SaveOutcome, CacheError>;

    /// Like [`save`](Self::save) for an entry that lives in a file, so a large entry never has
    /// to be held in memory. The default reads the whole file.
    async fn save_file(&self, key: &str, path: &Path) -> Result<SaveOutcome, CacheError> {
        let data = tokio::fs::read(path)
            .await
            .map_err(|e| CacheError::Io(e.to_string()))?;
        self.save(key, data).await
    }

    /// Like [`restore`](Self::restore) but streams the entry into `dest` and returns the
    /// matched key. The default goes through memory.
    async fn restore_to_file(
        &self,
        key: &str,
        restore_prefixes: &[String],
        dest: &Path,
    ) -> Result<Option<String>, CacheError> {
        let Some(e) = self.restore(key, restore_prefixes).await? else {
            return Ok(None);
        };
        tokio::fs::write(dest, &e.data)
            .await
            .map_err(|e| CacheError::Io(e.to_string()))?;
        Ok(Some(e.matched_key))
    }

    /// Whether an entry with exactly `key` is currently served. Backends that can answer
    /// without downloading the entry should override this.
    async fn exists(&self, key: &str) -> Result<bool, CacheError> {
        Ok(self.restore(key, &[]).await?.is_some())
    }
}

/// Upload and retry knobs. The defaults mirror `actions/toolkit`; tests shrink them.
#[derive(Debug, Clone)]
pub struct Tuning {
    /// Bytes per `Put Block`.
    pub block_size: usize,
    /// Entries up to this size are one `Put Blob`.
    pub single_shot_max: u64,
    /// Blocks in flight at once (peak upload memory is `block_size * concurrency`).
    pub concurrency: usize,
    /// Attempts per storage request, including the first.
    pub attempts: u32,
    /// Backoff before retry `n` is `retry_base * 2^(n-1)`.
    pub retry_base: Duration,
    /// Wall-clock budget for one entry's upload (all blocks, retries and the commit); a stuck
    /// or slow link fails the save instead of outliving the caller's own deadline.
    pub deadline: Duration,
}

impl Default for Tuning {
    fn default() -> Self {
        Self {
            block_size: 32 << 20,
            single_shot_max: 32 << 20,
            concurrency: 4,
            attempts: 4,
            retry_base: Duration::from_millis(500),
            deadline: Duration::from_secs(30 * 60),
        }
    }
}

/// Per-request timeout for moving `len` bytes: a fixed allowance plus time at a floor of
/// 256 KiB/s, so a slow link fails a single request rather than the whole entry.
fn transfer_timeout(len: u64) -> Duration {
    Duration::from_secs(30 + len / (256 << 10))
}

const TWIRP_TIMEOUT: Duration = Duration::from_secs(60);

pub struct GhaTransport {
    client: GhaClient,
    tuning: Tuning,
}

impl GhaTransport {
    pub fn new(client: GhaClient) -> Self {
        Self::with_tuning(client, Tuning::default())
    }

    pub fn with_tuning(client: GhaClient, tuning: Tuning) -> Self {
        Self { client, tuning }
    }
}

#[derive(Serialize)]
struct DownloadReq<'a> {
    key: &'a str,
    version: &'a str,
    #[serde(rename = "restoreKeys")]
    restore_keys: &'a [String],
}

#[derive(Deserialize)]
struct DownloadResp {
    #[serde(default)]
    ok: bool,
    // The service answers with proto field names; accept the camelCase JSON form too.
    #[serde(rename = "signed_download_url", alias = "signedDownloadUrl", default)]
    signed_download_url: String,
    #[serde(rename = "matched_key", alias = "matchedKey", default)]
    matched_key: String,
}

#[derive(Serialize)]
struct CreateReq<'a> {
    key: &'a str,
    version: &'a str,
}

#[derive(Deserialize)]
struct CreateResp {
    #[serde(default)]
    ok: bool,
    #[serde(rename = "signed_upload_url", alias = "signedUploadUrl", default)]
    signed_upload_url: String,
    #[serde(default)]
    message: String,
}

#[derive(Serialize)]
struct FinalizeReq<'a> {
    key: &'a str,
    version: &'a str,
    #[serde(rename = "sizeBytes")]
    size_bytes: String,
}

#[derive(Deserialize)]
struct FinalizeResp {
    #[serde(default)]
    ok: bool,
}

/// Signed storage URLs carry SAS signatures; never let them reach logs via reqwest's Display.
fn scrub(e: reqwest::Error) -> String {
    e.without_url().to_string()
}

fn retryable(status: reqwest::StatusCode) -> bool {
    status.is_server_error() || matches!(status.as_u16(), 408 | 429)
}

async fn twirp<Req: Serialize, Resp: for<'de> Deserialize<'de>>(
    client: &GhaClient,
    method: &str,
    body: &Req,
) -> Result<Resp, CacheError> {
    let mut last = CacheError::BackendUnavailable("no attempts made".into());
    for attempt in 0u32..4 {
        if attempt > 0 {
            tokio::time::sleep(Duration::from_millis(200 * (1u64 << (attempt - 1)))).await;
        }
        let sent = client
            .http
            .post(client.twirp_url(method))
            .header("Authorization", client.auth_header())
            .timeout(TWIRP_TIMEOUT)
            .json(body)
            .send()
            .await;
        match sent {
            Err(e) => last = CacheError::BackendUnavailable(scrub(e)),
            Ok(r) if retryable(r.status()) => {
                last = CacheError::BackendUnavailable(format!("{method}: HTTP {}", r.status()));
            }
            Ok(r) if !r.status().is_success() => {
                return Err(CacheError::Internal(format!(
                    "{method}: HTTP {}",
                    r.status()
                )));
            }
            Ok(r) => {
                return r.json().await.map_err(|e| {
                    CacheError::Internal(format!("{method}: bad response: {}", scrub(e)))
                });
            }
        }
    }
    Err(last)
}

/// What is being uploaded; blocks are read on demand so a file is never held whole.
enum Source {
    Mem(Bytes),
    File { path: PathBuf, len: u64 },
}

impl Source {
    fn len(&self) -> u64 {
        match self {
            Source::Mem(b) => b.len() as u64,
            Source::File { len, .. } => *len,
        }
    }

    async fn read(&self, offset: u64, len: u64) -> std::io::Result<Bytes> {
        match self {
            Source::Mem(b) => Ok(b.slice(offset as usize..(offset + len) as usize)),
            Source::File { path, .. } => {
                let mut f = tokio::fs::File::open(path).await?;
                f.seek(std::io::SeekFrom::Start(offset)).await?;
                let mut buf = vec![0u8; len as usize];
                f.read_exact(&mut buf).await?;
                Ok(buf.into())
            }
        }
    }
}

/// Fixed-width so every id in a blob has the same length, as Azure requires.
fn block_id(index: u64) -> String {
    base64::engine::general_purpose::STANDARD.encode(format!("{index:010}"))
}

fn block_list_xml(blocks: u64) -> String {
    let mut xml = String::from("<?xml version=\"1.0\" encoding=\"utf-8\"?><BlockList>");
    for i in 0..blocks {
        xml.push_str(&format!("<Latest>{}</Latest>", block_id(i)));
    }
    xml.push_str("</BlockList>");
    xml
}

/// Where a download lands.
enum Dest<'a> {
    Mem,
    File(&'a Path),
}

impl GhaTransport {
    /// Sends the request built by `build` up to `tuning.attempts` times; transport errors,
    /// timeouts, 408, 429 and 5xx are retried, any other failure status ends it. Every attempt
    /// is bounded by the size-scaled timeout for `len` bytes and by what is left of the deadline.
    async fn send_retrying(
        &self,
        what: &str,
        len: u64,
        started: Instant,
        build: impl Fn() -> reqwest::RequestBuilder,
    ) -> Result<(), CacheError> {
        let deadline = started + self.tuning.deadline;
        let mut last = CacheError::BackendUnavailable(format!("{what}: no attempts made"));
        for attempt in 0..self.tuning.attempts.max(1) {
            if attempt > 0 {
                tokio::time::sleep(self.tuning.retry_base * (1u32 << (attempt - 1).min(16))).await;
            }
            let Some(left) = deadline.checked_duration_since(Instant::now()) else {
                return Err(CacheError::BackendUnavailable(format!(
                    "{what}: upload deadline of {}s exceeded after {}s",
                    self.tuning.deadline.as_secs(),
                    started.elapsed().as_secs()
                )));
            };
            match build()
                .timeout(transfer_timeout(len).min(left))
                .send()
                .await
            {
                Err(e) => last = CacheError::BackendUnavailable(format!("{what}: {}", scrub(e))),
                Ok(r) if r.status().is_success() => return Ok(()),
                Ok(r) if retryable(r.status()) => {
                    last = CacheError::BackendUnavailable(format!("{what}: HTTP {}", r.status()));
                }
                Ok(r) => {
                    if r.status().as_u16() == 403 {
                        tracing::warn!(
                            "{what}: HTTP 403 after {}s; the signed upload URL may have expired",
                            started.elapsed().as_secs()
                        );
                    }
                    return Err(CacheError::Internal(format!("{what}: HTTP {}", r.status())));
                }
            }
        }
        Err(last)
    }

    fn blob_put(&self, url: reqwest::Url, body: Bytes) -> reqwest::RequestBuilder {
        self.client
            .http
            .put(url)
            .header("x-ms-version", AZURE_VERSION)
            .body(body)
    }

    async fn upload_single(
        &self,
        url: &reqwest::Url,
        src: &Source,
        started: Instant,
    ) -> Result<(), CacheError> {
        let body = src
            .read(0, src.len())
            .await
            .map_err(|e| CacheError::Io(e.to_string()))?;
        self.send_retrying("blob upload", src.len(), started, || {
            self.blob_put(url.clone(), body.clone())
                .header("x-ms-blob-type", "BlockBlob")
                .header("Content-Type", "application/octet-stream")
        })
        .await
    }

    /// `Put Block` for every block (a failed block is retried alone, finished blocks are never
    /// re-sent), then `Put Block List`. Memory is bounded by `block_size * concurrency`.
    async fn upload_blocks(
        &self,
        url: &reqwest::Url,
        src: &Source,
        started: Instant,
    ) -> Result<(), CacheError> {
        let (total, bs) = (src.len(), self.tuning.block_size.max(1) as u64);
        let blocks = total.div_ceil(bs);
        if blocks > 50_000 {
            return Err(CacheError::Internal(format!(
                "{total} bytes need {blocks} blocks; Azure allows 50,000"
            )));
        }
        stream::iter(0..blocks)
            .map(|i| async move {
                let (off, len) = (i * bs, bs.min(total - i * bs));
                let body = src
                    .read(off, len)
                    .await
                    .map_err(|e| CacheError::Io(e.to_string()))?;
                let mut u = url.clone();
                u.query_pairs_mut()
                    .append_pair("comp", "block")
                    .append_pair("blockid", &block_id(i));
                self.send_retrying(&format!("put block {i}/{blocks}"), len, started, || {
                    self.blob_put(u.clone(), body.clone())
                        .header("Content-Type", "application/octet-stream")
                })
                .await
            })
            .buffer_unordered(self.tuning.concurrency.max(1))
            .try_collect::<Vec<()>>()
            .await?;
        let mut u = url.clone();
        u.query_pairs_mut().append_pair("comp", "blocklist");
        let xml = Bytes::from(block_list_xml(blocks));
        self.send_retrying("put block list", xml.len() as u64, started, || {
            self.blob_put(u.clone(), xml.clone())
                .header("Content-Type", "application/xml")
        })
        .await
    }

    async fn save_source(&self, key: &str, src: Source) -> Result<SaveOutcome, CacheError> {
        let created: CreateResp = twirp(
            &self.client,
            "CreateCacheEntry",
            &CreateReq {
                key,
                version: &self.client.version,
            },
        )
        .await?;
        if !created.ok || created.signed_upload_url.is_empty() {
            tracing::warn!(%key, message = %created.message, ok = created.ok, "CreateCacheEntry declined");
            return Ok(SaveOutcome::AlreadyExists);
        }
        let url = reqwest::Url::parse(&created.signed_upload_url)
            .map_err(|_| CacheError::Internal("CreateCacheEntry returned an invalid URL".into()))?;
        let started = Instant::now();
        if src.len() <= self.tuning.single_shot_max {
            self.upload_single(&url, &src, started).await?;
        } else {
            self.upload_blocks(&url, &src, started).await?;
        }
        tracing::info!(%key, bytes = src.len(), elapsed_ms = started.elapsed().as_millis() as u64, "uploaded cache entry");
        let fin: FinalizeResp = twirp(
            &self.client,
            "FinalizeCacheEntryUpload",
            &FinalizeReq {
                key,
                version: &self.client.version,
                size_bytes: src.len().to_string(),
            },
        )
        .await?;
        if !fin.ok {
            return Err(CacheError::Internal(
                "FinalizeCacheEntryUpload returned ok=false".into(),
            ));
        }
        Ok(SaveOutcome::Saved)
    }

    async fn lookup(
        &self,
        key: &str,
        restore_prefixes: &[String],
    ) -> Result<Option<(String, String)>, CacheError> {
        let resp: DownloadResp = twirp(
            &self.client,
            "GetCacheEntryDownloadURL",
            &DownloadReq {
                key,
                version: &self.client.version,
                restore_keys: restore_prefixes,
            },
        )
        .await?;
        if !resp.ok || resp.signed_download_url.is_empty() {
            return Ok(None);
        }
        let matched = if resp.matched_key.is_empty() {
            key.to_string()
        } else {
            resp.matched_key
        };
        Ok(Some((resp.signed_download_url, matched)))
    }

    /// One download attempt; a failed attempt may have written part of `dest`.
    /// `None` when the storage service no longer has the blob (404/410).
    async fn download_once(
        &self,
        url: &str,
        dest: &Dest<'_>,
    ) -> Result<Option<Vec<u8>>, CacheError> {
        let unavailable = |e: reqwest::Error| CacheError::BackendUnavailable(scrub(e));
        let mut r = self
            .client
            .download
            .get(url)
            .send()
            .await
            .map_err(unavailable)?;
        if matches!(r.status().as_u16(), 404 | 410) {
            return Ok(None);
        }
        if !r.status().is_success() {
            let status = r.status();
            let msg = format!("download: HTTP {status}");
            return Err(if retryable(status) {
                CacheError::BackendUnavailable(msg)
            } else {
                CacheError::Internal(msg)
            });
        }
        let mut mem = Vec::new();
        let mut file = match dest {
            Dest::Mem => {
                // Capped so a hostile Content-Length cannot reserve gigabytes up front.
                mem.reserve(r.content_length().unwrap_or(0).min(64 << 20) as usize);
                None
            }
            Dest::File(p) => Some(tokio::io::BufWriter::new(
                tokio::fs::File::create(p)
                    .await
                    .map_err(|e| CacheError::Io(e.to_string()))?,
            )),
        };
        while let Some(chunk) = r.chunk().await.map_err(unavailable)? {
            match file.as_mut() {
                Some(f) => f
                    .write_all(&chunk)
                    .await
                    .map_err(|e| CacheError::Io(e.to_string()))?,
                None => mem.extend_from_slice(&chunk),
            }
        }
        if let Some(mut f) = file {
            f.flush().await.map_err(|e| CacheError::Io(e.to_string()))?;
        }
        Ok(Some(mem))
    }

    async fn download(&self, url: &str, dest: Dest<'_>) -> Result<Option<Vec<u8>>, CacheError> {
        let mut last = CacheError::BackendUnavailable("download: no attempts made".into());
        for attempt in 0..self.tuning.attempts.max(1) {
            if attempt > 0 {
                tokio::time::sleep(self.tuning.retry_base * (1u32 << (attempt - 1).min(16))).await;
            }
            match self.download_once(url, &dest).await {
                Ok(v) => return Ok(v),
                Err(e @ CacheError::BackendUnavailable(_)) => last = e,
                Err(e) => return Err(e),
            }
        }
        Err(last)
    }
}

#[async_trait]
impl CacheTransport for GhaTransport {
    async fn restore(
        &self,
        key: &str,
        restore_prefixes: &[String],
    ) -> Result<Option<RestoredEntry>, CacheError> {
        let Some((url, matched_key)) = self.lookup(key, restore_prefixes).await? else {
            return Ok(None);
        };
        Ok(self
            .download(&url, Dest::Mem)
            .await?
            .map(|data| RestoredEntry { matched_key, data }))
    }

    async fn restore_to_file(
        &self,
        key: &str,
        restore_prefixes: &[String],
        dest: &Path,
    ) -> Result<Option<String>, CacheError> {
        let Some((url, matched_key)) = self.lookup(key, restore_prefixes).await? else {
            return Ok(None);
        };
        Ok(self
            .download(&url, Dest::File(dest))
            .await?
            .map(|_| matched_key))
    }

    async fn exists(&self, key: &str) -> Result<bool, CacheError> {
        Ok(self.lookup(key, &[]).await?.is_some())
    }

    async fn save(&self, key: &str, data: Vec<u8>) -> Result<SaveOutcome, CacheError> {
        self.save_source(key, Source::Mem(data.into())).await
    }

    async fn save_file(&self, key: &str, path: &Path) -> Result<SaveOutcome, CacheError> {
        let len = tokio::fs::metadata(path)
            .await
            .map_err(|e| CacheError::Io(e.to_string()))?
            .len();
        self.save_source(
            key,
            Source::File {
                path: path.to_path_buf(),
                len,
            },
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use wiremock::matchers::{header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::*;

    const SVC: &str = "/twirp/github.actions.results.api.v1.CacheService";

    fn transport(server: &MockServer) -> GhaTransport {
        GhaTransport::new(GhaClient::new(server.uri(), "tok".into(), "v").unwrap())
    }

    #[tokio::test]
    async fn restore_miss_returns_none() {
        let s = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(format!("{SVC}/GetCacheEntryDownloadURL")))
            .and(header("authorization", "Bearer tok"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok": false})),
            )
            .mount(&s)
            .await;
        assert!(transport(&s)
            .restore("k", &["p-".into()])
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn restore_hit_downloads_and_reports_matched_key() {
        let s = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(format!("{SVC}/GetCacheEntryDownloadURL")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "ok": true,
                "signedDownloadUrl": format!("{}/blob", s.uri()),
                "matchedKey": "p-123"
            })))
            .mount(&s)
            .await;
        Mock::given(method("GET"))
            .and(path("/blob"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(b"payload".to_vec()))
            .mount(&s)
            .await;
        let got = transport(&s)
            .restore("k", &["p-".into()])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got.matched_key, "p-123");
        assert_eq!(got.data, b"payload");
    }

    #[tokio::test]
    async fn responses_in_proto_field_names_are_understood() {
        // Observed from the live service: CreateCacheEntry answers {"ok":true,"signed_upload_url":...}.
        let s = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(format!("{SVC}/CreateCacheEntry")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "ok": true, "signed_upload_url": format!("{}/up", s.uri())
            })))
            .mount(&s)
            .await;
        Mock::given(method("PUT"))
            .and(path("/up"))
            .respond_with(ResponseTemplate::new(201))
            .mount(&s)
            .await;
        Mock::given(method("POST"))
            .and(path(format!("{SVC}/FinalizeCacheEntryUpload")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok": true})))
            .mount(&s)
            .await;
        assert_eq!(
            transport(&s).save("k", vec![1]).await.unwrap(),
            SaveOutcome::Saved
        );
    }

    #[tokio::test]
    async fn save_runs_create_upload_finalize() {
        let s = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(format!("{SVC}/CreateCacheEntry")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "ok": true, "signedUploadUrl": format!("{}/up", s.uri())
            })))
            .expect(1)
            .mount(&s)
            .await;
        Mock::given(method("PUT"))
            .and(path("/up"))
            .and(header("x-ms-blob-type", "BlockBlob"))
            .respond_with(ResponseTemplate::new(201))
            .expect(1)
            .mount(&s)
            .await;
        Mock::given(method("POST"))
            .and(path(format!("{SVC}/FinalizeCacheEntryUpload")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok": true})))
            .expect(1)
            .mount(&s)
            .await;
        assert_eq!(
            transport(&s).save("k", vec![1, 2, 3]).await.unwrap(),
            SaveOutcome::Saved
        );
    }

    #[tokio::test]
    async fn save_conflict_is_already_exists() {
        let s = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(format!("{SVC}/CreateCacheEntry")))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok": false})),
            )
            .mount(&s)
            .await;
        assert_eq!(
            transport(&s).save("k", vec![1]).await.unwrap(),
            SaveOutcome::AlreadyExists
        );
    }

    #[tokio::test]
    async fn auth_failure_is_not_retried_and_not_leaky() {
        let s = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(401))
            .expect(1)
            .mount(&s)
            .await;
        let err = transport(&s).restore("k", &[]).await.err().unwrap();
        assert!(!err.to_string().contains("tok"));
    }

    fn version_of(salt: &str) -> String {
        use sha2::{Digest, Sha256};
        format!("{:x}", Sha256::digest(salt.as_bytes()))
    }

    #[tokio::test]
    async fn exists_asks_for_the_exact_key_and_version_without_restore_keys() {
        let s = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(format!("{SVC}/GetCacheEntryDownloadURL")))
            .and(wiremock::matchers::body_json(serde_json::json!({
                "key": "k", "version": version_of("v"), "restoreKeys": []
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "ok": true, "signed_download_url": format!("{}/blob", s.uri())
            })))
            .expect(1)
            .mount(&s)
            .await;
        // `exists` must not download the entry.
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(500))
            .expect(0)
            .mount(&s)
            .await;
        assert!(transport(&s).exists("k").await.unwrap());
    }

    #[tokio::test]
    async fn exists_is_false_when_the_service_reports_a_miss() {
        let s = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(format!("{SVC}/GetCacheEntryDownloadURL")))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok": false})),
            )
            .mount(&s)
            .await;
        assert!(!transport(&s).exists("k").await.unwrap());
    }

    #[tokio::test]
    async fn exists_is_false_for_ok_without_a_download_url() {
        let s = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok": true})))
            .mount(&s)
            .await;
        assert!(!transport(&s).exists("k").await.unwrap());
    }

    fn small_blocks(server: &MockServer) -> GhaTransport {
        GhaTransport::with_tuning(
            GhaClient::new(server.uri(), "tok".into(), "v").unwrap(),
            Tuning {
                block_size: 4,
                single_shot_max: 4,
                concurrency: 2,
                attempts: 3,
                retry_base: Duration::from_millis(1),
                deadline: Duration::from_secs(60),
            },
        )
    }

    async fn mount_create_and_finalize(s: &MockServer, size: &str) {
        Mock::given(method("POST"))
            .and(path(format!("{SVC}/CreateCacheEntry")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "ok": true, "signed_upload_url": format!("{}/up?sv=2021&sig=SECRET", s.uri())
            })))
            .mount(s)
            .await;
        Mock::given(method("POST"))
            .and(path(format!("{SVC}/FinalizeCacheEntryUpload")))
            .and(wiremock::matchers::body_json(serde_json::json!({
                "key": "big", "version": version_of("v"), "sizeBytes": size
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok": true})))
            .expect(1)
            .mount(s)
            .await;
    }

    async fn puts(s: &MockServer) -> Vec<wiremock::Request> {
        s.received_requests()
            .await
            .unwrap()
            .into_iter()
            .filter(|r| r.method.as_str() == "PUT")
            .collect()
    }

    fn query(r: &wiremock::Request, name: &str) -> Option<String> {
        r.url
            .query_pairs()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.into_owned())
    }

    #[tokio::test]
    async fn large_entry_is_uploaded_as_blocks_then_committed_in_order() {
        let s = MockServer::start().await;
        mount_create_and_finalize(&s, "10").await;
        Mock::given(method("PUT"))
            .and(path("/up"))
            .respond_with(ResponseTemplate::new(201))
            .mount(&s)
            .await;
        let data: Vec<u8> = (0..10).collect();
        assert_eq!(
            small_blocks(&s).save("big", data.clone()).await.unwrap(),
            SaveOutcome::Saved
        );
        let reqs = puts(&s).await;
        let mut blocks: Vec<_> = reqs
            .iter()
            .filter(|r| query(r, "comp").as_deref() == Some("block"))
            .collect();
        assert_eq!(blocks.len(), 3, "10 bytes in 4-byte blocks");
        assert!(blocks.iter().all(|r| r.body.len() <= 4), "block bound");
        assert!(reqs.iter().all(|r| {
            r.headers.get("x-ms-version").map(|v| v.to_str().unwrap()) == Some(AZURE_VERSION)
        }));
        assert!(reqs
            .iter()
            .all(|r| query(r, "sig").as_deref() == Some("SECRET")));
        blocks.sort_by_key(|r| query(r, "blockid"));
        let joined: Vec<u8> = blocks.iter().flat_map(|r| r.body.clone()).collect();
        assert_eq!(joined, data);
        let commit = reqs
            .iter()
            .find(|r| query(r, "comp").as_deref() == Some("blocklist"))
            .expect("block list committed");
        assert_eq!(
            String::from_utf8(commit.body.clone()).unwrap(),
            block_list_xml(3)
        );
        assert!(!reqs
            .iter()
            .any(|r| r.headers.contains_key("x-ms-blob-type") && query(r, "comp").is_some()));
    }

    #[tokio::test]
    async fn a_failing_block_is_retried_alone_and_finished_blocks_are_not_resent() {
        let s = MockServer::start().await;
        mount_create_and_finalize(&s, "10").await;
        Mock::given(method("PUT"))
            .and(wiremock::matchers::query_param("blockid", block_id(1)))
            .respond_with(ResponseTemplate::new(503))
            .up_to_n_times(2)
            .mount(&s)
            .await;
        Mock::given(method("PUT"))
            .and(path("/up"))
            .respond_with(ResponseTemplate::new(201))
            .mount(&s)
            .await;
        small_blocks(&s).save("big", vec![7; 10]).await.unwrap();
        let reqs = puts(&s).await;
        let sent = |id: u64| {
            reqs.iter()
                .filter(|r| query(r, "blockid") == Some(block_id(id)))
                .count()
        };
        assert_eq!((sent(0), sent(1), sent(2)), (1, 3, 1));
    }

    #[tokio::test]
    async fn a_block_that_keeps_failing_fails_the_save_without_committing() {
        let s = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(format!("{SVC}/CreateCacheEntry")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "ok": true, "signed_upload_url": format!("{}/up", s.uri())
            })))
            .mount(&s)
            .await;
        Mock::given(method("PUT"))
            .respond_with(ResponseTemplate::new(500))
            .mount(&s)
            .await;
        let err = small_blocks(&s).save("big", vec![1; 10]).await.unwrap_err();
        assert!(matches!(err, CacheError::BackendUnavailable(_)));
        assert!(!err.to_string().contains("SECRET"));
        assert!(puts(&s)
            .await
            .iter()
            .all(|r| query(r, "comp").as_deref() != Some("blocklist")));
    }

    #[tokio::test]
    async fn a_client_error_on_a_block_is_not_retried() {
        let s = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(format!("{SVC}/CreateCacheEntry")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "ok": true, "signed_upload_url": format!("{}/up", s.uri())
            })))
            .mount(&s)
            .await;
        Mock::given(method("PUT"))
            .respond_with(ResponseTemplate::new(403))
            .mount(&s)
            .await;
        // Concurrency 2: at most the two in-flight blocks are tried once each.
        assert!(small_blocks(&s).save("big", vec![1; 10]).await.is_err());
        assert!(puts(&s).await.len() <= 2);
    }

    #[tokio::test]
    async fn the_block_list_commit_is_retried() {
        let s = MockServer::start().await;
        mount_create_and_finalize(&s, "10").await;
        Mock::given(method("PUT"))
            .and(wiremock::matchers::query_param("comp", "blocklist"))
            .respond_with(ResponseTemplate::new(500))
            .up_to_n_times(1)
            .mount(&s)
            .await;
        Mock::given(method("PUT"))
            .respond_with(ResponseTemplate::new(201))
            .mount(&s)
            .await;
        small_blocks(&s).save("big", vec![1; 10]).await.unwrap();
        let commits = puts(&s)
            .await
            .iter()
            .filter(|r| query(r, "comp").as_deref() == Some("blocklist"))
            .count();
        assert_eq!(commits, 2);
    }

    #[tokio::test]
    async fn single_shot_put_is_retried_on_5xx() {
        let s = MockServer::start().await;
        mount_create_and_finalize(&s, "3").await;
        Mock::given(method("PUT"))
            .respond_with(ResponseTemplate::new(502))
            .up_to_n_times(1)
            .mount(&s)
            .await;
        Mock::given(method("PUT"))
            .and(header("x-ms-blob-type", "BlockBlob"))
            .respond_with(ResponseTemplate::new(201))
            .mount(&s)
            .await;
        small_blocks(&s).save("big", vec![1, 2, 3]).await.unwrap();
        assert_eq!(puts(&s).await.len(), 2);
    }

    #[tokio::test]
    async fn save_file_streams_blocks_from_disk() {
        let s = MockServer::start().await;
        mount_create_and_finalize(&s, "10").await;
        Mock::given(method("PUT"))
            .respond_with(ResponseTemplate::new(201))
            .mount(&s)
            .await;
        let dir = tempfile::tempdir().unwrap();
        let f = dir.path().join("pack");
        let data: Vec<u8> = (100..110).collect();
        std::fs::write(&f, &data).unwrap();
        small_blocks(&s).save_file("big", &f).await.unwrap();
        let reqs = puts(&s).await;
        let mut blocks: Vec<_> = reqs
            .iter()
            .filter(|r| query(r, "comp").as_deref() == Some("block"))
            .collect();
        assert!(blocks.iter().all(|r| r.body.len() <= 4));
        blocks.sort_by_key(|r| query(r, "blockid"));
        let joined: Vec<u8> = blocks.iter().flat_map(|r| r.body.clone()).collect();
        assert_eq!(joined, data);
    }

    #[tokio::test]
    async fn restore_to_file_streams_the_entry_and_retries_a_failed_attempt() {
        let s = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(format!("{SVC}/GetCacheEntryDownloadURL")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "ok": true, "signedDownloadUrl": format!("{}/blob", s.uri()), "matchedKey": "m"
            })))
            .mount(&s)
            .await;
        Mock::given(method("GET"))
            .and(path("/blob"))
            .respond_with(ResponseTemplate::new(503))
            .up_to_n_times(1)
            .mount(&s)
            .await;
        Mock::given(method("GET"))
            .and(path("/blob"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(vec![9u8; 1000]))
            .mount(&s)
            .await;
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("out");
        let got = small_blocks(&s)
            .restore_to_file("k", &[], &dest)
            .await
            .unwrap();
        assert_eq!(got.as_deref(), Some("m"));
        assert_eq!(std::fs::read(&dest).unwrap(), vec![9u8; 1000]);
    }

    #[test]
    fn block_ids_are_equal_length_and_distinct() {
        let ids: Vec<_> = [0, 1, 9, 10, 49_999].iter().map(|i| block_id(*i)).collect();
        assert!(ids.iter().all(|i| i.len() == ids[0].len()));
        assert_eq!(
            ids.iter().collect::<std::collections::HashSet<_>>().len(),
            ids.len()
        );
    }

    #[test]
    fn timeout_scales_with_size() {
        assert!(transfer_timeout(1 << 30) > Duration::from_secs(3600));
        assert!(transfer_timeout(0) >= Duration::from_secs(30));
    }

    fn with_stall_timeout(server: &MockServer, stall: Duration, tuning: Tuning) -> GhaTransport {
        GhaTransport::with_tuning(
            GhaClient::with_download_stall_timeout(server.uri(), "tok".into(), "v", stall).unwrap(),
            tuning,
        )
    }

    fn fast_tuning() -> Tuning {
        Tuning {
            block_size: 4,
            single_shot_max: 4,
            concurrency: 2,
            attempts: 2,
            retry_base: Duration::from_millis(1),
            deadline: Duration::from_secs(60),
        }
    }

    #[tokio::test]
    async fn a_slow_upload_is_not_cut_off_by_the_download_stall_timeout() {
        // The stall timeout also bounds the wait for response headers, which for an upload
        // includes sending the body; uploads rely on their own per-request timeout instead.
        let s = MockServer::start().await;
        mount_create_and_finalize(&s, "10").await;
        Mock::given(method("PUT"))
            .respond_with(ResponseTemplate::new(201).set_delay(Duration::from_millis(600)))
            .mount(&s)
            .await;
        let t = with_stall_timeout(&s, Duration::from_millis(150), fast_tuning());
        assert_eq!(
            t.save("big", vec![1; 10]).await.unwrap(),
            SaveOutcome::Saved
        );
    }

    #[tokio::test]
    async fn a_stalled_download_fails_instead_of_hanging() {
        let s = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(format!("{SVC}/GetCacheEntryDownloadURL")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "ok": true, "signedDownloadUrl": format!("{}/blob", s.uri())
            })))
            .mount(&s)
            .await;
        Mock::given(method("GET"))
            .and(path("/blob"))
            .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_millis(800)))
            .mount(&s)
            .await;
        let t = with_stall_timeout(&s, Duration::from_millis(150), fast_tuning());
        let err = t.restore("k", &[]).await.err().unwrap();
        assert!(matches!(err, CacheError::BackendUnavailable(_)), "{err}");
    }

    #[tokio::test]
    async fn the_upload_gives_up_at_its_deadline() {
        let s = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(format!("{SVC}/CreateCacheEntry")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "ok": true, "signed_upload_url": format!("{}/up", s.uri())
            })))
            .mount(&s)
            .await;
        Mock::given(method("PUT"))
            .respond_with(ResponseTemplate::new(503))
            .mount(&s)
            .await;
        let t = with_stall_timeout(
            &s,
            Duration::from_secs(60),
            Tuning {
                attempts: 100,
                retry_base: Duration::from_millis(40),
                deadline: Duration::from_millis(300),
                ..fast_tuning()
            },
        );
        let err = t.save("big", vec![1; 10]).await.unwrap_err();
        assert!(err.to_string().contains("deadline"), "{err}");
    }

    #[tokio::test]
    async fn permanent_upload_errors_are_internal_not_retriable() {
        let s = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(format!("{SVC}/CreateCacheEntry")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "ok": true, "signed_upload_url": format!("{}/up", s.uri())
            })))
            .mount(&s)
            .await;
        Mock::given(method("PUT"))
            .and(wiremock::matchers::query_param("comp", "blocklist"))
            .respond_with(ResponseTemplate::new(403))
            .mount(&s)
            .await;
        Mock::given(method("PUT"))
            .respond_with(ResponseTemplate::new(201))
            .mount(&s)
            .await;
        let err = small_blocks(&s).save("big", vec![1; 10]).await.unwrap_err();
        assert!(matches!(err, CacheError::Internal(_)), "{err:?}");
        let commits = puts(&s)
            .await
            .iter()
            .filter(|r| query(r, "comp").as_deref() == Some("blocklist"))
            .count();
        assert_eq!(commits, 1, "403 is not retried");
    }

    #[tokio::test]
    async fn a_blob_the_storage_service_no_longer_has_restores_as_a_miss() {
        let s = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(format!("{SVC}/GetCacheEntryDownloadURL")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "ok": true, "signedDownloadUrl": format!("{}/blob", s.uri())
            })))
            .mount(&s)
            .await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(404))
            .expect(2)
            .mount(&s)
            .await;
        let dir = tempfile::tempdir().unwrap();
        let t = small_blocks(&s);
        assert!(t.restore("k", &[]).await.unwrap().is_none());
        assert!(t
            .restore_to_file("k", &[], &dir.path().join("o"))
            .await
            .unwrap()
            .is_none());
    }
}
