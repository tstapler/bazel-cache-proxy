//! A local stand-in for the GitHub Actions cache service (v2 Twirp API plus the Azure block-blob
//! upload and plain download URLs it hands out), with fault injection and the slice of the GitHub
//! REST API that cache pruners use. It exists so the real proxy binary can be driven by real
//! Bazel in the end-to-end scenarios (`scripts/e2e/`) without the real service, which only
//! exists inside Actions runs. Test tooling: it has no authentication and must stay on loopback.
//!
//! Usage: `fake-gha --listen 127.0.0.1:18777 --dir <scratch dir>`; prints `listening <addr>`.
//!
//! Control API (JSON, all under `/_fake`):
//! - `GET /entries`: published entries `[{id,key,size,seq,ref,created_at,last_accessed_at}]`
//! - `GET /counters`: request counters
//! - `POST /faults`: replace the fault plan (see [`Faults`]); `{}` clears it. Twirp calls need a
//!   non-empty `Authorization: Bearer` token (401 otherwise); the token itself is not checked.
//! - `DELETE /entries?match=<substring>` or `?key=<exact>`: delete entries (like `gh cache delete`)
//! - `POST /age?match=<substring>&days=<n>`: backdate entries (to exercise age-based pruning)
//! - `POST /reset`: drop every entry, counter and fault

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::extract::{Path as UrlPath, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post, put};
use axum::{Json, Router};
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::io::AsyncWriteExt;

/// Injected failures. A count of `-1` means "every time", `0` means off. When `matching` is not
/// empty only keys containing it are affected (e.g. `-pack-` to spare manifests).
#[derive(Default, Deserialize, Clone, Debug)]
#[serde(default)]
struct Faults {
    matching: String,
    /// `CreateCacheEntry` answers `ok:false` (what a quota or conflict looks like to the client).
    create_decline: i64,
    /// Blob uploads (`PUT`) answer `put_status` without storing anything.
    put_fail: i64,
    put_status: u16,
    /// `FinalizeCacheEntryUpload` answers `ok:false`.
    finalize_fail: i64,
    /// Twirp calls answer `twirp_status` (429 when 0), like a rate limit; the client retries these.
    twirp_fail: i64,
    twirp_status: u16,
    /// Blob downloads answer 500.
    download_fail: i64,
    /// Twirp calls and blob transfers are delayed by this many milliseconds.
    latency_ms: u64,
    /// Lookups of an entry that is stored answer a miss, like a service that has not caught up
    /// with a just-finalized save (consumed one per lookup, so N covers N probes in total).
    lookup_lag: i64,
    /// Lookups of an entry answer a miss until it was finalized this many milliseconds ago.
    visible_after_ms: u64,
    /// `CreateCacheEntry` declines once this many bytes are stored (0 = unlimited).
    quota_bytes: u64,
}

impl Faults {
    fn hits(&self, key: &str) -> bool {
        self.matching.is_empty() || key.contains(&self.matching)
    }
}

fn take(counter: &mut i64) -> bool {
    match *counter {
        0 => false,
        n if n < 0 => true,
        _ => {
            *counter -= 1;
            true
        }
    }
}

#[derive(Clone)]
struct Entry {
    id: u64,
    key: String,
    version: String,
    size: u64,
    seq: u64,
    created: i64,
    accessed: i64,
    path: PathBuf,
    finalized: std::time::Instant,
}

struct Upload {
    key: String,
    version: String,
}

#[derive(Default, Serialize, Clone)]
struct Counters {
    create: u64,
    create_declined: u64,
    put_ok: u64,
    put_failed: u64,
    finalize: u64,
    finalize_failed: u64,
    lookup: u64,
    lookup_miss: u64,
    lookup_lagged: u64,
    download: u64,
    download_failed: u64,
    bytes_uploaded: u64,
    bytes_downloaded: u64,
}

#[derive(Default)]
struct Inner {
    entries: HashMap<u64, Entry>,
    uploads: HashMap<u64, Upload>,
    faults: Faults,
    counters: Counters,
    next_id: u64,
    seq: u64,
}

#[derive(Clone)]
struct App {
    inner: Arc<Mutex<Inner>>,
    dir: PathBuf,
}

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// RFC 3339 UTC from unix seconds (civil-from-days, Howard Hinnant).
fn rfc3339(t: i64) -> String {
    let (days, rem) = (t.div_euclid(86_400), t.rem_euclid(86_400));
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

fn host(headers: &HeaderMap) -> String {
    headers
        .get(header::HOST)
        .and_then(|h| h.to_str().ok())
        .unwrap_or("127.0.0.1")
        .to_string()
}

async fn delay(ms: u64) {
    if ms > 0 {
        tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
    }
}

fn str_field<'a>(v: &'a Value, name: &str) -> &'a str {
    v.get(name).and_then(Value::as_str).unwrap_or("")
}

/// Twirp: `CreateCacheEntry`, `FinalizeCacheEntryUpload`, `GetCacheEntryDownloadURL`.
async fn twirp(
    State(app): State<App>,
    UrlPath(method): UrlPath<String>,
    headers: HeaderMap,
    Json(req): Json<Value>,
) -> Response {
    let bearer = headers
        .get(header::AUTHORIZATION)
        .and_then(|h| h.to_str().ok())
        .and_then(|h| h.strip_prefix("Bearer "));
    if bearer.is_none_or(str::is_empty) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let host = host(&headers);
    let (key, version) = (str_field(&req, "key"), str_field(&req, "version"));
    let latency = app.inner.lock().unwrap().faults.latency_ms;
    delay(latency).await;
    let mut g = app.inner.lock().unwrap();
    let g = &mut *g;
    let f = &mut g.faults;
    if f.hits(key) && take(&mut f.twirp_fail) {
        let status = if f.twirp_status == 0 {
            429
        } else {
            f.twirp_status
        };
        return StatusCode::from_u16(status)
            .unwrap_or(StatusCode::TOO_MANY_REQUESTS)
            .into_response();
    }
    let reply = match method.as_str() {
        "CreateCacheEntry" => {
            g.counters.create += 1;
            let stored: u64 = g.entries.values().map(|e| e.size).sum();
            let exists = g
                .entries
                .values()
                .any(|e| e.key == key && e.version == version);
            let f = &mut g.faults;
            let injected = f.hits(key) && take(&mut f.create_decline);
            let over_quota = f.quota_bytes > 0 && stored >= f.quota_bytes;
            if exists || injected || over_quota {
                g.counters.create_declined += 1;
                let why = if exists {
                    "already exists"
                } else if over_quota {
                    "quota exceeded"
                } else {
                    "injected decline"
                };
                json!({"ok": false, "message": why})
            } else {
                g.next_id += 1;
                let id = g.next_id;
                g.uploads.insert(
                    id,
                    Upload {
                        key: key.into(),
                        version: version.into(),
                    },
                );
                json!({"ok": true, "signed_upload_url": format!("http://{host}/blob/{id}?sig=fake")})
            }
        }
        "FinalizeCacheEntryUpload" => {
            g.counters.finalize += 1;
            let size: u64 = str_field(&req, "sizeBytes").parse().unwrap_or(0);
            let f = &mut g.faults;
            let injected = f.hits(key) && take(&mut f.finalize_fail);
            let found = g
                .uploads
                .iter()
                .find(|(_, u)| u.key == key && u.version == version)
                .map(|(id, _)| *id);
            let staged = found.map(|id| app.dir.join("up").join(id.to_string()).join("blob"));
            match (injected, found, staged) {
                (false, Some(id), Some(path))
                    if std::fs::metadata(&path).is_ok_and(|m| m.len() == size) =>
                {
                    g.uploads.remove(&id);
                    g.seq += 1;
                    let final_path = app.dir.join("entries").join(id.to_string());
                    let _ = std::fs::create_dir_all(final_path.parent().unwrap());
                    let _ = std::fs::rename(&path, &final_path);
                    let _ = std::fs::remove_dir_all(app.dir.join("up").join(id.to_string()));
                    g.entries.insert(
                        id,
                        Entry {
                            id,
                            key: key.into(),
                            version: version.into(),
                            size,
                            seq: g.seq,
                            created: now(),
                            accessed: now(),
                            path: final_path,
                            finalized: std::time::Instant::now(),
                        },
                    );
                    json!({"ok": true, "entry_id": id.to_string()})
                }
                _ => {
                    g.counters.finalize_failed += 1;
                    json!({"ok": false})
                }
            }
        }
        "GetCacheEntryDownloadURL" => {
            g.counters.lookup += 1;
            let stored = g
                .entries
                .values()
                .any(|e| e.version == version && e.key == key);
            let young = g.faults.visible_after_ms > 0
                && g.faults.hits(key)
                && g.entries.values().any(|e| {
                    e.version == version
                        && e.key == key
                        && e.finalized.elapsed().as_millis() < u128::from(g.faults.visible_after_ms)
                });
            let f = &mut g.faults;
            if stored && f.hits(key) && (young || take(&mut f.lookup_lag)) {
                g.counters.lookup_lagged += 1;
                return Json(json!({"ok": false})).into_response();
            }
            let mut keys = vec![key.to_string()];
            if let Some(a) = req.get("restoreKeys").or(req.get("restore_keys")) {
                keys.extend(
                    a.as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|v| v.as_str())
                        .map(String::from),
                );
            }
            let mut hit = None;
            for (i, k) in keys.iter().enumerate() {
                let mut found = g
                    .entries
                    .values()
                    .filter(|e| {
                        e.version == version
                            && (if i == 0 {
                                e.key == *k
                            } else {
                                e.key.starts_with(k.as_str())
                            })
                    })
                    .collect::<Vec<_>>();
                found.sort_by_key(|e| std::cmp::Reverse(e.seq));
                if let Some(e) = found.first() {
                    hit = Some((e.id, e.key.clone()));
                    break;
                }
            }
            match hit {
                Some((id, matched)) => {
                    if let Some(e) = g.entries.get_mut(&id) {
                        e.accessed = now();
                    }
                    json!({"ok": true, "signed_download_url": format!("http://{host}/blob/{id}?sig=fake"), "matched_key": matched})
                }
                None => {
                    g.counters.lookup_miss += 1;
                    json!({"ok": false})
                }
            }
        }
        _ => return StatusCode::NOT_FOUND.into_response(),
    };
    Json(reply).into_response()
}

#[derive(Deserialize)]
struct BlobQuery {
    comp: Option<String>,
    blockid: Option<String>,
}

fn hex(s: &str) -> String {
    s.bytes().map(|b| format!("{b:02x}")).collect()
}

/// Streams the request body to `path`; returns the byte count.
async fn spool(body: Body, path: &Path) -> std::io::Result<u64> {
    tokio::fs::create_dir_all(path.parent().unwrap()).await?;
    let mut f = tokio::fs::File::create(path).await?;
    let mut n = 0u64;
    let mut s = body.into_data_stream();
    while let Some(chunk) = s.next().await {
        let chunk = chunk.map_err(std::io::Error::other)?;
        n += chunk.len() as u64;
        f.write_all(&chunk).await?;
    }
    f.flush().await?;
    Ok(n)
}

/// Azure block-blob upload: a whole blob, `?comp=block` pieces, and the `?comp=blocklist` commit.
async fn blob_put(
    State(app): State<App>,
    UrlPath(id): UrlPath<u64>,
    Query(q): Query<BlobQuery>,
    body: Body,
) -> Response {
    let (key, fail, latency) = {
        let mut g = app.inner.lock().unwrap();
        let key = g.uploads.get(&id).map(|u| u.key.clone());
        let Some(key) = key else {
            return StatusCode::NOT_FOUND.into_response();
        };
        let f = &mut g.faults;
        let status = if f.put_status == 0 { 500 } else { f.put_status };
        let fail = (f.hits(&key) && take(&mut f.put_fail)).then_some(status);
        if fail.is_some() {
            g.counters.put_failed += 1;
        }
        (key, fail, g.faults.latency_ms)
    };
    delay(latency).await;
    let _ = &key;
    if let Some(status) = fail {
        let _ = spool(body, &app.dir.join("discard")).await;
        return StatusCode::from_u16(status)
            .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR)
            .into_response();
    }
    let dir = app.dir.join("up").join(id.to_string());
    let result = match q.comp.as_deref() {
        None => spool(body, &dir.join("blob")).await,
        Some("block") => {
            let name = hex(q.blockid.as_deref().unwrap_or(""));
            spool(body, &dir.join(format!("b-{name}"))).await
        }
        Some("blocklist") => commit_blocks(body, &dir).await,
        Some(_) => return StatusCode::BAD_REQUEST.into_response(),
    };
    match result {
        Ok(n) => {
            let mut g = app.inner.lock().unwrap();
            g.counters.put_ok += 1;
            g.counters.bytes_uploaded += n;
            StatusCode::CREATED.into_response()
        }
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

async fn commit_blocks(body: Body, dir: &Path) -> std::io::Result<u64> {
    let xml_path = dir.join("blocklist.xml");
    spool(body, &xml_path).await?;
    let xml = tokio::fs::read_to_string(&xml_path).await?;
    let mut out = tokio::fs::File::create(dir.join("blob")).await?;
    let mut total = 0;
    let mut rest = xml.as_str();
    while let Some(i) = rest.find("<Latest>") {
        let after = &rest[i + "<Latest>".len()..];
        let Some(j) = after.find("</Latest>") else {
            break;
        };
        let part = dir.join(format!("b-{}", hex(&after[..j])));
        let mut f = tokio::fs::File::open(&part).await.map_err(|e| {
            std::io::Error::new(e.kind(), format!("block {} not uploaded: {e}", &after[..j]))
        })?;
        total += tokio::io::copy(&mut f, &mut out).await?;
        let _ = tokio::fs::remove_file(&part).await;
        rest = &after[j..];
    }
    out.flush().await?;
    Ok(total)
}

async fn blob_get(State(app): State<App>, UrlPath(id): UrlPath<u64>) -> Response {
    let (path, fail, latency) = {
        let mut g = app.inner.lock().unwrap();
        let Some(e) = g.entries.get(&id).cloned() else {
            return StatusCode::NOT_FOUND.into_response();
        };
        let f = &mut g.faults;
        let fail = f.hits(&e.key) && take(&mut f.download_fail);
        g.counters.download += 1;
        if fail {
            g.counters.download_failed += 1;
        }
        g.counters.bytes_downloaded += e.size;
        (e.path, fail, g.faults.latency_ms)
    };
    delay(latency).await;
    if fail {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    match tokio::fs::File::open(&path).await {
        Ok(f) => Body::from_stream(tokio_util::io::ReaderStream::with_capacity(f, 1 << 20))
            .into_response(),
        Err(_) => StatusCode::NOT_FOUND.into_response(),
    }
}

fn entry_json(e: &Entry) -> Value {
    json!({
        "id": e.id, "key": e.key, "version": e.version, "size": e.size, "size_in_bytes": e.size,
        "seq": e.seq, "ref": "refs/heads/main",
        "created_at": rfc3339(e.created), "last_accessed_at": rfc3339(e.accessed),
    })
}

async fn entries(State(app): State<App>) -> Json<Value> {
    let g = app.inner.lock().unwrap();
    let mut v: Vec<_> = g.entries.values().collect();
    v.sort_by_key(|e| e.seq);
    Json(Value::Array(v.into_iter().map(entry_json).collect()))
}

#[derive(Deserialize)]
struct Sel {
    key: Option<String>,
    #[serde(rename = "match")]
    matching: Option<String>,
    days: Option<i64>,
}

impl Sel {
    fn selects(&self, e: &Entry) -> bool {
        match (&self.key, &self.matching) {
            (Some(k), _) => e.key == *k,
            (None, Some(m)) => e.key.contains(m.as_str()),
            _ => false,
        }
    }
}

async fn delete_entries(State(app): State<App>, Query(sel): Query<Sel>) -> Json<Value> {
    let mut g = app.inner.lock().unwrap();
    let ids: Vec<u64> = g
        .entries
        .values()
        .filter(|e| sel.selects(e))
        .map(|e| e.id)
        .collect();
    for id in &ids {
        if let Some(e) = g.entries.remove(id) {
            let _ = std::fs::remove_file(e.path);
        }
    }
    Json(json!({ "deleted": ids.len() }))
}

async fn age(State(app): State<App>, Query(sel): Query<Sel>) -> Json<Value> {
    let mut g = app.inner.lock().unwrap();
    let back = sel.days.unwrap_or(0) * 86_400;
    let mut n = 0;
    for e in g.entries.values_mut().filter(|e| sel.selects(e)) {
        e.created -= back;
        e.accessed -= back;
        n += 1;
    }
    Json(json!({ "aged": n }))
}

async fn counters(State(app): State<App>) -> Json<Counters> {
    Json(app.inner.lock().unwrap().counters.clone())
}

async fn set_faults(State(app): State<App>, Json(f): Json<Faults>) -> Json<Value> {
    app.inner.lock().unwrap().faults = f;
    Json(json!({"ok": true}))
}

async fn reset(State(app): State<App>) -> Json<Value> {
    {
        let mut g = app.inner.lock().unwrap();
        *g = Inner::default();
    }
    let _ = std::fs::remove_dir_all(&app.dir);
    let _ = std::fs::create_dir_all(&app.dir);
    Json(json!({"ok": true}))
}

// The slice of the GitHub REST API that tools/ci/prune-actions-caches.py uses through `gh api`.
async fn gh_list(State(app): State<App>) -> Json<Value> {
    let g = app.inner.lock().unwrap();
    let rows: Vec<_> = g.entries.values().map(entry_json).collect();
    Json(json!({"total_count": rows.len(), "actions_caches": rows}))
}

async fn gh_delete(
    State(app): State<App>,
    UrlPath((_o, _r, id)): UrlPath<(String, String, u64)>,
) -> StatusCode {
    let mut g = app.inner.lock().unwrap();
    match g.entries.remove(&id) {
        Some(e) => {
            let _ = std::fs::remove_file(e.path);
            StatusCode::NO_CONTENT
        }
        None => StatusCode::NOT_FOUND,
    }
}

async fn gh_usage(State(app): State<App>) -> Json<Value> {
    let g = app.inner.lock().unwrap();
    Json(json!({
        "active_caches_count": g.entries.len(),
        "active_caches_size_in_bytes": g.entries.values().map(|e| e.size).sum::<u64>(),
    }))
}

async fn gh_pull() -> Json<Value> {
    Json(json!({"state": "open"}))
}

fn arg(name: &str) -> Option<String> {
    let a: Vec<String> = std::env::args().collect();
    a.iter()
        .position(|x| x == name)
        .and_then(|i| a.get(i + 1).cloned())
}

#[tokio::main]
async fn main() {
    let listen = arg("--listen").unwrap_or_else(|| "127.0.0.1:18777".into());
    let dir = PathBuf::from(arg("--dir").expect("--dir <scratch dir> is required"));
    std::fs::create_dir_all(&dir).expect("create --dir");
    let app = App {
        inner: Arc::default(),
        dir,
    };
    let router = Router::new()
        .route(
            "/twirp/github.actions.results.api.v1.CacheService/{method}",
            post(twirp),
        )
        .route("/blob/{id}", put(blob_put).get(blob_get))
        .route("/_fake/entries", get(entries).delete(delete_entries))
        .route("/_fake/age", post(age))
        .route("/_fake/counters", get(counters))
        .route("/_fake/faults", post(set_faults))
        .route("/_fake/reset", post(reset))
        .route("/repos/{owner}/{repo}/actions/caches", get(gh_list))
        .route(
            "/repos/{owner}/{repo}/actions/caches/{id}",
            delete(gh_delete),
        )
        .route("/repos/{owner}/{repo}/actions/cache/usage", get(gh_usage))
        .route("/repos/{owner}/{repo}/pulls/{n}", get(gh_pull))
        .layer(axum::extract::DefaultBodyLimit::disable())
        .with_state(app);
    let listener = tokio::net::TcpListener::bind(&listen).await.expect("bind");
    println!("listening {}", listener.local_addr().unwrap());
    axum::serve(listener, router).await.expect("serve");
}
