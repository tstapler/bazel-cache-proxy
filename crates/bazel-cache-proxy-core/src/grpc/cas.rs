use super::action_cache::cache_error_to_status;
use crate::{
    backend::StorageBackend,
    digest::EMPTY_SHA256,
    entry_kind::EntryKind,
    error::CacheError,
    proto::reapi::{
        batch_read_blobs_response, batch_update_blobs_request, batch_update_blobs_response,
        content_addressable_storage_server::ContentAddressableStorage, BatchReadBlobsRequest,
        BatchReadBlobsResponse, BatchUpdateBlobsRequest, BatchUpdateBlobsResponse, Digest,
        FindMissingBlobsRequest, FindMissingBlobsResponse, GetTreeRequest, GetTreeResponse,
    },
};
use futures::StreamExt;
use sha2::{Digest as Sha2Digest, Sha256};
use std::sync::Arc;
use tokio::io::AsyncReadExt;
use tonic::{Request, Response, Status};

pub const BATCH_READ_CONCURRENCY: usize = 32;
const FIND_MISSING_CONCURRENCY: usize = 64;
const BATCH_UPDATE_CONCURRENCY: usize = 16;
const PREALLOC_CAP: i64 = 4 << 20;
const OFFLOAD_HASH_BYTES: usize = 256 << 10;

// gRPC canonical status codes
const OK: i32 = 0;
const NOT_FOUND: i32 = 5;
const INVALID_ARGUMENT: i32 = 3;
const INTERNAL: i32 = 13;
/// Permanent for Bazel's gRPC client; RESOURCE_EXHAUSTED would be retried.
const FAILED_PRECONDITION: i32 = 9;

pub struct CasService {
    backend: Arc<dyn StorageBackend>,
}

impl CasService {
    pub fn new(backend: Arc<dyn StorageBackend>) -> Self {
        Self { backend }
    }
}

#[tonic::async_trait]
impl ContentAddressableStorage for CasService {
    async fn find_missing_blobs(
        &self,
        request: Request<FindMissingBlobsRequest>,
    ) -> Result<Response<FindMissingBlobsResponse>, Status> {
        let req = request.into_inner();
        let backend = &self.backend;
        // Ordered so the response lists missing digests in request order.
        let checked: Vec<Result<Option<Digest>, CacheError>> =
            futures::stream::iter(req.blob_digests)
                .map(|d| async move {
                    if d.hash == EMPTY_SHA256 && d.size_bytes == 0 {
                        return Ok(None);
                    }
                    Ok(backend
                        .contains(EntryKind::CAS, &d.hash, d.size_bytes)
                        .await?
                        .is_none()
                        .then_some(d))
                })
                .buffered(FIND_MISSING_CONCURRENCY)
                .collect()
                .await;
        let mut missing = Vec::new();
        for r in checked {
            if let Some(d) = r.map_err(cache_error_to_status)? {
                missing.push(d);
            }
        }
        Ok(Response::new(FindMissingBlobsResponse {
            missing_blob_digests: missing,
        }))
    }

    async fn batch_read_blobs(
        &self,
        request: Request<BatchReadBlobsRequest>,
    ) -> Result<Response<BatchReadBlobsResponse>, Status> {
        let req = request.into_inner();
        let backend = self.backend.clone();

        let responses = futures::stream::iter(req.digests)
            .map(|d| {
                let backend = backend.clone();
                async move { read_one(backend.as_ref(), d).await }
            })
            .buffer_unordered(BATCH_READ_CONCURRENCY)
            .collect::<Vec<_>>()
            .await;

        Ok(Response::new(BatchReadBlobsResponse { responses }))
    }

    async fn batch_update_blobs(
        &self,
        request: Request<BatchUpdateBlobsRequest>,
    ) -> Result<Response<BatchUpdateBlobsResponse>, Status> {
        let req = request.into_inner();
        let backend = &self.backend;
        let responses = futures::stream::iter(req.requests)
            .map(|blob| async move { update_one(backend.as_ref(), blob).await })
            .buffered(BATCH_UPDATE_CONCURRENCY)
            .collect::<Vec<_>>()
            .await;
        Ok(Response::new(BatchUpdateBlobsResponse { responses }))
    }

    type GetTreeStream = futures::stream::Empty<Result<GetTreeResponse, Status>>;

    async fn get_tree(
        &self,
        _request: Request<GetTreeRequest>,
    ) -> Result<Response<Self::GetTreeStream>, Status> {
        Err(Status::unimplemented("GetTree not supported"))
    }
}

fn read_status(
    digest: Digest,
    data: Vec<u8>,
    status_code: i32,
    status_message: impl Into<String>,
) -> batch_read_blobs_response::Response {
    batch_read_blobs_response::Response {
        digest: Some(digest),
        data,
        status_code,
        status_message: status_message.into(),
    }
}

async fn read_one(backend: &dyn StorageBackend, d: Digest) -> batch_read_blobs_response::Response {
    if d.hash == EMPTY_SHA256 && d.size_bytes == 0 {
        return read_status(d, Vec::new(), OK, "");
    }
    match backend.get(EntryKind::CAS, &d.hash, d.size_bytes).await {
        Ok(Some(mut reader)) => {
            // The digest carries the size, so one allocation suffices (capped against a lying
            // client; `read_to_end` still grows past it).
            let mut buf = Vec::with_capacity(d.size_bytes.clamp(0, PREALLOC_CAP) as usize);
            match reader.read_to_end(&mut buf).await {
                Ok(_) => read_status(d, buf, OK, ""),
                Err(e) => read_status(d, Vec::new(), INTERNAL, e.to_string()),
            }
        }
        Ok(None) => read_status(d, Vec::new(), NOT_FOUND, "not found"),
        Err(e) => read_status(d, Vec::new(), INTERNAL, e.to_string()),
    }
}

fn update_status(
    digest: Option<Digest>,
    status_code: i32,
    status_message: impl Into<String>,
) -> batch_update_blobs_response::Response {
    batch_update_blobs_response::Response {
        digest,
        status_code,
        status_message: status_message.into(),
    }
}

/// SHA-256 of `data`; large inputs are hashed on the blocking pool so they do not stall the
/// async workers.
async fn sha256_hex(data: Vec<u8>) -> Result<(Vec<u8>, String), String> {
    if data.len() < OFFLOAD_HASH_BYTES {
        let h = format!("{:x}", Sha256::digest(&data));
        return Ok((data, h));
    }
    tokio::task::spawn_blocking(move || {
        let h = format!("{:x}", Sha256::digest(&data));
        (data, h)
    })
    .await
    .map_err(|e| format!("hash task failed: {e}"))
}

async fn update_one(
    backend: &dyn StorageBackend,
    blob: batch_update_blobs_request::Request,
) -> batch_update_blobs_response::Response {
    let Some(digest) = blob.digest else {
        return update_status(None, INVALID_ARGUMENT, "missing digest");
    };
    let (data, actual_hash) = match sha256_hex(blob.data).await {
        Ok(v) => v,
        Err(e) => return update_status(Some(digest), INTERNAL, e),
    };
    if actual_hash != digest.hash {
        let msg = format!("hash mismatch: expected {}, got {actual_hash}", digest.hash);
        return update_status(Some(digest), INVALID_ARGUMENT, msg);
    }
    let size = data.len() as i64;
    if size != digest.size_bytes {
        let msg = format!("size mismatch: expected {}, got {size}", digest.size_bytes);
        return update_status(Some(digest), INVALID_ARGUMENT, msg);
    }
    match backend
        .put(
            EntryKind::CAS,
            &digest.hash,
            size,
            Box::new(std::io::Cursor::new(data)),
        )
        .await
    {
        Ok(()) => update_status(Some(digest), OK, ""),
        Err(e @ CacheError::TooLarge { .. }) => {
            update_status(Some(digest), FAILED_PRECONDITION, e.to_string())
        }
        Err(e) => update_status(Some(digest), INTERNAL, e.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        digest::EMPTY_SHA256,
        proto::reapi::{
            batch_update_blobs_request, BatchUpdateBlobsRequest, Digest, FindMissingBlobsRequest,
        },
        testing::InMemoryBackend,
    };
    use sha2::{Digest as Sha2Digest, Sha256};
    use std::sync::Arc;

    fn make_digest(hash: &str, size: i64) -> Digest {
        Digest {
            hash: hash.to_string(),
            size_bytes: size,
        }
    }

    fn hash_bytes(data: &[u8]) -> String {
        format!("{:x}", Sha256::digest(data))
    }

    #[tokio::test]
    async fn find_missing_blobs_present_and_absent() {
        let backend = Arc::new(InMemoryBackend::new());
        let svc = CasService::new(backend);

        let data = b"hello world";
        let hash = hash_bytes(data);
        let size = data.len() as i64;

        // Upload one blob
        svc.batch_update_blobs(Request::new(BatchUpdateBlobsRequest {
            instance_name: String::new(),
            requests: vec![batch_update_blobs_request::Request {
                digest: Some(make_digest(&hash, size)),
                data: data.to_vec(),
            }],
        }))
        .await
        .unwrap();

        let absent_hash = "b".repeat(64);
        let resp = svc
            .find_missing_blobs(Request::new(FindMissingBlobsRequest {
                instance_name: String::new(),
                blob_digests: vec![make_digest(&hash, size), make_digest(&absent_hash, 0)],
            }))
            .await
            .unwrap();

        let missing = resp.into_inner().missing_blob_digests;
        assert_eq!(missing.len(), 1);
        assert_eq!(missing[0].hash, absent_hash);
    }

    #[tokio::test]
    async fn find_missing_blobs_skips_empty_blob() {
        let backend = Arc::new(InMemoryBackend::new());
        let svc = CasService::new(backend);

        let resp = svc
            .find_missing_blobs(Request::new(FindMissingBlobsRequest {
                instance_name: String::new(),
                blob_digests: vec![make_digest(EMPTY_SHA256, 0)],
            }))
            .await
            .unwrap();

        // Empty blob is never reported missing
        assert!(resp.into_inner().missing_blob_digests.is_empty());
    }

    #[tokio::test]
    async fn batch_update_rejects_hash_mismatch() {
        let backend = Arc::new(InMemoryBackend::new());
        let svc = CasService::new(backend);

        let data = b"real data";
        let wrong_hash = "a".repeat(64);

        let resp = svc
            .batch_update_blobs(Request::new(BatchUpdateBlobsRequest {
                instance_name: String::new(),
                requests: vec![batch_update_blobs_request::Request {
                    digest: Some(make_digest(&wrong_hash, data.len() as i64)),
                    data: data.to_vec(),
                }],
            }))
            .await
            .unwrap();

        let response = &resp.into_inner().responses[0];
        assert_eq!(response.status_code, INVALID_ARGUMENT);
        assert!(response.status_message.contains("hash mismatch"));
    }
}
