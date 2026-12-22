use crate::{
    backend::StorageBackend,
    entry_kind::EntryKind,
    error::CacheError,
    proto::reapi::{
        action_cache_server::ActionCache, ActionResult, GetActionResultRequest,
        UpdateActionResultRequest,
    },
};
use prost::Message;
use std::sync::Arc;
use tokio::io::AsyncReadExt;
use tonic::{Request, Response, Status};

pub struct ActionCacheService {
    backend: Arc<dyn StorageBackend>,
}

impl ActionCacheService {
    pub fn new(backend: Arc<dyn StorageBackend>) -> Self {
        Self { backend }
    }
}

#[tonic::async_trait]
impl ActionCache for ActionCacheService {
    async fn get_action_result(
        &self,
        request: Request<GetActionResultRequest>,
    ) -> Result<Response<ActionResult>, Status> {
        let req = request.into_inner();
        let digest = req
            .action_digest
            .ok_or_else(|| Status::invalid_argument("missing action_digest"))?;

        match self
            .backend
            .get(EntryKind::AC, &digest.hash, digest.size_bytes)
            .await
        {
            Ok(Some(mut reader)) => {
                let mut buf = Vec::new();
                reader
                    .read_to_end(&mut buf)
                    .await
                    .map_err(|e| Status::internal(e.to_string()))?;
                let result = ActionResult::decode(buf.as_slice())
                    .map_err(|e| Status::internal(format!("decode failed: {e}")))?;
                Ok(Response::new(result))
            }
            Ok(None) => Err(Status::not_found("action result not found")),
            Err(e) => Err(cache_error_to_status(e)),
        }
    }

    async fn update_action_result(
        &self,
        request: Request<UpdateActionResultRequest>,
    ) -> Result<Response<ActionResult>, Status> {
        let req = request.into_inner();
        let digest = req
            .action_digest
            .ok_or_else(|| Status::invalid_argument("missing action_digest"))?;
        let result = req
            .action_result
            .ok_or_else(|| Status::invalid_argument("missing action_result"))?;

        let mut buf = Vec::new();
        result
            .encode(&mut buf)
            .map_err(|e| Status::internal(e.to_string()))?;
        let size = buf.len() as i64;
        let reader = std::io::Cursor::new(buf);

        self.backend
            .put(EntryKind::AC, &digest.hash, size, Box::new(reader))
            .await
            .map_err(cache_error_to_status)?;

        match self.backend.get(EntryKind::AC, &digest.hash, size).await {
            Ok(Some(mut reader)) => {
                let mut buf = Vec::new();
                reader
                    .read_to_end(&mut buf)
                    .await
                    .map_err(|e| Status::internal(e.to_string()))?;
                let result = ActionResult::decode(buf.as_slice())
                    .map_err(|e| Status::internal(format!("decode failed: {e}")))?;
                Ok(Response::new(result))
            }
            Ok(None) => Err(Status::internal("stored but not retrievable")),
            Err(e) => Err(cache_error_to_status(e)),
        }
    }
}

pub fn cache_error_to_status(e: CacheError) -> Status {
    match e {
        CacheError::NotFound => Status::not_found("not found"),
        CacheError::BackendUnavailable(msg) => Status::unavailable(msg),
        CacheError::TooLarge { .. } => Status::failed_precondition(e.to_string()),
        CacheError::HashMismatch { .. }
        | CacheError::InvalidDigest(_)
        | CacheError::InvalidArgument(_) => Status::invalid_argument(e.to_string()),
        _ => Status::internal(e.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        proto::reapi::{ActionResult, Digest},
        testing::InMemoryBackend,
    };
    use std::sync::Arc;
    use tonic::Code;

    fn make_digest(hash: &str, size: i64) -> Digest {
        Digest {
            hash: hash.to_string(),
            size_bytes: size,
        }
    }

    #[tokio::test]
    async fn action_cache_round_trip() {
        let backend = Arc::new(InMemoryBackend::new());
        let svc = ActionCacheService::new(backend);

        let action_digest = make_digest(&"a".repeat(64), 0);
        let result_in = ActionResult {
            exit_code: 42,
            ..Default::default()
        };

        let update_resp = svc
            .update_action_result(Request::new(UpdateActionResultRequest {
                instance_name: String::new(),
                action_digest: Some(action_digest.clone()),
                action_result: Some(result_in.clone()),
            }))
            .await
            .unwrap();
        assert_eq!(update_resp.into_inner().exit_code, 42);

        let get_resp = svc
            .get_action_result(Request::new(GetActionResultRequest {
                instance_name: String::new(),
                action_digest: Some(action_digest),
            }))
            .await
            .unwrap();
        assert_eq!(get_resp.into_inner().exit_code, 42);
    }

    /// Length-delimited field (wire type 2) with a single-byte length.
    fn ld(tag: u8, payload: &[u8]) -> Vec<u8> {
        assert!(payload.len() < 128);
        let mut v = vec![(tag << 3) | 2, payload.len() as u8];
        v.extend_from_slice(payload);
        v
    }

    fn varint_field(tag: u8, v: u8) -> Vec<u8> {
        vec![tag << 3, v]
    }

    /// Hand-encoded per the upstream remote_execution.proto field numbers. Every field the
    /// vendored subset once dropped is present, including an empty `NodeProperties`.
    fn golden_action_result() -> Vec<u8> {
        let dg = |c: u8| {
            let mut d = ld(1, &[c; 3]);
            d.extend(varint_field(2, 7));
            d
        };
        // OutputFile.node_properties is field 7 (non-empty, opaque content)
        let file = {
            let mut f = ld(1, b"a.txt");
            f.extend(ld(2, &dg(b'a')));
            f.extend(varint_field(4, 1));
            f.extend(ld(5, b"hi"));
            f.extend(ld(7, &[0x12, 0x02, 0x08, 0x01]));
            f
        };
        let dir = {
            let mut d = ld(1, b"out");
            d.extend(ld(3, &dg(b'b')));
            d.extend(varint_field(4, 1)); // is_topologically_sorted
            d.extend(ld(5, &dg(b'c'))); // root_directory_digest
            d
        };
        let symlink = |extra: Vec<u8>| {
            let mut s = ld(1, b"l");
            s.extend(ld(2, b"t"));
            s.extend(extra);
            s
        };
        let mut r = ld(2, &file);
        r.extend(ld(3, &dir));
        r.extend(varint_field(4, 3));
        r.extend(ld(9, &[0x0a, 0x01, b'w']));
        r.extend(ld(12, &symlink(ld(4, &[])))); // empty node_properties on a symlink
        r
    }

    #[test]
    fn golden_bytes_survive_decode_encode() {
        let bytes = golden_action_result();
        let decoded = ActionResult::decode(bytes.as_slice()).unwrap();
        assert_eq!(
            decoded.output_files[0]
                .node_properties
                .as_deref()
                .map(<[u8]>::len),
            Some(4)
        );
        assert!(decoded.output_directories[0].is_topologically_sorted);
        assert!(decoded.output_directories[0]
            .root_directory_digest
            .is_some());
        assert_eq!(
            decoded.output_symlinks[0].node_properties.as_deref(),
            Some(&[][..]),
            "empty NodeProperties presence is kept"
        );
        assert_eq!(decoded.encode_to_vec(), bytes);
    }

    #[test]
    fn directory_and_nodes_keep_node_properties() {
        use crate::proto::reapi::{Directory, FileNode, SymlinkNode};
        let np = |n: u8| ld(n, &[0x12, 0x00]);
        let mut file = ld(1, b"f");
        file.extend(varint_field(4, 1));
        file.extend(np(6));
        let mut sym = ld(1, b"s");
        sym.extend(ld(2, b"t"));
        sym.extend(np(4));
        let mut dir = ld(1, &file);
        dir.extend(ld(3, &sym));
        dir.extend(np(5));
        let d = Directory::decode(dir.as_slice()).unwrap();
        assert!(d.files[0].node_properties.is_some());
        assert!(d.symlinks[0].node_properties.is_some());
        assert!(d.node_properties.is_some());
        assert_eq!(d.encode_to_vec(), dir);
        let _ = (FileNode::default(), SymlinkNode::default());
    }

    #[tokio::test]
    async fn service_round_trip_is_byte_identical() {
        let svc = ActionCacheService::new(Arc::new(InMemoryBackend::new()));
        let bytes = golden_action_result();
        let ar = ActionResult::decode(bytes.as_slice()).unwrap();
        let ad = make_digest(&"c".repeat(64), 0);
        let up = svc
            .update_action_result(Request::new(UpdateActionResultRequest {
                instance_name: String::new(),
                action_digest: Some(ad.clone()),
                action_result: Some(ar),
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(up.encode_to_vec(), bytes);
        let got = svc
            .get_action_result(Request::new(GetActionResultRequest {
                instance_name: String::new(),
                action_digest: Some(ad),
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(got.encode_to_vec(), bytes);
    }

    #[tokio::test]
    async fn action_cache_miss_returns_not_found() {
        let backend = Arc::new(InMemoryBackend::new());
        let svc = ActionCacheService::new(backend);

        let err = svc
            .get_action_result(Request::new(GetActionResultRequest {
                instance_name: String::new(),
                action_digest: Some(make_digest(&"b".repeat(64), 0)),
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::NotFound);
    }

    #[test]
    // Bazel retries RESOURCE_EXHAUSTED (and UNAVAILABLE); a blob that will never fit must not be.
    fn a_blob_too_large_for_the_store_is_a_permanent_failed_precondition() {
        let s = cache_error_to_status(CacheError::TooLarge { size: 9, max: 5 });
        assert_eq!(s.code(), Code::FailedPrecondition);
    }
}
