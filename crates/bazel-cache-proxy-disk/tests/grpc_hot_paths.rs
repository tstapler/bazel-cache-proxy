//! Timed hot-path checks for the gRPC CAS/ByteStream services over a real `DiskBackend`.
//!
//! Run: `cargo test --release -p bazel-cache-proxy-disk --test grpc_hot_paths -- --ignored --nocapture`
//! Each case prints `bench <name>: <ms> ms`; the correctness assertions run in plain `cargo test`
//! through the small variants.

use bazel_cache_proxy_core::grpc::bytestream::ByteStreamService;
use bazel_cache_proxy_core::grpc::cas::CasService;
use bazel_cache_proxy_core::proto::bytestream::{byte_stream_server::ByteStream, ReadRequest};
use bazel_cache_proxy_core::proto::reapi::{
    batch_update_blobs_request, content_addressable_storage_server::ContentAddressableStorage,
    BatchReadBlobsRequest, BatchUpdateBlobsRequest, Digest, FindMissingBlobsRequest,
};
use bazel_cache_proxy_disk::DiskBackend;
use sha2::{Digest as _, Sha256};
use std::sync::Arc;
use std::time::Instant;
use tokio_stream::StreamExt;
use tonic::Request;

fn blobs(n: usize, size: usize) -> Vec<(Digest, Vec<u8>)> {
    (0..n)
        .map(|i| {
            let mut data = vec![(i % 251) as u8; size];
            data[..8].copy_from_slice(&(i as u64).to_le_bytes());
            let d = Digest {
                hash: format!("{:x}", Sha256::digest(&data)),
                size_bytes: size as i64,
            };
            (d, data)
        })
        .collect()
}

async fn run(n: usize, size: usize, report: bool) {
    let dir = tempfile::tempdir().unwrap();
    let backend = Arc::new(
        DiskBackend::new(dir.path().to_path_buf(), 1 << 32)
            .await
            .unwrap(),
    );
    let cas = CasService::new(backend.clone());
    let bs = ByteStreamService::new(backend);
    let set = blobs(n, size);

    let t = Instant::now();
    let resp = cas
        .batch_update_blobs(Request::new(BatchUpdateBlobsRequest {
            instance_name: String::new(),
            requests: set
                .iter()
                .map(|(d, data)| batch_update_blobs_request::Request {
                    digest: Some(d.clone()),
                    data: data.clone(),
                })
                .collect(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(resp.responses.iter().all(|r| r.status_code == 0));
    let update = t.elapsed();

    // Half present, half absent.
    let absent = blobs(n, size + 1);
    let query: Vec<Digest> = set
        .iter()
        .map(|(d, _)| d.clone())
        .chain(absent.iter().map(|(d, _)| d.clone()))
        .collect();
    let t = Instant::now();
    let missing = cas
        .find_missing_blobs(Request::new(FindMissingBlobsRequest {
            instance_name: String::new(),
            blob_digests: query,
        }))
        .await
        .unwrap()
        .into_inner();
    let find = t.elapsed();
    assert_eq!(missing.missing_blob_digests.len(), n);

    let t = Instant::now();
    let read = cas
        .batch_read_blobs(Request::new(BatchReadBlobsRequest {
            instance_name: String::new(),
            digests: set.iter().map(|(d, _)| d.clone()).collect(),
        }))
        .await
        .unwrap()
        .into_inner();
    let batch_read = t.elapsed();
    assert_eq!(read.responses.len(), n);
    assert!(read.responses.iter().all(|r| r.status_code == 0));
    for r in &read.responses {
        let want = set
            .iter()
            .find(|(d, _)| Some(d) == r.digest.as_ref())
            .unwrap();
        assert_eq!(r.data, want.1);
    }

    let t = Instant::now();
    for (d, data) in &set {
        let mut s = bs
            .read(Request::new(ReadRequest {
                resource_name: format!("blobs/{}/{}", d.hash, d.size_bytes),
                read_offset: 0,
                read_limit: 0,
            }))
            .await
            .unwrap()
            .into_inner();
        let mut got = Vec::new();
        while let Some(c) = s.next().await {
            got.extend(c.unwrap().data);
        }
        assert_eq!(&got, data);
    }
    let stream_read = t.elapsed();

    if report {
        let ms = |d: std::time::Duration| d.as_secs_f64() * 1000.0;
        println!(
            "bench n={n} size={size}: batch_update {:.1} ms, find_missing({}) {:.1} ms, batch_read {:.1} ms, bytestream_read {:.1} ms",
            ms(update),
            n * 2,
            ms(find),
            ms(batch_read),
            ms(stream_read)
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grpc_services_round_trip_over_disk() {
    run(50, 2048, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "timing benchmark; run with --release --ignored --nocapture"]
async fn bench_small_blobs() {
    run(4000, 2048, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "timing benchmark; run with --release --ignored --nocapture"]
async fn bench_medium_blobs() {
    run(400, 256 * 1024, true).await;
}
