use std::alloc::{GlobalAlloc, Layout, System};
use std::net::Ipv4Addr;
use std::num::{NonZeroU32, NonZeroU64};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::Result;
use bytes::Bytes;
use bytesize::ByteSize;
use futures_util::future::{Ready, ready};
use tycho_core::blockchain_rpc::{BlockchainRpcClient, BlockchainRpcClientConfig, DataRequirement};
use tycho_core::overlay_client::{Neighbour, PublicOverlayClient, PublicOverlayClientConfig};
use tycho_core::proto::blockchain::{ArchiveInfo, BlockData, BlockFull, PersistentStateInfo, rpc};
use tycho_core::proto::overlay as proto_overlay;
use tycho_core::storage::PersistentStateKind;
use tycho_crypto::ed25519;
use tycho_network::{
    Network, OverlayId, OverlayService, PublicOverlay, Response, Router, Service, ServiceRequest,
};
use tycho_types::models::BlockId;
use tycho_util::compression::zstd_compress_simple;

const TEST_OVERLAY: OverlayId = OverlayId([0x72; 32]);
const MALICIOUS_CHUNK_SIZE: u32 = 256 * 1024 * 1024;
const MAX_EXPECTED_SINGLE_ALLOCATION: usize = 32 * 1024 * 1024;
const DECOMPRESSION_BOMB_SIZE: usize = 16 * 1024 * 1024 + 1;
const BLOCK_FIXTURE_SIZE: usize = 8_527_872;

static TRACK_ALLOCATIONS: AtomicBool = AtomicBool::new(false);
static MAX_ALLOCATION: AtomicUsize = AtomicUsize::new(0);
static TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

struct TrackingAllocator;

fn record_allocation(size: usize) {
    if TRACK_ALLOCATIONS.load(Ordering::Relaxed) {
        MAX_ALLOCATION.fetch_max(size, Ordering::Relaxed);
    }
}

unsafe impl GlobalAlloc for TrackingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        record_allocation(layout.size());
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        record_allocation(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        record_allocation(new_size);
        unsafe { System.realloc(ptr, layout, new_size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static GLOBAL_ALLOCATOR: TrackingAllocator = TrackingAllocator;

#[derive(Clone)]
struct AdversarialBlockService {
    compressed: Bytes,
    chunk_size: NonZeroU32,
    advertised_block_size: Option<NonZeroU32>,
    advertised_download_size: NonZeroU64,
}

impl Service<ServiceRequest> for AdversarialBlockService {
    type QueryResponse = Response;
    type OnQueryFuture = Ready<Option<Self::QueryResponse>>;
    type OnMessageFuture = Ready<()>;

    fn on_query(&self, req: ServiceRequest) -> Self::OnQueryFuture {
        if let Ok(rpc::GetBlockFull { block_id }) = req.parse_tl::<rpc::GetBlockFull>() {
            let compressed_len = NonZeroU32::new(self.compressed.len() as u32).unwrap();

            return ready(Some(Response::from_tl(proto_overlay::Response::Ok(
                BlockFull::Found {
                    block_id,
                    block: BlockData {
                        data: self.compressed.clone(),
                        size: self.advertised_block_size.unwrap_or(compressed_len),
                        chunk_size: self.chunk_size,
                    },
                    proof: Bytes::new(),
                    queue_diff: Bytes::new(),
                },
            ))));
        }

        if req.parse_tl::<rpc::GetPersistentShardStateInfo>().is_ok()
            || req.parse_tl::<rpc::GetPersistentQueueStateInfo>().is_ok()
        {
            return ready(Some(Response::from_tl(proto_overlay::Response::Ok(
                PersistentStateInfo::Found {
                    size: self.advertised_download_size,
                    chunk_size: self.chunk_size,
                },
            ))));
        }

        if req.parse_tl::<rpc::GetArchiveInfo>().is_ok() {
            return ready(Some(Response::from_tl(proto_overlay::Response::Ok(
                ArchiveInfo::Found {
                    id: 0,
                    size: self.advertised_download_size,
                    chunk_size: self.chunk_size,
                },
            ))));
        }

        if req.parse_tl::<proto_overlay::Ping>().is_ok() {
            return ready(Some(Response::from_tl(proto_overlay::Pong)));
        }

        ready(None)
    }

    fn on_message(&self, _req: ServiceRequest) -> Self::OnMessageFuture {
        ready(())
    }
}

fn make_node(service: AdversarialBlockService) -> Result<(Network, PublicOverlay)> {
    let key = rand::random::<ed25519::SecretKey>();
    let local_id = ed25519::PublicKey::from(&key).into();
    let (_overlay_tasks, overlay_service) = OverlayService::builder(local_id).build();
    let public_overlay = PublicOverlay::builder(TEST_OVERLAY).build(service);
    assert!(overlay_service.add_public_overlay(&public_overlay));

    let network = Network::builder().with_private_key(key.to_bytes()).build(
        (Ipv4Addr::LOCALHOST, 0),
        Router::builder().route(overlay_service).build(),
    )?;

    Ok((network, public_overlay))
}

async fn make_rpc_client(
    service: AdversarialBlockService,
) -> Result<(BlockchainRpcClient, Neighbour, Network, Network)> {
    make_rpc_client_with_config(service, BlockchainRpcClientConfig::default()).await
}

async fn make_rpc_client_with_config(
    service: AdversarialBlockService,
    config: BlockchainRpcClientConfig,
) -> Result<(BlockchainRpcClient, Neighbour, Network, Network)> {
    let (server_network, _server_overlay) = make_node(service.clone())?;
    let (client_network, client_overlay) = make_node(service)?;
    client_network
        .connect(server_network.local_addr(), server_network.peer_id())
        .await?;

    let overlay_client = PublicOverlayClient::new(
        client_network.clone(),
        client_overlay,
        PublicOverlayClientConfig::default(),
    );
    let neighbour = Neighbour::new(
        *server_network.peer_id(),
        u32::MAX,
        &Duration::from_millis(1),
    );
    overlay_client.neighbours().update(vec![neighbour.clone()]);
    let rpc_client = BlockchainRpcClient::builder()
        .with_public_overlay_client(overlay_client)
        .with_config(config)
        .build();

    Ok((rpc_client, neighbour, server_network, client_network))
}

async fn run_adversarial_request(service: AdversarialBlockService) -> Result<(bool, usize, u8)> {
    run_adversarial_request_with_config(service, BlockchainRpcClientConfig::default()).await
}

async fn run_adversarial_request_with_config(
    service: AdversarialBlockService,
    config: BlockchainRpcClientConfig,
) -> Result<(bool, usize, u8)> {
    let (rpc_client, neighbour, _server_network, _client_network) =
        make_rpc_client_with_config(service, config).await?;

    MAX_ALLOCATION.store(0, Ordering::Relaxed);
    TRACK_ALLOCATIONS.store(true, Ordering::Relaxed);
    let outcome = tokio::time::timeout(
        Duration::from_secs(5),
        rpc_client.get_block_full(&BlockId::default(), DataRequirement::Required),
    )
    .await;
    TRACK_ALLOCATIONS.store(false, Ordering::Relaxed);

    let max_allocation = MAX_ALLOCATION.load(Ordering::Relaxed);
    Ok((
        matches!(outcome, Ok(Err(_))),
        max_allocation,
        neighbour.get_stats().score,
    ))
}

#[tokio::test]
async fn live_block_download_accepts_legacy_archive_sized_payload() -> Result<()> {
    let _guard = TEST_LOCK.lock().await;
    let payload = vec![0u8; BLOCK_FIXTURE_SIZE];
    let compressed = Bytes::from(zstd_compress_simple(&payload));
    assert!(compressed.len() < 1024 * 1024);
    assert!(payload.len() > compressed.len() * 10);

    let service = AdversarialBlockService {
        compressed,
        chunk_size: NonZeroU32::new(1024 * 1024).unwrap(),
        advertised_block_size: None,
        advertised_download_size: NonZeroU64::MIN,
    };
    let (rpc_client, neighbour, _server_network, _client_network) =
        make_rpc_client(service).await?;

    let result = rpc_client
        .get_block_full(&BlockId::default(), DataRequirement::Required)
        .await?;
    let block = result.data.expect("required block data must be present");
    assert_eq!(block.block_data.len(), payload.len());
    assert_eq!(block.block_data.as_ref(), payload.as_slice());
    assert_ne!(
        neighbour.get_stats().score,
        0,
        "accepted legacy-sized block response must not be punished"
    );

    Ok(())
}

#[tokio::test]
async fn live_block_download_accepts_more_than_sixteen_mib_at_default_limit() -> Result<()> {
    let _guard = TEST_LOCK.lock().await;
    let payload = vec![0u8; 20 * 1024 * 1024];
    let compressed = Bytes::from(zstd_compress_simple(&payload));
    let service = AdversarialBlockService {
        compressed,
        chunk_size: NonZeroU32::new(1024 * 1024).unwrap(),
        advertised_block_size: None,
        advertised_download_size: NonZeroU64::MIN,
    };
    let (rpc_client, _, _server_network, _client_network) = make_rpc_client(service).await?;
    let result = rpc_client
        .get_block_full(&BlockId::default(), DataRequirement::Required)
        .await?;
    assert_eq!(result.data.unwrap().block_data.as_ref(), payload.as_slice());
    Ok(())
}

#[tokio::test]
async fn live_block_download_rejects_oversized_peer_chunk_metadata_before_allocation() -> Result<()>
{
    let _guard = TEST_LOCK.lock().await;
    let service = AdversarialBlockService {
        compressed: Bytes::from(zstd_compress_simple(b"bounded allocation control")),
        chunk_size: NonZeroU32::new(MALICIOUS_CHUNK_SIZE).unwrap(),
        advertised_block_size: None,
        advertised_download_size: NonZeroU64::MIN,
    };
    let (rejected, max_allocation, score) = run_adversarial_request(service).await?;

    assert!(
        rejected,
        "untrusted chunk metadata was not rejected; max single allocation: {max_allocation} bytes"
    );
    assert!(
        max_allocation < MAX_EXPECTED_SINGLE_ALLOCATION,
        "untrusted chunk metadata caused a {max_allocation}-byte allocation"
    );
    assert!(
        score > 0,
        "local frame limit punished the peer as malicious"
    );

    Ok(())
}

#[tokio::test]
async fn live_block_download_rejects_oversized_compressed_total_before_followup_requests()
-> Result<()> {
    let _guard = TEST_LOCK.lock().await;
    let service = AdversarialBlockService {
        compressed: Bytes::from(zstd_compress_simple(b"bounded compressed block control")),
        chunk_size: NonZeroU32::new(1024 * 1024).unwrap(),
        advertised_block_size: NonZeroU32::new(129 * 1024 * 1024),
        advertised_download_size: NonZeroU64::MIN,
    };
    let (rejected, max_allocation, score) = run_adversarial_request(service).await?;

    assert!(
        rejected,
        "oversized compressed block total was not rejected"
    );
    assert!(max_allocation < MAX_EXPECTED_SINGLE_ALLOCATION);
    assert!(
        score > 0,
        "local block size policy punished the peer as malicious"
    );

    Ok(())
}

#[tokio::test]
async fn persistent_state_discovery_rejects_oversized_peer_chunk_metadata() -> Result<()> {
    let _guard = TEST_LOCK.lock().await;
    let service = AdversarialBlockService {
        compressed: Bytes::from_static(b"unused"),
        chunk_size: NonZeroU32::new(MALICIOUS_CHUNK_SIZE).unwrap(),
        advertised_block_size: None,
        advertised_download_size: NonZeroU64::MIN,
    };
    let (rpc_client, neighbour, _server_network, _client_network) =
        make_rpc_client(service).await?;

    let result = rpc_client
        .find_persistent_state(&BlockId::default(), PersistentStateKind::Shard)
        .await;
    assert!(result.is_err());
    assert!(neighbour.get_stats().score > 0);

    Ok(())
}

#[tokio::test]
async fn archive_discovery_rejects_oversized_peer_chunk_metadata() -> Result<()> {
    let _guard = TEST_LOCK.lock().await;
    let service = AdversarialBlockService {
        compressed: Bytes::from_static(b"unused"),
        chunk_size: NonZeroU32::new(MALICIOUS_CHUNK_SIZE).unwrap(),
        advertised_block_size: None,
        advertised_download_size: NonZeroU64::MIN,
    };
    let (rpc_client, neighbour, _server_network, _client_network) =
        make_rpc_client(service).await?;

    let result = rpc_client.find_archive(1).await;
    assert!(result.is_err());
    assert!(neighbour.get_stats().score > 0);

    Ok(())
}

#[tokio::test]
async fn streamed_discovery_rejects_tiny_chunks_for_large_objects() -> Result<()> {
    let _guard = TEST_LOCK.lock().await;
    let service = AdversarialBlockService {
        compressed: Bytes::from_static(b"unused"),
        chunk_size: NonZeroU32::MIN,
        advertised_block_size: None,
        advertised_download_size: NonZeroU64::new(1024 * 1024).unwrap(),
    };
    let (rpc_client, neighbour, _server_network, _client_network) =
        make_rpc_client(service).await?;

    let state = rpc_client
        .find_persistent_state(&BlockId::default(), PersistentStateKind::Shard)
        .await;
    let archive = rpc_client.find_archive(1).await;
    assert!(state.is_err(), "persistent state accepted one-byte chunks");
    assert!(archive.is_err(), "archive accepted one-byte chunks");
    assert!(neighbour.get_stats().score > 0);
    Ok(())
}

#[tokio::test]
async fn persistent_state_discovery_rejects_oversized_download_metadata() -> Result<()> {
    let _guard = TEST_LOCK.lock().await;
    let service = AdversarialBlockService {
        compressed: Bytes::from_static(b"unused"),
        chunk_size: NonZeroU32::new(1024 * 1024).unwrap(),
        advertised_block_size: None,
        advertised_download_size: NonZeroU64::new(65 * 1024 * 1024 * 1024).unwrap(),
    };
    let (rpc_client, neighbour, _server_network, _client_network) =
        make_rpc_client(service).await?;

    let result = rpc_client
        .find_persistent_state(&BlockId::default(), PersistentStateKind::Shard)
        .await;
    assert!(result.is_err());
    assert!(neighbour.get_stats().score > 0);

    Ok(())
}

#[tokio::test]
async fn archive_discovery_rejects_oversized_download_metadata() -> Result<()> {
    let _guard = TEST_LOCK.lock().await;
    let service = AdversarialBlockService {
        compressed: Bytes::from_static(b"unused"),
        chunk_size: NonZeroU32::new(1024 * 1024).unwrap(),
        advertised_block_size: None,
        advertised_download_size: NonZeroU64::new(65 * 1024 * 1024 * 1024).unwrap(),
    };
    let (rpc_client, neighbour, _server_network, _client_network) =
        make_rpc_client(service).await?;

    let result = rpc_client.find_archive(1).await;
    assert!(result.is_err());
    assert!(neighbour.get_stats().score > 0);

    Ok(())
}

#[tokio::test]
async fn live_block_download_rejects_streamed_zstd_amplification_before_large_allocation()
-> Result<()> {
    let _guard = TEST_LOCK.lock().await;
    let expanded = vec![0u8; DECOMPRESSION_BOMB_SIZE];
    let compressed = Bytes::from(zstd_compress_simple(&expanded));
    drop(expanded);
    assert!(compressed.len() < 1024 * 1024);

    let service = AdversarialBlockService {
        compressed,
        chunk_size: NonZeroU32::new(1024 * 1024).unwrap(),
        advertised_block_size: None,
        advertised_download_size: NonZeroU64::MIN,
    };
    let mut config = BlockchainRpcClientConfig::default();
    config.max_block_data_size = ByteSize::mib(16);
    let (rejected, max_allocation, score) =
        run_adversarial_request_with_config(service, config).await?;

    assert!(
        rejected,
        "streamed zstd amplification was not rejected; max single allocation: {max_allocation} bytes"
    );
    assert!(
        max_allocation < MAX_EXPECTED_SINGLE_ALLOCATION,
        "streamed zstd amplification caused a {max_allocation}-byte allocation"
    );
    assert!(
        score > 0,
        "local decompression cap punished the peer as malicious"
    );

    Ok(())
}

#[tokio::test]
async fn live_block_download_rejects_truncated_zstd_frame_at_exact_advertised_size() -> Result<()> {
    let _guard = TEST_LOCK.lock().await;
    let mut compressed = zstd_compress_simple(b"complete frame required");
    compressed.pop();
    let service = AdversarialBlockService {
        compressed: Bytes::from(compressed),
        chunk_size: NonZeroU32::new(1024 * 1024).unwrap(),
        advertised_block_size: None,
        advertised_download_size: NonZeroU64::MIN,
    };

    let (rejected, max_allocation, score) = run_adversarial_request(service).await?;
    assert!(rejected, "truncated zstd frame was accepted");
    assert!(max_allocation < MAX_EXPECTED_SINGLE_ALLOCATION);
    assert!(
        score > 0,
        "truncated zstd frame must not add a peer punishment"
    );
    Ok(())
}

#[tokio::test]
async fn live_block_download_rejects_trailing_bytes_in_the_same_chunk() -> Result<()> {
    let _guard = TEST_LOCK.lock().await;
    let mut compressed = zstd_compress_simple(b"single frame only");
    compressed.extend_from_slice(b"trailing bytes");
    let service = AdversarialBlockService {
        compressed: Bytes::from(compressed),
        chunk_size: NonZeroU32::new(1024 * 1024).unwrap(),
        advertised_block_size: None,
        advertised_download_size: NonZeroU64::MIN,
    };

    let (rejected, max_allocation, score) = run_adversarial_request(service).await?;
    assert!(rejected, "zstd frame with a same-chunk suffix was accepted");
    assert!(max_allocation < MAX_EXPECTED_SINGLE_ALLOCATION);
    assert!(
        score > 0,
        "trailing zstd bytes must not add a peer punishment"
    );
    Ok(())
}
