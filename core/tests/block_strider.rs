use std::collections::{BTreeMap, HashSet};
use std::net::Ipv4Addr;
use std::num::NonZeroU32;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result};
use bytes::Bytes;
use futures_util::StreamExt;
use futures_util::future::{Ready, ready};
use futures_util::stream::FuturesUnordered;
use tycho_block_util::block::{BlockIdExt, BlockProofStuff, BlockStuff};
use tycho_block_util::queue::QueueDiffStuff;
use tycho_core::block_strider::{
    BlockProvider, BlockProviderExt, BlockchainBlockProvider, BlockchainBlockProviderConfig,
    RetryConfig, StorageBlockProvider,
};
use tycho_core::blockchain_rpc::BlockchainRpcClient;
use tycho_core::overlay_client::{Neighbour, PublicOverlayClient, PublicOverlayClientConfig};
use tycho_core::proto::blockchain::{BlockData, BlockFull, rpc};
use tycho_core::proto::overlay as proto_overlay;
use tycho_core::storage::{BlockConnection, CoreStorage, CoreStorageConfig};
use tycho_crypto::ed25519;
use tycho_network::{
    Network, OverlayId, OverlayService, PeerId, PublicOverlay, Response, Router, Service,
    ServiceRequest,
};
use tycho_storage::StorageContext;
use tycho_types::models::BlockId;
use tycho_util::compression::zstd_compress_simple;

mod network;
mod storage;
mod utils;

const GET_BLOCK_ID_TEST_OVERLAY: OverlayId = OverlayId([0x71; 32]);

#[derive(Clone)]
struct ShardRpcFixture {
    mc_block_id: BlockId,
    block_id: BlockId,
    block_data: Bytes,
    proof_data: Bytes,
    queue_diff_data: Bytes,
}

struct MatchedShardFixtures {
    requested: ShardRpcFixture,
    substituted: ShardRpcFixture,
}

#[derive(Clone)]
struct ScriptedBlockService {
    response: ShardRpcFixture,
    requested_ids: Arc<Mutex<Vec<BlockId>>>,
}

impl Service<ServiceRequest> for ScriptedBlockService {
    type QueryResponse = Response;
    type OnQueryFuture = Ready<Option<Self::QueryResponse>>;
    type OnMessageFuture = Ready<()>;

    fn on_query(&self, req: ServiceRequest) -> Self::OnQueryFuture {
        let requested_id = req
            .parse_tl::<rpc::GetBlockFull>()
            .ok()
            .map(|request| request.block_id)
            .or_else(|| {
                req.parse_tl::<rpc::GetNextBlockFull>()
                    .ok()
                    .map(|request| request.prev_block_id)
            });
        if let Some(block_id) = requested_id {
            self.requested_ids.lock().unwrap().push(block_id);

            let compressed = Bytes::from(zstd_compress_simple(&self.response.block_data));
            let compressed_len = NonZeroU32::new(compressed.len() as u32)
                .expect("a compressed block fixture is non-empty");

            return ready(Some(Response::from_tl(proto_overlay::Response::Ok(
                BlockFull::Found {
                    block_id: self.response.block_id,
                    block: BlockData {
                        data: compressed,
                        size: compressed_len,
                        chunk_size: compressed_len,
                    },
                    proof: self.response.proof_data.clone(),
                    queue_diff: self.response.queue_diff_data.clone(),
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

struct LoopbackRpcNode {
    network: Network,
    public_overlay: PublicOverlay,
}

fn make_loopback_rpc_node(service: ScriptedBlockService) -> Result<LoopbackRpcNode> {
    let key = rand::random::<ed25519::SecretKey>();
    let local_id = ed25519::PublicKey::from(&key).into();
    let (_overlay_tasks, overlay_service) = OverlayService::builder(local_id).build();
    let public_overlay = PublicOverlay::builder(GET_BLOCK_ID_TEST_OVERLAY).build(service);
    assert!(overlay_service.add_public_overlay(&public_overlay));

    let network = Network::builder().with_private_key(key.to_bytes()).build(
        (Ipv4Addr::LOCALHOST, 0),
        Router::builder().route(overlay_service).build(),
    )?;

    Ok(LoopbackRpcNode {
        network,
        public_overlay,
    })
}

fn select_matched_shard_fixtures() -> Result<MatchedShardFixtures> {
    let mut candidates = Vec::new();
    let mut seen = HashSet::new();

    for archive_file in ["archive_1.bin", "archive_2.bin", "archive_3.bin"] {
        let archive_data = utils::read_file(archive_file)?;
        let archive = utils::parse_archive(&archive_data)
            .with_context(|| format!("failed to parse {archive_file}"))?;

        for mc_block_id in archive.mc_block_ids.values() {
            let mc_block = archive.get_block_by_id(mc_block_id)?;
            for top_block_id in mc_block.load_custom()?.shards.latest_blocks() {
                let block_id = top_block_id?;
                if block_id.seqno == 0 || !seen.insert(block_id) {
                    continue;
                }

                let Some(entry) = archive.blocks.get(&block_id) else {
                    continue;
                };
                let (Some(block_data), Some(proof_data), Some(queue_diff_data)) =
                    (&entry.block, &entry.proof, &entry.queue_diff)
                else {
                    continue;
                };

                let block = BlockStuff::deserialize_checked(&block_id, block_data)
                    .with_context(|| format!("invalid block fixture {block_id}"))?;
                let proof = BlockProofStuff::deserialize(&block_id, proof_data)
                    .with_context(|| format!("invalid proof fixture {block_id}"))?;
                let queue_diff = QueueDiffStuff::deserialize(&block_id, queue_diff_data)
                    .with_context(|| format!("invalid queue-diff fixture {block_id}"))?;

                anyhow::ensure!(
                    !block.id().is_masterchain(),
                    "expected a shard block fixture"
                );
                anyhow::ensure!(proof.is_link(), "expected a shard proof-link fixture");
                anyhow::ensure!(
                    queue_diff.block_id() == &block_id,
                    "queue-diff fixture ID mismatch"
                );

                candidates.push(ShardRpcFixture {
                    mc_block_id: *mc_block_id,
                    block_id,
                    block_data: block_data.clone(),
                    proof_data: proof_data.clone(),
                    queue_diff_data: queue_diff_data.clone(),
                });
            }
        }
    }

    let requested = candidates
        .first()
        .context("bundled archives contain no complete nonzero shard fixture")?
        .clone();
    let substituted = candidates
        .into_iter()
        .find(|item| {
            item.block_id != requested.block_id && item.block_id.shard == requested.block_id.shard
        })
        .context(
            "bundled archives contain no second complete proof-linked fixture for the same shard",
        )?;

    Ok(MatchedShardFixtures {
        requested,
        substituted,
    })
}

#[derive(Debug, PartialEq, Eq)]
struct DurableBlockFingerprint {
    handle_flags: Option<u32>,
    has_block_data: bool,
    proof_data: Option<Bytes>,
    queue_diff_data: Option<Bytes>,
    state_root: Option<tycho_types::prelude::HashBytes>,
    connections: [Option<BlockId>; 4],
    last_mc_block_id: Option<BlockId>,
    init_mc_block_id: Option<BlockId>,
}

async fn fingerprint_block(
    storage: &CoreStorage,
    block_id: &BlockId,
) -> Result<DurableBlockFingerprint> {
    let handle = storage.block_handle_storage().load_handle(block_id);
    let has_block_data = handle.as_ref().is_some_and(|handle| handle.has_data());
    let proof_data = match handle.as_ref().filter(|handle| handle.has_proof()) {
        Some(handle) => Some(storage.block_storage().load_block_proof_raw(handle).await?),
        None => None,
    };
    let queue_diff_data = match handle.as_ref().filter(|handle| handle.has_queue_diff()) {
        Some(handle) => Some(storage.block_storage().load_queue_diff_raw(handle).await?),
        None => None,
    };
    let connections = [
        BlockConnection::Prev1,
        BlockConnection::Prev2,
        BlockConnection::Next1,
        BlockConnection::Next2,
    ]
    .map(|direction| {
        storage
            .block_connection_storage()
            .load_connection(block_id, direction)
    });

    Ok(DurableBlockFingerprint {
        handle_flags: handle
            .as_ref()
            .map(|handle| handle.meta().load().flags.bits()),
        has_block_data,
        proof_data,
        queue_diff_data,
        state_root: storage
            .shard_state_storage()
            .load_state_root_hash_opt(block_id)?,
        connections,
        last_mc_block_id: storage.node_state().load_last_mc_block_id(),
        init_mc_block_id: storage.node_state().load_init_mc_block_id(),
    })
}

struct LiveProviderHarness {
    provider: BlockchainBlockProvider,
    storage: CoreStorage,
    requested_ids: Arc<Mutex<Vec<BlockId>>>,
    neighbour: Neighbour,
    _storage_dir: tempfile::TempDir,
    _server: LoopbackRpcNode,
    _client: LoopbackRpcNode,
}

async fn make_live_provider_harness(
    response: ShardRpcFixture,
    populated_storage: bool,
) -> Result<LiveProviderHarness> {
    let requested_ids = Arc::new(Mutex::new(Vec::new()));
    let service = ScriptedBlockService {
        response,
        requested_ids: requested_ids.clone(),
    };
    let server = make_loopback_rpc_node(service.clone())?;
    let client = make_loopback_rpc_node(service)?;
    client
        .network
        .connect(server.network.local_addr(), server.network.peer_id())
        .await?;

    let overlay_client = PublicOverlayClient::new(
        client.network.clone(),
        client.public_overlay.clone(),
        PublicOverlayClientConfig::default(),
    );
    let neighbour = Neighbour::new(
        *server.network.peer_id(),
        u32::MAX,
        &Duration::from_millis(1),
    );
    overlay_client.neighbours().update(vec![neighbour.clone()]);

    let rpc_client = BlockchainRpcClient::builder()
        .with_public_overlay_client(overlay_client)
        .build();
    let (storage, storage_dir) = if populated_storage {
        storage::init_storage().await?
    } else {
        let (storage_context, storage_dir) = StorageContext::new_temp().await?;
        (
            CoreStorage::open(storage_context, CoreStorageConfig::new_potato()).await?,
            storage_dir,
        )
    };
    let mut provider_config = BlockchainBlockProviderConfig::default();
    provider_config.get_block_polling_interval = Duration::from_secs(5);
    provider_config.get_next_block_polling_interval = Duration::from_secs(5);
    let provider = BlockchainBlockProvider::new(rpc_client, storage.clone(), provider_config);

    Ok(LiveProviderHarness {
        provider,
        storage,
        requested_ids,
        neighbour,
        _storage_dir: storage_dir,
        _server: server,
        _client: client,
    })
}

#[tokio::test]
async fn live_get_block_exact_id_positive_control_persists_only_requested_fixture() -> Result<()> {
    let fixtures = select_matched_shard_fixtures()?;
    let harness = make_live_provider_harness(fixtures.requested.clone(), false).await?;
    let relation = tycho_block_util::block::BlockIdRelation {
        mc_block_id: fixtures.requested.mc_block_id,
        block_id: fixtures.requested.block_id,
    };

    let requested_before =
        fingerprint_block(&harness.storage, &fixtures.requested.block_id).await?;
    let substituted_before =
        fingerprint_block(&harness.storage, &fixtures.substituted.block_id).await?;
    let returned = tokio::time::timeout(
        Duration::from_secs(5),
        harness.provider.get_block(&relation),
    )
    .await
    .context("exact-ID provider request timed out")?
    .context("exact-ID provider returned no block")??;
    let requested_after = fingerprint_block(&harness.storage, &fixtures.requested.block_id).await?;
    let substituted_after =
        fingerprint_block(&harness.storage, &fixtures.substituted.block_id).await?;

    assert_eq!(returned.id(), &fixtures.requested.block_id);
    assert!(requested_before.handle_flags.is_none());
    assert_eq!(
        requested_after.proof_data.as_deref(),
        Some(fixtures.requested.proof_data.as_ref())
    );
    assert_eq!(
        requested_after.queue_diff_data.as_deref(),
        Some(fixtures.requested.queue_diff_data.as_ref())
    );
    assert!(!requested_after.has_block_data);
    assert_eq!(substituted_after, substituted_before);
    assert_eq!(
        harness.requested_ids.lock().unwrap().as_slice(),
        &[fixtures.requested.block_id]
    );

    Ok(())
}

#[tokio::test]
async fn live_get_block_rejects_valid_substituted_id_before_persistence() -> Result<()> {
    let fixtures = select_matched_shard_fixtures()?;
    let harness = make_live_provider_harness(fixtures.substituted.clone(), false).await?;
    let relation = tycho_block_util::block::BlockIdRelation {
        mc_block_id: fixtures.requested.mc_block_id,
        block_id: fixtures.requested.block_id,
    };

    let substituted_before =
        fingerprint_block(&harness.storage, &fixtures.substituted.block_id).await?;
    let score_before = harness.neighbour.get_stats().score;
    let outcome = tokio::time::timeout(
        Duration::from_secs(3),
        harness.provider.get_block(&relation),
    )
    .await;
    let substituted_after =
        fingerprint_block(&harness.storage, &fixtures.substituted.block_id).await?;
    let score_after = harness.neighbour.get_stats().score;
    let returned_id = match outcome {
        Err(_) | Ok(None) => None,
        Ok(Some(Ok(block))) => Some(*block.id()),
        Ok(Some(Err(e))) => return Err(e),
    };

    assert_eq!(
        harness.requested_ids.lock().unwrap().first(),
        Some(&fixtures.requested.block_id),
        "the live RPC mock did not observe the requested fixture A"
    );
    assert!(
        returned_id.is_none() && score_after == 0 && substituted_after == substituted_before,
        "secure oracle failed: returned_id={returned_id:?}, neighbour_score={score_before}->{score_after}, durable_B_before={substituted_before:?}, durable_B_after={substituted_after:?}"
    );

    Ok(())
}

#[tokio::test]
async fn live_get_next_block_rejects_signed_block_with_wrong_predecessor() -> Result<()> {
    let archive = utils::parse_archive(&utils::read_file("archive_1.bin")?)?;
    let block_id = *archive
        .mc_block_ids
        .values()
        .find(|id| id.seqno > 1)
        .context("archive has no masterchain block after seqno 1")?;
    let entry = archive
        .blocks
        .get(&block_id)
        .context("masterchain entry missing")?;
    let block_data = entry.block.clone().context("block data missing")?;
    let block = BlockStuff::deserialize_checked(&block_id, &block_data)?;
    let (real_prev, _) = block.construct_prev_id()?;
    let forged_prev = BlockId {
        root_hash: Default::default(),
        ..real_prev
    };
    assert_ne!(forged_prev, real_prev);
    let fixture = ShardRpcFixture {
        mc_block_id: block_id,
        block_id,
        block_data,
        proof_data: entry.proof.clone().context("proof missing")?,
        queue_diff_data: entry.queue_diff.clone().context("queue diff missing")?,
    };
    let harness = make_live_provider_harness(fixture, true).await?;
    let score_before = harness.neighbour.get_stats().score;
    let outcome = tokio::time::timeout(
        Duration::from_secs(3),
        harness.provider.get_next_block(&forged_prev),
    )
    .await;
    let returned_id = match outcome {
        Err(_) | Ok(None) => None,
        Ok(Some(Ok(block))) => Some(*block.id()),
        Ok(Some(Err(e))) => return Err(e),
    };
    let score_after = harness.neighbour.get_stats().score;

    assert_eq!(
        harness.requested_ids.lock().unwrap().first(),
        Some(&forged_prev)
    );
    assert!(
        returned_id.is_none() && score_before > score_after,
        "accepted block {returned_id:?} whose previous reference differs from {forged_prev}"
    );
    Ok(())
}

#[tokio::test]
async fn storage_block_strider() -> anyhow::Result<()> {
    tycho_util::test::init_logger("storage_block_strider", "info");

    let (storage, _tmp_dir) = storage::init_storage().await?;

    let storage_provider = StorageBlockProvider::new(storage);

    let archive_file = "archive_1.bin";
    let archive_data = utils::read_file(archive_file)?;
    let archive = utils::parse_archive(&archive_data)
        .with_context(|| format!("Failed to parse archive {}", archive_file))?;
    for (block_id, data) in archive.blocks {
        if block_id.shard.is_masterchain() {
            let block = storage_provider
                .get_block(&block_id.relative_to_self())
                .await;
            assert!(block.is_some());

            if let Some(block) = block {
                let block = block?;
                assert_eq!(&block_id, block.id());

                let archive_block =
                    BlockStuff::deserialize_checked(&block_id, data.block.unwrap().as_ref())?;
                assert_eq!(archive_block.block(), block.block());
            }
        }
    }

    tracing::info!("done!");
    Ok(())
}

#[tokio::test]
async fn overlay_block_strider() -> anyhow::Result<()> {
    tycho_util::test::init_logger("overlay_block_strider", "info");

    #[derive(Debug, Default)]
    struct PeerState {
        knows_about: usize,
        known_by: usize,
    }

    let (storage, tmp_dir) = storage::init_storage().await?;

    const NODE_COUNT: usize = 10;
    let nodes = network::make_network(storage.clone(), NODE_COUNT);

    tracing::info!("discovering nodes");
    loop {
        tokio::time::sleep(Duration::from_secs(1)).await;

        let mut peer_states = BTreeMap::<&PeerId, PeerState>::new();

        for (i, left) in nodes.iter().enumerate() {
            for (j, right) in nodes.iter().enumerate() {
                if i == j {
                    continue;
                }

                let left_id = left.network().peer_id();
                let right_id = right.network().peer_id();

                if left.public_overlay().read_entries().contains(right_id) {
                    peer_states.entry(left_id).or_default().knows_about += 1;
                    peer_states.entry(right_id).or_default().known_by += 1;
                }
            }
        }

        tracing::info!("{peer_states:#?}");

        let total_filled = peer_states
            .values()
            .filter(|state| state.knows_about == nodes.len() - 1)
            .count();

        tracing::info!(
            "peers with filled overlay: {} / {}",
            total_filled,
            nodes.len()
        );
        if total_filled == nodes.len() {
            break;
        }
    }

    tracing::info!("resolving entries...");
    for node in &nodes {
        let resolved = FuturesUnordered::new();
        for entry in node.public_overlay().read_entries().iter() {
            let handle = entry.resolver_handle.clone();
            resolved.push(async move { handle.wait_resolved().await });
        }

        // Ensure all entries are resolved.
        resolved.collect::<Vec<_>>().await;
        tracing::info!(
            peer_id = %node.network().peer_id(),
            "all entries resolved",
        );
    }

    tracing::info!("making overlay requests...");
    let node = nodes.first().unwrap();

    let client = BlockchainRpcClient::builder()
        .with_public_overlay_client(PublicOverlayClient::new(
            node.network().clone(),
            node.public_overlay().clone(),
            PublicOverlayClientConfig::default(),
        ))
        .build();
    let provider = BlockchainBlockProvider::new(client, storage.clone(), Default::default()).retry(
        RetryConfig {
            attempts: 10,
            interval: Duration::from_millis(100),
        },
    );

    let archive_file = "archive_1.bin";
    let archive_data = utils::read_file(archive_file)?;
    let archive = utils::parse_archive(&archive_data)
        .with_context(|| format!("Failed to parse archive {}", archive_file))?;
    for block_id in archive.mc_block_ids.values() {
        let block = provider.get_block(&block_id.relative_to_self()).await;
        assert!(block.is_some());

        if let Some(block) = block {
            let block = block?;
            assert_eq!(block_id, block.id());

            let archive_block =
                BlockStuff::deserialize_checked(block_id, block.as_new_archive_data()?);
            assert_eq!(archive_block?.block(), block.block());
        }
    }

    tmp_dir.close()?;

    tracing::info!("done!");
    Ok(())
}
