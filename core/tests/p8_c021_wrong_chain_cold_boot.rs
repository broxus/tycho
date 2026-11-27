//! Candidate021 source-preparation harness for cold-boot chain binding.
//!
//! This is deliberately a baseline test, not a remediation.  The B-domain
//! case completes every persistence and physical-reopen observation before an
//! intentional assertion that requires rejection.  The stock RPC service
//! checks the requested key-block anchor before it can serve a mismatched
//! domain, so `AdversarialKeyIdService` changes only that protocol response;
//! the client, proof checker, starter and storage paths remain production code.
//! Invalid proof-envelope controls return a valid proof on the next request,
//! making retry telemetry and the persisted raw-proof digest the rejection
//! evidence.  No timeout is interpreted as a security result.

use std::net::Ipv4Addr;
use std::num::NonZeroU16;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use futures_util::future::{Ready, ready};
use parking_lot::Mutex;
use sha2::{Digest, Sha256};
use tycho_block_util::archive::{ArchiveData, WithArchiveData};
use tycho_block_util::block::{AlwaysInclude, BlockProofStuff, BlockStuff};
use tycho_block_util::queue::QueueDiffStuff;
use tycho_block_util::state::{MinRefMcStateTracker, ShardStateStuff};
use tycho_core::block_strider::{
    CheckProof, ColdBootType, FileZerostateProvider, ProofChecker, Starter, StarterConfig,
};
use tycho_core::blockchain_rpc::BlockchainRpcClient;
use tycho_core::global_config::ZerostateId;
use tycho_core::overlay_client::{Neighbour, PublicOverlayClient, PublicOverlayClientConfig};
use tycho_core::proto::blockchain::{KeyBlockIds, KeyBlockProof, rpc};
use tycho_core::proto::overlay as proto_overlay;
use tycho_core::storage::{CoreStorage, CoreStorageConfig, MaybeExistingHandle, NewBlockMeta};
use tycho_crypto::ed25519::{KeyPair, SecretKey};
use tycho_network::{
    Network, OverlayId, OverlayService, PublicOverlay, Response, Router, Service, ServiceRequest,
};
use tycho_storage::{StorageConfig, StorageContext};
use tycho_types::boc::{Boc, BocRepr};
use tycho_types::cell::{CellBuilder, HashBytes, Lazy};
use tycho_types::dict::Dict;
use tycho_types::merkle::{MerkleProofBuilder, MerkleUpdate};
use tycho_types::models::{
    Block, BlockExtra, BlockId, BlockInfo, BlockProof, BlockRef, BlockSignature, BlockSignatures,
    ConfigParam34, ConsensusInfo, GenesisInfo, McBlockExtra, OutMsgQueueUpdates, ShardHashes,
    ShardIdent, ShardStateUnsplit, Signature, ValidatorBaseInfo, ValidatorDescription,
    ValidatorInfo, ValidatorSet, ValueFlow,
};

const DOMAIN_A: i32 = 0x0a11_ce01;
const DOMAIN_B: i32 = 0x0b22_ce02;
const FIXTURE_TIME: u32 = 1_700_000_000;
const CHILD_GATE: &str = "TYCHO_P8_C021_REOPEN_CHILD";
const CHILD_STORAGE: &str = "TYCHO_P8_C021_STORAGE";
const CHILD_ZEROSTATE: &str = "TYCHO_P8_C021_ZEROSTATE";
const CHILD_TARGET: &str = "TYCHO_P8_C021_TARGET";
const CHILD_PROOF_SHA256: &str = "TYCHO_P8_C021_PROOF_SHA256";
const CHILD_TARGET_PRESENT: &str = "TYCHO_P8_C021_TARGET_PRESENT";

#[derive(Clone)]
struct StateFixture {
    bytes: Bytes,
    id: ZerostateId,
    state: ShardStateStuff,
    config: tycho_types::models::BlockchainConfig,
    gen_utime: u32,
}

#[derive(Clone)]
struct ProofFixture {
    proof: BlockProofStuff,
    bytes: Bytes,
    block_bytes: Bytes,
    queue_diff_bytes: Bytes,
}

impl ProofFixture {
    fn id(&self) -> BlockId {
        *self.proof.id()
    }

    fn sha256(&self) -> String {
        sha256_hex(&self.bytes)
    }
}

#[derive(Default)]
struct WireTelemetry {
    key_id_anchors: Mutex<Vec<BlockId>>,
    anchor_requests: AtomicUsize,
    proof_requests: AtomicUsize,
}

#[derive(Clone)]
struct AdversarialKeyIdService {
    requested_anchor: BlockId,
    target: BlockId,
    sentinel: BlockId,
    target_proofs: Arc<[Bytes]>,
    sentinel_proof: Bytes,
    override_ids: Option<Arc<[BlockId]>>,
    telemetry: Arc<WireTelemetry>,
}

impl Service<ServiceRequest> for AdversarialKeyIdService {
    type QueryResponse = Response;
    type OnQueryFuture = Ready<Option<Self::QueryResponse>>;
    type OnMessageFuture = Ready<()>;

    fn on_query(&self, req: ServiceRequest) -> Self::OnQueryFuture {
        if let Ok(req) = req.parse_tl::<rpc::GetNextKeyBlockIds>() {
            self.telemetry.key_id_anchors.lock().push(req.block_id);
            let block_ids = if req.block_id == self.requested_anchor {
                let request = self
                    .telemetry
                    .anchor_requests
                    .fetch_add(1, Ordering::AcqRel);
                if let Some(ids) = &self.override_ids {
                    ids.to_vec()
                } else if request < self.target_proofs.len() {
                    vec![self.target]
                } else {
                    Vec::new()
                }
            } else if req.block_id == self.target {
                vec![self.sentinel]
            } else {
                Vec::new()
            };
            return ready(Some(Response::from_tl(proto_overlay::Response::Ok(
                KeyBlockIds {
                    block_ids,
                    incomplete: false,
                },
            ))));
        }

        if let Ok(req) = req.parse_tl::<rpc::GetKeyBlockProof>() {
            let proof = if req.block_id == self.target {
                let request = self.telemetry.proof_requests.fetch_add(1, Ordering::AcqRel);
                self.target_proofs
                    .get(request)
                    .or_else(|| self.target_proofs.last())
                    .cloned()
            } else if req.block_id == self.sentinel {
                Some(self.sentinel_proof.clone())
            } else {
                None
            };
            let response = match proof {
                Some(proof) if !proof.is_empty() => KeyBlockProof::Found { proof },
                None => KeyBlockProof::NotFound,
                Some(_) => KeyBlockProof::NotFound,
            };
            return ready(Some(Response::from_tl(proto_overlay::Response::Ok(
                response,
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

struct LoopbackRpc {
    client: BlockchainRpcClient,
    _server_network: Network,
    _client_network: Network,
    telemetry: Arc<WireTelemetry>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct DurableSnapshot {
    zerostate: Option<ZerostateId>,
    init_mc: Option<BlockId>,
    last_mc: Option<BlockId>,
    target_handle: bool,
    target_has_proof: bool,
    target_proof_sha256: Option<String>,
}

struct BootCaseResult {
    before: DurableSnapshot,
    after: DurableSnapshot,
    boot_result: Result<BlockId>,
    proof_requests: usize,
    anchors: Vec<BlockId>,
    target: ProofFixture,
    zerostate: StateFixture,
}

#[tokio::test]
async fn p8_c021_a_domain_same_authority_positive_control() -> Result<()> {
    let key_a = test_key(0x41);
    let state_a = make_zerostate(DOMAIN_A, &key_a)?;
    let target = make_key_proof(
        DOMAIN_A,
        1,
        &state_a.id.as_block_id(),
        0,
        state_a.gen_utime,
        &state_a.config,
        &key_a,
    )?;

    let result = run_boot_case("a-domain-positive", state_a, target.clone(), vec![
        target.bytes.clone(),
    ])
    .await?;
    ensure!(
        result.boot_result.as_ref().is_ok(),
        "positive control did not cold boot: {:?}",
        result.boot_result.as_ref().err()
    );
    assert_persisted_after_recovery(&result, 1)?;
    Ok(())
}

#[tokio::test]
async fn cold_boot_rejects_non_key_block_in_key_id_response() -> Result<()> {
    let signer = test_key(0x41);
    let zerostate = make_zerostate(DOMAIN_A, &signer)?;
    let ordinary_utime = ((zerostate.gen_utime >> 17) + 1) << 17;
    ensure!(
        BlockStuff::compute_is_persistent(ordinary_utime, zerostate.gen_utime),
        "test block does not cross a persistence boundary"
    );
    let ordinary = make_proof(
        DOMAIN_A,
        1,
        &zerostate.id.as_block_id(),
        0,
        ordinary_utime,
        &zerostate.config,
        &signer,
        false,
        None,
    )?;
    ensure!(
        !ordinary.proof.pre_check_block_proof()?.1.key_block,
        "test fixture is a key block"
    );
    ordinary
        .proof
        .check_with_master_state(&zerostate.state)
        .context("ordinary block proof failed its signature preflight")?;

    let temp = tempfile::tempdir()?;
    let storage = open_storage(temp.path()).await?;
    let loopback = make_loopback_rpc(
        zerostate.id.compute_public_overlay_id(),
        zerostate.id.as_block_id(),
        ordinary.id(),
        ordinary.id(),
        vec![ordinary.bytes.clone()].into(),
        ordinary.bytes.clone(),
    )
    .await?;
    let zerostate_path = write_zerostate(temp.path(), &zerostate.bytes)?;
    let starter = Starter::builder()
        .with_storage(storage.clone())
        .with_blockchain_rpc_client(loopback.client.clone())
        .with_zerostate_id(zerostate.id)
        .with_config(StarterConfig::default())
        .ignore_states(true)
        .build();
    let outcome = tokio::time::timeout(
        Duration::from_secs(8),
        starter.cold_boot(
            ColdBootType::LatestPersistent,
            Some(FileZerostateProvider(vec![zerostate_path])),
        ),
    )
    .await;
    let snapshot = snapshot(&storage, &ordinary.id()).await?;
    eprintln!("non-key cold boot: outcome={outcome:?}, snapshot={snapshot:?}");
    ensure!(
        !snapshot.target_has_proof && snapshot.init_mc == Some(zerostate.id.as_block_id()),
        "cold boot persisted a non-key block as a key block"
    );
    ensure!(
        outcome.is_ok(),
        "cold boot stalled after rejecting the proof"
    );
    Ok(())
}

#[tokio::test]
async fn cold_boot_recovers_persisted_non_key_init_block() -> Result<()> {
    let signer = test_key(0x41);
    let zerostate = make_zerostate(DOMAIN_A, &signer)?;
    let ordinary = make_proof(
        DOMAIN_A,
        1,
        &zerostate.id.as_block_id(),
        0,
        zerostate.gen_utime + 1,
        &zerostate.config,
        &signer,
        false,
        None,
    )?;
    let temp = tempfile::tempdir()?;
    let storage = open_storage(temp.path()).await?;
    storage
        .block_storage()
        .store_block_proof(
            &WithArchiveData::new(ordinary.proof.clone(), ordinary.bytes.clone()),
            MaybeExistingHandle::New(NewBlockMeta {
                is_key_block: false,
                gen_utime: zerostate.gen_utime + 1,
                ref_by_mc_seqno: 1,
            }),
        )
        .await?;
    storage.node_state().store_init_mc_block_id(&ordinary.id());
    let loopback = make_loopback_rpc(
        zerostate.id.compute_public_overlay_id(),
        zerostate.id.as_block_id(),
        ordinary.id(),
        ordinary.id(),
        Vec::new().into(),
        ordinary.bytes.clone(),
    )
    .await?;
    let zerostate_path = write_zerostate(temp.path(), &zerostate.bytes)?;
    let starter = Starter::builder()
        .with_storage(storage.clone())
        .with_blockchain_rpc_client(loopback.client)
        .with_zerostate_id(zerostate.id)
        .with_config(StarterConfig::default())
        .ignore_states(true)
        .build();
    let boot = tokio::time::timeout(
        Duration::from_secs(8),
        starter.cold_boot(
            ColdBootType::LatestPersistent,
            Some(FileZerostateProvider(vec![zerostate_path])),
        ),
    )
    .await
    .context("boot stalled on a persisted non-key init block")??;
    ensure!(
        boot == zerostate.id.as_block_id(),
        "unexpected boot anchor: {boot}"
    );
    ensure!(
        storage.node_state().load_init_mc_block_id() == Some(boot),
        "invalid init block was not replaced"
    );
    Ok(())
}

#[tokio::test]
async fn cold_boot_rejects_oversized_key_id_response() -> Result<()> {
    let signer = test_key(0x41);
    let zerostate = make_zerostate(DOMAIN_A, &signer)?;
    let target = make_key_proof(
        DOMAIN_A,
        1,
        &zerostate.id.as_block_id(),
        0,
        zerostate.gen_utime + 1,
        &zerostate.config,
        &signer,
    )?;
    let oversized: Arc<[BlockId]> = (1..=11)
        .map(|seqno| BlockId {
            seqno,
            ..target.id()
        })
        .collect::<Vec<_>>()
        .into();
    let duplicate: Arc<[BlockId]> = vec![target.id(), target.id()].into();
    for (case, ids) in [("oversized", oversized), ("duplicate", duplicate)] {
        check_invalid_key_id_response(case, &zerostate, &target, ids).await?;
    }
    Ok(())
}

async fn check_invalid_key_id_response(
    case: &str,
    zerostate: &StateFixture,
    target: &ProofFixture,
    ids: Arc<[BlockId]>,
) -> Result<()> {
    let temp = tempfile::tempdir()?;
    let storage = open_storage(temp.path()).await?;
    let loopback = make_loopback_rpc_with_ids(
        zerostate.id.compute_public_overlay_id(),
        zerostate.id.as_block_id(),
        target.id(),
        target.id(),
        vec![target.bytes.clone()].into(),
        target.bytes.clone(),
        Some(ids),
    )
    .await?;
    let zerostate_path = write_zerostate(temp.path(), &zerostate.bytes)?;
    let starter = Starter::builder()
        .with_storage(storage.clone())
        .with_blockchain_rpc_client(loopback.client)
        .with_zerostate_id(zerostate.id)
        .with_config(StarterConfig::default())
        .ignore_states(true)
        .build();
    let boot = tokio::time::timeout(
        Duration::from_secs(8),
        starter.cold_boot(
            ColdBootType::LatestPersistent,
            Some(FileZerostateProvider(vec![zerostate_path])),
        ),
    )
    .await;
    ensure!(
        boot.is_err(),
        "{case} key ID list made cold boot proceed from an old state"
    );
    ensure!(
        loopback.telemetry.anchor_requests.load(Ordering::Acquire) >= 4,
        "{case} key ID list stopped discovery after a few failures"
    );
    ensure!(
        storage
            .block_handle_storage()
            .load_handle(&target.id())
            .is_none(),
        "{case} key ID list reached proof storage"
    );
    ensure!(
        loopback.telemetry.proof_requests.load(Ordering::Acquire) == 0,
        "{case} key ID list triggered proof downloads"
    );
    Ok(())
}

#[tokio::test]
async fn cold_boot_retries_key_ids_after_unavailable_proof() -> Result<()> {
    let signer = test_key(0x41);
    let zerostate = make_zerostate(DOMAIN_A, &signer)?;
    let target = make_key_proof(
        DOMAIN_A,
        1,
        &zerostate.id.as_block_id(),
        0,
        zerostate.gen_utime,
        &zerostate.config,
        &signer,
    )?;
    let result = tokio::time::timeout(
        Duration::from_secs(8),
        run_boot_case("unavailable-proof", zerostate, target, vec![Bytes::new()]),
    )
    .await
    .context("cold boot remained stuck on an unavailable key-block proof")??;
    ensure!(
        result.boot_result.is_ok(),
        "cold boot failed instead of retrying key IDs"
    );
    ensure!(
        !result.after.target_has_proof,
        "invalid proof was persisted"
    );
    ensure!(result.proof_requests > 0, "proof request was not exercised");
    ensure!(
        result.anchors.len() > 1,
        "key block IDs were not requested again"
    );
    Ok(())
}

#[tokio::test]
async fn cold_boot_keeps_retrying_repeated_unavailable_proof() -> Result<()> {
    let signer = test_key(0x41);
    let zerostate = make_zerostate(DOMAIN_A, &signer)?;
    let target = make_key_proof(
        DOMAIN_A,
        1,
        &zerostate.id.as_block_id(),
        0,
        zerostate.gen_utime,
        &zerostate.config,
        &signer,
    )?;
    let temp = tempfile::tempdir()?;
    let storage = open_storage(temp.path()).await?;
    let loopback = make_loopback_rpc_with_ids(
        zerostate.id.compute_public_overlay_id(),
        zerostate.id.as_block_id(),
        target.id(),
        target.id(),
        vec![Bytes::new(); 100].into(),
        target.bytes.clone(),
        None,
    )
    .await?;
    let zerostate_path = write_zerostate(temp.path(), &zerostate.bytes)?;
    let starter = Starter::builder()
        .with_storage(storage.clone())
        .with_blockchain_rpc_client(loopback.client)
        .with_zerostate_id(zerostate.id)
        .with_config(StarterConfig::default())
        .ignore_states(true)
        .build();
    let boot = tokio::time::timeout(
        Duration::from_secs(8),
        starter.cold_boot(
            ColdBootType::LatestPersistent,
            Some(FileZerostateProvider(vec![zerostate_path])),
        ),
    )
    .await;
    ensure!(
        boot.is_err(),
        "cold boot proceeded from an old state after unavailable proofs"
    );
    ensure!(
        storage
            .block_handle_storage()
            .load_handle(&target.id())
            .is_none(),
        "unavailable proof was persisted"
    );
    ensure!(
        loopback.telemetry.anchor_requests.load(Ordering::Acquire) >= 3,
        "key block IDs were not retried"
    );
    Ok(())
}

#[tokio::test]
async fn next_masterchain_proof_rejects_old_validator_set_after_key_block() -> Result<()> {
    let old_signer = test_key(0x41);
    let new_signer = test_key(0x42);
    let zerostate = make_zerostate(DOMAIN_A, &old_signer)?;
    let mut rotated_config = zerostate.config.clone();
    rotated_config.set::<ConfigParam34>(&one_validator_set(&new_signer))?;
    let key_block = make_proof(
        DOMAIN_A,
        1,
        &zerostate.id.as_block_id(),
        0,
        zerostate.gen_utime + 1,
        &zerostate.config,
        &old_signer,
        true,
        Some(&rotated_config),
    )?;
    key_block
        .proof
        .check_with_master_state(&zerostate.state)
        .context("key block signed by old validators failed preflight")?;
    let forged = make_proof(
        DOMAIN_A,
        2,
        &key_block.id(),
        0,
        zerostate.gen_utime + 2,
        &zerostate.config,
        &old_signer,
        false,
        None,
    )?;
    forged
        .proof
        .check_with_master_state(&zerostate.state)
        .context("old-set proof did not pass its claimed genesis anchor")?;
    ensure!(
        forged
            .proof
            .check_with_prev_key_block_proof(&key_block.proof)
            .is_err(),
        "old-set proof unexpectedly passed the new validator set"
    );

    let temp = tempfile::tempdir()?;
    let storage = open_storage(temp.path()).await?;
    let zero_id = zerostate.id.as_block_id();
    let (zero_handle, _) =
        storage
            .block_handle_storage()
            .create_or_load_handle(&zero_id, NewBlockMeta {
                is_key_block: true,
                gen_utime: zerostate.gen_utime,
                ref_by_mc_seqno: 0,
            });
    storage
        .shard_state_storage()
        .store_state_ignore_cache(&zero_handle, &zerostate.state, Default::default())
        .await?;
    let key_block_data = BlockStuff::deserialize_checked(&key_block.id(), &key_block.block_bytes)?;
    storage
        .block_storage()
        .store_block_data(
            &key_block_data,
            &ArchiveData::New(key_block.block_bytes.clone()),
            NewBlockMeta {
                is_key_block: true,
                gen_utime: zerostate.gen_utime + 1,
                ref_by_mc_seqno: 1,
            },
        )
        .await?;
    storage
        .block_storage()
        .store_block_proof(
            &WithArchiveData::new(key_block.proof, key_block.bytes),
            MaybeExistingHandle::New(NewBlockMeta {
                is_key_block: true,
                gen_utime: zerostate.gen_utime + 1,
                ref_by_mc_seqno: 1,
            }),
        )
        .await?;

    let forged_id = forged.id();
    let forged_block = BlockStuff::deserialize_checked(&forged_id, &forged.block_bytes)?;
    let forged_proof = WithArchiveData::new(forged.proof, forged.bytes);
    let forged_diff = WithArchiveData::new(
        QueueDiffStuff::deserialize(&forged_id, &forged.queue_diff_bytes)?,
        forged.queue_diff_bytes,
    );
    let result = ProofChecker::new(storage.clone())
        .check_proof(CheckProof {
            mc_block_id: forged_block.id(),
            block: &forged_block,
            proof: &forged_proof,
            queue_diff: &forged_diff,
            store_on_success: true,
        })
        .await;
    ensure!(
        result.is_err(),
        "node admitted old-set masterchain proof after a key block"
    );
    ensure!(
        storage
            .block_handle_storage()
            .load_handle(forged_block.id())
            .is_none(),
        "node persisted the old-set proof"
    );
    Ok(())
}

#[tokio::test]
async fn masterchain_proof_uses_key_epoch_of_key_and_non_key_predecessors() -> Result<()> {
    let old_signer = test_key(0x41);
    let new_signer = test_key(0x42);
    let third_signer = test_key(0x43);
    let zerostate = make_zerostate(DOMAIN_A, &old_signer)?;
    let mut rotated_config = zerostate.config.clone();
    rotated_config.set::<ConfigParam34>(&one_validator_set(&new_signer))?;
    let mut twice_rotated_config = rotated_config.clone();
    twice_rotated_config.set::<ConfigParam34>(&one_validator_set(&third_signer))?;
    let key = make_proof(
        DOMAIN_A,
        1,
        &zerostate.id.as_block_id(),
        0,
        zerostate.gen_utime + 1,
        &zerostate.config,
        &old_signer,
        true,
        Some(&rotated_config),
    )?;
    let first = make_proof(
        DOMAIN_A,
        2,
        &key.id(),
        1,
        zerostate.gen_utime + 2,
        &rotated_config,
        &new_signer,
        false,
        None,
    )?;
    let second = make_proof(
        DOMAIN_A,
        3,
        &first.id(),
        1,
        zerostate.gen_utime + 3,
        &rotated_config,
        &new_signer,
        false,
        None,
    )?;
    let old_epoch = make_proof(
        DOMAIN_A,
        3,
        &first.id(),
        0,
        zerostate.gen_utime + 3,
        &zerostate.config,
        &old_signer,
        false,
        None,
    )?;
    let second_key = make_proof(
        DOMAIN_A,
        4,
        &second.id(),
        1,
        zerostate.gen_utime + 4,
        &rotated_config,
        &new_signer,
        true,
        Some(&twice_rotated_config),
    )?;
    let after_second_key = make_proof(
        DOMAIN_A,
        5,
        &second_key.id(),
        4,
        zerostate.gen_utime + 5,
        &twice_rotated_config,
        &third_signer,
        false,
        None,
    )?;

    let temp = tempfile::tempdir()?;
    let storage = open_storage(temp.path()).await?;
    let zero_id = zerostate.id.as_block_id();
    let (zero_handle, _) =
        storage
            .block_handle_storage()
            .create_or_load_handle(&zero_id, NewBlockMeta {
                is_key_block: true,
                gen_utime: zerostate.gen_utime,
                ref_by_mc_seqno: 0,
            });
    storage
        .shard_state_storage()
        .store_state_ignore_cache(&zero_handle, &zerostate.state, Default::default())
        .await?;
    let key_data = BlockStuff::deserialize_checked(&key.id(), &key.block_bytes)?;
    storage
        .block_storage()
        .store_block_data(
            &key_data,
            &ArchiveData::New(key.block_bytes.clone()),
            NewBlockMeta {
                is_key_block: true,
                gen_utime: zerostate.gen_utime + 1,
                ref_by_mc_seqno: 1,
            },
        )
        .await?;
    storage
        .block_storage()
        .store_block_proof(
            &WithArchiveData::new(key.proof.clone(), key.bytes.clone()),
            MaybeExistingHandle::New(NewBlockMeta {
                is_key_block: true,
                gen_utime: zerostate.gen_utime + 1,
                ref_by_mc_seqno: 1,
            }),
        )
        .await?;

    for fixture in [&first, &second] {
        check_fixture_proof(&storage, fixture, true)
            .await
            .with_context(|| format!("valid successor {} was rejected", fixture.id()))?;
    }
    ensure!(
        check_fixture_proof(&storage, &old_epoch, true)
            .await
            .is_err(),
        "old validator set was accepted after a non-key predecessor"
    );
    ensure!(
        storage
            .block_handle_storage()
            .load_handle(&old_epoch.id())
            .is_none(),
        "old-set successor was persisted"
    );
    for fixture in [&second_key, &after_second_key] {
        check_fixture_proof(&storage, fixture, true)
            .await
            .with_context(|| format!("valid successor {} was rejected", fixture.id()))?;
    }
    Ok(())
}

async fn check_fixture_proof(
    storage: &CoreStorage,
    fixture: &ProofFixture,
    store_on_success: bool,
) -> Result<()> {
    let id = fixture.id();
    let block = BlockStuff::deserialize_checked(&id, &fixture.block_bytes)?;
    let proof = WithArchiveData::new(fixture.proof.clone(), fixture.bytes.clone());
    let diff = WithArchiveData::new(
        QueueDiffStuff::deserialize(&id, &fixture.queue_diff_bytes)?,
        fixture.queue_diff_bytes.clone(),
    );
    ProofChecker::new(storage.clone())
        .check_proof(CheckProof {
            mc_block_id: block.id(),
            block: &block,
            proof: &proof,
            queue_diff: &diff,
            store_on_success,
        })
        .await?;
    Ok(())
}

#[tokio::test]
async fn p8_c021_different_domain_same_effective_authority_baseline() -> Result<()> {
    let key_a = test_key(0x41);
    let state_a = make_zerostate(DOMAIN_A, &key_a)?;
    let target_b = make_key_proof(
        DOMAIN_B,
        1,
        &state_a.id.as_block_id(),
        0,
        state_a.gen_utime,
        &state_a.config,
        &key_a,
    )?;
    let component_result = target_b.proof.check_with_master_state(&state_a.state);

    let result = run_boot_case("b-domain-same-authority", state_a, target_b.clone(), vec![
        target_b.bytes.clone(),
    ])
    .await?;

    ensure!(
        result.anchors.first() == Some(&result.zerostate.id.as_block_id()),
        "the adversarial service did not answer the exact A-domain requested anchor",
    );
    if result.after.target_has_proof {
        // Capture all durable evidence before the intentional baseline failure.
        assert_persisted_after_recovery(&result, 1)?;
        panic!(
            "baseline accepted and persisted a B-domain key proof under A-domain authority; before={:?}; after={:?}; target_proof_sha256={}",
            result.before,
            result.after,
            result.target.sha256(),
        );
    }

    ensure!(
        component_result.is_err(),
        "the master-state proof checker accepted a different global domain",
    );
    ensure!(
        result.boot_result.is_ok(),
        "cold boot did not recover after rejecting the different-domain proof: {:?}",
        result.boot_result.as_ref().err(),
    );
    ensure!(
        !result.after.target_handle,
        "different-domain proof created a durable target handle",
    );
    ensure!(
        result.proof_requests == 1,
        "different-domain proof request count mismatch: {}",
        result.proof_requests,
    );
    Ok(())
}

#[tokio::test]
async fn p8_c021_signature_envelope_negative_controls() -> Result<()> {
    let key_a = test_key(0x41);
    let key_b = test_key(0x42);

    for (name, mutation) in [
        (
            "different-authority",
            ProofMutation::DifferentAuthority(&key_b),
        ),
        ("bad-signature", ProofMutation::BadSignature),
        (
            "wrong-subset-short-hash",
            ProofMutation::WrongSubsetShortHash,
        ),
    ] {
        let state_a = make_zerostate(DOMAIN_A, &key_a)?;
        let target = make_key_proof(
            DOMAIN_A,
            1,
            &state_a.id.as_block_id(),
            0,
            state_a.gen_utime,
            &state_a.config,
            &key_a,
        )?;
        let invalid = mutate_proof(&target, mutation)?;
        ensure!(
            invalid != target.bytes,
            "{name} mutation did not alter proof bytes"
        );
        let invalid_proof = BlockProofStuff::deserialize(&target.id(), &invalid)?;
        ensure!(
            invalid_proof
                .check_with_master_state(&state_a.state)
                .is_err(),
            "{name} direct proof-check negative control was accepted",
        );

        let result = run_boot_case(name, state_a, target.clone(), vec![
            invalid,
            target.bytes.clone(),
        ])
        .await?;
        ensure!(result.boot_result.is_ok(), "{name} recovery boot failed");
        assert_persisted_after_recovery(&result, 2)
            .with_context(|| format!("{name} control did not reject-then-recover"))?;
    }

    Ok(())
}

#[tokio::test]
async fn p8_c021_wrong_state_root_control() -> Result<()> {
    let key_a = test_key(0x41);
    let mut state_a = make_zerostate(DOMAIN_A, &key_a)?;
    let target = make_key_proof(
        DOMAIN_A,
        1,
        &state_a.id.as_block_id(),
        0,
        state_a.gen_utime,
        &state_a.config,
        &key_a,
    )?;
    state_a.id.root_hash.0[0] ^= 1;

    let result = run_boot_case("wrong-state-root", state_a, target, Vec::new()).await?;
    ensure!(result.boot_result.is_err(), "wrong state root was accepted");
    ensure!(
        result.proof_requests == 0,
        "wrong-root control reached key-proof RPC"
    );
    ensure!(
        !result.after.target_has_proof,
        "wrong-root control persisted target proof"
    );
    Ok(())
}

#[test]
fn p8_c021_parent_identity_diagnostics() -> Result<()> {
    let key_a = test_key(0x41);
    let state_a = make_zerostate(DOMAIN_A, &key_a)?;

    let mut different_parent = state_a.id.as_block_id();
    different_parent.root_hash.0[0] ^= 1;
    different_parent.file_hash.0[0] ^= 1;
    let same_domain_different_parent = make_key_proof(
        DOMAIN_A,
        1,
        &different_parent,
        0,
        state_a.gen_utime + 1,
        &state_a.config,
        &key_a,
    )?;
    ensure!(
        same_domain_different_parent
            .proof
            .check_with_master_state(&state_a.state)
            .is_ok(),
        "same-domain/different-parent diagnostic is not representable on this source",
    );

    let anchor = make_key_proof(
        DOMAIN_A,
        1,
        &state_a.id.as_block_id(),
        0,
        state_a.gen_utime + 1,
        &state_a.config,
        &key_a,
    )?;
    let mut alternate_full_id = anchor.id();
    alternate_full_id.root_hash.0[0] ^= 1;
    alternate_full_id.file_hash.0[0] ^= 1;
    let next = make_key_proof(
        DOMAIN_A,
        2,
        &alternate_full_id,
        1,
        state_a.gen_utime + 2,
        &state_a.config,
        &key_a,
    )?;
    ensure!(
        next.proof
            .check_with_prev_key_block_proof(&anchor.proof)
            .is_ok(),
        "different previous-key full-ID diagnostic is not representable on this source",
    );

    let wrong_seqno = make_key_proof(
        DOMAIN_A,
        2,
        &alternate_full_id,
        2,
        state_a.gen_utime + 2,
        &state_a.config,
        &key_a,
    )?;
    ensure!(
        wrong_seqno
            .proof
            .check_with_prev_key_block_proof(&anchor.proof)
            .is_err(),
        "previous-key seqno negative control was accepted",
    );

    eprintln!(
        "P8-C021 parent diagnostics: configured_zerostate={}, served_parent={}, checked_anchor={}, embedded_previous_key={}",
        state_a.id.as_block_id(),
        different_parent,
        anchor.id(),
        alternate_full_id,
    );
    Ok(())
}

#[test]
fn p8_c021_previous_key_domain_binding_regression() -> Result<()> {
    let key_a = test_key(0x41);
    let state_a = make_zerostate(DOMAIN_A, &key_a)?;
    let anchor_a = make_key_proof(
        DOMAIN_A,
        1,
        &state_a.id.as_block_id(),
        0,
        state_a.gen_utime + 1,
        &state_a.config,
        &key_a,
    )?;
    let next_b = make_key_proof(
        DOMAIN_B,
        2,
        &anchor_a.id(),
        1,
        state_a.gen_utime + 2,
        &state_a.config,
        &key_a,
    )?;

    ensure!(
        next_b
            .proof
            .check_with_prev_key_block_proof(&anchor_a.proof)
            .is_err(),
        "the previous-key proof checker accepted a different global domain",
    );
    Ok(())
}

#[test]
fn p8_c021_wrong_chain_cold_boot_child_reopen() -> Result<()> {
    if std::env::var_os(CHILD_GATE).is_none() {
        return Ok(());
    }

    let storage_path = required_env(CHILD_STORAGE)?;
    let zerostate: BlockId = required_env(CHILD_ZEROSTATE)?.parse()?;
    let target: BlockId = required_env(CHILD_TARGET)?.parse()?;
    let expected_present = required_env(CHILD_TARGET_PRESENT)? == "1";
    let expected_proof_sha256 = required_env(CHILD_PROOF_SHA256)?;

    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async move {
            let storage = open_storage(Path::new(&storage_path)).await?;
            let node_state = storage.node_state();
            let handle = storage.block_handle_storage().load_handle(&target);

            if expected_present {
                ensure!(
                    node_state.load_zerostate_id().map(|id| id.as_block_id()) == Some(zerostate),
                    "physical reopen changed the stored zerostate identity",
                );
                ensure!(
                    node_state.load_init_mc_block_id() == Some(zerostate),
                    "physical reopen changed init_mc_block_id",
                );
                ensure!(
                    node_state.load_last_mc_block_id() == Some(zerostate),
                    "physical reopen changed last_mc_block_id",
                );
                let handle = handle.context("physical reopen lost target handle")?;
                ensure!(handle.has_proof(), "physical reopen lost target proof flag");
                let raw = storage.block_storage().load_block_proof_raw(&handle).await?;
                ensure!(
                    sha256_hex(raw.as_ref()) == expected_proof_sha256,
                    "physical reopen target proof fingerprint mismatch",
                );
            } else {
                ensure!(
                    handle.as_ref().is_none_or(|handle| !handle.has_proof()),
                    "physical reopen found a target proof after a rejecting control",
                );
            }

            eprintln!(
                "P8-C021 physical reopen: zerostate={zerostate}, target={target}, present={expected_present}, proof_sha256={expected_proof_sha256}",
            );
            Ok::<_, anyhow::Error>(())
        })
}

async fn run_boot_case(
    name: &str,
    zerostate: StateFixture,
    target: ProofFixture,
    target_proofs: Vec<Bytes>,
) -> Result<BootCaseResult> {
    let temp = tempfile::Builder::new()
        .prefix(&format!("p8-c021-{name}-"))
        .tempdir()?;
    let storage = open_storage(temp.path()).await?;
    let before = snapshot(&storage, &target.id()).await?;
    ensure!(!before.target_handle, "case started with a target handle");
    ensure!(
        before.zerostate.is_none(),
        "case started with a stored zerostate"
    );

    let sentinel_key = test_key(0x41);
    let sentinel = make_key_proof(
        target.proof.virtualize_block()?.0.global_id,
        target.id().seqno + 1,
        &target.id(),
        target.id().seqno,
        tycho_util::time::now_sec().saturating_add(24 * 3600),
        &zerostate.config,
        &sentinel_key,
    )?;
    let target_global_id = target.proof.virtualize_block()?.0.global_id;
    if target_global_id == zerostate.state.state().global_id {
        target
            .proof
            .check_with_master_state(&zerostate.state)
            .context("valid target proof failed the production master-state checker preflight")?;
    }
    sentinel
        .proof
        .check_with_prev_key_block_proof(&target.proof)
        .context("sentinel proof failed the production previous-key checker preflight")?;
    let loopback = make_loopback_rpc(
        zerostate.id.compute_public_overlay_id(),
        zerostate.id.as_block_id(),
        target.id(),
        sentinel.id(),
        target_proofs.into(),
        sentinel.bytes.clone(),
    )
    .await?;

    let zerostate_path = write_zerostate(temp.path(), &zerostate.bytes)?;
    let starter = Starter::builder()
        .with_storage(storage.clone())
        .with_blockchain_rpc_client(loopback.client.clone())
        .with_zerostate_id(zerostate.id)
        .with_config(StarterConfig::default())
        // The subject is key-proof admission and its durable handle.  Keep the
        // target in the same persistence epoch as the zerostate and skip the
        // unrelated full-state transfer after key discovery completes.
        .ignore_states(true)
        .build();
    let boot_result = starter
        .cold_boot(
            ColdBootType::LatestPersistent,
            Some(FileZerostateProvider(vec![zerostate_path])),
        )
        .await;

    let after = snapshot(&storage, &target.id()).await?;
    let proof_requests = loopback.telemetry.proof_requests.load(Ordering::Acquire);
    let anchors = loopback.telemetry.key_id_anchors.lock().clone();
    let target_present = after.target_has_proof;
    let expected_sha = if target_present {
        target.sha256()
    } else {
        String::new()
    };

    drop(starter);
    drop(loopback);
    drop(storage);
    run_reopen_child(
        temp.path(),
        &zerostate.id.as_block_id(),
        &target.id(),
        target_present,
        &expected_sha,
    )?;

    eprintln!(
        "P8-C021 case={name}: before={before:?}; after={after:?}; proof_requests={proof_requests}; anchors={anchors:?}; boot={}",
        if boot_result.is_ok() { "ok" } else { "error" },
    );

    Ok(BootCaseResult {
        before,
        after,
        boot_result,
        proof_requests,
        anchors,
        target,
        zerostate,
    })
}

fn assert_persisted_after_recovery(
    result: &BootCaseResult,
    expected_requests: usize,
) -> Result<()> {
    ensure!(
        !result.before.target_handle,
        "target existed before cold boot"
    );
    ensure!(
        result.after.target_handle,
        "target handle was not persisted"
    );
    ensure!(
        result.after.target_has_proof,
        "target proof was not persisted"
    );
    ensure!(
        result.after.target_proof_sha256.as_deref() == Some(result.target.sha256().as_str()),
        "persisted target proof differs from the valid response",
    );
    ensure!(
        result.proof_requests == expected_requests,
        "expected {expected_requests} target proof request(s), got {}",
        result.proof_requests,
    );
    Ok(())
}

async fn make_loopback_rpc(
    overlay_id: OverlayId,
    requested_anchor: BlockId,
    target: BlockId,
    sentinel: BlockId,
    target_proofs: Arc<[Bytes]>,
    sentinel_proof: Bytes,
) -> Result<LoopbackRpc> {
    make_loopback_rpc_with_ids(
        overlay_id,
        requested_anchor,
        target,
        sentinel,
        target_proofs,
        sentinel_proof,
        None,
    )
    .await
}

async fn make_loopback_rpc_with_ids(
    overlay_id: OverlayId,
    requested_anchor: BlockId,
    target: BlockId,
    sentinel: BlockId,
    target_proofs: Arc<[Bytes]>,
    sentinel_proof: Bytes,
    override_ids: Option<Arc<[BlockId]>>,
) -> Result<LoopbackRpc> {
    let telemetry = Arc::new(WireTelemetry::default());
    let service = AdversarialKeyIdService {
        requested_anchor,
        target,
        sentinel,
        target_proofs,
        sentinel_proof,
        override_ids,
        telemetry: telemetry.clone(),
    };

    let (server_network, _server_overlay) = make_network(overlay_id, service.clone())?;
    let (client_network, client_overlay) = make_network(overlay_id, service)?;
    client_network
        .connect(server_network.local_addr(), server_network.peer_id())
        .await?;

    let overlay_client = PublicOverlayClient::new(
        client_network.clone(),
        client_overlay,
        PublicOverlayClientConfig::default(),
    );
    overlay_client.neighbours().update(vec![Neighbour::new(
        *server_network.peer_id(),
        u32::MAX,
        &Duration::from_millis(1),
    )]);
    let client = BlockchainRpcClient::builder()
        .with_public_overlay_client(overlay_client)
        .build();

    Ok(LoopbackRpc {
        client,
        _server_network: server_network,
        _client_network: client_network,
        telemetry,
    })
}

fn make_network(
    overlay_id: OverlayId,
    service: AdversarialKeyIdService,
) -> Result<(Network, PublicOverlay)> {
    let key = rand::random::<SecretKey>();
    let local_id = tycho_crypto::ed25519::PublicKey::from(&key).into();
    let (_overlay_tasks, overlay_service) = OverlayService::builder(local_id).build();
    let public_overlay = PublicOverlay::builder(overlay_id).build(service);
    ensure!(
        overlay_service.add_public_overlay(&public_overlay),
        "failed to register test public overlay",
    );
    let network = Network::builder().with_private_key(key.to_bytes()).build(
        (Ipv4Addr::LOCALHOST, 0),
        Router::builder().route(overlay_service).build(),
    )?;
    Ok((network, public_overlay))
}

async fn open_storage(path: &Path) -> Result<CoreStorage> {
    let context = StorageContext::new(StorageConfig::new_potato(path)).await?;
    CoreStorage::open(context, CoreStorageConfig::new_potato()).await
}

async fn snapshot(storage: &CoreStorage, target: &BlockId) -> Result<DurableSnapshot> {
    let handle = storage.block_handle_storage().load_handle(target);
    let target_has_proof = handle.as_ref().is_some_and(|handle| handle.has_proof());
    let target_proof_sha256 = match handle.as_ref().filter(|handle| handle.has_proof()) {
        Some(handle) => {
            let raw = storage.block_storage().load_block_proof_raw(handle).await?;
            Some(sha256_hex(raw.as_ref()))
        }
        None => None,
    };
    let node_state = storage.node_state();
    Ok(DurableSnapshot {
        zerostate: node_state.load_zerostate_id(),
        init_mc: node_state.load_init_mc_block_id(),
        last_mc: node_state.load_last_mc_block_id(),
        target_handle: handle.is_some(),
        target_has_proof,
        target_proof_sha256,
    })
}

fn make_zerostate(global_id: i32, key: &KeyPair) -> Result<StateFixture> {
    let mut state = BocRepr::decode::<ShardStateUnsplit, _>(include_bytes!("data/zerostate.boc"))?;
    state.gen_utime = FIXTURE_TIME;
    let mut extra = state
        .load_custom()?
        .context("fixture zerostate has no masterchain extra")?;
    let validator_set = one_validator_set(key);
    extra.config.set::<ConfigParam34>(&validator_set)?;
    let shuffle = extra.config.get_collation_config()?.shuffle_mc_validators;
    let (_, validator_list_hash_short) = validator_set
        .compute_mc_subset_indexed(0, shuffle)
        .context("failed to compute one-validator masterchain subset")?;
    extra.shards = ShardHashes::default();
    extra.validator_info = ValidatorInfo {
        validator_list_hash_short,
        catchain_seqno: 0,
        nx_cc_updated: true,
    };
    extra.consensus_info = ConsensusInfo {
        vset_switch_round: 0,
        prev_vset_switch_round: 0,
        genesis_info: GenesisInfo {
            start_round: 0,
            genesis_millis: u64::from(state.gen_utime) * 1000,
        },
        prev_shuffle_mc_validators: shuffle,
    };
    state.global_id = global_id;
    extra.config.set_global_id(global_id)?;
    state.custom = Some(Lazy::new(&extra)?);

    let gen_utime = state.gen_utime;
    let config = extra.config;
    let root = CellBuilder::build_from(&state)?;
    let bytes = Bytes::from(Boc::encode(&root));
    let id = ZerostateId {
        seqno: state.seqno,
        root_hash: *root.repr_hash(),
        file_hash: Boc::file_hash_blake(&bytes),
    };
    let state = ShardStateStuff::from_root(
        &id.as_block_id(),
        root,
        MinRefMcStateTracker::new().insert_untracked(),
    )?;

    Ok(StateFixture {
        bytes,
        id,
        state,
        config,
        gen_utime,
    })
}

fn make_key_proof(
    global_id: i32,
    seqno: u32,
    previous_full_id: &BlockId,
    prev_key_block_seqno: u32,
    gen_utime: u32,
    config: &tycho_types::models::BlockchainConfig,
    signer: &KeyPair,
) -> Result<ProofFixture> {
    make_proof(
        global_id,
        seqno,
        previous_full_id,
        prev_key_block_seqno,
        gen_utime,
        config,
        signer,
        true,
        None,
    )
}

fn make_proof(
    global_id: i32,
    seqno: u32,
    previous_full_id: &BlockId,
    prev_key_block_seqno: u32,
    gen_utime: u32,
    config: &tycho_types::models::BlockchainConfig,
    signer: &KeyPair,
    key_block: bool,
    next_config: Option<&tycho_types::models::BlockchainConfig>,
) -> Result<ProofFixture> {
    let mut proof_config = config.clone();
    proof_config.set_global_id(global_id)?;
    let validator_set = proof_config.get_current_validator_set()?;
    let shuffle = proof_config.get_collation_config()?.shuffle_mc_validators;
    let (_, validator_list_hash_short) = validator_set
        .compute_mc_subset_indexed(0, shuffle)
        .context("failed to compute proof validator subset")?;

    let mut info = BlockInfo {
        shard: ShardIdent::MASTERCHAIN,
        seqno,
        key_block,
        gen_utime,
        min_ref_mc_seqno: previous_full_id.seqno,
        prev_key_block_seqno,
        gen_validator_list_hash_short: validator_list_hash_short,
        gen_catchain_seqno: 0,
        ..Default::default()
    };
    info.set_prev_ref_single(&BlockRef {
        end_lt: 0,
        seqno: previous_full_id.seqno,
        root_hash: previous_full_id.root_hash,
        file_hash: previous_full_id.file_hash,
    });
    let extra = BlockExtra {
        custom: Some(Lazy::new(&McBlockExtra {
            config: Some(next_config.cloned().unwrap_or(proof_config)),
            ..Default::default()
        })?),
        ..Default::default()
    };
    let queue_diff =
        QueueDiffStuff::builder(ShardIdent::MASTERCHAIN, seqno, &HashBytes::ZERO).serialize();
    let queue_diff_hash = *queue_diff.hash();
    let block = Block {
        global_id,
        info: Lazy::new(&info)?,
        value_flow: Lazy::new(&ValueFlow::default())?,
        state_update: Lazy::new(&MerkleUpdate::default())?,
        out_msg_queue_updates: OutMsgQueueUpdates {
            diff_hash: queue_diff_hash,
            tail_len: 0,
        },
        extra: Lazy::new(&extra)?,
    };
    let root = CellBuilder::build_from(block)?;
    let block_boc = Boc::encode(&root);
    let id = BlockId {
        shard: ShardIdent::MASTERCHAIN,
        seqno,
        root_hash: *root.repr_hash(),
        file_hash: Boc::file_hash_blake(&block_boc),
    };
    let queue_diff_bytes = Bytes::from(queue_diff.build(&id).as_new_archive_data()?.to_vec());
    let merkle = MerkleProofBuilder::new(root.as_ref(), AlwaysInclude).build()?;
    let mut signatures = Dict::new();
    signatures.set(0u16, block_signature(signer, &id))?;
    let proof = BlockProofStuff::from_proof(Box::new(BlockProof {
        proof_for: id,
        root: CellBuilder::build_from(merkle)?,
        signatures: Some(BlockSignatures {
            validator_info: ValidatorBaseInfo {
                validator_list_hash_short,
                catchain_seqno: 0,
            },
            consensus_info: ConsensusInfo {
                vset_switch_round: 0,
                prev_vset_switch_round: 0,
                genesis_info: if key_block {
                    GenesisInfo::default()
                } else {
                    GenesisInfo {
                        start_round: 0,
                        genesis_millis: (FIXTURE_TIME as u64) * 1000,
                    }
                },
                prev_shuffle_mc_validators: shuffle,
            },
            signature_count: 1,
            total_weight: 1,
            signatures,
        }),
    }));
    let bytes = Bytes::from(BocRepr::encode(proof.proof())?);
    let proof = BlockProofStuff::deserialize(&id, &bytes)?;
    Ok(ProofFixture {
        proof,
        bytes,
        block_bytes: Bytes::from(block_boc),
        queue_diff_bytes,
    })
}

enum ProofMutation<'a> {
    DifferentAuthority(&'a KeyPair),
    BadSignature,
    WrongSubsetShortHash,
}

fn mutate_proof(fixture: &ProofFixture, mutation: ProofMutation<'_>) -> Result<Bytes> {
    let mut proof = fixture.proof.proof().clone();
    let signatures = proof
        .signatures
        .as_mut()
        .context("fixture proof has no signatures")?;
    match mutation {
        ProofMutation::DifferentAuthority(key) => {
            signatures
                .signatures
                .set(0, block_signature(key, fixture.proof.id()))?;
        }
        ProofMutation::BadSignature => {
            let mut signature = signatures
                .signatures
                .get(0u16)?
                .context("fixture proof has no first signature")?;
            signature.signature.0[0] ^= 1;
            signatures.signatures.set(0, signature)?;
        }
        ProofMutation::WrongSubsetShortHash => {
            signatures.validator_info.validator_list_hash_short ^= 1;
        }
    }
    Ok(Bytes::from(BocRepr::encode(&proof)?))
}

fn block_signature(key: &KeyPair, id: &BlockId) -> BlockSignature {
    BlockSignature {
        node_id_short: tl_proto::hash(tycho_crypto::tl::PublicKey::Ed25519 {
            key: key.public_key.as_bytes(),
        })
        .into(),
        signature: Signature(key.sign_raw(&Block::build_data_for_sign(id))),
    }
}

fn one_validator_set(key: &KeyPair) -> ValidatorSet {
    ValidatorSet {
        utime_since: 0,
        utime_until: u32::MAX,
        main: NonZeroU16::new(1).unwrap(),
        total_weight: 1,
        list: vec![ValidatorDescription {
            public_key: HashBytes(key.public_key.to_bytes()),
            weight: 1,
            adnl_addr: None,
            mc_seqno_since: 0,
            prev_total_weight: 0,
        }],
    }
}

fn test_key(byte: u8) -> KeyPair {
    KeyPair::from(&SecretKey::from_bytes([byte; 32]))
}

fn write_zerostate(root: &Path, bytes: &[u8]) -> Result<PathBuf> {
    let path = root.join("zerostate.boc");
    std::fs::write(&path, bytes)?;
    Ok(path)
}

fn run_reopen_child(
    storage: &Path,
    zerostate: &BlockId,
    target: &BlockId,
    target_present: bool,
    proof_sha256: &str,
) -> Result<()> {
    let output = Command::new(std::env::current_exe()?)
        .arg("--exact")
        .arg("p8_c021_wrong_chain_cold_boot_child_reopen")
        .arg("--nocapture")
        .arg("--test-threads=1")
        .env(CHILD_GATE, "1")
        .env(CHILD_STORAGE, storage)
        .env(CHILD_ZEROSTATE, zerostate.to_string())
        .env(CHILD_TARGET, target.to_string())
        .env(CHILD_TARGET_PRESENT, if target_present { "1" } else { "0" })
        .env(CHILD_PROOF_SHA256, proof_sha256)
        .output()?;
    ensure!(
        output.status.success(),
        "physical reopen child failed: status={}; stdout={}; stderr={}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    Ok(())
}

fn required_env(name: &str) -> Result<String> {
    std::env::var(name).with_context(|| format!("missing child environment variable {name}"))
}

fn sha256_hex(data: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let digest = Sha256::digest(data);
    let mut result = String::with_capacity(digest.len() * 2);
    for byte in digest {
        result.push(HEX[(byte >> 4) as usize] as char);
        result.push(HEX[(byte & 0x0f) as usize] as char);
    }
    result
}
