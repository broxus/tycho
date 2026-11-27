use std::collections::BTreeMap;
use std::num::NonZeroU16;
use std::sync::Arc;

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use parking_lot::Mutex;
use tokio::sync::watch;
use tracing::level_filters::LevelFilter;
use tycho_block_util::archive::WithArchiveData;
use tycho_block_util::block::{BlockStuff, BlockStuffAug};
use tycho_block_util::dict::RelaxedAugDict;
use tycho_block_util::queue::{QueueDiffStuff, QueueKey, QueuePartitionIdx};
use tycho_block_util::state::{MinRefMcStateTracker, ShardStateStuff};
use tycho_core::global_config::ZerostateId;
use tycho_core::storage::{BlockHandle, LoadStateHint, NewBlockMeta, StoreStateHint};
use tycho_crypto::ed25519::{KeyPair, SecretKey};
use tycho_types::boc::Boc;
use tycho_types::cell::{Cell, CellBuilder, CellFamily, HashBytes, Lazy};
use tycho_types::merkle::MerkleUpdate;
use tycho_types::models::{
    Block, BlockExtra, BlockId, BlockIdShort, BlockInfo, BlockRef, BlockchainConfig, ConsensusInfo,
    GlobalCapabilities, GlobalCapability, IntAddr, IntMsgInfo, IntermediateAddr, McBlockExtra,
    McStateExtra, MsgEnvelope, MsgInfo, OutMsg, OutMsgDescr, OutMsgNew, OutMsgQueueUpdates,
    OwnedMessage, PrevBlockRef, ShardDescription, ShardHashes, ShardIdent, ShardStateUnsplit,
    StdAddr, ValidatorInfo, ValueFlow,
};
use tycho_util::{FastDashMap, FastHashMap, FastHashSet};

use super::{
    ActionAfterCancel, BlockSeqno, CollationManager, DetectNextCollationStepContext,
    HandledBlockFromBcCtx, ProcessMcStateUpdateMode, last_master_block_id,
};
use crate::collator::{
    CollatorStdImplFactory, ForceMasterCollation, ShardDescriptionExt as _, TestInternalMessage,
    TestMessageFactory,
};
use crate::internal_queue::types::diff::{DiffZone, QueueDiffWithMessages};
use crate::internal_queue::types::message::{EnqueuedMessage, InternalMessageValue};
use crate::internal_queue::types::router::PartitionRouter;
use crate::internal_queue::types::stats::DiffStatistics;
use crate::manager::blocks_cache::BlocksCache;
use crate::manager::msgs_queue::RestoreQueueContext;
use crate::manager::state_update_handler::GlobalCapabilitiesExt;
use crate::manager::sync::ShouldSyncToAppliedMcBlock;
use crate::manager::types::{
    BlockCacheEntryData, BlockCacheStoreResult, CandidateStatus, CollationSyncState,
    McBlockSubgraphExtract, NextCollationStep,
};
use crate::manager::{CollatedBlockInfo, CollationStatus};
use crate::mempool::MempoolAdapterStubImpl;
use crate::queue_adapter::MessageQueueAdapter;
use crate::state_node::{CollatorSyncContext, InitiatedStoreState, StateNodeAdapter};
use crate::test_utils::{create_test_queue_adapter, try_init_test_tracing};
use crate::types::processed_upto::{
    InternalsProcessedUptoStuff, Lt, ProcessedUptoInfoStuff, ProcessedUptoPartitionStuff,
    find_min_processed_to_by_shards,
};
use crate::types::{
    BlockCandidate, BlockStuffForSync, CollatorConfig, McData, ProcessedTo, ShardDescriptionShort,
    ShardDescriptionShortExt as _, ShardHashesExt, ShardIdentExt, TopBlockId, TopBlockIdUpdated,
};
use crate::validator::{
    AddSession, ValidationComplete, ValidationSessionId, ValidationStatus, Validator,
    ValidatorStdImpl,
};

#[test]
fn last_master_block_is_selected_in_all_batch_shapes() {
    let id = |seqno| BlockId {
        shard: ShardIdent::MASTERCHAIN,
        seqno,
        ..Default::default()
    };
    let k = id(10);
    for batch in [vec![k], vec![k, id(11)], vec![id(9), k, id(11)]] {
        let expected = *batch.last().unwrap();
        assert_eq!(
            last_master_block_id(batch.iter()),
            Some(expected),
            "batch={batch:?}"
        );
    }
}

#[tokio::test]
async fn locally_collated_key_block_keeps_tasks_in_received_batch() -> Result<()> {
    check_key_block_received_batches(true).await
}

#[tokio::test]
async fn received_key_block_sync_resumes_from_last_batch_state() -> Result<()> {
    check_key_block_received_batches(false).await
}

async fn check_key_block_received_batches(locally_collated: bool) -> Result<()> {
    let mut single_block_sessions = None;
    let mut single_block_collators = None;
    for batch_seqnos in [vec![2], vec![2, 3], vec![1, 2, 3]] {
        let batched = run_key_block_case(&batch_seqnos, locally_collated, false).await?;
        let sequential = run_key_block_case(&batch_seqnos, locally_collated, true).await?;
        assert_eq!(
            batched.sessions, sequential.sessions,
            "batch={batch_seqnos:?}"
        );
        assert_eq!(
            batched.collators, sequential.collators,
            "batch={batch_seqnos:?}"
        );
        assert_eq!(
            batched.delayed_mc_state_update_pending, sequential.delayed_mc_state_update_pending,
            "batch={batch_seqnos:?}"
        );
        assert_eq!(
            batched.last_processed_mc_block_id.map(|id| id.seqno),
            Some(if locally_collated {
                2
            } else {
                *batch_seqnos.last().unwrap()
            })
        );
        assert_eq!(
            sequential.last_processed_mc_block_id.map(|id| id.seqno),
            Some(2)
        );
        if let Some(expected) = &single_block_sessions {
            assert_eq!(&batched.sessions, expected, "batch={batch_seqnos:?}");
            assert_eq!(&batched.collators, single_block_collators.as_ref().unwrap());
        } else {
            single_block_sessions = Some(batched.sessions);
            single_block_collators = Some(batched.collators);
        }
    }
    Ok(())
}

#[derive(Debug)]
struct KeyBlockCaseOutcome {
    sessions: BTreeMap<ShardIdent, ValidationSessionId>,
    collators: BTreeMap<ShardIdent, super::CollatorState>,
    last_processed_mc_block_id: Option<BlockId>,
    delayed_mc_state_update_pending: bool,
}

async fn run_key_block_case(
    batch_seqnos: &[u32],
    locally_collated: bool,
    sequential: bool,
) -> Result<KeyBlockCaseOutcome> {
    let (mq_adapter, _queue_dir) = create_test_queue_adapter::<EnqueuedMessage>().await?;
    let state_adapter = Arc::new(TestStateNodeAdapter::default());
    let shard = ShardIdent::new_full(0);
    let mut blocks = TestAdapter {
        state_adapter: state_adapter.clone(),
        mq_adapter: mq_adapter.clone(),
        msgs_factory: TestMessageFactory::new(BTreeMap::new(), |info, cell| EnqueuedMessage {
            info,
            cell,
        }),
        blocks_cache: BlocksCache::new(&Default::default()),
        account_lt: 0,
        transfers_wallets: BTreeMap::new(),
        processed_to_stuff: TestProcessedToStuff::new(shard),
        last_sc_block_id: BlockId {
            shard,
            ..Default::default()
        },
        last_mc_block_id: BlockId {
            shard: ShardIdent::MASTERCHAIN,
            ..Default::default()
        },
        last_sc_blocks: BTreeMap::new(),
        last_mc_blocks: BTreeMap::new(),
    };
    let (fixture_storage, _fixture_dir) = crate::test_utils::prepare_test_storage().await?;
    let fixture_id = include_str!("../../../../test/data/first_block_id.txt")
        .trim()
        .parse::<BlockId>()?;
    let fixture_config = fixture_storage
        .shard_state_storage()
        .load_state(fixture_id.seqno, &fixture_id)
        .await?
        .state_extra()?
        .config
        .clone();
    let mut key_config = fixture_config.clone();
    let mut consensus_config = key_config.get_consensus_config()?;
    consensus_config.clock_skew_millis =
        NonZeroU16::new(consensus_config.clock_skew_millis.get() + 1).unwrap();
    key_config.set_consensus_config(&consensus_config)?;
    assert_ne!(fixture_config, key_config);

    let sc = blocks.gen_shard_block(
        shard,
        1,
        (blocks.last_sc_block_id, 0),
        (blocks.last_mc_block_id, 0),
        0,
    );
    let sc = blocks.store_as_candidate(sc).block_stuff;
    let mut mc1 =
        blocks.gen_master_block(1, (blocks.last_mc_block_id, 0), &sc.data, true, false, 0);
    set_created_mc_config(&mut mc1, &fixture_config, (0, 0), &state_adapter)?;
    blocks
        .store_as_received(mc1.block_stuff.id(), mc1.clone())
        .await;

    let mut mc2 = blocks.gen_master_block(
        2,
        mc1.block_stuff.prev_block_info(),
        &sc.data,
        false,
        true,
        0,
    );
    set_created_mc_config(&mut mc2, &key_config, (1, 1), &state_adapter)?;
    if locally_collated {
        blocks.store_as_candidate(mc2.clone());
    } else {
        blocks.save_last_info(&mc2.block_stuff);
    }
    let mut mc3 = blocks.gen_master_block(
        3,
        mc2.block_stuff.prev_block_info(),
        &sc.data,
        false,
        false,
        0,
    );
    set_created_mc_config(&mut mc3, &key_config, (1, 1), &state_adapter)?;

    let delayed = if locally_collated {
        Some(McData::load_from_state(
            &mc2.state_stuff,
            None,
            Default::default(),
        )?)
    } else {
        None
    };

    let manager = Arc::new(CleanupTestCollationManager {
        keypair: Arc::new(KeyPair::from(&SecretKey::from_bytes([7; 32]))),
        config: Arc::new(CollatorConfig::default()),
        state_node_adapter: state_adapter,
        state_event_receiver: Mutex::new(None),
        mpool_adapter: MempoolAdapterStubImpl::with_stub_externals(None),
        mq_adapter,
        collator_factory: CollatorStdImplFactory {
            wu_tuner_event_sender: None,
        },
        validator: Arc::new(NoopValidator),
        cancel_validation_runner: Default::default(),
        active_collation_sessions: Default::default(),
        active_collators: Default::default(),
        blocks_cache: blocks.blocks_cache.clone(),
        last_processed_mc_block_id: Default::default(),
        collation_sync_state: Default::default(),
        validator_set_cache: Default::default(),
        mempool_config_override: None,
        delayed_mc_state_update: Arc::new(Mutex::new(delayed)),
    });
    manager
        .collation_sync_state
        .lock()
        .last_synced_to_mc_block_id = Some(*mc1.block_stuff.id());

    let batch = batch_seqnos
        .iter()
        .map(|seqno| match seqno {
            1 => received_ctx(&mc1),
            2 => received_ctx(&mc2),
            3 => received_ctx(&mc3),
            _ => unreachable!(),
        })
        .collect::<Result<Vec<_>>>()?;
    let batches = if sequential {
        batch.into_iter().map(|ctx| vec![ctx]).collect::<Vec<_>>()
    } else {
        vec![batch]
    };
    let mut handled_key_block = false;
    for next_batch in batches {
        let contains_key_block = next_batch.iter().any(|ctx| ctx.state.block_id().seqno == 2);
        let last = *next_batch.last().unwrap().state.block_id();
        manager.update_last_received_mc_block_seqno(&last);
        let result = manager.handle_blocks_from_bc_batch(next_batch).await?;
        if locally_collated && contains_key_block {
            assert!(!result.collator_tasks.is_empty(), "batch={batch_seqnos:?}");
            assert_eq!(
                *manager.last_processed_mc_block_id.lock(),
                Some(*mc2.block_stuff.id())
            );
            assert!(manager.delayed_mc_state_update.lock().is_none());
            handled_key_block = true;
        }
        if let Some(action) = result.cancel_action {
            if contains_key_block && !locally_collated {
                let ActionAfterCancel::SyncToAppliedMcBlock {
                    trigger_block_id_short,
                    applied_range,
                    process_state_update_mode,
                    ..
                } = &action
                else {
                    panic!("key block must request sync: batch={batch_seqnos:?}");
                };
                assert_eq!(trigger_block_id_short.seqno, last.seqno);
                assert_eq!(applied_range.unwrap().1, last.seqno);
                assert!(matches!(
                    process_state_update_mode,
                    ProcessMcStateUpdateMode::StartCollation { .. }
                ));
                handled_key_block = true;
            }
            let tasks = manager.handle_collation_cancel_action(action).await?;
            if contains_key_block && !locally_collated {
                assert!(!tasks.is_empty(), "batch={batch_seqnos:?}");
                assert_eq!(*manager.last_processed_mc_block_id.lock(), Some(last));
                assert!(!manager.active_collators.is_empty());
                assert!(
                    manager
                        .active_collators
                        .iter()
                        .all(|entry| entry.state != super::CollatorState::Waiting)
                );
            }
        }
    }
    assert!(handled_key_block, "batch={batch_seqnos:?}");

    let sessions = manager
        .active_collation_sessions
        .read()
        .iter()
        .map(|(shard, session)| (*shard, session.get_validation_session_id()))
        .collect::<BTreeMap<_, _>>();
    assert!(sessions.values().all(|session_id| *session_id == (1, 1)));
    let collators = manager
        .active_collators
        .iter()
        .map(|entry| (*entry.key(), entry.state))
        .collect::<BTreeMap<_, _>>();
    assert!(!sessions.is_empty());
    assert!(!collators.is_empty());
    Ok(KeyBlockCaseOutcome {
        sessions,
        collators,
        last_processed_mc_block_id: *manager.last_processed_mc_block_id.lock(),
        delayed_mc_state_update_pending: manager.delayed_mc_state_update.lock().is_some(),
    })
}

fn received_ctx(block: &CreatedBlockInfo<EnqueuedMessage>) -> Result<HandledBlockFromBcCtx> {
    Ok(HandledBlockFromBcCtx {
        mc_block_id: *block.block_stuff.id(),
        state: block.state_stuff.clone(),
        processed_upto: block.state_stuff.state().processed_upto.load()?,
    })
}

fn set_created_mc_config(
    block: &mut CreatedBlockInfo<EnqueuedMessage>,
    config: &BlockchainConfig,
    session_id: ValidationSessionId,
    adapter: &TestStateNodeAdapter,
) -> Result<()> {
    let id = *block.block_stuff.id();
    let mut state = block.state_stuff.state().clone();
    let mut extra = state.load_custom()?.unwrap();
    extra.config = config.clone();
    extra.validator_info.catchain_seqno = session_id.0;
    extra.consensus_info.vset_switch_round = session_id.1;
    state.custom = Some(Lazy::new(&extra)?);
    let root = CellBuilder::build_from(&state)?;
    block.state_stuff = ShardStateStuff::from_state_and_root(
        &id,
        Box::new(state),
        root,
        block.state_stuff.ref_mc_state_handle().clone(),
    )?;
    adapter
        .storage
        .get_mut(&id.shard)
        .unwrap()
        .get_mut(&id.seqno)
        .unwrap()
        .0 = block.state_stuff.clone();
    Ok(())
}

#[test]
fn test_detect_next_collation_step() {
    try_init_test_tracing(LevelFilter::TRACE);

    let collation_sync_state: Arc<Mutex<CollationSyncState>> = Default::default();

    let mc_shard_id = ShardIdent::MASTERCHAIN;
    let sc_shard_id = ShardIdent::new_full(0);

    // TODO add second shard after multisharding implementation and check ct calculation (CollateMaster)

    let active_shards = vec![mc_shard_id, sc_shard_id];

    let mc_block_min_interval_ms = 2500;
    let mc_block_max_interval_ms = 2500;

    let mut mc_anchor_ct = 10000;
    let mut sc_anchor_ct = 10000;

    let mut mc_block_seqno = 0;

    type CM = CollationManager<CollatorStdImplFactory, ValidatorStdImpl>;

    let mut guard = collation_sync_state.lock();

    // first anchor after genesis always exceed mc block interval
    // master collator ready to collate master, but should wait for shards
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("10.1: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::WaitForShardStatus));

    // when shard collator imported the same anchor then we should collate master
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("10.2: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::CollateMaster(ct) if ct == sc_anchor_ct));
    mc_block_seqno += 1;

    CM::renew_mc_block_latest_chain_time(&mut guard, sc_anchor_ct);

    // after master block collation we do not try to detect next step right away
    // we will resume collation attempts that will cause the import of the next anchor
    // next anchor in shard (11000) will not exceed master block interval
    // and we do not have new state from master collator
    // so shard collator will wait for updated master collator state
    sc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            Some(CollatedBlockInfo::new(mc_block_seqno, true)),
        ),
    );
    println!("20.1: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::WaitForMasterStatus));

    // next anchor in master (11000) will not exceed master block interval as well
    // so it will cause next attempts for master and shard collators
    mc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("20.2: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(
        matches!(next_step, NextCollationStep::ResumeAttemptsIn(sl) if !sl.contains(&mc_shard_id) && sl.contains(&sc_shard_id))
    );

    // next anchor in shard (12000) will not exceed master block interval
    // so it will cause next attempt for shard
    sc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            Some(CollatedBlockInfo::new(mc_block_seqno, true)),
        ),
    );
    println!("20.3: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(
        matches!(next_step, NextCollationStep::ResumeAttemptsIn(sl) if sl.contains(&mc_shard_id) && sl.contains(&sc_shard_id))
    );

    // next anchor in shard (13000) will exceed master block interval
    // so shard collator should wait for other collators
    sc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            Some(CollatedBlockInfo::new(mc_block_seqno, false)),
        ),
    );
    let collation_status = get_collation_status(&mut guard, &sc_shard_id);
    println!(
        "20.4: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, status: {collation_status:?}, next_step: {next_step:?}"
    );
    assert!(matches!(next_step, NextCollationStep::WaitForMasterStatus));

    // next anchor in master (12000) will not exceed master block interval
    // so it will cause next attempt for master again
    mc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    let collation_status = get_collation_status(&mut guard, &mc_shard_id);
    println!(
        "20.5: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, status: {collation_status:?}, next_step: {next_step:?}"
    );
    assert!(
        matches!(next_step, NextCollationStep::ResumeAttemptsIn(sl) if sl.contains(&mc_shard_id))
    );

    // next anchor in master (13000) will exceed master block interval
    // master block interval was exceeded in every shard
    // so we can collate next master
    mc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("20.6: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::CollateMaster(ct) if ct == mc_anchor_ct));
    mc_block_seqno += 1;

    CM::renew_mc_block_latest_chain_time(&mut guard, mc_anchor_ct);

    // next anchor in shard (14000) will not exceed master block interval
    // and we do not have new state from master collator
    // so shard collator will wait for updated master collator state

    sc_anchor_ct += 1000;
    println!("sc_anchor_ct: {sc_anchor_ct:?} mc_anchor_ct: {mc_anchor_ct:?}");

    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            Some(CollatedBlockInfo::new(mc_block_seqno, true)),
        ),
    );
    println!("30.1: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::WaitForMasterStatus));

    // consider that master has unprocessed messages after collation
    // so master collator will force master collation without importing next anchor
    // and we will run master collation right now because shard is already waiting
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::ByUnprocessedMessages,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("30.2: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::CollateMaster(ct) if ct == sc_anchor_ct));
    mc_block_seqno += 1;

    println!("sc_anchor_ct: {sc_anchor_ct:?} mc_anchor_ct: {mc_anchor_ct:?}");
    CM::renew_mc_block_latest_chain_time(&mut guard, sc_anchor_ct);

    // consider that master has unprocessed messages after collation
    // so master collator will force master collation without importing next anchor
    // then we should wait for shard
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::ByUnprocessedMessages,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            Some(CollatedBlockInfo::new(mc_block_seqno - 1, false)),
        ),
    );
    println!("40.1: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::WaitForShardStatus));

    // next anchor in shard (15000) will not exceed master block interval
    // but master collation was already forced
    // and we will run master collation right now
    sc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            Some(CollatedBlockInfo::new(mc_block_seqno, true)),
        ),
    );
    println!("40.2: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::CollateMaster(ct) if ct == sc_anchor_ct));
    mc_block_seqno += 1;

    CM::renew_mc_block_latest_chain_time(&mut guard, sc_anchor_ct);

    // consider that master has processed all messages
    // next anchor in master (14000) will not exceed master block interval
    // will wait for the next shard event
    mc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("50.1: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::WaitForShardStatus));

    // next anchor in shard (15000) will not exceed master block interval
    sc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            Some(CollatedBlockInfo::new(mc_block_seqno, true)),
        ),
    );
    println!("50.2: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(
        matches!(next_step, NextCollationStep::ResumeAttemptsIn(sl) if sl.contains(&mc_shard_id) && sl.contains(&sc_shard_id))
    );

    // next anchor in master (15000) will not exceed master block interval
    // will wait for the next shard event
    mc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("50.3: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::WaitForShardStatus));

    // consider that shard has upprocessed messages after collation
    // so it will collate 31 blocks until max uncommitted chain length reached
    // then it will force master block collation
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::ByUncommittedChain,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            Some(CollatedBlockInfo::new(mc_block_seqno, false)),
        ),
    );
    println!("50.4: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(
        matches!(next_step, NextCollationStep::ResumeAttemptsIn(sl) if sl.contains(&mc_shard_id))
    );

    // next anchor in master (16000) will not exceed master block interval
    // will continue attempts for master
    mc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("50.5: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(
        matches!(next_step, NextCollationStep::ResumeAttemptsIn(sl) if sl.contains(&mc_shard_id))
    );

    // next anchor in master (17000) will not exceed master block interval
    // will continue attempts for master
    mc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("50.6: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(
        matches!(next_step, NextCollationStep::ResumeAttemptsIn(sl) if sl.contains(&mc_shard_id))
    );

    // next anchor in master (18000) will exceed master block interval
    // master block interval was exceeded in master, master was forced in shard
    // so we can collate next master
    mc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("50.7: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::CollateMaster(ct) if ct == mc_anchor_ct));
    mc_block_seqno += 1;

    CM::renew_mc_block_latest_chain_time(&mut guard, mc_anchor_ct);

    // consider shard has spent a lot wu so it will import many anchors at once
    // so the last imported anchor in shard (21000) will exceed master block interval
    // so shard collator should wait for other collators
    sc_anchor_ct += 1000; // 17
    sc_anchor_ct += 1000; // 18
    sc_anchor_ct += 1000; // 19
    sc_anchor_ct += 1000; // 20
    sc_anchor_ct += 1000; // 21
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            Some(CollatedBlockInfo::new(mc_block_seqno, true)),
        ),
    );
    println!("60.1: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::WaitForMasterStatus));

    // next anchor in master (19000) will not exceed master block interval
    // will continue attempts for master
    mc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("60.2: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(
        matches!(next_step, NextCollationStep::ResumeAttemptsIn(sl) if sl.contains(&mc_shard_id))
    );

    // next anchor in master (20000) will not exceed master block interval
    // will continue attempts for master
    mc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("60.3: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(
        matches!(next_step, NextCollationStep::ResumeAttemptsIn(sl) if sl.contains(&mc_shard_id))
    );

    // next anchor in master (21000) will exceed master block interval
    // master block interval was exceeded in master and shards
    // so we can collate next master
    mc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("60.4: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::CollateMaster(ct) if ct == mc_anchor_ct));
    mc_block_seqno += 1;

    // master collation first + NoPendingMessagesAfterShardBlocks
    mc_anchor_ct = 25000;
    sc_anchor_ct = 25000;
    CM::renew_mc_block_latest_chain_time(&mut guard, mc_anchor_ct);

    // 1. next anchor in master (+1000) will not exceed master block interval
    // master collation not forced
    mc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("70.1: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::WaitForShardStatus));

    // 2. next anchor in shard (+1000) will not exceed master block interval
    // resume attempts until the min interval is reached
    sc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::NoPendingMessagesAfterShardBlocks,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            Some(CollatedBlockInfo::new(mc_block_seqno, true)),
        ),
    );
    println!("70.2: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(
        matches!(next_step, NextCollationStep::ResumeAttemptsIn(sl) if sl.contains(&mc_shard_id) && sl.contains(&sc_shard_id))
    );

    // 3. next anchor in shard (+2000) will not exceed master block interval
    // resume attempts until the min interval is reached
    sc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("70.3: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(
        matches!(next_step, NextCollationStep::ResumeAttemptsIn(sl) if !sl.contains(&mc_shard_id) && sl.contains(&sc_shard_id))
    );

    // 4. next anchor in master (+2000) will not exceed master block interval
    mc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("70.4: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::WaitForShardStatus));

    // 5. next anchor in shard (+3000) will exceed master block interval
    // should wait for min interval in master
    sc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("70.5: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(
        matches!(next_step, NextCollationStep::ResumeAttemptsIn(sl) if sl.contains(&mc_shard_id) && !sl.contains(&sc_shard_id))
    );

    // 6. next anchor in master (+3000) will exceed master block interval
    // should collate master
    mc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("70.6: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::CollateMaster(ct) if ct == mc_anchor_ct));
    mc_block_seqno += 1;
    assert_eq!(mc_anchor_ct, sc_anchor_ct);

    // master collation first + NoPendingMessagesAfterShardBlocks + master with max_interval reached
    mc_anchor_ct = 30000;
    sc_anchor_ct = 30000;
    CM::renew_mc_block_latest_chain_time(&mut guard, mc_anchor_ct);

    // 1. next anchor in master (+1000) will not exceed master block interval
    // master collation not forced
    mc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("75.1: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::WaitForShardStatus));

    // 2. next anchor in shard (+1000) will not exceed master block interval
    // resume attempts until the min interval is reached
    sc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::NoPendingMessagesAfterShardBlocks,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            Some(CollatedBlockInfo::new(mc_block_seqno, true)),
        ),
    );
    println!("75.2: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(
        matches!(next_step, NextCollationStep::ResumeAttemptsIn(sl) if sl.contains(&mc_shard_id) && sl.contains(&sc_shard_id))
    );

    // 3. next anchor in master (+3000) will exceed master block interval
    // should wait for shard
    mc_anchor_ct += 2000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("75.3: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::WaitForShardStatus));

    // 4. next anchor in shard (+2000) will not exceed master block interval
    // resume until min interval reached
    sc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("75.4: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(
        matches!(next_step, NextCollationStep::ResumeAttemptsIn(sl) if !sl.contains(&mc_shard_id) && sl.contains(&sc_shard_id))
    );

    // 5. next anchor in shard (+3000) will exceed master block interval
    // should collate master
    sc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("75.5: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::CollateMaster(ct) if ct == sc_anchor_ct));
    mc_block_seqno += 1;
    assert_eq!(mc_anchor_ct, sc_anchor_ct);

    // NoPendingMessagesAfterShardBlocks + master with max_interval reached
    mc_anchor_ct = 50000;
    sc_anchor_ct = 50000;
    CM::renew_mc_block_latest_chain_time(&mut guard, mc_anchor_ct);

    // 1. next anchor in shard (+1000) will not exceed master block interval
    sc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::NoPendingMessagesAfterShardBlocks,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            Some(CollatedBlockInfo::new(mc_block_seqno, true)),
        ),
    );
    println!("90.1: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::WaitForMasterStatus));
    assert_eq!(guard.mc_forced_by_no_pending_msgs_on_ct, Some(sc_anchor_ct));

    // 2. next anchor in master (+1000) will not exceed master block interval
    // resume attempts until in interval reached
    mc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("90.2: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(
        matches!(next_step, NextCollationStep::ResumeAttemptsIn(sl) if !sl.contains(&mc_shard_id) && sl.contains(&sc_shard_id))
    );

    // 3. next anchors in shard (+3000) will exceed master block interval
    // resume attempts until in interval reached
    sc_anchor_ct += 2000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("90.3: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(
        matches!(next_step, NextCollationStep::ResumeAttemptsIn(sl) if sl.contains(&mc_shard_id) && !sl.contains(&sc_shard_id))
    );

    // 4. next anchors in master (+3000) will exceed master block interval
    // should collate master
    mc_anchor_ct += 2000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("90.4: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::CollateMaster(ct) if ct == mc_anchor_ct));
    mc_block_seqno += 1;
    assert_eq!(sc_anchor_ct, mc_anchor_ct);

    // NoPendingMessagesAfterShardBlocks, without imported anchor + master with max_interval reached
    mc_anchor_ct = 60000;
    sc_anchor_ct = 60000;
    CM::renew_mc_block_latest_chain_time(&mut guard, mc_anchor_ct);

    // 1. current anchor in shard (+0) will not exceed master block interval
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::NoPendingMessagesAfterShardBlocks,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            Some(CollatedBlockInfo::new(mc_block_seqno, false)),
        ),
    );
    println!("100.1: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::WaitForMasterStatus));
    assert_eq!(guard.mc_forced_by_no_pending_msgs_on_ct, Some(sc_anchor_ct));

    // 2. next anchor in master (+1000) will not exceed master block interval
    // resume attempts until in interval reached
    mc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("100.2: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(
        matches!(next_step, NextCollationStep::ResumeAttemptsIn(sl) if !sl.contains(&mc_shard_id) && sl.contains(&sc_shard_id))
    );

    // 3. next anchors in shard (+3000) will exceed master block interval
    // resume attempts until in interval reached
    sc_anchor_ct += 3000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("100.3: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(
        matches!(next_step, NextCollationStep::ResumeAttemptsIn(sl) if sl.contains(&mc_shard_id) && !sl.contains(&sc_shard_id))
    );

    // 4. next anchors in master (+3000) will exceed master block interval
    // should collate master
    mc_anchor_ct += 2000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("90.4: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::CollateMaster(ct) if ct == mc_anchor_ct));
    mc_block_seqno += 1;
    assert_eq!(sc_anchor_ct, mc_anchor_ct);

    // Test cases with min interval
    let mc_block_min_interval_ms = 1000;

    // master with min_interval reached
    // + first shard with min interval reached and block collated
    mc_anchor_ct = 70000;
    sc_anchor_ct = 70000;
    CM::renew_mc_block_latest_chain_time(&mut guard, mc_anchor_ct);

    // 1. next anchor in master (+1000) will exceed master block min interval
    // master will wait for shard
    mc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("110.1: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::WaitForShardStatus));

    // 2. next anchor in shard (+1000) will exceed master block min interval
    // first shard block collated
    // will force master block collation
    sc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            Some(CollatedBlockInfo::new(mc_block_seqno, true)),
        ),
    );
    println!("110.2: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::CollateMaster(ct) if ct == sc_anchor_ct));
    mc_block_seqno += 1;

    // master with min_interval reached
    // + first shard with min interval reached and not collated block
    // + next shard with block collated
    mc_anchor_ct = 80000;
    sc_anchor_ct = 80000;
    CM::renew_mc_block_latest_chain_time(&mut guard, mc_anchor_ct);

    // 1. next anchor in master (+1000) will exceed master block min interval
    mc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("120.1: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::WaitForShardStatus));

    // 2. next anchor in shard (+1000) will exceed master block min interval
    // first shard block not collated
    sc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("120.2: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(
        matches!(next_step, NextCollationStep::ResumeAttemptsIn(s) if s.contains(&mc_shard_id) && s.contains(&sc_shard_id))
    );

    // 3. next anchor in shard (+2000) will exceed master block min interval but not exceed max interval
    // first shard block collated
    // master block collation forced but should wait for next master event
    sc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            Some(CollatedBlockInfo::new(mc_block_seqno, true)),
        ),
    );
    println!("120.3: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::WaitForMasterStatus));

    // 4. next anchor in master (+2000) will exceed master block min interval but not exceed max interval
    // master collation forced by min interval reached with collated shard block
    mc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("120.4: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::CollateMaster(ct) if ct == sc_anchor_ct));
    mc_block_seqno += 1;

    // Test cases with min interval and NoPendingMessagesAfterShardBlocks

    // master with max_interval reached + shard with min interval reached, not collated + NoPendingMessagesAfterShardBlocks
    mc_anchor_ct = 110000;
    sc_anchor_ct = 110000;
    CM::renew_mc_block_latest_chain_time(&mut guard, mc_anchor_ct);

    // 1. next anchor in master (+1000) will exceed min interval and not exceed max interval
    // should wait for shards
    mc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("150.1: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::WaitForShardStatus));

    // 2. next anchor in shard (+1000) will exceed min interval but not exceed max interval
    // without shard block collation
    // resume until first collated shard block
    sc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("150.2: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(
        matches!(next_step, NextCollationStep::ResumeAttemptsIn(sl) if sl.contains(&mc_shard_id) && sl.contains(&sc_shard_id))
    );

    // 3. next anchor in master (+3000) will exceed master max interval
    // master is ready for collation, but should wait for shards
    mc_anchor_ct += 2000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("150.3: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::WaitForShardStatus));

    // 4. next anchor in shard (+2000) will exceed min interval but not exceed max interval
    // with NoPendingMessagesAfterShardBlocks
    // should force master collation by no pending messages with min interval
    sc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::NoPendingMessagesAfterShardBlocks,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            Some(CollatedBlockInfo::new(mc_block_seqno, true)),
        ),
    );
    println!("150.4: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::CollateMaster(ct) if ct == sc_anchor_ct));
    mc_block_seqno += 1;

    // Test cases with min interval, NoPendingMessagesAfterShardBlocks, and forcing master ByUnprocessedMessages

    // NoPendingMessagesAfterShardBlocks, without imported anchor + master forced by unprocessed messages
    mc_anchor_ct = 120000;
    sc_anchor_ct = 120000;
    CM::renew_mc_block_latest_chain_time(&mut guard, mc_anchor_ct);

    // 1. current anchor in shard (+0) will not exceed min interval and max interval
    // should collate master by no pending messages
    // but should wait for the next master
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::NoPendingMessagesAfterShardBlocks,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            Some(CollatedBlockInfo::new(mc_block_seqno, true)),
        ),
    );
    println!("160.1: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::WaitForMasterStatus));

    // 2. current anchor in master (+0) will not exceed min interval and max interval
    // master forced by unprocessed messages
    // should collate master
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::ByUnprocessedMessages,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("160.2: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::CollateMaster(ct) if ct == mc_anchor_ct));
    mc_block_seqno += 1;
    assert_eq!(mc_anchor_ct, sc_anchor_ct);

    // master forced by unprocessed messages + NoPendingMessagesAfterShardBlocks, without imported anchor
    mc_anchor_ct = 130000;
    sc_anchor_ct = 130000;
    CM::renew_mc_block_latest_chain_time(&mut guard, mc_anchor_ct);

    // 1. current anchor in master (+0) will not exceed min interval and max interval
    // master forced by unprocessed messages
    // should wait for shard
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::ByUnprocessedMessages,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("170.1: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::WaitForShardStatus));

    // 2. current anchor in shard (+0) will not exceed min interval and max interval
    // should collate master by no pending messages, and because master is forced by unprocessed messages
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::NoPendingMessagesAfterShardBlocks,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            Some(CollatedBlockInfo::new(mc_block_seqno, true)),
        ),
    );
    println!("170.2: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::CollateMaster(ct) if ct == sc_anchor_ct));
    mc_block_seqno += 1;
    assert_eq!(mc_anchor_ct, sc_anchor_ct);

    // master forced by unprocessed messages + NoPendingMessagesAfterShardBlocks, with imported anchor, min reached
    mc_anchor_ct = 150000;
    sc_anchor_ct = 150000;
    CM::renew_mc_block_latest_chain_time(&mut guard, mc_anchor_ct);

    // 1. current anchor in master (+0) will not exceed min interval and max interval
    // master forced by unprocessed messages
    // should wait for shard
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::ByUnprocessedMessages,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("190.1: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::WaitForShardStatus));

    // 2. next anchor in shard (+1000) will exceed min interval but not exceed max interval
    // should collate master by no pending messages, and because master is forced by unprocessed messages
    sc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::NoPendingMessagesAfterShardBlocks,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            Some(CollatedBlockInfo::new(mc_block_seqno, true)),
        ),
    );
    println!("190.2: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::CollateMaster(ct) if ct == sc_anchor_ct));
    mc_block_seqno += 1;

    // min reached, not collated + master forced by unprocessed messages
    mc_anchor_ct = 160000;
    sc_anchor_ct = 160000;
    CM::renew_mc_block_latest_chain_time(&mut guard, mc_anchor_ct);

    // 1. next anchor in shard (+1000) will exceed min interval but not exceed max interval
    // shard block not collated
    // should wait for master status
    sc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("200.1: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::WaitForMasterStatus));

    // 2. current anchor in master (+0) will not exceed min interval and max interval
    // master forced by unprocessed messages
    // should collate master
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::ByUnprocessedMessages,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("200.2: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::CollateMaster(ct) if ct == sc_anchor_ct));
    mc_block_seqno += 1;

    // master forced by unprocessed messages + min reached, not collated
    mc_anchor_ct = 170000;
    sc_anchor_ct = 170000;
    CM::renew_mc_block_latest_chain_time(&mut guard, mc_anchor_ct);

    // 1. current anchor in master (+0) will not exceed min interval and max interval
    // master forced by unprocessed messages
    // should wait for shard
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::ByUnprocessedMessages,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("210.1: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::WaitForShardStatus));

    // 2. next anchor in shard (+1000) will exceed min interval but not exceed max interval
    // shard block not collated
    // should collate master by unprocessed messages
    sc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("210.2: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::CollateMaster(ct) if ct == sc_anchor_ct));
    mc_block_seqno += 1;

    // min reached, collated + master forced by unprocessed messages
    mc_anchor_ct = 180000;
    sc_anchor_ct = 180000;
    CM::renew_mc_block_latest_chain_time(&mut guard, mc_anchor_ct);

    // 1. next anchor in shard (+1000) will exceed min interval and not exceed max interval
    // should collate master by min interval on collated shard block
    // but should wait for the next master
    sc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            Some(CollatedBlockInfo::new(mc_block_seqno, true)),
        ),
    );
    println!("220.1: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::WaitForMasterStatus));

    // 2. current anchor in master (+0) will not exceed min interval and max interval
    // master forced by unprocessed messages
    // should collate master
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::ByUnprocessedMessages,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("220.2: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::CollateMaster(ct) if ct == sc_anchor_ct));
    mc_block_seqno += 1;

    // master forced by unprocessed messages + min reached, collated
    mc_anchor_ct = 190000;
    sc_anchor_ct = 190000;
    CM::renew_mc_block_latest_chain_time(&mut guard, mc_anchor_ct);

    // 1. current anchor in master (+0) will not exceed min interval and max interval
    // master forced by unprocessed messages
    // should wait for shard
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::ByUnprocessedMessages,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("230.1: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::WaitForShardStatus));

    // 2. next anchor in shard (+1000) will exceed min interval but not exceed max interval
    // should collate master min interval on collated shard, and because master is forced by unprocessed messages
    sc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            Some(CollatedBlockInfo::new(mc_block_seqno, true)),
        ),
    );
    println!("230.2: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::CollateMaster(ct) if ct == sc_anchor_ct));
    mc_block_seqno += 1;

    // Tests when first anchor after master does not reach min interval
    let mc_block_min_interval_ms = 1100;
    let mc_block_max_interval_ms = 4000;

    // master reached min interval
    // + shard block collated but not reached min interval
    // + min interval reached in the next shard event
    mc_anchor_ct = 200000;
    sc_anchor_ct = 200000;
    CM::renew_mc_block_latest_chain_time(&mut guard, mc_anchor_ct);

    // 1. next anchor in master (+2000) will exceed master block min interval but not exceed max interval
    mc_anchor_ct += 2000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("240.1: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::WaitForShardStatus));

    // 2. next anchor in shard (+1000) will not exceed master block min interval
    sc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            Some(CollatedBlockInfo::new(mc_block_seqno, true)),
        ),
    );
    println!("240.2: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(
        matches!(next_step, NextCollationStep::ResumeAttemptsIn(s) if s.contains(&mc_shard_id) && s.contains(&sc_shard_id))
    );

    // 3. next anchor in shard (+2000) will exceed master block min interval but not exceed max interval
    // ready to collate master, should wait for next master
    sc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            Some(CollatedBlockInfo::new(mc_block_seqno, true)),
        ),
    );
    println!("240.3: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::WaitForMasterStatus));

    // 4. next anchor in master (+3000) will exceed master block min interval but not exceed max interval
    // master collation forced by min interval reached with collated shard block
    mc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("240.4: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::CollateMaster(ct) if ct == sc_anchor_ct));
    mc_block_seqno += 1;

    // Test cases with forcing master ByUnprocessedMessages

    // NoPendingMessagesAfterShardBlocks, with imported anchor, min not reached + master forced by unprocessed messages
    mc_anchor_ct = 210000;
    sc_anchor_ct = 210000;
    CM::renew_mc_block_latest_chain_time(&mut guard, mc_anchor_ct);

    // 1. next anchor in shard (+1000) will not exceed min interval and not exceed max interval
    // should collate master by no pending messages
    // but should wait for the next master
    sc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::NoPendingMessagesAfterShardBlocks,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            Some(CollatedBlockInfo::new(mc_block_seqno, true)),
        ),
    );
    println!("250.1: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::WaitForMasterStatus));
    assert_eq!(guard.mc_forced_by_no_pending_msgs_on_ct, Some(sc_anchor_ct));

    // 2. current anchor in master (+0) will not exceed min interval and max interval
    // master forced by unprocessed messages
    // should collate master
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::ByUnprocessedMessages,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("250.2: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::CollateMaster(ct) if ct == sc_anchor_ct));
    mc_block_seqno += 1;

    // master forced by unprocessed messages + NoPendingMessagesAfterShardBlocks, with imported anchor, min not reached
    mc_anchor_ct = 220000;
    sc_anchor_ct = 220000;
    CM::renew_mc_block_latest_chain_time(&mut guard, mc_anchor_ct);

    // 1. current anchor in master (+0) will not exceed min interval and max interval
    // master forced by unprocessed messages
    // should wait for shard
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::ByUnprocessedMessages,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("260.1: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::WaitForShardStatus));

    // 2. next anchor in shard (+1000) will not exceed min interval and not exceed max interval
    // should collate master by no pending messages, and because master is forced by unprocessed messages
    sc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::NoPendingMessagesAfterShardBlocks,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            Some(CollatedBlockInfo::new(mc_block_seqno, true)),
        ),
    );
    println!("260.2: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::CollateMaster(ct) if ct == sc_anchor_ct));
    mc_block_seqno += 1;

    // Test cases with shard blocks without externals

    // shard not reached min interval, collated without externals
    // + master not reached min interval
    // + shard reached min interval, not reached max interval, collated without externals
    // + shard reached min interval, not reached max interval, collated with externals
    // + master reached min interval, not reached max interval
    mc_anchor_ct = 230000;
    sc_anchor_ct = 230000;
    CM::renew_mc_block_latest_chain_time(&mut guard, mc_anchor_ct);

    // 1. next anchor in shard (+1000) will not exceed min interval and not exceed max interval
    // collated without externals
    // should wait for master
    sc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            Some(CollatedBlockInfo::new(mc_block_seqno, false)),
        ),
    );
    println!("270.1: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::WaitForMasterStatus));

    // 2. next anchor in master (+1000) will not exceed master min interval and not exceed max interval
    // should resume shard
    mc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("270.2: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(
        matches!(next_step, NextCollationStep::ResumeAttemptsIn(s) if !s.contains(&mc_shard_id) && s.contains(&sc_shard_id))
    );

    // 3. next anchor in shard (+2000) will exceed min interval and not exceed max interval
    // collated without externals
    // should resume attempts
    sc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            Some(CollatedBlockInfo::new(mc_block_seqno, false)),
        ),
    );
    println!("270.3: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(
        matches!(next_step, NextCollationStep::ResumeAttemptsIn(s) if s.contains(&mc_shard_id) && s.contains(&sc_shard_id))
    );

    // 4. next anchor in shard (+3000) will exceed min interval and not exceed max interval
    // collated with externals
    // ready to force master, should wait for master
    sc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            Some(CollatedBlockInfo::new(mc_block_seqno, true)),
        ),
    );
    println!("270.4: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::WaitForMasterStatus));

    // 5. next anchor in master (+2000) will exceed master min interval and not exceed max interval
    // should collate master by min interval and collated shard block with externals
    mc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("270.5: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::CollateMaster(ct) if ct == sc_anchor_ct));
    mc_block_seqno += 1;

    // shard not reached min interval, collated without externals
    // + master not reached min interval
    // + shard reached min interval, not reached max interval, collated without externals
    // + shard reached min interval, not reached max interval, NoPendingMessagesAfterShardBlocks
    // + master reached min interval, not reached max interval
    mc_anchor_ct = 240000;
    sc_anchor_ct = 240000;
    CM::renew_mc_block_latest_chain_time(&mut guard, mc_anchor_ct);

    // 1. next anchor in shard (+1000) will not exceed min interval and not exceed max interval
    // collated without externals
    // should wait for master
    sc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            Some(CollatedBlockInfo::new(mc_block_seqno, false)),
        ),
    );
    println!("280.1: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::WaitForMasterStatus));

    // 2. next anchor in master (+1000) will not exceed master min interval and not exceed max interval
    // should resume shard
    mc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("280.2: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(
        matches!(next_step, NextCollationStep::ResumeAttemptsIn(s) if !s.contains(&mc_shard_id) && s.contains(&sc_shard_id))
    );

    // 3. next anchor in shard (+2000) will exceed min interval and not exceed max interval
    // collated without externals
    // should resume attempts
    sc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            Some(CollatedBlockInfo::new(mc_block_seqno, false)),
        ),
    );
    println!("280.3: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(
        matches!(next_step, NextCollationStep::ResumeAttemptsIn(s) if s.contains(&mc_shard_id) && s.contains(&sc_shard_id))
    );

    // 4. next anchor in shard (+3000) will exceed min interval and not exceed max interval
    // collated without externals, NoPendingMessagesAfterShardBlocks
    // ready to force master, should wait for master
    sc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::NoPendingMessagesAfterShardBlocks,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            Some(CollatedBlockInfo::new(mc_block_seqno, false)),
        ),
    );
    println!("280.4: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::WaitForMasterStatus));

    // 5. next anchor in master (+2000) will exceed master min interval and not exceed max interval
    // should collate master by no pending messages in shard
    mc_anchor_ct += 1000;
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::No,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("280.5: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::CollateMaster(ct) if ct == sc_anchor_ct));
    // mc_block_seqno += 1;

    // shard not collated, anchor import skipped, min interval not reached
    // + anchor import skipped in master
    mc_anchor_ct = 250000;
    sc_anchor_ct = 250000;
    CM::renew_mc_block_latest_chain_time(&mut guard, mc_anchor_ct);

    // 1. anchor import skipped (+0) in shard, not exceed min interval and not exceed max interval
    // should wait for master
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        sc_shard_id,
        DetectNextCollationStepContext::new(
            sc_anchor_ct,
            ForceMasterCollation::ByAnchorImportSkipped,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("290.1: shard_id: {sc_shard_id}, ct: {sc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::WaitForMasterStatus));

    // 2. anchor import skipped (+0) in master, not exceed min interval and not exceed max interval
    // should force master collation
    let next_step = CM::detect_next_collation_step(
        &mut guard,
        active_shards.clone(),
        mc_shard_id,
        DetectNextCollationStepContext::new(
            mc_anchor_ct,
            ForceMasterCollation::ByAnchorImportSkipped,
            mc_block_min_interval_ms,
            mc_block_max_interval_ms,
            None,
        ),
    );
    println!("290.2: shard_id: {mc_shard_id}, ct: {mc_anchor_ct}, next_step: {next_step:?}");
    assert!(matches!(next_step, NextCollationStep::CollateMaster(ct) if ct == sc_anchor_ct));
    assert_eq!(sc_anchor_ct, mc_anchor_ct);
}

fn get_collation_status(guard: &mut CollationSyncState, shard_id: &ShardIdent) -> CollationStatus {
    guard.states.get(shard_id).unwrap().status
}

#[tokio::test]
async fn test_should_not_sync_without_applied_range_after_known_sync() {
    try_init_test_tracing(tracing_subscriber::filter::LevelFilter::TRACE);

    let mc_block_id = BlockId {
        shard: ShardIdent::MASTERCHAIN,
        seqno: 0,
        root_hash: HashBytes::default(),
        file_hash: HashBytes::default(),
    };
    let (mq_adapter, _tmp_dir) = create_test_queue_adapter::<EnqueuedMessage>()
        .await
        .unwrap();
    let collation_sync_state: Arc<Mutex<CollationSyncState>> = Default::default();
    collation_sync_state.lock().last_synced_to_mc_block_id = Some(mc_block_id);
    let manager = CollationManager::<CollatorStdImplFactory, NoopValidator> {
        keypair: Arc::new(KeyPair::from(&SecretKey::from_bytes([1; 32]))),
        config: Arc::new(CollatorConfig::default()),
        state_node_adapter: Arc::new(TestStateNodeAdapter::default()),
        state_event_receiver: Mutex::new(None),
        mpool_adapter: MempoolAdapterStubImpl::with_stub_externals(None),
        mq_adapter,
        collator_factory: CollatorStdImplFactory {
            wu_tuner_event_sender: None,
        },
        validator: Arc::new(NoopValidator),
        cancel_validation_runner: Default::default(),
        active_collation_sessions: Default::default(),
        active_collators: Default::default(),
        blocks_cache: BlocksCache::new(&Default::default()),
        last_processed_mc_block_id: Default::default(),
        collation_sync_state,
        validator_set_cache: Default::default(),
        mempool_config_override: None,
        delayed_mc_state_update: Default::default(),
    };
    let store_res = BlockCacheStoreResult {
        received_and_collated: false,
        block_mismatch: false,
        last_collated_mc_block_id: None,
        applied_mc_queue_range: None,
    };
    let top_mc_block_id_for_next_collation =
        manager.get_top_mc_block_id_for_next_collation(store_res.last_collated_mc_block_id);

    assert_eq!(top_mc_block_id_for_next_collation, Some(mc_block_id));
    assert!(
        manager.check_should_sync_to_last_applied_mc_block(
            &store_res,
            top_mc_block_id_for_next_collation,
            1,
            None,
        ) != ShouldSyncToAppliedMcBlock::Yes
    );
}

#[tokio::test]
async fn test_queue_restore_on_sync() {
    Box::pin(run_queue_restore_on_sync(false, false)).await;
}

#[tokio::test]
async fn test_queue_restore_requires_all_relevant_top_frontiers() {
    Box::pin(run_queue_restore_on_sync(true, false)).await;
}

#[tokio::test]
async fn queue_restore_after_restart_with_gc_pruned_history() {
    Box::pin(run_queue_restore_on_sync(true, true)).await;
}

#[tokio::test]
async fn queue_restore_tolerates_gc_pruned_predecessor_metadata() -> Result<()> {
    let (mq_adapter, _tmp_dir) = create_test_queue_adapter::<EnqueuedMessage>().await?;
    let state_adapter = Arc::new(TestStateNodeAdapter::default());
    let blocks_cache = BlocksCache::new(&Default::default());
    let shard = ShardIdent::new_full(0);
    let old_block = BlockId {
        shard,
        seqno: 1,
        ..Default::default()
    };

    let result = TestCollationManager::restore_queue(RestoreQueueContext {
        blocks_cache: &blocks_cache,
        state_node_adapter: state_adapter,
        mq_adapter,
        from_mc_block_seqno: 1,
        min_processed_to_by_shards: BTreeMap::from([(shard, QueueKey::MIN)]),
        before_tail_block_ids: BTreeMap::from([(shard, (None, vec![old_block]))]),
        queue_diffs_applied_to_top_blocks: Default::default(),
        slowdown_restore_queue_ms: None,
    })
    .await?;
    assert!(result.last_mc_state.is_none());
    assert!(result.applied_diffs_ids.is_empty());
    Ok(())
}

async fn run_queue_restore_on_sync(omit_shard_master_frontier: bool, prune_early_blocks: bool) {
    try_init_test_tracing(tracing_subscriber::filter::LevelFilter::TRACE);

    //---------
    // set up test stuff

    // queue adapter
    let (mq_adapter, _tmp_dir) = create_test_queue_adapter::<EnqueuedMessage>()
        .await
        .unwrap();
    // test messages factory and executor
    let msgs_factory =
        TestMessageFactory::new(BTreeMap::new(), |info, cell| EnqueuedMessage { info, cell });
    // test state updater
    let state_adapter = Arc::new(TestStateNodeAdapter::default());
    // blocks cache
    let blocks_cache = BlocksCache::new(&Default::default());

    //---------
    // test data
    let shard = ShardIdent::new_full(0);
    let partitions = FastHashSet::from_iter([QueuePartitionIdx(0), QueuePartitionIdx(1)]);

    let mut last_sc_block_stuff;
    let mut last_mc_block_stuff;

    // transfers wallets addresses
    let mut transfers_wallets = BTreeMap::<u8, IntAddr>::new();
    for i in 100..110 {
        transfers_wallets.insert(i, IntAddr::Std(StdAddr::new(0, HashBytes([i; 32]))));
    }
    for i in 110..120 {
        transfers_wallets.insert(i, IntAddr::Std(StdAddr::new(-1, HashBytes([i; 32]))));
    }

    //---------
    // test adapter
    let mut test_adapter = TestAdapter {
        state_adapter,
        mq_adapter,
        msgs_factory,
        blocks_cache,

        account_lt: 0,
        transfers_wallets,

        processed_to_stuff: TestProcessedToStuff::new(shard),

        last_sc_block_id: BlockId {
            shard,
            seqno: 0,
            root_hash: HashBytes::default(),
            file_hash: HashBytes::default(),
        },
        last_mc_block_id: BlockId {
            shard: ShardIdent::MASTERCHAIN,
            seqno: 0,
            root_hash: HashBytes::default(),
            file_hash: HashBytes::default(),
        },

        last_sc_blocks: BTreeMap::new(),
        last_mc_blocks: BTreeMap::new(),
    };

    //---------
    // CASE 01: collate 3 shard blocks, 2 master blocks, and commit
    //---------

    // shard block 01
    let generated_block_info = test_adapter.gen_shard_block(
        shard,
        1,
        (test_adapter.last_sc_block_id, 0),
        (test_adapter.last_mc_block_id, 0),
        10,
    );
    StoreBlockResult {
        block_stuff: last_sc_block_stuff,
        ..
    } = test_adapter.store_as_candidate(generated_block_info);

    // shard processed to shard block 01
    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_sc_blocks.get(&1).unwrap());

    // shard block 02
    let generated_block_info = test_adapter.gen_shard_block(
        shard,
        2,
        last_sc_block_stuff.prev_block_info(),
        (test_adapter.last_mc_block_id, 0),
        10,
    );
    StoreBlockResult {
        block_stuff: last_sc_block_stuff,
        ..
    } = test_adapter.store_as_candidate(generated_block_info);

    // shard processed to shard block 01
    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_sc_blocks.get(&1).unwrap());

    // shard block 03
    let generated_block_info = test_adapter.gen_shard_block(
        shard,
        3,
        last_sc_block_stuff.prev_block_info(),
        (test_adapter.last_mc_block_id, 0),
        10,
    );
    StoreBlockResult {
        block_stuff: last_sc_block_stuff,
        ..
    } = test_adapter.store_as_candidate(generated_block_info);

    // master processed to shard block 02
    test_adapter.processed_to_stuff.set_processed_to(
        ShardIdent::MASTERCHAIN,
        test_adapter.last_sc_blocks.get(&2).unwrap(),
    );

    // check top shard blocks info for next master block 01
    let next_mc_block_id_short = BlockIdShort {
        shard: ShardIdent::MASTERCHAIN,
        seqno: 1,
    };
    let top_sc_blocks_info = test_adapter
        .blocks_cache
        .get_top_shard_blocks_info_for_mc_block(next_mc_block_id_short)
        .unwrap();
    assert_eq!(top_sc_blocks_info.len(), 1);
    let top_sc_block_decr = &top_sc_blocks_info[0];
    assert_eq!(top_sc_block_decr.block_id, test_adapter.last_sc_block_id);

    // master block 01
    let top_sc_block_updated = true;
    let generated_block_info = test_adapter.gen_master_block(
        1,
        (test_adapter.last_mc_block_id, 0),
        &last_sc_block_stuff.data,
        top_sc_block_updated,
        false,
        5,
    );
    let mc_block_id_1 = *generated_block_info.block_stuff.id();
    StoreBlockResult {
        block_stuff: last_mc_block_stuff,
        ..
    } = test_adapter.store_as_candidate(generated_block_info);

    // check top shard blocks of stored master block 01
    let top_sc_blocks = test_adapter
        .blocks_cache
        .get_top_shard_blocks(test_adapter.last_mc_block_id.as_short_id());
    assert!(top_sc_blocks.is_some());
    let top_sc_blocks = top_sc_blocks.unwrap();
    let top_sc_block_seqno = top_sc_blocks.get(&shard);
    assert_eq!(top_sc_block_seqno, Some(&3));

    // master processed to shard block 03, and master block 01
    test_adapter.processed_to_stuff.set_processed_to(
        ShardIdent::MASTERCHAIN,
        test_adapter.last_sc_blocks.get(&3).unwrap(),
    );
    test_adapter.processed_to_stuff.set_processed_to(
        ShardIdent::MASTERCHAIN,
        test_adapter.last_mc_blocks.get(&1).unwrap(),
    );

    // check top shard blocks info for next master block 02
    let next_mc_block_id_short = BlockIdShort {
        shard: ShardIdent::MASTERCHAIN,
        seqno: 2,
    };
    let top_sc_blocks_info = test_adapter
        .blocks_cache
        .get_top_shard_blocks_info_for_mc_block(next_mc_block_id_short)
        .unwrap();
    assert!(top_sc_blocks_info.is_empty());

    // master block 02
    let top_sc_block_updated = false;
    let generated_block_info = test_adapter.gen_master_block(
        2,
        last_mc_block_stuff.prev_block_info(),
        &last_sc_block_stuff.data,
        top_sc_block_updated,
        false,
        5,
    );
    StoreBlockResult {
        block_stuff: last_mc_block_stuff,
        ..
    } = test_adapter.store_as_candidate(generated_block_info);

    // check top shard blocks of stored master block 02
    let top_sc_blocks = test_adapter
        .blocks_cache
        .get_top_shard_blocks(test_adapter.last_mc_block_id.as_short_id());
    assert!(top_sc_blocks.is_some());
    let top_sc_blocks = top_sc_blocks.unwrap();
    let top_sc_block_seqno = top_sc_blocks.get(&shard);
    assert_eq!(top_sc_block_seqno, Some(&3));

    // commit master block 02 first emulating faster validation for it
    assert_eq!(
        test_adapter
            .blocks_cache
            .store_master_block_validation_result(
                &test_adapter.last_mc_block_id,
                ValidationStatus::Complete(ValidationComplete {
                    signatures: Default::default(),
                    total_weight: 100,
                }),
            ),
        Some(CandidateStatus::Validated)
    );
    let extracted_subgraph = test_adapter
        .blocks_cache
        .extract_mc_block_subgraph_for_sync(&test_adapter.last_mc_block_id);
    assert!(matches!(
        extracted_subgraph,
        McBlockSubgraphExtract::Extracted(_)
    ));

    test_adapter
        .mq_adapter
        .commit_diff(
            [
                TopBlockIdUpdated {
                    block: TopBlockId {
                        ref_by_mc_seqno: test_adapter.last_mc_block_id.seqno,
                        block_id: test_adapter.last_mc_block_id,
                    },
                    updated: true,
                },
                TopBlockIdUpdated {
                    block: TopBlockId {
                        ref_by_mc_seqno: test_adapter.last_mc_block_id.seqno,
                        block_id: test_adapter.last_sc_block_id,
                    },
                    updated: false,
                },
            ]
            .into_iter()
            .collect(),
            &partitions,
        )
        .unwrap();

    // commit master block 01 after 02
    assert_eq!(
        test_adapter
            .blocks_cache
            .store_master_block_validation_result(
                &mc_block_id_1,
                ValidationStatus::Complete(ValidationComplete {
                    signatures: Default::default(),
                    total_weight: 100,
                }),
            ),
        Some(CandidateStatus::Validated)
    );
    let extracted_subgraph = test_adapter
        .blocks_cache
        .extract_mc_block_subgraph_for_sync(&mc_block_id_1);
    assert!(matches!(
        extracted_subgraph,
        McBlockSubgraphExtract::Extracted(_)
    ));

    test_adapter
        .mq_adapter
        .commit_diff(
            [
                TopBlockIdUpdated {
                    block: TopBlockId {
                        ref_by_mc_seqno: mc_block_id_1.seqno,
                        block_id: mc_block_id_1,
                    },
                    updated: true,
                },
                TopBlockIdUpdated {
                    block: TopBlockId {
                        ref_by_mc_seqno: mc_block_id_1.seqno,
                        block_id: test_adapter.last_sc_block_id,
                    },
                    updated: true,
                },
            ]
            .into_iter()
            .collect(),
            &partitions,
        )
        .unwrap();

    //---------
    // CASE 02: emulate receiving some shard blocks and master blocks from bc with further queue restore on sync
    //          first required shard diff 02 is below last applied 03
    //---------

    // shard processed to shard block 02
    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_sc_blocks.get(&2).unwrap());
    // shard processed to master block 01
    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_mc_blocks.get(&1).unwrap());

    if omit_shard_master_frontier {
        test_adapter
            .processed_to_stuff
            .remove_sc_processed_to(ShardIdent::MASTERCHAIN);
    }

    let next_mc_block_id = BlockId {
        seqno: last_mc_block_stuff.data.id().seqno + 1,
        ..Default::default()
    };

    // receive shard block 04
    let generated_block_info = test_adapter.gen_shard_block(
        shard,
        4,
        last_sc_block_stuff.prev_block_info(),
        last_mc_block_stuff.prev_block_info(),
        10,
    );
    StoreBlockResult {
        block_stuff: last_sc_block_stuff,
        ..
    } = test_adapter
        .store_as_received(&next_mc_block_id, generated_block_info)
        .await;

    if omit_shard_master_frontier {
        test_adapter
            .processed_to_stuff
            .set_processed_to(shard, test_adapter.last_mc_blocks.get(&1).unwrap());
    }

    // master processed to shard block 04, and master block 02
    test_adapter.processed_to_stuff.set_processed_to(
        ShardIdent::MASTERCHAIN,
        test_adapter.last_sc_blocks.get(&4).unwrap(),
    );
    test_adapter.processed_to_stuff.set_processed_to(
        ShardIdent::MASTERCHAIN,
        test_adapter.last_mc_blocks.get(&2).unwrap(),
    );

    // check top shard blocks info for next master block 03
    let next_mc_block_id_short = BlockIdShort {
        shard: ShardIdent::MASTERCHAIN,
        seqno: 3,
    };
    let top_sc_blocks_info = test_adapter
        .blocks_cache
        .get_top_shard_blocks_info_for_mc_block(next_mc_block_id_short)
        .unwrap();
    assert_eq!(top_sc_blocks_info.len(), 0); // we do not use received shard blocks to collate master

    // receive master block 03
    let top_sc_block_updated = true;
    let generated_block_info = test_adapter.gen_master_block(
        3,
        last_mc_block_stuff.prev_block_info(),
        &last_sc_block_stuff.data,
        top_sc_block_updated,
        false,
        5,
    );
    let mc_block_id_3 = *generated_block_info.block_stuff.id();
    StoreBlockResult {
        block_stuff: last_mc_block_stuff,
        ..
    } = test_adapter
        .store_as_received(&mc_block_id_3, generated_block_info)
        .await;

    // check top shard blocks of stored master block 03
    let top_sc_blocks = test_adapter
        .blocks_cache
        .get_top_shard_blocks(test_adapter.last_mc_block_id.as_short_id());
    assert!(top_sc_blocks.is_some());
    let top_sc_blocks = top_sc_blocks.unwrap();
    let top_sc_block_seqno = top_sc_blocks.get(&shard);
    assert_eq!(top_sc_block_seqno, Some(&4));

    // shard processed to shard block 02
    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_sc_blocks.get(&2).unwrap());
    // shard processed to master block 02
    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_mc_blocks.get(&2).unwrap());

    if omit_shard_master_frontier {
        test_adapter
            .processed_to_stuff
            .remove_sc_processed_to(ShardIdent::MASTERCHAIN);
    }

    // receive shard block 05
    let generated_block_info = test_adapter.gen_shard_block(
        shard,
        5,
        last_sc_block_stuff.prev_block_info(),
        last_mc_block_stuff.prev_block_info(),
        10,
    );

    let next_mc_block_id = BlockId {
        seqno: last_mc_block_stuff.data.id().seqno + 1,
        ..Default::default()
    };
    StoreBlockResult {
        block_stuff: last_sc_block_stuff,
        ..
    } = test_adapter
        .store_as_received(&next_mc_block_id, generated_block_info)
        .await;

    if omit_shard_master_frontier {
        test_adapter
            .processed_to_stuff
            .set_processed_to(shard, test_adapter.last_mc_blocks.get(&2).unwrap());
    }

    // master processed to shard block 05, and master block 03
    test_adapter.processed_to_stuff.set_processed_to(
        ShardIdent::MASTERCHAIN,
        test_adapter.last_sc_blocks.get(&5).unwrap(),
    );
    test_adapter.processed_to_stuff.set_processed_to(
        ShardIdent::MASTERCHAIN,
        test_adapter.last_mc_blocks.get(&3).unwrap(),
    );

    // receive master block 04
    let top_sc_block_updated = true;
    let generated_block_info = test_adapter.gen_master_block(
        4,
        last_mc_block_stuff.prev_block_info(),
        &last_sc_block_stuff.data,
        top_sc_block_updated,
        false,
        5,
    );
    let mc_block_id_4 = *generated_block_info.block_stuff.id();
    StoreBlockResult {
        block_stuff: last_mc_block_stuff,
        ..
    } = test_adapter
        .store_as_received(&mc_block_id_4, generated_block_info)
        .await;

    // shard processed to shard block 02
    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_sc_blocks.get(&2).unwrap());
    // shard processed to master block 04
    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_mc_blocks.get(&4).unwrap());

    if omit_shard_master_frontier {
        test_adapter
            .processed_to_stuff
            .remove_sc_processed_to(ShardIdent::MASTERCHAIN);
    }

    // receive shard block 06
    let generated_block_info = test_adapter.gen_shard_block(
        shard,
        6,
        last_sc_block_stuff.prev_block_info(),
        last_mc_block_stuff.prev_block_info(),
        10,
    );

    let next_mc_block_id = BlockId {
        seqno: last_mc_block_stuff.data.id().seqno + 1,
        ..Default::default()
    };
    StoreBlockResult {
        block_stuff: last_sc_block_stuff,
        ..
    } = test_adapter
        .store_as_received(&next_mc_block_id, generated_block_info)
        .await;

    if omit_shard_master_frontier {
        test_adapter
            .processed_to_stuff
            .set_processed_to(shard, test_adapter.last_mc_blocks.get(&4).unwrap());
    }

    // master processed to shard block 05, and master block 03
    test_adapter.processed_to_stuff.set_processed_to(
        ShardIdent::MASTERCHAIN,
        test_adapter.last_sc_blocks.get(&5).unwrap(),
    );
    test_adapter.processed_to_stuff.set_processed_to(
        ShardIdent::MASTERCHAIN,
        test_adapter.last_mc_blocks.get(&3).unwrap(),
    );

    // receive master block 05
    let top_sc_block_updated = true;
    let generated_block_info = test_adapter.gen_master_block(
        5,
        last_mc_block_stuff.prev_block_info(),
        &last_sc_block_stuff.data,
        top_sc_block_updated,
        false,
        5,
    );
    let mc_block_id_5 = *generated_block_info.block_stuff.id();
    StoreBlockResult {
        block_stuff: last_mc_block_stuff,
        ..
    } = test_adapter
        .store_as_received(&mc_block_id_5, generated_block_info)
        .await;

    if prune_early_blocks {
        // Restart from the persisted queue at MC 2 after GC removes older blocks.
        let old_shard_block_id = test_adapter.last_sc_blocks.get(&3).unwrap().id();
        assert!(
            test_adapter
                .mq_adapter
                .is_diff_exists(&old_shard_block_id.as_short_id())
                .unwrap(),
            "the pruned block's diff must be persisted"
        );
        *test_adapter.state_adapter.init_block_id.lock() =
            Some(*test_adapter.last_mc_blocks.get(&2).unwrap().id());
        test_adapter
            .state_adapter
            .storage
            .get_mut(&shard)
            .unwrap()
            .retain(|seqno, _| *seqno > 3);
        test_adapter
            .state_adapter
            .storage
            .get_mut(&ShardIdent::MASTERCHAIN)
            .unwrap()
            .retain(|seqno, _| *seqno >= 2);
        assert!(
            test_adapter
                .state_adapter
                .get_ref_by_mc_seqno(test_adapter.last_sc_blocks.get(&3).unwrap().id())
                .await
                .unwrap()
                .is_none()
        );
    }

    // restore queue in case of sync
    tracing::trace!("queue restore - case 02");
    let first_applied_mc_block_key = test_adapter
        .last_mc_blocks
        .get(&3)
        .unwrap()
        .id()
        .as_short_id();
    tracing::trace!("first_applied_mc_block_key: {}", first_applied_mc_block_key);
    let last_applied_mc_block_key = test_adapter
        .last_mc_blocks
        .get(&5)
        .unwrap()
        .id()
        .as_short_id();
    tracing::trace!("last_applied_mc_block_key: {}", last_applied_mc_block_key);
    let all_shards_processed_to_by_partitions =
        TestCollationManager::get_all_shards_processed_to_by_partitions_for_mc_block(
            &last_applied_mc_block_key,
            &test_adapter.blocks_cache,
            test_adapter.state_adapter.clone(),
        )
        .await
        .unwrap();
    tracing::trace!(
        "all_shards_processed_to_by_partitions: {:?}",
        all_shards_processed_to_by_partitions,
    );
    if omit_shard_master_frontier {
        let (_, shard_frontiers) = all_shards_processed_to_by_partitions
            .get(&shard)
            .expect("authenticated destination top must be present");
        assert!(
            shard_frontiers
                .values()
                .all(|partition| !partition.contains_key(&ShardIdent::MASTERCHAIN)),
            "negative control requires every destination-top partition to omit the masterchain source"
        );

        let (_, master_frontiers) = all_shards_processed_to_by_partitions
            .get(&ShardIdent::MASTERCHAIN)
            .expect("authenticated master top must be present");
        assert!(
            master_frontiers
                .values()
                .all(|partition| partition.contains_key(&ShardIdent::MASTERCHAIN)),
            "master top must contribute the higher present-only frontier"
        );
    }
    let min_processed_to_by_shards =
        find_min_processed_to_by_shards(&all_shards_processed_to_by_partitions);
    if prune_early_blocks {
        assert_eq!(
            min_processed_to_by_shards.get(&ShardIdent::MASTERCHAIN),
            Some(&QueueKey::MIN),
            "missing source contribution must produce the default frontier"
        );
    }
    tracing::trace!(
        "min_processed_to_by_shards: {:?}",
        min_processed_to_by_shards,
    );
    let before_tail_block_ids = test_adapter
        .blocks_cache
        .read_before_tail_ids_of_mc_block(&first_applied_mc_block_key)
        .unwrap();
    if prune_early_blocks {
        assert!(
            before_tail_block_ids
                .values()
                .any(|(_, ids)| ids.iter().any(|id| { id.shard == shard && id.seqno == 3 }))
        );
    }
    tracing::trace!("before_tail_block_ids: {:?}", before_tail_block_ids);
    let queue_diffs_applied_to_mc_block_id = *test_adapter.last_mc_blocks.get(&2).unwrap().id();
    let queue_diffs_applied_to_top_blocks = TestCollationManager::get_top_blocks_seqno(
        &queue_diffs_applied_to_mc_block_id,
        &test_adapter.blocks_cache,
        test_adapter.state_adapter.clone(),
    )
    .await
    .unwrap();
    tracing::trace!(
        "queue_diffs_applied_to_top_blocks: {:?}",
        queue_diffs_applied_to_top_blocks,
    );
    let queue_restore_res = TestCollationManager::restore_queue(RestoreQueueContext {
        blocks_cache: &test_adapter.blocks_cache,
        state_node_adapter: test_adapter.state_adapter.clone(),
        mq_adapter: test_adapter.mq_adapter.clone(),
        from_mc_block_seqno: first_applied_mc_block_key.seqno,
        min_processed_to_by_shards,
        before_tail_block_ids,
        queue_diffs_applied_to_top_blocks: if prune_early_blocks {
            Default::default()
        } else {
            queue_diffs_applied_to_top_blocks.unwrap_or_default()
        },
        slowdown_restore_queue_ms: None,
    })
    .await
    .unwrap();

    if prune_early_blocks {
        assert!(
            queue_restore_res.last_mc_state.is_some(),
            "restore cancelled after GC"
        );
        return;
    }

    assert!(
        !queue_restore_res
            .applied_diffs_ids
            .contains(test_adapter.last_sc_blocks.get(&2).unwrap().id())
    );
    assert!(
        !queue_restore_res
            .applied_diffs_ids
            .contains(test_adapter.last_sc_blocks.get(&3).unwrap().id())
    );
    assert!(
        queue_restore_res
            .applied_diffs_ids
            .contains(test_adapter.last_sc_blocks.get(&4).unwrap().id())
    );
    assert!(
        queue_restore_res
            .applied_diffs_ids
            .contains(test_adapter.last_sc_blocks.get(&5).unwrap().id())
    );
    assert!(
        queue_restore_res
            .applied_diffs_ids
            .contains(test_adapter.last_sc_blocks.get(&6).unwrap().id())
    );
    if omit_shard_master_frontier {
        assert!(
            queue_restore_res
                .applied_diffs_ids
                .contains(test_adapter.last_mc_blocks.get(&3).unwrap().id()),
            "a masterchain diff cannot be skipped while an authenticated destination top lacks the masterchain processed_upto contribution"
        );
    } else {
        assert!(
            !queue_restore_res
                .applied_diffs_ids
                .contains(test_adapter.last_mc_blocks.get(&3).unwrap().id())
        );
    }
    assert!(
        queue_restore_res
            .applied_diffs_ids
            .contains(test_adapter.last_mc_blocks.get(&4).unwrap().id())
    );
    assert!(
        queue_restore_res
            .applied_diffs_ids
            .contains(test_adapter.last_mc_blocks.get(&5).unwrap().id())
    );

    test_adapter
        .blocks_cache
        .remove_next_collated_blocks_from_cache(&queue_restore_res.synced_to_blocks_keys);
    test_adapter.blocks_cache.gc_prev_blocks();

    //---------
    // CASE 03: emulate receiving some shard blocks and master blocks from bc with further queue restore on sync
    //          when first required shard diff 10 will be above last applied 07
    //---------

    // shard processed to shard block 06
    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_sc_blocks.get(&6).unwrap());
    // shard processed to master block 05
    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_mc_blocks.get(&5).unwrap());

    // collate shard block 07
    let generated_block_info = test_adapter.gen_shard_block(
        shard,
        7,
        test_adapter
            .last_sc_blocks
            .get(&6)
            .unwrap()
            .prev_block_info(),
        last_mc_block_stuff.prev_block_info(),
        10,
    );
    test_adapter.store_as_candidate(generated_block_info.clone());

    // received shard block 07
    let generated_block_info = test_adapter.gen_shard_block(
        shard,
        7,
        test_adapter
            .last_sc_blocks
            .get(&6)
            .unwrap()
            .prev_block_info(),
        last_mc_block_stuff.prev_block_info(),
        10,
    );
    let next_mc_block_id = BlockId {
        seqno: last_mc_block_stuff.data.id().seqno + 1,
        ..Default::default()
    };
    let store_res = test_adapter
        .store_as_received(&next_mc_block_id, generated_block_info)
        .await;
    last_sc_block_stuff = store_res.block_stuff;

    // clear uncommitted state because of block mismatch
    assert!(store_res.block_mismatch);
    test_adapter
        .mq_adapter
        .clear_uncommitted_state(&[])
        .unwrap();

    // shard processed to shard block 07
    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_sc_blocks.get(&7).unwrap());
    // shard processed to master block 05
    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_mc_blocks.get(&5).unwrap());

    // received shard block 08
    let generated_block_info = test_adapter.gen_shard_block(
        shard,
        8,
        last_sc_block_stuff.prev_block_info(),
        last_mc_block_stuff.prev_block_info(),
        10,
    );

    let next_mc_block_id = BlockId {
        seqno: last_mc_block_stuff.data.id().seqno + 1,
        ..Default::default()
    };
    StoreBlockResult {
        block_stuff: last_sc_block_stuff,
        ..
    } = test_adapter
        .store_as_received(&next_mc_block_id, generated_block_info)
        .await;

    // master processed to shard block 08, and master block 05
    test_adapter.processed_to_stuff.set_processed_to(
        ShardIdent::MASTERCHAIN,
        test_adapter.last_sc_blocks.get(&8).unwrap(),
    );
    test_adapter.processed_to_stuff.set_processed_to(
        ShardIdent::MASTERCHAIN,
        test_adapter.last_mc_blocks.get(&5).unwrap(),
    );

    // receive master block 06
    let top_sc_block_updated = true;
    let generated_block_info = test_adapter.gen_master_block(
        6,
        last_mc_block_stuff.prev_block_info(),
        &last_sc_block_stuff.data,
        top_sc_block_updated,
        false,
        5,
    );
    let mc_block_id_6 = *generated_block_info.block_stuff.id();
    StoreBlockResult {
        block_stuff: last_mc_block_stuff,
        ..
    } = test_adapter
        .store_as_received(&mc_block_id_6, generated_block_info)
        .await;

    // master processed to shard block 08, and master block 06
    test_adapter.processed_to_stuff.set_processed_to(
        ShardIdent::MASTERCHAIN,
        test_adapter.last_sc_blocks.get(&8).unwrap(),
    );
    test_adapter.processed_to_stuff.set_processed_to(
        ShardIdent::MASTERCHAIN,
        test_adapter.last_mc_blocks.get(&5).unwrap(),
    );

    // receive master block 07
    let top_sc_block_updated = false;
    let generated_block_info = test_adapter.gen_master_block(
        7,
        last_mc_block_stuff.prev_block_info(),
        &last_sc_block_stuff.data,
        top_sc_block_updated,
        false,
        5,
    );
    let mc_block_id_7 = *generated_block_info.block_stuff.id();
    StoreBlockResult {
        block_stuff: last_mc_block_stuff,
        ..
    } = test_adapter
        .store_as_received(&mc_block_id_7, generated_block_info)
        .await;

    // shard processed to shard block 08
    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_sc_blocks.get(&8).unwrap());
    // shard processed to master block 05
    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_mc_blocks.get(&5).unwrap());

    // received shard block 09
    let generated_block_info = test_adapter.gen_shard_block(
        shard,
        9,
        last_sc_block_stuff.prev_block_info(),
        last_mc_block_stuff.prev_block_info(),
        10,
    );

    let next_mc_block_id = BlockId {
        seqno: last_mc_block_stuff.data.id().seqno + 1,
        ..Default::default()
    };
    StoreBlockResult {
        block_stuff: last_sc_block_stuff,
        ..
    } = test_adapter
        .store_as_received(&next_mc_block_id, generated_block_info)
        .await;

    // shard processed to shard block 09
    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_sc_blocks.get(&9).unwrap());
    // shard processed to master block 06
    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_mc_blocks.get(&6).unwrap());

    // received shard block 10
    let generated_block_info = test_adapter.gen_shard_block(
        shard,
        10,
        last_sc_block_stuff.prev_block_info(),
        last_mc_block_stuff.prev_block_info(),
        10,
    );
    StoreBlockResult {
        block_stuff: last_sc_block_stuff,
        ..
    } = test_adapter
        .store_as_received(&next_mc_block_id, generated_block_info)
        .await;

    // master processed to shard block 09, and master block 07
    test_adapter.processed_to_stuff.set_processed_to(
        ShardIdent::MASTERCHAIN,
        test_adapter.last_sc_blocks.get(&9).unwrap(),
    );
    test_adapter.processed_to_stuff.set_processed_to(
        ShardIdent::MASTERCHAIN,
        test_adapter.last_mc_blocks.get(&7).unwrap(),
    );

    // receive master block 08
    let top_sc_block_updated = true;
    let generated_block_info = test_adapter.gen_master_block(
        8,
        last_mc_block_stuff.prev_block_info(),
        &last_sc_block_stuff.data,
        top_sc_block_updated,
        false,
        5,
    );
    let mc_block_id_8 = *generated_block_info.block_stuff.id();
    StoreBlockResult {
        block_stuff: last_mc_block_stuff,
        ..
    } = test_adapter
        .store_as_received(&mc_block_id_8, generated_block_info)
        .await;

    // shard processed to shard block 09
    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_sc_blocks.get(&9).unwrap());
    // shard processed to master block 07
    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_mc_blocks.get(&7).unwrap());

    // received shard block 11
    let generated_block_info = test_adapter.gen_shard_block(
        shard,
        11,
        last_sc_block_stuff.prev_block_info(),
        last_mc_block_stuff.prev_block_info(),
        10,
    );

    let next_mc_block_id = BlockId {
        seqno: last_mc_block_stuff.data.id().seqno + 1,
        ..Default::default()
    };
    StoreBlockResult {
        block_stuff: last_sc_block_stuff,
        ..
    } = test_adapter
        .store_as_received(&next_mc_block_id, generated_block_info)
        .await;

    // shard processed to shard block 09
    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_sc_blocks.get(&9).unwrap());
    // shard processed to master block 08
    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_mc_blocks.get(&8).unwrap());

    // received shard block 12
    let generated_block_info = test_adapter.gen_shard_block(
        shard,
        12,
        last_sc_block_stuff.prev_block_info(),
        last_mc_block_stuff.prev_block_info(),
        10,
    );
    StoreBlockResult {
        block_stuff: last_sc_block_stuff,
        ..
    } = test_adapter
        .store_as_received(&next_mc_block_id, generated_block_info)
        .await;

    // master processed to shard block 11, and master block 07
    test_adapter.processed_to_stuff.set_processed_to(
        ShardIdent::MASTERCHAIN,
        test_adapter.last_sc_blocks.get(&11).unwrap(),
    );
    test_adapter.processed_to_stuff.set_processed_to(
        ShardIdent::MASTERCHAIN,
        test_adapter.last_mc_blocks.get(&7).unwrap(),
    );

    // receive master block 09
    let top_sc_block_updated = true;
    let generated_block_info = test_adapter.gen_master_block(
        9,
        last_mc_block_stuff.prev_block_info(),
        &last_sc_block_stuff.data,
        top_sc_block_updated,
        false,
        5,
    );
    let mc_block_id_9 = *generated_block_info.block_stuff.id();
    StoreBlockResult {
        block_stuff: last_mc_block_stuff,
        ..
    } = test_adapter
        .store_as_received(&mc_block_id_9, generated_block_info)
        .await;

    // restore queue in case of sync
    tracing::trace!("queue restore - case 03");
    let first_applied_mc_block_key = test_adapter
        .last_mc_blocks
        .get(&6)
        .unwrap()
        .id()
        .as_short_id();
    tracing::trace!("first_applied_mc_block_key: {}", first_applied_mc_block_key);
    let last_applied_mc_block_key = test_adapter
        .last_mc_blocks
        .get(&9)
        .unwrap()
        .id()
        .as_short_id();
    tracing::trace!("last_applied_mc_block_key: {}", last_applied_mc_block_key);
    let all_shards_processed_to_by_partitions =
        TestCollationManager::get_all_shards_processed_to_by_partitions_for_mc_block(
            &last_applied_mc_block_key,
            &test_adapter.blocks_cache,
            test_adapter.state_adapter.clone(),
        )
        .await
        .unwrap();
    tracing::trace!(
        "all_shards_processed_to_by_partitions: {:?}",
        all_shards_processed_to_by_partitions,
    );
    let min_processed_to_by_shards =
        find_min_processed_to_by_shards(&all_shards_processed_to_by_partitions);
    tracing::trace!(
        "min_processed_to_by_shards: {:?}",
        min_processed_to_by_shards,
    );
    let before_tail_block_ids = test_adapter
        .blocks_cache
        .read_before_tail_ids_of_mc_block(&first_applied_mc_block_key)
        .unwrap();
    tracing::trace!("before_tail_block_ids: {:?}", before_tail_block_ids);
    let queue_diffs_applied_to_mc_block_id = *test_adapter.last_mc_blocks.get(&5).unwrap().id();
    let queue_diffs_applied_to_top_blocks = TestCollationManager::get_top_blocks_seqno(
        &queue_diffs_applied_to_mc_block_id,
        &test_adapter.blocks_cache,
        test_adapter.state_adapter.clone(),
    )
    .await
    .unwrap();
    tracing::trace!(
        "queue_diffs_applied_to_top_blocks: {:?}",
        queue_diffs_applied_to_top_blocks,
    );
    let queue_restore_res = TestCollationManager::restore_queue(RestoreQueueContext {
        blocks_cache: &test_adapter.blocks_cache,
        state_node_adapter: test_adapter.state_adapter.clone(),
        mq_adapter: test_adapter.mq_adapter.clone(),
        from_mc_block_seqno: first_applied_mc_block_key.seqno,
        min_processed_to_by_shards,
        before_tail_block_ids,
        queue_diffs_applied_to_top_blocks: queue_diffs_applied_to_top_blocks.unwrap_or_default(),
        slowdown_restore_queue_ms: None,
    })
    .await
    .unwrap();

    assert!(
        !queue_restore_res
            .applied_diffs_ids
            .contains(test_adapter.last_sc_blocks.get(&7).unwrap().id())
    );
    assert!(
        !queue_restore_res
            .applied_diffs_ids
            .contains(test_adapter.last_sc_blocks.get(&8).unwrap().id())
    );
    assert!(
        !queue_restore_res
            .applied_diffs_ids
            .contains(test_adapter.last_sc_blocks.get(&9).unwrap().id())
    );
    assert!(
        queue_restore_res
            .applied_diffs_ids
            .contains(test_adapter.last_sc_blocks.get(&10).unwrap().id())
    );
    assert!(
        queue_restore_res
            .applied_diffs_ids
            .contains(test_adapter.last_sc_blocks.get(&11).unwrap().id())
    );
    assert!(
        queue_restore_res
            .applied_diffs_ids
            .contains(test_adapter.last_sc_blocks.get(&12).unwrap().id())
    );
    assert!(
        !queue_restore_res
            .applied_diffs_ids
            .contains(test_adapter.last_mc_blocks.get(&6).unwrap().id())
    );
    assert!(
        !queue_restore_res
            .applied_diffs_ids
            .contains(test_adapter.last_mc_blocks.get(&7).unwrap().id())
    );
    assert!(
        queue_restore_res
            .applied_diffs_ids
            .contains(test_adapter.last_mc_blocks.get(&8).unwrap().id())
    );
    assert!(
        queue_restore_res
            .applied_diffs_ids
            .contains(test_adapter.last_mc_blocks.get(&9).unwrap().id())
    );

    test_adapter
        .blocks_cache
        .remove_next_collated_blocks_from_cache(&queue_restore_res.synced_to_blocks_keys);
    test_adapter.blocks_cache.gc_prev_blocks();

    //---------
    // CASE 04: emulate node restart (block cache will be empty)
    //          node collates master block 10 but does not validate and commit it
    //          then it stops
    //          then bc produces master block 11, but node is down and does not receive it
    //          then node starts
    //          then bc produces master block 12, node receives it and run sync
    //          queue will be applied to master block 10 but committed to master block 09
    //          we should apply diffs from master block 10 (and shard block 13) again
    //---------

    // shard processed to shard block 10
    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_sc_blocks.get(&10).unwrap());
    // shard processed to master block 08
    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_mc_blocks.get(&8).unwrap());

    // collate shard block 13
    let generated_block_info = test_adapter.gen_shard_block(
        shard,
        13,
        last_sc_block_stuff.prev_block_info(),
        last_mc_block_stuff.prev_block_info(),
        10,
    );
    StoreBlockResult {
        block_stuff: last_sc_block_stuff,
        ..
    } = test_adapter.store_as_candidate(generated_block_info);

    // master processed to shard block 12, and master block 07
    test_adapter.processed_to_stuff.set_processed_to(
        ShardIdent::MASTERCHAIN,
        test_adapter.last_sc_blocks.get(&12).unwrap(),
    );
    test_adapter.processed_to_stuff.set_processed_to(
        ShardIdent::MASTERCHAIN,
        test_adapter.last_mc_blocks.get(&7).unwrap(),
    );

    // collate master block 10
    let top_sc_block_updated = true;
    let generated_block_info = test_adapter.gen_master_block(
        10,
        last_mc_block_stuff.prev_block_info(),
        &last_sc_block_stuff.data,
        top_sc_block_updated,
        false,
        5,
    );
    StoreBlockResult {
        block_stuff: last_mc_block_stuff,
        ..
    } = test_adapter.store_as_candidate(generated_block_info);

    // node was stopped here, blocks cache was dropped
    test_adapter.blocks_cache = BlocksCache::new(&Default::default());

    // shard processed to shard block 10
    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_sc_blocks.get(&10).unwrap());
    // shard processed to master block 09
    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_mc_blocks.get(&9).unwrap());

    // create shard block 14 but do not receive it (will not be stored into cache)
    let generated_block_info = test_adapter.gen_shard_block(
        shard,
        14,
        last_sc_block_stuff.prev_block_info(),
        last_mc_block_stuff.prev_block_info(),
        10,
    );
    last_sc_block_stuff = generated_block_info.block_stuff;
    test_adapter.save_last_info(&last_sc_block_stuff);

    // master processed to shard block 14, and master block 08
    test_adapter.processed_to_stuff.set_processed_to(
        ShardIdent::MASTERCHAIN,
        test_adapter.last_sc_blocks.get(&14).unwrap(),
    );
    test_adapter.processed_to_stuff.set_processed_to(
        ShardIdent::MASTERCHAIN,
        test_adapter.last_mc_blocks.get(&8).unwrap(),
    );

    // create master block 11 but do not receive it (will not be stored into cache)
    let top_sc_block_updated = true;
    let generated_block_info = test_adapter.gen_master_block(
        11,
        last_mc_block_stuff.prev_block_info(),
        &last_sc_block_stuff.data,
        top_sc_block_updated,
        false,
        5,
    );
    last_mc_block_stuff = generated_block_info.block_stuff;
    test_adapter.save_last_info(&last_mc_block_stuff);

    // check that master block 11 subgraph does not exists
    let extract_res = test_adapter
        .blocks_cache
        .extract_mc_block_subgraph_for_sync(&test_adapter.last_mc_block_id);
    assert!(matches!(
        extract_res,
        McBlockSubgraphExtract::AlreadyExtracted
    ));

    // we should clear queue uncommitted state on node start
    test_adapter
        .mq_adapter
        .clear_uncommitted_state(&[])
        .unwrap();

    // shard processed to shard block 11
    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_sc_blocks.get(&11).unwrap());
    // shard processed to master block 11
    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_mc_blocks.get(&11).unwrap());

    // receive shard block 15
    let generated_block_info = test_adapter.gen_shard_block(
        shard,
        15,
        last_sc_block_stuff.prev_block_info(),
        last_mc_block_stuff.prev_block_info(),
        10,
    );

    let next_mc_block_id = BlockId {
        seqno: last_mc_block_stuff.data.id().seqno + 1,
        ..Default::default()
    };

    StoreBlockResult {
        block_stuff: last_sc_block_stuff,
        ..
    } = test_adapter
        .store_as_received(&next_mc_block_id, generated_block_info)
        .await;

    // shard processed to shard block 12
    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_sc_blocks.get(&12).unwrap());
    // shard processed to master block 11
    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_mc_blocks.get(&11).unwrap());

    // receive shard block 16
    let generated_block_info = test_adapter.gen_shard_block(
        shard,
        16,
        last_sc_block_stuff.prev_block_info(),
        last_mc_block_stuff.prev_block_info(),
        10,
    );
    StoreBlockResult {
        block_stuff: last_sc_block_stuff,
        ..
    } = test_adapter
        .store_as_received(&next_mc_block_id, generated_block_info)
        .await;

    // master processed to shard block 16, and master block 09
    test_adapter.processed_to_stuff.set_processed_to(
        ShardIdent::MASTERCHAIN,
        test_adapter.last_sc_blocks.get(&16).unwrap(),
    );
    test_adapter.processed_to_stuff.set_processed_to(
        ShardIdent::MASTERCHAIN,
        test_adapter.last_mc_blocks.get(&9).unwrap(),
    );

    // receive master block 12
    let top_sc_block_updated = true;
    let generated_block_info = test_adapter.gen_master_block(
        12,
        last_mc_block_stuff.prev_block_info(),
        &last_sc_block_stuff.data,
        top_sc_block_updated,
        false,
        5,
    );
    let mc_block_id_12 = *generated_block_info.block_stuff.id();
    StoreBlockResult {
        block_stuff: last_mc_block_stuff,
        ..
    } = test_adapter
        .store_as_received(&mc_block_id_12, generated_block_info)
        .await;

    // restore queue in case of sync
    tracing::trace!("queue restore - case 04");
    let first_applied_mc_block_key = test_adapter
        .last_mc_blocks
        .get(&12)
        .unwrap()
        .id()
        .as_short_id();
    tracing::trace!("first_applied_mc_block_key: {}", first_applied_mc_block_key);
    let last_applied_mc_block_key = test_adapter
        .last_mc_blocks
        .get(&12)
        .unwrap()
        .id()
        .as_short_id();
    tracing::trace!("last_applied_mc_block_key: {}", last_applied_mc_block_key);
    let all_shards_processed_to_by_partitions =
        TestCollationManager::get_all_shards_processed_to_by_partitions_for_mc_block(
            &last_applied_mc_block_key,
            &test_adapter.blocks_cache,
            test_adapter.state_adapter.clone(),
        )
        .await
        .unwrap();
    tracing::trace!(
        "all_shards_processed_to_by_partitions: {:?}",
        all_shards_processed_to_by_partitions,
    );
    let min_processed_to_by_shards =
        find_min_processed_to_by_shards(&all_shards_processed_to_by_partitions);
    tracing::trace!(
        "min_processed_to_by_shards: {:?}",
        min_processed_to_by_shards,
    );
    let before_tail_block_ids = test_adapter
        .blocks_cache
        .read_before_tail_ids_of_mc_block(&first_applied_mc_block_key)
        .unwrap();
    tracing::trace!("before_tail_block_ids: {:?}", before_tail_block_ids);
    let queue_diffs_applied_to_mc_block_id = test_adapter
        .mq_adapter
        .get_last_committed_mc_block_id()
        .unwrap()
        .unwrap();
    assert_eq!(
        queue_diffs_applied_to_mc_block_id,
        *test_adapter.last_mc_blocks.get(&9).unwrap().id()
    );
    let queue_diffs_applied_to_top_blocks = TestCollationManager::get_top_blocks_seqno(
        &queue_diffs_applied_to_mc_block_id,
        &test_adapter.blocks_cache,
        test_adapter.state_adapter.clone(),
    )
    .await
    .unwrap();
    tracing::trace!(
        "queue_diffs_applied_to_top_blocks: {:?}",
        queue_diffs_applied_to_top_blocks,
    );
    let queue_restore_res = TestCollationManager::restore_queue(RestoreQueueContext {
        blocks_cache: &test_adapter.blocks_cache,
        state_node_adapter: test_adapter.state_adapter.clone(),
        mq_adapter: test_adapter.mq_adapter.clone(),
        from_mc_block_seqno: first_applied_mc_block_key.seqno,
        min_processed_to_by_shards,
        before_tail_block_ids,
        queue_diffs_applied_to_top_blocks: queue_diffs_applied_to_top_blocks.unwrap_or_default(),
        slowdown_restore_queue_ms: None,
    })
    .await
    .unwrap();

    assert!(
        !queue_restore_res
            .applied_diffs_ids
            .contains(test_adapter.last_sc_blocks.get(&12).unwrap().id())
    );
    assert!(
        queue_restore_res
            .applied_diffs_ids
            .contains(test_adapter.last_sc_blocks.get(&13).unwrap().id())
    );
    assert!(
        queue_restore_res
            .applied_diffs_ids
            .contains(test_adapter.last_sc_blocks.get(&14).unwrap().id())
    );
    assert!(
        queue_restore_res
            .applied_diffs_ids
            .contains(test_adapter.last_sc_blocks.get(&15).unwrap().id())
    );
    assert!(
        queue_restore_res
            .applied_diffs_ids
            .contains(test_adapter.last_sc_blocks.get(&16).unwrap().id())
    );
    assert!(
        !queue_restore_res
            .applied_diffs_ids
            .contains(test_adapter.last_mc_blocks.get(&9).unwrap().id())
    );
    assert!(
        queue_restore_res
            .applied_diffs_ids
            .contains(test_adapter.last_mc_blocks.get(&10).unwrap().id())
    );
    assert!(
        queue_restore_res
            .applied_diffs_ids
            .contains(test_adapter.last_mc_blocks.get(&11).unwrap().id())
    );
    assert!(
        queue_restore_res
            .applied_diffs_ids
            .contains(test_adapter.last_mc_blocks.get(&12).unwrap().id())
    );

    test_adapter
        .blocks_cache
        .remove_next_collated_blocks_from_cache(&queue_restore_res.synced_to_blocks_keys);
    test_adapter.blocks_cache.gc_prev_blocks();

    //---------
    // CASE 05: emulate node restart after producing incorrect ahsrd block
    //          node collates shard block 17 that will be incorrect
    //          then it stops
    //          then bc produces different shard block 17
    //          then produces more blocks up to shard block 19 and master block 14
    //          then node starts
    //          then bc produces shard block 21 and master block 15, node receives it and run sync
    //          minimal required shard block 16 and master block 15
    //          we should apply shard diffs from 17, master diffs from 15
    //---------

    // shard processed to shard block 14
    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_sc_blocks.get(&14).unwrap());
    // shard processed to master block 11
    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_mc_blocks.get(&11).unwrap());

    // collate shard block 17
    let generated_block_info = test_adapter.gen_shard_block(
        shard,
        17,
        last_sc_block_stuff.prev_block_info(),
        last_mc_block_stuff.prev_block_info(),
        10,
    );
    test_adapter.store_as_candidate(generated_block_info);

    // node was stopped here, blocks cache was dropped
    test_adapter.blocks_cache = BlocksCache::new(&Default::default());

    // create different shard block 17 but do not receive it (will not be stored into cache)
    let generated_block_info = test_adapter.gen_shard_block(
        shard,
        17,
        last_sc_block_stuff.prev_block_info(),
        last_mc_block_stuff.prev_block_info(),
        10,
    );
    last_sc_block_stuff = generated_block_info.block_stuff;
    test_adapter.save_last_info(&last_sc_block_stuff);

    // master processed to shard block 17, and master block 12
    test_adapter.processed_to_stuff.set_processed_to(
        ShardIdent::MASTERCHAIN,
        test_adapter.last_sc_blocks.get(&17).unwrap(),
    );
    test_adapter.processed_to_stuff.set_processed_to(
        ShardIdent::MASTERCHAIN,
        test_adapter.last_mc_blocks.get(&12).unwrap(),
    );

    // create master block 13 but do not receive it (will not be stored into cache)
    let top_sc_block_updated = true;
    let generated_block_info = test_adapter.gen_master_block(
        13,
        last_mc_block_stuff.prev_block_info(),
        &last_sc_block_stuff.data,
        top_sc_block_updated,
        false,
        5,
    );
    last_mc_block_stuff = generated_block_info.block_stuff;
    test_adapter.save_last_info(&last_mc_block_stuff);

    // shard processed to shard block 15
    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_sc_blocks.get(&15).unwrap());
    // shard processed to master block 12
    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_mc_blocks.get(&12).unwrap());

    // create shard block 18 but do not receive it (will not be stored into cache)
    let generated_block_info = test_adapter.gen_shard_block(
        shard,
        18,
        last_sc_block_stuff.prev_block_info(),
        last_mc_block_stuff.prev_block_info(),
        10,
    );
    last_sc_block_stuff = generated_block_info.block_stuff;
    test_adapter.save_last_info(&last_sc_block_stuff);

    // shard processed to shard block 15
    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_sc_blocks.get(&15).unwrap());
    // shard processed to master block 13
    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_mc_blocks.get(&13).unwrap());

    // create shard block 19 but do not receive it (will not be stored into cache)
    let generated_block_info = test_adapter.gen_shard_block(
        shard,
        19,
        last_sc_block_stuff.prev_block_info(),
        last_mc_block_stuff.prev_block_info(),
        10,
    );
    last_sc_block_stuff = generated_block_info.block_stuff;
    test_adapter.save_last_info(&last_sc_block_stuff);

    // master processed to shard block 19, and master block 13
    test_adapter.processed_to_stuff.set_processed_to(
        ShardIdent::MASTERCHAIN,
        test_adapter.last_sc_blocks.get(&19).unwrap(),
    );
    test_adapter.processed_to_stuff.set_processed_to(
        ShardIdent::MASTERCHAIN,
        test_adapter.last_mc_blocks.get(&13).unwrap(),
    );

    // create master block 14 but do not receive it (will not be stored into cache)
    let top_sc_block_updated = true;
    let generated_block_info = test_adapter.gen_master_block(
        14,
        last_mc_block_stuff.prev_block_info(),
        &last_sc_block_stuff.data,
        top_sc_block_updated,
        false,
        5,
    );
    last_mc_block_stuff = generated_block_info.block_stuff;
    test_adapter.save_last_info(&last_mc_block_stuff);

    // we should clear queue uncommitted state on node start
    test_adapter
        .mq_adapter
        .clear_uncommitted_state(&[])
        .unwrap();

    // shard processed to shard block 15
    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_sc_blocks.get(&15).unwrap());
    // shard processed to master block 13
    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_mc_blocks.get(&13).unwrap());

    // receive shard block 20
    let generated_block_info = test_adapter.gen_shard_block(
        shard,
        20,
        last_sc_block_stuff.prev_block_info(),
        last_mc_block_stuff.prev_block_info(),
        10,
    );
    let next_mc_block_id = BlockId {
        seqno: last_mc_block_stuff.data.id().seqno + 1,
        ..Default::default()
    };
    StoreBlockResult {
        block_stuff: last_sc_block_stuff,
        ..
    } = test_adapter
        .store_as_received(&next_mc_block_id, generated_block_info)
        .await;

    // shard processed to shard block 15
    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_sc_blocks.get(&15).unwrap());
    // shard processed to master block 14
    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_mc_blocks.get(&14).unwrap());

    // receive shard block 21
    let generated_block_info = test_adapter.gen_shard_block(
        shard,
        21,
        last_sc_block_stuff.prev_block_info(),
        last_mc_block_stuff.prev_block_info(),
        10,
    );
    StoreBlockResult {
        block_stuff: last_sc_block_stuff,
        ..
    } = test_adapter
        .store_as_received(&next_mc_block_id, generated_block_info)
        .await;

    // master processed to shard block 21, and master block 14
    test_adapter.processed_to_stuff.set_processed_to(
        ShardIdent::MASTERCHAIN,
        test_adapter.last_sc_blocks.get(&21).unwrap(),
    );
    test_adapter.processed_to_stuff.set_processed_to(
        ShardIdent::MASTERCHAIN,
        test_adapter.last_mc_blocks.get(&14).unwrap(),
    );

    // receive master block 15
    let top_sc_block_updated = true;
    let generated_block_info = test_adapter.gen_master_block(
        15,
        last_mc_block_stuff.prev_block_info(),
        &last_sc_block_stuff.data,
        top_sc_block_updated,
        false,
        5,
    );
    let mc_block_id_15 = *generated_block_info.block_stuff.id();
    StoreBlockResult {
        block_stuff: last_mc_block_stuff,
        ..
    } = test_adapter
        .store_as_received(&mc_block_id_15, generated_block_info)
        .await;
    let _ = &last_mc_block_stuff;

    // restore queue in case of sync
    tracing::trace!("queue restore - case 05");
    let first_applied_mc_block_key = test_adapter
        .last_mc_blocks
        .get(&15)
        .unwrap()
        .id()
        .as_short_id();
    tracing::trace!("first_applied_mc_block_key: {}", first_applied_mc_block_key);
    let last_applied_mc_block_key = test_adapter
        .last_mc_blocks
        .get(&15)
        .unwrap()
        .id()
        .as_short_id();
    tracing::trace!("last_applied_mc_block_key: {}", last_applied_mc_block_key);
    let all_shards_processed_to_by_partitions =
        TestCollationManager::get_all_shards_processed_to_by_partitions_for_mc_block(
            &last_applied_mc_block_key,
            &test_adapter.blocks_cache,
            test_adapter.state_adapter.clone(),
        )
        .await
        .unwrap();
    tracing::trace!(
        "all_processed_to_by_shards: {:?}",
        all_shards_processed_to_by_partitions,
    );
    let min_processed_to_by_shards =
        find_min_processed_to_by_shards(&all_shards_processed_to_by_partitions);
    tracing::trace!(
        "min_processed_to_by_shards: {:?}",
        min_processed_to_by_shards,
    );
    let before_tail_block_ids = test_adapter
        .blocks_cache
        .read_before_tail_ids_of_mc_block(&first_applied_mc_block_key)
        .unwrap();
    tracing::trace!("before_tail_block_ids: {:?}", before_tail_block_ids);
    let queue_diffs_applied_to_mc_block_id = test_adapter
        .mq_adapter
        .get_last_committed_mc_block_id()
        .unwrap()
        .unwrap();
    assert_eq!(
        queue_diffs_applied_to_mc_block_id,
        *test_adapter.last_mc_blocks.get(&12).unwrap().id()
    );
    let queue_diffs_applied_to_top_blocks = TestCollationManager::get_top_blocks_seqno(
        &queue_diffs_applied_to_mc_block_id,
        &test_adapter.blocks_cache,
        test_adapter.state_adapter.clone(),
    )
    .await
    .unwrap();
    tracing::trace!(
        "queue_diffs_applied_to_top_blocks: {:?}",
        queue_diffs_applied_to_top_blocks,
    );
    let queue_restore_res = TestCollationManager::restore_queue(RestoreQueueContext {
        blocks_cache: &test_adapter.blocks_cache,
        state_node_adapter: test_adapter.state_adapter.clone(),
        mq_adapter: test_adapter.mq_adapter.clone(),
        from_mc_block_seqno: first_applied_mc_block_key.seqno,
        min_processed_to_by_shards,
        before_tail_block_ids,
        queue_diffs_applied_to_top_blocks: queue_diffs_applied_to_top_blocks.unwrap_or_default(),
        slowdown_restore_queue_ms: None,
    })
    .await
    .unwrap();

    assert!(
        !queue_restore_res
            .applied_diffs_ids
            .contains(test_adapter.last_sc_blocks.get(&16).unwrap().id())
    );
    assert!(
        queue_restore_res
            .applied_diffs_ids
            .contains(test_adapter.last_sc_blocks.get(&17).unwrap().id())
    );
    assert!(
        queue_restore_res
            .applied_diffs_ids
            .contains(test_adapter.last_sc_blocks.get(&18).unwrap().id())
    );
    assert!(
        queue_restore_res
            .applied_diffs_ids
            .contains(test_adapter.last_sc_blocks.get(&19).unwrap().id())
    );
    assert!(
        queue_restore_res
            .applied_diffs_ids
            .contains(test_adapter.last_sc_blocks.get(&20).unwrap().id())
    );
    assert!(
        queue_restore_res
            .applied_diffs_ids
            .contains(test_adapter.last_sc_blocks.get(&21).unwrap().id())
    );
    assert!(
        !queue_restore_res
            .applied_diffs_ids
            .contains(test_adapter.last_mc_blocks.get(&12).unwrap().id())
    );
    assert!(
        !queue_restore_res
            .applied_diffs_ids
            .contains(test_adapter.last_mc_blocks.get(&13).unwrap().id())
    );
    assert!(
        !queue_restore_res
            .applied_diffs_ids
            .contains(test_adapter.last_mc_blocks.get(&14).unwrap().id())
    );
    assert!(
        queue_restore_res
            .applied_diffs_ids
            .contains(test_adapter.last_mc_blocks.get(&15).unwrap().id())
    );

    test_adapter
        .blocks_cache
        .remove_next_collated_blocks_from_cache(&queue_restore_res.synced_to_blocks_keys);
    test_adapter.blocks_cache.gc_prev_blocks();
}

type TestCollationManager = CollationManager<CollatorStdImplFactory, ValidatorStdImpl>;

#[derive(Clone)]
struct NoopValidator;

#[async_trait]
impl Validator for NoopValidator {
    fn add_session(&self, _info: AddSession<'_>) -> Result<()> {
        Ok(())
    }

    async fn validate(
        &self,
        _session_id: ValidationSessionId,
        _block_id: &BlockId,
    ) -> Result<ValidationStatus> {
        Ok(ValidationStatus::Skipped)
    }

    fn cancel_validation(
        &self,
        _before: &BlockIdShort,
        _session_id: Option<ValidationSessionId>,
    ) -> Result<()> {
        Ok(())
    }
}

type CleanupTestCollationManager = CollationManager<CollatorStdImplFactory, NoopValidator>;

#[tokio::test]
async fn test_skipped_validation_does_not_commit_collated_master() {
    try_init_test_tracing(tracing_subscriber::filter::LevelFilter::TRACE);

    // create queue, message factory, state adapter, and block cache fixtures
    let (mq_adapter, _tmp_dir) = create_test_queue_adapter::<EnqueuedMessage>()
        .await
        .unwrap();
    let msgs_factory =
        TestMessageFactory::new(BTreeMap::new(), |info, cell| EnqueuedMessage { info, cell });
    let state_adapter = Arc::new(TestStateNodeAdapter::default());
    let blocks_cache = BlocksCache::new(&Default::default());

    // prepare wallets and initial adapter state for one shard
    let shard = ShardIdent::new_full(0);
    let mut transfers_wallets = BTreeMap::<u8, IntAddr>::new();
    for i in 100..110 {
        transfers_wallets.insert(i, IntAddr::Std(StdAddr::new(0, HashBytes([i; 32]))));
    }
    for i in 110..120 {
        transfers_wallets.insert(i, IntAddr::Std(StdAddr::new(-1, HashBytes([i; 32]))));
    }

    let mut test_adapter = TestAdapter {
        state_adapter: state_adapter.clone(),
        mq_adapter: mq_adapter.clone(),
        msgs_factory,
        blocks_cache,
        account_lt: 0,
        transfers_wallets,
        processed_to_stuff: TestProcessedToStuff::new(shard),
        last_sc_block_id: BlockId {
            shard,
            seqno: 0,
            root_hash: HashBytes::default(),
            file_hash: HashBytes::default(),
        },
        last_mc_block_id: BlockId {
            shard: ShardIdent::MASTERCHAIN,
            seqno: 0,
            root_hash: HashBytes::default(),
            file_hash: HashBytes::default(),
        },
        last_sc_blocks: BTreeMap::new(),
        last_mc_blocks: BTreeMap::new(),
    };

    // create a collated shard candidate that will be referenced by master
    let generated_block_info = test_adapter.gen_shard_block(
        shard,
        1,
        (test_adapter.last_sc_block_id, 0),
        (test_adapter.last_mc_block_id, 0),
        10,
    );
    let StoreBlockResult {
        block_stuff: last_sc_block_stuff,
        ..
    } = test_adapter.store_as_candidate(generated_block_info);

    // mark shard progress so master collation can include the shard candidate
    test_adapter.processed_to_stuff.set_processed_to(
        ShardIdent::MASTERCHAIN,
        test_adapter.last_sc_blocks.get(&1).unwrap(),
    );

    // create a collated master candidate that will receive skipped validation
    let generated_block_info = test_adapter.gen_master_block(
        1,
        (test_adapter.last_mc_block_id, 0),
        &last_sc_block_stuff.data,
        true,
        false,
        5,
    );
    let mc_block_id = *generated_block_info.block_stuff.id();
    test_adapter.store_as_candidate(generated_block_info);

    // build a manager that shares the prepared cache and queue fixtures
    let manager = CleanupTestCollationManager {
        keypair: Arc::new(KeyPair::from(&SecretKey::from_bytes([7; 32]))),
        config: Arc::new(CollatorConfig::default()),
        state_node_adapter: state_adapter,
        state_event_receiver: Mutex::new(None),
        mpool_adapter: MempoolAdapterStubImpl::with_stub_externals(None),
        mq_adapter,
        collator_factory: CollatorStdImplFactory {
            wu_tuner_event_sender: None,
        },
        validator: Arc::new(NoopValidator),
        cancel_validation_runner: Default::default(),
        active_collation_sessions: Default::default(),
        active_collators: Default::default(),
        blocks_cache: test_adapter.blocks_cache.clone(),
        last_processed_mc_block_id: Default::default(),
        collation_sync_state: Default::default(),
        validator_set_cache: Default::default(),
        mempool_config_override: None,
        delayed_mc_state_update: Default::default(),
    };

    // handle skipped validation and verify it does not start commit flow
    let collator_tasks = manager
        .handle_validated_master_block(mc_block_id, ValidationStatus::Skipped, false)
        .await
        .unwrap();
    assert!(collator_tasks.is_empty());

    // verify the candidate stays cached as validation-skipped, not synced
    let extracted_subgraph = test_adapter
        .blocks_cache
        .extract_mc_block_subgraph_for_sync(&mc_block_id);
    let McBlockSubgraphExtract::Extracted(subgraph) = extracted_subgraph else {
        panic!("skipped validation must keep the collated candidate in cache");
    };
    let BlockCacheEntryData::Collated { status, .. } = subgraph.master_block.data else {
        panic!("skipped validation must keep the candidate collated");
    };
    assert_eq!(status, CandidateStatus::ValidationSkipped);
    assert_ne!(status, CandidateStatus::Synced);
}

#[tokio::test]
async fn test_cache_gc_on_skipped_sync() {
    try_init_test_tracing(tracing_subscriber::filter::LevelFilter::TRACE);

    let (mq_adapter, _tmp_dir) = create_test_queue_adapter::<EnqueuedMessage>()
        .await
        .unwrap();
    let msgs_factory =
        TestMessageFactory::new(BTreeMap::new(), |info, cell| EnqueuedMessage { info, cell });
    let state_adapter = Arc::new(TestStateNodeAdapter::default());
    let blocks_cache = BlocksCache::new(&Default::default());

    let shard = ShardIdent::new_full(0);
    let mut transfers_wallets = BTreeMap::<u8, IntAddr>::new();
    for i in 100..110 {
        transfers_wallets.insert(i, IntAddr::Std(StdAddr::new(0, HashBytes([i; 32]))));
    }
    for i in 110..120 {
        transfers_wallets.insert(i, IntAddr::Std(StdAddr::new(-1, HashBytes([i; 32]))));
    }

    let mut test_adapter = TestAdapter {
        state_adapter,
        mq_adapter,
        msgs_factory,
        blocks_cache,
        account_lt: 0,
        transfers_wallets,
        processed_to_stuff: TestProcessedToStuff::new(shard),
        last_sc_block_id: BlockId {
            shard,
            seqno: 0,
            root_hash: HashBytes::default(),
            file_hash: HashBytes::default(),
        },
        last_mc_block_id: BlockId {
            shard: ShardIdent::MASTERCHAIN,
            seqno: 0,
            root_hash: HashBytes::default(),
            file_hash: HashBytes::default(),
        },
        last_sc_blocks: BTreeMap::new(),
        last_mc_blocks: BTreeMap::new(),
    };

    let generated_block_info = test_adapter.gen_shard_block(
        shard,
        1,
        (test_adapter.last_sc_block_id, 0),
        (test_adapter.last_mc_block_id, 0),
        10,
    );
    let StoreBlockResult {
        block_stuff: last_sc_block_stuff,
        ..
    } = test_adapter.store_as_candidate(generated_block_info);

    test_adapter
        .processed_to_stuff
        .set_processed_to(shard, test_adapter.last_sc_blocks.get(&1).unwrap());

    let generated_block_info = test_adapter.gen_shard_block(
        shard,
        2,
        last_sc_block_stuff.prev_block_info(),
        (test_adapter.last_mc_block_id, 0),
        10,
    );
    let StoreBlockResult {
        block_stuff: last_sc_block_stuff,
        ..
    } = test_adapter.store_as_candidate(generated_block_info);

    let generated_block_info = test_adapter.gen_shard_block(
        shard,
        3,
        last_sc_block_stuff.prev_block_info(),
        (test_adapter.last_mc_block_id, 0),
        10,
    );
    let StoreBlockResult {
        block_stuff: last_sc_block_stuff,
        ..
    } = test_adapter.store_as_candidate(generated_block_info);

    test_adapter.processed_to_stuff.set_processed_to(
        ShardIdent::MASTERCHAIN,
        test_adapter.last_sc_blocks.get(&3).unwrap(),
    );

    let generated_block_info = test_adapter.gen_master_block(
        1,
        (test_adapter.last_mc_block_id, 0),
        &last_sc_block_stuff.data,
        true,
        false,
        5,
    );
    let mc_block_id_1 = *generated_block_info.block_stuff.id();
    let master1_queue_diff = generated_block_info.queue_diff_stuff.clone();
    let master1_queue_diff_with_msgs = generated_block_info.queue_diff_with_msgs.clone();
    let master1_statistics = DiffStatistics::from_diff(
        &master1_queue_diff_with_msgs,
        mc_block_id_1.shard,
        master1_queue_diff.diff().min_message,
        master1_queue_diff.diff().max_message,
    );
    test_adapter
        .mq_adapter
        .apply_diff(
            master1_queue_diff_with_msgs,
            mc_block_id_1.as_short_id(),
            master1_queue_diff.diff_hash(),
            master1_statistics,
            Some(DiffZone::Both),
        )
        .unwrap();
    let StoreBlockResult {
        block_stuff: last_mc_block_stuff,
        ..
    } = test_adapter
        .store_as_received(&mc_block_id_1, generated_block_info)
        .await;

    let generated_block_info = test_adapter.gen_shard_block(
        shard,
        4,
        last_sc_block_stuff.prev_block_info(),
        last_mc_block_stuff.prev_block_info(),
        10,
    );
    let StoreBlockResult {
        block_stuff: last_sc_block_stuff,
        ..
    } = test_adapter.store_as_candidate(generated_block_info);

    let generated_block_info = test_adapter.gen_master_block(
        2,
        last_mc_block_stuff.prev_block_info(),
        &last_sc_block_stuff.data,
        true,
        false,
        5,
    );
    let mc_block_id_2 = *generated_block_info.block_stuff.id();
    let StoreBlockResult {
        block_stuff: _last_mc_block_stuff,
        ..
    } = test_adapter
        .store_as_received(&mc_block_id_2, generated_block_info)
        .await;

    let TestAdapter {
        state_adapter,
        mq_adapter,
        msgs_factory: _,
        blocks_cache,
        account_lt: _,
        transfers_wallets: _,
        processed_to_stuff: _,
        last_sc_block_id: _,
        last_mc_block_id: _,
        last_sc_blocks: _last_sc_blocks,
        last_mc_blocks,
    } = test_adapter;
    let mempool_adapter = MempoolAdapterStubImpl::with_stub_externals(Some(0));
    let keypair = Arc::new(KeyPair::from(&SecretKey::from_bytes([7; 32])));
    let config = crate::types::CollatorConfig {
        fast_sync: false,
        ..Default::default()
    };

    let mut manager = CleanupTestCollationManager::create(
        keypair,
        config,
        mq_adapter,
        TestStateNodeAdapterFactory::new(state_adapter),
        mempool_adapter,
        NoopValidator,
        CollatorStdImplFactory {
            wu_tuner_event_sender: None,
        },
        None,
    );
    Arc::get_mut(&mut manager)
        .expect("manager should be uniquely owned")
        .blocks_cache = blocks_cache;

    let last_received_mc_block_id = BlockId {
        shard: ShardIdent::MASTERCHAIN,
        seqno: 4,
        root_hash: HashBytes::default(),
        file_hash: HashBytes::default(),
    };
    manager.update_last_received_mc_block_seqno(&last_received_mc_block_id);

    let (last_collated_mc_block_id, applied_mc_queue_range) = manager
        .blocks_cache
        .get_last_collated_block_and_applied_mc_queue_range();
    let store_res = BlockCacheStoreResult {
        received_and_collated: false,
        block_mismatch: false,
        last_collated_mc_block_id,
        applied_mc_queue_range,
    };

    assert!(matches!(
        manager.check_should_sync_to_last_applied_mc_block(&store_res, None, 3, None,),
        ShouldSyncToAppliedMcBlock::NoBecauseNewerReceived
    ));

    let cleanup_res = manager
        .gc_applied_blocks_with_not_required_diffs(
            store_res.last_collated_mc_block_id,
            store_res.applied_mc_queue_range,
            Some(1),
        )
        .await
        .unwrap();
    assert_eq!(cleanup_res, None);
    assert_eq!(
        manager
            .blocks_cache
            .get_last_collated_block_and_applied_mc_queue_range()
            .1,
        Some((1, 2))
    );
    let cleanup_res = manager
        .gc_applied_blocks_with_not_required_diffs(
            store_res.last_collated_mc_block_id,
            store_res.applied_mc_queue_range,
            None,
        )
        .await
        .unwrap();

    assert_eq!(cleanup_res, Some(*last_mc_blocks.get(&1).unwrap().id()));
    assert_eq!(
        manager
            .blocks_cache
            .get_last_collated_block_and_applied_mc_queue_range()
            .1,
        Some((2, 2))
    );
}

trait BlockStuffExt {
    fn end_lt(&self) -> Lt;
    fn prev_block_info(&self) -> (BlockId, Lt);
}
impl BlockStuffExt for BlockStuffAug {
    fn end_lt(&self) -> Lt {
        self.load_info().unwrap().end_lt
    }
    fn prev_block_info(&self) -> (BlockId, Lt) {
        (*self.id(), self.end_lt())
    }
}

struct TestProcessedToStuff {
    sc_processed_to_info:
        FastHashMap<QueuePartitionIdx, BTreeMap<ShardIdent, (BlockSeqno, QueueKey)>>,
    mc_processed_to_info:
        FastHashMap<QueuePartitionIdx, BTreeMap<ShardIdent, (BlockSeqno, QueueKey)>>,
}
impl TestProcessedToStuff {
    fn new(shard: ShardIdent) -> Self {
        let default_partition_processed_to: BTreeMap<_, _> = [
            (shard, (0, QueueKey::min_for_lt(0))),
            (ShardIdent::MASTERCHAIN, (0, QueueKey::min_for_lt(0))),
        ]
        .into_iter()
        .collect();
        Self {
            sc_processed_to_info: [
                (QueuePartitionIdx(0), default_partition_processed_to.clone()),
                (QueuePartitionIdx(1), default_partition_processed_to.clone()),
            ]
            .into_iter()
            .collect(),
            mc_processed_to_info: [
                (QueuePartitionIdx(0), default_partition_processed_to.clone()),
                (QueuePartitionIdx(1), default_partition_processed_to.clone()),
            ]
            .into_iter()
            .collect(),
        }
    }

    fn set_processed_to(&mut self, shard: ShardIdent, block_stuff: &BlockStuffAug) {
        let value = (
            block_stuff.id().seqno,
            QueueKey::max_for_lt(block_stuff.end_lt()),
        );
        if shard.is_masterchain() {
            for partition_processed_to in self.mc_processed_to_info.values_mut() {
                partition_processed_to.insert(block_stuff.id().shard, value);
            }
        } else {
            for partition_processed_to in self.sc_processed_to_info.values_mut() {
                partition_processed_to.insert(block_stuff.id().shard, value);
            }
        }
    }

    fn remove_sc_processed_to(&mut self, source: ShardIdent) {
        for partition_processed_to in self.sc_processed_to_info.values_mut() {
            partition_processed_to.remove(&source);
        }
    }

    fn get_min_processed_to_from(
        processed_to_info: &FastHashMap<
            QueuePartitionIdx,
            BTreeMap<ShardIdent, (BlockSeqno, QueueKey)>,
        >,
    ) -> ProcessedTo {
        let mut min_processed_to = ProcessedTo::default();
        for partition_processed_to in processed_to_info.values() {
            for (&shard, (_, to_key)) in partition_processed_to {
                min_processed_to
                    .entry(shard)
                    .and_modify(|min| *min = std::cmp::min(*min, *to_key))
                    .or_insert(*to_key);
            }
        }
        min_processed_to
    }

    fn get_min_sc_processed_to(&self) -> ProcessedTo {
        Self::get_min_processed_to_from(&self.sc_processed_to_info)
    }

    fn get_min_mc_processed_to(&self) -> ProcessedTo {
        Self::get_min_processed_to_from(&self.mc_processed_to_info)
    }

    fn get_min_seqno_for_shard(
        shard: &ShardIdent,
        processed_to_info: &FastHashMap<
            QueuePartitionIdx,
            BTreeMap<ShardIdent, (BlockSeqno, QueueKey)>,
        >,
    ) -> BlockSeqno {
        let mut min_seqno = BlockSeqno::MAX;
        for partition_processed_to in processed_to_info.values() {
            let (seqno, _) = partition_processed_to.get(shard).unwrap();
            min_seqno = std::cmp::min(min_seqno, *seqno);
        }
        min_seqno
    }

    fn calc_tail_len(&self, shard: &ShardIdent, next_seqno: BlockSeqno) -> u32 {
        let mc_min_seqno = Self::get_min_seqno_for_shard(shard, &self.mc_processed_to_info);
        let sc_min_seqno = Self::get_min_seqno_for_shard(shard, &self.sc_processed_to_info);
        let min_processed_to_seqno = mc_min_seqno.min(sc_min_seqno);
        next_seqno - min_processed_to_seqno
    }

    fn gen_processed_upto(
        processed_to_info: &FastHashMap<
            QueuePartitionIdx,
            BTreeMap<ShardIdent, (BlockSeqno, QueueKey)>,
        >,
    ) -> ProcessedUptoInfoStuff {
        ProcessedUptoInfoStuff {
            msgs_exec_params: None,
            partitions: processed_to_info
                .iter()
                .map(|(par_id, par)| {
                    (*par_id, ProcessedUptoPartitionStuff {
                        internals: InternalsProcessedUptoStuff {
                            processed_to: par
                                .iter()
                                .map(|(shard, (_, to_key))| (*shard, *to_key))
                                .collect(),
                            ..Default::default()
                        },
                        ..Default::default()
                    })
                })
                .collect(),
        }
    }

    fn gen_sc_processed_upto(&self) -> ProcessedUptoInfoStuff {
        Self::gen_processed_upto(&self.sc_processed_to_info)
    }

    fn gen_mc_processed_upto(&self) -> ProcessedUptoInfoStuff {
        Self::gen_processed_upto(&self.mc_processed_to_info)
    }
}

#[derive(Clone)]
struct CreatedBlockInfo<V: InternalMessageValue> {
    state_stuff: ShardStateStuff,
    block_stuff: BlockStuffAug,
    prev_block_id: BlockId,
    queue_diff_stuff: WithArchiveData<QueueDiffStuff>,
    queue_diff_with_msgs: QueueDiffWithMessages<V>,
    ref_by_mc_seqno: BlockSeqno,
}

struct StoreBlockResult {
    block_stuff: BlockStuffAug,
    block_mismatch: bool,
}

struct TestAdapter<V: InternalMessageValue, F>
where
    F: Fn(IntMsgInfo, Cell) -> V,
{
    state_adapter: Arc<TestStateNodeAdapter>,
    mq_adapter: Arc<dyn MessageQueueAdapter<V>>,
    msgs_factory: TestMessageFactory<V, F>,
    blocks_cache: BlocksCache,

    account_lt: Lt,
    transfers_wallets: BTreeMap<u8, IntAddr>,

    processed_to_stuff: TestProcessedToStuff,

    last_sc_block_id: BlockId,
    last_mc_block_id: BlockId,

    last_sc_blocks: BTreeMap<BlockSeqno, BlockStuffAug>,
    last_mc_blocks: BTreeMap<BlockSeqno, BlockStuffAug>,
}

impl<V: InternalMessageValue, F> TestAdapter<V, F>
where
    F: Fn(IntMsgInfo, Cell) -> V,
{
    fn gen_shard_block(
        &mut self,
        shard: ShardIdent,
        seqno: BlockSeqno,
        prev_block_info: (BlockId, Lt),
        ref_mc_block_info: (BlockId, Lt),
        msgs_count: usize,
    ) -> CreatedBlockInfo<V> {
        let (prev_block_id, prev_block_end_lt) = prev_block_info;
        let (ref_mc_block_id, ref_mc_block_end_lt) = ref_mc_block_info;
        let start_lt = self.account_lt;
        let test_messages = self
            .msgs_factory
            .create_random_transfer_int_messages(
                &mut self.account_lt,
                &self.transfers_wallets,
                msgs_count,
            )
            .unwrap();
        let processed_to = self.processed_to_stuff.get_min_sc_processed_to();
        let queue_diff_with_msgs =
            create_queue_diff_with_msgs(into_messages(test_messages), processed_to.clone());
        let processed_upto = self.processed_to_stuff.gen_sc_processed_upto();
        self.state_adapter
            .add_shard_block(
                shard,
                seqno,
                start_lt,
                self.account_lt,
                queue_diff_with_msgs,
                self.processed_to_stuff.calc_tail_len(&shard, seqno),
                prev_block_id,
                prev_block_end_lt,
                ref_mc_block_id,
                ref_mc_block_end_lt,
                processed_upto,
            )
            .unwrap()
    }

    fn gen_master_block(
        &mut self,
        seqno: BlockSeqno,
        prev_block_info: (BlockId, Lt),
        shard_block_stuff: &BlockStuff,
        top_sc_block_updated: bool,
        mc_is_key_block: bool,
        msgs_count: usize,
    ) -> CreatedBlockInfo<V> {
        let (prev_block_id, prev_block_end_lt) = prev_block_info;
        let start_lt = self.account_lt;
        let test_messages = self
            .msgs_factory
            .create_random_transfer_int_messages(
                &mut self.account_lt,
                &self.transfers_wallets,
                msgs_count,
            )
            .unwrap();
        let processed_to = self.processed_to_stuff.get_min_mc_processed_to();
        let queue_diff_with_msgs =
            create_queue_diff_with_msgs(into_messages(test_messages), processed_to.clone());
        let processed_upto = self.processed_to_stuff.gen_mc_processed_upto();
        self.state_adapter
            .add_master_block(
                seqno,
                start_lt,
                self.account_lt,
                queue_diff_with_msgs,
                self.processed_to_stuff
                    .calc_tail_len(&ShardIdent::MASTERCHAIN, seqno),
                prev_block_id,
                prev_block_end_lt,
                shard_block_stuff,
                top_sc_block_updated,
                mc_is_key_block,
                processed_upto,
            )
            .unwrap()
    }

    fn store_as_candidate(
        &mut self,
        generated_block_info: CreatedBlockInfo<V>,
    ) -> StoreBlockResult {
        let CreatedBlockInfo {
            state_stuff,
            block_stuff,
            prev_block_id,
            queue_diff_stuff,
            queue_diff_with_msgs,
            ref_by_mc_seqno,
        } = generated_block_info;
        let mc_top_shard_blocks_info = state_stuff
            .shards()
            .map(|shards| {
                shards
                    .as_vec()
                    .unwrap()
                    .iter()
                    .map(
                        |(shard_id, shard_descr): &(_, ShardDescriptionShort)| TopBlockIdUpdated {
                            block: TopBlockId {
                                ref_by_mc_seqno: shard_descr.reg_mc_seqno,
                                block_id: shard_descr.get_block_id(*shard_id),
                            },
                            updated: shard_descr.top_sc_block_updated,
                        },
                    )
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        let block_candidate = Box::new(BlockCandidate {
            collated_file_hash: block_stuff.id().file_hash,
            value_flow: block_stuff.block().value_flow.load().unwrap(),
            block: block_stuff.clone(),
            ref_by_mc_seqno,
            is_key_block: state_stuff
                .state_extra()
                .map(|extra| extra.after_key_block)
                .unwrap_or_default(),
            consensus_config_changed: block_stuff.id().is_masterchain().then_some(false),
            prev_blocks_ids: vec![prev_block_id],
            top_shard_blocks_ids: mc_top_shard_blocks_info
                .iter()
                .map(|item| item.block.block_id)
                .collect(),
            chain_time: 0,
            processed_to_anchor_id: 0,
            created_by: HashBytes::default(),
            queue_diff_aug: queue_diff_stuff.clone(),
            consensus_info: ConsensusInfo::default(),
            processed_upto: state_stuff
                .state()
                .processed_upto
                .load()
                .unwrap()
                .try_into()
                .unwrap(),
        });
        let statistics = DiffStatistics::from_diff(
            &queue_diff_with_msgs,
            block_stuff.id().shard,
            queue_diff_stuff.diff().min_message,
            queue_diff_stuff.diff().max_message,
        );
        self.mq_adapter
            .apply_diff(
                queue_diff_with_msgs,
                block_stuff.id().as_short_id(),
                queue_diff_stuff.diff_hash(),
                statistics,
                Some(DiffZone::Both),
            )
            .unwrap();
        let BlockCacheStoreResult { block_mismatch, .. } = self
            .blocks_cache
            .store_collated(
                block_candidate,
                mc_top_shard_blocks_info,
                block_stuff.id().is_masterchain().then_some(0),
            )
            .unwrap();

        self.save_last_info(&block_stuff);

        StoreBlockResult {
            block_stuff,
            block_mismatch,
        }
    }

    fn save_last_info(&mut self, block_stuff: &BlockStuffAug) {
        let block_id = *block_stuff.id();
        if block_id.is_masterchain() {
            self.last_mc_block_id = block_id;
            self.last_mc_blocks
                .insert(block_id.seqno, block_stuff.clone());
        } else {
            self.last_sc_block_id = block_id;
            self.last_sc_blocks
                .insert(block_id.seqno, block_stuff.clone());
        }
    }

    async fn store_as_received(
        &mut self,
        mc_block_id: &BlockId,
        generated_block_info: CreatedBlockInfo<V>,
    ) -> StoreBlockResult {
        let CreatedBlockInfo {
            state_stuff,
            block_stuff,
            ..
        } = generated_block_info;
        let processed_upto = state_stuff
            .state()
            .processed_upto
            .load()
            .unwrap()
            .try_into()
            .unwrap();

        let block_mismatch = match self
            .blocks_cache
            .store_received(
                self.state_adapter.clone(),
                mc_block_id,
                state_stuff,
                processed_upto,
            )
            .await
            .unwrap()
        {
            Some(BlockCacheStoreResult { block_mismatch, .. }) => block_mismatch,
            None => false,
        };

        self.save_last_info(&block_stuff);

        StoreBlockResult {
            block_stuff,
            block_mismatch,
        }
    }
}

fn into_messages<V: InternalMessageValue>(
    test_messages: Vec<TestInternalMessage<V>>,
) -> Vec<Arc<V>> {
    test_messages.iter().map(|m| m.msg.clone()).collect()
}

fn create_queue_diff_with_msgs<V: InternalMessageValue>(
    out_msgs: Vec<Arc<V>>,
    processed_to: BTreeMap<ShardIdent, QueueKey>,
) -> QueueDiffWithMessages<V> {
    QueueDiffWithMessages {
        messages: out_msgs
            .iter()
            .map(|msg| (msg.key(), msg.clone()))
            .collect(),
        processed_to,
        partition_router: PartitionRouter::default(),
    }
}

struct TestStateNodeAdapterFactory(Mutex<Option<TestStateNodeAdapter>>);

impl TestStateNodeAdapterFactory {
    fn new(state_adapter: Arc<TestStateNodeAdapter>) -> Self {
        let state_adapter = match Arc::try_unwrap(state_adapter) {
            Ok(state_adapter) => state_adapter,
            _ => panic!("state adapter should be unique"),
        };
        Self(Mutex::new(Some(state_adapter)))
    }
}

impl crate::state_node::StateNodeAdapterFactory for TestStateNodeAdapterFactory {
    type Adapter = TestStateNodeAdapter;

    fn create(
        &self,
        _listener: Arc<dyn crate::state_node::StateNodeEventListener>,
    ) -> Self::Adapter {
        self.0
            .lock()
            .take()
            .expect("state adapter should be available")
    }
}

#[allow(clippy::type_complexity)]
struct TestStateNodeAdapter {
    storage: FastDashMap<
        ShardIdent,
        BTreeMap<
            BlockSeqno,
            (
                ShardStateStuff,
                BlockStuffAug,
                WithArchiveData<QueueDiffStuff>,
                BlockSeqno,
            ),
        >,
    >,
    mcstate_tracker: MinRefMcStateTracker,
    zerostate_id: ZerostateId,
    init_block_id: Mutex<Option<BlockId>>,

    watch_last_mc_block_id: watch::Sender<Option<BlockId>>,
}

impl Default for TestStateNodeAdapter {
    fn default() -> Self {
        Self {
            storage: Default::default(),
            mcstate_tracker: MinRefMcStateTracker::new(),
            zerostate_id: ZerostateId::default(),
            init_block_id: Mutex::new(None),
            watch_last_mc_block_id: watch::channel(None).0,
        }
    }
}

impl TestStateNodeAdapter {
    #[allow(clippy::too_many_arguments)]
    fn create_and_store_block_and_queue_diff<V: InternalMessageValue>(
        &self,
        shard: ShardIdent,
        seqno: BlockSeqno,
        start_lt: Lt,
        end_lt: Lt,
        queue_diff_with_msgs: QueueDiffWithMessages<V>,
        tail_len: u32,
        prev_block_id: BlockId,
        prev_block_end_lt: Lt,
        master_ref_opt: Option<BlockRef>,
        shards_descr_opt: Option<FastHashMap<ShardIdent, ShardDescription>>,
        mc_is_key_block: bool,
        processed_upto: ProcessedUptoInfoStuff,
    ) -> Result<CreatedBlockInfo<V>> {
        let prev_block_seqno = seqno.saturating_sub(1);

        //---------
        // calc ref by mc seqno
        let ref_by_mc_seqno = if shard.is_masterchain() {
            seqno
        } else {
            master_ref_opt.as_ref().unwrap().seqno + 1
        };

        //---------
        // prepare queue diff

        // get prev queue diff hash
        let prev_queue_diff_hash = self
            .storage
            .entry(shard)
            .or_default()
            .get(&prev_block_seqno)
            .map(|(_, _, queue_diff_stuff, _)| *queue_diff_stuff.diff_hash())
            .unwrap_or_default();

        // create diff and compute hash
        let (min_message, max_message) = {
            let messages = &queue_diff_with_msgs.messages;
            match messages.first_key_value().zip(messages.last_key_value()) {
                Some(((min, _), (max, _))) => (*min, *max),
                None => (QueueKey::min_for_lt(start_lt), QueueKey::max_for_lt(end_lt)),
            }
        };
        let queue_diff_serialized = QueueDiffStuff::builder(shard, seqno, &prev_queue_diff_hash)
            .with_processed_to(queue_diff_with_msgs.processed_to.clone())
            .with_messages(
                &min_message,
                &max_message,
                queue_diff_with_msgs.messages.keys().map(|k| &k.hash),
            )
            .with_router(
                queue_diff_with_msgs
                    .partition_router
                    .to_router_partitions_src(),
                queue_diff_with_msgs
                    .partition_router
                    .to_router_partitions_dst(),
            )
            .serialize();
        let queue_diff_hash = *queue_diff_serialized.hash();

        //---------
        // create block stuff

        let mut block_info = BlockInfo {
            shard,
            seqno,
            start_lt,
            end_lt,
            master_ref: master_ref_opt.as_ref().map(Lazy::new).transpose()?,
            ..Default::default()
        };

        let prev_block_ref = BlockRef {
            end_lt: prev_block_end_lt,
            seqno: prev_block_id.seqno,
            root_hash: prev_block_id.root_hash,
            file_hash: prev_block_id.file_hash,
        };
        let prev_ref = PrevBlockRef::Single(prev_block_ref);
        block_info.set_prev_ref(&prev_ref);

        let mc_block_extra_opt = match shards_descr_opt {
            Some(shards_descr) => Some(McBlockExtra {
                shards: ShardHashes::from_shards(shards_descr.iter())?,
                ..Default::default()
            }),
            None => None,
        };

        let out_msg_description = build_out_msg_description(shard, &queue_diff_with_msgs)?;
        let extra = BlockExtra {
            out_msg_description: Lazy::new(&out_msg_description)?,
            custom: mc_block_extra_opt.as_ref().map(Lazy::new).transpose()?,
            ..Default::default()
        };

        let block = Block {
            global_id: 0,
            info: Lazy::new(&block_info).unwrap(),
            value_flow: Lazy::new(&ValueFlow::default()).unwrap(),
            state_update: Lazy::new(&MerkleUpdate::default()).unwrap(),
            out_msg_queue_updates: OutMsgQueueUpdates {
                diff_hash: queue_diff_hash,
                tail_len,
            },
            extra: Lazy::new(&extra).unwrap(),
        };

        let root = CellBuilder::build_from(&block).unwrap();
        let root_hash = *root.repr_hash();
        let data = Boc::encode(&root);
        let data_size = data.len();
        let file_hash = Boc::file_hash_blake(Boc::encode(&root));

        let block_id = BlockId {
            shard: block_info.shard,
            seqno: block_info.seqno,
            root_hash,
            file_hash,
        };

        let block_stuff = BlockStuff::from_block_and_root(&block_id, block, root, data_size);
        let block_stuff = WithArchiveData::new(block_stuff, data);

        //---------
        // create queue diff stuff
        let queue_diff_stuff = queue_diff_serialized.build(&block_id);

        //---------
        // create state stuff
        let mc_state_extra_opt = mc_block_extra_opt.map(|extra| McStateExtra {
            shards: extra.shards.clone(),
            after_key_block: mc_is_key_block,
            config: BlockchainConfig::new_empty(HashBytes::default()),
            validator_info: ValidatorInfo {
                catchain_seqno: 0,
                validator_list_hash_short: 0,
                nx_cc_updated: false,
            },
            consensus_info: Default::default(),
            global_balance: Default::default(),
            prev_blocks: Default::default(),
            last_key_block: None,
            block_create_stats: None,
        });

        let shard_state = ShardStateUnsplit {
            shard_ident: shard,
            seqno,
            min_ref_mc_seqno: 0,
            custom: mc_state_extra_opt.as_ref().map(Lazy::new).transpose()?,
            processed_upto: Lazy::new(&(processed_upto.try_into()?))?,
            ..Default::default()
        };

        let state_stuff = ShardStateStuff::from_state_and_root(
            &block_id,
            Box::new(shard_state),
            Cell::default(),
            self.mcstate_tracker.insert_untracked(),
        )
        .unwrap();

        //---------
        // store block and queue diff
        self.storage.entry(shard).or_default().insert(
            seqno,
            (
                state_stuff.clone(),
                block_stuff.clone(),
                queue_diff_stuff.clone(),
                ref_by_mc_seqno,
            ),
        );

        Ok(CreatedBlockInfo {
            state_stuff,
            block_stuff,
            prev_block_id,
            queue_diff_stuff,
            queue_diff_with_msgs,
            ref_by_mc_seqno,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn add_shard_block<V: InternalMessageValue>(
        &self,
        shard: ShardIdent,
        seqno: BlockSeqno,
        start_lt: Lt,
        end_lt: Lt,
        queue_diff_with_msgs: QueueDiffWithMessages<V>,
        tail_len: u32,
        prev_block_id: BlockId,
        prev_block_end_lt: Lt,
        ref_mc_block_id: BlockId,
        ref_mc_block_end_lt: Lt,
        processed_upto: ProcessedUptoInfoStuff,
    ) -> Result<CreatedBlockInfo<V>> {
        let master_ref = BlockRef {
            end_lt: ref_mc_block_end_lt,
            seqno: ref_mc_block_id.seqno,
            root_hash: ref_mc_block_id.root_hash,
            file_hash: ref_mc_block_id.file_hash,
        };

        self.create_and_store_block_and_queue_diff(
            shard,
            seqno,
            start_lt,
            end_lt,
            queue_diff_with_msgs,
            tail_len,
            prev_block_id,
            prev_block_end_lt,
            Some(master_ref),
            None,
            false,
            processed_upto,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn add_master_block<V: InternalMessageValue>(
        &self,
        seqno: BlockSeqno,
        start_lt: Lt,
        end_lt: Lt,
        queue_diff_with_msgs: QueueDiffWithMessages<V>,
        tail_len: u32,
        prev_block_id: BlockId,
        prev_block_end_lt: Lt,
        top_shard_block: &BlockStuff,
        top_sc_block_updated: bool,
        mc_is_key_block: bool,
        processed_upto: ProcessedUptoInfoStuff,
    ) -> Result<CreatedBlockInfo<V>> {
        let shard = ShardIdent::MASTERCHAIN;

        // create shards description
        let shard_block_id = *top_shard_block.id();
        let mut shard_descr = ShardDescription::from_block_info(
            shard_block_id,
            top_shard_block.load_info()?,
            0,
            &ValueFlow::default(),
        );
        shard_descr.reg_mc_seqno = seqno;
        shard_descr.top_sc_block_updated = top_sc_block_updated;
        let shards_descr = [(shard_block_id.shard, shard_descr)].into_iter().collect();

        let res = self.create_and_store_block_and_queue_diff(
            shard,
            seqno,
            start_lt,
            end_lt,
            queue_diff_with_msgs,
            tail_len,
            prev_block_id,
            prev_block_end_lt,
            None,
            Some(shards_descr),
            mc_is_key_block,
            processed_upto,
        )?;

        self.watch_last_mc_block_id
            .send_replace(Some(*res.block_stuff.id()));

        Ok(res)
    }
}

#[async_trait]
impl StateNodeAdapter for TestStateNodeAdapter {
    fn watch_last_applied_mc_block_id(&self) -> watch::Receiver<Option<BlockId>> {
        self.watch_last_mc_block_id.subscribe()
    }

    fn load_init_block_id(&self) -> Option<BlockId> {
        (*self.init_block_id.lock()).or(Some(BlockId {
            shard: ShardIdent::MASTERCHAIN,
            seqno: 0,
            root_hash: HashBytes::default(),
            file_hash: HashBytes::default(),
        }))
    }

    async fn get_ref_by_mc_seqno(&self, block_id: &BlockId) -> Result<Option<BlockSeqno>> {
        let res = self.storage.get(&block_id.shard).and_then(|s| {
            s.get(&block_id.seqno)
                .map(|(_, _, _, ref_by_mc_seqno)| *ref_by_mc_seqno)
        });
        Ok(res)
    }

    async fn load_block(&self, block_id: &BlockId) -> Result<Option<BlockStuff>> {
        let res = self.storage.get(&block_id.shard).and_then(|s| {
            s.get(&block_id.seqno)
                .map(|(_, block_stuff, _, _)| &block_stuff.data)
                .cloned()
        });
        Ok(res)
    }

    async fn load_diff(&self, block_id: &BlockId) -> Result<Option<QueueDiffStuff>> {
        let res = self.storage.get(&block_id.shard).and_then(|s| {
            s.get(&block_id.seqno)
                .map(|(_, _, queue_diff_stuff, _)| &queue_diff_stuff.data)
                .cloned()
        });
        Ok(res)
    }

    async fn load_state(
        &self,
        _ref_by_mc_seqno: u32,
        block_id: &BlockId,
        _: LoadStateHint,
    ) -> Result<ShardStateStuff> {
        let res = self.storage.get(&block_id.shard).and_then(|s| {
            s.get(&block_id.seqno)
                .map(|(state_stuff, _, _, _)| state_stuff)
                .cloned()
        });
        res.ok_or_else(|| anyhow!("state not found for mc block {}", block_id.as_short_id()))
    }

    fn load_last_applied_mc_block_id(&self) -> Result<BlockId> {
        unreachable!()
    }
    async fn begin_store_next_state(
        &self,
        _prev_block_id: &BlockId,
        _block_id: &BlockId,
        _meta: NewBlockMeta,
        _merkle_update: &MerkleUpdate,
        _state: ShardStateStuff,
        _hint: StoreStateHint,
    ) -> Result<Box<dyn InitiatedStoreState>> {
        unreachable!()
    }
    async fn load_block_by_handle(&self, _handle: &BlockHandle) -> Result<Option<BlockStuff>> {
        unreachable!()
    }
    async fn load_block_handle(&self, _block_id: &BlockId) -> Result<Option<BlockHandle>> {
        unreachable!()
    }
    fn accept_block(&self, _block: Arc<BlockStuffForSync>) -> Result<()> {
        unreachable!()
    }
    fn fill_shard_blocks_cache(&self, _ref_by_mc_seqno: u32, _block: BlockStuff) -> Result<()> {
        unreachable!()
    }
    async fn wait_for_block(&self, _block_id: &BlockId) -> Option<Result<BlockStuffAug>> {
        unreachable!()
    }
    async fn wait_for_block_next(&self, _block_id: &BlockId) -> Option<Result<BlockStuffAug>> {
        unreachable!()
    }
    async fn handle_state(&self, _: &BlockId, _state: &ShardStateStuff) -> Result<()> {
        unreachable!()
    }
    fn set_sync_context(&self, _sync_context: CollatorSyncContext) {
        unreachable!()
    }
    fn zerostate_id(&self) -> &ZerostateId {
        &self.zerostate_id
    }
    fn shard_split_depth(&self) -> u8 {
        5
    }
}

fn build_out_msg_description<V: InternalMessageValue>(
    curr_shard_id: ShardIdent,
    queue_diff_with_msgs: &QueueDiffWithMessages<V>,
) -> Result<OutMsgDescr> {
    let mut out_msgs = BTreeMap::new();

    for msg in queue_diff_with_msgs.messages.values() {
        let IntMsgInfo { fwd_fee, dst, .. } = msg.info();
        let dst_prefix = dst.prefix();
        let dst_workchain = dst.workchain();
        let dst_in_current_shard = curr_shard_id.contains_prefix(dst_workchain, dst_prefix);

        let out_msg = OutMsg::New(OutMsgNew {
            out_msg_envelope: Lazy::new(&MsgEnvelope {
                cur_addr: IntermediateAddr::FULL_SRC_SAME_WORKCHAIN,
                next_addr: if dst_in_current_shard {
                    IntermediateAddr::FULL_DEST_SAME_WORKCHAIN
                } else {
                    IntermediateAddr::FULL_SRC_SAME_WORKCHAIN
                },
                fwd_fee_remaining: *fwd_fee,
                message: Lazy::new(&OwnedMessage {
                    info: MsgInfo::Int(msg.info().clone()),
                    init: None,
                    body: msg.cell().clone().into(),
                    layout: None,
                })?,
            })?,
            transaction: Lazy::from_raw(Cell::empty_cell())?,
        });

        out_msgs.insert(
            *msg.cell().repr_hash(),
            (out_msg.compute_exported_value()?, Lazy::new(&out_msg)?),
        );
    }

    let res = RelaxedAugDict::try_from_sorted_iter_lazy(
        out_msgs
            .iter()
            .map(|(msg_id, (exported_value, out_msg))| (msg_id, exported_value, out_msg)),
    )?
    .build()?;

    Ok(res)
}

#[test]
fn caps_subset_is_correct() {
    let block_caps = GlobalCapabilities::from_iter([
        GlobalCapability::CapBounceMsgBody,
        GlobalCapability::CapFullBodyInBounced,
    ]);
    let supported = GlobalCapabilities::from_iter([
        GlobalCapability::CapBounceMsgBody,
        GlobalCapability::CapFullBodyInBounced,
        GlobalCapability::CapReportVersion,
    ]);
    assert!(block_caps.is_subset_of(supported));
    assert!(!supported.is_subset_of(block_caps));

    // Some unknown caps.
    let block_caps = GlobalCapabilities::new(block_caps.into_inner() | (1u64 << 63));
    assert!(!block_caps.is_subset_of(supported));
}
