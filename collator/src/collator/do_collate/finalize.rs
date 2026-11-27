use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use anyhow::{Context, Result};
use parking_lot::Mutex;
use rayon::iter::{IntoParallelIterator, IntoParallelRefMutIterator, ParallelIterator};
use tycho_block_util::archive::WithArchiveData;
use tycho_block_util::block::{BlockStuff, shard_ident_at_depth};
use tycho_block_util::config::BlockchainConfigExt;
use tycho_block_util::dict::{
    RelaxedAugDict, merge_relaxed_aug_dicts, split_aug_dict, split_aug_dict_raw,
};
use tycho_block_util::queue::{QueuePartitionIdx, SerializedQueueDiff};
use tycho_block_util::state::ShardStateStuff;
use tycho_consensus::prelude::{ConsensusConfigExt, WAVE_ROUNDS};
use tycho_core::global_config::ZerostateId;
use tycho_types::boc;
use tycho_types::cell::Lazy;
use tycho_types::merkle::*;
use tycho_types::models::{ShardIdent, *};
use tycho_types::prelude::*;
use tycho_util::FastHashMap;
use tycho_util::metrics::HistogramGuard;

use super::PrevData;
use super::phase::{Phase, PhaseState};
use crate::collator::debug_info::BlockDebugInfo;
use crate::collator::do_collate::finalize::vset_update_start::{
    KbNextSessionStart, KbNextSessionUpdate,
};
use crate::collator::do_collate::work_units::FinalizeWu;
use crate::collator::error::{CollationAbortReason, CollatorError};
use crate::collator::execution_manager::MessagesExecutor;
use crate::collator::max_anchors_processing_lag_rounds;
use crate::collator::messages_reader::{FinalizedMessagesReader, MessagesReader};
use crate::collator::types::{
    AccountExistence, BlockCollationData, BlockSerializerCache, ExecuteResult, FinalizeBlockResult,
    FinalizeMessagesReaderResult, FinalizeMetrics, PreparedInMsg, PreparedOutMsg, PublicLibsDiff,
};
use crate::config_admission::validate_config_candidate;
use crate::internal_queue::types::diff::DiffZone;
use crate::internal_queue::types::message::EnqueuedMessage;
use crate::mempool::MempoolAnchorId;
use crate::queue_adapter::MessageQueueAdapter;
use crate::tracing_targets;
use crate::types::processed_upto::{ProcessedUptoInfoExtension, ProcessedUptoInfoStuff};
use crate::types::{
    BlockCandidate, CollationSessionInfo, CollatorConfig, McData, PrevMcData,
    ShardDescriptionShortExt, ShardHashesExt,
};
use crate::utils::block::detect_top_processed_to_anchor;

static CONFIG_ADMISSION_CACHE: OnceLock<Mutex<ConfigAdmissionCache>> = OnceLock::new();
static MALFORMED_CONFIG_DATA: OnceLock<Mutex<HashSet<HashBytes>>> = OnceLock::new();

pub(super) fn parse_config_account_data(data: &Cell) -> Option<BlockchainConfigParams> {
    let rejected = MALFORMED_CONFIG_DATA.get_or_init(|| Mutex::new(HashSet::new()));
    let hash = *data.repr_hash();
    if rejected.lock().contains(&hash) {
        return None;
    }
    match data.parse::<BlockchainConfigParams>() {
        Ok(params) => Some(params),
        Err(error) => {
            if rejected.lock().insert(hash) {
                tracing::warn!(target: tracing_targets::COLLATOR,
                    "rejecting malformed config contract data: {error:#}");
            }
            None
        }
    }
}

fn config_root_hash(config: &BlockchainConfig) -> HashBytes {
    config
        .params
        .as_dict()
        .root()
        .as_ref()
        .map_or(HashBytes::ZERO, |root| *root.repr_hash())
}

#[cfg(test)]
pub(super) fn admission_validation_count(
    previous: &BlockchainConfig,
    candidate: &BlockchainConfig,
) -> usize {
    CONFIG_ADMISSION_CACHE
        .get()
        .and_then(|cache| {
            cache
                .lock()
                .validation_counts
                .get(&(config_root_hash(candidate), config_root_hash(previous)))
                .copied()
        })
        .unwrap_or(0)
}

pub(crate) fn admit_config(
    previous: &BlockchainConfig,
    candidate: Option<BlockchainConfig>,
    block_unixtime: u32,
) -> (BlockchainConfig, bool) {
    let Some(candidate) = candidate else {
        return (previous.clone(), false);
    };
    if &candidate == previous {
        return (candidate, false);
    }

    // The config contract has a tock in every masterchain block. Cache the
    // predicate for unchanged account data, including the previous mandatory
    // list on which the transition rule depends. This cache never affects the
    // block's deterministic contents and is rebuilt after restart.
    let cache = CONFIG_ADMISSION_CACHE.get_or_init(|| Mutex::new(ConfigAdmissionCache::default()));
    let candidate_hash = config_root_hash(&candidate);
    let previous_hash = config_root_hash(previous);
    let key = (candidate_hash, previous_hash);
    let admission = {
        let mut cache = cache.lock();
        if let Some(result) = cache.outcomes.get(&key) {
            result.clone()
        } else {
            let result = validate_config_candidate(&candidate, Some(previous), block_unixtime)
                .map_err(|error| format!("{error:#}"));
            cache.outcomes.insert(key, result.clone());
            cache.record_validation(key);
            result
        }
    };
    match admission {
        Ok(()) => (candidate, true),
        Err(error) => {
            if cache.lock().logged_rejections.insert(candidate_hash) {
                tracing::warn!(target: tracing_targets::COLLATOR,
                    "rejecting config contract update: {error}");
            } else {
                tracing::debug!(target: tracing_targets::COLLATOR,
                    "config contract candidate remains rejected: {candidate_hash}");
            }
            (previous.clone(), false)
        }
    }
}

#[derive(Default)]
struct ConfigAdmissionCache {
    outcomes: HashMap<(HashBytes, HashBytes), std::result::Result<(), String>>,
    logged_rejections: HashSet<HashBytes>,
    #[cfg(test)]
    validation_counts: HashMap<(HashBytes, HashBytes), usize>,
}

impl ConfigAdmissionCache {
    #[cfg(test)]
    fn record_validation(&mut self, key: (HashBytes, HashBytes)) {
        *self.validation_counts.entry(key).or_default() += 1;
    }

    #[cfg(not(test))]
    #[expect(clippy::unused_self, reason = "matches the test-only cache interface")]
    fn record_validation(&mut self, _key: (HashBytes, HashBytes)) {}
}

pub struct FinalizeState {
    pub executor: MessagesExecutor,
    pub execute_result: ExecuteResult,
    pub finalize_wu: FinalizeWu,
    pub finalize_metrics: FinalizeMetrics,
}

impl PhaseState for FinalizeState {}

pub struct FinalizeBlockContext {
    pub collation_session: Arc<CollationSessionInfo>,
    pub wu_used_from_last_anchor: u64,
    pub usage_tree: UsageTree,
    pub serialized_diff: SerializedQueueDiff,
    pub collator_config: Arc<CollatorConfig>,
    pub processed_upto: ProcessedUptoInfoStuff,
    pub diff_tail_len: u32,
    pub block_serializer_cache: BlockSerializerCache,
    pub zerostate_id: ZerostateId,
}

impl Phase<FinalizeState> {
    pub fn finalize_messages_reader(
        &mut self,
        messages_reader: MessagesReader<'_, '_, EnqueuedMessage>,
        mq_adapter: Arc<dyn MessageQueueAdapter<EnqueuedMessage>>,
        zerostate_id: ZerostateId,
    ) -> Result<FinalizeMessagesReaderResult, CollatorError> {
        // get top other updated shard blocks ids
        let top_other_updated_shard_blocks_ids =
            if self.state.collation_data.block_id_short.is_masterchain() {
                self.state
                    .collation_data
                    .top_shard_blocks
                    .iter()
                    .map(|b| b.block_id)
                    .collect()
            } else {
                let mut top_other_updated_shard_blocks_ids: Vec<BlockId> = self
                    .state
                    .mc_data
                    .shards
                    .iter()
                    .filter(|(shard, descr)| {
                        descr.top_sc_block_updated && shard != &self.state.shard_id
                    })
                    .map(|(shard_ident, descr)| descr.get_block_id(*shard_ident))
                    .collect();

                // when we collated shard block we should include last master block id
                top_other_updated_shard_blocks_ids.push(self.state.mc_data.block_id);

                top_other_updated_shard_blocks_ids
            };

        // load top updated other shard blocks diffs
        let mut other_updated_top_shard_diffs_info = FastHashMap::default();

        for top_block_id in top_other_updated_shard_blocks_ids.iter() {
            if top_block_id.seqno == 0 || self.state.mc_data.block_id.seqno <= zerostate_id.seqno {
                continue;
            }

            let diff_info = mq_adapter
                .get_diff_info(
                    &top_block_id.shard,
                    top_block_id.seqno,
                    DiffZone::Both,
                )?
                // TODO: now we cancel collation if diff was not found
                //      but this may hide an issue with diff saving in the regular work
                //      so it is better to cancel all active collations when we
                //      clean uncommitted queue state on block mismatch
                .ok_or_else(|| {
                    tracing::warn!(target: tracing_targets::COLLATOR,
                        "finalize_messages_reader: cannot get diff with stats from queue for block {}",
                        top_block_id.as_short_id(),
                    );
                    CollatorError::Aborted(CollationAbortReason::DiffNotFoundInQueue(
                        top_block_id.as_short_id(),
                    ))
                })?;

            other_updated_top_shard_diffs_info.insert(
                top_block_id.shard,
                mq_adapter.get_router_and_statistics(
                    &top_block_id.as_short_id(),
                    diff_info,
                    QueuePartitionIdx::ZERO,
                )?,
            );
        }

        // start counting time on create queue diff (with serialization)
        self.extra.finalize_metrics.create_queue_diff_timer.start();

        let FinalizedMessagesReader {
            has_unprocessed_messages,
            queue_diff_with_msgs,
            current_msgs_exec_params,
        } = messages_reader.finalize(
            self.extra.executor.min_next_lt(),
            &other_updated_top_shard_diffs_info,
        )?;

        let queue_diff_messages_count = queue_diff_with_msgs.messages.len();

        self.extra.finalize_wu.calculate_queue_diff_wu(
            &self.state.collation_config.work_units_params.finalize,
            queue_diff_messages_count as u64,
        );

        Ok(FinalizeMessagesReaderResult {
            queue_diff_with_msgs,
            current_msgs_exec_params,
            has_unprocessed_messages,
        })
    }

    pub fn finalize_block(
        mut self,
        ctx: FinalizeBlockContext,
    ) -> Result<(FinalizeBlockResult, ExecuteResult)> {
        tracing::debug!(target: tracing_targets::COLLATOR, "finalize_block()");

        let FinalizeBlockContext {
            collation_session,
            wu_used_from_last_anchor,
            usage_tree,
            serialized_diff: queue_diff,
            collator_config,
            processed_upto,
            diff_tail_len,
            block_serializer_cache,
            zerostate_id,
        } = ctx;

        let accounts_split_depth = collator_config.accounts_split_depth;
        let merkle_split_depth = collator_config.merkle_split_depth;

        let shard = self.state.collation_data.block_id_short.shard;

        let labels = &[("workchain", shard.workchain().to_string())];
        let histogram =
            HistogramGuard::begin_with_labels("tycho_collator_finalize_block_time_high", labels);

        let executor = self.extra.executor;

        // update shard accounts tree and prepare accounts blocks
        let mut public_libraries = executor.executor_params().libraries.clone();

        let is_masterchain = shard.is_masterchain();
        let config_address = &self.state.mc_data.config.address;

        // Compute a masterchain block seqno which will reference this block.
        let ref_by_mc_seqno = if is_masterchain {
            // The block itself for the masterchain
            self.state.collation_data.block_id_short.seqno
        } else {
            // And the next masterchain block for shards
            self.state.mc_data.block_id.seqno + 1
        };

        let mut processed_accounts_res = Ok(Default::default());
        let mut build_accounts_elapsed = Duration::ZERO;
        let mut in_msgs_res = Ok(Default::default());
        let mut build_in_msgs_elapsed = Duration::ZERO;
        let mut out_msgs_res = Ok(Default::default());
        let mut build_out_msgs_elapsed = Duration::ZERO;
        let histogram_build_accounts_and_messages = HistogramGuard::begin_with_labels(
            "tycho_collator_finalize_build_accounts_and_msgs_time_high",
            labels,
        );
        rayon::scope(|s| {
            s.spawn(|_| {
                let histogram = HistogramGuard::begin_with_labels(
                    "tycho_collator_finalize_build_in_msgs_time_high",
                    labels,
                );
                in_msgs_res = Self::build_in_msgs(&self.state.collation_data.in_msgs);
                build_in_msgs_elapsed = histogram.finish();
            });
            s.spawn(|_| {
                let histogram = HistogramGuard::begin_with_labels(
                    "tycho_collator_finalize_build_out_msgs_time_high",
                    labels,
                );
                out_msgs_res = Self::build_out_msgs(&self.state.collation_data.out_msgs);
                build_out_msgs_elapsed = histogram.finish();
            });

            let histogram = HistogramGuard::begin_with_labels(
                "tycho_collator_finalize_build_accounts_time_high",
                labels,
            );

            processed_accounts_res = Self::build_accounts(
                executor,
                config_address,
                accounts_split_depth,
                &mut public_libraries,
            );

            build_accounts_elapsed = histogram.finish();
        });

        let processed_accounts = processed_accounts_res?;
        let in_msgs = in_msgs_res?;
        let out_msgs = out_msgs_res?;

        // update metrics
        self.extra
            .finalize_metrics
            .build_accounts_and_messages_in_parallel_elased =
            histogram_build_accounts_and_messages.finish();
        self.extra.finalize_metrics.update_shard_accounts_elapsed =
            processed_accounts.update_shard_accounts_elapsed;
        self.extra.finalize_metrics.build_accounts_blocks_elapsed =
            processed_accounts.build_accounts_blocks_elapsed;
        self.extra.finalize_metrics.build_accounts_elapsed = build_accounts_elapsed;
        self.extra.finalize_metrics.build_in_msgs_elapsed = build_in_msgs_elapsed;
        self.extra.finalize_metrics.build_out_msgs_elapsed = build_out_msgs_elapsed;

        // Compute value flow.
        let value_flow = self.state.collation_data.finalize_value_flow(
            &processed_accounts.account_blocks,
            &processed_accounts.shard_accounts,
            &in_msgs,
            &out_msgs,
            &self.state.mc_data.config,
        )?;

        // Validate value flow with simple rules.
        if collator_config.check_value_flow {
            Self::check_value_flow(
                &value_flow,
                &self.state.collation_data,
                &self.state.mc_data.config,
                &self.state.prev_shard_data,
                &in_msgs,
                &out_msgs,
                &processed_accounts,
            )?;
        }

        // build master state extra or get a ref to last applied master block
        let (mc_state_extra, master_ref) = if is_masterchain {
            let histogram = HistogramGuard::begin_with_labels(
                "tycho_collator_finalize_build_mc_state_extra_time_high",
                labels,
            );

            let (processed_to_anchor, _) = processed_upto.get_min_externals_processed_to()?;
            let prev_state = &self.state.prev_shard_data.observable_states()[0];
            let prev_processed_to_anchor = self
                .state
                .prev_shard_data
                .processed_upto()
                .get_min_externals_processed_to()?
                .0;
            let config_params =
                processed_accounts
                    .new_config_params
                    .map(|params| BlockchainConfig {
                        address: *config_address,
                        params,
                    });
            let (extra, min_ref_mc_seqno) = Self::create_mc_state_extra(
                &mut self.state.collation_data,
                processed_to_anchor,
                config_params,
                prev_state,
                prev_processed_to_anchor,
                collator_config,
                zerostate_id,
            )?;
            self.state
                .collation_data
                .update_ref_min_mc_seqno(min_ref_mc_seqno);

            self.extra.finalize_metrics.build_mc_state_extra_elapsed = histogram.finish();
            (Some(extra), None)
        } else {
            (None, Some(self.state.mc_data.make_block_ref()))
        };

        // HACK: make every 3-d block incorrect on debug if env variable defined
        //      use command `RUSTFLAGS="--cfg tycho_unstable" cargo ...` to activate it
        let version = if cfg!(tycho_unstable)
            && self
                .state
                .collation_data
                .block_id_short
                .seqno
                .is_multiple_of(3)
        {
            let val = std::env::var("HACK_MISMATCH_BLOCK_VER").unwrap_or_default();
            val.parse::<u32>().unwrap_or(0)
        } else {
            0
        };

        // build block info
        let mut new_block_info = BlockInfo {
            version,
            key_block: matches!(&mc_state_extra, Some(extra) if extra.after_key_block),
            shard,
            seqno: self.state.collation_data.block_id_short.seqno,
            gen_utime: self.state.collation_data.gen_utime,
            gen_utime_ms: self.state.collation_data.gen_utime_ms,
            start_lt: self.state.collation_data.start_lt,
            end_lt: self.state.collation_data.next_lt,
            gen_validator_list_hash_short: collation_session.collators().short_hash,
            gen_catchain_seqno: collation_session.seqno(),
            min_ref_mc_seqno: self.state.collation_data.min_ref_mc_seqno,
            prev_key_block_seqno: self.state.mc_data.prev_key_block_seqno,
            master_ref: master_ref.as_ref().map(Lazy::new).transpose()?,
            ..Default::default()
        };
        let prev_ref = self.state.prev_shard_data.get_blocks_ref()?;
        new_block_info.set_prev_ref(&prev_ref);

        // TODO: should set when slpit/merge logic implemented
        // info.after_merge = false;
        // info.before_split = false;
        // info.after_split = false;
        // info.want_split = false;
        // info.want_merge = false;

        let bc_global_version = self.state.mc_data.config.get_global_version()?;
        new_block_info.set_gen_software(Some(bc_global_version));

        let new_state_root;
        let total_validator_fees;
        let (merkle_build_result, new_observable_state) = {
            let histogram = HistogramGuard::begin_with_labels(
                "tycho_collator_finalize_build_state_update_time_high",
                labels,
            );

            // calculate shard accounts count
            // get old count
            let prev_state = &self.state.prev_shard_data.pure_states()[0];
            let mut shard_accounts_count = prev_state.state().underload_history;
            // fallback: count accounts in dict
            // NOTE: will be executed only once after node update
            if shard_accounts_count == 0 {
                shard_accounts_count =
                    prev_state.state().accounts.load()?.raw_keys().count() as u64;
            }
            // update count
            shard_accounts_count = shard_accounts_count
                .saturating_add(processed_accounts.added_accounts_count)
                .saturating_sub(processed_accounts.removed_accounts_count);

            self.state.collation_data.shard_accounts_count = shard_accounts_count;
            self.state.collation_data.updated_accounts_count =
                processed_accounts.updated_accounts_count;
            self.state.collation_data.added_accounts_count =
                processed_accounts.added_accounts_count;
            self.state.collation_data.removed_accounts_count =
                processed_accounts.removed_accounts_count;

            // calculate and log finalize block wu
            let updated_accounts_count = self.state.collation_data.updated_accounts_count;
            let in_msgs_len = self.state.collation_data.in_msgs.len() as u64;
            let out_msgs_len = self.state.collation_data.out_msgs.len() as u64;

            self.extra.finalize_wu.calculate_finalize_block_wu(
                &self.state.collation_config.work_units_params.finalize,
                &self.state.collation_config.work_units_params.execute,
                shard_accounts_count,
                updated_accounts_count,
                in_msgs_len,
                out_msgs_len,
            );

            tracing::debug!(target: tracing_targets::COLLATOR,
                "finalize_block_wu: {}, state_accounts_count: {}, \
                updated_accounts_count: {}, in_msgs: {}, out_msgs: {} ",
                self.extra.finalize_wu.finalize_block_wu(),
                shard_accounts_count, updated_accounts_count,
                in_msgs_len, out_msgs_len,
            );

            // calculate resume collation wu
            self.state.do_collate_wu.calculate_resume_collation_wu(
                &self.state.collation_config.work_units_params.finalize,
                &self.state.collation_config.work_units_params.execute,
                shard_accounts_count,
                updated_accounts_count,
                &self.state.mc_data,
                &shard,
            );

            let blocks_count_between_masters =
                self.state.mc_data.get_blocks_count_between_masters(&shard);

            tracing::debug!(target: tracing_targets::COLLATOR,
                "resume_collation_wu: {}, state_accounts_count: {}, \
                blocks_count_between_masters: {} ",
                self.state.do_collate_wu.resume_collation_wu,
                shard_accounts_count,
                blocks_count_between_masters,
            );

            // report shard blocks count in last master block
            if !shard.is_masterchain() && self.state.is_first_block_after_prev_master {
                metrics::gauge!("tycho_shard_blocks_count_in_last_master_block", labels)
                    .set(blocks_count_between_masters as f64);
            }

            // compute total wu used from last anchor
            let mut new_wu_used_from_last_anchor = wu_used_from_last_anchor
                .saturating_add(self.extra.execute_result.prepare_msg_groups_wu.total_wu())
                .saturating_add(self.extra.execute_result.execute_wu.total_wu())
                .saturating_add(self.extra.finalize_wu.total_wu());
            // append resume collation wu only on the first block after master
            if self.state.is_first_block_after_prev_master {
                new_wu_used_from_last_anchor = new_wu_used_from_last_anchor
                    .saturating_add(self.state.do_collate_wu.resume_collation_wu);
            }

            // total wu used should cover max the number of anchors
            // which can be imported by collator
            let max_consensus_lag_rounds = self
                .state
                .mc_data
                .config
                .get_consensus_config()?
                .max_consensus_lag_rounds
                .get();
            let max_anchors_processing_lag_rounds =
                max_anchors_processing_lag_rounds(max_consensus_lag_rounds) as u64;
            let wu_used_to_import_next_anchor =
                self.state.collation_config.wu_used_to_import_next_anchor;
            let max_wu_used_limit =
                (max_anchors_processing_lag_rounds.saturating_div(WAVE_ROUNDS as u64) + 1)
                    .saturating_mul(wu_used_to_import_next_anchor);

            tracing::info!(target: tracing_targets::COLLATOR,
                "wu_used_from_last_anchor update: old={}, new={}, max_limit={}, \
                read_msg_groups_wu_total={}, execute_groups_wu_total={}, finalize_wu_total={}",
                wu_used_from_last_anchor,
                new_wu_used_from_last_anchor,
                max_wu_used_limit,
                self.extra.execute_result.prepare_msg_groups_wu.total_wu(),
                self.extra.execute_result.execute_wu.total_wu(),
                self.extra.finalize_wu.total_wu(),
            );

            new_wu_used_from_last_anchor = new_wu_used_from_last_anchor.min(max_wu_used_limit);

            // build new state
            let mut new_observable_state = Box::new(ShardStateUnsplit {
                global_id: self.state.mc_data.global_id,
                shard_ident: new_block_info.shard,
                seqno: new_block_info.seqno,
                vert_seqno: 0, // not used in the current implementation
                gen_utime: new_block_info.gen_utime,
                gen_utime_ms: new_block_info.gen_utime_ms,
                gen_lt: new_block_info.end_lt,
                min_ref_mc_seqno: new_block_info.min_ref_mc_seqno,
                processed_upto: Lazy::new(&processed_upto.clone().try_into()?)?,
                before_split: new_block_info.before_split, // not used in the current implementation
                accounts: Lazy::new(&processed_accounts.shard_accounts)?,
                overload_history: new_wu_used_from_last_anchor,
                underload_history: shard_accounts_count,
                total_balance: value_flow.to_next_block.clone(),
                total_validator_fees: self.state.prev_shard_data.total_validator_fees().clone(),
                libraries: Dict::new(),
                master_ref,
                custom: mc_state_extra.as_ref().map(Lazy::new).transpose()?,
            });

            new_observable_state
                .total_validator_fees
                .try_add_assign(&value_flow.fees_collected)?;
            new_observable_state
                .total_validator_fees
                .try_sub_assign(&value_flow.recovered)?;

            if is_masterchain {
                new_observable_state.libraries = public_libraries.clone();
            }

            new_state_root = CellBuilder::build_from(&new_observable_state)?;

            let old_split_at = split_aug_dict_raw(
                self.state.prev_shard_data.observable_accounts().clone(),
                merkle_split_depth,
            )?
            .into_keys()
            .collect::<ahash::HashSet<_>>();

            let new_split_at =
                split_aug_dict_raw(new_observable_state.accounts.load()?, merkle_split_depth)?
                    .into_keys()
                    .collect::<ahash::HashSet<_>>();

            total_validator_fees = new_observable_state.total_validator_fees.clone();

            // calc merkle update
            let merkle_update_result = create_merkle_update(
                &shard,
                self.state.prev_shard_data.pure_state_root(),
                &new_state_root,
                usage_tree,
                old_split_at,
                new_split_at,
            )?;

            self.extra.finalize_metrics.build_state_update_elapsed = histogram.finish();
            (merkle_update_result, new_observable_state)
        };

        let (new_block, new_block_extra, new_mc_block_extra) = {
            let histogram = HistogramGuard::begin_with_labels(
                "tycho_collator_finalize_build_block_time_high",
                labels,
            );

            // calc block extra
            let mut new_block_extra = BlockExtra {
                in_msg_description: Lazy::new(&in_msgs)?,
                out_msg_description: Lazy::new(&out_msgs)?,
                account_blocks: Lazy::new(&processed_accounts.account_blocks)?,
                rand_seed: self.state.collation_data.rand_seed,
                created_by: self.state.collation_data.created_by,
                ..Default::default()
            };

            let new_mc_block_extra = if let Some(mc_state_extra) = &mc_state_extra {
                let new_mc_block_extra = McBlockExtra {
                    shards: mc_state_extra.shards.clone(),
                    fees: self.state.collation_data.shard_fees.clone(),
                    // NOTE: Intended to store signatures of the previous master block
                    //      for validation purposes. Not used in the current implementation
                    prev_block_signatures: Default::default(),
                    mint_msg: self
                        .state
                        .collation_data
                        .mint_msg
                        .as_ref()
                        .map(Lazy::new)
                        .transpose()?,
                    recover_create_msg: self
                        .state
                        .collation_data
                        .recover_create_msg
                        .as_ref()
                        .map(Lazy::new)
                        .transpose()?,
                    config: if mc_state_extra.after_key_block {
                        Some(mc_state_extra.config.clone())
                    } else {
                        None
                    },
                };

                new_block_extra.custom = Some(Lazy::new(&new_mc_block_extra)?);

                Some(new_mc_block_extra)
            } else {
                None
            };

            self.state.collation_data.diff_tail_len = diff_tail_len;

            // construct block
            let block = Block {
                global_id: self.state.mc_data.global_id,
                info: Lazy::new(&new_block_info)?,
                value_flow: Lazy::new(&value_flow)?,
                state_update: Lazy::new(&merkle_build_result.update)?,
                // do not use out msgs queue updates
                out_msg_queue_updates: OutMsgQueueUpdates {
                    diff_hash: *queue_diff.hash(),
                    tail_len: diff_tail_len,
                },
                extra: Lazy::new(&new_block_extra)?,
            };

            // TODO: Check (assert) whether the serialized block contains usage cells
            let root = CellBuilder::build_from(&block)?;

            let mut data = Vec::new();
            {
                let header = boc::ser::BocHeader::<ahash::RandomState>::with_root_and_cache(
                    root.as_ref(),
                    block_serializer_cache.take_boc_header_cache(),
                );
                header.encode_rayon(&mut data);

                let cache = header.into_cache();
                let rev_indices_capacity = cache.rev_indices_capacity();
                let rev_cells_capacity = cache.rev_cells_capacity();
                block_serializer_cache.set_boc_header_cache(cache);

                metrics::gauge!("tycho_collator_boc_cache_rev_indices_capacity", labels)
                    .set(rev_indices_capacity as f64);
                metrics::gauge!("tycho_collator_boc_cache_rev_cells_capacity", labels)
                    .set(rev_cells_capacity as f64);
            };

            let block_id = BlockId {
                shard,
                seqno: self.state.collation_data.block_id_short.seqno,
                root_hash: *root.repr_hash(),
                file_hash: Boc::file_hash_blake(&data),
            };

            let block = BlockStuff::from_block_and_root(&block_id, block, root, data.len());

            self.extra.finalize_metrics.build_block_elapsed = histogram.finish();

            (
                WithArchiveData::new(block, data),
                new_block_extra,
                new_mc_block_extra,
            )
        };

        let new_block_id = *new_block.id();

        // log block debug info
        tracing::info!(target: tracing_targets::COLLATOR,
            "collated_block_info: {:?}",
            BlockDebugInfo {
                block_id: &new_block_id,
                block_info: &new_block_info,
                prev_ref: &prev_ref,
                state: &new_observable_state,
                processed_upto: &processed_upto,
                out_msg_queue_updates: &new_block.block().out_msg_queue_updates,
                value_flow: &value_flow,
                mc_top_shards: self.state.collation_data.shards(),
                mc_state_extra: mc_state_extra.as_ref(),
                merkle_update_hash: new_block.block().state_update.repr_hash(),
                merkle_update: &merkle_build_result.update,
                block_extra: &new_block_extra,
                mc_block_extra: new_mc_block_extra.as_ref(),
            },
        );

        let processed_to_anchor_id = processed_upto.get_min_externals_processed_to()?.0;

        let new_mc_data = match mc_state_extra {
            None => None,
            Some(extra) => {
                let prev_key_block_seqno = if extra.after_key_block {
                    new_block_id.seqno
                } else if let Some(block_ref) = &extra.last_key_block {
                    block_ref.seqno
                } else {
                    0
                };

                let shards = extra.shards.as_vec()?;

                let top_processed_to_anchor = detect_top_processed_to_anchor(
                    shards.iter().map(|(_, d)| *d),
                    processed_to_anchor_id,
                );

                Some(Arc::new(McData {
                    global_id: new_block.as_ref().global_id,
                    block_id: *new_block.id(),

                    prev_key_block_seqno,
                    gen_lt: new_block_info.end_lt,
                    gen_chain_time: self.state.collation_data.get_gen_chain_time(),
                    libraries: public_libraries,
                    total_validator_fees,

                    global_balance: extra.global_balance.clone(),
                    shards,
                    config: extra.config,
                    validator_info: extra.validator_info,
                    consensus_info: extra.consensus_info,

                    processed_upto: processed_upto.clone(),
                    top_processed_to_anchor,
                    ref_mc_state_handle: self.state.prev_shard_data.ref_mc_state_handle().clone(),
                    shards_processed_to_by_partitions: self
                        .state
                        .collation_data
                        .mc_shards_processed_to_by_partitions
                        .clone(),
                    prev_mc_data: Some(PrevMcData {
                        shards: self.state.mc_data.shards.clone(),
                        consensus_info: self.state.mc_data.consensus_info,
                    }),
                }))
            }
        };

        let block_candidate = Box::new(BlockCandidate {
            ref_by_mc_seqno,
            block: new_block,
            is_key_block: new_block_info.key_block,
            consensus_config_changed: self.state.collation_data.consensus_config_changed,
            prev_blocks_ids: self.state.prev_shard_data.blocks_ids().clone(),
            top_shard_blocks_ids: self
                .state
                .collation_data
                .top_shard_blocks
                .iter()
                .map(|b| b.block_id)
                .collect(),
            collated_file_hash: HashBytes::ZERO,
            chain_time: self.state.collation_data.get_gen_chain_time(),
            processed_to_anchor_id,
            value_flow,
            created_by: self.state.collation_data.created_by,
            queue_diff_aug: queue_diff.build(&new_block_id),
            // Proof signatures describe the session that signed this block.
            // A key block may update the next session into its resulting state,
            // so use pre-block consensus info here.
            consensus_info: self.state.mc_data.consensus_info,
            processed_upto,
        });

        self.extra.finalize_metrics.finalize_block_elapsed = histogram.finish();

        Ok((
            FinalizeBlockResult {
                collation_data: self.state.collation_data,
                block_candidate,
                mc_data: new_mc_data,
                merkle_build: merkle_build_result,
                new_state_root,
                new_observable_state,
                finalize_wu: self.extra.finalize_wu,
                finalize_metrics: self.extra.finalize_metrics,
                do_collate_wu: self.state.do_collate_wu,
                old_mc_data: self.state.mc_data,
                collation_config: self.state.collation_config,
            },
            self.extra.execute_result,
        ))
    }

    pub(super) fn create_mc_state_extra(
        collation_data: &mut BlockCollationData,
        processed_to_anchor: u32, // last processed to anchor in collated master block
        config_params: Option<BlockchainConfig>,
        prev_state: &ShardStateStuff,
        prev_processed_to_anchor: u32, // last processed to anchor in previous master block
        _collator_config: Arc<CollatorConfig>,
        zerostate_id: ZerostateId,
    ) -> Result<(McStateExtra, u32)> {
        // 1. update config params and detect key block
        let prev_state_extra = prev_state.state_extra()?;
        let prev_config = &prev_state_extra.config;
        let (config, mut is_key_block) =
            admit_config(prev_config, config_params, collation_data.gen_utime);

        // 1.10. update genesis round and time from the mempool global config if present and higher
        let mut consensus_info = prev_state_extra.consensus_info;

        if let Some(mp_cfg_override) = &collation_data.mempool_config_override
            && (mp_cfg_override.genesis_info).overrides(&consensus_info.genesis_info)
        {
            // mempool applied genesis and config during boot, now update genesis in state
            consensus_info.genesis_info = mp_cfg_override.genesis_info;

            is_key_block = true;
        }

        // 2. update shard_hashes and shard_fees
        let workchains = config.get_workchains()?;
        // check if need to start new collation session for shards

        // NOTE: currently we do not implement the logic of node rotation inside one set,
        //      so we will not use session liftime and will check only for a key block
        // let current_gen_utime = collation_data.gen_utime;
        // let prev_gen_utime = prev_state.state().gen_utime;
        // let update_shard_cc = {
        //     let lifetimes = current_gen_utime / collation_config.shard_catchain_lifetime;
        //     let prev_lifetimes = prev_gen_utime / collation_config.shard_catchain_lifetime;
        //     is_key_block || (lifetimes > prev_lifetimes)
        // };
        let update_shard_cc = is_key_block;

        let min_ref_mc_seqno =
            Self::update_shard_config(collation_data, &workchains, update_shard_cc)?;

        // 3. save new shard_hashes
        let shards_iter = collation_data
            .get_shards()?
            .iter()
            .map(|(k, v)| (k, v.as_ref()));
        let shards = ShardHashes::from_shards(shards_iter)?;

        // 4. check extension flags
        // prev_state_extra.flags is checked in the McStateExtra::load_from

        // 5. update validator_info and consensus_info
        let mut validator_info = None;

        if is_key_block {
            let session_update = KbNextSessionUpdate::new(prev_config, &config)?;
            let session_start = KbNextSessionStart::new(
                collation_data,
                prev_processed_to_anchor,
                prev_state_extra,
                prev_config.get_consensus_config()?,
                &config.get_consensus_config()?,
                &consensus_info,
            );

            // remember if consensus config changed
            collation_data.consensus_config_changed =
                Some(session_start.is_consensus_config_changed);

            let next_session_start_round =
                session_start.round(&mut consensus_info, processed_to_anchor);

            validator_info = session_update.apply(
                &mut consensus_info,
                next_session_start_round,
                &session_start,
            )?;
        }
        let validator_info = validator_info.unwrap_or(ValidatorInfo {
            nx_cc_updated: false,
            ..prev_state_extra.validator_info
        });

        // 6. update prev_blocks (add prev block's id to the dictionary)
        let prev_is_key_block = collation_data.block_id_short.seqno == zerostate_id.seqno + 1 // prev block is a keyblock if it is a zerostate
            || prev_state_extra.after_key_block;
        let mut prev_blocks = prev_state_extra.prev_blocks.clone();
        let prev_blk_ref = BlockRef {
            end_lt: prev_state.state().gen_lt,
            seqno: prev_state.block_id().seqno,
            root_hash: prev_state.block_id().root_hash,
            file_hash: prev_state.block_id().file_hash,
        };

        if prev_is_key_block
            || !prev_state_extra
                .config
                .get_global_version()?
                .capabilities
                .contains(GlobalCapability::CapOmitMasterBlockHistory)
        {
            prev_blocks.set(
                prev_state.block_id().seqno,
                KeyMaxLt {
                    has_key_block: prev_is_key_block,
                    max_end_lt: prev_state.state().gen_lt,
                },
                &KeyBlockRef {
                    is_key_block: prev_is_key_block,
                    block_ref: prev_blk_ref.clone(),
                },
            )?;
        }

        // 7. update last_key_block
        let last_key_block = if prev_state_extra.after_key_block {
            Some(prev_blk_ref)
        } else {
            prev_state_extra.last_key_block.clone()
        };

        // 8. update global balance
        let mut global_balance = prev_state_extra.global_balance.clone();
        global_balance.try_add_assign(&collation_data.value_flow.created)?;
        global_balance.try_add_assign(&collation_data.value_flow.minted)?;
        global_balance.try_sub_assign(&collation_data.value_flow.burned)?;
        global_balance.try_add_assign(&collation_data.shard_fees.root_extra().create)?;

        // 9. pack new McStateExtra
        let mc_state_extra = McStateExtra {
            shards,
            config,
            validator_info,
            consensus_info,
            prev_blocks,
            after_key_block: is_key_block,
            last_key_block,
            block_create_stats: None,
            global_balance,
        };

        Ok((mc_state_extra, min_ref_mc_seqno))
    }

    fn update_shard_config(
        collation_data: &mut BlockCollationData,
        _wc_set: &Dict<i32, WorkchainDescription>,
        _update_cc: bool,
    ) -> Result<u32> {
        // TODO: here should be the split/merge logic, refer to old node impl

        // STUB: just do nothing for now: no split/merge, no session rotation
        let mut min_ref_mc_seqno = u32::MAX;
        for shard_descr in collation_data.get_shards_mut()?.values_mut() {
            min_ref_mc_seqno = std::cmp::min(min_ref_mc_seqno, shard_descr.min_ref_mc_seqno);
        }

        Ok(min_ref_mc_seqno)
    }

    fn build_accounts(
        executor: MessagesExecutor,
        config_address: &HashBytes,
        split_depth: u8,
        public_libraries: &mut Dict<HashBytes, LibDescr>,
    ) -> Result<ProcessedAccounts> {
        let shard_ident = executor.shard_id();
        let labels = [("workchain", shard_ident.workchain().to_string())];

        let is_masterchain = shard_ident.is_masterchain();
        let workchain = shard_ident.workchain();

        let mut new_config_params = None;
        let (updated_accounts, shard_accounts) = executor.into_accounts_cache_raw();

        let split_depth = if is_masterchain { 0 } else { split_depth };
        let shard_count = 2usize.pow(split_depth as _);

        // Collect account updates while merging masterchain info.
        let mut account_modifications = FastHashMap::<ShardIdent, Vec<_>>::with_capacity_and_hasher(
            shard_count,
            Default::default(),
        );

        let mut public_libraries_diff = PublicLibsDiff::new(public_libraries.clone());

        // count added and removed accounts to track the total shard accounts count
        let mut added_accounts_count = 0;
        let mut removed_accounts_count = 0;

        // Update shard accounts
        let histogram = HistogramGuard::begin_with_labels(
            "tycho_collator_finalize_update_shard_accounts_time_high",
            &labels,
        );
        let updated_accounts = updated_accounts
            .filter(|account| !account.transactions.is_empty())
            .map(|mut updated_account| {
                if is_masterchain {
                    if &updated_account.account_addr == config_address
                        && let Some(Account {
                            state:
                                AccountState::Active(StateInit {
                                    data: Some(data), ..
                                }),
                            ..
                        }) = updated_account
                            .shard_account
                            .load_account()
                            .context("failed to load account")?
                    {
                        new_config_params = parse_config_account_data(&data);
                    }

                    public_libraries_diff
                        .merge(
                            &updated_account.account_addr,
                            std::mem::take(&mut updated_account.public_libs_diff),
                        )
                        .context("failed to add public libraries diff")?;
                }

                // count added and removed accounts
                if updated_account.exists == AccountExistence::Created {
                    added_accounts_count += 1;
                } else if updated_account.exists == AccountExistence::Removed {
                    removed_accounts_count += 1;
                }

                let op = match updated_account.exists {
                    AccountExistence::Exists | AccountExistence::Created => {
                        let extra = DepthBalanceInfo {
                            // NOTE: will need to set when we implement accounts split/merge logic
                            split_depth: 0,
                            balance: updated_account.balance.clone(),
                        };
                        let value = updated_account.shard_account.clone();
                        Some((extra, value))
                    }
                    AccountExistence::NotExists | AccountExistence::Removed => None,
                };

                let shard_ident =
                    shard_ident_at_depth(workchain, &updated_account.account_addr, split_depth);
                account_modifications
                    .entry(shard_ident)
                    .or_default()
                    .push((updated_account.account_addr, op));

                Ok(updated_account)
            })
            .collect::<Result<Vec<_>>>()?;

        account_modifications
            .par_iter_mut()
            .for_each(|(_, items)| items.sort_by_key(|(a, _)| *a));

        let shard_accounts = {
            let split_shard_accounts = split_aug_dict(workchain, shard_accounts, split_depth)?;

            let split_shard_accounts_with_updates = split_shard_accounts
                .into_iter()
                .map(|(shard, shard_accounts)| {
                    let account_updates = account_modifications.remove(&shard);
                    (shard, (shard_accounts, account_updates))
                })
                .collect::<BTreeMap<_, _>>();

            let updated_shard_accounts = split_shard_accounts_with_updates
                .into_par_iter()
                .map(|(shard, (shard_accounts, account_updates))| {
                    let mut shard_accounts = RelaxedAugDict::from_full(&shard_accounts);

                    if let Some(updates) = account_updates {
                        shard_accounts
                            .modify_with_sorted_iter(updates)
                            .context("failed to modify accounts dict")?;
                    }

                    Ok((shard, shard_accounts))
                })
                .collect::<Result<BTreeMap<_, _>>>()?;

            merge_relaxed_aug_dicts(updated_shard_accounts)?
        };

        let update_shard_accounts_elapsed = histogram.finish();

        // Build account transactions in parallel
        let histogram = HistogramGuard::begin_with_labels(
            "tycho_collator_finalize_build_accounts_blocks_time_high",
            &labels,
        );
        let account_blocks = updated_accounts
            .into_par_iter()
            .map(|updated_account| {
                // Add account block.
                let transactions = AugDict::try_from_btree(&updated_account.transactions)
                    .context("failed to build account block transactions")?;

                Ok::<_, anyhow::Error>(AccountBlock {
                    state_update: updated_account.build_hash_update(),
                    account: updated_account.account_addr,
                    transactions,
                })
            })
            .collect_vec_list();

        let account_blocks = account_blocks
            .into_iter()
            .flat_map(move |chunk| {
                chunk.into_iter().map(|res| {
                    let account_block = res?;
                    Ok((account_block.account, account_block))
                })
            })
            .collect::<Result<BTreeMap<_, _>>>()?;

        let updated_accounts_count = account_blocks.len() as u64;

        let account_blocks = RelaxedAugDict::try_from_sorted_iter_any(
            account_blocks
                .into_iter()
                .map(|(k, v)| (k, v.transactions.root_extra().clone(), v)),
        )?;

        let build_accounts_blocks_elapsed = histogram.finish();

        // TODO: Can be moved into a rayon `s.spawn` to update libraries in parallel with accounts.
        //       But this might add some visible overhead since we need to wait for a free worker.
        *public_libraries = public_libraries_diff
            .finalize()
            .context("failed to finalize public libraries dict")?;

        Ok(ProcessedAccounts {
            account_blocks: account_blocks.build()?,
            shard_accounts,
            new_config_params,
            updated_accounts_count,
            added_accounts_count,
            removed_accounts_count,
            update_shard_accounts_elapsed,
            build_accounts_blocks_elapsed,
        })
    }

    fn build_in_msgs(items: &BTreeMap<HashBytes, PreparedInMsg>) -> Result<InMsgDescr> {
        RelaxedAugDict::try_from_sorted_iter_lazy(
            items
                .iter()
                .map(|(msg_id, msg)| (msg_id, &msg.import_fees, &msg.in_msg)),
        )?
        .build()
        .map_err(Into::into)
    }

    fn build_out_msgs(items: &BTreeMap<HashBytes, PreparedOutMsg>) -> Result<OutMsgDescr> {
        RelaxedAugDict::try_from_sorted_iter_lazy(
            items
                .iter()
                .map(|(msg_id, msg)| (msg_id, &msg.exported_value, &msg.out_msg)),
        )?
        .build()
        .map_err(Into::into)
    }

    fn check_value_flow(
        value_flow: &ValueFlow,
        collation_data: &BlockCollationData,
        config: &BlockchainConfig,
        prev_shard_data: &PrevData,
        in_msgs: &InMsgDescr,
        out_msgs: &OutMsgDescr,
        processed_accounts: &ProcessedAccounts,
    ) -> Result<()> {
        let is_masterchain = collation_data.block_id_short.is_masterchain();

        // Fees recovery.
        if value_flow.recovered.is_zero() {
            anyhow::ensure!(
                collation_data.recover_create_msg.is_none(),
                "ValueFlow of block {} has no recovered fees, \
                but there is a recovery InMsg",
                collation_data.block_id_short
            );
        } else {
            anyhow::ensure!(
                is_masterchain,
                "ValueFlow of block {} is invalid \
                (non-zero recovered value in a non-masterchain block)",
                collation_data.block_id_short
            );
            anyhow::ensure!(
                collation_data.recover_create_msg.is_some(),
                "ValueFlow of block {} has recovered fees, \
                but there is no recovery InMsg",
                collation_data.block_id_short
            );
        }

        // Minting.
        if value_flow.minted.is_zero() {
            anyhow::ensure!(
                collation_data.mint_msg.is_none(),
                "ValueFlow of block {} has a zero minted value, \
                but there is a mint InMsg",
                collation_data.block_id_short
            );
        } else {
            anyhow::ensure!(
                is_masterchain,
                "ValueFlow of block {} is invalid \
                (non-zero minted value in a non-masterchain block)",
                collation_data.block_id_short
            );
            anyhow::ensure!(
                collation_data.mint_msg.is_some(),
                "ValueFlow of block {} has a non-zero minted value, \
                but there is no mint InMsg",
                collation_data.block_id_short
            );
        }

        // Burning.
        anyhow::ensure!(
            is_masterchain || value_flow.burned.is_zero(),
            "ValueFlow of block {} is invalid \
            (non-zero burned in a non-masterchain block)",
            collation_data.block_id_short
        );

        // Block creation reward.
        let mut created = config
            .get_block_creation_reward(is_masterchain)
            .unwrap_or_default();
        created >>= collation_data.block_id_short.shard.prefix_len() as u8;
        anyhow::ensure!(
            value_flow.created == CurrencyCollection::from(created),
            "ValueFlow of block {} declares block creation reward {}, \
            but the current configuration expects it to be {}",
            collation_data.block_id_short,
            value_flow.created.tokens,
            created
        );

        // Imported shard fees.
        anyhow::ensure!(
            is_masterchain || value_flow.fees_imported.is_zero(),
            "ValueFlow of block {} is invalid \
            (non-zero fees_imported in a non-masterchain block)",
            collation_data.block_id_short
        );

        // Previous total shard balance.
        let from_prev_block = &prev_shard_data.observable_accounts().root_extra().balance;
        anyhow::ensure!(
            value_flow.from_prev_block == *from_prev_block,
            "ValueFlow for {} declares from_prev_block={}, \
            but the total balance present in the previous state is {}",
            collation_data.block_id_short,
            value_flow.from_prev_block.tokens,
            from_prev_block.tokens
        );

        // Next total shard balance.
        let to_next_block = &processed_accounts.shard_accounts.root_extra().balance;
        anyhow::ensure!(
            value_flow.to_next_block == *to_next_block,
            "ValueFlow for {} declares to_next_block={}, \
            but the total balance present in the new state is {}",
            collation_data.block_id_short,
            value_flow.to_next_block.tokens,
            to_next_block.tokens
        );

        // Imported messages value.
        let imported = &in_msgs.root_extra().value_imported;
        anyhow::ensure!(
            value_flow.imported == *imported,
            "ValueFlow for {} declares imported={}, \
            but the total inbound messages value from InMsgDescr is {}",
            collation_data.block_id_short,
            value_flow.imported.tokens,
            imported.tokens
        );

        // Exported messages value.
        let exported = out_msgs.root_extra();
        anyhow::ensure!(
            value_flow.exported == *exported,
            "ValueFlow for {} declares exported={}, \
            but the total outbound messages value from OutMsgDescr is {}",
            collation_data.block_id_short,
            value_flow.exported.tokens,
            exported.tokens
        );

        // Fees collected in this block.
        let transaction_fees = processed_accounts.account_blocks.root_extra();
        let in_msgs_fees = in_msgs.root_extra().fees_collected;
        let mut fees_collected = transaction_fees.clone();
        fees_collected.try_add_assign_tokens(in_msgs_fees)?;
        fees_collected.try_add_assign_tokens(value_flow.fees_imported.tokens)?;
        fees_collected.try_add_assign_tokens(value_flow.created.tokens)?;

        anyhow::ensure!(
            value_flow.fees_collected == fees_collected,
            "ValueFlow for {} declares fees_collected={}, \
            but the computed amount is {}, where \
            transaction_fees={}, in_msgs_fees={}, fees_imported={} and created={}",
            collation_data.block_id_short,
            value_flow.fees_collected.tokens,
            fees_collected.tokens,
            transaction_fees.tokens,
            in_msgs_fees,
            value_flow.fees_imported.tokens,
            value_flow.created.tokens,
        );

        // Validate balance delta.
        if !value_flow.validate()? {
            anyhow::bail!(
                "ValueFlow for {} \
                is invalid (incoming flow != outgoing flow): {:?}",
                collation_data.block_id_short,
                value_flow,
            )
        }

        Ok(())
    }
}

#[derive(Default)]
struct ProcessedAccounts {
    account_blocks: AccountBlocks,
    shard_accounts: ShardAccounts,
    new_config_params: Option<BlockchainConfigParams>,
    updated_accounts_count: u64,
    added_accounts_count: u64,
    removed_accounts_count: u64,
    update_shard_accounts_elapsed: Duration,
    build_accounts_blocks_elapsed: Duration,
}

fn create_merkle_update(
    shard_id: &ShardIdent,
    old_state_root: &Cell,
    new_state_root: &Cell,
    usage_tree: UsageTree,
    old_split_at: ahash::HashSet<HashBytes>,
    new_split_at: ahash::HashSet<HashBytes>,
) -> Result<MerkleBuildResult> {
    let labels = [("workchain", shard_id.workchain().to_string())];
    let histogram =
        HistogramGuard::begin_with_labels("tycho_collator_create_merkle_update_time_high", &labels);

    let merkle_update_builder =
        MerkleUpdate::create(old_state_root.as_ref(), new_state_root.as_ref(), usage_tree);

    let state_update = merkle_update_builder.par_build_with_stats(old_split_at, new_split_at)?;

    let elapsed = histogram.finish();

    tracing::debug!(
        target: tracing_targets::COLLATOR,
        elapsed = %humantime::format_duration(elapsed),
        "merkle update created"
    );

    Ok(state_update)
}

mod vset_update_start {
    use tycho_block_util::block::CatchainSeqnoMode;

    use super::*;

    #[cfg_attr(test, derive(Clone, Debug))]
    pub struct KbNextSessionStart {
        prev_consensus_config: ConsensusConfig,
        prev_catchain_seqno: u32,

        is_consensus_info_overridden: bool,
        pub is_consensus_config_changed: bool,
        is_curr_switch_after_pause: bool,
        gen_chain_time_millis: u64,

        after_pause_round: u32,
    }

    impl KbNextSessionStart {
        pub fn new(
            collation_data: &BlockCollationData,
            prev_processed_to_anchor: MempoolAnchorId,
            prev_state_extra: &McStateExtra,
            prev_consensus_config: ConsensusConfig,
            consensus_config: &ConsensusConfig,
            consensus_info: &ConsensusInfo,
        ) -> Self {
            let after_pause_round =
                Self::after_pause_round(prev_processed_to_anchor, &prev_consensus_config);

            Self {
                is_consensus_info_overridden: consensus_info != &prev_state_extra.consensus_info,
                is_consensus_config_changed: prev_consensus_config != *consensus_config,
                is_curr_switch_after_pause: consensus_info.vset_switch_round > after_pause_round,
                gen_chain_time_millis: collation_data.get_gen_chain_time(),

                after_pause_round,

                prev_consensus_config,
                prev_catchain_seqno: prev_state_extra.validator_info.catchain_seqno,
            }
        }

        /// `prev_processed_to_anchor` is a round in the ending session, after which
        /// mempool can create `max_consensus_lag` rounds in DAG until it stops to wait
        fn after_pause_round(
            prev_processed_to_anchor: u32,
            prev_consensus_config: &ConsensusConfig,
        ) -> u32 {
            prev_processed_to_anchor
                + prev_consensus_config.max_consensus_lag_rounds.get() as u32
                + 1 // `+1` because it will be the first mempool round in the new session
        }

        /// NOTE: we will use it only if vset of shuffle flag changed
        pub fn round(
            &self,
            consensus_info: &mut ConsensusInfo,
            processed_to_anchor: MempoolAnchorId,
        ) -> u32 {
            // on recovery override: just use passed value; if a signed block includes equal or
            // lesser value as 'processed_up_to_anchor' - mempool will throw error before start
            if self.is_consensus_info_overridden {
                return consensus_info.genesis_info.start_round + 1;
            }

            // update genesis on config change only if it is not already overridden
            if self.is_consensus_config_changed {
                consensus_info.genesis_info = GenesisInfo {
                    // mempool reboots when block gets signed, old session anchors are dropped
                    // collator should drop all imported cached anchors on resume
                    start_round: processed_to_anchor,
                    // this is max imported anchor time, next one must be from new session
                    genesis_millis: self.gen_chain_time_millis + 1,
                };

                // start round is attributed in block, so we should not use it for v_set change
                return consensus_info.genesis_info.start_round + 1;
            }

            if self.is_curr_switch_after_pause {
                // just overwrite (skip) outdated v_set preserving prev_* attributes;
                // currently set switch round may be greater because of full history requirement
                self.after_pause_round.max(consensus_info.vset_switch_round)
            } else if consensus_info.vset_switch_round > consensus_info.genesis_info.start_round {
                // consensus session cannot abort until reaching full history amount of rounds,
                // because mempool has to re-validate historical points during sync,
                // and can hold just one previous vset to check peer authority
                let full_history_round = consensus_info.vset_switch_round
                    + self.prev_consensus_config.max_total_rounds();
                self.after_pause_round.max(full_history_round + 1)
            } else {
                // mempool history does not span across genesis,
                // so can change vset earlier without invalidating points
                self.after_pause_round
            }
        }
    }

    #[cfg_attr(test, derive(Debug))]
    pub struct KbNextSessionUpdate {
        prev_shuffle_mc_validators: bool,
        prev_vset_hash: HashBytes,

        catchain_seqno_mode: CatchainSeqnoMode,
        shuffle_mc_validators: bool,
        current_vset: Cell,
    }

    impl KbNextSessionUpdate {
        pub fn new(prev_config: &BlockchainConfig, config: &BlockchainConfig) -> Result<Self> {
            Ok(Self {
                // NOTE: We intentionaly use current validator set from previous config
                //       instead of just using the `prev_vset`.
                prev_shuffle_mc_validators: {
                    prev_config.get_collation_config()?.shuffle_mc_validators
                },
                prev_vset_hash: *prev_config.get_current_validator_set_raw()?.repr_hash(),

                catchain_seqno_mode: CatchainSeqnoMode::from_capabilities(
                    config.get_global_version()?.capabilities,
                ),
                shuffle_mc_validators: config.get_collation_config()?.shuffle_mc_validators,
                current_vset: config.get_current_validator_set_raw()?,
            })
        }

        pub fn apply(
            &self,
            consensus_info: &mut ConsensusInfo,
            next_session_start_round: u32,
            session_start: &KbNextSessionStart,
        ) -> Result<Option<ValidatorInfo>> {
            let is_vset_same = *self.current_vset.repr_hash() == self.prev_vset_hash;
            let is_shuffle_same = self.shuffle_mc_validators == self.prev_shuffle_mc_validators;
            if is_vset_same && is_shuffle_same {
                return Ok(None);
            }

            // simultaneously update session_seqno in collation and consensus if v_(sub)_set changes;
            // genesis change (recovery or config) should not rotate validators by itself, so it
            // doesn't allow to apply scheduled v_set immediately despite it splits dag history
            //
            // take prev_* attributes for mempool to calculate a subset from v_set (if used);
            // also mempool may skip a short-lived session that ended sooner than schedule
            // was applied in mempool (but subset rotations should not be that short)
            if !session_start.is_curr_switch_after_pause {
                consensus_info.prev_shuffle_mc_validators = self.prev_shuffle_mc_validators;
                consensus_info.prev_vset_switch_round = consensus_info.vset_switch_round;
            }

            // next session start is calculated to be safely (re-)scheduled after mempool pause
            consensus_info.vset_switch_round = next_session_start_round;

            // calculate next validator subset and hash
            let current_vset = self.current_vset.parse::<ValidatorSet>()?;
            let Some((_, validator_list_hash_short)) = current_vset
                .compute_mc_subset(next_session_start_round, self.shuffle_mc_validators)
            else {
                anyhow::bail!(
                    "Error calculating subset of validators for next session: \
                     shard_id = {}, start_round = {next_session_start_round}",
                    ShardIdent::MASTERCHAIN,
                );
            };

            let catchain_seqno = match self.catchain_seqno_mode {
                CatchainSeqnoMode::Original => next_session_start_round,
                CatchainSeqnoMode::Sequential => session_start
                    .prev_catchain_seqno
                    .checked_add(1)
                    .context("catchain seqno overflow")?,
            };

            Ok(Some(ValidatorInfo {
                validator_list_hash_short,
                // TODO: rename field in types
                catchain_seqno,
                nx_cc_updated: true,
            }))
        }
    }

    #[cfg(all(test, feature = "test"))]
    mod tests {
        use rand::random;
        use tycho_consensus::test_utils::default_test_config;

        use super::*;

        fn v_set_cell() -> Cell {
            let v_set = ValidatorSet {
                utime_since: 0,
                utime_until: u32::MAX,
                main: 1.try_into().unwrap(),
                total_weight: 1,
                list: vec![ValidatorDescription {
                    public_key: HashBytes([1; 32]),
                    weight: 1,
                    adnl_addr: None,
                    mc_seqno_since: 0,
                    prev_total_weight: 0,
                }],
            };
            CellBuilder::build_from(v_set).unwrap()
        }

        fn random_consensus_info() -> ConsensusInfo {
            ConsensusInfo {
                vset_switch_round: random(),
                prev_vset_switch_round: random(),
                genesis_info: GenesisInfo {
                    start_round: random(),
                    genesis_millis: random(),
                },
                prev_shuffle_mc_validators: random(),
            }
        }

        fn random_session_start() -> KbNextSessionStart {
            KbNextSessionStart {
                prev_consensus_config: default_test_config().conf.consensus,
                prev_catchain_seqno: random(),
                is_consensus_info_overridden: random(),
                is_consensus_config_changed: random(),
                is_curr_switch_after_pause: random(),
                gen_chain_time_millis: random(),
                after_pause_round: random(),
            }
        }

        #[test]
        fn genesis_override_overcomes_config_change() {
            let mut cons_info = random_consensus_info();
            let before = cons_info;

            let start = KbNextSessionStart {
                is_consensus_info_overridden: true,
                ..random_session_start()
            };

            let next_session_start = start.round(&mut cons_info, random());

            assert_eq!(next_session_start, before.genesis_info.start_round + 1);
            assert_eq!(cons_info, before);
        }

        #[test]
        fn config_change_updates_genesis() {
            let mut cons_info = random_consensus_info();

            let start = KbNextSessionStart {
                is_consensus_info_overridden: false, // no guard here: may overwrite ANY genesis
                is_consensus_config_changed: true,
                gen_chain_time_millis: 50_000,
                ..random_session_start()
            };

            let next_session_start = start.round(&mut cons_info, 600);

            assert_eq!(next_session_start, 601);
            assert_eq!(cons_info.genesis_info, GenesisInfo {
                start_round: 600,
                genesis_millis: 50_001,
            });
        }

        /// Behavior-spec example:
        /// - First vset change schedules `after_pause = P + 210 + 1`.
        /// - Second vset change while "applied/too close" indents the switch by:
        ///   `max_total_rounds() + 1 = (850 + 210 + 140 + 20) + 1 = 1221`.
        /// - If later vset changes happen while the switch is far in the future
        ///   (`> after_pause`), the switch round stays unchanged and only the scheduled vset
        ///   is replaced.
        #[test]
        fn consecutive_v_set_changes() {
            // test doesn't depend on value change: just imagine it's updated
            let cons_conf = {
                let mut temp = default_test_config().conf.consensus;
                temp.commit_history_rounds = 20.try_into().unwrap();
                temp.deduplicate_rounds = 140;
                temp.max_consensus_lag_rounds = 210.try_into().unwrap();
                temp.sync_support_rounds = 850.try_into().unwrap();
                assert_eq!(
                    temp.max_total_rounds(),
                    20_u32 + 140 + 210 + 850,
                    "if consensus round math changes - consider a new genesis to safely migrate \
                     even the minority, otherwise they may produce wrong key blocks later"
                );
                temp
            };

            // test doesn't depend on value change: just imagine it's updated
            let stub_update = KbNextSessionUpdate {
                prev_shuffle_mc_validators: false,
                prev_vset_hash: HashBytes([0; _]),
                catchain_seqno_mode: CatchainSeqnoMode::Sequential,
                shuffle_mc_validators: false,
                current_vset: v_set_cell(),
            };

            let mut cons_info = ConsensusInfo::default();

            // First vset change: soon after genesis may apply just pause bound

            let mut processed_up_to = 1;
            let mut after_pause_round =
                KbNextSessionStart::after_pause_round(processed_up_to, &cons_conf);

            let start_1 = KbNextSessionStart {
                prev_catchain_seqno: 10,
                prev_consensus_config: cons_conf.clone(),
                is_consensus_info_overridden: false,
                is_consensus_config_changed: false,
                is_curr_switch_after_pause: cons_info.vset_switch_round > after_pause_round,
                gen_chain_time_millis: 0,
                after_pause_round,
            };
            assert!(!start_1.is_curr_switch_after_pause);

            let next_1 = start_1.round(&mut cons_info, processed_up_to);
            assert_eq!(next_1, after_pause_round);

            let validator_info = stub_update
                .apply(&mut cons_info, next_1, &start_1)
                .expect("must be Ok")
                .expect("must be Some");
            assert_eq!(cons_info.prev_vset_switch_round, 0);
            assert_eq!(cons_info.vset_switch_round, after_pause_round);
            assert_eq!(
                validator_info.catchain_seqno,
                start_1.prev_catchain_seqno + 1
            );

            // Second vset change while switch is still "applied/too close": push by full history.

            processed_up_to += 1;
            after_pause_round = KbNextSessionStart::after_pause_round(processed_up_to, &cons_conf);

            let start_2 = KbNextSessionStart {
                is_curr_switch_after_pause: cons_info.vset_switch_round > after_pause_round,
                after_pause_round,
                ..start_1
            };
            assert!(!start_2.is_curr_switch_after_pause);

            let next_2 = start_2.round(&mut cons_info, processed_up_to);
            assert!(next_2 > processed_up_to);
            assert_eq!(next_2, (next_1 + cons_conf.max_total_rounds() + 1));

            stub_update
                .apply(&mut cons_info, next_2, &start_2)
                .expect("must be Ok")
                .expect("must be Some");
            assert_eq!(cons_info.prev_vset_switch_round, next_1);
            assert_eq!(cons_info.vset_switch_round, next_2);

            // Third vset change while switch is far in the future: keep the same switch round.

            processed_up_to += 1;
            after_pause_round = KbNextSessionStart::after_pause_round(processed_up_to, &cons_conf);

            let start_3 = KbNextSessionStart {
                is_curr_switch_after_pause: cons_info.vset_switch_round > after_pause_round,
                after_pause_round,
                ..start_2
            };
            assert!(start_3.is_curr_switch_after_pause);

            let next_3 = start_3.round(&mut cons_info, processed_up_to);
            assert!(next_3 > processed_up_to);
            assert_eq!(next_3, next_2);

            stub_update
                .apply(&mut cons_info, next_3, &start_3)
                .expect("must be Ok")
                .expect("must be Some");
            assert_eq!(cons_info.prev_vset_switch_round, next_1);
            assert_eq!(cons_info.vset_switch_round, next_2);
        }

        #[test]
        fn noop_if_v_set_unchanged() {
            let start = KbNextSessionStart {
                is_curr_switch_after_pause: true,
                ..random_session_start()
            };

            let is_shuffle = random();
            let update = KbNextSessionUpdate {
                prev_shuffle_mc_validators: is_shuffle,
                prev_vset_hash: *v_set_cell().repr_hash(),
                catchain_seqno_mode: CatchainSeqnoMode::Original,
                shuffle_mc_validators: is_shuffle,
                current_vset: v_set_cell(),
            };

            let mut cons_info = random_consensus_info();
            let before = cons_info;

            let validator_info = update.apply(&mut cons_info, random(), &start).unwrap();

            assert!(validator_info.is_none(), "{update:?} {cons_info:?}");
            assert_eq!(cons_info, before, "{update:?} {cons_info:?}");
        }
    }
}
