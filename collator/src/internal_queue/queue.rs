use std::collections::{BTreeMap, BTreeSet};
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, anyhow, bail};
use parking_lot::{ArcMutexGuard, ArcRwLockReadGuard, Mutex, RawMutex, RawRwLock, RwLock};
use serde::{Deserialize, Serialize};
use tycho_block_util::queue::{QueueKey, QueuePartitionIdx};
use tycho_core::global_config::ZerostateId;
use tycho_types::cell::HashBytes;
use tycho_types::models::{BlockId, BlockIdShort, ShardIdent};
use tycho_util::metrics::HistogramGuard;
use tycho_util::{FastDashMap, FastHashMap, FastHashSet, serde_helpers};

use super::gc::GcEndKey;
use crate::internal_queue::gc::GcManager;
use crate::internal_queue::state::state_iterator::StateIterator;
use crate::internal_queue::state::storage::{
    QueueState, QueueStateFactory, QueueStateImplFactory, QueueStateStdImpl,
};
use crate::internal_queue::types::diff::{DiffZone, QueueDiffWithMessages};
use crate::internal_queue::types::message::InternalMessageValue;
use crate::internal_queue::types::ranges::QueueShardRange;
use crate::internal_queue::types::stats::{
    AccountStatistics, DiffStatistics, SeparatedStatisticsByPartitions,
};
use crate::storage::models::DiffInfo;
use crate::storage::transaction::InternalQueueTransaction;
use crate::types::{ProcessedTo, TopBlockIdUpdated};
use crate::{internal_queue, tracing_targets};

/// Pending queue diff transaction with lock guards.
/// Locks are held until `write()` is called.
pub struct PendingQueueDiff {
    tx: InternalQueueTransaction,
    _global_guard: ArcRwLockReadGuard<RawRwLock, ()>,
    _shard_guard: ArcMutexGuard<RawMutex, ()>,
}

fn find_gc_ranges_for_all_tops(
    top_processed_to: &BTreeMap<ShardIdent, (BlockId, Option<ProcessedTo>)>,
) -> FastHashMap<ShardIdent, GcEndKey> {
    let mut expected_sources = top_processed_to.keys().copied().collect::<BTreeSet<_>>();
    for (_, processed_to) in top_processed_to.values() {
        if let Some(processed_to) = processed_to {
            expected_sources.extend(processed_to.keys().copied());
        }
    }

    let mut result = FastHashMap::default();
    for source in expected_sources {
        let mut min_processed_to = None;
        for (top_block_id, processed_to) in top_processed_to.values() {
            let end_key = processed_to
                .as_ref()
                .and_then(|processed_to| processed_to.get(&source))
                .copied()
                .unwrap_or_default();

            if min_processed_to
                .as_ref()
                .is_none_or(|min: &GcEndKey| end_key < min.end_key)
            {
                min_processed_to = Some(GcEndKey {
                    end_key,
                    on_top_block_id: *top_block_id,
                });
            }
        }

        if let Some(min_processed_to) = min_processed_to {
            result.insert(source, min_processed_to);
        }
    }

    result
}

impl PendingQueueDiff {
    pub fn write(self) -> anyhow::Result<()> {
        self.tx.write()
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct QueueConfig {
    /// Default: 5 seconds.
    #[serde(with = "serde_helpers::humantime")]
    pub gc_interval: Duration,
}

impl Default for QueueConfig {
    fn default() -> Self {
        Self {
            gc_interval: Duration::from_secs(5),
        }
    }
}

pub trait QueueFactory<V: InternalMessageValue> {
    type Queue: Queue<V>;

    fn create(&self) -> Result<Self::Queue>;
}

impl<F, R, V: InternalMessageValue> QueueFactory<V> for F
where
    F: Fn() -> Result<R>,
    R: Queue<V>,
{
    type Queue = R;

    fn create(&self) -> Result<Self::Queue> {
        self()
    }
}

pub struct QueueFactoryStdImpl {
    pub zerostate_id: ZerostateId,
    pub state: QueueStateImplFactory,
    pub config: QueueConfig,
}

// TRAIT

pub trait Queue<V>: Send
where
    V: InternalMessageValue + Send + Sync,
{
    /// Create iterator for specified shard and return it
    fn iterator(
        &self,
        partition: QueuePartitionIdx,
        ranges: &[QueueShardRange],
        for_shard_id: ShardIdent,
    ) -> Result<Box<dyn StateIterator<V>>>;

    /// Prepare diff for applying to state. Returns transaction that should be committed later.
    /// Returns None if diff is already applied (duplicate).
    fn prepare_diff(
        &self,
        diff: QueueDiffWithMessages<V>,
        block_id_short: BlockIdShort,
        hash: &HashBytes,
        statistics: DiffStatistics,
        check_sequence: Option<DiffZone>,
    ) -> Result<Option<PendingQueueDiff>>;

    /// Add messages to state from `diff.messages` and store diff info (writes immediately)
    fn apply_diff(
        &self,
        diff: QueueDiffWithMessages<V>,
        block_id_short: BlockIdShort,
        hash: &HashBytes,
        statistics: DiffStatistics,
        check_sequence: Option<DiffZone>,
    ) -> Result<()>;

    /// Commit diffs to the state and update GC
    fn commit_diff(
        &self,
        mc_top_blocks: &[TopBlockIdUpdated],
        partitions: &FastHashSet<QueuePartitionIdx>,
    ) -> Result<()>;

    /// Remove all data in uncommitted zone.
    ///
    /// `partitions` contains partitions that must be processed even when they
    /// do not currently contain messages.
    fn clear_uncommitted_state(
        &self,
        partitions: &FastHashSet<QueuePartitionIdx>,
        top_shards: &[ShardIdent],
    ) -> Result<()>;

    /// Get diffs tail len
    fn get_diffs_tail_len(&self, shard_ident: &ShardIdent, from: &QueueKey) -> u32;

    /// Load statistics for the given range by accounts
    fn load_diff_statistics(
        &self,
        partition: QueuePartitionIdx,
        range: &QueueShardRange,
        result: &mut AccountStatistics,
    ) -> Result<()>;

    /// Get diff info for the given block from committed and/or uncommitted zones
    fn get_diff_info(
        &self,
        shard_ident: &ShardIdent,
        seqno: u32,
        zone: DiffZone,
    ) -> Result<Option<DiffInfo>>;

    /// Check if diff exists in state
    fn is_diff_exists(&self, block_id_short: &BlockIdShort) -> Result<bool>;

    /// Get mc block id on which the queue was committed.
    /// Returns None if queue was not committed
    fn get_last_committed_mc_block_id(&self) -> Result<Option<BlockId>>;

    /// Load separated diff statistics for the specified partitions and range
    fn load_separated_diff_statistics(
        &self,
        partitions: &FastHashSet<QueuePartitionIdx>,
        range: &QueueShardRange,
    ) -> Result<SeparatedStatisticsByPartitions>;
}

impl<V: InternalMessageValue> QueueFactory<V> for QueueFactoryStdImpl {
    type Queue = QueueImpl<QueueStateStdImpl, V>;

    fn create(&self) -> Result<Self::Queue> {
        let state = <QueueStateImplFactory as QueueStateFactory<V>>::create(&self.state)?;
        let state = Arc::new(state);
        let gc = GcManager::start::<V>(state.clone(), self.config.gc_interval);
        Ok(QueueImpl {
            state,
            zerostate_id: self.zerostate_id,
            gc,
            global_lock: Arc::new(RwLock::new(())),
            shard_locks: FastDashMap::default(),
            _phantom_data: Default::default(),
        })
    }
}

pub struct QueueImpl<P, V>
where
    P: QueueState<V>,
    V: InternalMessageValue,
{
    state: Arc<P>,
    zerostate_id: ZerostateId,
    gc: GcManager,
    global_lock: Arc<RwLock<()>>,
    shard_locks: FastDashMap<ShardIdent, Arc<Mutex<()>>>,
    _phantom_data: PhantomData<V>,
}

impl<P, V> Queue<V> for QueueImpl<P, V>
where
    P: QueueState<V> + Send + Sync + 'static,
    V: InternalMessageValue + Send + Sync,
{
    fn iterator(
        &self,
        partition: QueuePartitionIdx,
        ranges: &[QueueShardRange],
        for_shard_id: ShardIdent,
    ) -> Result<Box<dyn StateIterator<V>>> {
        let snapshot = self.state.snapshot();

        let state_iterator = {
            let _histogram =
                HistogramGuard::begin("tycho_internal_queue_commited_state_iterator_create_time");
            self.state
                .iterator(&snapshot, for_shard_id, partition, ranges)?
        };

        Ok(state_iterator)
    }

    fn prepare_diff(
        &self,
        diff: QueueDiffWithMessages<V>,
        block_id_short: BlockIdShort,
        hash: &HashBytes,
        statistics: DiffStatistics,
        check_sequence: Option<DiffZone>,
    ) -> Result<Option<PendingQueueDiff>> {
        // Take global lock. Blocks commit and clear_uncommitted until write() is called.
        let global_guard = self.global_lock.read_arc();

        // Take specific shard lock for the duration of prepare
        let shard_lock = self
            .shard_locks
            .entry(block_id_short.shard)
            .or_default()
            .clone();
        let shard_guard = shard_lock.lock_arc();

        // Check for duplicate diffs based on the block_id_short.seqno and hash
        let shard_diff = internal_queue::queue::Queue::get_diff_info(
            self,
            &block_id_short.shard,
            block_id_short.seqno,
            DiffZone::Both,
        )?;

        // Check if the diff is already applied
        // return if hash is the same
        if let Some(shard_diff) = shard_diff {
            // Check if the diff is already applied with different hash
            if shard_diff.hash != *hash {
                bail!(
                    "Duplicate diff with different hash: block_id={}, existing diff_hash={}, new diff_hash={}",
                    block_id_short,
                    shard_diff.hash,
                    hash,
                )
            }
            return Ok(None);
        }

        if let Some(zone) = check_sequence {
            let last_applied_seqno = self.state.get_last_applied_seqno(&block_id_short.shard)?;

            if let Some(last_applied_seqno) = last_applied_seqno {
                let last_applied_diff_opt = internal_queue::queue::Queue::get_diff_info(
                    self,
                    &block_id_short.shard,
                    last_applied_seqno,
                    zone,
                )?;

                if let Some(last_applied_diff) = last_applied_diff_opt {
                    // Check if the diff is already applied
                    if block_id_short.seqno <= last_applied_diff.seqno {
                        return Ok(None);
                    }

                    // Check if the diff is sequential
                    if block_id_short.seqno != last_applied_diff.seqno + 1 {
                        bail!(
                            "Diff seqno is not sequential new seqno {}. last_applied_seqno {}",
                            block_id_short.seqno,
                            last_applied_diff.seqno
                        );
                    }
                }
            }
        }

        // Check that applied diff is above the commit pointer
        let commit_pointers = self.state.get_commit_pointers()?;
        if let Some(commit_pointer) = commit_pointers.get(&block_id_short.shard)
            && let Some(min_message) = diff.min_message()
            && min_message <= &commit_pointer.queue_key
        {
            bail!(
                "Diff min_message is less than commit_pointer: block_id={}, diff_min_message={}, commit_pointer={}",
                block_id_short.seqno,
                min_message,
                commit_pointer.queue_key
            );
        }

        let tx = self
            .state
            .prepare_diff(&block_id_short, &statistics, *hash, diff)?;

        Ok(Some(PendingQueueDiff {
            tx,
            _global_guard: global_guard,
            _shard_guard: shard_guard,
        }))
    }

    fn apply_diff(
        &self,
        diff: QueueDiffWithMessages<V>,
        block_id_short: BlockIdShort,
        hash: &HashBytes,
        statistics: DiffStatistics,
        check_sequence: Option<DiffZone>,
    ) -> Result<()> {
        if let Some(tx) =
            self.prepare_diff(diff, block_id_short, hash, statistics, check_sequence)?
        {
            let _histogram = HistogramGuard::begin("tycho_internal_queue_write_diff_time");
            tx.write()?;
        }
        Ok(())
    }

    fn commit_diff(
        &self,
        mc_top_blocks: &[TopBlockIdUpdated],
        partitions: &FastHashSet<QueuePartitionIdx>,
    ) -> Result<()> {
        // Take global lock
        let _global_write_guard = self.global_lock.write();

        let mc_block_id = mc_top_blocks
            .iter()
            .find_map(|item| {
                item.block
                    .block_id
                    .is_masterchain()
                    .then_some(&item.block.block_id)
            })
            .ok_or_else(|| anyhow!("Masterchain block not found in commit_diff"))?;

        // check current commit pointer. If it is greater than committing diff then skip
        let commit_pointers = self.state.get_commit_pointers()?;
        if let Some(commit_pointer) = commit_pointers.get(&mc_block_id.shard)
            && commit_pointer.seqno >= mc_block_id.seqno
        {
            tracing::debug!(
                target: tracing_targets::MQ,
                "Skip commit diff for mc block {}. Committed by next mc block with seqno {}",
                mc_block_id, commit_pointer.seqno,
            );
            // Skip commit because it was already committed
            return Ok(());
        }

        let mut commit_pointers = FastHashMap::default();
        let mut top_processed_to = BTreeMap::new();

        for item in mc_top_blocks {
            let block_id = &item.block.block_id;

            // Check if the diff is already applied
            let diff = self
                .state
                .get_diff_info(&block_id.shard, block_id.seqno, DiffZone::Both)?;

            let diff = match diff {
                // If top shard block changed and diff not found, then bail
                None if item.updated && item.block.ref_by_mc_seqno > self.zerostate_id.seqno => {
                    bail!(
                        "Diff not found for block_id: {} ref {} zerostate {}",
                        block_id,
                        item.block.ref_by_mc_seqno,
                        self.zerostate_id.seqno
                    )
                }
                diff => diff,
            };

            if top_processed_to
                .insert(
                    block_id.shard,
                    (
                        *block_id,
                        diff.as_ref().map(|diff| diff.processed_to.clone()),
                    ),
                )
                .is_some()
            {
                bail!("Duplicate shard in commit_diff: {}", block_id.shard);
            }

            if let Some(diff) = diff {
                commit_pointers.insert(block_id.shard, (diff.max_message, diff.seqno));
            }
        }

        let gc_ranges = find_gc_ranges_for_all_tops(&top_processed_to);

        tracing::debug!(target: tracing_targets::MQ,
            ?commit_pointers,
            "commit_diff",
        );

        // change the commit pointers position
        self.state.commit(commit_pointers, mc_block_id)?;

        // run GC for each found partition
        for (shard, gc_end_key) in gc_ranges {
            for partition in partitions {
                self.gc.update_delete_until(*partition, shard, gc_end_key);
            }
        }

        Ok(())
    }

    fn clear_uncommitted_state(
        &self,
        partitions: &FastHashSet<QueuePartitionIdx>,
        top_shards: &[ShardIdent],
    ) -> Result<()> {
        // Take global lock
        let _global_write_guard = self.global_lock.write();

        // Include every partition that is present in the queue. Discovering
        // them while holding the global lock keeps the inventory and cleanup
        // atomic with respect to diff application.
        let mut stored_partitions = self.state.snapshot().read_queue_partitions()?;
        stored_partitions.extend(partitions);

        self.state.clear_uncommitted(&stored_partitions, top_shards)
    }

    fn load_diff_statistics(
        &self,
        partition: QueuePartitionIdx,
        range: &QueueShardRange,
        result: &mut AccountStatistics,
    ) -> Result<()> {
        self.state.load_diff_statistics(partition, range, result)
    }

    fn load_separated_diff_statistics(
        &self,
        partitions: &FastHashSet<QueuePartitionIdx>,
        range: &QueueShardRange,
    ) -> Result<SeparatedStatisticsByPartitions> {
        let result = self
            .state
            .load_separated_diff_statistics(partitions, range)?;

        Ok(result)
    }

    fn get_diff_info(
        &self,
        shard_ident: &ShardIdent,
        seqno: u32,
        zone: DiffZone,
    ) -> Result<Option<DiffInfo>> {
        self.state.get_diff_info(shard_ident, seqno, zone)
    }

    fn get_diffs_tail_len(&self, shard_ident: &ShardIdent, from: &QueueKey) -> u32 {
        self.state.get_diffs_tail_len(shard_ident, from)
    }

    fn is_diff_exists(&self, block_id_short: &BlockIdShort) -> Result<bool> {
        Ok(internal_queue::queue::Queue::get_diff_info(
            self,
            &block_id_short.shard,
            block_id_short.seqno,
            DiffZone::Both,
        )?
        .is_some())
    }

    fn get_last_committed_mc_block_id(&self) -> Result<Option<BlockId>> {
        self.state.get_last_committed_mc_block_id()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::{Instant, sleep};
    use tycho_storage::StorageContext;
    use tycho_types::cell::CellBuilder;
    use tycho_types::models::{IntAddr, IntMsgInfo, StdAddr};

    use crate::internal_queue::types::message::EnqueuedMessage;
    use crate::internal_queue::types::stats::DiffStatistics;
    use crate::storage::models::ShardsInternalMessagesKey;

    fn make_block_id(shard: ShardIdent, seqno: u32) -> BlockId {
        BlockId {
            shard,
            seqno,
            root_hash: Default::default(),
            file_hash: Default::default(),
        }
    }

    #[test]
    fn gc_frontier_requires_every_top_contribution() {
        let master = ShardIdent::MASTERCHAIN;
        let shard = ShardIdent::new_full(0);
        let master_block = make_block_id(master, 10);
        let shard_block = make_block_id(shard, 20);

        let mut contributions = BTreeMap::from([
            (
                master,
                (
                    master_block,
                    Some(ProcessedTo::from([
                        (master, QueueKey::max_for_lt(50)),
                        (shard, QueueKey::max_for_lt(40)),
                    ])),
                ),
            ),
            (
                shard,
                (
                    shard_block,
                    Some(ProcessedTo::from([
                        (master, QueueKey::max_for_lt(30)),
                        (shard, QueueKey::max_for_lt(60)),
                    ])),
                ),
            ),
        ]);

        let complete = find_gc_ranges_for_all_tops(&contributions);
        assert_eq!(complete[&master].end_key, QueueKey::max_for_lt(30));
        assert_eq!(complete[&master].on_top_block_id, shard_block);
        assert_eq!(complete[&shard].end_key, QueueKey::max_for_lt(40));
        assert_eq!(complete[&shard].on_top_block_id, master_block);

        contributions
            .get_mut(&shard)
            .unwrap()
            .1
            .as_mut()
            .unwrap()
            .remove(&master);
        let missing_source = find_gc_ranges_for_all_tops(&contributions);
        assert_eq!(missing_source[&master].end_key, QueueKey::default());
        assert_eq!(missing_source[&master].on_top_block_id, shard_block);

        contributions.get_mut(&shard).unwrap().1 = None;
        let missing_diff = find_gc_ranges_for_all_tops(&contributions);
        assert_eq!(missing_diff[&master].end_key, QueueKey::default());
        assert_eq!(missing_diff[&shard].end_key, QueueKey::default());
        assert_eq!(missing_diff[&master].on_top_block_id, shard_block);
        assert_eq!(missing_diff[&shard].on_top_block_id, shard_block);
    }

    fn make_message(lt: u64, id: u8) -> (QueueKey, Arc<EnqueuedMessage>) {
        let info = IntMsgInfo {
            src: IntAddr::Std(StdAddr::new(-1, HashBytes([id; 32]))),
            dst: IntAddr::Std(StdAddr::new(0, HashBytes([id.wrapping_add(1); 32]))),
            created_lt: lt,
            ..Default::default()
        };
        let cell = CellBuilder::build_from(&info).unwrap();
        let message = EnqueuedMessage { info, cell };
        (message.key(), Arc::new(message))
    }

    fn stored_message_keys(
        queue: &QueueImpl<QueueStateStdImpl, EnqueuedMessage>,
        partition: QueuePartitionIdx,
        source: ShardIdent,
    ) -> Vec<QueueKey> {
        let snapshot =
            <QueueStateStdImpl as QueueState<EnqueuedMessage>>::snapshot(queue.state.as_ref());
        let from = ShardsInternalMessagesKey::new(partition, source, QueueKey::default());
        let mut iter = snapshot.iter_messages(
            from.clone(),
            ShardsInternalMessagesKey::new(partition, source, QueueKey::MAX),
        );
        iter.seek(&from);

        let mut keys = Vec::new();
        while let Some(message) = iter.next().unwrap() {
            keys.push(message.key.internal_message_key);
        }
        keys
    }

    async fn wait_for_gc_and_message_keys(
        queue: &QueueImpl<QueueStateStdImpl, EnqueuedMessage>,
        partition: QueuePartitionIdx,
        source: ShardIdent,
        gc_end_key: QueueKey,
        expected: &[QueueKey],
    ) {
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            let actual = stored_message_keys(queue, partition, source);
            // RocksDB makes the deletion visible before the GC worker finishes
            // synchronous compaction. Keep the temporary database alive until
            // the worker has released its state lock.
            if actual == expected && queue.gc.completed_through(partition, source, gc_end_key) {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for completed GC: expected={expected:?}, actual={actual:?}"
            );
            sleep(Duration::from_millis(20)).await;
        }
    }

    fn empty_diff(
        source: ShardIdent,
        processed_to: ProcessedTo,
    ) -> (QueueDiffWithMessages<EnqueuedMessage>, DiffStatistics) {
        let mut diff = QueueDiffWithMessages::new();
        diff.processed_to = processed_to;
        let statistics = DiffStatistics::new(
            source,
            QueueKey::default(),
            QueueKey::default(),
            FastHashMap::default(),
        );
        (diff, statistics)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn task9_default_gc_frontier_is_noop_and_complete_frontier_advances() {
        let (ctx, _tmp_dir) = StorageContext::new_temp().await.unwrap();
        let factory = QueueFactoryStdImpl {
            zerostate_id: ZerostateId::default(),
            state: QueueStateImplFactory::new(ctx).unwrap(),
            config: QueueConfig {
                gc_interval: Duration::from_millis(25),
            },
        };
        let queue: QueueImpl<QueueStateStdImpl, EnqueuedMessage> = factory.create().unwrap();

        let partition = QueuePartitionIdx::MIN;
        let master = ShardIdent::MASTERCHAIN;
        let shard = ShardIdent::new_full(0);
        let (low_key, low_message) = make_message(10, 1);
        let (high_key, high_message) = make_message(30, 2);
        let (later_key, later_message) = make_message(40, 3);

        let mut master_diff_1 = QueueDiffWithMessages::new();
        master_diff_1.messages = BTreeMap::from([(low_key, low_message), (high_key, high_message)]);
        master_diff_1
            .processed_to
            .insert(master, QueueKey::max_for_lt(20));
        let master_stats_1 = DiffStatistics::from_diff(&master_diff_1, master, low_key, high_key);
        queue
            .apply_diff(
                master_diff_1,
                BlockIdShort {
                    shard: master,
                    seqno: 1,
                },
                &HashBytes([1; 32]),
                master_stats_1,
                None,
            )
            .unwrap();

        let partitions = FastHashSet::from_iter([partition]);
        queue
            .commit_diff(
                &[
                    TopBlockIdUpdated {
                        block: crate::types::TopBlockId {
                            ref_by_mc_seqno: 1,
                            block_id: make_block_id(master, 1),
                        },
                        updated: true,
                    },
                    TopBlockIdUpdated {
                        block: crate::types::TopBlockId {
                            ref_by_mc_seqno: 1,
                            block_id: make_block_id(shard, 0),
                        },
                        updated: false,
                    },
                ],
                &partitions,
            )
            .unwrap();

        assert_eq!(
            queue.gc.delete_until.lock().unwrap()[&partition][&master].end_key,
            QueueKey::default(),
        );
        sleep(Duration::from_millis(150)).await;
        assert_eq!(
            stored_message_keys(&queue, partition, master),
            vec![low_key, high_key],
        );

        // This write reproduces the next-masterchain-block boundary from the
        // Candidate027 fresh-network failure. A default GC frontier must not
        // put RocksDB into a background error state before it.
        let mut master_diff_2 = QueueDiffWithMessages::new();
        master_diff_2.messages = BTreeMap::from([(later_key, later_message)]);
        master_diff_2
            .processed_to
            .insert(master, QueueKey::max_for_lt(40));
        let master_stats_2 =
            DiffStatistics::from_diff(&master_diff_2, master, later_key, later_key);
        queue
            .apply_diff(
                master_diff_2,
                BlockIdShort {
                    shard: master,
                    seqno: 2,
                },
                &HashBytes([2; 32]),
                master_stats_2,
                None,
            )
            .unwrap();

        let (shard_diff_1, shard_stats_1) = empty_diff(
            shard,
            ProcessedTo::from([(master, QueueKey::max_for_lt(15))]),
        );
        queue
            .apply_diff(
                shard_diff_1,
                BlockIdShort { shard, seqno: 1 },
                &HashBytes([3; 32]),
                shard_stats_1,
                None,
            )
            .unwrap();

        queue
            .commit_diff(
                &[
                    TopBlockIdUpdated {
                        block: crate::types::TopBlockId {
                            ref_by_mc_seqno: 2,
                            block_id: make_block_id(master, 2),
                        },
                        updated: true,
                    },
                    TopBlockIdUpdated {
                        block: crate::types::TopBlockId {
                            ref_by_mc_seqno: 2,
                            block_id: make_block_id(shard, 1),
                        },
                        updated: true,
                    },
                ],
                &partitions,
            )
            .unwrap();

        assert_eq!(
            queue.gc.delete_until.lock().unwrap()[&partition][&master].end_key,
            QueueKey::max_for_lt(15),
        );
        wait_for_gc_and_message_keys(&queue, partition, master, QueueKey::max_for_lt(15), &[
            high_key, later_key,
        ])
        .await;

        let pointers = <QueueStateStdImpl as QueueState<EnqueuedMessage>>::get_commit_pointers(
            queue.state.as_ref(),
        )
        .unwrap();
        assert_eq!(pointers[&master].seqno, 2);
        assert_eq!(pointers[&shard].seqno, 1);
    }
}
