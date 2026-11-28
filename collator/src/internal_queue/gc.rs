use std::sync::{Arc, Mutex};

use ahash::HashMapExt;
use tokio::task::AbortHandle;
use tokio::time::Duration;
use tycho_block_util::queue::{QueueKey, QueuePartitionIdx};
use tycho_types::models::{BlockId, ShardIdent};
use tycho_util::FastHashMap;
use tycho_util::metrics::HistogramGuard;

use crate::internal_queue::state::storage::QueueState;
use crate::internal_queue::types::message::InternalMessageValue;
use crate::internal_queue::types::ranges::QueueShardRange;
use crate::tracing_targets;

pub struct GcManager {
    pub delete_until: Arc<Mutex<GcRange>>,
    pub abort_handle: AbortHandle,
    #[cfg(test)]
    gc_state: Arc<Mutex<GcRange>>,
}

impl GcManager {
    pub fn start<V: InternalMessageValue>(
        committed_state: Arc<dyn QueueState<V>>,
        execution_interval: Duration,
    ) -> Self {
        let delete_until = Arc::new(Mutex::new(GcRange::new()));
        let gc_state = Arc::new(Mutex::new(GcRange::new()));

        let abort_handle = tokio::spawn({
            let delete_until = delete_until.clone();
            let gc_state = gc_state.clone();
            async move {
                let mut interval = tokio::time::interval(execution_interval);
                loop {
                    interval.tick().await;

                    let delete_until = delete_until.lock().unwrap().clone();
                    tokio::task::spawn_blocking({
                        let gc_state = gc_state.clone();
                        let committed_state = committed_state.clone();
                        move || {
                            gc_task(gc_state, committed_state, delete_until);
                        }
                    })
                    .await
                    .unwrap();
                }
            }
        })
        .abort_handle();

        GcManager {
            delete_until,
            abort_handle,
            #[cfg(test)]
            gc_state,
        }
    }

    #[cfg(test)]
    pub(crate) fn completed_through(
        &self,
        partition: QueuePartitionIdx,
        shard: ShardIdent,
        end_key: QueueKey,
    ) -> bool {
        self.gc_state.try_lock().is_ok_and(|state| {
            state
                .get(&partition)
                .and_then(|shards| shards.get(&shard))
                .is_some_and(|last| last.end_key >= end_key)
        })
    }

    pub fn update_delete_until(
        &self,
        partitions: QueuePartitionIdx,
        shard: ShardIdent,
        gc_end_key: GcEndKey,
    ) {
        self.delete_until
            .lock()
            .unwrap()
            .entry(partitions)
            .or_default()
            .insert(shard, gc_end_key);
    }
}

impl Drop for GcManager {
    fn drop(&mut self) {
        self.abort_handle.abort();
    }
}

fn gc_task<V: InternalMessageValue>(
    gc_state: Arc<Mutex<GcRange>>,
    queue_state: Arc<dyn QueueState<V>>,
    delete_until: GcRange,
) {
    let _histogram = HistogramGuard::begin("tycho_internal_queue_gc_execute_task_time");

    let mut gc_state = gc_state.lock().unwrap();
    for (partition, delete_until) in &delete_until {
        for (shard, current_last_key) in delete_until.iter() {
            // The default key is also the conservative frontier used when an
            // authenticated top has no contribution for this shard.  It is a
            // sentinel, not a non-empty deletion range.  Passing
            // `default..default` to the storage layer creates equal message
            // bounds but reversed statistics bounds and poisons RocksDB with
            // a background error.
            let can_delete = current_last_key.end_key > QueueKey::default()
                && gc_state
                    .get(partition)
                    .unwrap_or(&FastHashMap::default())
                    .get(shard)
                    .is_none_or(|last_key| current_last_key.end_key > last_key.end_key);

            if can_delete {
                let range = vec![QueueShardRange {
                    shard_ident: *shard,
                    from: QueueKey::default(),
                    to: current_last_key.end_key,
                }];

                tracing::info!(target: tracing_targets::MQ,
                    %partition,
                    %shard,
                    last_queue_key = %current_last_key.end_key,
                    on_top_block_id = %current_last_key.on_top_block_id.as_short_id(),
                    "executing messages queue GC"
                );

                if let Err(e) = queue_state.delete(*partition, range.as_slice()) {
                    tracing::error!(target: tracing_targets::MQ, "failed to delete messages: {e:?}");
                }

                let labels = [("workchain", shard.workchain().to_string())];
                metrics::gauge!("tycho_internal_queue_processed_upto", &labels)
                    .set(current_last_key.end_key.lt as f64);

                gc_state
                    .entry(*partition)
                    .or_default()
                    .insert(*shard, *current_last_key);
            }
        }
    }

    // the total number of entries in the GC state
    let total_entries = gc_state.values().map(|map| map.len()).sum::<usize>();
    metrics::gauge!("tycho_internal_queue_gc_state_size").set(total_entries as f64);
}

#[derive(Debug, Clone, Copy)]
pub struct GcEndKey {
    /// Upto this key queue will be cleaned.
    pub end_key: QueueKey,
    /// Top block id from which `processed_to` the `end_key` was taken.
    pub on_top_block_id: BlockId,
}

type GcRange = FastHashMap<QueuePartitionIdx, FastHashMap<ShardIdent, GcEndKey>>;
