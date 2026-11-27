use anyhow::Result;
use bytes::Buf;
use tycho_block_util::archive::ArchiveEntryType;
use tycho_block_util::block::ShardHeights;
use tycho_storage::kv::StoredValue;
use tycho_types::cell::HashBytes;
use tycho_types::models::*;
use tycho_util::sync::CancellationFlag;
use weedb::rocksdb;

use super::super::package_entry::{PackageEntryKey, PartialBlockId};
use super::BlobStorage;
use super::types::BlockGcStats;
use crate::storage::BlockFlags;

pub fn remove_blocks(
    blob_storage: &BlobStorage,
    max_blocks_per_batch: Option<usize>,
    mc_seqno: u32,
    shard_heights: ShardHeights,
    cancelled: Option<&CancellationFlag>,
) -> Result<BlockGcStats> {
    let db = &blob_storage.db;
    let blocks = blob_storage.blocks().clone();
    let mut stats = BlockGcStats::default();

    let raw = db.rocksdb().as_ref();
    let full_block_ids_cf = db.full_block_ids.cf();
    let block_connections_cf = db.block_connections.cf();
    let block_handles_cf = db.block_handles.cf();

    // Create batch
    let mut batch = rocksdb::WriteBatch::default();
    let mut batch_len = 0;

    // Iterate all entries and find expired items
    let mut blocks_iter =
        raw.raw_iterator_cf_opt(&full_block_ids_cf, db.full_block_ids.new_read_config());
    blocks_iter.seek_to_first();

    let block_handles_readopts = db.block_handles.new_read_config();
    let skip_blocks_gc = |root_hash: &[u8; 32]| -> Result<bool> {
        let Some(value) =
            raw.get_pinned_cf_opt(&block_handles_cf, root_hash, &block_handles_readopts)?
        else {
            return Ok(false);
        };

        let flags = BlockFlags::from_bits_retain((value.as_ref().get_u64_le() >> 32) as u32);
        Ok(flags.retain_during_gc())
    };

    let mut key_buffer = [0u8; PackageEntryKey::SIZE_HINT];
    let mut delete_range = |batch: &mut rocksdb::WriteBatch,
                            from: &BlockIdShort,
                            to: &BlockIdShort|
     -> Result<()> {
        debug_assert_eq!(from.shard, to.shard);
        debug_assert!(from.seqno <= to.seqno);

        let range_from = &mut key_buffer;
        range_from[..4].copy_from_slice(&from.shard.workchain().to_be_bytes());
        range_from[4..12].copy_from_slice(&from.shard.prefix().to_be_bytes());
        range_from[12..16].copy_from_slice(&from.seqno.to_be_bytes());

        let mut range_to = *range_from;
        range_to[12..16].copy_from_slice(&to.seqno.saturating_add(1).to_be_bytes());

        // At this point we have two keys:
        // [workchain, shard, from_seqno, 0...]
        // [workchain, shard, to_seqno + 1, 0...]
        //
        // It will delete all entries in range [from_seqno, to_seqno) for this shard.
        // Keep only metadata cleanup in RocksDB
        batch.delete_range_cf(&full_block_ids_cf, &*range_from, &range_to);
        batch.delete_range_cf(&block_connections_cf, &*range_from, &range_to);

        for ty in [
            ArchiveEntryType::Block,
            ArchiveEntryType::Proof,
            ArchiveEntryType::QueueDiff,
        ] {
            let from_key = PackageEntryKey {
                block_id: PartialBlockId {
                    shard: from.shard,
                    seqno: from.seqno,
                    root_hash: HashBytes::ZERO,
                },
                ty,
            };

            let to_key = PackageEntryKey {
                block_id: PartialBlockId {
                    shard: to.shard,
                    seqno: to.seqno + 1,
                    root_hash: HashBytes::ZERO,
                },
                ty,
            };

            match blocks.remove_range(from_key..to_key) {
                Ok(deleted_count) => {
                    if deleted_count > 0 {
                        tracing::debug!(%from, %to, ?ty, deleted_count, "deleted from Cassadilia");
                    }
                }
                Err(e) => {
                    tracing::warn!(%from, %to, ?ty, error = ?e, "failed to delete from Cassadilia");
                }
            }
        }

        #[cfg(test)]
        if let Some(marker) = std::env::var_os("TYCHO_GC_CRASH_AFTER_CAS") {
            std::fs::write(marker, [])?;
            loop {
                std::thread::park();
            }
        }

        tracing::debug!(%from, %to, "delete_range");
        Ok(())
    };

    let mut cancelled = cancelled.map(|c| c.debounce(100));
    let mut current_range = None::<(BlockIdShort, BlockIdShort)>;
    loop {
        let key = match blocks_iter.key() {
            Some(key) => key,
            None => break blocks_iter.status()?,
        };

        if let Some(cancelled) = &mut cancelled
            && cancelled.check()
        {
            anyhow::bail!("blocks GC cancelled");
        }

        // Key structure:
        // [workchain id, 4 bytes]  |
        // [shard id, 8 bytes]      | BlockIdShort
        // [seqno, 4 bytes]         |
        // [root hash, 32 bytes] <-
        // ..
        let block_id = BlockIdShort::from_slice(key);
        let root_hash: &[u8; 32] = key[16..48].try_into().unwrap();
        let is_masterchain = block_id.shard.is_masterchain();

        // Don't gc latest blocks, key blocks or persistent blocks or blocks with skip gc flag
        if block_id.seqno == 0
            || is_masterchain && block_id.seqno >= mc_seqno
            || !is_masterchain
                && shard_heights.contains_shard_seqno(&block_id.shard, block_id.seqno)
            || skip_blocks_gc(root_hash)?
        {
            // Remove the current range
            if let Some((from, to)) = current_range.take() {
                delete_range(&mut batch, &from, &to)?;
                batch_len += 1; // Ensure that we flush the batch
            }
            blocks_iter.next();
            continue;
        }

        match &mut current_range {
            // Delete the previous range and start a new one
            Some((from, to)) if from.shard != block_id.shard => {
                delete_range(&mut batch, from, to)?;
                *from = block_id;
                *to = block_id;
            }
            // Update the current range
            Some((_, to)) => *to = block_id,
            // Start a new range
            None => current_range = Some((block_id, block_id)),
        }

        // Count entry
        stats.total_blocks_removed += 1;
        if is_masterchain {
            stats.mc_blocks_removed += 1;
        }

        batch.delete_cf(&block_handles_cf, root_hash);

        batch_len += 1;
        if matches!(
            max_blocks_per_batch,
            Some(max_blocks_per_batch) if batch_len >= max_blocks_per_batch
        ) {
            // A crash after this write must not leave an ID without its handle.
            // Close the active range in the same RocksDB batch as handle deletes.
            if let Some((from, to)) = current_range.take() {
                delete_range(&mut batch, &from, &to)?;
            }
            tracing::info!(
                total_blocks_removed = stats.total_blocks_removed,
                "applying intermediate batch",
            );
            let batch = std::mem::take(&mut batch);
            raw.write(batch)?;
            #[cfg(test)]
            if let Some(marker) = std::env::var_os("TYCHO_GC_CRASH_AFTER_BATCH") {
                std::fs::write(marker, [])?;
                loop {
                    std::thread::park();
                }
            }
            batch_len = 0;
        }

        blocks_iter.next();
    }

    if let Some((from, to)) = current_range.take() {
        delete_range(&mut batch, &from, &to)?;
        batch_len += 1; // Ensure that we flush the batch
    }

    if batch_len > 0 {
        tracing::info!("applying final batch");
        raw.write(batch)?;
    }

    // Done
    Ok(stats)
}

#[cfg(test)]
mod tests {
    use std::os::unix::process::ExitStatusExt;
    use std::process::Command;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use anyhow::{Context, Result};
    use tycho_storage::{StorageConfig, StorageContext};

    use super::*;
    use crate::storage::block::blobs::test::create_test_block_id;
    use crate::storage::{BlockHandleStorage, CoreDb, NewBlockMeta};

    #[tokio::test]
    async fn block_gc_survives_sigkill_after_intermediate_batch() -> Result<()> {
        if let Some(marker_path) = std::env::var_os("TYCHO_GC_CRASH_AFTER_BATCH") {
            let marker_path = std::path::PathBuf::from(marker_path);
            let path = marker_path
                .parent()
                .context("GC marker has no parent directory")?;
            let ctx = StorageContext::new(StorageConfig::new_potato(path)).await?;
            let db: CoreDb = ctx.open_preconfigured("db")?;
            let handles = Arc::new(BlockHandleStorage::new(db.clone()));
            let storage = BlobStorage::new(db, handles.clone(), path, false).await?;
            for seqno in [1, 2] {
                let mut id = create_test_block_id(seqno);
                id.root_hash = HashBytes([seqno as u8; 32]);
                let (handle, _) = handles.create_or_load_handle(&id, NewBlockMeta {
                    is_key_block: false,
                    gen_utime: 1,
                    ref_by_mc_seqno: seqno,
                });
                handles.store_handle(&handle, true);
            }
            remove_blocks(&storage, Some(1), 10, ShardHeights::default(), None)?;
            anyhow::bail!("GC returned without reaching the crash point");
        }

        let temp_dir = tempfile::tempdir()?;
        let marker = temp_dir.path().join("batch_written");
        let mut child = Command::new(std::env::current_exe()?)
            .args(["--exact", "storage::block::blobs::util::tests::block_gc_survives_sigkill_after_intermediate_batch"])
            .env("TYCHO_GC_CRASH_AFTER_BATCH", &marker)
            .spawn()?;
        let deadline = Instant::now() + Duration::from_secs(30);
        while !marker.exists() {
            if let Some(status) = child.try_wait()? {
                anyhow::bail!("GC child exited before the batch write: {status}");
            }
            if Instant::now() >= deadline {
                child.kill()?;
                child.wait()?;
                anyhow::bail!("timed out waiting for GC batch");
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        child.kill()?;
        let status = child.wait()?;
        assert_eq!(status.signal(), Some(9));

        let ctx = StorageContext::new(StorageConfig::new_potato(temp_dir.path())).await?;
        let db: CoreDb = ctx.open_preconfigured("db")?;
        let handles = Arc::new(BlockHandleStorage::new(db.clone()));
        let storage = BlobStorage::new(db.clone(), handles, temp_dir.path(), false)
            .await
            .context("block storage failed to restart after SIGKILL during GC")?;
        let mut first = create_test_block_id(1);
        first.root_hash = HashBytes([1; 32]);
        assert!(
            db.full_block_ids
                .get(PartialBlockId::from(&first).to_vec())?
                .is_none()
        );
        assert!(db.block_handles.get(first.root_hash)?.is_none());
        let mut second = create_test_block_id(2);
        second.root_hash = HashBytes([2; 32]);
        assert!(
            db.full_block_ids
                .get(PartialBlockId::from(&second).to_vec())?
                .is_some()
        );
        assert!(db.block_handles.get(second.root_hash)?.is_some());
        remove_blocks(&storage, Some(1), 10, ShardHeights::default(), None)?;
        assert!(
            db.full_block_ids
                .get(PartialBlockId::from(&second).to_vec())?
                .is_none()
        );
        drop(storage);
        Ok(())
    }

    #[tokio::test]
    async fn block_gc_survives_sigkill_after_cas_deletion_across_shards() -> Result<()> {
        if let Some(marker_path) = std::env::var_os("TYCHO_GC_CRASH_AFTER_CAS") {
            let marker_path = std::path::PathBuf::from(marker_path);
            let path = marker_path.parent().context("GC marker has no parent")?;
            let ctx = StorageContext::new(StorageConfig::new_potato(path)).await?;
            let db: CoreDb = ctx.open_preconfigured("db")?;
            let handles = Arc::new(BlockHandleStorage::new(db.clone()));
            let storage = BlobStorage::new(db, handles.clone(), path, false).await?;
            for (shard, seqno, hash) in [
                (ShardIdent::MASTERCHAIN, 1, 1),
                (ShardIdent::BASECHAIN, 1, 2),
                (ShardIdent::BASECHAIN, 2, 3),
            ] {
                let mut id = create_test_block_id(seqno);
                id.shard = shard;
                id.root_hash = HashBytes([hash; 32]);
                let (handle, _) = handles.create_or_load_handle(&id, NewBlockMeta {
                    is_key_block: false,
                    gen_utime: 1,
                    ref_by_mc_seqno: seqno,
                });
                handle.meta().add_flags(BlockFlags::HAS_DATA);
                handles.store_handle(&handle, true);
                let mut entry = storage.blocks().put(PackageEntryKey::block(&id))?;
                entry.write(&tycho_util::compression::zstd_compress_simple(b"block"))?;
                entry.finish()?;
            }
            remove_blocks(&storage, Some(10), 10, ShardHeights::default(), None)?;
            anyhow::bail!("GC returned without reaching the CAS crash point");
        }

        let temp_dir = tempfile::tempdir()?;
        let marker = temp_dir.path().join("cas_deleted");
        let mut child = Command::new(std::env::current_exe()?)
            .args(["--exact", "storage::block::blobs::util::tests::block_gc_survives_sigkill_after_cas_deletion_across_shards"])
            .env("TYCHO_GC_CRASH_AFTER_CAS", &marker)
            .spawn()?;
        let deadline = Instant::now() + Duration::from_secs(30);
        while !marker.exists() {
            if let Some(status) = child.try_wait()? {
                anyhow::bail!("GC child exited before CAS deletion: {status}");
            }
            if Instant::now() >= deadline {
                child.kill()?;
                child.wait()?;
                anyhow::bail!("timed out waiting for GC CAS deletion");
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        child.kill()?;
        assert_eq!(child.wait()?.signal(), Some(9));

        let ctx = StorageContext::new(StorageConfig::new_potato(temp_dir.path())).await?;
        let db: CoreDb = ctx.open_preconfigured("db")?;
        let handles = Arc::new(BlockHandleStorage::new(db.clone()));
        let storage = BlobStorage::new(db.clone(), handles.clone(), temp_dir.path(), false).await?;
        assert_eq!(storage.open_stats().orphaned_flags_count, 2);
        let mut first = create_test_block_id(1);
        first.shard = ShardIdent::BASECHAIN;
        first.root_hash = HashBytes([2; 32]);
        assert!(
            db.full_block_ids
                .get(PartialBlockId::from(first).to_vec())?
                .is_some()
        );
        assert!(db.block_handles.get(first.root_hash)?.is_some());
        assert!(!handles.load_handle(&first).unwrap().has_data());
        remove_blocks(&storage, Some(10), 10, ShardHeights::default(), None)?;
        for (shard, seqno, hash) in [
            (ShardIdent::MASTERCHAIN, 1, 1),
            (ShardIdent::BASECHAIN, 1, 2),
            (ShardIdent::BASECHAIN, 2, 3),
        ] {
            let mut id = create_test_block_id(seqno);
            id.shard = shard;
            id.root_hash = HashBytes([hash; 32]);
            assert!(
                db.full_block_ids
                    .get(PartialBlockId::from(id).to_vec())?
                    .is_none()
            );
            assert!(db.block_handles.get(id.root_hash)?.is_none());
        }
        Ok(())
    }
}
