use std::collections::BTreeSet;
use std::io::{Seek, SeekFrom, Write};

use anyhow::Result;
use bytes::Bytes;
use bytesize::ByteSize;
use tycho_block_util::queue::{
    QueueDiffStuff, QueueKey, QueueStateHeader, RouterAddr, RouterPartitions,
};
use tycho_block_util::state::ShardStateStuff;
use tycho_storage::fs::Dir;
use tycho_storage::{StorageConfig, StorageContext};
use tycho_types::boc::Boc;
use tycho_types::cell::{Cell, CellBuilder, CellSlice, HashBytes, Lazy};
use tycho_types::models::{
    BlockId, CurrencyCollection, IntAddr, IntMsgInfo, IntermediateAddr, Message, MsgEnvelope,
    MsgInfo, OutMsg, OutMsgDescr, OutMsgNew, OutMsgQueueUpdates, ShardIdent, StdAddr,
};
use tycho_types::num::Tokens;
use tycho_util::compression::zstd_decompress_simple;
use tycho_util::{FastHashMap, FastHashSet};
use weedb::rocksdb::IteratorMode;

use crate::ZEROSTATE_BOC;
use crate::storage::persistent_state::{
    CacheKey, PersistentStateKind, PersistentStateMeta, QueueStateReader, QueueStateWriter,
    ShardStateWriter, check_can_reuse_shard_state_part_files, parse_shard_state_part_file_name,
};
use crate::storage::shard_state::StoreStateRawError;
use crate::storage::{CoreStorage, CoreStorageConfig, NewBlockMeta, PersistentStatePrefix};

#[test]
fn persistent_state_meta_roundtrip() -> Result<()> {
    let temp_dir = tempfile::tempdir()?;
    let dir = Dir::new(temp_dir.path())?;
    let block_id = BlockId {
        shard: ShardIdent::BASECHAIN,
        seqno: 36,
        root_hash: HashBytes::from([1; 32]),
        file_hash: HashBytes::from([2; 32]),
    };
    let meta = PersistentStateMeta::new(2, vec![0xa000000000000000, 0x2000000000000000]);

    meta.write(&dir, &block_id)?;
    let loaded = PersistentStateMeta::read(&dir, &block_id)?.unwrap();

    assert_eq!(loaded, meta);
    Ok(())
}

#[test]
fn persistent_state_meta_bytes_roundtrip() -> Result<()> {
    let meta = PersistentStateMeta::new(2, vec![0xa000000000000000, 0x2000000000000000]);
    assert_eq!(
        PersistentStateMeta::from_bytes(&meta.to_bytes()?)?,
        Some(meta)
    );
    assert!(
        PersistentStateMeta::from_bytes(br#"{"version":1,"split_depth":2,"parts":["invalid"]}"#)
            .is_err()
    );
    assert!(
        PersistentStateMeta::from_bytes(
            br#"{"version":1,"split_depth":2,"parts":["2000000000000000","2000000000000000"]}"#
        )
        .is_err()
    );
    Ok(())
}

#[test]
fn shard_state_part_file_name_parser_recognizes_only_parts() -> Result<()> {
    let block_id = BlockId {
        shard: ShardIdent::BASECHAIN,
        seqno: 36,
        root_hash: HashBytes::from([1; 32]),
        file_hash: HashBytes::from([2; 32]),
    };
    let part_file = ShardStateWriter::file_name_ext(block_id, Some(0xa000000000000000));
    let main_file = ShardStateWriter::file_name(block_id);
    let block_id_string = block_id.to_string();
    assert_eq!(
        parse_shard_state_part_file_name(&part_file),
        Some((block_id_string.as_str(), 0xa000000000000000))
    );
    assert!(parse_shard_state_part_file_name(&main_file).is_none());
    Ok(())
}

#[test]
fn test_check_can_reuse_shard_state_part_files() -> Result<()> {
    let temp_dir = tempfile::tempdir()?;
    let dir = Dir::new(temp_dir.path())?;
    let block_id = BlockId {
        shard: ShardIdent::BASECHAIN,
        seqno: 36,
        root_hash: HashBytes::from([1; 32]),
        file_hash: HashBytes::from([2; 32]),
    };
    let part_prefix = 0xa000000000000000;
    let expected_meta = PersistentStateMeta::new(2, vec![part_prefix]);

    expected_meta.write(&dir, &block_id)?;
    std::fs::write(
        dir.file(ShardStateWriter::file_name_ext(block_id, Some(part_prefix)))
            .path(),
        [1],
    )?;
    assert!(check_can_reuse_shard_state_part_files(
        &dir,
        &block_id,
        &expected_meta
    )?);

    PersistentStateMeta::new(3, vec![part_prefix]).write(&dir, &block_id)?;
    assert!(!check_can_reuse_shard_state_part_files(
        &dir,
        &block_id,
        &expected_meta
    )?);

    expected_meta.write(&dir, &block_id)?;
    std::fs::remove_file(
        dir.file(ShardStateWriter::file_name_ext(block_id, Some(part_prefix)))
            .path(),
    )?;
    assert!(!check_can_reuse_shard_state_part_files(
        &dir,
        &block_id,
        &expected_meta
    )?);

    std::fs::write(
        dir.file(ShardStateWriter::file_name_ext(block_id, Some(part_prefix)))
            .path(),
        [1],
    )?;
    std::fs::write(
        dir.file(ShardStateWriter::meta_file_name(&block_id)).path(),
        "{",
    )?;
    assert!(!check_can_reuse_shard_state_part_files(
        &dir,
        &block_id,
        &expected_meta
    )?);
    Ok(())
}

#[tokio::test]
async fn cache_rejects_split_sidecars_without_metadata() -> Result<()> {
    let (ctx, _tmp_dir) = StorageContext::new_temp().await?;
    let storage = CoreStorage::open(ctx, CoreStorageConfig::new_potato()).await?;
    let persistent_states = storage.persistent_state_storage();
    let block_id = BlockId {
        shard: ShardIdent::BASECHAIN,
        seqno: 36,
        root_hash: HashBytes::from([1; 32]),
        file_hash: HashBytes::from([2; 32]),
    };
    let states_dir = persistent_states
        .inner
        .prepare_persistent_states_dir(block_id.seqno)?;
    std::fs::write(
        states_dir
            .file(ShardStateWriter::file_name(block_id))
            .path(),
        [1],
    )?;
    std::fs::write(
        states_dir
            .file(ShardStateWriter::file_name_ext(
                block_id,
                Some(0xa000000000000000),
            ))
            .path(),
        [2],
    )?;
    let err = match persistent_states.inner.cache_state(
        block_id.seqno,
        &block_id,
        PersistentStateKind::Shard,
    ) {
        Ok(_) => panic!("split sidecars without metadata must not be cached"),
        Err(e) => e,
    };
    assert!(err.to_string().contains("missing metadata"));
    assert!(!persistent_states.state_exists(&block_id, PersistentStateKind::Shard));
    Ok(())
}

#[tokio::test]
async fn raw_import_session_for_state_bytes_activates_only_before_apply() -> Result<()> {
    let zerostate_root = Boc::decode(ZEROSTATE_BOC)?;
    let block_id = BlockId {
        shard: ShardIdent::MASTERCHAIN,
        seqno: 0,
        root_hash: *zerostate_root.repr_hash(),
        file_hash: Boc::file_hash_blake(ZEROSTATE_BOC),
    };

    // invalid byte import
    let (ctx, failed_tmp_dir) = StorageContext::new_temp().await?;
    let storage = CoreStorage::open(ctx, CoreStorageConfig::new_potato()).await?;
    let shard_states = storage.shard_state_storage();
    let raw_import = shard_states.create_raw_import_session();
    let err = shard_states
        .store_state_bytes(
            &block_id,
            Bytes::from_static(b"invalid boc"),
            Some(&block_id.root_hash),
            &raw_import,
        )
        .await
        .unwrap_err();
    assert!(matches!(
        err.downcast_ref::<StoreStateRawError>(),
        Some(StoreStateRawError::BeforeApply(_))
    ));
    drop(raw_import);
    drop(storage);

    // restart after pre-apply failure
    let ctx = StorageContext::new(StorageConfig::new_potato(failed_tmp_dir.path())).await?;
    let _reloaded_failed_storage = CoreStorage::open(ctx, CoreStorageConfig::new_potato()).await?;

    // successful byte import
    let (ctx, success_tmp_dir) = StorageContext::new_temp().await?;
    let storage = CoreStorage::open(ctx, CoreStorageConfig::new_potato()).await?;
    let shard_states = storage.shard_state_storage();
    let raw_import = shard_states.create_raw_import_session();
    let root_hash = shard_states
        .store_state_bytes(
            &block_id,
            Bytes::from_static(ZEROSTATE_BOC),
            Some(&block_id.root_hash),
            &raw_import,
        )
        .await?;
    assert_eq!(root_hash, block_id.root_hash);
    raw_import.finish()?;
    drop(storage);

    // restart after successful finish
    let ctx = StorageContext::new(StorageConfig::new_potato(success_tmp_dir.path())).await?;
    let _reloaded_success_storage = CoreStorage::open(ctx, CoreStorageConfig::new_potato()).await?;
    Ok(())
}

#[tokio::test]
async fn persistent_state_writer_rejects_missing_absent_cell() -> Result<()> {
    // Store a real shard state first so the DB-backed writer can load the root by hash.
    let (ctx, _tmp_dir) = StorageContext::new_temp().await?;
    let storage = CoreStorage::open(ctx, CoreStorageConfig::new_potato()).await?;
    let shard_states = storage.shard_state_storage();
    let persistent_states = storage.persistent_state_storage();
    let zerostate_root = Boc::decode(ZEROSTATE_BOC)?;
    let zerostate_id = BlockId {
        shard: ShardIdent::MASTERCHAIN,
        seqno: 0,
        root_hash: *zerostate_root.repr_hash(),
        file_hash: Boc::file_hash_blake(ZEROSTATE_BOC),
    };
    let zerostate = ShardStateStuff::from_root(
        &zerostate_id,
        zerostate_root.clone(),
        shard_states.min_ref_mc_state().insert_untracked(),
    )?;
    let (handle, _) = storage.block_handle_storage().create_or_load_handle(
        &zerostate_id,
        NewBlockMeta::zero_state(zerostate.as_ref().gen_utime, true),
    );
    shard_states
        .store_state_ignore_cache(&handle, &zerostate, Default::default())
        .await?;
    storage.block_handle_storage().set_skip_states_gc(&handle);
    persistent_states.store_shard_state(0, &handle).await?;

    // Ask the writer to replace a hash that is not reachable from the root.
    let temp_dir = tempfile::tempdir()?;
    let dir = Dir::new(temp_dir.path())?;
    let mut absent_cells = FastHashMap::default();
    absent_cells.insert(HashBytes::from([3; 32]), zerostate_root);

    ShardStateWriter::new(&persistent_states.inner.cells_db, &dir, &zerostate_id)
        .write_with_absent(&zerostate_id.root_hash, absent_cells, None)
        .unwrap_err();

    Ok(())
}

#[tokio::test]
async fn persistent_shard_state() -> Result<()> {
    tycho_util::test::init_logger("persistent_shard_state", "debug");

    let (ctx, tmp_dir) = StorageContext::new_temp().await?;
    let storage = CoreStorage::open(ctx, CoreStorageConfig::new_potato()).await?;

    assert!(storage.node_state().load_init_mc_block_id().is_none());

    let shard_states = storage.shard_state_storage();
    let persistent_states = storage.persistent_state_storage();

    // Read zerostate
    let zerostate_root = Boc::decode(ZEROSTATE_BOC)?;
    let zerostate_id = BlockId {
        shard: ShardIdent::MASTERCHAIN,
        seqno: 0,
        root_hash: *zerostate_root.repr_hash(),
        file_hash: Boc::file_hash_blake(ZEROSTATE_BOC),
    };

    let zerostate = ShardStateStuff::from_root(
        &zerostate_id,
        zerostate_root,
        shard_states.min_ref_mc_state().insert_untracked(),
    )?;

    // Write zerostate to db
    let (handle, _) = storage.block_handle_storage().create_or_load_handle(
        &zerostate_id,
        NewBlockMeta::zero_state(zerostate.as_ref().gen_utime, true),
    );

    shard_states
        .store_state_ignore_cache(&handle, &zerostate, Default::default())
        .await?;

    // Check seqno
    let min_ref_mc_state = shard_states.min_ref_mc_state();
    // NOTE: Zerostates do not affect the minimal seqno reference.
    assert_eq!(min_ref_mc_state.seqno(), None);

    // Load zerostate from db
    {
        let loaded_state = shard_states.load_state(0, zerostate.block_id()).await?;
        assert_eq!(zerostate.state(), loaded_state.state());
        assert_eq!(zerostate.block_id(), loaded_state.block_id());
        assert_eq!(zerostate.root_cell(), loaded_state.root_cell());
        // NOTE: `loaded_state` must be dropped here since cells are preventing storage from drop
    }

    // Write persistent state to file
    assert!(persistent_states.load_oldest_known_handle().is_none());

    storage.block_handle_storage().set_skip_states_gc(&handle);
    persistent_states.store_shard_state(0, &handle).await?;

    // Read metadata
    let meta = PersistentStateMeta::read(&persistent_states.inner.mc_states_dir(0), &zerostate_id)?
        .unwrap();
    assert_eq!(meta, PersistentStateMeta::default());

    // Check if state exists
    let exist = persistent_states.state_exists(zerostate.block_id(), PersistentStateKind::Shard);
    assert!(exist);

    let read_verify_state = || async {
        let persistent_state_data = persistent_states
            .read_state_chunk(
                zerostate.block_id(),
                0,
                PersistentStateKind::Shard,
                PersistentStatePrefix::Unsplit,
            )
            .await
            .unwrap();

        let boc = zstd_decompress_simple(&persistent_state_data)?;

        // Check state
        let cell = Boc::decode(&boc)?;
        assert_eq!(&cell, zerostate.root_cell());
        Ok::<_, anyhow::Error>(())
    };

    let verify_descriptor_cache = |expected_mc_seqno: u32| {
        let cached = persistent_states
            .inner
            .descriptor_cache
            .get(&CacheKey {
                block_id: zerostate_id,
                kind: PersistentStateKind::Shard,
            })
            .unwrap();
        assert_eq!(cached.mc_seqno, expected_mc_seqno);
    };

    verify_descriptor_cache(0);

    let expected_set = FastHashSet::from_iter([zerostate_id]);

    {
        let index = persistent_states.inner.mc_seqno_to_block_ids.lock();
        assert_eq!(index.get(&0), Some(&expected_set));
    }

    // Read persistent state a couple of times to check if it is stateless
    for _ in 0..2 {
        read_verify_state().await?;
    }

    // Reuse persistent state for a different block
    let new_mc_seqno = 123123;
    storage.block_handle_storage().set_skip_states_gc(&handle);
    persistent_states
        .store_shard_state(new_mc_seqno, &handle)
        .await?;

    // Read metadata
    let meta = PersistentStateMeta::read(
        &persistent_states.inner.mc_states_dir(new_mc_seqno),
        &zerostate_id,
    )?
    .unwrap();
    assert_eq!(meta, PersistentStateMeta::default());

    // Check if state exists
    let exist = persistent_states.state_exists(zerostate.block_id(), PersistentStateKind::Shard);
    assert!(exist);
    for _ in 0..2 {
        read_verify_state().await?;
    }

    // Check if state file was reused
    let file_name = PersistentStateKind::Shard.make_file_name(&zerostate_id);
    let prev_file = persistent_states.inner.mc_states_dir(0).file(&file_name);
    let new_file = persistent_states
        .inner
        .mc_states_dir(new_mc_seqno)
        .file(file_name);

    let prev_file = std::fs::read(prev_file.path())?;
    let new_file = std::fs::read(new_file.path())?;
    assert_eq!(prev_file, new_file);

    verify_descriptor_cache(new_mc_seqno);

    {
        let index = persistent_states.inner.mc_seqno_to_block_ids.lock();
        assert!(!index.contains_key(&0));
        assert_eq!(index.get(&new_mc_seqno), Some(&expected_set));
    }

    // Close the previous storage instance
    drop(storage);

    // And reload it
    let ctx = StorageContext::new(StorageConfig::new_potato(tmp_dir.path())).await?;
    let new_storage = CoreStorage::open(ctx, CoreStorageConfig::new_potato()).await?;

    let new_persistent_states = new_storage.persistent_state_storage();

    {
        let index = new_persistent_states.inner.mc_seqno_to_block_ids.lock();
        assert!(!index.contains_key(&0));
        assert_eq!(index.get(&new_mc_seqno), Some(&expected_set));
    }

    let new_cached = new_persistent_states
        .inner
        .descriptor_cache
        .get(&CacheKey {
            block_id: zerostate_id,
            kind: PersistentStateKind::Shard,
        })
        .unwrap()
        .clone();
    assert_eq!(new_cached.mc_seqno, new_mc_seqno);
    assert_eq!(new_cached.file.as_slice(), new_file);

    Ok(())
}

#[tokio::test]
async fn split_persistent_shard_state_import_from_dump() -> Result<()> {
    tycho_util::test::init_logger("split_persistent_shard_state_import_from_dump", "debug");

    const DUMP_PATH: &str = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../test/data/dump/persistents/",
        "0:8000000000000000:36:",
        "78d7e559cf68d9d1821520d1b53b16ba5cf9cef139106efd388af2bfe2016817:",
        "a875088e0557ab41241aaf07db46e9422e070d7d3842fe4f7269ae6a0bd69ae5.boc",
    );

    fn tempfile_from_bytes(bytes: &[u8]) -> Result<std::fs::File> {
        let mut file = tempfile::tempfile()?;
        file.write_all(bytes)?;
        file.seek(SeekFrom::Start(0))?;
        Ok(file)
    }

    let collect_cell_counters = |storage: &CoreStorage| -> Result<FastHashMap<HashBytes, u64>> {
        let cell_storage = storage.shard_state_storage().cell_storage();
        let mut counters = FastHashMap::default();
        for item in cell_storage.db().cells.iterator(IteratorMode::Start) {
            let (key, _) = item?;
            let hash = HashBytes::from_slice(key.as_ref());
            let Some(counter) = cell_storage.get_counter_value(&hash)? else {
                anyhow::bail!("missing counter for persisted cell {hash}");
            };
            counters.insert(hash, counter);
        }
        Ok(counters)
    };

    let dump_path = std::path::Path::new(DUMP_PATH);
    let block_id: BlockId = dump_path
        .file_stem()
        .and_then(|stem| stem.to_str())
        .unwrap()
        .parse()?;
    let full_boc = zstd_decompress_simple(&std::fs::read(dump_path)?)?;
    let expected_state_root_hash = *Boc::decode(&full_boc)?.repr_hash();

    // Import the compressed dump as a regular single-file persistent state.
    let mut config = CoreStorageConfig::new_potato();
    config.persistent_state_split_depth = 2;
    let (ctx, tmp_dir) = StorageContext::new_temp().await?;
    let storage = CoreStorage::open(ctx, config).await?;
    let shard_states = storage.shard_state_storage();

    let raw_import = shard_states.create_raw_import_session();
    let root_hash = shard_states
        .store_state_bytes(
            &block_id,
            Bytes::from(full_boc.clone()),
            Some(&expected_state_root_hash),
            &raw_import,
        )
        .await?;
    anyhow::ensure!(
        root_hash == expected_state_root_hash,
        "dump state root hash mismatch"
    );
    raw_import.finish()?;

    let full_import_counters = collect_cell_counters(&storage)?;

    let loaded_state = shard_states.load_state(block_id.seqno, &block_id).await?;
    let (handle, _) =
        storage
            .block_handle_storage()
            .create_or_load_handle(&block_id, NewBlockMeta {
                is_key_block: block_id.is_masterchain(),
                gen_utime: loaded_state.as_ref().gen_utime,
                ref_by_mc_seqno: block_id.seqno,
            });
    storage.block_handle_storage().set_has_shard_state(&handle);
    storage.block_handle_storage().set_skip_states_gc(&handle);

    // Save the imported state as a split persistent bundle.
    let persistent_states = storage.persistent_state_storage();
    persistent_states
        .store_shard_state(block_id.seqno, &handle)
        .await?;

    let states_dir = persistent_states.inner.mc_states_dir(block_id.seqno);
    let meta = PersistentStateMeta::read(&states_dir, &block_id)?.unwrap();
    assert_eq!(meta.split_depth, 2);
    assert!(!meta.parts.is_empty());

    let read_decompressed = |file_name| -> Result<Vec<u8>> {
        Ok(zstd_decompress_simple(&std::fs::read(
            states_dir.file(file_name).path(),
        )?)?)
    };

    let main_boc = read_decompressed(ShardStateWriter::file_name(block_id))?;
    let part_bocs = meta
        .parts
        .iter()
        .map(|&prefix| read_decompressed(ShardStateWriter::file_name_ext(block_id, Some(prefix))))
        .collect::<Result<Vec<_>>>()?;

    let persistent_state_info = persistent_states
        .get_state_info(&block_id, PersistentStateKind::Shard)
        .unwrap();
    assert_eq!(persistent_state_info.split_depth, 2);
    assert_eq!(persistent_state_info.parts.len(), meta.parts.len());

    let part_chunk = persistent_states
        .read_state_chunk(
            &block_id,
            0,
            PersistentStateKind::Shard,
            PersistentStatePrefix::Split(Some(meta.parts[0])),
        )
        .await
        .unwrap();
    assert_eq!(zstd_decompress_simple(&part_chunk)?, part_bocs[0]);

    // Test preload flow
    drop(loaded_state);
    drop(storage);
    let ctx = StorageContext::new(StorageConfig::new_potato(tmp_dir.path())).await?;
    let reloaded_storage = CoreStorage::open(ctx, CoreStorageConfig::new_potato()).await?;
    let reloaded_persistent_states = reloaded_storage.persistent_state_storage();
    let reloaded_state_info = reloaded_persistent_states
        .get_state_info(&block_id, PersistentStateKind::Shard)
        .unwrap();
    assert_eq!(reloaded_state_info.split_depth, 2);
    assert_eq!(reloaded_state_info.parts.len(), meta.parts.len());
    drop(reloaded_storage);

    PersistentStateMeta::new(2, vec![0x4000000000000000]).write(&states_dir, &block_id)?;
    let ctx = StorageContext::new(StorageConfig::new_potato(tmp_dir.path())).await?;
    CoreStorage::open(ctx, CoreStorageConfig::new_potato())
        .await
        .map(|_| ())
        .unwrap_err();

    // Import the split bundle into a fresh storage and verify it reconstructs the same state.
    let (ctx, imported_tmp_dir) = StorageContext::new_temp().await?;
    let imported_storage = CoreStorage::open(ctx, CoreStorageConfig::new_potato()).await?;
    let imported_shard_states = imported_storage.shard_state_storage();
    let part_files = part_bocs
        .iter()
        .map(|part| tempfile_from_bytes(part))
        .collect::<Result<Vec<_>>>()?;

    let raw_import = imported_shard_states.create_raw_import_session();
    let imported_root_hash = imported_shard_states
        .store_state_split_files(
            &block_id,
            tempfile_from_bytes(&main_boc)?,
            part_files,
            Some(&expected_state_root_hash),
            &raw_import,
        )
        .await?;
    anyhow::ensure!(
        imported_root_hash == expected_state_root_hash,
        "split import root hash mismatch"
    );
    raw_import.finish()?;
    let split_import_counters = collect_cell_counters(&imported_storage)?;
    assert_eq!(split_import_counters, full_import_counters);

    let imported_state = imported_shard_states
        .load_state(block_id.seqno, &block_id)
        .await?;
    assert_eq!(imported_state.block_id(), &block_id);
    assert_eq!(
        imported_state.root_cell().repr_hash(),
        &expected_state_root_hash
    );
    drop(imported_state);
    drop(imported_storage);
    let ctx = StorageContext::new(StorageConfig::new_potato(imported_tmp_dir.path())).await?;
    let _reloaded_imported_storage =
        CoreStorage::open(ctx, CoreStorageConfig::new_potato()).await?;

    // Dropping a required part must fail before the split bundle is accepted.
    let (ctx, broken_tmp_dir) = StorageContext::new_temp().await?;
    let broken_storage = CoreStorage::open(ctx, CoreStorageConfig::new_potato()).await?;
    let broken_shard_states = broken_storage.shard_state_storage();
    let raw_import = broken_shard_states.create_raw_import_session();
    let missing_parts = part_bocs
        .iter()
        .skip(1)
        .map(|part| tempfile_from_bytes(part))
        .collect::<Result<Vec<_>>>()?;
    let err = broken_shard_states
        .store_state_split_files(
            &block_id,
            tempfile_from_bytes(&main_boc)?,
            missing_parts,
            Some(&expected_state_root_hash),
            &raw_import,
        )
        .await
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("split shard state parts do not match main file absent cells")
    );
    assert!(matches!(
        err.downcast_ref::<StoreStateRawError>(),
        Some(StoreStateRawError::BeforeApply(_))
    ));
    drop(raw_import);
    drop(broken_storage);
    let ctx = StorageContext::new(StorageConfig::new_potato(broken_tmp_dir.path())).await?;
    let _reloaded_broken_storage = CoreStorage::open(ctx, CoreStorageConfig::new_potato()).await?;

    Ok(())
}

#[tokio::test]
async fn persistent_queue_state_read_write() -> Result<()> {
    tycho_util::test::init_logger("persistent_queue_state_read_write", "debug");

    struct SimpleBlock {
        queue_diff: QueueDiffStuff,
        out_msgs: OutMsgDescr,
    }

    let (ctx, _temp_dir) = StorageContext::new_temp().await?;
    let storage = CoreStorage::open(ctx, CoreStorageConfig::new_potato()).await?;

    let target_mc_seqno = 10;

    // Prepare blocks with queue diffs
    let shard = ShardIdent::MASTERCHAIN;
    let mut blocks = Vec::new();

    let mut prev_hash = HashBytes::ZERO;
    let mut target_message_count = 0;

    let mut dst_router = RouterPartitions::default();
    let mut src_router = RouterPartitions::default();

    dst_router.insert(
        0.into(),
        BTreeSet::from([RouterAddr::from_int_addr(&IntAddr::Std(StdAddr::from((
            0,
            HashBytes::from([1; 32]),
        ))))
        .unwrap()]),
    );

    src_router.insert(
        1.into(),
        BTreeSet::from([RouterAddr::from_int_addr(&IntAddr::Std(StdAddr::from((
            -1,
            HashBytes::from([3; 32]),
        ))))
        .unwrap()]),
    );

    for seqno in 1..=target_mc_seqno {
        let start_lt = seqno as u64 * 10000;

        let mut messages = Vec::new();
        for i in 0..5000 {
            let message = Message {
                info: MsgInfo::Int(IntMsgInfo {
                    created_lt: start_lt + i,
                    ..Default::default()
                }),
                init: None,
                body: CellSlice::default(),
                layout: None,
            };
            let cell = CellBuilder::build_from(message)?;
            messages.push((
                *cell.repr_hash(),
                CurrencyCollection::ZERO,
                OutMsg::New(OutMsgNew {
                    out_msg_envelope: Lazy::new(&MsgEnvelope {
                        cur_addr: IntermediateAddr::FULL_SRC_SAME_WORKCHAIN,
                        next_addr: IntermediateAddr::FULL_DEST_SAME_WORKCHAIN,
                        fwd_fee_remaining: Tokens::ZERO,
                        message: Lazy::from_raw(cell)?,
                    })?,
                    transaction: Lazy::from_raw(Cell::default())?,
                }),
            ));
        }
        target_message_count += messages.len();

        messages.sort_unstable_by_key(|(a, _, _)| *a);
        let out_msgs = OutMsgDescr::try_from_sorted_slice(&messages)?;

        let queue_diff = QueueDiffStuff::builder(shard, seqno, &prev_hash)
            .with_processed_to([(shard, QueueKey::min_for_lt(0))].into())
            .with_messages(
                &QueueKey::max_for_lt(0),
                &QueueKey::max_for_lt(0),
                messages.iter().map(|(hash, _, _)| hash),
            )
            .with_router(src_router.clone(), dst_router.clone())
            .serialize();

        let block_id = BlockId {
            shard,
            seqno,
            root_hash: HashBytes::ZERO,
            file_hash: HashBytes::ZERO,
        };

        prev_hash = *queue_diff.hash();

        let queue_diff = queue_diff.build(&block_id).data;

        blocks.push(SimpleBlock {
            queue_diff,
            out_msgs,
        });
    }

    // Write blocks to file
    let persistent_states = storage.persistent_state_storage();
    let states_dir = persistent_states
        .inner
        .prepare_persistent_states_dir(target_mc_seqno)?;

    let target_header = QueueStateHeader {
        shard_ident: shard,
        seqno: target_mc_seqno,
        queue_diffs: blocks
            .iter()
            .rev()
            .map(|block| block.queue_diff.as_ref().clone())
            .collect(),
    };

    let target_block_id = BlockId {
        shard,
        seqno: target_mc_seqno,
        root_hash: HashBytes::ZERO,
        file_hash: HashBytes::ZERO,
    };
    QueueStateWriter::new(
        &states_dir,
        &target_block_id,
        target_header.clone(),
        blocks
            .iter()
            .rev()
            .map(|block| block.queue_diff.zip(&block.out_msgs))
            .collect(),
    )
    .write(None)?;

    persistent_states.inner.cache_state(
        target_mc_seqno,
        &target_block_id,
        PersistentStateKind::Queue,
    )?;

    // Check storage state
    let expected_set = FastHashSet::from_iter([target_block_id]);
    {
        let index = persistent_states.inner.mc_seqno_to_block_ids.lock();
        assert!(!index.contains_key(&0));
        assert_eq!(index.get(&target_mc_seqno), Some(&expected_set));
    }

    let decompressed = {
        let cached = persistent_states
            .inner
            .descriptor_cache
            .get(&CacheKey {
                block_id: target_block_id,
                kind: PersistentStateKind::Queue,
            })
            .unwrap()
            .clone();
        assert_eq!(cached.mc_seqno, target_mc_seqno);

        let written = tokio::fs::read(
            states_dir
                .file(PersistentStateKind::Queue.make_file_name(&target_block_id))
                .path(),
        )
        .await?;
        assert_eq!(written, cached.file.as_slice());

        let compressed_size = written.len() as u64;

        let written = zstd_decompress_simple(&cached.file)?;

        let decompressed_size = written.len() as u64;

        assert!(compressed_size <= decompressed_size);

        tracing::info!(
            compressed_size = %ByteSize(compressed_size),
            decompressed_size = %ByteSize(decompressed_size),
        );

        written
    };

    let tail_len = blocks
        .iter()
        .rev()
        .map(|block| block.queue_diff.as_ref().clone())
        .len() as u32;

    // Read queue queue state from file
    let top_update = OutMsgQueueUpdates {
        diff_hash: *blocks.last().unwrap().queue_diff.diff_hash(),
        tail_len,
    };
    let mut reader = QueueStateReader::begin_from_mapped(&decompressed, &top_update)?;
    assert_eq!(reader.state().header, target_header);
    assert!(reader.state().messages.len() > 1);

    for (i, chunk) in reader.state().messages.iter().enumerate() {
        tracing::info!(i, chunk_size = %ByteSize(chunk.len() as u64));
    }

    let mut read_messages = FastHashSet::default();

    let mut next_diff_index = 0;
    while let Some(mut part) = reader.read_next_queue_diff()? {
        next_diff_index += 1;
        assert_eq!(part.queue_diff().router_partitions_dst, dst_router);
        assert_eq!(part.queue_diff().router_partitions_src, src_router);
        while let Some(cell) = part.read_next_message()? {
            let exists = read_messages.insert(*cell.repr_hash());
            assert!(exists, "duplicate message");

            let msg = cell.parse::<Message<'_>>()?;

            matches!(msg.info, MsgInfo::Int(_));

            assert!(msg.init.is_none());
            assert!(msg.body.is_empty());
        }
        assert_eq!(read_messages.len(), next_diff_index * 5000);
    }
    assert_eq!(read_messages.len(), target_message_count);

    reader.finish()?;

    Ok(())
}

#[tokio::test]
async fn persistent_queue_state_chunk_boundaries() -> Result<()> {
    // The byte limit can split a BOC before the root-count limit. The TL chunk
    // count must describe the chunks actually written in either case.
    for (message_count, body_depth) in [
        (1, 0),
        (3_500, 20),
        (3_800, 20),
        (3_900, 20),
        (4_200, 20),
        (5_000, 20),
        (9_999, 0),
        (10_000, 0),
        (10_001, 0),
    ] {
        let temp_dir = tempfile::tempdir()?;
        let states_dir = Dir::new(temp_dir.path())?;
        let shard = ShardIdent::MASTERCHAIN;
        let block_id = BlockId {
            shard,
            seqno: 1,
            root_hash: HashBytes::ZERO,
            file_hash: HashBytes::ZERO,
        };

        let mut messages = Vec::with_capacity(message_count);
        for i in 0..message_count {
            let mut body = Cell::default();
            for depth in 0..body_depth {
                let mut builder = CellBuilder::new();
                builder.store_u32(i as u32)?;
                builder.store_u32(depth)?;
                builder.store_raw(&[depth as u8; 114], 114 * 8)?;
                builder.store_reference(body)?;
                body = builder.build()?;
            }
            let message = Message {
                info: MsgInfo::Int(IntMsgInfo {
                    created_lt: i as u64,
                    ..Default::default()
                }),
                init: None,
                body: body.as_slice()?,
                layout: None,
            };
            let cell = CellBuilder::build_from(message)?;
            messages.push((
                *cell.repr_hash(),
                CurrencyCollection::ZERO,
                OutMsg::New(OutMsgNew {
                    out_msg_envelope: Lazy::new(&MsgEnvelope {
                        cur_addr: IntermediateAddr::FULL_SRC_SAME_WORKCHAIN,
                        next_addr: IntermediateAddr::FULL_DEST_SAME_WORKCHAIN,
                        fwd_fee_remaining: Tokens::ZERO,
                        message: Lazy::from_raw(cell)?,
                    })?,
                    transaction: Lazy::from_raw(Cell::default())?,
                }),
            ));
        }
        messages.sort_unstable_by_key(|(hash, _, _)| *hash);
        let out_msgs = OutMsgDescr::try_from_sorted_slice(&messages)?;
        let queue_diff = QueueDiffStuff::builder(shard, 1, &HashBytes::ZERO)
            .with_processed_to([(shard, QueueKey::min_for_lt(0))].into())
            .with_messages(
                &QueueKey::max_for_lt(0),
                &QueueKey::max_for_lt(0),
                messages.iter().map(|(hash, _, _)| hash),
            )
            .serialize()
            .build(&block_id)
            .data;
        let header = QueueStateHeader {
            shard_ident: shard,
            seqno: 1,
            queue_diffs: vec![queue_diff.as_ref().clone()],
        };
        QueueStateWriter::new(&states_dir, &block_id, header, vec![
            queue_diff.zip(&out_msgs),
        ])
        .write(None)?;
        let compressed = std::fs::read(
            states_dir
                .file(QueueStateWriter::file_name(&block_id))
                .path(),
        )?;
        let decompressed = zstd_decompress_simple(&compressed)?;
        let top_update = OutMsgQueueUpdates {
            diff_hash: *queue_diff.diff_hash(),
            tail_len: 1,
        };
        let mut reader = QueueStateReader::begin_from_mapped(&decompressed, &top_update)?;
        assert!(reader.state().messages.len() >= message_count.div_ceil(10_000));
        if message_count == 3_800 || message_count == 3_900 {
            assert_eq!(reader.state().messages.len(), 1);
        } else if message_count == 4_200 || message_count == 5_000 {
            assert_eq!(reader.state().messages.len(), 2);
        }
        let mut diff = reader.read_next_queue_diff()?.unwrap();
        for (hash, _, _) in &messages {
            assert_eq!(diff.read_next_message()?.unwrap().repr_hash(), hash);
        }
        assert!(diff.read_next_message()?.is_none());
        reader.finish()?;
    }
    Ok(())
}
