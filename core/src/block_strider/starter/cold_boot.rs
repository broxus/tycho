use std::fs::File;
use std::path::Path;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use bytes::Bytes;
use futures_util::StreamExt;
use scopeguard::ScopeGuard;
use tokio::sync::mpsc;
use tycho_block_util::archive::{ArchiveData, WithArchiveData};
use tycho_block_util::block::{BlockProofStuff, BlockProofStuffAug, BlockStuff};
use tycho_block_util::queue::QueueDiffStuff;
use tycho_block_util::state::{
    RefMcStateHandle, ShardStateStuff, check_zerostate_proof, prepare_master_state_proof,
};
use tycho_network::PeerId;
use tycho_storage::fs::FileBuilder;
use tycho_types::models::*;
use tycho_types::prelude::*;
use tycho_util::FastHashMap;
use tycho_util::futures::JoinTask;
use tycho_util::sync::rayon_run;
use tycho_util::time::now_sec;

use super::starter_client::PersistentStateDownloadBudget;
use super::{ColdBootType, QueueStateHandler, StarterInner, ZerostateProvider};
use crate::block_strider::{CheckProof, ProofChecker};
use crate::blockchain_rpc::BlockchainRpcClient;
use crate::overlay_client::{Neighbour, PunishReason, QueryResponseHandle};
use crate::proto::blockchain::{KeyBlockProof, ZerostateProof};
use crate::storage::shard_state::{RawImportSession, StoreStateRawError};
use crate::storage::{
    BlockHandle, CoreStorage, KeyBlocksDirection, MaybeExistingHandle, NewBlockMeta,
    PersistentStateKind, PersistentStateMeta, validate_persistent_state_split_metadata,
};

impl StarterInner {
    /// |cold_boot_type | keyblock | hardfork | ignore_states | download_zerostate
    /// |---------------|----------|----------|---------------|-----------
    /// | *             | *        | *        | true          | proof only
    /// | *             | *        | false    | false         | full state
    /// | genesis       | *        | true     | false         | full state
    /// | latest        | none     | true     | false         | full state
    /// | latest        | recent   | true     | false         | proof only
    #[tracing::instrument(skip_all)]
    pub async fn cold_boot<P>(
        &self,
        boot_type: ColdBootType,
        zerostates: Option<P>,
    ) -> Result<BlockId>
    where
        P: ZerostateProvider,
    {
        tracing::info!("started");

        let last_mc_block_id = match boot_type {
            ColdBootType::Genesis => {
                // Either import or download a zerostate.
                let init_block = self.prepare_init_block(zerostates, true).await?;

                // Always use zerostate id as an initial block id when doing sync from genesis.
                *init_block.handle().id()
            }
            ColdBootType::LatestPersistent => {
                // Find the last known key block (or zerostate)
                // from which we can start downloading other key blocks
                let init_block = self.prepare_init_block(zerostates, false).await?;

                // Ensure that all key blocks until now (with some offset) are downloaded
                self.download_key_blocks(init_block).await?;

                // Choose the latest key block with persistent state
                let last_key_block = self.choose_key_block()?;

                if last_key_block.id().seqno > self.zerostate.seqno {
                    // If the last suitable key block is not zerostate, we must download all blocks
                    // with their states from shards for that
                    self.download_start_blocks_and_states(last_key_block.id())
                        .await?;
                } else if !self.ignore_states {
                    // Otherwise we need to ensure that all full zerostates are downloaded.
                    self.download_zerostates()
                        .await
                        .context("failed to download zerostates for zerostate key block")?;
                }

                *last_key_block.id()
            }
        };

        self.storage
            .node_state()
            .store_last_mc_block_id(&last_mc_block_id);

        tracing::info!(
            last_mc_block_id = %last_mc_block_id,
            "finished",
        );

        Ok(last_mc_block_id)
    }

    // === Sync steps ===

    /// Prepare the initial block to start syncing.
    async fn prepare_init_block<P>(
        &self,
        zerostates: Option<P>,
        from_genesis: bool,
    ) -> Result<InitBlock>
    where
        P: ZerostateProvider,
    {
        enum ZerostateBootType {
            Full {
                handle: BlockHandle,
                state: ShardStateStuff,
            },
            ProofOnly {
                handle: BlockHandle,
                proof: Cell,
            },
        }

        let node_state = self.storage.node_state();
        let mut block_id = node_state
            .load_init_mc_block_id()
            .unwrap_or(self.zerostate.as_block_id());
        anyhow::ensure!(
            block_id.seqno >= self.zerostate.seqno,
            "old storage cannot be resued for hardforks"
        );

        if let Some(stored_zerostate_id) = node_state.load_zerostate_id() {
            anyhow::ensure!(
                stored_zerostate_id == self.zerostate,
                "stored zerostate id mismatch: stored={stored_zerostate_id:?}, expected={:?}",
                self.zerostate
            );
        }

        if block_id.seqno > self.zerostate.seqno {
            let handles = self.storage.block_handle_storage();
            let valid = handles
                .load_handle(&block_id)
                .is_some_and(|handle| handle.is_key_block() && handle.has_proof());
            if !valid {
                let fallback = handles
                    .key_blocks_iterator(KeyBlocksDirection::Backward)
                    .find(|id| {
                        id.seqno > self.zerostate.seqno
                            && handles
                                .load_handle(id)
                                .is_some_and(|h| h.is_key_block() && h.has_proof())
                    })
                    .unwrap_or(self.zerostate.as_block_id());
                tracing::warn!(invalid_init_block_id = %block_id, fallback = %fallback,
                    "stored init block is not a key block; recovering");
                node_state.store_init_mc_block_id(&fallback);
                block_id = fallback;
            }
        }

        tracing::info!(init_block_id = %block_id, "preparing init block");

        let prev_key_block = if block_id.seqno == self.zerostate.seqno {
            tracing::info!(%block_id, "using zero state");

            let imported = if let Some(provider) = zerostates {
                let (handle, state) = self.import_zerostates(provider).await?;
                ZerostateBootType::Full { handle, state }
            } else if self.zerostate.seqno == 0 || from_genesis && !self.ignore_states {
                let (handle, state) = self.download_zerostates().await?;
                ZerostateBootType::Full { handle, state }
            } else {
                tracing::info!(%block_id, "using zerostate proof to sync node");
                let proof = self.download_zerostate_proof().await?;
                let handle = self.store_zerostate_block_handles(&block_id, &proof)?;
                ZerostateBootType::ProofOnly { handle, proof }
            };

            let (handle, proof) = match imported {
                // Zerostate proof must always be present for imported states.
                ZerostateBootType::Full { handle, state } => {
                    let proof = prepare_master_state_proof(state.root_cell())
                        .context("failed to build zerostate proof")?;
                    node_state.store_zerostate_info(&self.zerostate, &proof);

                    // NOTE: We cannot reuse the prepared proof as is because it is
                    // pollutted with StorageCells. We need to reload it using
                    // the "runtime" cells.
                    let proof = node_state.load_zerostate_proof().expect("just stored");

                    (handle, proof)
                }
                ZerostateBootType::ProofOnly { handle, proof } => {
                    node_state.store_zerostate_info(&self.zerostate, &proof);
                    (handle, proof)
                }
            };

            let untracked = self
                .storage
                .shard_state_storage()
                .min_ref_mc_state()
                .insert_untracked();

            let state = ShardStateStuff::from_root(handle.id(), Cell::virtualize(proof), untracked)
                .context("failed to parse zerostate proof")?;

            // NOTE: Ensure that init block id is always present
            node_state.store_init_mc_block_id(handle.id());

            InitBlock::ZeroState {
                handle: Arc::new(handle),
                state: Arc::new(state),
            }
        } else {
            tracing::info!(%block_id, "using key block");

            let handle = self
                .storage
                .block_handle_storage()
                .load_handle(&block_id)
                .expect("shouldn't happen");

            let proof = self
                .storage
                .block_storage()
                .load_block_proof(&handle)
                .await?;

            InitBlock::KeyBlock {
                handle: Arc::new(handle),
                proof: Box::new(proof),
            }
        };

        Ok(prev_key_block)
    }

    /// Download all key blocks since the initial block.
    async fn download_key_blocks(&self, mut prev_key_block: InitBlock) -> Result<()> {
        tracing::debug!("downloading key blocks");
        const BLOCKS_PER_BATCH: u32 = 10;
        const PARALLEL_REQUESTS: usize = 10;

        let (ids_tx, mut ids_rx) = mpsc::unbounded_channel();
        let (tasks_tx, mut tasks_rx) = mpsc::unbounded_channel();

        tokio::spawn({
            let blockchain_rpc_client = self.blockchain_rpc_client.clone();

            async move {
                while let Some(block_id) = tasks_rx.recv().await {
                    let mut failures = 0usize;
                    loop {
                        tracing::debug!(%block_id, "start downloading next key blocks");

                        let res = blockchain_rpc_client
                            .get_next_key_block_ids(&block_id, BLOCKS_PER_BATCH)
                            .await;

                        match res {
                            Ok(res) => {
                                let (handle, data) = res.split();
                                if ids_tx.send((block_id, handle, data.block_ids)).is_err() {
                                    tracing::debug!(%block_id, "stop downloading next key blocks");
                                    return;
                                }
                                break;
                            }
                            Err(e) => {
                                tracing::warn!(%block_id, "failed to download key block ids: {e:?}");
                                failures = failures.saturating_add(1);
                                tokio::time::sleep(key_block_retry_delay(failures)).await;
                            }
                        }
                    }
                }
            }
        });

        // Start getting next key blocks
        tasks_tx.send(*prev_key_block.handle().id())?;

        let satisfies_offset = |gen_utime: u32, now_utime: u32| match self.config.custom_boot_offset
        {
            None => BlockStuff::can_use_for_boot(gen_utime, now_utime),
            Some(t) => now_utime.saturating_sub(gen_utime) as u64 >= t.as_secs(),
        };

        let satisfies_seqno = |seqno: u32| match self.config.start_from {
            None => true,
            Some(start_from) => start_from > seqno,
        };

        let mut retry_counter = 0usize;
        let mut failed_batch_counter = 0usize;
        while let Some((requested_key_block, handle, ids)) = ids_rx.recv().await {
            let mut prev_seqno = requested_key_block.seqno;
            let valid_ids = ids.len() <= BLOCKS_PER_BATCH as usize
                && ids.iter().all(|id| {
                    let valid = id.shard == ShardIdent::MASTERCHAIN && id.seqno > prev_seqno;
                    prev_seqno = id.seqno;
                    valid
                });
            if !valid_ids {
                tracing::warn!(%requested_key_block, count = ids.len(), "invalid key block ids response");
                handle.reject().punish(PunishReason::Malicious);
                failed_batch_counter = failed_batch_counter.saturating_add(1);
                tokio::time::sleep(key_block_retry_delay(failed_batch_counter)).await;
                tasks_tx.send(requested_key_block)?;
                continue;
            }
            // The ID supplier is responsible for the ID list, not for proof responses
            // fetched from independently selected peers.
            handle.accept();
            let stream = futures_util::stream::iter(ids)
                .map(|block_id| {
                    JoinTask::new(download_block_proof_task(
                        self.storage.clone(),
                        self.blockchain_rpc_client.clone(),
                        block_id,
                    ))
                })
                .buffer_unordered(PARALLEL_REQUESTS);

            let mut stream = pin!(stream);
            let mut proofs = Vec::new();
            let mut unavailable = false;
            while let Some(proof) = stream.next().await {
                match proof {
                    Some(proof) => proofs.push(proof),
                    None => {
                        unavailable = true;
                        break;
                    }
                }
            }
            if unavailable {
                failed_batch_counter = failed_batch_counter.saturating_add(1);
                tokio::time::sleep(key_block_retry_delay(failed_batch_counter)).await;
                tasks_tx.send(requested_key_block)?;
                continue;
            }
            proofs.sort_by_key(|(proof, _)| *proof.id());

            // Save previous key block to restart downloading in case of error
            let fallback_key_block = prev_key_block.clone();

            let now_utime = now_sec();
            let mut has_newer = false;
            let mut invalid_proof = false;
            let proofs_len = proofs.len();
            for (index, (proof, proof_source)) in proofs.into_iter().enumerate() {
                // Verify block proof
                match prev_key_block.check_next_proof(&proof.data) {
                    Ok(meta)
                        if satisfies_offset(meta.gen_utime, now_utime)
                            && satisfies_seqno(meta.ref_by_mc_seqno) =>
                    {
                        if let Some(source) = proof_source {
                            source.accept();
                        }
                        // Save block proof
                        let handle = self
                            .storage
                            .block_storage()
                            .store_block_proof(&proof, MaybeExistingHandle::New(meta))
                            .await?
                            .handle;

                        let block_utime = handle.gen_utime();
                        let prev_utime = prev_key_block.handle().gen_utime();

                        // Update init_mc_block_id
                        if BlockStuff::compute_is_persistent(block_utime, prev_utime) {
                            self.storage
                                .node_state()
                                .store_init_mc_block_id(handle.id());
                        }

                        // Trigger task to getting next key blocks
                        if index == proofs_len.saturating_sub(1) {
                            tasks_tx.send(*proof.data.id())?;
                        }

                        // Update prev_key_block
                        prev_key_block = InitBlock::KeyBlock {
                            handle: Arc::new(handle),
                            proof: Box::new(proof.data),
                        };
                    }
                    Ok(_) => {
                        if let Some(source) = proof_source {
                            source.accept();
                        }
                        has_newer = true;
                        break;
                    }
                    Err(e) => {
                        tracing::warn!("got invalid key block proof: {:?}", e.error());
                        if let Some(source) = proof_source {
                            if e.is_intrinsic() {
                                source.reject().punish(PunishReason::Malicious);
                            } else {
                                // The ID supplier may have skipped a key block;
                                // that does not implicate this proof server.
                                source.ignore();
                            }
                        }
                        invalid_proof = true;
                        prev_key_block = fallback_key_block;
                        break;
                    }
                }
            }

            if invalid_proof {
                failed_batch_counter = failed_batch_counter.saturating_add(1);
                tokio::time::sleep(key_block_retry_delay(failed_batch_counter)).await;
                tasks_tx.send(*prev_key_block.handle().id())?;
                continue;
            }
            failed_batch_counter = 0;

            let last_utime = prev_key_block.handle().gen_utime();
            let no_proofs = proofs_len == 0;

            tracing::debug!(
                now_utime,
                last_utime,
                last_known_block_id = %prev_key_block.handle().id(),
            );

            // Prevent infinite key blocks loading
            if has_newer || no_proofs && retry_counter >= MAX_EMPTY_PROOF_RETRIES {
                break;
            }

            if no_proofs {
                retry_counter += 1;
                tracing::warn!(
                    attempt = retry_counter,
                    block_id = %requested_key_block,
                    "retry getting next key block ids"
                );
                tasks_tx.send(requested_key_block)?;
            } else {
                retry_counter = 0;
            }
        }

        Ok(())
    }

    /// Select the latest suitable key block with persistent state
    fn choose_key_block(&self) -> Result<BlockHandle> {
        let block_handle_storage = self.storage.block_handle_storage();

        let mut key_blocks = block_handle_storage
            .key_blocks_iterator(KeyBlocksDirection::Backward)
            .map(|block_id| {
                block_handle_storage
                    .load_handle(&block_id)
                    .context("Key block handle not found")
            })
            .peekable();

        // Iterate all key blocks in reverse order (from the latest to the oldest)
        while let Some(handle) = key_blocks.next().transpose()? {
            tracing::debug!(
                seq_no = handle.id().seqno,
                "checking next key block to match persistent key block"
            );
            let handle_utime = handle.gen_utime();
            let prev_utime = match key_blocks.peek() {
                Some(Ok(prev_block)) => prev_block.gen_utime(),
                Some(Err(e)) => anyhow::bail!("failed to load previous key block: {e:?}"),
                None => 0,
            };

            // Skip not persistent
            let is_persistent = BlockStuff::compute_is_persistent(handle_utime, prev_utime);
            if !is_persistent {
                tracing::debug!(seq_no = handle.id().seqno, "skipping key block");
                continue;
            }

            // Use first suitable key block
            tracing::info!(block_id = %handle.id(), "found best key block handle");
            return Ok(handle);
        }

        // NOTE: Should be unreachable since we will definitely have a zerostate
        anyhow::bail!("no suitable key block found")
    }

    async fn download_start_blocks_and_states(&self, mc_block_id: &BlockId) -> Result<()> {
        // Download and save masterchain block and state
        let (_, init_mc_block) = self
            .download_block_with_states(mc_block_id, mc_block_id)
            .await?;

        tracing::info!(
            block_id = %init_mc_block.id(),
            "downloaded init mc block state"
        );

        // Download and save blocks and states from other shards
        for (_, block_id) in init_mc_block.shard_blocks()? {
            let (handle, _) = self
                .download_block_with_states(mc_block_id, &block_id)
                .await?;

            self.storage
                .block_handle_storage()
                .set_block_committed(&handle);
        }

        Ok(())
    }

    // === Helper methods ===

    async fn import_zerostates<P>(&self, provider: P) -> Result<(BlockHandle, ShardStateStuff)>
    where
        P: ZerostateProvider,
    {
        tracing::info!("import zerostates");

        let state_storage = self.storage.shard_state_storage();

        // Read all zerostates
        let mut zerostates = FastHashMap::default();
        for loaded in provider.load_zerostates() {
            let state = loaded?;
            let file_hash = Boc::file_hash_blake(&state);
            tracing::info!(%file_hash, "found zerostate file");
            if zerostates.insert(file_hash, state).is_some() {
                anyhow::bail!("duplicate zerostate {file_hash}");
            }
        }

        let Some(mc_zerostate) = zerostates.remove(&self.zerostate.file_hash) else {
            anyhow::bail!(
                "missing mc zerostate for file hash {}",
                self.zerostate.file_hash
            );
        };

        let raw_import = state_storage.create_raw_import_session();

        let mc_block_id = self.zerostate.as_block_id();
        tracing::info!(%mc_block_id, "importing masterchain zerostate");
        state_storage
            .store_state_bytes(
                &mc_block_id,
                mc_zerostate,
                Some(&self.zerostate.root_hash),
                &raw_import,
            )
            .await?;

        let mc_zerostate = state_storage
            .load_state(mc_block_id.seqno, &mc_block_id)
            .await
            .context("failed to reload mc zerostate")?;

        let block_id_from_state = BlockIdShort {
            shard: mc_zerostate.state().shard_ident,
            seqno: mc_zerostate.state().seqno,
        };
        anyhow::ensure!(
            block_id_from_state == mc_block_id.as_short_id(),
            "masterchain zerostate block id mismatch: expected={}, loaded={}",
            mc_block_id.as_short_id(),
            block_id_from_state
        );

        let global_id = mc_zerostate.state().global_id;
        let gen_utime = mc_zerostate.state().gen_utime;
        let ref_by_mc_seqno = mc_block_id.seqno;

        let mut shard_zerostate_ids = Vec::new();
        for entry in mc_zerostate.shards()?.latest_blocks() {
            let block_id = entry.context("invalid mc zerostate")?;
            shard_zerostate_ids.push(block_id);

            let state_bytes = match zerostates.remove(&block_id.file_hash) {
                Some(existing) => {
                    // TODO: use filename with optional path in returned value
                    tracing::debug!(block_id = %block_id, "using custom zerostate");
                    existing
                }
                None => {
                    let (computed_id, bytes) =
                        make_shard_state(global_id, block_id.shard, gen_utime)
                            .context("failed to create shard zerostate")?;
                    anyhow::ensure!(
                        computed_id == block_id,
                        "custom zerostate must be provided for {}",
                        block_id.shard
                    );
                    bytes
                }
            };

            tracing::info!(%block_id, "importing shard zerostate");
            state_storage
                .store_state_bytes(
                    &block_id,
                    state_bytes,
                    Some(&block_id.root_hash),
                    &raw_import,
                )
                .await?;
        }

        anyhow::ensure!(
            zerostates.is_empty(),
            "unused zerostates left: {}",
            zerostates.len()
        );

        let persistent_states = self.storage.persistent_state_storage();
        let handle_storage = self.storage.block_handle_storage();

        let (handle, _) = handle_storage.create_or_load_handle(&mc_block_id, NewBlockMeta {
            is_key_block: true,
            gen_utime,
            ref_by_mc_seqno,
        });

        for block_id in &shard_zerostate_ids {
            let (handle, _) = handle_storage.create_or_load_handle(block_id, NewBlockMeta {
                is_key_block: false,
                gen_utime,
                ref_by_mc_seqno,
            });
            let state = state_storage
                .load_state(mc_block_id.seqno, handle.id())
                .await?;

            let block_id_from_state = BlockIdShort {
                shard: state.state().shard_ident,
                seqno: state.state().seqno,
            };
            anyhow::ensure!(
                block_id_from_state == block_id.as_short_id(),
                "shard zerostate block id mismatch: expected={}, loaded={}",
                block_id.as_short_id(),
                block_id_from_state
            );

            handle_storage.set_is_zerostate(&handle);
            handle_storage.set_has_shard_state(&handle);
            handle_storage.set_block_committed(&handle);

            let _handle = state.ref_mc_state_handle().clone();

            // NOTE: We must ensure that `state` is stored as direct.
            state_storage
                .store_state_ignore_cache(&handle, &state, Default::default())
                .await?;
            persistent_states
                .store_shard_state(mc_block_id.seqno, &handle)
                .await?;

            tracing::debug!(%block_id, "imported persistent shard state");
        }

        handle_storage.set_is_zerostate(&handle);
        handle_storage.set_has_shard_state(&handle);
        handle_storage.set_block_committed(&handle);

        let _mc_handle = mc_zerostate.ref_mc_state_handle().clone();

        // TODO: Somehow save the original file.
        // NOTE: All masterchain states are stored directly, so there is no
        // need to explicitly store it as root.
        persistent_states
            .store_shard_state(mc_block_id.seqno, &handle)
            .await?;

        raw_import.finish()?;

        tracing::info!("imported zerostates");

        Ok((handle, mc_zerostate))
    }

    async fn download_zerostates(&self) -> Result<(BlockHandle, ShardStateStuff)> {
        let zerostate_id = self.zerostate.as_block_id();
        tracing::info!(zerostate_id = %zerostate_id, "download zerostates");

        let handle_storage = self.storage.block_handle_storage();

        let state_storage = self.storage.shard_state_storage();
        let raw_import = state_storage.create_raw_import_session();

        let (handle, state) = self
            .download_shard_state(
                &zerostate_id,
                &zerostate_id,
                true,
                &zerostate_id.root_hash,
                &raw_import,
            )
            .await?;

        for item in state.shards()?.latest_blocks() {
            let block_id = item?;
            let (handle, _) = self
                .download_shard_state(
                    &zerostate_id,
                    &block_id,
                    true,
                    &block_id.root_hash,
                    &raw_import,
                )
                .await?;
            handle_storage.set_block_committed(&handle);
        }

        handle_storage.set_block_committed(&handle);

        raw_import.finish()?;

        Ok((handle, state))
    }

    async fn download_block_with_states(
        &self,
        mc_block_id: &BlockId,
        block_id: &BlockId,
    ) -> Result<(BlockHandle, BlockStuff)> {
        tracing::info!(%block_id, "download and import queue and shard state: started");

        // First download the block itself, with all its parts (proof and queue diff).
        let (handle, block) = self.download_block_data(mc_block_id, block_id).await?;
        self.storage
            .block_handle_storage()
            .set_block_persistent(&handle);

        // Download persistent shard state
        if !self.ignore_states {
            let state_update = block.as_ref().load_state_update()?;

            let state_storage = self.storage.shard_state_storage();
            let raw_import = state_storage.create_raw_import_session();

            let (_, shard_state) = self
                .download_shard_state(
                    mc_block_id,
                    block_id,
                    false,
                    &state_update.new_hash,
                    &raw_import,
                )
                .await?;
            let state_hash = *shard_state.root_cell().repr_hash();
            assert_eq!(
                state_update.new_hash, state_hash,
                "storage must verify expected root hash"
            );

            raw_import.finish()?;
        }

        // Download persistent queue state
        // NOTE: There is no queue state for zerostate, and there might be a situation
        //       where there were no blocks in the shard.
        if !self.ignore_states && block_id.seqno > self.zerostate.seqno {
            let top_update = &block.as_ref().out_msg_queue_updates;
            self.download_queue_state(&handle, top_update).await?;
        }

        tracing::info!(%block_id, "download and import queue and shard state: finished");

        Ok((handle, block))
    }

    #[tracing::instrument(skip_all, fields(block_id = %block_id))]
    async fn download_block_data(
        &self,
        mc_block_id: &BlockId,
        block_id: &BlockId,
    ) -> Result<(BlockHandle, BlockStuff)> {
        let client = &self.starter_client;
        let blocks = self.storage.block_storage();
        let block_handles = self.storage.block_handle_storage();

        let block_handle = block_handles.load_handle(block_id);
        if let Some(handle) = &block_handle {
            // NOTE: Block data is stored only after all proofs/queues are verified
            if handle.has_data() {
                let block = blocks.load_block_data(handle).await?;

                tracing::info!("using the stored block");
                return Ok((handle.clone(), block));
            }
        }

        let proof_checker = ProofChecker::new(self.storage.clone());

        // TODO: add retry count to interrupt infinite loop
        'outer: loop {
            let (full, punish) = 'res: {
                match client.get_block_full(mc_block_id.seqno, block_id).await {
                    Ok(res) => {
                        if &res.data.block_id == block_id {
                            break 'res (res.data, res.punish);
                        }

                        (res.punish)(PunishReason::Malicious);
                        tracing::warn!("received block id mismatch");
                    }
                    Err(e) => tracing::warn!("failed to download block: {e:?}"),
                }

                // TODO: Backoff
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue 'outer;
            };

            let block_stuff_fut = pin!(rayon_run({
                let block_id = *block_id;
                let block_data = full.block_data.clone();
                move || BlockStuff::deserialize_checked(&block_id, &block_data)
            }));

            let other_data_fut = pin!(rayon_run({
                let block_id = *block_id;
                let proof_data = full.proof_data.clone();
                let queue_diff_data = full.queue_diff_data.clone();
                move || {
                    (
                        BlockProofStuff::deserialize(&block_id, &proof_data),
                        QueueDiffStuff::deserialize(&block_id, &queue_diff_data),
                    )
                }
            }));

            let (block_stuff, (block_proof, queue_diff)) =
                futures_util::future::join(block_stuff_fut, other_data_fut).await;

            match (block_stuff, block_proof, queue_diff) {
                (Ok(block), Ok(proof), Ok(diff)) => {
                    let proof = WithArchiveData::new(proof, full.proof_data);
                    let diff = WithArchiveData::new(diff, full.queue_diff_data);
                    match proof_checker
                        .check_proof(CheckProof {
                            mc_block_id,
                            block: &block,
                            proof: &proof,
                            queue_diff: &diff,
                            store_on_success: true,
                        })
                        .await
                    {
                        Ok(meta) => {
                            let archive_data = ArchiveData::New(full.block_data);
                            let res = blocks.store_block_data(&block, &archive_data, meta).await?;

                            tracing::info!("using the downloaded block");
                            return Ok((res.handle, block));
                        }
                        Err(e) => {
                            (punish)(PunishReason::Malicious);
                            tracing::error!("got invalid block proof: {e:?}");
                        }
                    }
                }
                (Err(e), _, _) | (_, Err(e), _) | (_, _, Err(e)) => {
                    (punish)(PunishReason::Malicious);
                    tracing::error!("failed to deserialize shard block or block proof: {e:?}");
                }
            }

            // TODO: Backoff
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    // NOTE: We cannot use block handle here since we also need to use this method
    //       for downloading zerostates, for which we cannot know the `gen_utime`
    //       in advance.
    #[tracing::instrument(skip_all, fields(block_id = %block_id))]
    async fn download_shard_state(
        &self,
        mc_block_id: &BlockId,
        block_id: &BlockId,
        is_zerostate: bool,
        expected_state_root: &HashBytes,
        raw_import: &RawImportSession,
    ) -> Result<(BlockHandle, ShardStateStuff)> {
        enum StoreZeroStateFrom {
            File(DownloadedPersistentStateBundle),
            State(RefMcStateHandle),
        }

        let shard_states = self.storage.shard_state_storage();
        let persistent_states = self.storage.persistent_state_storage();
        let block_handles = self.storage.block_handle_storage();

        let temp = self.storage.context().temp_files();

        let state_file = temp.file(format!("state_{block_id}"));
        let state_file_path = state_file.path().to_owned();
        let state_meta_file = state_file.with_extension("meta.json");
        let state_meta_file_path = state_meta_file.path().to_owned();

        // NOTE: Intentionally dont spawn yet
        let remove_downloaded_state_files = async move || {
            let prefixes = PersistentStateMeta::read_from_file(&state_meta_file_path)
                .ok()
                .flatten()
                .map(|meta| meta.parts)
                .unwrap_or_default();
            remove_downloaded_persistent_state_files(
                &state_file_path,
                &state_meta_file_path,
                &prefixes,
            )
            .await;
        };

        let mc_seqno = mc_block_id.seqno;
        let try_save_persistent = |block_handle: &BlockHandle, from: StoreZeroStateFrom| {
            let block_handle = block_handle.clone();
            async move {
                match from {
                    // Fast reuse the downloaded file if possible
                    StoreZeroStateFrom::File(mut bundle) => {
                        // Reuse downloaded (and validated) file as is.
                        let persistent_parts = bundle
                            .parts
                            .iter_mut()
                            .map(|(prefix, file)| Ok((*prefix, file.read(true).open()?)))
                            .collect::<Result<Vec<_>>>()?;
                        persistent_states
                            .store_shard_state_files(
                                mc_seqno,
                                &block_handle,
                                bundle.main.read(true).open()?,
                                persistent_parts,
                                bundle.split_depth,
                            )
                            .await
                    }
                    // Possibly slow full state traversal
                    StoreZeroStateFrom::State(_handle) => {
                        // Store zerostate as is
                        anyhow::ensure!(
                            block_handle.has_state(),
                            "downloaded persistent state must be stored directly"
                        );
                        persistent_states
                            .store_shard_state(mc_seqno, &block_handle)
                            .await
                    }
                }
            }
        };

        // Fast path goes first. If the state exists we only need to try to save persistent.
        let block_handle = block_handles.load_handle(block_id);
        if let Some(handle) = &block_handle
            && handle.has_state()
        {
            let state = shard_states
                .load_state(mc_seqno, block_id)
                .await
                .context("failed to load state on downloaded shard state")?;
            anyhow::ensure!(
                state.root_cell().repr_hash() == expected_state_root,
                "stored state root hash mismatch: expected={expected_state_root}, got={}",
                state.root_cell().repr_hash()
            );

            if !handle.has_persistent_shard_state() {
                let meta = match PersistentStateMeta::read_from_file(state_meta_file.path()) {
                    Ok(meta) => meta,
                    Err(e) => {
                        tracing::warn!("failed to read downloaded persistent state meta: {e:?}");
                        None
                    }
                };
                let from = if let Some(meta) = &meta
                    && is_downloaded_persistent_state_ready(&state_file, meta)
                {
                    // omit invalid downloaded bundle
                    match validate_persistent_state_split_metadata(
                        block_id.shard,
                        meta.split_depth,
                        meta.parts.iter().copied(),
                    )
                    .and_then(|_| {
                        downloaded_persistent_state_bundle_size(
                            &state_file,
                            meta,
                            self.blockchain_rpc_client.persistent_state_size_limit(),
                        )
                        .map(|_| ())
                    }) {
                        Ok(()) => StoreZeroStateFrom::File(downloaded_persistent_state_bundle(
                            &state_file,
                            meta,
                        )),
                        Err(e) => {
                            tracing::warn!("ignoring invalid downloaded persistent state: {e:?}");
                            StoreZeroStateFrom::State(state.ref_mc_state_handle().clone())
                        }
                    }
                } else {
                    // FIXME: Ensure that `state` is stored as direct.
                    StoreZeroStateFrom::State(state.ref_mc_state_handle().clone())
                };
                try_save_persistent(handle, from)
                    .await
                    .context("failed to store persistent shard state")?;
            }

            remove_downloaded_state_files().await;

            tracing::info!("using the stored shard state");
            return Ok((handle.clone(), state));
        }

        // Try download the state
        let mut avoid_peer = None;
        for attempt in 0..MAX_PERSISTENT_STATE_RETRIES {
            let mut bundle = match self
                .download_persistent_state_bundle(
                    block_id,
                    PersistentStateKind::Shard,
                    &state_file,
                    &mut avoid_peer,
                )
                .await
            {
                Ok(bundle) => bundle,
                Err(e) => {
                    tracing::error!(attempt, "failed to download persistent shard state: {e:?}");
                    remove_downloaded_state_files().await;
                    tokio::time::sleep(persistent_state_retry_delay(attempt)).await;
                    continue;
                }
            };

            // NOTE: An error after raw apply starts is unrecoverable because the operation
            //       context is too large to be atomic. The active session is intentionally
            //       left unfinished so restart requires a full re-sync.
            let part_files = bundle
                .parts
                .iter_mut()
                .map(|(_, file)| file.read(true).open())
                .collect::<Result<Vec<_>, _>>()?;
            match shard_states
                .store_state_split_files(
                    block_id,
                    bundle.main.read(true).open()?,
                    part_files,
                    Some(expected_state_root),
                    raw_import,
                )
                .await
            {
                Ok(root_hash) => {
                    assert_eq!(
                        &root_hash, expected_state_root,
                        "storage must verify expected root hash"
                    );
                }
                Err(e) => {
                    tracing::error!("failed to store shard state file: {e:?}");
                    match e.downcast_ref::<StoreStateRawError>() {
                        Some(StoreStateRawError::BeforeApply(_)) => {
                            avoid_peer = punish_invalid_state(bundle.source.as_ref(), &e);
                            remove_downloaded_state_files().await;
                            tokio::time::sleep(persistent_state_retry_delay(attempt)).await;
                            continue;
                        }
                        _ => {
                            // potentially unrecoverable failure, keep poisoned marker
                            return Err(e).context("shard state storage may be partially modified");
                        }
                    }
                }
            };

            let state = shard_states
                .load_state(mc_seqno, block_id)
                .await
                .context("failed to reload saved shard state")?;

            let block_handle = match block_handle {
                Some(handle) => handle,
                None => {
                    let (handle, _) = block_handles.create_or_load_handle(block_id, NewBlockMeta {
                        is_key_block: block_id.is_masterchain(),
                        gen_utime: state.as_ref().gen_utime,
                        ref_by_mc_seqno: mc_block_id.seqno,
                    });
                    handle
                }
            };

            // set flag that state stored
            block_handles.set_has_shard_state(&block_handle);
            if is_zerostate {
                block_handles.set_is_zerostate(&block_handle);
            }

            let persistent_parts = bundle
                .parts
                .iter_mut()
                .map(|(prefix, file)| Ok((*prefix, file.read(true).open()?)))
                .collect::<Result<Vec<_>>>()?;
            persistent_states
                .store_shard_state_files(
                    mc_seqno,
                    &block_handle,
                    bundle.main.read(true).open()?,
                    persistent_parts,
                    bundle.split_depth,
                )
                .await
                .context("failed to store persistent shard state bundle")?;

            remove_downloaded_persistent_state_files(
                bundle.main.path(),
                state_meta_file.path(),
                &bundle
                    .parts
                    .iter()
                    .map(|(prefix, _)| *prefix)
                    .collect::<Vec<_>>(),
            )
            .await;

            tracing::info!("using the downloaded shard state");
            return Ok((block_handle, state));
        }

        anyhow::bail!("ran out of attempts")
    }

    async fn download_zerostate_proof(&self) -> Result<Cell> {
        const INTERVAL: Duration = Duration::from_secs(1);

        tracing::info!(zerostate = ?self.zerostate, "downloading zerostate proof");

        let try_download = async || {
            let res = self.blockchain_rpc_client.get_zerostate_proof().await?;
            let guard = scopeguard::guard(res, |r| {
                r.reject();
            });

            let ZerostateProof::Found { proof } = guard.data() else {
                // NOTE: All nodes should serve zerostate proof so we `reject`
                // the response in case the node returned `NotFound`.
                anyhow::bail!("zerostate proof not found");
            };

            let proof_cell = Boc::decode(proof).context("failed to decode zerostate proof")?;
            check_zerostate_proof(self.zerostate.root_hash, &proof_cell)
                .context("failed to check zerostate proof")?;

            ScopeGuard::into_inner(guard).accept();

            Ok(proof_cell)
        };

        for attempt in 0..MAX_ZEROSTATE_PROOF_RETRIES {
            match try_download().await {
                Ok(proof_cell) => {
                    tracing::info!("zerostate proof downloaded successfully");
                    return Ok(proof_cell);
                }
                Err(e) => {
                    tracing::error!(attempt, "failed to download zerostate proof: {e:?}");
                    if attempt < MAX_ZEROSTATE_PROOF_RETRIES {
                        tokio::time::sleep(INTERVAL).await;
                    }
                }
            }
        }

        anyhow::bail!("ran out of zerostate proof download attempts")
    }

    fn store_zerostate_block_handles(
        &self,
        mc_block_id: &BlockId,
        zerostate_proof: &Cell,
    ) -> Result<BlockHandle> {
        let handle_storage = self.storage.block_handle_storage();
        let state = zerostate_proof.virtualize().parse::<ShardStateUnsplit>()?;
        let Some(extra) = state.load_custom()? else {
            anyhow::bail!("invalid zerostate proof");
        };
        anyhow::ensure!(
            state.shard_ident == mc_block_id.shard && state.seqno == mc_block_id.seqno,
            "unexpected zerostate proof seqno: expected={}, got={}",
            mc_block_id.as_short_id(),
            BlockIdShort {
                shard: state.shard_ident,
                seqno: state.seqno
            }
        );

        for entry in extra.shards.latest_blocks() {
            let block_id = entry?;

            let (handle, _) = handle_storage.create_or_load_handle(&block_id, NewBlockMeta {
                is_key_block: false,
                gen_utime: state.gen_utime,
                ref_by_mc_seqno: mc_block_id.seqno,
            });
            handle_storage.set_is_zerostate(&handle);
            handle_storage.set_block_committed(&handle);
        }

        let (handle, _) = handle_storage.create_or_load_handle(mc_block_id, NewBlockMeta {
            is_key_block: true,
            gen_utime: state.gen_utime,
            ref_by_mc_seqno: state.seqno,
        });

        handle_storage.set_is_zerostate(&handle);
        handle_storage.set_block_committed(&handle);

        Ok(handle)
    }

    #[tracing::instrument(skip_all, fields(block_id = %block_handle.id()))]
    async fn download_queue_state(
        &self,
        block_handle: &BlockHandle,
        top_update: &OutMsgQueueUpdates,
    ) -> Result<()> {
        let block_id = block_handle.id();

        let temp = self.storage.context().temp_files();
        let persistent_states = self.storage.persistent_state_storage();

        let state_file = temp.file(format!("queue_state_{block_id}"));
        let state_file_path = state_file.path().to_owned();

        // NOTE: Intentionally dont spawn yet
        let remove_state_file = || async {
            if let Err(e) = tokio::fs::remove_file(&state_file_path).await
                && e.kind() != std::io::ErrorKind::NotFound
            {
                tracing::warn!(
                    path = %state_file_path.display(),
                    "failed to remove downloaded queue state: {e:?}",
                );
            }
        };

        let mc_seqno = block_handle.ref_by_mc_seqno();
        let try_save_persistent = |block_handle: &BlockHandle, mut state_file: FileBuilder| {
            let block_handle = block_handle.clone();
            async move {
                // Reuse downloaded (and validated) file as is.
                let state_file = state_file.read(true).open()?;
                persistent_states
                    .store_queue_state_file(mc_seqno, &block_handle, state_file)
                    .await
            }
        };

        let mut avoid_peer = None;
        for attempt in 0..MAX_PERSISTENT_STATE_RETRIES {
            let (file, source) = match self
                .download_persistent_state_file(
                    block_id,
                    PersistentStateKind::Queue,
                    &state_file,
                    &mut avoid_peer,
                )
                .await
            {
                Ok(file) => file,
                Err(e) => {
                    tracing::error!(attempt, "failed to download persistent queue state: {e:?}");
                    remove_state_file().await;
                    tokio::time::sleep(persistent_state_retry_delay(attempt)).await;
                    continue;
                }
            };

            match import_queue_state_attempt(
                self.queue_state_handler.as_ref(),
                top_update,
                file,
                block_id,
                source.as_ref(),
            )
            .await
            {
                QueueStateImport::Accepted => {}
                QueueStateImport::Retry(peer) => {
                    avoid_peer = peer;
                    remove_state_file().await;
                    tokio::time::sleep(persistent_state_retry_delay(attempt)).await;
                    continue;
                }
            }

            try_save_persistent(block_handle, state_file)
                .await
                .context("failed to store persistent queue state")?;

            remove_state_file().await;

            tracing::info!("using the downloaded queue state");
            return Ok(());
        }

        anyhow::bail!("ran out of attempts")
    }

    async fn download_persistent_state_file(
        &self,
        block_id: &BlockId,
        kind: PersistentStateKind,
        state_file: &FileBuilder,
        avoid_peer: &mut Option<PeerId>,
    ) -> Result<(File, Option<Neighbour>)> {
        let mut bundle = self
            .download_persistent_state_bundle(block_id, kind, state_file, avoid_peer)
            .await?;
        anyhow::ensure!(
            bundle.parts.is_empty(),
            "single-file persistent state download received split bundle"
        );
        Ok((bundle.main.read(true).open()?, bundle.source))
    }

    async fn download_persistent_state_bundle(
        &self,
        block_id: &BlockId,
        kind: PersistentStateKind,
        state_file: &FileBuilder,
        avoid_peer: &mut Option<PeerId>,
    ) -> Result<DownloadedPersistentStateBundle> {
        let bundle_limit = self.blockchain_rpc_client.persistent_state_size_limit();
        let mut temp_file = state_file.with_extension("temp");
        let temp_file_path = temp_file.path().to_owned();
        scopeguard::defer! {
            std::fs::remove_file(temp_file_path).ok();
        };

        let meta_file = state_file.with_extension("meta.json");

        let client = &self.starter_client;
        loop {
            if kind == PersistentStateKind::Queue && state_file.exists() {
                let meta = PersistentStateMeta::new(0, Vec::new());
                match downloaded_persistent_state_bundle_size(state_file, &meta, bundle_limit) {
                    Ok(_) => {
                        return Ok(DownloadedPersistentStateBundle {
                            main: state_file.clone(),
                            parts: Vec::new(),
                            split_depth: 0,
                            source: None,
                        });
                    }
                    Err(e) => {
                        tracing::warn!(
                            "removing oversized downloaded persistent queue state: {e:?}"
                        );
                        remove_downloaded_persistent_state_files(
                            state_file.path(),
                            meta_file.path(),
                            &[],
                        )
                        .await;
                        downloaded_persistent_state_bundle_size(state_file, &meta, bundle_limit)?;
                    }
                }
            }

            let mut local_meta = match kind {
                PersistentStateKind::Shard => {
                    PersistentStateMeta::read_from_file(meta_file.path())?
                }
                PersistentStateKind::Queue => None,
            };
            if let Some(meta) = &local_meta
                && is_downloaded_persistent_state_ready(state_file, meta)
            {
                // omit and remove invalid downloaded bundle
                match validate_persistent_state_split_metadata(
                    block_id.shard,
                    meta.split_depth,
                    meta.parts.iter().copied(),
                )
                .and_then(|_| {
                    downloaded_persistent_state_bundle_size(state_file, meta, bundle_limit)
                        .map(|_| ())
                }) {
                    Ok(()) => return Ok(downloaded_persistent_state_bundle(state_file, meta)),
                    Err(e) => {
                        tracing::warn!("removing invalid downloaded persistent state files: {e:?}");
                        remove_downloaded_persistent_state_files(
                            state_file.path(),
                            meta_file.path(),
                            &meta.parts,
                        )
                        .await;
                        local_meta = None;
                    }
                }
            }

            let mut pending_state = client
                .find_persistent_state_avoiding(block_id, kind, *avoid_peer)
                .await?;
            let source = pending_state.source.clone();
            // the starter client is trait-based, so keep this boundary check for non-RPC providers
            let validation = match kind {
                PersistentStateKind::Shard => validate_persistent_state_split_metadata(
                    block_id.shard,
                    pending_state.split_depth,
                    pending_state.parts.iter().map(|part| part.prefix),
                ),
                PersistentStateKind::Queue => {
                    if pending_state.split_depth != 0 || !pending_state.parts.is_empty() {
                        Err(anyhow::anyhow!("unexpected split persistent queue state"))
                    } else {
                        Ok(())
                    }
                }
            };
            if let Err(e) = validation {
                *avoid_peer = punish_invalid_state(source.as_ref(), &e);
                return Err(e);
            }
            let remote_meta = PersistentStateMeta::new(
                pending_state.split_depth,
                pending_state.parts.iter().map(|part| part.prefix).collect(),
            );

            // remove previously downloaded persistent shard state files
            // if local meta doe not match the remote one
            if kind == PersistentStateKind::Shard && local_meta.as_ref() != Some(&remote_meta) {
                let old_prefixes = local_meta
                    .as_ref()
                    .into_iter()
                    .flat_map(|meta| meta.parts.iter().copied());
                let new_prefixes = remote_meta.parts.iter().copied();
                remove_downloaded_persistent_state_files(
                    state_file.path(),
                    meta_file.path(),
                    &old_prefixes.chain(new_prefixes).collect::<Vec<_>>(),
                )
                .await;
                remote_meta.write_to_file(meta_file.path())?;
            }

            if is_downloaded_persistent_state_ready(state_file, &remote_meta) {
                downloaded_persistent_state_bundle_size(state_file, &remote_meta, bundle_limit)?;
                let mut bundle = downloaded_persistent_state_bundle(state_file, &remote_meta);
                bundle.source = source;
                return Ok(bundle);
            }

            let existing_size =
                downloaded_persistent_state_bundle_size(state_file, &remote_meta, bundle_limit)?;
            let budget = PersistentStateDownloadBudget::new(bundle_limit, existing_size)?;

            let parts_to_download = pending_state.parts.clone();
            let download_part = pending_state.download_part.take();
            if !state_file.exists() {
                let output = temp_file.write(true).create(true).truncate(true).open()?;
                let output = (pending_state.download)(budget.wrap(output)).await?;
                drop(output.into_inner());

                tokio::fs::rename(temp_file.path(), state_file.path()).await?;
            }

            if !parts_to_download.is_empty() {
                let Some(download_part) = download_part else {
                    anyhow::bail!("split persistent state download missing part downloader");
                };
                for part in &parts_to_download {
                    let part_file = state_file.with_extension(format!("part_{:016x}", part.prefix));
                    let mut temp_part_file =
                        state_file.with_extension(format!("part_{:016x}.temp", part.prefix));
                    let temp_part_file_path = temp_part_file.path().to_owned();
                    scopeguard::defer! {
                        std::fs::remove_file(temp_part_file_path).ok();
                    };
                    if part_file.exists() {
                        continue;
                    }

                    let output = temp_part_file
                        .write(true)
                        .create(true)
                        .truncate(true)
                        .open()?;
                    let output = download_part(part.clone(), budget.wrap(output)).await?;
                    drop(output.into_inner());

                    tokio::fs::rename(temp_part_file.path(), part_file.path()).await?;
                }
            }

            if is_downloaded_persistent_state_ready(state_file, &remote_meta) {
                let actual_size = downloaded_persistent_state_bundle_size(
                    state_file,
                    &remote_meta,
                    bundle_limit,
                )?;
                anyhow::ensure!(
                    actual_size == budget.used(),
                    "persistent state bundle accounting mismatch: files={actual_size}, budget={}",
                    budget.used()
                );
                let mut bundle = downloaded_persistent_state_bundle(state_file, &remote_meta);
                bundle.source = source;
                return Ok(bundle);
            }

            // NOTE: File will be loaded on the next iteration of the loop.
        }
    }
}

fn is_downloaded_persistent_state_ready(
    state_file: &FileBuilder,
    meta: &PersistentStateMeta,
) -> bool {
    state_file.exists()
        && downloaded_persistent_state_part_files(state_file, meta)
            .iter()
            .all(|(_, file)| file.exists())
}

fn downloaded_persistent_state_bundle_size(
    state_file: &FileBuilder,
    meta: &PersistentStateMeta,
    limit: u64,
) -> Result<u64> {
    let part_files = downloaded_persistent_state_part_files(state_file, meta);
    let mut total = 0u64;
    for file in std::iter::once(state_file).chain(part_files.iter().map(|(_, file)| file)) {
        if !file.exists() {
            continue;
        }

        let len = std::fs::metadata(file.path())
            .with_context(|| {
                format!(
                    "failed to read downloaded persistent state file metadata: {}",
                    file.path().display()
                )
            })?
            .len();
        total = total
            .checked_add(len)
            .context("persistent state bundle decompressed size overflow")?;
        anyhow::ensure!(
            total <= limit,
            "persistent state bundle exceeds decompressed size limit: {total} > {limit}"
        );
    }

    Ok(total)
}

fn downloaded_persistent_state_bundle(
    state_file: &FileBuilder,
    meta: &PersistentStateMeta,
) -> DownloadedPersistentStateBundle {
    DownloadedPersistentStateBundle {
        main: state_file.clone(),
        parts: downloaded_persistent_state_part_files(state_file, meta),
        split_depth: meta.split_depth,
        source: None,
    }
}

fn downloaded_persistent_state_part_files(
    state_file: &FileBuilder,
    meta: &PersistentStateMeta,
) -> Vec<(u64, FileBuilder)> {
    meta.parts
        .iter()
        .map(|prefix| {
            (
                *prefix,
                state_file.with_extension(format!("part_{prefix:016x}")),
            )
        })
        .collect()
}

async fn remove_downloaded_persistent_state_files(
    state_file: &Path,
    meta_file: &Path,
    prefixes: &[u64],
) {
    let remove_file = async |file_path: &Path| {
        if !file_path.exists() {
            return;
        }

        if let Err(e) = tokio::fs::remove_file(file_path).await
            && e.kind() != std::io::ErrorKind::NotFound
        {
            tracing::warn!(
                file_path = %file_path.display(),
                "failed to remove downloaded shard state: {e:?}",
            );
        }
    };

    remove_file(state_file).await;
    remove_file(meta_file).await;
    for prefix in prefixes {
        let file = state_file.with_extension(format!("part_{prefix:016x}"));
        remove_file(file.as_path()).await;
    }
}

#[cfg(test)]
mod resource_tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tycho_storage::fs::Dir;

    use super::*;

    struct RejectFirstState(AtomicUsize);

    #[async_trait::async_trait]
    impl QueueStateHandler for RejectFirstState {
        async fn import_from_file(
            &self,
            _top_update: &OutMsgQueueUpdates,
            _file: File,
            _block_id: &BlockId,
        ) -> Result<()> {
            if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
                anyhow::bail!("invalid queue state")
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn invalid_queue_state_retries_with_peer_penalty() -> Result<()> {
        let handler = RejectFirstState(AtomicUsize::new(0));
        let bad_peer = Neighbour::new(PeerId([1; 32]), u32::MAX, &Duration::from_millis(100));
        let good_peer = Neighbour::new(PeerId([2; 32]), u32::MAX, &Duration::from_millis(100));
        let bad_score = bad_peer.get_stats().score;
        let top_update = OutMsgQueueUpdates {
            diff_hash: HashBytes::ZERO,
            tail_len: 0,
        };
        let block_id = BlockId {
            shard: ShardIdent::MASTERCHAIN,
            seqno: 1,
            root_hash: HashBytes::ZERO,
            file_hash: HashBytes::ZERO,
        };
        let file = tempfile::tempfile()?;
        let avoid = match import_queue_state_attempt(
            &handler,
            &top_update,
            file,
            &block_id,
            Some(&bad_peer),
        )
        .await
        {
            QueueStateImport::Retry(peer) => peer,
            QueueStateImport::Accepted => anyhow::bail!("bad peer was accepted"),
        };
        assert_eq!(avoid, Some(*bad_peer.peer_id()));
        assert!(bad_peer.get_stats().score < bad_score);
        assert!(persistent_state_retry_delay(0) > Duration::ZERO);
        assert!(persistent_state_retry_delay(usize::MAX) <= Duration::from_secs(2));

        assert!(matches!(
            import_queue_state_attempt(
                &handler,
                &top_update,
                tempfile::tempfile()?,
                &block_id,
                Some(&good_peer),
            )
            .await,
            QueueStateImport::Accepted
        ));
        assert_eq!(handler.0.load(Ordering::SeqCst), 2);
        Ok(())
    }

    #[test]
    fn key_block_retry_delay_remains_bounded_after_transient_failures() {
        let delays: Vec<_> = (1..=8).map(key_block_retry_delay).collect();
        assert_eq!(delays[0], Duration::from_secs(1));
        assert_eq!(delays[2], Duration::from_secs(4));
        assert_eq!(delays[5], Duration::from_secs(32));
        assert_eq!(delays[7], Duration::from_secs(32));
        assert_eq!(key_block_retry_delay(usize::MAX), Duration::from_secs(32));
    }

    #[test]
    fn proof_server_is_not_blamed_for_context_dependent_linkage_failure() {
        let skipped_key_block = KeyProofError::ContextDependent(anyhow::anyhow!(
            "previous key block does not match the proof"
        ));
        assert!(!skipped_key_block.is_intrinsic());
        let bad_proof = KeyProofError::Intrinsic(anyhow::anyhow!("invalid proof block hash"));
        assert!(bad_proof.is_intrinsic());
    }

    #[test]
    fn downloaded_bundle_size_is_aggregate_and_uses_actual_file_lengths() -> Result<()> {
        const LIMIT: u64 = 1024;
        let temp = tempfile::tempdir()?;
        let dir = Dir::new(temp.path())?;
        let mut main = dir.file("state");
        let main_file = main.write(true).create(true).open()?;
        main_file.set_len(LIMIT / 2)?;

        let prefix = 0x2000000000000000;
        let meta = PersistentStateMeta::new(1, vec![prefix]);
        let mut part = main.with_extension(format!("part_{prefix:016x}"));
        let part_file = part.write(true).create(true).open()?;
        part_file.set_len(LIMIT / 2)?;

        assert_eq!(
            downloaded_persistent_state_bundle_size(&main, &meta, LIMIT)?,
            LIMIT
        );
        part_file.set_len(LIMIT / 2 + 1)?;
        assert!(downloaded_persistent_state_bundle_size(&main, &meta, LIMIT).is_err());
        Ok(())
    }
}

struct DownloadedPersistentStateBundle {
    main: FileBuilder,
    parts: Vec<(u64, FileBuilder)>,
    split_depth: u8,
    source: Option<Neighbour>,
}

async fn download_block_proof_task(
    storage: CoreStorage,
    rpc_client: BlockchainRpcClient,
    block_id: BlockId,
) -> Option<(BlockProofStuffAug, Option<QueryResponseHandle>)> {
    let block_storage = storage.block_storage();
    let block_handle_storage = storage.block_handle_storage();

    // Check whether block proof is already stored locally
    if let Some(handle) = block_handle_storage.load_handle(&block_id)
        && let Ok(proof) = block_storage.load_block_proof(&handle).await
    {
        return Some((WithArchiveData::loaded(proof), None));
    }

    for _ in 0..MAX_KEY_BLOCK_PROOF_RETRIES {
        let res = rpc_client.get_key_block_proof(&block_id).await;

        match res {
            Ok(res) => 'validate: {
                let (handle, data) = res.split();
                let KeyBlockProof::Found { proof: data } = data else {
                    tracing::debug!(%block_id, "block proof not found");
                    handle.ignore();
                    break 'validate;
                };

                match BlockProofStuff::deserialize(&block_id, &data) {
                    Ok(proof) => {
                        return Some((WithArchiveData::new(proof, data), Some(handle)));
                    }
                    Err(e) => {
                        tracing::error!(%block_id, "failed to deserialize block proof: {e:?}");
                        handle.reject().punish(PunishReason::Malicious);
                    }
                }
            }
            Err(e) => {
                tracing::warn!(%block_id, "failed to download block proof: {e:?}");
            }
        }

        // TODO: Backoff
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    None
}

fn make_shard_state(global_id: i32, shard_ident: ShardIdent, now: u32) -> Result<(BlockId, Bytes)> {
    let state = ShardStateUnsplit {
        global_id,
        shard_ident,
        gen_utime: now,
        min_ref_mc_seqno: u32::MAX,
        ..Default::default()
    };

    let root = CellBuilder::build_from(&state)?;
    let root_hash = *root.repr_hash();
    let boc = Boc::encode(root);
    let file_hash = Boc::file_hash_blake(&boc);

    let block_id = BlockId {
        shard: state.shard_ident,
        seqno: state.seqno,
        root_hash,
        file_hash,
    };

    Ok((block_id, Bytes::from(boc)))
}

#[derive(Clone)]
enum InitBlock {
    ZeroState {
        handle: Arc<BlockHandle>,
        state: Arc<ShardStateStuff>,
    },
    KeyBlock {
        handle: Arc<BlockHandle>,
        proof: Box<BlockProofStuff>,
    },
}

impl InitBlock {
    fn handle(&self) -> &Arc<BlockHandle> {
        match self {
            Self::KeyBlock { handle, .. } | Self::ZeroState { handle, .. } => handle,
        }
    }

    fn check_next_proof(
        &self,
        next_proof: &BlockProofStuff,
    ) -> Result<NewBlockMeta, KeyProofError> {
        let (virt_block, virt_block_info) = next_proof
            .pre_check_block_proof()
            .context("Failed to pre check block proof")
            .map_err(KeyProofError::Intrinsic)?;

        if !virt_block_info.key_block {
            return Err(KeyProofError::Intrinsic(anyhow::anyhow!(
                "expected a key block proof"
            )));
        }

        let res = NewBlockMeta {
            is_key_block: virt_block_info.key_block,
            gen_utime: virt_block_info.gen_utime,
            ref_by_mc_seqno: next_proof.proof().proof_for.seqno,
        };

        match self {
            // Check block proof with zero state
            InitBlock::ZeroState { state, .. } => tycho_block_util::block::check_with_master_state(
                next_proof,
                state,
                &virt_block,
                &virt_block_info,
            ),
            // Check block proof with previous key block
            InitBlock::KeyBlock { proof, .. } => {
                tycho_block_util::block::check_with_prev_key_block_proof(
                    next_proof,
                    proof,
                    &virt_block,
                    &virt_block_info,
                )
            }
        }
        .map(move |_| res)
        .map_err(KeyProofError::ContextDependent)
    }
}

#[derive(Debug)]
enum KeyProofError {
    Intrinsic(anyhow::Error),
    ContextDependent(anyhow::Error),
}

impl KeyProofError {
    fn is_intrinsic(&self) -> bool {
        matches!(self, Self::Intrinsic(_))
    }

    fn error(&self) -> &anyhow::Error {
        match self {
            Self::Intrinsic(error) | Self::ContextDependent(error) => error,
        }
    }
}

const MAX_EMPTY_PROOF_RETRIES: usize = 10;
const MAX_KEY_BLOCK_PROOF_RETRIES: usize = 10;
fn key_block_retry_delay(failures: usize) -> Duration {
    Duration::from_secs(1 << failures.saturating_sub(1).min(5))
}
const MAX_PERSISTENT_STATE_RETRIES: usize = 10;
fn persistent_state_retry_delay(attempt: usize) -> Duration {
    Duration::from_millis(100 << attempt.min(4))
}

fn punish_invalid_state(source: Option<&Neighbour>, error: &anyhow::Error) -> Option<PeerId> {
    let source = source?;
    tracing::warn!(peer_id = %source.peer_id(), ?error, "punishing invalid persistent state source");
    source.punish(PunishReason::Malicious);
    Some(*source.peer_id())
}

enum QueueStateImport {
    Accepted,
    Retry(Option<PeerId>),
}

async fn import_queue_state_attempt(
    handler: &dyn QueueStateHandler,
    top_update: &OutMsgQueueUpdates,
    file: File,
    block_id: &BlockId,
    source: Option<&Neighbour>,
) -> QueueStateImport {
    match handler.import_from_file(top_update, file, block_id).await {
        Ok(()) => QueueStateImport::Accepted,
        Err(e) => {
            tracing::warn!("rejected persistent queue state: {e:?}");
            QueueStateImport::Retry(punish_invalid_state(source, &e))
        }
    }
}
const MAX_ZEROSTATE_PROOF_RETRIES: usize = 10;
