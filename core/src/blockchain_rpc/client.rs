use std::io::Write;
use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use bytes::Bytes;
use bytesize::ByteSize;
use futures_util::stream::{FuturesUnordered, StreamExt};
use parking_lot::Mutex;
use scopeguard::ScopeGuard;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tycho_block_util::archive::ArchiveVerifier;
use tycho_network::{PublicOverlay, Request};
use tycho_types::models::BlockId;
use tycho_util::compression::ZstdDecompressStream;
use tycho_util::futures::JoinTask;
use tycho_util::serde_helpers;

use crate::overlay_client::{
    Error, Neighbour, NeighbourType, PublicOverlayClient, QueryResponse, QueryResponseHandle,
    RequestHistory,
};
use crate::proto::blockchain::*;
use crate::proto::overlay::BroadcastPrefix;
use crate::storage::{PersistentStateKind, validate_persistent_state_split_metadata};
use crate::util::downloader::{
    DownloadProgress, DownloaderError, DownloaderResponseHandle, download_and_decompress,
};

/// A listener for self-broadcasted messages.
///
/// NOTE: `async_trait` is used to add object safety to the trait.
#[async_trait::async_trait]
pub trait SelfBroadcastListener: Send + Sync + 'static {
    async fn handle_message(&self, message: Bytes);
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
#[non_exhaustive]
pub struct BlockchainRpcClientConfig {
    /// Timeout to broadcast external messages
    ///
    /// Default: 100 ms.
    #[serde(with = "serde_helpers::humantime")]
    pub min_broadcast_timeout: Duration,

    /// Minimum number of neighbours with `TooNew`
    /// response required to switch provider
    ///
    /// Default: 4.
    pub too_new_archive_threshold: usize,

    /// Number of retries to download blocks/archives
    ///
    /// Default: 10.
    pub download_retries: usize,

    /// Maximum decompressed size of block data retained in memory.
    ///
    /// Default: 128 MiB, above the upstream archive builder's stated ~100 MB block size.
    pub max_block_data_size: ByteSize,

    /// Maximum compressed size advertised for one block-data download.
    ///
    /// Default: 128 MiB, above the upstream archive builder's stated ~100 MB block size.
    pub max_block_download_size: ByteSize,

    /// Maximum compressed or decompressed size of a persistent-state download, including the
    /// aggregate decoded size of a split-state bundle during cold boot.
    ///
    /// Default: 64 GiB.
    pub max_persistent_state_download_size: ByteSize,

    /// Maximum compressed or decompressed size of one archive download.
    ///
    /// Default: 64 GiB.
    pub max_archive_download_size: ByteSize,

    /// Minimum average compressed stream rate before switching peers. Set to 0
    /// to disable the rate watchdog. Slow links below this rate may exhaust
    /// cold-boot retries. Default: 256 KiB/s after the grace period.
    pub min_stream_download_rate: ByteSize,

    /// Grace period before enforcing the minimum stream download rate.
    /// Default: 30 seconds.
    #[serde(with = "serde_helpers::humantime")]
    pub stream_download_grace: Duration,

    /// Capacity of per-request peer history.
    pub request_history_size: BlockchainRpcRequestHistorySize,
}

impl Default for BlockchainRpcClientConfig {
    fn default() -> Self {
        Self {
            min_broadcast_timeout: Duration::from_millis(100),
            too_new_archive_threshold: 4,
            download_retries: 10,
            max_block_data_size: ByteSize::mib(128),
            max_block_download_size: ByteSize::mib(128),
            max_persistent_state_download_size: ByteSize::gib(64),
            max_archive_download_size: ByteSize::gib(64),
            min_stream_download_rate: ByteSize::kib(256),
            stream_download_grace: Duration::from_secs(30),
            request_history_size: Default::default(),
        }
    }
}

macro_rules! define_request_history {
    (
        config: $size:ident,
        state: $state:ident,
        default: { $($name:ident = $default:expr,)*$(,)? }$(,)?
    ) => {
        #[derive(Debug, Clone, Serialize, Deserialize)]
        #[serde(default)]
        pub struct $size {
            $(pub $name: Option<usize>,)*
        }

        impl $size {
            pub fn build_history(&self) -> $state {
                $state {
                    $($name: self.$name.map(RequestHistory::with_capacity),)*
                }
            }
        }

        impl Default for $size {
            fn default() -> Self {
                Self {
                    $($name: $default,)*
                }
            }
        }

        pub struct $state {
            $(pub $name: Option<RequestHistory>,)*
        }
    };
}

define_request_history! {
    config: BlockchainRpcRequestHistorySize,
    state: BlockchainRpcRequestHistory,
    default: {
        get_block_full = Some(20),
        get_next_block_full = Some(20),
        get_key_block_proof = Some(20),
        get_zerostate_proof = Some(40),
        get_persistent_state_info = Some(40),
        get_archive_info = Some(20),
    },
}

pub struct BlockchainRpcClientBuilder<MandatoryFields = PublicOverlayClient> {
    config: BlockchainRpcClientConfig,
    mandatory_fields: MandatoryFields,
    broadcast_listener: Option<Box<dyn SelfBroadcastListener>>,
}

impl BlockchainRpcClientBuilder<PublicOverlayClient> {
    pub fn build(self) -> BlockchainRpcClient {
        let history = self.config.request_history_size.build_history();

        BlockchainRpcClient {
            inner: Arc::new(Inner {
                config: self.config,
                overlay_client: self.mandatory_fields,
                broadcast_listener: self.broadcast_listener,
                response_tracker: Mutex::new(
                    // 5 windows, 60 seconds each, 0.75 quantile
                    tycho_util::time::RollingP2Estimator::new_with_config(
                        0.75, // should be enough to filter most of the outliers
                        Duration::from_secs(60),
                        5,
                        tycho_util::time::RealClock,
                    )
                    .expect("correct quantile"),
                ),
                history,
            }),
        }
    }
}

impl BlockchainRpcClientBuilder<()> {
    pub fn with_public_overlay_client(
        self,
        client: PublicOverlayClient,
    ) -> BlockchainRpcClientBuilder<PublicOverlayClient> {
        BlockchainRpcClientBuilder {
            config: self.config,
            mandatory_fields: client,
            broadcast_listener: self.broadcast_listener,
        }
    }
}

impl<T> BlockchainRpcClientBuilder<T> {
    pub fn with_self_broadcast_listener(mut self, listener: impl SelfBroadcastListener) -> Self {
        self.broadcast_listener = Some(Box::new(listener));
        self
    }
}

impl<T> BlockchainRpcClientBuilder<T> {
    pub fn with_config(self, config: BlockchainRpcClientConfig) -> Self {
        Self { config, ..self }
    }
}

#[derive(Clone)]
#[repr(transparent)]
pub struct BlockchainRpcClient {
    inner: Arc<Inner>,
}

impl BlockchainRpcClient {
    pub fn builder() -> BlockchainRpcClientBuilder<()> {
        BlockchainRpcClientBuilder {
            config: Default::default(),
            mandatory_fields: (),
            broadcast_listener: None,
        }
    }

    pub fn overlay(&self) -> &PublicOverlay {
        self.inner.overlay_client.overlay()
    }

    pub fn overlay_client(&self) -> &PublicOverlayClient {
        &self.inner.overlay_client
    }

    // TODO: Add rate limiting
    /// Broadcasts a message to the current targets list and
    /// returns the number of peers the message was delivered to.
    pub async fn broadcast_external_message(&self, message: &[u8]) -> usize {
        struct ExternalMessage<'a> {
            data: &'a [u8],
        }

        impl tl_proto::TlWrite for ExternalMessage<'_> {
            type Repr = tl_proto::Boxed;

            fn max_size_hint(&self) -> usize {
                4 + MessageBroadcastRef { data: self.data }.max_size_hint()
            }

            fn write_to<P>(&self, packet: &mut P)
            where
                P: tl_proto::TlPacket,
            {
                packet.write_u32(BroadcastPrefix::TL_ID);
                MessageBroadcastRef { data: self.data }.write_to(packet);
            }
        }

        // Broadcast to yourself
        if let Some(l) = &self.inner.broadcast_listener {
            l.handle_message(Bytes::copy_from_slice(message)).await;
        }

        let client = &self.inner.overlay_client;

        let mut delivered_to = 0;

        let targets = client.get_broadcast_targets();
        let request = Request::from_tl(ExternalMessage { data: message });
        let mut futures = FuturesUnordered::new();

        // we wait for all the responses to come back but cap them at `broadcast_timeout_upper_bound`
        // all peers timeouts are calculated based on p90 of the previous responses time weighted average
        // This will make broadcast timeout to be adaptive based on the network conditions
        for validator in targets.as_ref() {
            let client = client.clone();
            let validator = validator.clone();
            let request = request.clone();
            let this = self.inner.clone();

            futures.push(JoinTask::new(async move {
                let start = Instant::now();
                let res = client.send_to_validator(validator, request).await;
                this.response_tracker
                    .lock()
                    .append(start.elapsed().as_millis() as i64);
                res
            }));
        }

        let timeout = self.compute_broadcast_timeout();
        tokio::time::timeout(timeout, async {
            // inner task timeout won't happen because outer task timeout is always <= inner task timeout
            while let Some(res) = futures.next().await {
                if let Err(e) = res {
                    tracing::warn!("failed to broadcast external message: {e}");
                } else {
                    delivered_to += 1;
                }
            }
        })
        .await
        .ok();

        if delivered_to == 0 {
            tracing::debug!("message was not delivered to any peer");
        }

        delivered_to
    }

    fn compute_broadcast_timeout(&self) -> Duration {
        let max_broadcast_timeout = std::cmp::max(
            self.inner.overlay_client.config().validators.send_timeout,
            self.inner.config.min_broadcast_timeout,
        );

        if let Some(prev_time) = self
            .inner
            .response_tracker
            .lock()
            .exponentially_weighted_average()
            .map(|x| Duration::from_millis(x as _))
        {
            metrics::gauge!("tycho_broadcast_timeout", "kind" => "calculated").set(prev_time);
            let value = prev_time.clamp(
                self.inner.config.min_broadcast_timeout,
                max_broadcast_timeout,
            );
            metrics::gauge!("tycho_broadcast_timeout", "kind" => "clamped").set(value);
            value
        } else {
            max_broadcast_timeout
        }
    }

    pub async fn get_next_key_block_ids(
        &self,
        block: &BlockId,
        max_size: u32,
    ) -> Result<QueryResponse<KeyBlockIds>, Error> {
        let client = &self.inner.overlay_client;
        let data = client
            .query::<_, KeyBlockIds>(
                &rpc::GetNextKeyBlockIds {
                    block_id: *block,
                    max_size,
                },
                None,
            )
            .await?;
        Ok(data)
    }

    #[tracing::instrument(skip_all, fields(
        block_id = %block.as_short_id(),
        requirement = ?requirement,
    ))]
    pub async fn get_block_full(
        &self,
        block: &BlockId,
        requirement: DataRequirement,
    ) -> Result<BlockDataFullWithNeighbour, Error> {
        let overlay_client = self.inner.overlay_client.clone();

        let history = self.inner.history.get_block_full.as_ref();
        let Some(neighbour) = overlay_client.neighbours().choose(history) else {
            return Err(Error::NoNeighbours);
        };

        let retries = self.inner.config.download_retries;
        let max_block_data_size = self.max_block_data_size()?;
        let max_block_download_size = self.block_download_limit()?;

        download_block_inner(
            Request::from_tl(rpc::GetBlockFull { block_id: *block }),
            overlay_client,
            neighbour,
            requirement,
            history,
            retries,
            max_block_data_size,
            max_block_download_size,
        )
        .await
    }

    pub async fn get_next_block_full(
        &self,
        prev_block: &BlockId,
        requirement: DataRequirement,
    ) -> Result<BlockDataFullWithNeighbour, Error> {
        let overlay_client = self.inner.overlay_client.clone();

        let history = self.inner.history.get_next_block_full.as_ref();
        let Some(neighbour) = overlay_client.neighbours().choose(history) else {
            return Err(Error::NoNeighbours);
        };

        let retries = self.inner.config.download_retries;
        let max_block_data_size = self.max_block_data_size()?;
        let max_block_download_size = self.block_download_limit()?;

        download_block_inner(
            Request::from_tl(rpc::GetNextBlockFull {
                prev_block_id: *prev_block,
            }),
            overlay_client,
            neighbour,
            requirement,
            history,
            retries,
            max_block_data_size,
            max_block_download_size,
        )
        .await
    }

    fn max_block_data_size(&self) -> Result<usize, Error> {
        usize::try_from(self.inner.config.max_block_data_size.as_u64()).map_err(|source| {
            Error::Internal(
                anyhow::Error::new(source)
                    .context("configured maximum block data size does not fit this platform"),
            )
        })
    }

    fn persistent_state_download_limit(&self) -> Result<NonZeroU64, Error> {
        configured_download_limit(
            &self.inner.config.max_persistent_state_download_size,
            "persistent state",
        )
    }

    pub(crate) fn persistent_state_size_limit(&self) -> u64 {
        self.inner
            .config
            .max_persistent_state_download_size
            .as_u64()
    }

    fn block_download_limit(&self) -> Result<NonZeroU64, Error> {
        configured_download_limit(&self.inner.config.max_block_download_size, "block")
    }

    fn archive_download_limit(&self) -> Result<NonZeroU64, Error> {
        configured_download_limit(&self.inner.config.max_archive_download_size, "archive")
    }

    fn download_progress(&self) -> Result<DownloadProgress, Error> {
        let rate = NonZeroU64::new(self.inner.config.min_stream_download_rate.as_u64());
        Ok(DownloadProgress {
            grace: self.inner.config.stream_download_grace,
            min_bytes_per_second: rate,
        })
    }

    pub async fn get_key_block_proof(
        &self,
        block_id: &BlockId,
    ) -> Result<QueryResponse<KeyBlockProof>, Error> {
        let client = &self.inner.overlay_client;

        let res = client
            .query::<_, KeyBlockProof>(
                &rpc::GetKeyBlockProof {
                    block_id: *block_id,
                },
                self.inner.history.get_key_block_proof.as_ref(),
            )
            .await?;

        Ok(res)
    }

    pub async fn get_zerostate_proof(&self) -> Result<QueryResponse<ZerostateProof>, Error> {
        let client = &self.inner.overlay_client;

        let res = client
            .query::<_, ZerostateProof>(
                &rpc::GetZerostateProof,
                self.inner.history.get_zerostate_proof.as_ref(),
            )
            .await?;

        Ok(res)
    }

    pub async fn get_persistent_state_info(
        &self,
        block_id: &BlockId,
    ) -> Result<QueryResponse<PersistentStateInfo>, Error> {
        let client = &self.inner.overlay_client;

        let res = client
            .query::<_, PersistentStateInfo>(
                &rpc::GetPersistentShardStateInfo {
                    block_id: *block_id,
                },
                self.inner.history.get_persistent_state_info.as_ref(),
            )
            .await?;

        Ok(res)
    }

    pub async fn find_persistent_state(
        &self,
        block_id: &BlockId,
        kind: PersistentStateKind,
    ) -> Result<PendingPersistentState, Error> {
        self.find_persistent_state_avoiding(block_id, kind, None)
            .await
    }

    pub async fn find_persistent_state_avoiding(
        &self,
        block_id: &BlockId,
        kind: PersistentStateKind,
        avoid_peer: Option<tycho_network::PeerId>,
    ) -> Result<PendingPersistentState, Error> {
        const NEIGHBOUR_COUNT: usize = 10;
        let max_download_size = self.persistent_state_download_limit()?;

        let history = self.inner.history.get_persistent_state_info.as_ref();

        // Get reliable neighbours with higher weight
        let candidates = if avoid_peer.is_some() {
            NEIGHBOUR_COUNT + 1
        } else {
            NEIGHBOUR_COUNT
        };
        let mut neighbours = self.overlay_client().neighbours().choose_multiple(
            candidates,
            NeighbourType::Reliable,
            history,
        );
        prefer_other_persistent_state_peers(&mut neighbours, avoid_peer, NEIGHBOUR_COUNT);

        let req = match kind {
            PersistentStateKind::Shard => Request::from_tl(rpc::GetPersistentShardStateInfo {
                block_id: *block_id,
            }),
            PersistentStateKind::Queue => Request::from_tl(rpc::GetPersistentQueueStateInfo {
                block_id: *block_id,
            }),
        };

        let mut futures = FuturesUnordered::new();
        for neighbour in neighbours {
            futures.push(self.overlay_client().query_raw::<PersistentStateInfo>(
                neighbour.clone(),
                req.clone(),
                history,
            ));
        }

        let mut err = None;
        while let Some(info) = futures.next().await {
            let (handle, info) = match info {
                Ok(res) => res.split(),
                Err(e) => {
                    err = Some(e);
                    continue;
                }
            };

            match info {
                PersistentStateInfo::Found { size, chunk_size } => {
                    if let Err(e) = validate_download_metadata(
                        self.overlay_client(),
                        size,
                        chunk_size,
                        max_download_size,
                    ) {
                        let neighbour = handle.reject();
                        tracing::warn!(
                            peer_id = %neighbour.peer_id(),
                            ?kind,
                            "rejected invalid persistent state chunk metadata: {e:?}",
                        );
                        err = Some(e);
                        continue;
                    }

                    let neighbour = handle.accept();
                    tracing::debug!(
                        peer_id = %neighbour.peer_id(),
                        state_size = size.get(),
                        state_chunk_size = chunk_size.get(),
                        ?kind,
                        "found persistent state",
                    );

                    return Ok(PendingPersistentState {
                        block_id: *block_id,
                        kind,
                        size,
                        chunk_size,
                        split_depth: 0,
                        parts: Vec::new(),
                        neighbour,
                    });
                }
                PersistentStateInfo::FoundWithParts {
                    size,
                    chunk_size,
                    split_depth,
                    parts,
                } => {
                    let split_depth = split_depth.get().try_into().unwrap_or(u8::MAX);

                    if let Err(e) = (|| {
                        validate_download_metadata(
                            self.overlay_client(),
                            size,
                            chunk_size,
                            max_download_size,
                        )
                        .map_err(anyhow::Error::from)?;
                        validate_download_total_size(
                            std::iter::once(size).chain(parts.iter().map(|part| part.size)),
                            max_download_size,
                        )
                        .map_err(anyhow::Error::from)?;
                        anyhow::ensure!(
                            kind == PersistentStateKind::Shard,
                            "only shard state can be split into parts"
                        );
                        validate_persistent_state_split_metadata(
                            block_id.shard,
                            split_depth,
                            parts.iter().map(|part| part.prefix),
                        )
                    })() {
                        let neighbour = handle.reject();
                        tracing::warn!(
                            peer_id = %neighbour.peer_id(),
                            ?kind,
                            "rejected invalid persistent state metadata: {e:?}",
                        );
                        if kind != PersistentStateKind::Shard
                            || validate_persistent_state_split_metadata(
                                block_id.shard,
                                split_depth,
                                parts.iter().map(|part| part.prefix),
                            )
                            .is_err()
                        {
                            neighbour.punish(crate::overlay_client::PunishReason::Malicious);
                        }
                        err = Some(Error::Internal(e));
                        continue;
                    }

                    let neighbour = handle.accept();
                    tracing::debug!(
                        peer_id = %neighbour.peer_id(),
                        state_size = size.get(),
                        state_chunk_size = chunk_size.get(),
                        state_split_depth = split_depth,
                        state_parts_count = parts.len(),
                        ?kind,
                        "found split persistent state",
                    );

                    let mut parts = parts
                        .into_iter()
                        .map(|part| PendingPersistentStatePart {
                            prefix: part.prefix,
                            size: part.size,
                        })
                        .collect::<Vec<_>>();
                    parts.sort_unstable_by_key(|item| item.prefix);

                    return Ok(PendingPersistentState {
                        block_id: *block_id,
                        kind,
                        size,
                        chunk_size,
                        split_depth,
                        parts,
                        neighbour,
                    });
                }
                PersistentStateInfo::NotFound => {
                    handle.ignore();
                }
            }
        }

        match err {
            None => Err(Error::NotFound),
            Some(err) => Err(err),
        }
    }

    #[tracing::instrument(skip_all, fields(
        peer_id = %state.neighbour.peer_id(),
        block_id = %state.block_id,
        kind = ?state.kind,
    ))]
    pub async fn download_persistent_state<W>(
        &self,
        state: PendingPersistentState,
        part_shard_prefix: Option<u64>,
        output: W,
    ) -> Result<W, Error>
    where
        W: Write + Send + 'static,
    {
        tracing::debug!("started");
        scopeguard::defer! {
            tracing::debug!("finished");
        }

        validate_download_chunk_size(self.overlay_client(), state.chunk_size)?;

        let block_id = state.block_id;
        let max_retries = self.inner.config.download_retries;
        let size = match part_shard_prefix {
            Some(prefix) => state
                .part(prefix)
                .map(|part| part.size)
                .ok_or(Error::NotFound)?,
            None => state.size,
        };
        let is_split = state.split_depth > 0;
        let max_download_size = self.persistent_state_download_limit()?;
        validate_download_total_size(
            std::iter::once(state.size).chain(state.parts.iter().map(|part| part.size)),
            max_download_size,
        )?;

        let result = download_and_decompress(
            size,
            state.chunk_size,
            PARALLEL_REQUESTS,
            max_download_size,
            self.download_progress()?,
            output,
            |offset| {
                tracing::debug!("downloading persistent state chunk");

                let req = match state.kind {
                    PersistentStateKind::Shard => {
                        if let Some(prefix) = part_shard_prefix {
                            Request::from_tl(rpc::GetPersistentShardStatePartChunk {
                                block_id,
                                prefix,
                                offset,
                            })
                        } else if is_split {
                            Request::from_tl(rpc::GetPersistentShardStateRootChunk {
                                block_id,
                                offset,
                            })
                        } else {
                            Request::from_tl(rpc::GetPersistentShardStateChunk { block_id, offset })
                        }
                    }
                    PersistentStateKind::Queue => {
                        Request::from_tl(rpc::GetPersistentQueueStateChunk { block_id, offset })
                    }
                };
                download_with_retries(
                    req,
                    self.overlay_client().clone(),
                    state.neighbour.clone(),
                    max_retries,
                    "persistent state chunk",
                )
            },
            |output, chunk| {
                output.write_all(chunk)?;
                Ok(())
            },
            |mut output| {
                output.flush()?;
                Ok(output)
            },
        )
        .await;
        if matches!(&result, Err(DownloaderError::SlowDownload)) {
            state
                .neighbour
                .punish(crate::overlay_client::PunishReason::Slow);
        }
        result.map_err(map_downloader_error)
    }

    pub async fn find_archive(&self, mc_seqno: u32) -> Result<PendingArchiveResponse, Error> {
        const NEIGHBOUR_COUNT: usize = 10;
        let max_download_size = self.archive_download_limit()?;

        // Get reliable neighbours with higher weight
        let history = self.inner.history.get_archive_info.as_ref();
        let neighbours = self.overlay_client().neighbours().choose_multiple(
            NEIGHBOUR_COUNT,
            NeighbourType::Reliable,
            history,
        );

        // Find a neighbour which has the requested archive
        let pending_archive = 'info: {
            let req = Request::from_tl(rpc::GetArchiveInfo { mc_seqno });

            // Number of ArchiveInfo::TooNew responses
            let mut new_archive_count = 0usize;

            let mut futures = FuturesUnordered::new();
            for neighbour in neighbours {
                futures.push(
                    self.overlay_client()
                        .query_raw(neighbour, req.clone(), history),
                );
            }

            let mut err = None;
            while let Some(info) = futures.next().await {
                let (handle, info) = match info {
                    Ok(res) => res.split(),
                    Err(e) => {
                        err = Some(e);
                        continue;
                    }
                };

                match info {
                    ArchiveInfo::Found {
                        id,
                        size,
                        chunk_size,
                    } => {
                        if let Err(e) = validate_download_metadata(
                            self.overlay_client(),
                            size,
                            chunk_size,
                            max_download_size,
                        ) {
                            let neighbour = handle.reject();
                            tracing::warn!(
                                peer_id = %neighbour.peer_id(),
                                "rejected invalid archive chunk metadata: {e:?}",
                            );
                            err = Some(e);
                            continue;
                        }

                        break 'info PendingArchive {
                            id,
                            size,
                            chunk_size,
                            neighbour: handle.accept(),
                        };
                    }
                    ArchiveInfo::TooNew => {
                        new_archive_count += 1;

                        handle.ignore();
                    }
                    ArchiveInfo::NotFound => {
                        handle.ignore();
                    }
                }
            }

            // Stop using archives if enough neighbors responded TooNew
            if new_archive_count >= self.inner.config.too_new_archive_threshold {
                return Ok(PendingArchiveResponse::TooNew);
            }

            return match err {
                None => Err(Error::NotFound),
                Some(err) => Err(err),
            };
        };

        tracing::info!(
            peer_id = %pending_archive.neighbour.peer_id(),
            archive_id = pending_archive.id,
            archive_size = %ByteSize(pending_archive.size.get()),
            archuve_chunk_size = %ByteSize(pending_archive.chunk_size.get() as _),
            "found archive",
        );
        Ok(PendingArchiveResponse::Found(pending_archive))
    }

    #[tracing::instrument(skip_all, fields(
        peer_id = %archive.neighbour.peer_id(),
        archive_id = archive.id,
    ))]
    pub async fn download_archive<W>(&self, archive: PendingArchive, output: W) -> Result<W, Error>
    where
        W: Write + Send + 'static,
    {
        use futures_util::FutureExt;

        tracing::debug!("started");
        scopeguard::defer! {
            tracing::debug!("finished");
        }

        validate_download_chunk_size(self.overlay_client(), archive.chunk_size)?;
        let max_download_size = self.archive_download_limit()?;
        validate_download_size(archive.size, max_download_size)?;

        let retries = self.inner.config.download_retries;

        let result = download_and_decompress(
            archive.size,
            archive.chunk_size,
            PARALLEL_REQUESTS,
            max_download_size,
            self.download_progress()?,
            (output, ArchiveVerifier::default()),
            |offset| {
                let archive_id = archive.id;
                let neighbour = archive.neighbour.clone();
                let overlay_client = self.overlay_client().clone();

                let started_at = Instant::now();

                tracing::debug!(archive_id, offset, "downloading archive chunk");
                download_with_retries(
                    Request::from_tl(rpc::GetArchiveChunk { archive_id, offset }),
                    overlay_client,
                    neighbour,
                    retries,
                    "archive chunk",
                )
                .map(move |res| {
                    tracing::info!(
                        archive_id,
                        offset,
                        elapsed = %humantime::format_duration(started_at.elapsed()),
                        "downloaded archive chunk",
                    );
                    res
                })
            },
            |(output, verifier), chunk| {
                verifier.write_verify(chunk)?;
                output.write_all(chunk)?;
                Ok(())
            },
            |(mut output, verifier)| {
                verifier.final_check()?;
                output.flush()?;
                Ok(output)
            },
        )
        .await;
        if matches!(&result, Err(DownloaderError::SlowDownload)) {
            archive
                .neighbour
                .punish(crate::overlay_client::PunishReason::Slow);
        }
        result.map_err(map_downloader_error)
    }
}

struct Inner {
    config: BlockchainRpcClientConfig,
    overlay_client: PublicOverlayClient,
    broadcast_listener: Option<Box<dyn SelfBroadcastListener>>,
    response_tracker: Mutex<tycho_util::time::RollingP2Estimator>,
    history: BlockchainRpcRequestHistory,
}

pub enum PendingArchiveResponse {
    Found(PendingArchive),
    TooNew,
}

#[derive(Clone)]
pub struct PendingArchive {
    pub id: u64,
    pub size: NonZeroU64,
    pub chunk_size: NonZeroU32,
    pub neighbour: Neighbour,
}

#[derive(Clone)]
pub struct PendingPersistentState {
    pub block_id: BlockId,
    pub kind: PersistentStateKind,
    pub size: NonZeroU64,
    pub chunk_size: NonZeroU32,
    pub split_depth: u8,
    pub parts: Vec<PendingPersistentStatePart>,
    pub neighbour: Neighbour,
}

impl PendingPersistentState {
    pub fn part(&self, prefix: u64) -> Option<&PendingPersistentStatePart> {
        let index = self
            .parts
            .binary_search_by_key(&prefix, |part| part.prefix)
            .ok()?;
        Some(&self.parts[index])
    }
}

#[derive(Clone)]
pub struct PendingPersistentStatePart {
    pub prefix: u64,
    pub size: NonZeroU64,
}

pub struct BlockDataFull {
    pub block_id: BlockId,
    pub block_data: Bytes,
    pub proof_data: Bytes,
    pub queue_diff_data: Bytes,
}

pub struct BlockDataFullWithNeighbour {
    pub data: Option<BlockDataFull>,
    pub neighbour: Neighbour,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DataRequirement {
    /// Data is not required to be present on the neighbour (mostly for polling).
    ///
    /// NOTE: Node will not be punished if the data is not present.
    Optional,
    /// We assume that the node has the data, but it's not required.
    ///
    /// NOTE: Node will be punished as [`PunishReason::Dumb`] if the data is not present.
    Expected,
    /// Data must be present on the requested neighbour.
    ///
    /// NOTE: Node will be punished as [`PunishReason::Malicious`] if the data is not present.
    Required,
}

#[expect(
    clippy::too_many_arguments,
    reason = "request and size limits stay explicit"
)]
async fn download_block_inner(
    req: Request,
    overlay_client: PublicOverlayClient,
    neighbour: Neighbour,
    requirement: DataRequirement,
    history: Option<&RequestHistory>,
    retries: usize,
    max_block_data_size: usize,
    max_block_download_size: NonZeroU64,
) -> Result<BlockDataFullWithNeighbour, Error> {
    let response = overlay_client
        .query_raw::<BlockFull>(neighbour.clone(), req, history)
        .await?;

    let (mut handle, block_full) = response.split();

    let BlockFull::Found {
        block_id,
        block: block_data,
        proof: proof_data,
        queue_diff: queue_diff_data,
    } = block_full
    else {
        handle.attach_history(history.cloned());
        match requirement {
            DataRequirement::Optional => {
                handle.ignore();
            }
            DataRequirement::Expected => {
                handle.reject();
            }
            DataRequirement::Required => {
                neighbour.punish(crate::overlay_client::PunishReason::Malicious);
            }
        }

        return Ok(BlockDataFullWithNeighbour {
            data: None,
            neighbour,
        });
    };

    if let Some(history) = history {
        history.got_response(handle.neighbour().peer_id(), true);
    }

    const PARALLEL_REQUESTS: usize = 10;

    let target_size = block_data.size.get();
    let chunk_size = block_data.chunk_size.get();
    let block_data_size = block_data.data.len() as u32;

    if target_size as u64 > max_block_download_size.get() {
        handle.reject();
        return Err(Error::Internal(anyhow::anyhow!(
            "declared block download size exceeds configured limit: {target_size} > {}",
            max_block_download_size.get()
        )));
    }

    if block_data_size > target_size || block_data_size > chunk_size {
        return Err(Error::Internal(anyhow::anyhow!("invalid first chunk")));
    }

    if let Err(error) = validate_download_chunk_size(&overlay_client, block_data.chunk_size) {
        handle.reject();
        return Err(error);
    }

    let (chunks_tx, mut chunks_rx) =
        mpsc::channel::<(QueryResponseHandle, Bytes)>(PARALLEL_REQUESTS);

    let span = tracing::Span::current();
    let processing_task = tokio::task::spawn_blocking(move || {
        let _span = span.enter();

        const OUTPUT_CHUNK_SIZE: usize = 1024 * 1024;

        let mut zstd_decoder = ZstdDecompressStream::new_bounded(OUTPUT_CHUNK_SIZE)?;

        // Buffer for decompressed data
        let mut decompressed = Vec::new();

        // Decompress chunk
        decode_block_chunk(
            &mut zstd_decoder,
            block_data.data.as_ref(),
            &mut decompressed,
            max_block_data_size,
        )?;

        // Receive and process chunks
        let mut downloaded = block_data.data.len() as u32;
        while let Some((h, chunk)) = chunks_rx.blocking_recv() {
            let guard = scopeguard::guard(h, |handle| {
                handle.reject();
            });

            anyhow::ensure!(chunk.len() <= chunk_size as usize, "received invalid chunk");

            downloaded = downloaded
                .checked_add(chunk.len() as u32)
                .ok_or_else(|| anyhow::anyhow!("downloaded block size overflow"))?;
            tracing::debug!(
                downloaded = %bytesize::ByteSize::b(downloaded as _),
                "got block data chunk"
            );

            anyhow::ensure!(downloaded <= target_size, "received too many chunks");

            // Decompress chunk
            decode_block_chunk(
                &mut zstd_decoder,
                chunk.as_ref(),
                &mut decompressed,
                max_block_data_size,
            )?;

            ScopeGuard::into_inner(guard).accept(); // defuse the guard
        }

        anyhow::ensure!(
            target_size == downloaded,
            "block size mismatch (target size: {target_size}; downloaded: {downloaded})",
        );
        zstd_decoder.finish()?;

        Ok(decompressed)
    });

    let stream = futures_util::stream::iter((chunk_size..target_size).step_by(chunk_size as usize))
        .map(|offset| {
            let neighbour = neighbour.clone();
            let overlay_client = overlay_client.clone();

            tracing::debug!(%block_id, offset, "downloading block data chunk");
            JoinTask::new(download_with_retries(
                Request::from_tl(rpc::GetBlockDataChunk { block_id, offset }),
                overlay_client,
                neighbour,
                retries,
                "block data chunk",
            ))
        })
        .buffered(PARALLEL_REQUESTS);

    let mut stream = std::pin::pin!(stream);
    while let Some(result) = stream.next().await {
        let chunk = match result {
            Ok(chunk) => chunk,
            Err(error) => {
                drop(chunks_tx);
                let _ = processing_task.await;
                handle.reject();
                return Err(error);
            }
        };
        if chunks_tx.send(chunk).await.is_err() {
            break;
        }
    }

    drop(chunks_tx);

    let processing_result = match processing_task.await {
        Ok(result) => result,
        Err(_error) => {
            handle.reject();
            return Err(Error::Internal(anyhow::anyhow!(
                "block download processing task panicked"
            )));
        }
    };

    let block_data = match processing_result {
        Ok(data) => Bytes::from(data),
        Err(error) => {
            handle.reject();
            return Err(Error::Internal(error));
        }
    };

    handle.accept();

    Ok(BlockDataFullWithNeighbour {
        data: Some(BlockDataFull {
            block_id,
            block_data,
            proof_data,
            queue_diff_data,
        }),
        neighbour: neighbour.clone(),
    })
}

async fn download_with_retries(
    req: Request,
    overlay_client: PublicOverlayClient,
    neighbour: Neighbour,
    max_retries: usize,
    name: &'static str,
) -> Result<(QueryResponseHandle, Bytes), Error> {
    let mut retries = 0;
    loop {
        match overlay_client
            .query_raw::<Data>(neighbour.clone(), req.clone(), None)
            .await
        {
            Ok(r) => {
                let (h, res) = r.split();
                return Ok((h, res.data));
            }
            Err(e) => {
                tracing::error!("failed to download {name}: {e:?}");
                retries += 1;
                if retries >= max_retries || !neighbour.is_reliable() {
                    return Err(e);
                }

                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

impl DownloaderResponseHandle for QueryResponseHandle {
    fn accept(self) {
        QueryResponseHandle::accept(self);
    }

    fn reject(self) {
        QueryResponseHandle::reject(self);
    }
}

fn map_downloader_error(e: DownloaderError<Error>) -> Error {
    match e {
        DownloaderError::DownloadFailed(e) => e,
        e => Error::Internal(e.into()),
    }
}

fn decode_block_chunk(
    decoder: &mut ZstdDecompressStream<'_>,
    compressed: &[u8],
    decompressed: &mut Vec<u8>,
    max_block_data_size: usize,
) -> Result<()> {
    let result = decoder.write_chunks(compressed, |output| {
        let new_len = decompressed.len().saturating_add(output.len());
        if new_len > max_block_data_size {
            return std::ops::ControlFlow::Break(
                BlockDataSizeLimitExceeded {
                    size: new_len,
                    limit: max_block_data_size,
                }
                .into(),
            );
        }

        decompressed.extend_from_slice(output);
        std::ops::ControlFlow::Continue(())
    })?;

    match result {
        std::ops::ControlFlow::Continue(()) => Ok(()),
        std::ops::ControlFlow::Break(error) => Err(error),
    }
}

#[derive(Debug, thiserror::Error)]
#[error("decompressed block data exceeds configured limit: {size} > {limit}")]
struct BlockDataSizeLimitExceeded {
    size: usize,
    limit: usize,
}

fn configured_download_limit(limit: &ByteSize, name: &'static str) -> Result<NonZeroU64, Error> {
    NonZeroU64::new(limit.as_u64()).ok_or_else(|| {
        Error::Internal(anyhow::anyhow!(
            "configured maximum {name} download size must be non-zero"
        ))
    })
}

fn validate_download_size(size: NonZeroU64, limit: NonZeroU64) -> Result<(), Error> {
    if size > limit {
        return Err(Error::Internal(anyhow::anyhow!(
            "declared download size exceeds configured limit: {} > {}",
            size.get(),
            limit.get(),
        )));
    }
    Ok(())
}

fn validate_download_total_size(
    sizes: impl IntoIterator<Item = NonZeroU64>,
    limit: NonZeroU64,
) -> Result<(), Error> {
    let mut total = 0u64;
    for size in sizes {
        total = total.checked_add(size.get()).ok_or_else(|| {
            Error::Internal(anyhow::anyhow!("declared aggregate download size overflow"))
        })?;
        if total > limit.get() {
            return Err(Error::Internal(anyhow::anyhow!(
                "declared aggregate download size exceeds configured limit: {} > {}",
                total,
                limit.get(),
            )));
        }
    }
    Ok(())
}

fn validate_download_metadata(
    overlay_client: &PublicOverlayClient,
    size: NonZeroU64,
    chunk_size: NonZeroU32,
    limit: NonZeroU64,
) -> Result<(), Error> {
    validate_download_chunk_size(overlay_client, chunk_size)?;
    const MIN_MULTI_CHUNK_SIZE: u32 = 64 * 1024;
    if size.get() > chunk_size.get() as u64 && chunk_size.get() < MIN_MULTI_CHUNK_SIZE {
        return Err(Error::Internal(anyhow::anyhow!(
            "stream chunk size is too small: {} < {MIN_MULTI_CHUNK_SIZE}",
            chunk_size.get()
        )));
    }
    validate_download_size(size, limit)
}

fn prefer_other_persistent_state_peers(
    neighbours: &mut Vec<Neighbour>,
    avoid_peer: Option<tycho_network::PeerId>,
    limit: usize,
) {
    if let Some(avoid_peer) = avoid_peer
        && neighbours
            .iter()
            .any(|neighbour| neighbour.peer_id() != avoid_peer)
    {
        neighbours.retain(|neighbour| neighbour.peer_id() != avoid_peer);
    }
    neighbours.truncate(limit);
}

fn validate_download_chunk_size(
    overlay_client: &PublicOverlayClient,
    chunk_size: NonZeroU32,
) -> Result<(), Error> {
    let chunk_size = chunk_size.get() as usize;
    let max_frame_size = overlay_client.network().max_frame_size();
    if chunk_size > max_frame_size {
        return Err(Error::Internal(anyhow::anyhow!(
            "download chunk size exceeds network frame limit: {chunk_size} > {max_frame_size}"
        )));
    }
    Ok(())
}

// TODO: Move info config?
const PARALLEL_REQUESTS: NonZeroUsize = NonZeroUsize::new(10).unwrap();

#[cfg(test)]
mod tests {
    use rand::prelude::StdRng;
    use rand::{RngCore, SeedableRng};
    use tycho_network::PeerId;
    use tycho_util::compression::zstd_compress;

    use super::*;

    #[test]
    fn persistent_state_retry_prefers_another_peer() {
        let bad = Neighbour::new(PeerId([1; 32]), u32::MAX, &Duration::from_millis(100));
        let good = Neighbour::new(PeerId([2; 32]), u32::MAX, &Duration::from_millis(100));
        let mut neighbours = vec![bad.clone(), good.clone()];
        prefer_other_persistent_state_peers(&mut neighbours, Some(*bad.peer_id()), 10);
        assert_eq!(neighbours.len(), 1);
        assert_eq!(neighbours[0].peer_id(), good.peer_id());

        let mut only_bad = vec![bad.clone()];
        prefer_other_persistent_state_peers(&mut only_bad, Some(*bad.peer_id()), 10);
        assert_eq!(only_bad.len(), 1);
    }

    #[derive(Debug, thiserror::Error)]
    #[error("stub")]
    struct StubError;

    #[tokio::test]
    async fn download_compressed_works() -> Result<()> {
        let neighbour = Neighbour::new(PeerId([0; 32]), u32::MAX, &Duration::from_millis(100));

        let mut original_data = vec![0u8; 1 << 20]; // 1 MB of garbage
        rand::rng().fill_bytes(&mut original_data);

        let mut compressed_data = Vec::new();
        zstd_compress(&original_data, &mut compressed_data, 9);
        let compressed_data = Bytes::from(compressed_data);

        assert_ne!(compressed_data, original_data);

        const CHUNK_SIZE: usize = 128;

        let received = download_and_decompress(
            NonZeroU64::new(compressed_data.len() as _).unwrap(),
            NonZeroU32::new(CHUNK_SIZE as _).unwrap(),
            PARALLEL_REQUESTS,
            NonZeroU64::new(64 * 1024 * 1024).unwrap(),
            DownloadProgress::default(),
            Vec::new(),
            |offset| {
                assert_eq!(offset % CHUNK_SIZE as u64, 0);
                assert!(offset < compressed_data.len() as u64);
                let from = offset as usize;
                let to = std::cmp::min(from + CHUNK_SIZE, compressed_data.len());
                let chunk = compressed_data.slice(from..to);
                let handle = QueryResponseHandle::with_roundtrip_ms(neighbour.clone(), 100, None);
                futures_util::future::ready(Ok::<_, StubError>((handle, chunk)))
            },
            |result, chunk| {
                result.extend_from_slice(chunk);
                Ok(())
            },
            Ok,
        )
        .await?;
        assert_eq!(received, original_data);

        Ok(())
    }

    #[tokio::test]
    async fn download_compressed_with_prefix_is_chunk_independent() -> Result<()> {
        let neighbour = Neighbour::new(PeerId([0; 32]), u32::MAX, &Duration::from_millis(100));

        // Keep the compressible prefix above the old 64 MiB prefix allowance. Decoding must not
        // depend on network chunking.
        let mut original_data = vec![0u8; 66 * 1024 * 1024];
        let mut random_tail = vec![0u8; 16 * 1024 * 1024];
        StdRng::seed_from_u64(43).fill_bytes(&mut random_tail);
        original_data.extend_from_slice(&random_tail);

        let mut compressed_data = Vec::new();
        zstd_compress(&original_data, &mut compressed_data, 3);
        assert!(original_data.len() < compressed_data.len() * 10);
        let compressed_data = Bytes::from(compressed_data);

        for chunk_size in [128 * 1024, 1024 * 1024] {
            let received = download_and_decompress(
                NonZeroU64::new(compressed_data.len() as _).unwrap(),
                NonZeroU32::new(chunk_size).unwrap(),
                PARALLEL_REQUESTS,
                NonZeroU64::new(128 * 1024 * 1024).unwrap(),
                DownloadProgress::default(),
                Vec::new(),
                |offset| {
                    let from = offset as usize;
                    let to = std::cmp::min(from + chunk_size as usize, compressed_data.len());
                    let chunk = compressed_data.slice(from..to);
                    let handle =
                        QueryResponseHandle::with_roundtrip_ms(neighbour.clone(), 100, None);
                    futures_util::future::ready(Ok::<_, StubError>((handle, chunk)))
                },
                |result, chunk| {
                    result.extend_from_slice(chunk);
                    Ok(())
                },
                Ok,
            )
            .await?;

            assert_eq!(received, original_data);
        }
        Ok(())
    }

    #[tokio::test]
    async fn download_rejects_declared_size_above_absolute_limit_before_requests() -> Result<()> {
        let neighbour = Neighbour::new(PeerId([0; 32]), u32::MAX, &Duration::from_millis(100));
        let result = download_and_decompress(
            NonZeroU64::new(2).unwrap(),
            NonZeroU32::new(1).unwrap(),
            PARALLEL_REQUESTS,
            NonZeroU64::new(1).unwrap(),
            DownloadProgress::default(),
            Vec::<u8>::new(),
            |_offset| {
                let handle = QueryResponseHandle::with_roundtrip_ms(neighbour.clone(), 100, None);
                futures_util::future::ready(Ok::<_, StubError>((handle, Bytes::new())))
            },
            |_result, _chunk| Ok(()),
            Ok,
        )
        .await;

        assert!(matches!(
            result,
            Err(DownloaderError::DeclaredSizeLimitExceeded {
                target_size: 2,
                limit: 1,
            })
        ));
        Ok(())
    }

    #[test]
    fn download_rejects_aggregate_split_state_size_above_absolute_limit() {
        let result = validate_download_total_size(
            [
                NonZeroU64::new(40).unwrap(),
                NonZeroU64::new(30).unwrap(),
                NonZeroU64::new(31).unwrap(),
            ],
            NonZeroU64::new(100).unwrap(),
        );
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn download_compressed_accepts_above_tenfold_expansion() -> Result<()> {
        let neighbour = Neighbour::new(PeerId([0; 32]), u32::MAX, &Duration::from_millis(100));
        let original_data = vec![0u8; 2 * 1024 * 1024];
        let mut compressed_data = Vec::new();
        zstd_compress(&original_data, &mut compressed_data, 3);
        assert!(original_data.len() > compressed_data.len() * 10);
        let compressed_data = Bytes::from(compressed_data);

        const CHUNK_SIZE: usize = 128 * 1024;
        let received = download_and_decompress(
            NonZeroU64::new(compressed_data.len() as _).unwrap(),
            NonZeroU32::new(CHUNK_SIZE as _).unwrap(),
            PARALLEL_REQUESTS,
            NonZeroU64::new(3 * 1024 * 1024).unwrap(),
            DownloadProgress::default(),
            Vec::new(),
            |offset| {
                let from = offset as usize;
                let to = std::cmp::min(from + CHUNK_SIZE, compressed_data.len());
                let chunk = compressed_data.slice(from..to);
                let handle = QueryResponseHandle::with_roundtrip_ms(neighbour.clone(), 100, None);
                futures_util::future::ready(Ok::<_, StubError>((handle, chunk)))
            },
            |result, chunk| {
                result.extend_from_slice(chunk);
                Ok(())
            },
            Ok,
        )
        .await?;

        assert_eq!(received, original_data);
        Ok(())
    }

    #[tokio::test]
    async fn download_compressed_rejects_absolute_expansion_limit() -> Result<()> {
        let neighbour = Neighbour::new(PeerId([0; 32]), u32::MAX, &Duration::from_millis(100));
        let original_data = vec![0u8; 2 * 1024 * 1024];
        let mut compressed_data = Vec::new();
        zstd_compress(&original_data, &mut compressed_data, 3);
        let compressed_data = Bytes::from(compressed_data);

        const CHUNK_SIZE: usize = 128 * 1024;
        let result = download_and_decompress(
            NonZeroU64::new(compressed_data.len() as _).unwrap(),
            NonZeroU32::new(CHUNK_SIZE as _).unwrap(),
            PARALLEL_REQUESTS,
            NonZeroU64::new(1024 * 1024).unwrap(),
            DownloadProgress::default(),
            Vec::new(),
            |offset| {
                let from = offset as usize;
                let to = std::cmp::min(from + CHUNK_SIZE, compressed_data.len());
                let chunk = compressed_data.slice(from..to);
                let handle = QueryResponseHandle::with_roundtrip_ms(neighbour.clone(), 100, None);
                futures_util::future::ready(Ok::<_, StubError>((handle, chunk)))
            },
            |result, chunk| {
                result.extend_from_slice(chunk);
                Ok(())
            },
            Ok,
        )
        .await;

        assert!(matches!(
            result,
            Err(DownloaderError::DecompressionLimitExceeded { limit: 1048576, .. })
        ));
        Ok(())
    }
}
