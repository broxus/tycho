use std::num::{NonZeroU8, NonZeroU16};
use std::sync::OnceLock;

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use tycho_crypto::ed25519::{KeyPair, SecretKey};
use tycho_network::{OverlayId, PeerId};
use tycho_types::models::{ConsensusConfig, GenesisInfo};
use tycho_util::FastHashMap;

use crate::dag::Wave;
use crate::engine::ConsensusConfigExt;
use crate::models::{AnchorLink, Digest, Point, PointData, PointRole, Round, Through, UnixTime};

// replace with `ArcSwapOption` + copy on get() if need to change in runtime
static NODE_CONFIG: OnceLock<MempoolNodeConfig> = OnceLock::new();
pub struct NodeConfig;
impl NodeConfig {
    pub fn get() -> &'static MempoolNodeConfig {
        (NODE_CONFIG.get()).expect("mempool node config not initialized")
    }
}

/// values that can be changed in runtime via key block, private to crate
#[derive(Clone, Debug, PartialEq)]
pub struct MempoolConfig {
    pub consensus: ConsensusConfig,
    pub genesis_round: Round,
    pub genesis_digest: Digest,
    /// Estimated hard limit on serialized point size
    pub point_max_bytes: usize,
}

/// visible outside crate and used as DTO
#[derive(Clone, Debug)]
pub struct MempoolMergedConfig {
    pub genesis_info: GenesisInfo,
    pub conf: MempoolConfig,
    pub(crate) overlay_id: OverlayId,
}

impl MempoolMergedConfig {
    pub fn node_config(&self) -> &MempoolNodeConfig {
        _ = self;
        NodeConfig::get()
    }

    pub(crate) fn genesis_author(&self) -> PeerId {
        let key_pair = KeyPair::from(&SecretKey::from_bytes(self.overlay_id.0));
        key_pair.public_key.into()
    }

    pub(crate) fn genesis(&self) -> Point {
        genesis(self.genesis_info, self.overlay_id, &self.conf)
    }
}

#[derive(Debug, Clone)]
pub struct MempoolConfigBuilder {
    genesis_info: Option<GenesisInfo>,
    consensus_config: Option<ConsensusConfig>,
}

impl MempoolConfigBuilder {
    pub fn new(node_config: &MempoolNodeConfig) -> Self {
        if NODE_CONFIG.get_or_init(|| node_config.clone()) != node_config {
            tracing::error!(
                "mempool node config was not changed; using prev {:?} ignored new {:?}",
                NodeConfig::get(),
                node_config,
            );
        };
        Self {
            genesis_info: None,
            consensus_config: None,
        }
    }

    pub fn set_consensus_config(&mut self, consensus_config: &ConsensusConfig) -> Result<()> {
        consensus_config.validate()?;

        self.consensus_config = Some(consensus_config.clone());
        Ok(())
    }

    pub fn set_genesis(&mut self, info: GenesisInfo) {
        self.genesis_info = Some(info);
    }

    pub fn get_consensus_config(&self) -> Option<&ConsensusConfig> {
        self.consensus_config.as_ref()
    }

    pub fn get_genesis(&self) -> Option<GenesisInfo> {
        self.genesis_info
    }

    pub fn build(&self) -> Result<MempoolMergedConfig> {
        let genesis_info = *self
            .genesis_info
            .as_ref()
            .context("mempool genesis info for config is not known")?;

        let consensus = self
            .consensus_config
            .as_ref()
            .context("mempool consensus config is not known")?;

        let genesis_round = Wave::align_genesis(genesis_info.start_round);

        // reset types to u128 as it does not match fields in `ConsensusConfig`
        // and may be changed just to keep them handy, that must not affect hash
        let mut hasher = blake3::Hasher::new();
        // unaligned `genesis_info.start_round` is not used
        hasher.update(&(genesis_round.0 as u128).to_be_bytes());
        hasher.update(&(genesis_info.genesis_millis as u128).to_be_bytes());
        hasher.update(&(consensus.clock_skew_millis.get() as u128).to_be_bytes());
        hasher.update(&(consensus.payload_batch_bytes.get() as u128).to_be_bytes());
        hasher.update(&(consensus.sticky_anchors as u128).to_be_bytes());
        hasher.update(&(consensus.commit_history_rounds.get() as u128).to_be_bytes());
        hasher.update(&(consensus.deduplicate_rounds as u128).to_be_bytes());
        hasher.update(&(consensus.max_consensus_lag_rounds.get() as u128).to_be_bytes());
        hasher.update(&(consensus.download_peer_queries.get() as u128).to_be_bytes());
        hasher.update(&(consensus.sync_support_rounds.get() as u128).to_be_bytes());

        let overlay_id = OverlayId(hasher.finalize().into());

        let mut mempool_config = MempoolConfig {
            consensus: consensus.clone(),
            genesis_round,
            genesis_digest: Digest::ZERO, // temp
            point_max_bytes: Point::max_byte_size(consensus),
        };

        let genesis = genesis(genesis_info, overlay_id, &mempool_config);

        mempool_config.genesis_digest = *genesis.info().digest();

        Ok(MempoolMergedConfig {
            genesis_info,
            conf: mempool_config,
            overlay_id,
        })
    }
}

fn genesis(genesis_info: GenesisInfo, overlay_id: OverlayId, conf: &MempoolConfig) -> Point {
    let key_pair = KeyPair::from(&SecretKey::from_bytes(overlay_id.0));
    let author = PeerId::from(key_pair.public_key);
    let millis = UnixTime::from_millis(genesis_info.genesis_millis);
    Point::new(
        &key_pair,
        author,
        conf.genesis_round,
        Default::default(),
        PointData {
            includes: FastHashMap::from_iter([(author, Digest::ZERO)]),
            witness: Default::default(),
            evidence: Default::default(),
            anchor_proof: AnchorLink::Direct(Through::Includes(author)),
            anchor_trigger: AnchorLink::Direct(Through::Includes(author)),
            role: PointRole::Genesis,
            anchor_time: millis,
            time: millis,
        },
        conf,
    )
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct MempoolNodeConfig {
    /// `true` to truncate hashes, signatures and use non-standard format for large structs
    /// that may be more readable
    pub log_truncate_long_values: bool,

    /// `true` to export metrics on how the current node views every other's points,
    /// this is `NxN` amount of metrics (N labels from each of N nodes)
    pub emit_stats_metrics: bool,

    /// How often (in rounds) delete obsolete data and trigger rocksDB compaction.
    pub clean_db_period_rounds: NonZeroU16,

    /// amount of future [Round]s (beyond current [`Dag`](crate::dag::DagHead))
    /// that [`BroadcastFilter`](crate::intercom::BroadcastFilter) caches
    /// to extend [`Dag`](crate::engine::ConsensusConfigExt) without downloading points
    pub cache_future_broadcasts_rounds: u16,

    /// [`Tokio default upper limit`](tokio::runtime::Builder::max_blocking_threads) is 512.
    ///
    /// [`Tycho tread pool config`](tycho_util::cli::config::ThreadPoolConfig)
    /// does not have a corresponding parameter and does not change tokio's default value.
    pub max_blocking_tasks: NonZeroU16,

    /// Max simultaneous point search tasks fulfilling download request
    pub max_upload_tasks: NonZeroU8,

    /// Maximum point response bytes per second sent to one peer.
    pub upload_bytes_per_second: std::num::NonZeroU64,

    /// Limits amount of unique points being simultaneously downloaded from all peers.
    pub max_download_tasks: NonZeroU16,

    /// Each dag round has at least one weak reference to previous dag round;
    /// more links reduce [`std::sync::Weak::upgrade`] calls which results are immediately dropped
    pub weak_dag_round_links: NonZeroU8,

    /// Threads to use in a separate thread pool
    pub rayon_threads: NonZeroU8,
}

impl Default for MempoolNodeConfig {
    fn default() -> Self {
        Self {
            log_truncate_long_values: true,
            emit_stats_metrics: true,
            clean_db_period_rounds: 105.try_into().unwrap(),
            cache_future_broadcasts_rounds: 105,
            max_blocking_tasks: 250.try_into().unwrap(),
            max_upload_tasks: 50.try_into().unwrap(),
            upload_bytes_per_second: (2 * 1024 * 1024).try_into().unwrap(),
            max_download_tasks: 250.try_into().unwrap(),
            weak_dag_round_links: 7.try_into().unwrap(),
            rayon_threads: 4.try_into().unwrap(),
        }
    }
}
