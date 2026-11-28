use anyhow::{Context, Result, ensure};
use tycho_block_util::config::BlockchainConfigExt;
use tycho_consensus::prelude::ConsensusConfigExt;
use tycho_executor::ParsedConfig;
use tycho_types::models::BlockchainConfig;

/// The complete predicate used for config admission, genesis and initial boot.
pub fn validate_config_candidate(
    candidate: &BlockchainConfig,
    previous: Option<&BlockchainConfig>,
    block_unixtime: u32,
) -> Result<()> {
    match previous {
        Some(previous) => candidate.validate_params_after(previous)?,
        None => candidate.validate_params()?,
    }
    let parsed = ParsedConfig::parse(candidate.clone(), block_unixtime)
        .context("executor config parse failed")?;
    let consensus = candidate
        .get_consensus_config()
        .context("config param 29")?;
    consensus.validate().context("config param 29")?;
    ensure!(
        consensus.payload_buffer_bytes.get() >= parsed.size_limits.max_ext_msg_size,
        "config param 29: payload buffer must hold a config param 43 maximum external message"
    );
    Ok(())
}
