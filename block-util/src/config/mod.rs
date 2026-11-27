use std::num::NonZeroU8;

use anyhow::{Context, Result};
use tycho_types::error::Error;
use tycho_types::models::{
    BlockchainConfig, ConfigParam0, ConfigParam5, ConfigParam7, ConfigParam18, ConfigParam19,
    ConfigParam32, ConfigParam33, ConfigParam34, ConfigParam35, ConfigParam36, ConfigParam37,
    ConfigParam43, ConfigParam50, GasLimitsPrices, KnownConfigParam, MsgForwardPrices,
    ValidatorSet,
};
use tycho_types::prelude::*;

/// Slasher contract parameters stored in optional config parameter 666.
#[derive(Debug, Store, Load)]
#[tlb(tag = "#01")]
pub struct StdSlasherParams {
    pub address: HashBytes,
    pub blocks_batch_size: NonZeroU8,
}

impl StdSlasherParams {
    pub const ID: u32 = 666;
}

pub fn compute_gas_price_factor(is_masterchain: bool, gas_price: u64) -> Result<u64> {
    const fn base_gas_price(is_masterchain: bool) -> u64 {
        if is_masterchain {
            10_000 << 16
        } else {
            1_000 << 16
        }
    }

    let base_gas_price = base_gas_price(is_masterchain);
    Ok(gas_price
        .checked_mul(1 << 16)
        .context("gas price is too big")?
        / base_gas_price)
}

pub const fn apply_price_factor(mut value: u128, price_factor: u64) -> u128 {
    value = value.saturating_mul(price_factor as u128);

    let r = value & 0xffff != 0;
    (value >> 16) + r as u128
}

const MAX_PRICE: u64 = 1 << 56;

fn validate_gas_prices(prices: &GasLimitsPrices) -> Result<()> {
    // Bounded gas units and prices keep every gas fee below 2^100 nanotokens.
    anyhow::ensure!(
        prices.gas_limit <= 1 << 32
            && prices.special_gas_limit <= 1 << 32
            && prices.gas_credit <= 1 << 32
            && prices.block_gas_limit <= 1 << 32
            && prices.flat_gas_limit <= 1 << 32
            && prices.gas_price < 1 << 48
            && prices.flat_gas_price <= MAX_PRICE,
        "gas limits or prices exceed admission bounds"
    );
    Ok(())
}

fn validate_forward_prices(prices: &MsgForwardPrices) -> Result<()> {
    anyhow::ensure!(
        prices.lump_price <= MAX_PRICE
            && prices.bit_price <= MAX_PRICE
            && prices.cell_price <= MAX_PRICE,
        "forwarding prices exceed admission bounds"
    );
    Ok(())
}

pub fn build_elections_data_to_sign(
    election_id: u32,
    stake_factor: u32,
    address: &HashBytes,
    adnl_addr: &HashBytes,
) -> Vec<u8> {
    const TL_ID: u32 = 0x654C5074;

    let mut data = Vec::with_capacity(4 + 4 + 4 + 32 + 32);
    data.extend_from_slice(&TL_ID.to_be_bytes());
    data.extend_from_slice(&election_id.to_be_bytes());
    data.extend_from_slice(&stake_factor.to_be_bytes());
    data.extend_from_slice(address.as_slice());
    data.extend_from_slice(adnl_addr.as_array());
    data
}

pub trait BlockchainConfigExt {
    /// Check that config is valid.
    fn validate_params(&self) -> Result<()>;

    /// Validate a candidate while retaining requirements from the active config.
    fn validate_params_after(&self, previous: &BlockchainConfig) -> Result<()> {
        self.validate_params()?;
        for id in previous.get_mandatory_params()?.keys() {
            let id = id?;
            anyhow::ensure!(
                self.get_raw_cell(id)
                    .with_context(|| format!("config param {id}"))?
                    .is_some(),
                "previously mandatory config param {id} is absent"
            );
        }
        Ok(())
    }

    /// Returns a cell with the previous validator set.
    ///
    /// Uses [`ConfigParam33`] (temp prev validators) or [`ConfigParam32`] (prev validators).
    fn get_prev_validator_set_raw(&self) -> Result<Option<Cell>, Error> {
        match self.get_raw_cell(ConfigParam33::ID)? {
            None => self.get_raw_cell(ConfigParam32::ID),
            set => Ok(set),
        }
    }

    /// Returns a cell with the current validator set.
    ///
    /// Uses [`ConfigParam35`] (temp validators) or [`ConfigParam34`] (current validators).
    fn get_current_validator_set_raw(&self) -> Result<Cell, Error> {
        match self.get_raw_cell(ConfigParam35::ID)? {
            None => self.get_raw_cell(ConfigParam34::ID)?,
            set => set,
        }
        .ok_or(Error::CellUnderflow)
    }

    /// Returns a cell with the next validator set.
    ///
    /// Uses [`ConfigParam37`] (temp next validators) or [`ConfigParam36`] (next validators).
    fn get_next_validator_set_raw(&self) -> Result<Option<Cell>, Error> {
        match self.get_raw_cell(ConfigParam37::ID)? {
            None => self.get_raw_cell(ConfigParam36::ID),
            set => Ok(set),
        }
    }

    fn get_raw_cell(&self, id: u32) -> Result<Option<Cell>, Error>;
}

impl BlockchainConfigExt for BlockchainConfig {
    fn validate_params(&self) -> Result<()> {
        let Some(config_address) = self.params.get::<ConfigParam0>()? else {
            anyhow::bail!("config address is absent");
        };
        anyhow::ensure!(config_address == self.address, "config address mismatch");

        let params = self.get_mandatory_params()?;
        for id in params.keys() {
            let id = id?;
            if !self
                .contains_raw(id)
                .with_context(|| format!("failed to get config param {id}"))?
            {
                anyhow::bail!("mandatory config param {id} is absent");
            }
        }

        // These readers run after admission in collation, block proof checking,
        // state updates, and transaction execution. Reject their malformed input
        // here, before it becomes the chain's active configuration.
        self.params
            .get_elector_address()
            .context("config param 1")?;
        self.params.get_minter_address().context("config param 2")?;
        self.params
            .get_fee_collector_address()
            .context("config param 3")?;
        self.get_global_version().context("config param 8")?;
        self.get_workchains()
            .context("config param 12")?
            .iter()
            .collect::<Result<Vec<_>, _>>()?;
        let rewards = self
            .get_block_creation_rewards()
            .context("config param 14")?;
        // With genesis supply at most 2^100, 2^64 rewards cannot overflow Tokens for over 2^36 blocks.
        anyhow::ensure!(
            rewards.masterchain_block_fee.into_inner() <= 1u128 << 64
                && rewards.basechain_block_fee.into_inner() <= 1u128 << 64,
            "config param 14: block reward exceeds 2^64 nanotokens"
        );
        let validator_counts = self
            .params
            .get_validator_count_params()
            .context("config param 16")?;
        anyhow::ensure!(
            validator_counts.min_validators >= 3
                && validator_counts.min_validators <= validator_counts.max_validators
                && validator_counts.max_main_validators >= 3
                && validator_counts.max_main_validators <= 253
                && validator_counts.max_main_validators <= validator_counts.max_validators,
            "config param 16: require 3 <= min <= max and 3 <= max_main <= min(253, max)"
        );
        if self.params.contains::<ConfigParam18>()? {
            let storage_prices = self
                .get_storage_prices()
                .context("config param 18")?
                .iter()
                .collect::<Result<Vec<_>, _>>()
                .context("config param 18")?;
            for (_, prices) in storage_prices {
                anyhow::ensure!(
                    prices.bit_price_ps <= 1 << 32
                        && prices.cell_price_ps <= 1 << 32
                        && prices.mc_bit_price_ps <= 1 << 32
                        && prices.mc_cell_price_ps <= 1 << 32,
                    "config param 18: storage price exceeds 2^32"
                );
            }
        }
        if self.params.contains::<ConfigParam19>()? {
            self.get_global_id().context("config param 19")?;
        }
        validate_gas_prices(&self.get_gas_prices(true).context("config param 20")?)?;
        validate_gas_prices(&self.get_gas_prices(false).context("config param 21")?)?;
        for is_masterchain in [true, false] {
            let limits = self.get_block_limits(is_masterchain)?;
            anyhow::ensure!(
                limits.bytes.hard_limit <= 1 << 26 && limits.gas.hard_limit <= 1 << 31,
                "config param 22/23: block limits exceed admission bounds"
            );
        }
        validate_forward_prices(
            &self
                .get_msg_forward_prices(true)
                .context("config param 24")?,
        )?;
        validate_forward_prices(
            &self
                .get_msg_forward_prices(false)
                .context("config param 25")?,
        )?;
        let collation = self.get_collation_config().context("config param 28")?;
        anyhow::ensure!(
            collation.wu_used_to_import_next_anchor > 0,
            "config param 28: wu_used_to_import_next_anchor must be positive"
        );
        anyhow::ensure!(
            collation.work_units_params.execute.execute_delimiter > 0,
            "config param 28: execute_delimiter must be positive"
        );
        anyhow::ensure!(
            collation.msgs_exec_params.buffer_limit > 0,
            "config param 28: message buffer limit must be positive"
        );
        anyhow::ensure!(
            collation.msgs_exec_params.group_limit > 0
                && collation.msgs_exec_params.group_vert_size > 0,
            "config param 28: message group dimensions must be positive"
        );
        anyhow::ensure!(
            collation.mc_block_max_interval_ms == 0
                || collation.mc_block_min_interval_ms <= collation.mc_block_max_interval_ms,
            "config param 28: masterchain block intervals are reversed"
        );
        anyhow::ensure!(
            collation.msgs_exec_params.buffer_limit <= 100_000
                && collation.msgs_exec_params.group_limit <= 4096
                && collation.msgs_exec_params.group_vert_size <= 1024
                && collation.msgs_exec_params.open_ranges_limit <= 4096
                && collation.msgs_exec_params.range_messages_limit <= 1_000_000,
            "config param 28: message allocation limits exceed admission bounds"
        );
        let fractions = &collation.msgs_exec_params.group_slots_fractions;
        fractions.iter().collect::<Result<Vec<_>, _>>()?;
        for partition in [0u16, 1] {
            anyhow::ensure!(
                fractions.get(partition)?.is_some(),
                "config param 28 is missing partition {partition} slot fraction"
            );
        }
        self.get_consensus_config().context("config param 29")?;
        self.get_fundamental_addresses()
            .context("config param 31")?
            .keys()
            .collect::<Result<Vec<_>, _>>()?;
        anyhow::ensure!(
            self.get_raw_cell(ConfigParam34::ID)?.is_some(),
            "config param 34: current validator set is absent"
        );

        // Proof and state-node readers also parse optional param 38 as a set.
        for id in 32..=38 {
            if let Some(cell) = self.get_raw_cell(id)? {
                let set = ValidatorSet::validate_cell(&cell)
                    .with_context(|| format!("invalid validator set in config param {id}"))?;
                let subset_len = set.main.get().min(set.list.len() as u16);
                anyhow::ensure!(
                    (3..=253).contains(&subset_len),
                    "config param {id}: masterchain validator subset size {subset_len} is outside 3..=253"
                );
            }
        }

        if self.params.contains::<ConfigParam5>()? {
            self.params
                .get::<ConfigParam5>()
                .context("config param 5")?;
        }
        if self.params.contains::<ConfigParam7>()? {
            if let Some(target) = self
                .params
                .get::<ConfigParam7>()
                .context("config param 7")?
            {
                for entry in target.as_dict().iter() {
                    let (_, amount) = entry.context("config param 7")?;
                    // A target of at most 2^128 plus one 2^64 mint per block
                    // cannot overflow a 248-bit extra balance for over 2^180 blocks.
                    anyhow::ensure!(
                        amount <= tycho_types::num::VarUint248::from_words(1, 0),
                        "config param 7: extra-currency target exceeds 2^128"
                    );
                }
            }
        }
        if self.params.contains::<ConfigParam43>()? {
            let limits = self
                .params
                .get::<ConfigParam43>()
                .context("config param 43")?
                .context("config param 43 is absent")?;
            anyhow::ensure!(
                limits.max_msg_bits <= 1 << 30
                    && limits.max_msg_cells <= 1 << 20
                    && limits.max_library_cells <= 1 << 20
                    && limits.max_vm_data_depth <= 4096
                    && limits.max_ext_msg_size <= 8 << 20
                    && limits.max_ext_msg_depth <= 4096
                    && limits.max_acc_state_cells <= 1 << 20
                    && limits.max_acc_state_bits <= 1 << 30
                    && limits.max_acc_public_libraries <= 1 << 16
                    && limits.defer_out_queue_size_limit <= 1 << 20,
                "config param 43: size limits exceed admission bounds"
            );
        }
        if self.params.contains::<ConfigParam50>()? {
            let mint = self
                .params
                .get::<ConfigParam50>()
                .context("config param 50")?
                .context("config param 50 is absent")?;
            anyhow::ensure!(
                mint.delta.tokens.into_inner() <= 1u128 << 64,
                "config param 50: one-time native mint exceeds 2^64 nanotokens"
            );
            for entry in mint.delta.other.as_dict().iter() {
                let (_, amount) = entry.context("config param 50")?;
                anyhow::ensure!(
                    amount <= tycho_types::num::VarUint248::new(1u128 << 64),
                    "config param 50: one-time extra-currency mint exceeds 2^64"
                );
            }
        }
        if let Some(cell) = self.get_raw_cell(StdSlasherParams::ID)? {
            cell.parse::<StdSlasherParams>()
                .context("config param 666")?;
        }

        Ok(())
    }

    fn get_raw_cell(&self, id: u32) -> Result<Option<Cell>, Error> {
        let Some(value) = self.params.as_dict().get_raw(id)? else {
            return Ok(None);
        };
        value.get_reference_cloned(0).map(Some)
    }
}
