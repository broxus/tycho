use std::collections::hash_map;
use std::path::PathBuf;

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use tycho_collator::collator::work_units::pack_into_u16;
use tycho_collator::config_admission::validate_config_candidate;
use tycho_crypto::ed25519;
use tycho_types::cell::Lazy;
use tycho_types::models::*;
use tycho_types::num::Tokens;
use tycho_types::prelude::*;
use tycho_util::{FastHashMap, FastHashSet};

use crate::util::{compute_storage_used, print_json};

/// Generate a zero state for a network.
#[derive(clap::Parser)]
pub struct Cmd {
    /// dump the template of the zero state config
    #[clap(
        short = 'i',
        long,
        conflicts_with_all = ["config", "output", "now"]
    )]
    init_config: Option<PathBuf>,

    /// path to the zero state config
    #[clap(required_unless_present = "init_config")]
    config: Option<PathBuf>,

    /// path to the output file
    #[clap(short, long, required_unless_present = "init_config")]
    output: Option<PathBuf>,

    /// explicit unix timestamp of the zero state
    #[clap(long)]
    now: Option<u32>,

    #[clap(short, long)]
    force: bool,
}

impl Cmd {
    pub fn run(self) -> Result<()> {
        match self.init_config {
            Some(path) => write_default_config(&path, self.force),
            None => generate_zerostate(
                &self.config.unwrap(),
                &self.output.unwrap(),
                self.now.unwrap_or_else(tycho_util::time::now_sec),
                self.force,
            ),
        }
    }
}

fn write_default_config(config_path: &PathBuf, force: bool) -> Result<()> {
    if config_path.exists() && !force {
        anyhow::bail!("config file already exists, use --force to overwrite");
    }

    let config = ZerostateConfig::default();
    std::fs::write(config_path, serde_json::to_string_pretty(&config).unwrap())?;
    Ok(())
}

fn generate_zerostate(
    config_path: &PathBuf,
    output_path: &PathBuf,
    now: u32,
    force: bool,
) -> Result<()> {
    if output_path.exists() && !force {
        anyhow::bail!("output file already exists, use --force to overwrite");
    }

    let mut config = {
        let data = std::fs::read_to_string(config_path)?;
        let de = &mut serde_json::Deserializer::from_str(&data);
        serde_path_to_error::deserialize::<_, ZerostateConfig>(de)?
    };

    config
        .prepare_config_params(now)
        .context("validator config is invalid")?;

    config
        .add_required_accounts()
        .context("failed to add required accounts")?;

    let state = config
        .build_masterchain_state(now)
        .context("failed to build masterchain zerostate")?;

    let final_config = &state
        .load_custom()?
        .context("masterchain zerostate has no state extra")?
        .config;
    validate_config_candidate(final_config, None, now)
        .context("invalid zerostate configuration")?;

    let boc = CellBuilder::build_from(&state).context("failed to serialize zerostate")?;

    let root_hash = *boc.repr_hash();
    let data = Boc::encode(&boc);
    let file_hash = Boc::file_hash_blake(&data);

    std::fs::write(output_path, data).context("failed to write masterchain zerostate")?;

    let hashes = serde_json::json!({
        "root_hash": root_hash,
        "file_hash": file_hash,
    });

    print_json(hashes)
}

#[derive(Serialize, Deserialize)]
struct ZerostateConfig {
    global_id: i32,

    #[serde(default, deserialize_with = "deserialize_strict_public_key")]
    config_public_key: Option<ed25519::PublicKey>,
    #[serde(default, deserialize_with = "deserialize_strict_public_key")]
    minter_public_key: Option<ed25519::PublicKey>,

    config_balance: Tokens,
    #[serde(default, with = "Boc", skip_serializing_if = "Option::is_none")]
    config_code: Option<Cell>,

    elector_balance: Tokens,
    #[serde(default, with = "Boc", skip_serializing_if = "Option::is_none")]
    elector_code: Option<Cell>,

    #[serde(with = "serde_account_states")]
    accounts: FastHashMap<HashBytes, OptionalAccount>,

    #[serde(deserialize_with = "deserialize_strict_validator_keys")]
    validators: Vec<ed25519::PublicKey>,

    params: BlockchainConfigParams,
}

fn deserialize_strict_public_key<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<ed25519::PublicKey>, D::Error> {
    use serde::de::Error;
    let key = Option::<ed25519::PublicKey>::deserialize(deserializer)?;
    if key.as_ref().is_some_and(ed25519::PublicKey::is_weak) {
        return Err(D::Error::custom("invalid or weak public key"));
    }
    Ok(key)
}

fn deserialize_strict_validator_keys<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Vec<ed25519::PublicKey>, D::Error> {
    use serde::de::Error;
    let keys = Vec::<ed25519::PublicKey>::deserialize(deserializer)?;
    if keys.iter().any(ed25519::PublicKey::is_weak) {
        return Err(D::Error::custom("invalid or weak validator public key"));
    }
    Ok(keys)
}

impl ZerostateConfig {
    fn prepare_config_params(&mut self, now: u32) -> Result<()> {
        let Some(config_address) = self.params.get::<ConfigParam0>()? else {
            anyhow::bail!("config address is not set (param 0)");
        };
        let Some(elector_address) = self.params.get::<ConfigParam1>()? else {
            anyhow::bail!("elector address is not set (param 1)");
        };
        let minter_address = self.params.get::<ConfigParam2>()?;

        if self.params.get::<ConfigParam7>()?.is_none() {
            self.params
                .set::<ConfigParam7>(&ExtraCurrencyCollection::new())?;
        }

        anyhow::ensure!(
            self.params.get::<ConfigParam9>()?.is_some(),
            "required params list is required (param 9)"
        );

        {
            let Some(mut workchains) = self.params.get::<ConfigParam12>()? else {
                anyhow::bail!("workchains are not set (param 12)");
            };

            let mut updated = false;
            for entry in workchains.clone().iter() {
                let (id, mut workchain) = entry?;
                anyhow::ensure!(
                    id != ShardIdent::MASTERCHAIN.workchain(),
                    "masterchain is not configurable"
                );

                if workchain.zerostate_root_hash != HashBytes::ZERO {
                    continue;
                }

                let shard_ident = ShardIdent::new_full(id);
                let shard_state = make_shard_state(self.global_id, shard_ident, now);

                let cell = CellBuilder::build_from(&shard_state)?;
                workchain.zerostate_root_hash = *cell.repr_hash();
                let bytes = Boc::encode(&cell);
                workchain.zerostate_file_hash = Boc::file_hash_blake(bytes);

                workchains.set(id, &workchain)?;
                updated = true;
            }

            if updated {
                self.params.set_workchains(&workchains)?;
            }
        }

        match self.params.get::<ConfigParam19>()? {
            None => {
                self.params.set_global_id(self.global_id)?;
            }
            Some(existing) => {
                anyhow::ensure!(
                    existing == self.global_id,
                    "global id mismatch in config parm 19"
                );
            }
        }

        {
            let mut fundamental_addresses = self.params.get::<ConfigParam31>()?.unwrap_or_default();

            // NOTE: Config address is handled separately and must not be in the list
            fundamental_addresses.remove(config_address)?;

            // Ensure that the elector and minter are in the list
            fundamental_addresses.set(elector_address, ())?;
            if let Some(minter_address) = minter_address {
                fundamental_addresses.set(minter_address, ())?;
            }

            self.params.set::<ConfigParam31>(&fundamental_addresses)?;
        }

        for id in 32..=37 {
            anyhow::ensure!(
                !self.params.contains_raw(id)?,
                "config param {id} must not be set manually as it is managed by the tool"
            );
        }

        {
            const VALIDATOR_WEIGHT: u64 = 1;

            anyhow::ensure!(!self.validators.is_empty(), "validator set is empty");

            let max_main_validators = self
                .params
                .get_validator_count_params()?
                .max_main_validators;
            let total = u16::try_from(self.validators.len())
                .context("too many genesis validators")?;
            let main = std::num::NonZeroU16::new(std::cmp::min(total, max_main_validators))
                .context("genesis validator main count is zero")?;
            let mut validator_set = ValidatorSet {
                utime_since: now,
                utime_until: now,
                main,
                total_weight: 0,
                list: Vec::with_capacity(self.validators.len()),
            };
            let mut validator_keys = FastHashSet::default();
            for pubkey in &self.validators {
                anyhow::ensure!(
                    validator_keys.insert(pubkey.to_bytes()),
                    "duplicate validator public key"
                );
                validator_set.list.push(ValidatorDescription {
                    public_key: HashBytes::from(*pubkey.as_bytes()),
                    weight: VALIDATOR_WEIGHT,
                    adnl_addr: None,
                    mc_seqno_since: 0,
                    prev_total_weight: validator_set.total_weight,
                });
                validator_set.total_weight += VALIDATOR_WEIGHT;
            }

            validator_set
                .validate()
                .context("invalid genesis validator set")?;

            self.params.set::<ConfigParam34>(&validator_set)?;
            let raw = self.params.get_raw_cell(ConfigParam34::ID)?
                .context("generated validator set is absent")?;
            ValidatorSet::validate_cell(&raw)
                .context("invalid generated validator dictionary")?;
            let parsed = self
                .params
                .get::<ConfigParam34>()?
                .context("failed to parse generated validator set")?;
            anyhow::ensure!(parsed == validator_set, "validator set roundtrip mismatch");
        }

        let mandatory_params = self.params.get::<ConfigParam9>()?.unwrap();
        for entry in mandatory_params.keys() {
            let id = entry?;
            anyhow::ensure!(
                self.params.contains_raw(id)?,
                "required param {id} is not set"
            );
        }

        Ok(())
    }

    fn add_required_accounts(&mut self) -> Result<()> {
        // Config
        let Some(config_address) = self.params.get::<ConfigParam0>()? else {
            anyhow::bail!("config address is not set (param 0)");
        };
        let config_public_key = self
            .config_public_key
            .as_ref()
            .context("config public key is not set")?;
        anyhow::ensure!(!config_public_key.is_weak(), "invalid or weak config master key");
        let prev = self.accounts.insert(
            config_address,
            build_config_account(
                config_public_key,
                &config_address,
                self.config_balance,
                self.config_code.clone(),
            )?
            .into(),
        );
        if prev.is_some() {
            anyhow::bail!(
                "full config account state cannot be specified manually, \
                use \"config_code\" param instead"
            );
        }

        // Elector
        let Some(elector_address) = self.params.get::<ConfigParam1>()? else {
            anyhow::bail!("elector address is not set (param 1)");
        };
        let prev = self.accounts.insert(
            elector_address,
            build_elector_account(
                &elector_address,
                self.elector_balance,
                self.elector_code.clone(),
            )?
            .into(),
        );
        if prev.is_some() {
            anyhow::bail!(
                "full elector account state cannot be specified manually, \
                use \"elector_code\" param instead"
            );
        }

        // Minter
        match (&self.minter_public_key, self.params.get::<ConfigParam2>()?) {
            (Some(public_key), Some(minter_address)) => match self.accounts.entry(minter_address) {
                hash_map::Entry::Vacant(entry) => {
                    entry.insert(build_minter_account(public_key, &minter_address)?.into());
                }
                hash_map::Entry::Occupied(_) => {
                    anyhow::bail!(
                        "cannot use `minter_public_key` when custom minter contract is used"
                    );
                }
            },
            (None, Some(minter_address)) => {
                if !self.accounts.contains_key(&minter_address) {
                    anyhow::bail!(
                        "either custom account state at {minter_address} \
                        or `minter_public_key` field is required"
                    );
                }
            }
            (Some(_), None) => anyhow::bail!("minter address is not set (param 2)"),
            (None, None) => {}
        }

        // Done
        Ok(())
    }

    fn build_masterchain_state(self, now: u32) -> Result<ShardStateUnsplit> {
        let mut state = make_shard_state(self.global_id, ShardIdent::MASTERCHAIN, now);

        let config = BlockchainConfig {
            address: self.params.get::<ConfigParam0>()?.unwrap(),
            params: self.params.clone(),
        };

        {
            let mut accounts = ShardAccounts::new();
            let mut libraries = FastHashMap::<HashBytes, (Cell, FastHashSet<HashBytes>)>::default();
            for (account, mut account_state) in self.accounts {
                let balance = match account_state.as_mut() {
                    Some(state) => {
                        if let AccountState::Active(state) = &state.state {
                            for entry in state.libraries.iter() {
                                let (hash, lib) = entry?;
                                if !lib.public {
                                    continue;
                                }
                                let (prev_root, publishers) = libraries
                                    .entry(hash)
                                    .or_insert_with(|| (lib.root.clone(), Default::default()));
                                publishers.insert(account);
                                anyhow::ensure!(
                                    prev_root == &lib.root,
                                    "Multiple library roots is forbidden for the same lib hash"
                                );
                            }
                        }

                        // Always ensure that the account storage stat is up-to-date
                        state.address = StdAddr::new(-1, account).into();
                        state.storage_stat.used = compute_storage_used(state)?;
                        state.balance.clone()
                    }
                    None => continue,
                };

                let account_state_cell = Lazy::new(&account_state)?;

                state.total_balance = state
                    .total_balance
                    .checked_add(&balance)
                    .context("failed ot compute total balance")?;

                accounts.set(
                    account,
                    DepthBalanceInfo {
                        balance,
                        split_depth: 0,
                    },
                    ShardAccount {
                        account: account_state_cell,
                        last_trans_hash: HashBytes::ZERO,
                        last_trans_lt: 0,
                    },
                )?;
            }

            // Update the config account
            update_config_account(&mut accounts, &config)?;

            assert_eq!(state.total_balance, accounts.root_extra().balance);
            state.accounts = Lazy::new(&accounts)?;

            // Build lib dict
            let mut libs = Dict::new();
            for (hash, (lib, publishers)) in libraries {
                let mut publishers = publishers
                    .into_iter()
                    .map(|hash| (hash, ()))
                    .collect::<Vec<_>>();
                publishers.sort_unstable();
                libs.set(hash, LibDescr {
                    lib,
                    publishers: Dict::try_from_sorted_slice(&publishers)?,
                })?;
            }

            state.libraries = libs;
        }

        let workchains = self.params.get::<ConfigParam12>()?.unwrap();
        let mut shards = Vec::new();
        for entry in workchains.iter() {
            let (workchain, descr) = entry?;
            shards.push((ShardIdent::new_full(workchain), ShardDescription {
                seqno: 0,
                reg_mc_seqno: 0,
                start_lt: 0,
                end_lt: 0,
                root_hash: descr.zerostate_root_hash,
                file_hash: descr.zerostate_file_hash,
                before_split: false,
                before_merge: false,
                want_split: false,
                want_merge: false,
                nx_cc_updated: true,
                next_catchain_seqno: 0,
                ext_processed_to_anchor_id: 0,
                top_sc_block_updated: false,
                min_ref_mc_seqno: u32::MAX,
                gen_utime: now,
                split_merge_at: None,
                fees_collected: CurrencyCollection::ZERO,
                funds_created: CurrencyCollection::ZERO,
            }));
        }

        let curr_vset = self.params.get_current_validator_set()?;
        let collation_config = self.params.get_collation_config()?;
        let session_seqno = 0;
        let Some((_, validator_list_hash_short)) =
            curr_vset.compute_mc_subset(session_seqno, collation_config.shuffle_mc_validators)
        else {
            anyhow::bail!(
                "Failed to compute a validator subset for zerostate (shard_id = {}, session_seqno = {})",
                ShardIdent::MASTERCHAIN,
                session_seqno,
            );
        };

        state.custom = Some(Lazy::new(&McStateExtra {
            shards: ShardHashes::from_shards(shards.iter().map(|(ident, descr)| (ident, descr)))?,
            config,
            validator_info: ValidatorInfo {
                validator_list_hash_short,
                catchain_seqno: session_seqno,
                nx_cc_updated: true,
            },
            consensus_info: ConsensusInfo {
                vset_switch_round: session_seqno,
                prev_vset_switch_round: session_seqno,
                genesis_info: GenesisInfo {
                    start_round: 0,
                    genesis_millis: (now as u64) * 1000,
                },
                prev_shuffle_mc_validators: collation_config.shuffle_mc_validators,
            },
            prev_blocks: AugDict::new(),
            after_key_block: true,
            last_key_block: None,
            block_create_stats: None,
            global_balance: state.total_balance.clone(),
        })?);

        Ok(state)
    }
}

impl Default for ZerostateConfig {
    fn default() -> Self {
        Self {
            global_id: 0,
            config_public_key: None,
            minter_public_key: None,
            config_balance: Tokens::new(500_000_000_000),
            config_code: None,
            elector_balance: Tokens::new(500_000_000_000),
            elector_code: None,
            accounts: Default::default(),
            validators: Default::default(),
            params: make_default_params().unwrap(),
        }
    }
}

fn make_shard_state(global_id: i32, shard_ident: ShardIdent, now: u32) -> ShardStateUnsplit {
    ShardStateUnsplit {
        global_id,
        shard_ident,
        gen_utime: now,
        min_ref_mc_seqno: u32::MAX,
        ..Default::default()
    }
}

fn make_default_params() -> Result<BlockchainConfigParams> {
    let mut params = BlockchainConfig::new_empty(HashBytes([0x55; 32])).params;

    // Param 1
    params.set_elector_address(&HashBytes([0x33; 32]))?;

    // Param 2
    params.set_minter_address(&HashBytes([0x00; 32]))?;

    // Param 8
    params.set_global_version(&GlobalVersion {
        version: 100,
        capabilities: GlobalCapabilities::from([
            GlobalCapability::CapCreateStatsEnabled,
            GlobalCapability::CapBounceMsgBody,
            GlobalCapability::CapReportVersion,
            GlobalCapability::CapShortDequeue,
            GlobalCapability::CapFastStorageStat,
            GlobalCapability::CapOffHypercube,
            GlobalCapability::CapMyCode,
            GlobalCapability::CapFixTupleIndexBug,
        ]),
    })?;

    // Param 9
    params.set_mandatory_params(&[
        0, 1, 9, 10, 12, 14, 15, 16, 17, 18, 20, 21, 22, 23, 24, 25, 28, 34,
    ])?;

    // Param 10
    params.set_critical_params(&[0, 1, 9, 10, 12, 14, 15, 16, 17, 32, 34, 36])?;

    // Param 11
    params.set::<ConfigParam11>(&ConfigVotingSetup {
        normal_params: Lazy::new(&ConfigProposalSetup {
            min_total_rounds: 2,
            max_total_rounds: 3,
            min_wins: 2,
            max_losses: 2,
            min_store_sec: 1000000,
            max_store_sec: 10000000,
            bit_price: 1,
            cell_price: 500,
        })?,
        critical_params: Lazy::new(&ConfigProposalSetup {
            min_total_rounds: 4,
            max_total_rounds: 7,
            min_wins: 4,
            max_losses: 2,
            min_store_sec: 5000000,
            max_store_sec: 20000000,
            bit_price: 2,
            cell_price: 1000,
        })?,
    })?;

    // Param 12
    {
        let mut workchains = Dict::new();
        workchains.set(0, WorkchainDescription {
            enabled_since: 0,
            actual_min_split: 0,
            min_split: 0,
            max_split: 3,
            active: true,
            accept_msgs: true,
            zerostate_root_hash: HashBytes::ZERO,
            zerostate_file_hash: HashBytes::ZERO,
            version: 0,
            format: WorkchainFormat::Basic(WorkchainFormatBasic {
                vm_version: 0,
                vm_mode: 0,
            }),
        })?;
        params.set::<ConfigParam12>(&workchains)?;
    }

    // Param 14
    params.set_block_creation_rewards(&BlockCreationRewards {
        masterchain_block_fee: Tokens::new(1700000000),
        basechain_block_fee: Tokens::new(1000000000),
    })?;

    // Param 15
    params.set_election_timings(&ElectionTimings {
        validators_elected_for: 65536,
        elections_start_before: 32768,
        elections_end_before: 8192,
        stake_held_for: 32768,
    })?;

    // Param 16
    params.set_validator_count_params(&ValidatorCountParams {
        max_validators: 1000,
        max_main_validators: 100,
        min_validators: 13,
    })?;

    // Param 17
    params.set_validator_stake_params(&ValidatorStakeParams {
        min_stake: Tokens::new(10000000000000),
        max_stake: Tokens::new(10000000000000000),
        min_total_stake: Tokens::new(100000000000000),
        max_stake_factor: 196608,
    })?;

    // Param 18
    params.set_storage_prices(&[StoragePrices {
        utime_since: 0,
        bit_price_ps: 1,
        cell_price_ps: 500,
        mc_bit_price_ps: 1000,
        mc_cell_price_ps: 500000,
    }])?;

    // Param 19 will be added during state creation.

    // Param 20 (masterchain)
    params.set_gas_prices(true, &GasLimitsPrices {
        gas_price: 655360000,
        gas_limit: 1000000,
        special_gas_limit: 100000000,
        gas_credit: 10000,
        block_gas_limit: 11000000,
        freeze_due_limit: 100000000,
        delete_due_limit: 1000000000,
        flat_gas_limit: 1000,
        flat_gas_price: 10000000,
    })?;

    // Param 21 (basechain)
    params.set_gas_prices(false, &GasLimitsPrices {
        gas_price: 65536000,
        gas_limit: 1000000,
        special_gas_limit: 1000000,
        gas_credit: 10000,
        block_gas_limit: 10000000,
        freeze_due_limit: 100000000,
        delete_due_limit: 1000000000,
        flat_gas_limit: 1000,
        flat_gas_price: 1000000,
    })?;

    // Param 22 (masterchain)
    params.set_block_limits(true, &BlockLimits {
        bytes: BlockParamLimits {
            underload: 1000,
            soft_limit: 5000,
            hard_limit: 10000,
        },
        gas: BlockParamLimits {
            underload: 900000,
            soft_limit: 15000000,
            hard_limit: 20000000,
        },
        lt_delta: BlockParamLimits {
            underload: 1000,
            soft_limit: 10000,
            hard_limit: 30000,
        },
    })?;

    // Param 23 (basechain)
    params.set_block_limits(false, &BlockLimits {
        bytes: BlockParamLimits {
            underload: 1000,
            soft_limit: 10000,
            hard_limit: 20000,
        },
        gas: BlockParamLimits {
            underload: 900000,
            soft_limit: 15000000,
            hard_limit: 80000000,
        },
        lt_delta: BlockParamLimits {
            underload: 1000,
            soft_limit: 20000,
            hard_limit: 50000,
        },
    })?;

    // Param 24 (masterchain)
    params.set_msg_forward_prices(true, &MsgForwardPrices {
        lump_price: 10000000,
        bit_price: 655360000,
        cell_price: 65536000000,
        ihr_price_factor: 98304,
        first_frac: 21845,
        next_frac: 21845,
    })?;

    // Param 25 (basechain)
    params.set_msg_forward_prices(false, &MsgForwardPrices {
        lump_price: 1000000,
        bit_price: 65536000,
        cell_price: 6553600000,
        ihr_price_factor: 98304,
        first_frac: 21845,
        next_frac: 21845,
    })?;

    // Param 28
    let mut group_slots_fractions = Dict::<u16, u8>::new();
    group_slots_fractions.set(0, 80)?;
    group_slots_fractions.set(1, 10)?;

    params.set_collation_config(&CollationConfig {
        shuffle_mc_validators: true,

        mc_block_min_interval_ms: 1000,
        mc_block_max_interval_ms: 3000,
        empty_sc_block_interval_ms: 60_000,

        max_uncommitted_chain_length: 31,

        msgs_exec_params: MsgsExecutionParams {
            buffer_limit: 10_000,
            group_limit: 100,
            group_vert_size: 10,
            externals_expire_timeout: 58,
            open_ranges_limit: 20,
            par_0_int_msgs_count_limit: 100_000,
            par_0_ext_msgs_count_limit: 10_000_000,
            group_slots_fractions,
            range_messages_limit: 10_000,
        },

        wu_used_to_import_next_anchor: 1_200_000_000,

        work_units_params: WorkUnitsParams {
            prepare: WorkUnitsParamsPrepare {
                fixed_part: 1_000_000,
                msgs_stats: 0,
                remaning_msgs_stats: 0,
                read_ext_msgs: 400,
                read_int_msgs: 2_300,
                read_new_msgs: 750,
                add_to_msg_groups: 130,
            },
            execute: WorkUnitsParamsExecute {
                prepare: 57_000,
                execute_err: 0,
                execute: 8_000,
                execute_delimiter: 1_000,
                serialize_enqueue: 80,
                serialize_dequeue: 80,
                insert_new_msgs: 80,
                subgroup_size: 16,
            },
            finalize: WorkUnitsParamsFinalize {
                build_transactions: 160,
                build_accounts: 400,
                build_in_msg: 130,
                build_out_msg: 130,
                serialize_min: 2_500_000,
                serialize_accounts: 2_600,
                serialize_msg: 2_600,
                state_update_min: 1_000_000,
                state_update_accounts: 700,
                state_update_msg: pack_into_u16(4, 25), // 4/25 = 16/100 = 0.16
                create_diff: 900,
                serialize_diff: pack_into_u16(1, 5), // 1/5 = 2/10 = 0.2
                apply_diff: 2000,
                diff_tail_len: 1300,
            },
        },
    })?;

    // Param 29
    params.set_consensus_config(&ConsensusConfig {
        clock_skew_millis: (5 * 1000).try_into().unwrap(),
        payload_batch_bytes: (768 * 1024).try_into().unwrap(),
        commit_history_rounds: 20.try_into().unwrap(),
        deduplicate_rounds: 140,
        sticky_anchors: 0,
        max_consensus_lag_rounds: 210.try_into().unwrap(),
        payload_buffer_bytes: (50 * 1024 * 1024).try_into().unwrap(),
        broadcast_retry_millis: 150.try_into().unwrap(),
        download_retry_millis: 25.try_into().unwrap(),
        download_peers: 2.try_into().unwrap(),
        min_sign_attempts: 3.try_into().unwrap(),
        download_peer_queries: 10.try_into().unwrap(),
        sync_support_rounds: 840.try_into().unwrap(),
    })?;

    // Param 31
    params.set_fundamental_addresses(&[HashBytes([0x00; 32]), HashBytes([0x33; 32])])?;
    // Param 43
    params.set_size_limits(&SizeLimitsConfig {
        max_msg_bits: 1 << 21,
        max_msg_cells: 1 << 13,
        max_library_cells: 1000,
        max_vm_data_depth: 512,
        max_ext_msg_size: 65535,
        max_ext_msg_depth: 512,
        max_acc_state_cells: 1 << 16,
        max_acc_state_bits: (1 << 16) * 1023,
        max_acc_public_libraries: 256,
        defer_out_queue_size_limit: 256,
    })?;

    Ok(params)
}

#[cfg(test)]
pub(crate) fn make_admitted_test_config() -> Result<BlockchainConfig> {
    const NOW: u32 = 1_700_000_000;
    let mut genesis = ZerostateConfig {
        global_id: -239,
        ..Default::default()
    };
    genesis.config_public_key =
        Some(ed25519::KeyPair::from(&ed25519::SecretKey::from_bytes([0x42; 32])).public_key);
    genesis.validators = (1..=13)
        .map(|n| ed25519::PublicKey::from(&ed25519::SecretKey::from_bytes([n; 32])))
        .collect();
    genesis.prepare_config_params(NOW)?;
    genesis.add_required_accounts()?;
    let state = genesis.build_masterchain_state(NOW)?;
    Ok(state.load_custom()?.context("missing config")?.config)
}

fn update_config_account(accounts: &mut ShardAccounts, config: &BlockchainConfig) -> Result<()> {
    let Some(config_root) = config.params.as_dict().root().clone() else {
        anyhow::bail!("cannot set empty config account");
    };

    let Some((depth_balance, mut shard_account)) = accounts.get(config.address)? else {
        anyhow::bail!("config account not found");
    };

    let Some(mut account) = shard_account.load_account()? else {
        anyhow::bail!("empty config account");
    };

    // Update the first reference in the account data
    match &mut account.state {
        AccountState::Active(state) => {
            let mut builder = CellBuilder::new();
            builder.store_reference(config_root)?;

            if let Some(data) = state.data.take() {
                let mut data = data.as_slice()?;
                data.load_reference()?; // skip the first reference
                builder.store_slice(data)?;
            }

            state.data = Some(builder.build()?);
        }
        AccountState::Uninit | AccountState::Frozen(..) => {
            anyhow::bail!("config account is not active")
        }
    }

    shard_account.account = Lazy::new(&OptionalAccount(Some(account)))?;

    // Update the account entry in the dict
    accounts.set(config.address, depth_balance, shard_account)?;

    // Done
    Ok(())
}

fn build_config_account(
    pubkey: &ed25519::PublicKey,
    address: &HashBytes,
    balance: Tokens,
    custom_code: Option<Cell>,
) -> Result<Account> {
    const CONFIG_CODE: &[u8] = include_bytes!("../../../res/config_code.boc");

    let code = custom_code.unwrap_or_else(|| Boc::decode(CONFIG_CODE).unwrap());

    let mut data = CellBuilder::new();
    data.store_reference(Cell::empty_cell())?;
    data.store_u32(0)?;
    data.store_u256(pubkey)?;
    data.store_bit_zero()?;
    let data = data.build()?;

    let mut account = Account {
        address: StdAddr::new(-1, *address).into(),
        storage_stat: Default::default(),
        last_trans_lt: 0,
        balance: balance.into(),
        state: AccountState::Active(StateInit {
            split_depth: None,
            special: Some(SpecialFlags {
                tick: false,
                tock: true,
            }),
            code: Some(code),
            data: Some(data),
            libraries: Dict::new(),
        }),
    };

    account.storage_stat.used = compute_storage_used(&account)?;

    Ok(account)
}

fn build_elector_account(
    address: &HashBytes,
    balance: Tokens,
    custom_code: Option<Cell>,
) -> Result<Account> {
    const ELECTOR_CODE: &[u8] = include_bytes!("../../../res/elector_code.boc");

    let code = custom_code.unwrap_or_else(|| Boc::decode(ELECTOR_CODE).unwrap());

    let mut data = CellBuilder::new();
    data.store_small_uint(0, 3)?; // empty dict, empty dict, empty dict
    data.store_small_uint(0, 4)?; // tokens
    data.store_u32(0)?; // elections id
    data.store_zeros(256)?; // elections hash
    let data = data.build()?;

    let mut account = Account {
        address: StdAddr::new(-1, *address).into(),
        storage_stat: Default::default(),
        last_trans_lt: 0,
        balance: balance.into(),
        state: AccountState::Active(StateInit {
            split_depth: None,
            special: Some(SpecialFlags {
                tick: true,
                tock: false,
            }),
            code: Some(code),
            data: Some(data),
            libraries: Dict::new(),
        }),
    };

    account.storage_stat.used = compute_storage_used(&account)?;

    Ok(account)
}

fn build_minter_account(pubkey: &ed25519::PublicKey, address: &HashBytes) -> Result<Account> {
    const MINTER_STATE: &[u8] = include_bytes!("../../../res/minter_state.boc");

    let mut account = BocRepr::decode::<OptionalAccount, _>(MINTER_STATE)?
        .0
        .expect("invalid minter state");

    match &mut account.state {
        AccountState::Active(state_init) => {
            // Append everything except the pubkey
            let mut data = CellBuilder::new();
            data.store_u32(0)?;
            data.store_u256(pubkey)?;

            // Update data
            state_init.data = Some(data.build()?);
        }
        _ => unreachable!("saved state is for the active account"),
    };

    account.address = StdAddr::new(-1, *address).into();
    account.balance = CurrencyCollection::ZERO;
    account.storage_stat.used = compute_storage_used(&account)?;

    Ok(account)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generated_zerostate_runs_full_config_admission() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let input = temp.path().join("config.json");
        let output = temp.path().join("zerostate.boc");
        let mut config = ZerostateConfig::default();
        config.validators = (1..=3)
            .map(|n| ed25519::PublicKey::from(&ed25519::SecretKey::from_bytes([n; 32])))
            .collect();
        config.config_public_key = Some(config.validators[0]);
        config.minter_public_key = config.config_public_key;

        let mut invalid_divisor = config.params.get_collation_config()?;
        invalid_divisor.wu_used_to_import_next_anchor = 0;
        config.params.set_collation_config(&invalid_divisor)?;
        std::fs::write(&input, serde_json::to_vec(&config)?)?;
        let error = generate_zerostate(&input, &output, 1, false).unwrap_err();
        assert!(format!("{error:#}").contains("wu_used_to_import_next_anchor"), "{error:#}");
        assert!(!output.exists());

        let mut valid = ZerostateConfig::default();
        valid.validators = config.validators;
        valid.config_public_key = config.config_public_key;
        valid.minter_public_key = config.minter_public_key;
        valid.params.set_raw(666, Cell::default())?;
        std::fs::write(&input, serde_json::to_vec(&valid)?)?;
        let error = generate_zerostate(&input, &output, 1, false).unwrap_err();
        assert!(format!("{error:#}").contains("config param 666"), "{error:#}");
        assert!(!output.exists());
        Ok(())
    }

    fn account_code_hash(account: Account) -> HashBytes {
        let AccountState::Active(state) = account.state else {
            panic!("generated system account is not active");
        };
        *state.code.expect("generated system account has no code").repr_hash()
    }

    #[test]
    fn embedded_system_contract_code_matches_current_sources() {
        let hashes: serde_json::Value = serde_json::from_str(include_str!(
            "../../../res/contract-code-hashes.json"
        ))
        .unwrap();
        let public_key = ed25519::PublicKey::from(&ed25519::SecretKey::from_bytes([0x42; 32]));
        let address = HashBytes([0x55; 32]);

        let config = build_config_account(&public_key, &address, Tokens::ZERO, None).unwrap();
        assert_eq!(
            account_code_hash(config).to_string(),
            hashes["Config"]["code_root"].as_str().unwrap(),
        );

        let elector = build_elector_account(&address, Tokens::ZERO, None).unwrap();
        assert_eq!(
            account_code_hash(elector).to_string(),
            hashes["Elector"]["code_root"].as_str().unwrap(),
        );

        let slasher = Boc::decode(include_bytes!("../../../res/slasher_code.boc")).unwrap();
        assert_eq!(
            slasher.repr_hash().to_string(),
            hashes["Slasher"]["code_root"].as_str().unwrap(),
        );
    }


    #[test]
    fn public_key_fields_reject_weak_keys() {
        let mut identity = String::from("01");
        identity.push_str(&"00".repeat(31));
        let zero = "00".repeat(32);

        for weak_key in [identity, zero] {
            for field in ["config_public_key", "minter_public_key"] {
                let mut value = serde_json::to_value(ZerostateConfig::default()).unwrap();
                value[field] = serde_json::Value::String(weak_key.clone());
                assert!(serde_json::from_value::<ZerostateConfig>(value).is_err());
            }

            let mut value = serde_json::to_value(ZerostateConfig::default()).unwrap();
            value["validators"] =
                serde_json::Value::Array(vec![serde_json::Value::String(weak_key)]);
            assert!(serde_json::from_value::<ZerostateConfig>(value).is_err());
        }
    }

    #[test]
    fn validator_set_is_unique_and_roundtrips() {
        let public_key = ed25519::PublicKey::from(&ed25519::SecretKey::from_bytes([0x42; 32]));

        let mut duplicate = ZerostateConfig::default();
        duplicate.validators = vec![public_key, public_key];
        assert!(duplicate.prepare_config_params(1).is_err());

        let mut strong = ZerostateConfig::default();
        strong.validators = vec![public_key];
        strong.prepare_config_params(1).unwrap();
        let parsed = strong.params.get::<ConfigParam34>().unwrap().unwrap();
        assert_eq!(parsed.list.len(), 1);
        assert_eq!(parsed.list[0].public_key.0, public_key.to_bytes());

        let mut weak = ZerostateConfig::default();
        weak.validators = vec![ed25519::PublicKey::from_bytes([0; 32]).unwrap()];
        assert!(weak.prepare_config_params(1).is_err());
    }

    #[test]
    fn programmatic_zero_master_key_is_rejected() {
        let mut config = ZerostateConfig::default();
        config.config_public_key = Some(ed25519::PublicKey::from_bytes([0; 32]).unwrap());
        let error = config.add_required_accounts().unwrap_err();
        assert!(error.to_string().contains("invalid or weak config master key"));
    }

    #[test]
    fn config_public_key_uses_explicit_option() {
        let public_key = ed25519::PublicKey::from(&ed25519::SecretKey::from_bytes([0x24; 32]));
        let mut config = ZerostateConfig::default();
        assert!(config.config_public_key.is_none());

        config.config_public_key = Some(public_key);
        let value = serde_json::to_value(&config).unwrap();
        let decoded: ZerostateConfig = serde_json::from_value(value).unwrap();
        assert_eq!(decoded.config_public_key, Some(public_key));
    }

    #[test]
    fn zerostate_exports_only_public_account_libraries() {
        const NOW: u32 = 1_700_000_000;

        let public_key = ed25519::PublicKey::from(&ed25519::SecretKey::from_bytes([0x42; 32]));
        let mut config = ZerostateConfig::default();
        config.config_public_key = Some(public_key);
        config.minter_public_key = Some(public_key);
        config.validators = vec![public_key];
        config.prepare_config_params(NOW).unwrap();
        config.add_required_accounts().unwrap();

        let minter_address = config.params.get::<ConfigParam2>().unwrap().unwrap();
        let minter = config
            .accounts
            .get(&minter_address)
            .unwrap()
            .0
            .as_ref()
            .unwrap();
        let AccountState::Active(minter_state) = &minter.state else {
            panic!("generated minter account is not active");
        };

        let mut public_libraries = Vec::new();
        let mut private_libraries = Vec::new();
        for entry in minter_state.libraries.iter() {
            let (hash, lib) = entry.unwrap();
            if lib.public {
                public_libraries.push(hash);
            } else {
                private_libraries.push(hash);
            }
        }
        assert!(!public_libraries.is_empty());
        assert!(!private_libraries.is_empty());

        let state = config.build_masterchain_state(NOW).unwrap();
        for hash in &public_libraries {
            let lib = state
                .libraries
                .get(hash)
                .unwrap()
                .expect("public account library is missing from the global dictionary");
            assert_eq!(lib.publishers.get(&minter_address).unwrap(), Some(()));
        }
        for hash in &private_libraries {
            assert!(state.libraries.get(hash).unwrap().is_none());
        }

        let accounts = state.load_accounts().unwrap();
        let (_, minter) = accounts.get(&minter_address).unwrap().unwrap();
        let minter = minter.load_account().unwrap().unwrap();
        let AccountState::Active(minter_state) = minter.state else {
            panic!("stored minter account is not active");
        };
        for hash in public_libraries.iter().chain(&private_libraries) {
            assert!(minter_state.libraries.get(hash).unwrap().is_some());
        }
    }
    // Neighboring regression coverage for the existing tests module.
    // Uses only dependencies already present in tycho-cli; no assembler needed.
    const D03_NOW: u32 = 1_700_000_000;

    fn d03_dict(entries: &[(Cell, bool)]) -> Dict<HashBytes, SimpleLib> {
        let mut libraries = Dict::new();
        for (root, public) in entries {
            libraries
                .set(
                    *root.repr_hash(),
                    SimpleLib {
                        public: *public,
                        root: root.clone(),
                    },
                )
                .unwrap();
        }
        libraries
    }

    fn d03_account(
        address: HashBytes,
        libraries: Dict<HashBytes, SimpleLib>,
        code: Cell,
    ) -> Account {
        Account {
            address: StdAddr::new(-1, address).into(),
            storage_stat: Default::default(),
            last_trans_lt: 0,
            balance: CurrencyCollection::ZERO,
            state: AccountState::Active(StateInit {
                code: Some(code),
                libraries,
                ..Default::default()
            }),
        }
    }

    fn d03_config(holders: &[(HashBytes, Dict<HashBytes, SimpleLib>)]) -> ZerostateConfig {
        let key = ed25519::PublicKey::from(&ed25519::SecretKey::from_bytes([0x42; 32]));
        let mut config = ZerostateConfig::default();
        config.config_public_key = Some(key);
        config.validators = vec![key];
        config.prepare_config_params(D03_NOW).unwrap();

        // A custom minter with no libraries isolates the registry fixture. This
        // is a constructor fixture, not an operational minter replacement.
        let minter = config.params.get::<ConfigParam2>().unwrap().unwrap();
        assert!(config
            .accounts
            .insert(
                minter,
                d03_account(minter, Dict::new(), Cell::empty_cell()).into(),
            )
            .is_none());
        config.add_required_accounts().unwrap();
        for (address, libraries) in holders {
            assert!(config
                .accounts
                .insert(
                    *address,
                    d03_account(*address, libraries.clone(), Cell::empty_cell()).into(),
                )
                .is_none());
        }
        config
    }

    fn d03_roundtrip(config: ZerostateConfig) -> ShardStateUnsplit {
        let state = config.build_masterchain_state(D03_NOW).unwrap();
        let root = CellBuilder::build_from(&state).unwrap();
        BocRepr::decode::<ShardStateUnsplit, _>(Boc::encode(&root)).unwrap()
    }

    fn d03_load_account(state: &ShardStateUnsplit, address: &HashBytes) -> Account {
        let accounts = state.load_accounts().unwrap();
        let (_, account) = accounts.get(address).unwrap().unwrap();
        account.load_account().unwrap().unwrap()
    }

    fn d03_assert_local(
        state: &ShardStateUnsplit,
        address: &HashBytes,
        expected: &Dict<HashBytes, SimpleLib>,
    ) {
        let account = d03_load_account(state, address);
        let AccountState::Active(local) = account.state else {
            panic!("fixture account is not active");
        };
        let actual = local
            .libraries
            .iter()
            .map(|entry| entry.unwrap())
            .collect::<Vec<_>>();
        let expected = expected
            .iter()
            .map(|entry| entry.unwrap())
            .collect::<Vec<_>>();
        // Full SimpleLib equality covers flags, roots, missing and extra keys.
        assert_eq!(actual, expected);
    }

    fn d03_assert_global(state: &ShardStateUnsplit, expected: &[(Cell, Vec<HashBytes>)]) {
        let actual_keys = state
            .libraries
            .keys()
            .map(|entry| entry.unwrap())
            .collect::<Vec<_>>();
        let mut expected_keys = expected
            .iter()
            .map(|(root, _)| *root.repr_hash())
            .collect::<Vec<_>>();
        expected_keys.sort_unstable();
        assert_eq!(actual_keys, expected_keys);
        for (root, publishers) in expected {
            let descriptor = state.libraries.get(root.repr_hash()).unwrap().unwrap();
            assert_eq!(descriptor.lib, *root);
            let actual = descriptor
                .publishers
                .keys()
                .map(|entry| entry.unwrap())
                .collect::<Vec<_>>();
            let mut expected = publishers.clone();
            expected.sort_unstable();
            assert_eq!(actual, expected);
        }
    }

    #[test]
    fn zerostate_shared_public_root_has_all_and_only_public_publishers() {
        let a = HashBytes([0x11; 32]);
        let b = HashBytes([0x22; 32]);
        let public_root = Cell::empty_cell();
        let mut builder = CellBuilder::new();
        builder.store_u8(0x42).unwrap();
        let private_root = builder.build().unwrap();
        let a_libs = d03_dict(&[(public_root.clone(), true), (private_root.clone(), false)]);
        let b_libs = a_libs.clone();
        // Deliberately supply descending addresses. Publisher equality must not
        // depend on FastHashMap iteration or holder insertion order.
        let state = d03_roundtrip(d03_config(&[(b, b_libs.clone()), (a, a_libs.clone())]));
        d03_assert_global(&state, &[(public_root, vec![a, b])]);
        d03_assert_local(&state, &a, &a_libs);
        d03_assert_local(&state, &b, &b_libs);
        assert!(state
            .libraries
            .get(private_root.repr_hash())
            .unwrap()
            .is_none());
    }

    #[test]
    fn zerostate_private_holders_do_not_join_another_holders_publication() {
        let a = HashBytes([0x11; 32]);
        let b = HashBytes([0x22; 32]);
        let c = HashBytes([0x44; 32]);
        let root = Cell::empty_cell();
        let private = d03_dict(&[(root.clone(), false)]);
        let public = d03_dict(&[(root.clone(), true)]);
        let state = d03_roundtrip(d03_config(&[
            (a, private.clone()),
            (b, public.clone()),
            (c, private.clone()),
        ]));
        d03_assert_global(&state, &[(root, vec![b])]);
        d03_assert_local(&state, &a, &private);
        d03_assert_local(&state, &b, &public);
        d03_assert_local(&state, &c, &private);
    }

    #[test]
    fn zerostate_all_private_holders_leave_the_global_dictionary_empty() {
        let a = HashBytes([0x11; 32]);
        let b = HashBytes([0x22; 32]);
        let libraries = d03_dict(&[(Cell::empty_cell(), false)]);
        let state = d03_roundtrip(d03_config(&[
            (a, libraries.clone()),
            (b, libraries.clone()),
        ]));
        d03_assert_global(&state, &[]);
        d03_assert_local(&state, &a, &libraries);
        d03_assert_local(&state, &b, &libraries);
    }

    #[test]
    fn zerostate_embedded_minter_preserves_exact_library_entries() {
        let key = ed25519::PublicKey::from(&ed25519::SecretKey::from_bytes([0x42; 32]));
        let mut config = ZerostateConfig::default();
        config.config_public_key = Some(key);
        config.minter_public_key = Some(key);
        config.validators = vec![key];
        config.prepare_config_params(D03_NOW).unwrap();
        config.add_required_accounts().unwrap();
        let address = config.params.get::<ConfigParam2>().unwrap().unwrap();
        let account = config.accounts.get(&address).unwrap().0.as_ref().unwrap();
        let AccountState::Active(local) = &account.state else {
            panic!("minter is not active");
        };
        let expected = local.libraries.clone();
        let entries = expected
            .iter()
            .map(|entry| entry.unwrap())
            .collect::<Vec<_>>();
        assert!(entries.iter().any(|(_, lib)| lib.public));
        assert!(entries.iter().any(|(_, lib)| !lib.public));
        let globals = entries
            .into_iter()
            .filter(|(_, lib)| lib.public)
            .map(|(_, lib)| (lib.root, vec![address]))
            .collect::<Vec<_>>();
        let state = d03_roundtrip(config);
        d03_assert_global(&state, &globals);
        d03_assert_local(&state, &address, &expected);
    }

    fn d03_run_account_vm(
        account: &Account,
        globals: &Dict<HashBytes, LibDescr>,
    ) -> (i32, Option<HashBytes>) {
        use tycho_vm::{GasParams, SmcInfoBase, VmState, VmVersion};
        let AccountState::Active(local) = &account.state else {
            panic!("VM probe account is not active");
        };
        // The executor supplies message-local, account-local, then global
        // libraries in this order. This probe has no inbound StateInit.
        let providers = (
            None::<&Dict<HashBytes, SimpleLib>>,
            Some(&local.libraries),
            globals,
        );
        let smc_info = SmcInfoBase::new()
            .with_account_addr(account.address.clone())
            .with_account_balance(account.balance.clone())
            .require_ton_v4();
        let mut vm = VmState::builder()
            .with_smc_info(smc_info)
            .with_version(VmVersion::Ton(12))
            .with_code(local.code.clone().unwrap())
            .with_libraries(&providers)
            .with_gas(GasParams::getter())
            .build();
        let exit_code = !vm.run();
        (exit_code, vm.gas.missing_library())
    }

    #[test]
    fn zerostate_second_account_vm_resolves_public_but_not_unshared_private_library() {
        let owner = HashBytes([0x11; 32]);
        let caller = HashBytes([0x66; 32]);
        // An ordinary empty code cell terminates through implicit RET. Its
        // library-reference wrapper forces the real VM library loader path.
        let root = Cell::empty_cell();
        let hash = *root.repr_hash();
        let reference = CellBuilder::build_library(&hash);
        for public in [false, true] {
            let libraries = d03_dict(&[(root.clone(), public)]);
            let mut config = d03_config(&[]);
            assert!(config
                .accounts
                .insert(
                    owner,
                    d03_account(owner, libraries.clone(), reference.clone()).into(),
                )
                .is_none());
            assert!(config
                .accounts
                .insert(
                    caller,
                    d03_account(caller, Dict::new(), reference.clone()).into(),
                )
                .is_none());
            let state = d03_roundtrip(config);
            let stored_owner = d03_load_account(&state, &owner);
            let stored_caller = d03_load_account(&state, &caller);
            assert_ne!(stored_owner.address, stored_caller.address);
            d03_assert_local(&state, &owner, &libraries);
            d03_assert_local(&state, &caller, &Dict::new());
            let expected = if public {
                vec![(root.clone(), vec![owner])]
            } else {
                vec![]
            };
            d03_assert_global(&state, &expected);
            // Local lookup ignores the public flag, so the owner succeeds in
            // both cases. The caller receives only its own local dictionary.
            assert_eq!(
                d03_run_account_vm(&stored_owner, &state.libraries),
                (0, None)
            );
            let expected = if public { (0, None) } else { (9, Some(hash)) };
            assert_eq!(
                d03_run_account_vm(&stored_caller, &state.libraries),
                expected
            );
        }
    }
}

mod serde_account_states {
    use serde::de::Deserializer;
    use serde::ser::{SerializeMap, Serializer};

    use super::*;

    pub fn serialize<S>(
        value: &FastHashMap<HashBytes, OptionalAccount>,
        serializer: S,
    ) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        #[derive(Serialize)]
        #[repr(transparent)]
        struct WrapperValue<'a>(#[serde(with = "BocRepr")] &'a OptionalAccount);

        let mut ser = serializer.serialize_map(Some(value.len()))?;
        for (key, value) in value {
            ser.serialize_entry(key, &WrapperValue(value))?;
        }
        ser.end()
    }

    pub fn deserialize<'de, D>(
        deserializer: D,
    ) -> Result<FastHashMap<HashBytes, OptionalAccount>, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[repr(transparent)]
        struct WrappedValue(#[serde(with = "BocRepr")] OptionalAccount);

        <FastHashMap<HashBytes, WrappedValue>>::deserialize(deserializer)
            .map(|map| map.into_iter().map(|(k, v)| (k, v.0)).collect())
    }
}
