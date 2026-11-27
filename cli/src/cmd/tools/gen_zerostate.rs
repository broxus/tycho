use std::collections::{BTreeMap, hash_map};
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

    /// Allow config/elector code other than the embedded audited binaries.
    #[clap(long)]
    i_know_what_i_am_doing: bool,
}

impl Cmd {
    pub fn run(self) -> Result<()> {
        match self.init_config {
            Some(path) => write_default_config(&path, self.force),
            None => generate_zerostate_with_overrides(
                &self.config.unwrap(),
                &self.output.unwrap(),
                self.now.unwrap_or_else(tycho_util::time::now_sec),
                self.force,
                self.i_know_what_i_am_doing,
            ),
        }
    }
}

fn write_default_config(config_path: &PathBuf, force: bool) -> Result<()> {
    if config_path.exists() && !force {
        anyhow::bail!("config file already exists, use --force to overwrite");
    }

    let mut config = serde_json::to_value(ZerostateConfig::default())?;
    config["config_public_key"] =
        serde_json::Value::String("REPLACE_WITH_VALID_NON_SMALL_ORDER_ED25519_PUBLIC_KEY".into());
    config["global_id"] = serde_json::Value::String("REPLACE_WITH_UNIQUE_NONZERO_GLOBAL_ID".into());
    std::fs::write(config_path, serde_json::to_string_pretty(&config)?)?;
    Ok(())
}

#[cfg(test)]
fn generate_zerostate(
    config_path: &PathBuf,
    output_path: &PathBuf,
    now: u32,
    force: bool,
) -> Result<()> {
    generate_zerostate_with_overrides(config_path, output_path, now, force, false)
}

fn generate_zerostate_with_overrides(
    config_path: &PathBuf,
    output_path: &PathBuf,
    now: u32,
    force: bool,
    allow_unaudited_code: bool,
) -> Result<()> {
    if output_path.exists() && !force {
        anyhow::bail!("output file already exists, use --force to overwrite");
    }

    let mut config = {
        let data = std::fs::read_to_string(config_path)?;
        let de = &mut serde_json::Deserializer::from_str(&data);
        serde_path_to_error::deserialize::<_, ZerostateConfig>(de)?
    };

    anyhow::ensure!(
        config.global_id != 0,
        "global_id must be an explicitly chosen nonzero network identifier"
    );
    check_code_override(
        "config_code",
        config.config_code.as_ref(),
        include_bytes!("../../../res/config_code.boc"),
        allow_unaudited_code,
    )?;
    check_code_override(
        "elector_code",
        config.elector_code.as_ref(),
        include_bytes!("../../../res/elector_code.boc"),
        allow_unaudited_code,
    )?;

    config
        .prepare_config_params(now)
        .context("validator config is invalid")?;

    config
        .add_required_accounts()
        .context("failed to add required accounts")?;

    let deployed_code_roots = config
        .accounts
        .iter()
        .filter_map(|(address, optional)| match &optional.0 {
            Some(Account {
                state: AccountState::Active(init),
                ..
            }) => init
                .code
                .as_ref()
                .map(|code| (address.to_string(), *code.repr_hash())),
            _ => None,
        })
        .collect::<BTreeMap<_, _>>();

    let state = config
        .build_masterchain_state(now)
        .context("failed to build masterchain zerostate")?;

    let final_config = &state
        .load_custom()?
        .context("masterchain zerostate has no state extra")?
        .config;
    validate_config_candidate(final_config, None, now)
        .context("invalid zerostate configuration")?;

    let capacity = check_elector_participant_capacity(&state, &final_config.params)?;

    let boc = CellBuilder::build_from(&state).context("failed to serialize zerostate")?;

    let root_hash = *boc.repr_hash();
    let data = Boc::encode(&boc);
    let file_hash = Boc::file_hash_blake(&data);

    std::fs::write(output_path, data).context("failed to write masterchain zerostate")?;

    let hashes = serde_json::json!({
        "root_hash": root_hash,
        "file_hash": file_hash,
        "genesis_supply": capacity.genesis_supply.to_string(),
        "min_stake": capacity.min_stake.to_string(),
        "max_election_participants": capacity.max_participants,
        "deployed_code_roots": deployed_code_roots,
    });

    print_json(hashes)
}

fn check_code_override(
    name: &str,
    override_code: Option<&Cell>,
    embedded_boc: &[u8],
    allow_unaudited_code: bool,
) -> Result<()> {
    let Some(override_code) = override_code else {
        return Ok(());
    };
    let embedded = Boc::decode(embedded_boc)?;
    if override_code.repr_hash() != embedded.repr_hash() {
        anyhow::ensure!(
            allow_unaudited_code,
            "{name} code root {} differs from embedded audited root {}; pass \
             --i-know-what-i-am-doing to override",
            override_code.repr_hash(),
            embedded.repr_hash()
        );
        eprintln!(
            "warning: overriding {name} with unaudited code root {}",
            override_code.repr_hash()
        );
    }
    Ok(())
}

#[derive(Debug)]
struct ElectionCapacity {
    genesis_supply: u128,
    min_stake: u128,
    max_participants: u64,
}

fn check_elector_participant_capacity(
    state: &ShardStateUnsplit,
    params: &BlockchainConfigParams,
) -> Result<ElectionCapacity> {
    const MAX_MEASURED_PARTICIPANTS: u128 = 1095;
    let genesis_supply = state.total_balance.tokens.into_inner();
    check_genesis_supply(genesis_supply)?;
    let min_stake = params.get_validator_stake_params()?.min_stake.into_inner();
    anyhow::ensure!(min_stake > 0, "min_stake must be positive");
    let max_participants = genesis_supply / min_stake;
    anyhow::ensure!(
        max_participants <= MAX_MEASURED_PARTICIPANTS,
        "genesis_supply={genesis_supply} / min_stake={min_stake} permits \
         {max_participants} election participants, above the measured \
         {MAX_MEASURED_PARTICIPANTS} participant envelope"
    );
    Ok(ElectionCapacity {
        genesis_supply,
        min_stake,
        max_participants: max_participants as u64,
    })
}

fn check_genesis_supply(genesis_supply: u128) -> Result<()> {
    // Admission caps on created amounts and prices rely on this initial supply bound.
    const MAX_GENESIS_SUPPLY: u128 = 1 << 100;
    anyhow::ensure!(
        genesis_supply <= MAX_GENESIS_SUPPLY,
        "genesis_supply={genesis_supply} exceeds the 2^100 nanotoken admission bound"
    );
    Ok(())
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
        check_elector_gas_envelope(&self.params)?;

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
            let total =
                u16::try_from(self.validators.len()).context("too many genesis validators")?;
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
            let raw = self
                .params
                .get_raw_cell(ConfigParam34::ID)?
                .context("generated validator set is absent")?;
            ValidatorSet::validate_cell(&raw).context("invalid generated validator dictionary")?;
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
        anyhow::ensure!(
            !config_public_key.is_weak(),
            "invalid or weak config master key"
        );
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
                                anyhow::ensure!(
                                    hash == *lib.root.repr_hash(),
                                    "public library key {hash} does not match its root hash {}",
                                    lib.root.repr_hash()
                                );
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

/// Conservative upper envelope for a full Tolk elector tick with twice as
/// many participants as validators. Measured with distinct stakes, factors,
/// and dispersed public keys; the extra constant covers the fit residual.
fn election_gas_upper_bound(max_validators: u16) -> u64 {
    let n = u64::from(max_validators);
    let participants = 2 * n;
    let log2_ceil = if participants <= 1 {
        0
    } else {
        u64::from(u64::BITS - (participants - 1).leading_zeros())
    };
    150 * n * n + 1_000 * n + 2_000 * participants * log2_ceil + 1_500_000
}

fn check_elector_gas_envelope(params: &BlockchainConfigParams) -> Result<()> {
    // 400 is the largest measured point that fits half the 100M genesis tick
    // limit at two participants per validator; 500 already exceeds it.
    const MEASURED_MAX_VALIDATORS: u16 = 400;

    let requested = params.get_validator_count_params()?.max_validators;
    let special_gas_limit = params.get_gas_prices(true)?.special_gas_limit;
    let supported = (1..=MEASURED_MAX_VALIDATORS)
        .take_while(|&n| election_gas_upper_bound(n) <= special_gas_limit / 2)
        .last()
        .unwrap_or(0);
    anyhow::ensure!(
        requested <= supported,
        "max_validators={requested} exceeds the measured Tolk elector gas envelope: \
         at special_gas_limit={special_gas_limit}, at most {supported} validators are supported \
         with 2x participants and a 2x gas margin"
    );
    Ok(())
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
            GlobalCapability::CapSignatureWithId,
        ]),
    })?;

    // Param 9
    params.set_mandatory_params(&[
        0, 1, 9, 10, 11, 12, 14, 15, 16, 17, 18, 20, 21, 22, 23, 24, 25, 28, 34,
    ])?;

    // Param 10
    params.set_critical_params(&[
        0, 1, 2, 3, 5, 7, 8, 9, 10, 11, 12, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 28, 29,
        31, 32, 33, 34, 35, 36, 37, 38, 43, 50, 666,
    ])?;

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
        max_validators: 400,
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
    params.set_fundamental_addresses(&[HashBytes([0x33; 32])])?;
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
            let code = state_init
                .code
                .as_ref()
                .context("legacy minter code is missing")?;
            eprintln!(
                "notice: deploying legacy minter_state.boc (code root {})",
                code.repr_hash()
            );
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
    fn embedded_config_accepts_cli_master_action_with_signature_id() -> Result<()> {
        use tycho_executor::{Executor, ExecutorInspector, ExecutorParams, ParsedConfig};

        let now = 1_700_000_000;
        let master = ed25519::KeyPair::from(&ed25519::SecretKey::from_bytes([0x42; 32]));
        let mut genesis = ZerostateConfig {
            global_id: -239,
            ..Default::default()
        };
        genesis.config_public_key = Some(master.public_key);
        genesis.minter_public_key = Some(master.public_key);
        genesis.params.set_minter_address(&HashBytes([0; 32]))?;
        genesis.validators = (1..=4)
            .map(|n| ed25519::PublicKey::from(&ed25519::SecretKey::from_bytes([n; 32])))
            .collect();
        let mut version = genesis.params.get_global_version()?;
        version.capabilities |= GlobalCapability::CapSignatureWithId;
        genesis.params.set_global_version(&version)?;
        genesis.prepare_config_params(now)?;
        genesis.add_required_accounts()?;
        let state = genesis.build_masterchain_state(now)?;
        let config = state.load_custom()?.unwrap().config;
        let account_address = StdAddr::new(-1, config.address);
        let (_, account) = state.load_accounts()?.get(config.address)?.unwrap();
        let context = SignatureContext {
            global_id: -239,
            capabilities: version.capabilities,
        };
        let unsigned_context = SignatureContext::empty();
        let (unsigned_message, _) = super::super::bc::create_message(
            0,
            &account_address,
            super::super::bc::Action::SubmitParam {
                index: 3,
                value: CellBuilder::build_from(42u32)?,
            },
            &master,
            unsigned_context,
            60,
        )?;
        let action = super::super::bc::Action::SubmitParam {
            index: 3,
            value: CellBuilder::build_from(42u32)?,
        };
        let (message, _) =
            super::super::bc::create_message(0, &account_address, action, &master, context, 60)?;
        let message = CellBuilder::build_from(message.as_ref())?;
        let params = ExecutorParams {
            block_unixtime: now,
            vm_modifiers: tycho_vm::BehaviourModifiers {
                signature_with_id: Some(-239),
                ..Default::default()
            },
            ..Default::default()
        };
        let parsed_config = ParsedConfig::parse(config.clone(), now)?;
        let mut rejected = ExecutorInspector::default();
        let bad_message = CellBuilder::build_from(unsigned_message.as_ref())?;
        assert!(
            Executor::new(&params, &parsed_config)
                .begin_ordinary_ext(
                    &account_address,
                    true,
                    bad_message,
                    &account,
                    Some(&mut rejected),
                )
                .is_err()
        );
        assert_eq!(rejected.exit_code, Some(34));
        let mut inspector = ExecutorInspector::default();
        let pending = Executor::new(&params, &parsed_config).begin_ordinary_ext(
            &account_address,
            true,
            message,
            &account,
            Some(&mut inspector),
        );
        let output = pending
            .with_context(|| format!("config action exit code: {:?}", inspector.exit_code))?
            .commit()?;
        let updated = output.new_state.load_account()?.unwrap();
        let updated_config =
            crate::util::config::ConfigContract(&updated).make_blockchain_config()?;
        assert_eq!(
            updated_config.params.get_raw_cell(3)?,
            Some(CellBuilder::build_from(42u32)?)
        );

        let new_master = ed25519::PublicKey::from(&ed25519::SecretKey::from_bytes([0x44; 32]));
        let elector_code = Boc::decode(include_bytes!("../../../res/elector_code.boc"))?;
        let config_code = Boc::decode(include_bytes!("../../../res/config_code.boc"))?;
        for (index, action) in [
            super::super::bc::Action::UpdateMasterKey { pubkey: new_master },
            super::super::bc::Action::UpdateElectorCode {
                code: elector_code,
                params: None,
            },
            super::super::bc::Action::UpdateConfigCode {
                code: config_code.clone(),
                params: None,
            },
        ]
        .into_iter()
        .enumerate()
        {
            let (message, _) = super::super::bc::create_message(
                0,
                &account_address,
                action,
                &master,
                context,
                60,
            )?;
            let message = CellBuilder::build_from(message.as_ref())?;
            let output = Executor::new(&params, &parsed_config)
                .begin_ordinary(&account_address, true, message, &account)?
                .commit()?;
            let updated = output.new_state.load_account()?.unwrap();
            let AccountState::Active(init) = updated.state else {
                panic!("config is not active");
            };
            let data = init.data.unwrap();
            let mut data = data.as_slice()?;
            data.load_reference()?;
            assert_eq!(data.load_u32()?, 1);
            match index {
                0 => assert_eq!(data.load_u256()?, HashBytes(new_master.to_bytes())),
                1 => {
                    let elector_hash =
                        state.load_custom()?.unwrap().config.get_elector_address()?;
                    let elector_address = StdAddr::new(-1, elector_hash);
                    let (_, elector) = state.load_accounts()?.get(elector_hash)?.unwrap();
                    let upgrade = output.transaction_meta.out_msgs.first().unwrap().clone();
                    let installed = Executor::new(&params, &parsed_config)
                        .begin_ordinary(&elector_address, false, upgrade, &elector)?
                        .commit()?;
                    let installed = installed.new_state.load_account()?.unwrap();
                    assert_eq!(
                        account_code_hash(installed),
                        *Boc::decode(include_bytes!("../../../res/elector_code.boc"))?.repr_hash()
                    );
                }
                2 => assert_eq!(init.code.unwrap().repr_hash(), config_code.repr_hash()),
                _ => unreachable!(),
            }
        }
        Ok(())
    }

    #[test]
    fn embedded_config_accepts_cli_proposal_and_vote() -> Result<()> {
        use tycho_executor::{Executor, ExecutorInspector, ExecutorParams, ParsedConfig};

        let now = 1_700_000_000;
        let master = ed25519::KeyPair::from(&ed25519::SecretKey::from_bytes([0x42; 32]));
        let validator = ed25519::KeyPair::from(&ed25519::SecretKey::from_bytes([1; 32]));
        let mut genesis = ZerostateConfig {
            global_id: -239,
            ..Default::default()
        };
        genesis.config_public_key = Some(master.public_key);
        genesis.minter_public_key = Some(master.public_key);
        genesis.params.set_minter_address(&HashBytes([0; 32]))?;
        genesis.validators = (1..=4)
            .map(|n| ed25519::PublicKey::from(&ed25519::SecretKey::from_bytes([n; 32])))
            .collect();
        let mut version = genesis.params.get_global_version()?;
        version.capabilities |= GlobalCapability::CapSignatureWithId;
        genesis.params.set_global_version(&version)?;
        genesis.prepare_config_params(now)?;
        genesis.add_required_accounts()?;
        let state = genesis.build_masterchain_state(now)?;
        let config = state.load_custom()?.unwrap().config;
        let address = StdAddr::new(-1, config.address);
        let (_, account) = state.load_accounts()?.get(config.address)?.unwrap();
        let params = ExecutorParams {
            block_unixtime: now,
            vm_modifiers: tycho_vm::BehaviourModifiers {
                signature_with_id: Some(-239),
                ..Default::default()
            },
            ..Default::default()
        };
        let parsed_config = ParsedConfig::parse(config, now)?;
        let source = StdAddr::new(-1, HashBytes([0xaa; 32]));
        let raw = crate::util::config::ConfigContract::create_proposal_raw_content(
            40,
            Some(CellBuilder::build_from(43u32)?),
            None,
        );
        let hash = *raw.repr_hash();
        let body =
            crate::util::config::ConfigContract::create_proposal_payload(1, 1_000_000, raw, false);
        let message = OwnedMessage {
            info: MsgInfo::Int(IntMsgInfo {
                src: source.clone().into(),
                dst: address.clone().into(),
                value: Tokens::new(10_000_000_000).into(),
                bounce: false,
                ..Default::default()
            }),
            init: None,
            body: body.into(),
            layout: None,
        };
        let output = Executor::new(&params, &parsed_config)
            .begin_ordinary(&address, false, message, &account)?
            .commit()?;
        let updated = output.new_state.load_account()?.unwrap();
        let contract = crate::util::config::ConfigContract(&updated);
        let proposal = contract.get_proposal(&hash)?.expect("proposal not stored");
        assert_eq!(proposal.param_idx, 40);
        assert_eq!(proposal.expire_at, now + 1_000_000);
        assert!(proposal.instance_id > 0);
        assert!(contract.get_proposals()?.contains_key(&hash));

        let signature_context = SignatureContext {
            global_id: -239,
            capabilities: version.capabilities,
        };
        let bad_vote = crate::util::config::ConfigContract::create_vote_payload(
            2,
            0,
            &hash,
            &proposal.vset_id,
            proposal.instance_id,
            &validator,
            SignatureContext::empty(),
        );
        let bad_message = OwnedMessage {
            info: MsgInfo::Int(IntMsgInfo {
                src: source.clone().into(),
                dst: address.clone().into(),
                value: Tokens::new(1_000_000_000).into(),
                bounce: false,
                ..Default::default()
            }),
            init: None,
            body: bad_vote.into(),
            layout: None,
        };
        let mut rejected = ExecutorInspector::default();
        let bad_output = Executor::new(&params, &parsed_config)
            .begin_ordinary_ext(
                &address,
                false,
                bad_message,
                &output.new_state,
                Some(&mut rejected),
            )?
            .commit()?;
        assert_eq!(rejected.exit_code, Some(34));
        let bad_account = bad_output.new_state.load_account()?.unwrap();
        assert!(
            crate::util::config::ConfigContract(&bad_account)
                .get_proposal(&hash)?
                .unwrap()
                .voters
                .is_empty()
        );
        let vote = crate::util::config::ConfigContract::create_vote_payload(
            2,
            0,
            &hash,
            &proposal.vset_id,
            proposal.instance_id,
            &validator,
            signature_context,
        );
        let message = OwnedMessage {
            info: MsgInfo::Int(IntMsgInfo {
                src: source.clone().into(),
                dst: address.clone().into(),
                value: Tokens::new(1_000_000_000).into(),
                bounce: false,
                ..Default::default()
            }),
            init: None,
            body: vote.into(),
            layout: None,
        };
        let output = Executor::new(&params, &parsed_config)
            .begin_ordinary(&address, false, message, &output.new_state)?
            .commit()?;
        let voted = output.new_state.load_account()?.unwrap();
        let voted = crate::util::config::ConfigContract(&voted)
            .get_proposal(&hash)?
            .expect("proposal disappeared after one vote");
        assert_eq!(voted.voters, vec![0]);
        assert!(voted.weight_remaining < proposal.weight_remaining);

        let raw = crate::util::config::ConfigContract::create_proposal_raw_content(40, None, None);
        let remove_hash = *raw.repr_hash();
        let body =
            crate::util::config::ConfigContract::create_proposal_payload(3, 1_000_000, raw, false);
        let remove_message = OwnedMessage {
            info: MsgInfo::Int(IntMsgInfo {
                src: source.into(),
                dst: address.clone().into(),
                value: Tokens::new(10_000_000_000).into(),
                bounce: false,
                ..Default::default()
            }),
            init: None,
            body: body.into(),
            layout: None,
        };
        let removed = Executor::new(&params, &parsed_config)
            .begin_ordinary(&address, false, remove_message, &output.new_state)?
            .commit()?;
        let removed = removed.new_state.load_account()?.unwrap();
        let proposal = crate::util::config::ConfigContract(&removed)
            .get_proposal(&remove_hash)?
            .expect("removal proposal not stored");
        assert_eq!(proposal.param_idx, 40);
        assert!(proposal.param_value.is_none());
        Ok(())
    }

    #[test]
    fn embedded_elector_accepts_cli_stake_with_signature_id() -> Result<()> {
        use tycho_executor::{Executor, ExecutorParams, ParsedConfig};
        use tycho_types::abi::{AbiValue, AbiVersion, FromAbi, IntoAbi, WithAbiType};

        let now = 1_700_000_000;
        let master = ed25519::KeyPair::from(&ed25519::SecretKey::from_bytes([0x42; 32]));
        let validator = ed25519::KeyPair::from(&ed25519::SecretKey::from_bytes([1; 32]));
        let mut genesis = ZerostateConfig {
            global_id: -239,
            ..Default::default()
        };
        genesis.config_public_key = Some(master.public_key);
        genesis.minter_public_key = Some(master.public_key);
        genesis.params.set_minter_address(&HashBytes([0; 32]))?;
        genesis.validators = (1..=4)
            .map(|n| ed25519::PublicKey::from(&ed25519::SecretKey::from_bytes([n; 32])))
            .collect();
        let mut version = genesis.params.get_global_version()?;
        version.capabilities |= GlobalCapability::CapSignatureWithId;
        genesis.params.set_global_version(&version)?;
        genesis.prepare_config_params(now)?;
        genesis.add_required_accounts()?;
        let state = genesis.build_masterchain_state(now)?;
        let config = state.load_custom()?.unwrap().config;
        let elector_hash = config.params.get::<ConfigParam1>()?.unwrap();
        let address = StdAddr::new(-1, elector_hash);
        let (_, account) = state.load_accounts()?.get(elector_hash)?.unwrap();
        let params = ExecutorParams {
            block_unixtime: now,
            vm_modifiers: tycho_vm::BehaviourModifiers {
                signature_with_id: Some(-239),
                ..Default::default()
            },
            ..Default::default()
        };
        let parsed_config = ParsedConfig::parse(config.clone(), now)?;
        let tick = Executor::new(&params, &parsed_config)
            .begin_tick_tock(&address, TickTock::Tick, &account)?
            .commit()?;
        let tick_account = tick.new_state.load_account()?.unwrap();
        let AccountState::Active(tick_init) = tick_account.state else {
            panic!("elector is not active");
        };
        let tick_cell = tick_init.data.unwrap();
        let mut tick_data = tick_cell.as_slice()?;
        assert!(tick_data.load_bit()?);
        let election = tick_data.load_reference_cloned()?;
        let election_id = election.as_slice()?.load_u32()?;
        let wallet = StdAddr::new(-1, HashBytes([0xaa; 32]));
        let stake = 30_000_000_000_000u128;
        let signature_context = SignatureContext {
            global_id: -239,
            capabilities: version.capabilities,
        };
        for (context, expected_members) in [(SignatureContext::empty(), 0), (signature_context, 1)]
        {
            let (body, amount) = crate::cmd::elect::make_test_stake_message(
                &address,
                &wallet,
                &validator,
                election_id,
                stake,
                context,
            );
            let message = OwnedMessage {
                info: MsgInfo::Int(IntMsgInfo {
                    src: wallet.clone().into(),
                    dst: address.clone().into(),
                    value: Tokens::new(amount).into(),
                    bounce: true,
                    ..Default::default()
                }),
                init: None,
                body: body.into(),
                layout: None,
            };
            let output = Executor::new(&params, &parsed_config)
                .begin_ordinary(&address, false, message, &tick.new_state)?
                .commit()?;
            let updated = output.new_state.load_account()?.unwrap();
            let AccountState::Active(init) = updated.state else {
                panic!("elector is not active");
            };
            let data = init.data.unwrap();
            let decoded = AbiValue::load_partial(
                &crate::util::elector::data::PartialElectorData::abi_type(),
                AbiVersion::V2_1,
                &mut data.as_slice()?,
            )?;
            let decoded = crate::util::elector::data::PartialElectorData::from_abi(decoded)?;
            assert_eq!(
                decoded.current_election.unwrap().0.members.len(),
                expected_members
            );
        }

        let network = tycho_control::proto::ParsedBlockchainConfigResponse {
            global_id: -239,
            mc_seqno: 0,
            gen_utime: now,
            config: config.clone(),
        };
        for (capabilities, expected_members) in
            [(GlobalCapabilities::new(0), 0), (version.capabilities, 1)]
        {
            let request = tycho_control::proto::ElectionsPayloadRequest {
                election_id,
                address: wallet.address,
                stake_factor: 0x1_0000,
                public_key: HashBytes(validator.public_key.to_bytes()),
                adnl_addr: HashBytes(validator.public_key.to_bytes()),
                global_id: -239,
                capabilities: capabilities.into_inner(),
            };
            let signed = request.sign_for_network(&validator, &network);
            if expected_members == 0 {
                assert!(signed.is_err());
                continue;
            }
            let signed = signed?;
            let body = crate::util::elector::methods::participate_in_elections()
                .encode_internal_input(&[
                    crate::util::elector::methods::ParticiateInElectionsInput {
                        query_id: 1,
                        validator_key: signed.public_key,
                        stake_at: election_id,
                        stake_factor: request.stake_factor,
                        adnl_addr: request.adnl_addr,
                        signature: signed.signature.to_vec(),
                    }
                    .into_abi()
                    .named("input"),
                ])?
                .build()?;
            let message = OwnedMessage {
                info: MsgInfo::Int(IntMsgInfo {
                    src: wallet.clone().into(),
                    dst: address.clone().into(),
                    value: Tokens::new(stake + 1_000_000_000).into(),
                    bounce: true,
                    ..Default::default()
                }),
                init: None,
                body: body.into(),
                layout: None,
            };
            let output = Executor::new(&params, &parsed_config)
                .begin_ordinary(&address, false, message, &tick.new_state)?
                .commit()?;
            let updated = output.new_state.load_account()?.unwrap();
            let AccountState::Active(init) = updated.state else {
                panic!("elector is not active");
            };
            let data = init.data.unwrap();
            let decoded = AbiValue::load_partial(
                &crate::util::elector::data::PartialElectorData::abi_type(),
                AbiVersion::V2_1,
                &mut data.as_slice()?,
            )?;
            let decoded = crate::util::elector::data::PartialElectorData::from_abi(decoded)?;
            assert_eq!(
                decoded.current_election.unwrap().0.members.len(),
                expected_members
            );
        }
        Ok(())
    }

    #[test]
    fn embedded_elector_releases_credit_for_cli_recovery_message() -> Result<()> {
        use tycho_executor::{Executor, ExecutorParams, ParsedConfig};
        use tycho_types::abi::{AbiValue, AbiVersion, FromAbi, WithAbiType};

        let now = 1_700_000_000;
        let mut params = make_default_params()?;
        params.set_global_id(-239)?;
        let mut version = params.get_global_version()?;
        version.capabilities |= GlobalCapability::CapSignatureWithId;
        params.set_global_version(&version)?;
        let config = BlockchainConfig {
            address: params.get::<ConfigParam0>()?.unwrap(),
            params: params.clone(),
        };
        let parsed_config = ParsedConfig::parse(config, now)?;
        let elector_hash = params.get::<ConfigParam1>()?.unwrap();
        let address = StdAddr::new(-1, elector_hash);
        let wallet = StdAddr::new(-1, HashBytes([0xaa; 32]));
        let mut credits = Dict::<HashBytes, Tokens>::new();
        credits.set(wallet.address, Tokens::new(5_000_000_000))?;
        let mut data = CellBuilder::new();
        data.store_bit_zero()?; // no current election
        data.store_bit_one()?;
        data.store_reference(credits.into_root().unwrap())?;
        data.store_bit_zero()?; // no past election
        data.store_small_uint(0, 4)?; // zero grams
        data.store_u32(0)?;
        data.store_u256(&HashBytes::ZERO)?;
        let mut account = build_elector_account(&elector_hash, Tokens::new(500_000_000_000), None)?;
        let AccountState::Active(init) = &mut account.state else {
            unreachable!()
        };
        init.data = Some(data.build()?);
        account.storage_stat.used = compute_storage_used(&account)?;
        let state = ShardAccount {
            account: Lazy::new(&OptionalAccount(Some(account)))?,
            last_trans_hash: HashBytes::ZERO,
            last_trans_lt: 0,
        };
        let (body, amount) = crate::cmd::elect::make_test_recover_message(&address);
        let message = OwnedMessage {
            info: MsgInfo::Int(IntMsgInfo {
                src: wallet.clone().into(),
                dst: address.clone().into(),
                value: Tokens::new(amount).into(),
                bounce: true,
                ..Default::default()
            }),
            init: None,
            body: body.into(),
            layout: None,
        };
        let exec_params = ExecutorParams {
            block_unixtime: now,
            vm_modifiers: tycho_vm::BehaviourModifiers {
                signature_with_id: Some(-239),
                ..Default::default()
            },
            ..Default::default()
        };
        let output = Executor::new(&exec_params, &parsed_config)
            .begin_ordinary(&address, false, message, &state)?
            .commit()?;
        let updated = output.new_state.load_account()?.unwrap();
        let AccountState::Active(init) = updated.state else {
            panic!("elector is not active");
        };
        let data = init.data.unwrap();
        let decoded = AbiValue::load_partial(
            &crate::util::elector::data::PartialElectorData::abi_type(),
            AbiVersion::V2_1,
            &mut data.as_slice()?,
        )?;
        let decoded = crate::util::elector::data::PartialElectorData::from_abi(decoded)?;
        assert!(!decoded.credits.contains_key(&wallet.address));
        assert!(!output.transaction_meta.out_msgs.is_empty());
        Ok(())
    }

    #[test]
    fn embedded_slasher_accepts_node_batch_with_signature_id() -> Result<()> {
        use std::num::{NonZeroU8, NonZeroU32};
        use std::time::Duration;

        use tycho_executor::{Executor, ExecutorInspector, ExecutorParams, ParsedConfig};
        use tycho_slasher::{
            BlocksBatch, EncodeBlocksBatchMessage, SlasherContract, StdSlasherContract,
        };
        use tycho_slasher_traits::ReceivedSignature;

        let now = tycho_util::time::now_sec();
        let master = ed25519::KeyPair::from(&ed25519::SecretKey::from_bytes([0x42; 32]));
        let validator = ed25519::KeyPair::from(&ed25519::SecretKey::from_bytes([1; 32]));
        let slasher_hash = HashBytes([0x66; 32]);
        let address = StdAddr::new(-1, slasher_hash);
        let mut genesis = ZerostateConfig {
            global_id: -239,
            ..Default::default()
        };
        genesis.config_public_key = Some(master.public_key);
        genesis.minter_public_key = Some(master.public_key);
        genesis.params.set_minter_address(&HashBytes([0; 32]))?;
        genesis.validators = (1..=4)
            .map(|n| ed25519::PublicKey::from(&ed25519::SecretKey::from_bytes([n; 32])))
            .collect();
        let mut version = genesis.params.get_global_version()?;
        version.capabilities |= GlobalCapability::CapSignatureWithId;
        genesis.params.set_global_version(&version)?;
        let slasher_params = tycho_block_util::config::StdSlasherParams {
            address: slasher_hash,
            blocks_batch_size: NonZeroU8::new(1).unwrap(),
        };
        genesis
            .params
            .set_raw(666, CellBuilder::build_from(slasher_params)?)?;
        let mut fundamental = genesis.params.get_fundamental_addresses()?;
        fundamental.set(slasher_hash, ())?;
        genesis.params.set::<ConfigParam31>(&fundamental)?;
        genesis.prepare_config_params(now)?;
        let config = BlockchainConfig {
            address: genesis.params.get::<ConfigParam0>()?.unwrap(),
            params: genesis.params,
        };
        let vset_hash = *config.params.get_raw_cell(34)?.unwrap().repr_hash();
        let parsed_config = ParsedConfig::parse(config, now)?;

        let mut data = CellBuilder::new();
        data.store_u256(&HashBytes::ZERO)?;
        data.store_u16(0)?;
        data.store_bit_zero()?;
        let mut account = Account {
            address: address.clone().into(),
            storage_stat: Default::default(),
            last_trans_lt: 0,
            balance: Tokens::new(500_000_000_000).into(),
            state: AccountState::Active(StateInit {
                split_depth: None,
                special: Some(SpecialFlags {
                    tick: true,
                    tock: false,
                }),
                code: Some(Boc::decode(include_bytes!(
                    "../../../res/slasher_code.boc"
                ))?),
                data: Some(data.build()?),
                libraries: Dict::new(),
            }),
        };
        account.storage_stat.used = compute_storage_used(&account)?;
        let state = ShardAccount {
            account: Lazy::new(&OptionalAccount(Some(account)))?,
            last_trans_hash: HashBytes::ZERO,
            last_trans_lt: 0,
        };
        let params = ExecutorParams {
            block_unixtime: now,
            prev_mc_block_id: Some(BlockId {
                shard: ShardIdent::MASTERCHAIN,
                seqno: 1,
                ..Default::default()
            }),
            vm_modifiers: tycho_vm::BehaviourModifiers {
                signature_with_id: Some(-239),
                ..Default::default()
            },
            ..Default::default()
        };
        let tick = Executor::new(&params, &parsed_config)
            .begin_tick_tock(&address, TickTock::Tick, &state)?
            .commit()?;
        let mut batch = BlocksBatch::new(1, NonZeroU32::new(1).unwrap(), &[0]);
        assert!(batch.commit_signatures(1, &[ReceivedSignature(
            ReceivedSignature::VALID_SIGNATURE_BIT
        )]));
        let context = SignatureContext {
            global_id: -239,
            capabilities: version.capabilities,
        };
        let signer = StdSlasherContract;
        for (signature_context, accepted) in [(SignatureContext::empty(), false), (context, true)] {
            let signed = signer.encode_blocks_batch_message(&EncodeBlocksBatchMessage {
                address: &address,
                session_id: (0, 0).into(),
                batch: &batch,
                vset_hash: &vset_hash,
                validator_idx: 0,
                signature_context,
                keypair: &validator,
                ttl: Duration::from_secs(60),
            })?;
            let mut inspector = ExecutorInspector::default();
            let result = Executor::new(&params, &parsed_config).begin_ordinary_ext(
                &address,
                true,
                signed.message,
                &tick.new_state,
                Some(&mut inspector),
            );
            if accepted {
                let output = result?.commit()?;
                let updated = output.new_state.load_account()?.unwrap();
                let AccountState::Active(init) = updated.state else {
                    panic!("slasher is not active");
                };
                let data = init.data.unwrap();
                let mut data = data.as_slice()?;
                assert_eq!(data.load_u256()?, vset_hash);
                assert_eq!(data.load_u16()?, 4);
            } else {
                assert!(result.is_err());
                assert_eq!(inspector.exit_code, Some(40));
            }
        }
        Ok(())
    }

    #[test]
    fn generated_zerostate_runs_full_config_admission() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let input = temp.path().join("config.json");
        let output = temp.path().join("zerostate.boc");
        let mut config = ZerostateConfig {
            global_id: -239,
            ..Default::default()
        };
        config.validators = (1..=3)
            .map(|n| ed25519::PublicKey::from(&ed25519::SecretKey::from_bytes([n; 32])))
            .collect();
        config.config_public_key = Some(config.validators[0]);

        let mut invalid_divisor = config.params.get_collation_config()?;
        invalid_divisor.wu_used_to_import_next_anchor = 0;
        config.params.set_collation_config(&invalid_divisor)?;
        std::fs::write(&input, serde_json::to_vec(&config)?)?;
        let error = generate_zerostate(&input, &output, 1, false).unwrap_err();
        assert!(
            format!("{error:#}").contains("wu_used_to_import_next_anchor"),
            "{error:#}"
        );
        assert!(!output.exists());

        let mut valid = ZerostateConfig {
            global_id: -239,
            ..Default::default()
        };
        valid.validators = config.validators;
        valid.config_public_key = config.config_public_key;
        valid.params.set_raw(666, Cell::default())?;
        std::fs::write(&input, serde_json::to_vec(&valid)?)?;
        let error = generate_zerostate(&input, &output, 1, false).unwrap_err();
        assert!(
            format!("{error:#}").contains("config param 666"),
            "{error:#}"
        );
        assert!(!output.exists());
        Ok(())
    }

    #[test]
    fn genesis_rejects_elector_gas_envelope_overrun() {
        let mut config = ZerostateConfig::default();
        let critical = config.params.get::<ConfigParam10>().unwrap().unwrap();
        for param in [
            2, 3, 5, 7, 8, 11, 18, 19, 20, 21, 22, 23, 24, 25, 28, 29, 31, 33, 35, 37, 38, 43, 50,
            666,
        ] {
            assert!(
                critical.get(param).unwrap().is_some(),
                "missing critical param {param}"
            );
        }
        assert!(
            config
                .params
                .get::<ConfigParam9>()
                .unwrap()
                .unwrap()
                .get(11)
                .unwrap()
                .is_some()
        );
        assert!(
            config
                .params
                .get_global_version()
                .unwrap()
                .capabilities
                .contains(GlobalCapability::CapSignatureWithId)
        );
        assert_eq!(
            config
                .params
                .get_validator_count_params()
                .unwrap()
                .max_validators,
            400
        );
        assert_eq!(
            config
                .params
                .get_gas_prices(true)
                .unwrap()
                .special_gas_limit,
            100_000_000
        );
        assert!(check_elector_gas_envelope(&config.params).is_ok());

        let mut counts = config.params.get_validator_count_params().unwrap();
        counts.max_validators = 500;
        config.params.set_validator_count_params(&counts).unwrap();
        let error = config
            .prepare_config_params(1_700_000_000)
            .unwrap_err()
            .to_string();
        assert!(error.contains("max_validators=500"), "{error}");
        assert!(error.contains("at most 400 validators"), "{error}");

        counts.max_validators = 400;
        config.params.set_validator_count_params(&counts).unwrap();
        let mut gas = config.params.get_gas_prices(true).unwrap();
        gas.special_gas_limit = 80_000_000;
        config.params.set_gas_prices(true, &gas).unwrap();
        let error = config
            .prepare_config_params(1_700_000_000)
            .unwrap_err()
            .to_string();
        assert!(error.contains("special_gas_limit=80000000"), "{error}");
        assert!(error.contains("at most "), "{error}");
    }

    #[test]
    fn genesis_capacity_checks_supply_against_minimum_stake() -> Result<()> {
        let params = make_default_params()?;
        let min_stake = params.get_validator_stake_params()?.min_stake.into_inner();
        let mut state = make_shard_state(-239, ShardIdent::MASTERCHAIN, 1);
        state.total_balance = CurrencyCollection::new(min_stake * 1095);
        let capacity = check_elector_participant_capacity(&state, &params)?;
        assert_eq!(capacity.max_participants, 1095);
        assert_eq!(capacity.genesis_supply, min_stake * 1095);
        state.total_balance = CurrencyCollection::new(min_stake * 1096);
        let error = check_elector_participant_capacity(&state, &params).unwrap_err();
        assert!(
            error.to_string().contains("1096 election participants"),
            "{error:#}"
        );
        Ok(())
    }

    #[test]
    fn genesis_supply_is_bounded_by_admission_invariant() -> Result<()> {
        assert!(check_genesis_supply(1u128 << 100).is_ok());
        let mut state = make_shard_state(-239, ShardIdent::MASTERCHAIN, 1);
        state.total_balance = CurrencyCollection::new((1u128 << 100) + 1);
        let error =
            check_elector_participant_capacity(&state, &make_default_params()?).unwrap_err();
        assert!(error.to_string().contains("2^100 nanotoken"), "{error:#}");
        Ok(())
    }

    fn account_code_hash(account: Account) -> HashBytes {
        let AccountState::Active(state) = account.state else {
            panic!("generated system account is not active");
        };
        *state
            .code
            .expect("generated system account has no code")
            .repr_hash()
    }

    #[test]
    fn embedded_system_contract_code_matches_current_sources() {
        let hashes: serde_json::Value =
            serde_json::from_str(include_str!("../../../res/contract-code-hashes.json")).unwrap();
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

        let mut duplicate = ZerostateConfig {
            validators: vec![public_key, public_key],
            ..Default::default()
        };
        assert!(duplicate.prepare_config_params(1).is_err());

        let mut strong = ZerostateConfig {
            validators: vec![public_key],
            ..Default::default()
        };
        strong.prepare_config_params(1).unwrap();
        let parsed = strong.params.get::<ConfigParam34>().unwrap().unwrap();
        assert_eq!(parsed.list.len(), 1);
        assert_eq!(parsed.list[0].public_key.0, public_key.to_bytes());

        let mut weak = ZerostateConfig {
            validators: vec![ed25519::PublicKey::from_bytes([0; 32]).unwrap()],
            ..Default::default()
        };
        assert!(weak.prepare_config_params(1).is_err());
    }

    #[test]
    fn programmatic_zero_master_key_is_rejected() {
        let mut config = ZerostateConfig {
            config_public_key: Some(ed25519::PublicKey::from_bytes([0; 32]).unwrap()),
            ..Default::default()
        };
        let error = config.add_required_accounts().unwrap_err();
        assert!(
            error
                .to_string()
                .contains("invalid or weak config master key")
        );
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
    fn genesis_template_requires_an_operator_master_key() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let template = temp.path().join("genesis.json");
        write_default_config(&template, false)?;
        let mut value: serde_json::Value = serde_json::from_slice(&std::fs::read(&template)?)?;
        assert_eq!(
            value["config_public_key"],
            "REPLACE_WITH_VALID_NON_SMALL_ORDER_ED25519_PUBLIC_KEY"
        );
        assert_eq!(value["global_id"], "REPLACE_WITH_UNIQUE_NONZERO_GLOBAL_ID");
        assert!(serde_json::from_value::<ZerostateConfig>(value.clone()).is_err());
        let key = ed25519::PublicKey::from(&ed25519::SecretKey::from_bytes([0x24; 32]));
        value["config_public_key"] = serde_json::to_value(key)?;
        value["global_id"] = serde_json::json!(-239);
        let parsed: ZerostateConfig = serde_json::from_value(value)?;
        assert_eq!(parsed.config_public_key, Some(key));
        assert_eq!(parsed.global_id, -239);
        Ok(())
    }

    #[test]
    fn default_template_generates_without_a_legacy_minter() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let input = temp.path().join("genesis.json");
        let output = temp.path().join("zerostate.boc");
        write_default_config(&input, false)?;
        let mut value: serde_json::Value = serde_json::from_slice(&std::fs::read(&input)?)?;
        let validators = (1..=3)
            .map(|n| ed25519::PublicKey::from(&ed25519::SecretKey::from_bytes([n; 32])))
            .collect::<Vec<_>>();
        value["global_id"] = serde_json::json!(-239);
        value["config_public_key"] = serde_json::to_value(validators[0])?;
        value["validators"] = serde_json::to_value(validators)?;
        let config: ZerostateConfig = serde_json::from_value(value.clone())?;
        assert!(config.params.get::<ConfigParam2>()?.is_none());
        assert!(config.minter_public_key.is_none());
        std::fs::write(&input, serde_json::to_vec(&value)?)?;
        generate_zerostate(&input, &output, 1_700_000_000, false)?;
        assert!(output.exists());
        Ok(())
    }

    #[test]
    fn zerostate_generation_rejects_zero_or_missing_global_id() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let input = temp.path().join("config.json");
        let output = temp.path().join("zerostate.boc");
        let mut value = serde_json::to_value(ZerostateConfig::default())?;
        std::fs::write(&input, serde_json::to_vec(&value)?)?;
        let error = generate_zerostate(&input, &output, 1, false).unwrap_err();
        assert!(error.to_string().contains("global_id"), "{error:#}");
        assert!(!output.exists());

        value.as_object_mut().unwrap().remove("global_id");
        std::fs::write(&input, serde_json::to_vec(&value)?)?;
        let error = generate_zerostate(&input, &output, 1, false).unwrap_err();
        assert!(format!("{error:#}").contains("global_id"), "{error:#}");
        assert!(!output.exists());
        Ok(())
    }

    #[test]
    fn code_overrides_require_an_explicit_unaudited_choice() -> Result<()> {
        let changed = Cell::empty_cell();
        for (name, embedded) in [
            (
                "config_code",
                include_bytes!("../../../res/config_code.boc").as_slice(),
            ),
            (
                "elector_code",
                include_bytes!("../../../res/elector_code.boc").as_slice(),
            ),
        ] {
            let original = Boc::decode(embedded)?;
            check_code_override(name, Some(&original), embedded, false)?;
            let error = check_code_override(name, Some(&changed), embedded, false).unwrap_err();
            assert!(error.to_string().contains("--i-know-what-i-am-doing"));
            check_code_override(name, Some(&changed), embedded, true)?;
        }

        let temp = tempfile::tempdir()?;
        let input = temp.path().join("config.json");
        let output = temp.path().join("zerostate.boc");
        let mut config = ZerostateConfig {
            global_id: -239,
            ..Default::default()
        };
        config.config_code = Some(changed);
        std::fs::write(&input, serde_json::to_vec(&config)?)?;
        let error = generate_zerostate(&input, &output, 1, false).unwrap_err();
        assert!(error.to_string().contains("config_code"), "{error:#}");
        assert!(!output.exists());
        Ok(())
    }

    #[test]
    fn zerostate_exports_only_public_account_libraries() {
        const NOW: u32 = 1_700_000_000;

        let public_key = ed25519::PublicKey::from(&ed25519::SecretKey::from_bytes([0x42; 32]));
        let mut config = ZerostateConfig {
            config_public_key: Some(public_key),
            ..Default::default()
        };
        config.minter_public_key = Some(public_key);
        config
            .params
            .set_minter_address(&HashBytes([0; 32]))
            .unwrap();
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
            assert_eq!(lib.publishers.get(minter_address).unwrap(), Some(()));
        }
        for hash in &private_libraries {
            assert!(state.libraries.get(hash).unwrap().is_none());
        }

        let accounts = state.load_accounts().unwrap();
        let (_, minter) = accounts.get(minter_address).unwrap().unwrap();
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
                .set(*root.repr_hash(), SimpleLib {
                    public: *public,
                    root: root.clone(),
                })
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
        let mut config = ZerostateConfig {
            config_public_key: Some(key),
            ..Default::default()
        };
        config.validators = vec![key];
        config
            .params
            .set_minter_address(&HashBytes([0; 32]))
            .unwrap();
        config.prepare_config_params(D03_NOW).unwrap();

        // A custom minter with no libraries isolates the registry fixture. This
        // is a constructor fixture, not an operational minter replacement.
        let minter = config.params.get::<ConfigParam2>().unwrap().unwrap();
        assert!(
            config
                .accounts
                .insert(
                    minter,
                    d03_account(minter, Dict::new(), Cell::empty_cell()).into(),
                )
                .is_none()
        );
        config.add_required_accounts().unwrap();
        for (address, libraries) in holders {
            assert!(
                config
                    .accounts
                    .insert(
                        *address,
                        d03_account(*address, libraries.clone(), Cell::empty_cell()).into(),
                    )
                    .is_none()
            );
        }
        config
    }

    fn d03_roundtrip(config: ZerostateConfig) -> ShardStateUnsplit {
        let state = config.build_masterchain_state(D03_NOW).unwrap();
        let root = CellBuilder::build_from(&state).unwrap();
        BocRepr::decode::<ShardStateUnsplit, _>(Boc::encode(&root)).unwrap()
    }

    #[test]
    fn zerostate_rejects_public_library_under_wrong_key() {
        let root = CellBuilder::build_from(0x1234u32).unwrap();
        let mut libraries = Dict::new();
        libraries
            .set(HashBytes([0x99; 32]), SimpleLib { public: true, root })
            .unwrap();
        let holder = HashBytes([0xab; 32]);
        let error = d03_config(&[(holder, libraries)])
            .build_masterchain_state(D03_NOW)
            .unwrap_err();
        assert!(error.to_string().contains("does not match its root hash"));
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
        assert!(
            state
                .libraries
                .get(private_root.repr_hash())
                .unwrap()
                .is_none()
        );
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
        let mut config = ZerostateConfig {
            config_public_key: Some(key),
            ..Default::default()
        };
        config.minter_public_key = Some(key);
        config
            .params
            .set_minter_address(&HashBytes([0; 32]))
            .unwrap();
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
            assert!(
                config
                    .accounts
                    .insert(
                        owner,
                        d03_account(owner, libraries.clone(), reference.clone()).into(),
                    )
                    .is_none()
            );
            assert!(
                config
                    .accounts
                    .insert(
                        caller,
                        d03_account(caller, Dict::new(), reference.clone()).into(),
                    )
                    .is_none()
            );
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

#[cfg(test)]
mod launch_flow_test {
    use sha2::{Digest, Sha256};
    use tycho_executor::{Executor, ExecutorOutput, ExecutorParams, LoadMessage, ParsedConfig};
    use tycho_types::abi::{AbiValue, AbiVersion, FromAbi, WithAbiType};

    use super::*;

    struct GasParticipant {
        stake: Tokens,
        factor: u32,
        key: HashBytes,
    }

    impl Store for GasParticipant {
        fn store_into(
            &self,
            builder: &mut CellBuilder,
            context: &dyn CellContext,
        ) -> std::result::Result<(), tycho_types::error::Error> {
            self.stake.store_into(builder, context)?;
            builder.store_u32(100)?;
            builder.store_u32(self.factor)?;
            builder.store_u256(&self.key)?;
            builder.store_u256(&self.key)
        }
    }

    fn executor_params(config: &BlockchainConfig, now: u32) -> Result<ExecutorParams> {
        let capabilities = config.get_global_version()?.capabilities;
        Ok(ExecutorParams {
            block_unixtime: now,
            disable_delete_frozen_accounts: true,
            full_body_in_bounced: capabilities.contains(GlobalCapability::CapFullBodyInBounced),
            charge_action_fees_on_fail: true,
            strict_extra_currency: true,
            authority_marks_enabled: capabilities.contains(GlobalCapability::CapSuspendByMarks),
            vm_modifiers: tycho_vm::BehaviourModifiers {
                strict_ed25519_keys: true,
                signature_with_id: capabilities
                    .contains(GlobalCapability::CapSignatureWithId)
                    .then_some(-239),
                enable_signature_domains: capabilities
                    .contains(GlobalCapability::CapSignatureDomain),
                ..Default::default()
            },
            ..Default::default()
        })
    }

    fn config_from_account(state: &ShardAccount) -> Result<BlockchainConfig> {
        let account = state.load_account()?.context("config account is empty")?;
        crate::util::config::ConfigContract(&account).make_blockchain_config()
    }

    fn internal<M: LoadMessage>(
        address: &StdAddr,
        state: &ShardAccount,
        message: M,
        config: &BlockchainConfig,
        now: u32,
    ) -> Result<ExecutorOutput> {
        let parsed = ParsedConfig::parse(config.clone(), now)?;
        Executor::new(&executor_params(config, now)?, &parsed)
            .begin_ordinary(address, false, message, state)?
            .commit()
    }

    fn tick(
        address: &StdAddr,
        state: &ShardAccount,
        config: &BlockchainConfig,
        now: u32,
        kind: TickTock,
    ) -> Result<ExecutorOutput> {
        let parsed = ParsedConfig::parse(config.clone(), now)?;
        Executor::new(&executor_params(config, now)?, &parsed)
            .begin_tick_tock(address, kind, state)?
            .commit()
    }

    fn message(src: &StdAddr, dst: &StdAddr, body: Cell, amount: u128) -> OwnedMessage {
        OwnedMessage {
            info: MsgInfo::Int(IntMsgInfo {
                src: src.clone().into(),
                dst: dst.clone().into(),
                value: Tokens::new(amount).into(),
                bounce: false,
                ..Default::default()
            }),
            init: None,
            body: body.into(),
            layout: None,
        }
    }

    fn elector_data(
        state: &ShardAccount,
    ) -> Result<crate::util::elector::data::PartialElectorData> {
        let account = state.load_account()?.context("elector account is empty")?;
        let AccountState::Active(init) = account.state else {
            anyhow::bail!("elector is not active");
        };
        let data = init.data.context("elector has no data")?;
        let value = AbiValue::load_partial(
            &crate::util::elector::data::PartialElectorData::abi_type(),
            AbiVersion::V2_1,
            &mut data.as_slice()?,
        )?;
        crate::util::elector::data::PartialElectorData::from_abi(value)
    }

    #[test]
    fn embedded_elector_election_fits_half_production_special_gas() -> Result<()> {
        const ELECT_AT: u32 = 100_000;
        const PARTICIPANTS: usize = 1_095;
        let mut genesis = ZerostateConfig {
            global_id: -239,
            ..Default::default()
        };
        genesis.config_public_key =
            Some(ed25519::KeyPair::from(&ed25519::SecretKey::from_bytes([0x42; 32])).public_key);
        genesis.validators = (1..=13)
            .map(|n| ed25519::PublicKey::from(&ed25519::SecretKey::from_bytes([n; 32])))
            .collect();
        genesis.prepare_config_params(ELECT_AT)?;
        genesis.add_required_accounts()?;
        let state = genesis.build_masterchain_state(ELECT_AT)?;
        let config = state.load_custom()?.context("missing config")?.config;
        assert_eq!(config.get_validator_count_params()?.max_validators, 400);
        let gas_limit = config.get_gas_prices(true)?.special_gas_limit;
        assert_eq!(gas_limit, 100_000_000);
        let elector_hash = config.get_elector_address()?;
        let elector_addr = StdAddr::new(-1, elector_hash);
        let (_, mut elector_state) = state
            .load_accounts()?
            .get(elector_hash)?
            .context("missing elector account")?;

        let mut participants = Dict::<HashBytes, GasParticipant>::new();
        let mut total_stake = 0u128;
        for i in 0..PARTICIPANTS {
            let key = HashBytes::from(Sha256::digest(format!("elector-gas-{i}").as_bytes()));
            let stake = 10_000_000_000_000u128 + (i as u128 + 1) * 1_000_000_000;
            participants.set(key, GasParticipant {
                stake: Tokens::new(stake),
                factor: 65_536 + i as u32 * 17,
                key,
            })?;
            total_stake += stake;
        }
        let mut election = CellBuilder::new();
        election.store_u32(ELECT_AT)?;
        election.store_u32(ELECT_AT - 1)?;
        Tokens::new(10_000_000_000_000).store_into(&mut election, Cell::empty_context())?;
        Tokens::new(total_stake).store_into(&mut election, Cell::empty_context())?;
        participants.store_into(&mut election, Cell::empty_context())?;
        election.store_bit_zero()?; // failed
        election.store_bit_zero()?; // finished

        let mut data = CellBuilder::new();
        data.store_bit_one()?;
        data.store_reference(election.build()?)?;
        data.store_bit_zero()?; // credits
        data.store_bit_zero()?; // past elections
        Tokens::ZERO.store_into(&mut data, Cell::empty_context())?;
        data.store_u32(0)?;
        data.store_u256(&HashBytes::ZERO)?;
        let mut account = elector_state
            .load_account()?
            .context("missing elector account")?;
        account.balance.tokens = Tokens::new(100_000_000_000_000_000);
        let AccountState::Active(init) = &mut account.state else {
            anyhow::bail!("elector account is inactive");
        };
        init.data = Some(data.build()?);
        account.storage_stat.used = compute_storage_used(&account)?;
        elector_state.account = Lazy::new(&OptionalAccount(Some(account)))?;

        let output = tick(
            &elector_addr,
            &elector_state,
            &config,
            ELECT_AT,
            TickTock::Tick,
        )?;
        let transaction = output.transaction.load()?;
        let info = transaction.info.load()?;
        let TxInfo::TickTock(info) = info else {
            anyhow::bail!("expected tick transaction");
        };
        let ComputePhase::Executed(phase) = info.compute_phase else {
            anyhow::bail!("election compute phase was skipped");
        };
        let gas_used = phase.gas_used.into_inner();
        println!(
            "REAL_ELECTOR_GAS validators=400 participants={PARTICIPANTS} gas={gas_used} limit={gas_limit}"
        );
        assert_eq!(phase.exit_code, 0);
        assert_eq!(output.transaction_meta.out_msgs.len(), 1);
        assert!(gas_used <= gas_limit / 2);
        Ok(())
    }

    #[test]
    fn generated_launch_zerostate_runs_governance_and_election_round() -> Result<()> {
        const NOW: u32 = 1_700_000_000;
        const STAKE: u128 = 30_000_000_000_000;
        let master = ed25519::KeyPair::from(&ed25519::SecretKey::from_bytes([0x42; 32]));
        let validators = (1..=13)
            .map(|n| ed25519::KeyPair::from(&ed25519::SecretKey::from_bytes([n; 32])))
            .collect::<Vec<_>>();
        let wallet = StdAddr::new(-1, HashBytes([0xaa; 32]));
        let mut genesis = ZerostateConfig {
            global_id: -239,
            ..Default::default()
        };
        genesis.config_public_key = Some(master.public_key);
        genesis.validators = validators[..4].iter().map(|v| v.public_key).collect();
        genesis.prepare_config_params(NOW)?;
        genesis.add_required_accounts()?;
        let state = genesis.build_masterchain_state(NOW)?;
        let root = CellBuilder::build_from(&state)?;
        let state = BocRepr::decode::<ShardStateUnsplit, _>(Boc::encode(&root))?;
        let config_hash = state
            .load_custom()?
            .context("missing config")?
            .config
            .address;
        let config_addr = StdAddr::new(-1, config_hash);
        let elector_hash = state
            .load_custom()?
            .context("missing config")?
            .config
            .get_elector_address()?;
        let elector_addr = StdAddr::new(-1, elector_hash);
        let accounts = state.load_accounts()?;
        let (_, mut config_state) = accounts
            .get(config_hash)?
            .context("missing config account")?;
        let (_, mut elector_state) = accounts
            .get(elector_hash)?
            .context("missing elector account")?;
        let initial = config_from_account(&config_state)?;
        validate_config_candidate(&initial, None, NOW)?;
        let global = initial.get_global_version()?;
        assert!(
            global
                .capabilities
                .contains(GlobalCapability::CapSignatureWithId)
        );
        let context = SignatureContext {
            global_id: -239,
            capabilities: global.capabilities,
        };
        assert_eq!(initial.get_validator_count_params()?.max_validators, 400);

        let (master_message, _) = crate::cmd::tools::bc::create_message(
            0,
            &config_addr,
            crate::cmd::tools::bc::Action::SubmitParam {
                index: 3,
                value: CellBuilder::build_from(HashBytes([42; 32]))?,
            },
            &master,
            context,
            60,
        )?;
        let parsed = ParsedConfig::parse(initial.clone(), NOW)?;
        config_state = Executor::new(&executor_params(&initial, NOW)?, &parsed)
            .begin_ordinary(
                &config_addr,
                true,
                CellBuilder::build_from(master_message.as_ref())?,
                &config_state,
            )?
            .commit()?
            .new_state;
        let changed = config_from_account(&config_state)?;
        validate_config_candidate(&changed, Some(&initial), NOW)?;
        assert_eq!(changed.get_fee_collector_address()?, HashBytes([42; 32]));

        let raw = crate::util::config::ConfigContract::create_proposal_raw_content(
            40,
            Some(CellBuilder::build_from(43u32)?),
            None,
        );
        let proposal_hash = *raw.repr_hash();
        let body =
            crate::util::config::ConfigContract::create_proposal_payload(1, 1_000_000, raw, false);
        config_state = internal(
            &config_addr,
            &config_state,
            message(&wallet, &config_addr, body, 10_000_000_000),
            &changed,
            NOW,
        )?
        .new_state;
        for (index, validator) in validators[..4].iter().enumerate() {
            let account = config_state
                .load_account()?
                .context("missing config account")?;
            let proposal = crate::util::config::ConfigContract(&account)
                .get_proposal(&proposal_hash)?
                .context("proposal disappeared before quorum")?;
            let vote = crate::util::config::ConfigContract::create_vote_payload(
                index as u64 + 2,
                index as u16,
                &proposal_hash,
                &proposal.vset_id,
                proposal.instance_id,
                validator,
                context,
            );
            config_state = internal(
                &config_addr,
                &config_state,
                message(&wallet, &config_addr, vote, 1_000_000_000),
                &changed,
                NOW + 1,
            )?
            .new_state;
        }
        let account = config_state
            .load_account()?
            .context("missing config account")?;
        let proposal = crate::util::config::ConfigContract(&account)
            .get_proposal(&proposal_hash)?
            .context("proposal disappeared after first round")?;
        assert_eq!(proposal.wins, 1);

        elector_state =
            tick(&elector_addr, &elector_state, &changed, NOW, TickTock::Tick)?.new_state;
        let first = elector_data(&elector_state)?
            .current_election
            .context("no election")?
            .0;
        for validator in &validators {
            let (body, amount) = crate::cmd::elect::make_test_stake_message(
                &elector_addr,
                &wallet,
                validator,
                first.elect_at,
                STAKE,
                context,
            );
            elector_state = internal(
                &elector_addr,
                &elector_state,
                message(&wallet, &elector_addr, body, amount),
                &changed,
                NOW + 1,
            )?
            .new_state;
        }
        assert_eq!(
            elector_data(&elector_state)?
                .current_election
                .unwrap()
                .0
                .members
                .len(),
            13
        );
        let finish = tick(
            &elector_addr,
            &elector_state,
            &changed,
            first.elect_close,
            TickTock::Tick,
        )?;
        let next_message = finish
            .transaction_meta
            .out_msgs
            .first()
            .context("no new vset message")?
            .clone();
        elector_state = finish.new_state;
        config_state = internal(
            &config_addr,
            &config_state,
            next_message,
            &changed,
            first.elect_close,
        )?
        .new_state;
        let with_next = config_from_account(&config_state)?;
        validate_config_candidate(&with_next, Some(&changed), first.elect_close)?;
        let next = with_next
            .params
            .get::<ConfigParam36>()?
            .context("no next vset")?;
        assert_eq!(next.list.len(), 13);
        elector_state = tick(
            &elector_addr,
            &elector_state,
            &with_next,
            first.elect_close + 1,
            TickTock::Tick,
        )?
        .new_state;
        assert!(elector_data(&elector_state)?.current_election.is_none());
        config_state = tick(
            &config_addr,
            &config_state,
            &with_next,
            next.utime_since,
            TickTock::Tock,
        )?
        .new_state;
        let rotated = config_from_account(&config_state)?;
        validate_config_candidate(&rotated, Some(&with_next), next.utime_since)?;
        let rotated_vset = rotated.params.get::<ConfigParam34>()?.unwrap();
        assert_eq!(rotated_vset.list.len(), 13);

        for (index, description) in rotated_vset.list.iter().enumerate() {
            let validator = validators
                .iter()
                .find(|key| key.public_key.to_bytes() == description.public_key.0)
                .context("elected validator key not found")?;
            let account = config_state
                .load_account()?
                .context("missing config account")?;
            let Some(proposal) =
                crate::util::config::ConfigContract(&account).get_proposal(&proposal_hash)?
            else {
                break;
            };
            let vset_id = *rotated.params.get_raw_cell(34)?.unwrap().repr_hash();
            let vote = crate::util::config::ConfigContract::create_vote_payload(
                index as u64 + 20,
                index as u16,
                &proposal_hash,
                &vset_id,
                proposal.instance_id,
                validator,
                context,
            );
            config_state = internal(
                &config_addr,
                &config_state,
                message(&wallet, &config_addr, vote, 1_000_000_000),
                &rotated,
                next.utime_since + 1,
            )?
            .new_state;
        }
        let accepted = config_from_account(&config_state)?;
        validate_config_candidate(&accepted, Some(&rotated), next.utime_since + 1)?;
        let account = config_state
            .load_account()?
            .context("missing config account")?;
        let pending = crate::util::config::ConfigContract(&account).get_proposal(&proposal_hash)?;
        anyhow::ensure!(
            accepted.params.get_raw_cell(40)? == Some(CellBuilder::build_from(43u32)?),
            "proposal not accepted after second vset: {pending:?}"
        );
        assert!(
            crate::util::config::ConfigContract(&account)
                .get_proposal(&proposal_hash)?
                .is_none()
        );

        let first_past = elector_data(&elector_state)?
            .past_elections
            .get(&first.elect_at)
            .context("first frozen round is missing")?
            .unfreeze_at;
        let second_start =
            next.utime_until - accepted.get_election_timings()?.elections_start_before;
        elector_state = tick(
            &elector_addr,
            &elector_state,
            &accepted,
            second_start,
            TickTock::Tick,
        )?
        .new_state;
        let second = elector_data(&elector_state)?
            .current_election
            .context("second election did not start")?
            .0;
        for validator in &validators {
            let (body, amount) = crate::cmd::elect::make_test_stake_message(
                &elector_addr,
                &wallet,
                validator,
                second.elect_at,
                STAKE,
                context,
            );
            elector_state = internal(
                &elector_addr,
                &elector_state,
                message(&wallet, &elector_addr, body, amount),
                &accepted,
                second_start + 1,
            )?
            .new_state;
        }
        let finish = tick(
            &elector_addr,
            &elector_state,
            &accepted,
            second.elect_close,
            TickTock::Tick,
        )?;
        let next_message = finish
            .transaction_meta
            .out_msgs
            .first()
            .context("no second vset message")?
            .clone();
        elector_state = finish.new_state;
        config_state = internal(
            &config_addr,
            &config_state,
            next_message,
            &accepted,
            second.elect_close,
        )?
        .new_state;
        let with_second_next = config_from_account(&config_state)?;
        validate_config_candidate(&with_second_next, Some(&accepted), second.elect_close)?;
        let second_next = with_second_next
            .params
            .get::<ConfigParam36>()?
            .context("no second next vset")?;
        elector_state = tick(
            &elector_addr,
            &elector_state,
            &with_second_next,
            second.elect_close + 1,
            TickTock::Tick,
        )?
        .new_state;
        assert!(elector_data(&elector_state)?.current_election.is_none());
        config_state = tick(
            &config_addr,
            &config_state,
            &with_second_next,
            second_next.utime_since,
            TickTock::Tock,
        )?
        .new_state;
        let second_rotated = config_from_account(&config_state)?;
        validate_config_candidate(
            &second_rotated,
            Some(&with_second_next),
            second_next.utime_since,
        )?;
        assert!(second_rotated.params.get::<ConfigParam36>()?.is_none());
        elector_state = tick(
            &elector_addr,
            &elector_state,
            &second_rotated,
            second_next.utime_since + 1,
            TickTock::Tick,
        )?
        .new_state;
        let unfreeze_at = elector_data(&elector_state)?
            .past_elections
            .get(&first.elect_at)
            .context("first frozen round disappeared before unfreeze")?
            .unfreeze_at;
        assert!(unfreeze_at >= first_past);
        for _ in 0..4 {
            elector_state = tick(
                &elector_addr,
                &elector_state,
                &second_rotated,
                unfreeze_at + 1,
                TickTock::Tick,
            )?
            .new_state;
        }
        let unfrozen = elector_data(&elector_state)?;
        anyhow::ensure!(
            !unfrozen.past_elections.contains_key(&first.elect_at),
            "first round still frozen: active_id={}, past={:?}, unfreeze_at={}, now={}",
            unfrozen.active_id,
            unfrozen.past_elections,
            unfreeze_at,
            unfreeze_at + 1
        );
        assert!(unfrozen.credits.contains_key(&wallet.address));
        let (body, amount) = crate::cmd::elect::make_test_recover_message(&elector_addr);
        let recovered = internal(
            &elector_addr,
            &elector_state,
            message(&wallet, &elector_addr, body, amount),
            &second_rotated,
            unfreeze_at + 2,
        )?;
        elector_state = recovered.new_state;
        assert!(!recovered.transaction_meta.out_msgs.is_empty());
        assert!(
            !elector_data(&elector_state)?
                .credits
                .contains_key(&wallet.address)
        );
        Ok(())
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
