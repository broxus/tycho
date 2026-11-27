use tycho_block_util::queue::{QueueKey, QueuePartitionIdx};
use tycho_types::models::*;
use tycho_util::FastHashMap;

use super::CollatorStdImpl;
use crate::collator::types::BlockCollationDataBuilder;
#[test]
fn config_admission_keeps_previous_on_invalid_updates() -> anyhow::Result<()> {
    use anyhow::Context;
    use tycho_crypto::ed25519::{PublicKey, SecretKey};
    use tycho_types::cell::{Cell, CellBuilder, CellFamily, HashBytes};
    use tycho_types::dict::{Dict, build_dict_from_sorted_iter};
    use tycho_types::num::{Tokens, VarUint248};
    use tycho_types::prelude::{Boc, Store};

    use super::finalize::admit_config;

    let root = Boc::decode(include_bytes!("../../../../test/data/zerostate.boc"))
        .context("decode zerostate")?;
    let state = root
        .parse::<Box<ShardStateUnsplit>>()
        .context("parse zerostate")?;
    let previous = state
        .load_custom()
        .context("load state extra")?
        .unwrap()
        .config;
    let now = state.gen_utime;
    let validator = previous
        .get_current_validator_set()
        .context("load current set")?
        .list[0]
        .clone();

    let mut duplicate = previous.clone();
    let mut second = validator.clone();
    second.prev_total_weight = validator.weight;
    let set = ValidatorSet {
        utime_since: now,
        utime_until: now,
        main: 2u16.try_into()?,
        total_weight: validator.weight.checked_mul(2).unwrap(),
        list: vec![validator.clone(), second],
    };
    duplicate
        .params
        .set::<ConfigParam36>(&set)
        .context("store duplicate")?;
    assert_eq!(
        admit_config(&previous, Some(duplicate), now),
        (previous.clone(), false)
    );

    let mut weak = previous.clone();
    let mut weak_set = set.clone();
    weak_set.list[1].public_key = HashBytes([0; 32]);
    weak.params
        .set::<ConfigParam36>(&weak_set)
        .context("store weak")?;
    assert_eq!(
        admit_config(&previous, Some(weak), now),
        (previous.clone(), false)
    );

    let mut malformed_dict = previous.clone();
    let mut other = validator.clone();
    other.public_key = HashBytes(PublicKey::from(&SecretKey::from_bytes([0x42; 32])).to_bytes());
    let dict =
        build_dict_from_sorted_iter([(0u16, &validator), (1u16, &other)], Cell::empty_context())?;
    let mut builder = CellBuilder::new();
    builder.store_u8(0x12)?;
    builder.store_u32(now)?;
    builder.store_u32(now)?;
    builder.store_u16(1)?;
    builder.store_u16(1)?;
    builder.store_u64(validator.weight)?;
    dict.store_into(&mut builder, Cell::empty_context())?;
    malformed_dict
        .params
        .set_raw(37, builder.build()?)
        .context("store malformed dictionary")?;
    assert_eq!(
        admit_config(&previous, Some(malformed_dict), now),
        (previous.clone(), false)
    );

    let mut malformed_optional_set = previous.clone();
    malformed_optional_set.params.set_raw(38, Cell::default())?;
    assert_eq!(
        admit_config(&previous, Some(malformed_optional_set), now),
        (previous.clone(), false)
    );

    let mut invalid_burning = previous.clone();
    let mut burning = CellBuilder::new();
    burning.store_u8(1)?;
    burning.store_bit_zero()?;
    burning.store_u32(2)?;
    burning.store_u32(1)?;
    invalid_burning.params.set_raw(5, burning.build()?)?;
    assert_eq!(
        admit_config(&previous, Some(invalid_burning), now),
        (previous.clone(), false)
    );

    let mut missing_partitions = previous.clone();
    let mut collation = missing_partitions.get_collation_config()?;
    collation.msgs_exec_params.group_slots_fractions = Dict::new();
    missing_partitions.params.set_collation_config(&collation)?;
    assert_eq!(
        admit_config(&previous, Some(missing_partitions), now),
        (previous.clone(), false)
    );

    let mut zero_divisor = previous.clone();
    let mut collation = zero_divisor.get_collation_config()?;
    collation.wu_used_to_import_next_anchor = 0;
    zero_divisor.params.set_collation_config(&collation)?;
    assert_eq!(
        admit_config(&previous, Some(zero_divisor), now),
        (previous.clone(), false)
    );

    let mut zero_execute_divisor = previous.clone();
    let mut collation = zero_execute_divisor.get_collation_config()?;
    collation.work_units_params.execute.execute_delimiter = 0;
    zero_execute_divisor
        .params
        .set_collation_config(&collation)?;
    assert_eq!(
        admit_config(&previous, Some(zero_execute_divisor), now),
        (previous.clone(), false)
    );

    let mut zero_buffer = previous.clone();
    let mut collation = zero_buffer.get_collation_config()?;
    collation.msgs_exec_params.buffer_limit = 0;
    zero_buffer.params.set_collation_config(&collation)?;
    assert_eq!(
        admit_config(&previous, Some(zero_buffer), now),
        (previous.clone(), false)
    );

    for invalid_counts in [
        tycho_types::models::ValidatorCountParams {
            min_validators: 2,
            ..previous.params.get_validator_count_params()?
        },
        tycho_types::models::ValidatorCountParams {
            max_main_validators: 254,
            ..previous.params.get_validator_count_params()?
        },
        tycho_types::models::ValidatorCountParams {
            min_validators: 20,
            max_validators: 19,
            ..previous.params.get_validator_count_params()?
        },
    ] {
        let mut invalid = previous.clone();
        invalid.params.set_validator_count_params(&invalid_counts)?;
        assert_eq!(
            admit_config(&previous, Some(invalid), now),
            (previous.clone(), false)
        );
    }

    let mut undersized_buffer = previous.clone();
    let mut consensus = undersized_buffer.get_consensus_config()?;
    consensus.payload_batch_bytes = 1u32.try_into()?;
    consensus.payload_buffer_bytes = consensus.payload_batch_bytes;
    undersized_buffer.params.set_consensus_config(&consensus)?;
    assert_eq!(
        admit_config(&previous, Some(undersized_buffer), now),
        (previous.clone(), false)
    );

    let mut oversized_point = previous.clone();
    let mut consensus = oversized_point.get_consensus_config()?;
    consensus.payload_batch_bytes = u32::MAX.try_into()?;
    consensus.payload_buffer_bytes = u32::MAX.try_into()?;
    oversized_point.params.set_consensus_config(&consensus)?;
    assert_eq!(
        admit_config(&previous, Some(oversized_point), now),
        (previous.clone(), false)
    );

    let mut oversized_reward = previous.clone();
    let mut reward = oversized_reward.get_block_creation_rewards()?;
    reward.masterchain_block_fee = Tokens::new((1u128 << 64) + 1);
    oversized_reward
        .params
        .set_block_creation_rewards(&reward)?;
    assert_eq!(
        admit_config(&previous, Some(oversized_reward), now),
        (previous.clone(), false)
    );

    for target in [VarUint248::from_words(1, 0), VarUint248::from_words(1, 1)] {
        let mut candidate = previous.clone();
        candidate
            .params
            .set::<ConfigParam7>(&ExtraCurrencyCollection::try_from_iter([(7, target)])?)?;
        assert_eq!(
            admit_config(&previous, Some(candidate), now).1,
            target == VarUint248::from_words(1, 0)
        );
    }
    for amount in [
        VarUint248::new(1u128 << 64),
        VarUint248::new((1u128 << 64) + 1),
    ] {
        let mut candidate = previous.clone();
        candidate.params.set::<ConfigParam50>(&MintOnceConfig {
            mint_at: 10,
            delta: CurrencyCollection {
                tokens: Tokens::ZERO,
                other: ExtraCurrencyCollection::try_from_iter([(7, amount)])?,
            },
        })?;
        assert_eq!(
            admit_config(&previous, Some(candidate), now).1,
            amount == VarUint248::new(1u128 << 64)
        );
    }
    let mut overflow_trigger = previous.clone();
    overflow_trigger
        .params
        .set::<ConfigParam7>(&ExtraCurrencyCollection::try_from_iter([(
            7,
            VarUint248::MAX,
        )])?)?;
    overflow_trigger
        .params
        .set::<ConfigParam50>(&MintOnceConfig {
            mint_at: now + 1,
            delta: CurrencyCollection {
                tokens: Tokens::ZERO,
                other: ExtraCurrencyCollection::try_from_iter([(7, VarUint248::ONE)])?,
            },
        })?;
    assert_eq!(
        admit_config(&previous, Some(overflow_trigger), now),
        (previous.clone(), false)
    );

    let mut oversized_gas = previous.clone();
    let mut gas = oversized_gas.get_gas_prices(true)?;
    gas.gas_price = 1 << 48;
    oversized_gas.params.set_gas_prices(true, &gas)?;
    assert_eq!(
        admit_config(&previous, Some(oversized_gas), now),
        (previous.clone(), false)
    );

    let mut oversized_sizes = previous.clone();
    let mut sizes = tycho_executor::ParsedConfig::DEFAULT_SIZE_LIMITS_CONFIG;
    sizes.max_ext_msg_size = (8 << 20) + 1;
    oversized_sizes.params.set_size_limits(&sizes)?;
    assert_eq!(
        admit_config(&previous, Some(oversized_sizes), now),
        (previous.clone(), false)
    );

    let mut oversized_depth = previous.clone();
    let mut sizes = tycho_executor::ParsedConfig::DEFAULT_SIZE_LIMITS_CONFIG;
    sizes.max_vm_data_depth = 4097;
    oversized_depth.params.set_size_limits(&sizes)?;
    assert_eq!(
        admit_config(&previous, Some(oversized_depth), now),
        (previous.clone(), false)
    );

    let mut reversed_interval = previous.clone();
    let mut collation = reversed_interval.get_collation_config()?;
    collation.mc_block_max_interval_ms = 1;
    collation.mc_block_min_interval_ms = collation.mc_block_max_interval_ms + 1;
    reversed_interval.params.set_collation_config(&collation)?;
    assert_eq!(
        admit_config(&previous, Some(reversed_interval), now),
        (previous.clone(), false)
    );

    let mut malformed_slasher = previous.clone();
    malformed_slasher.params.set_raw(666, Cell::default())?;
    assert_eq!(
        admit_config(&previous, Some(malformed_slasher), now),
        (previous.clone(), false)
    );

    let mut missing_current = previous.clone();
    missing_current.params.remove(34)?;
    assert_eq!(
        admit_config(&previous, Some(missing_current), now),
        (previous.clone(), false)
    );

    let mut too_small = previous.clone();
    let small_set = ValidatorSet {
        utime_since: now,
        utime_until: now,
        main: 2u16.try_into()?,
        total_weight: 2,
        list: vec![
            ValidatorDescription {
                weight: 1,
                prev_total_weight: 0,
                ..validator.clone()
            },
            ValidatorDescription {
                public_key: HashBytes(
                    PublicKey::from(&SecretKey::from_bytes([0x43; 32])).to_bytes(),
                ),
                weight: 1,
                prev_total_weight: 1,
                ..validator.clone()
            },
        ],
    };
    too_small.params.set::<ConfigParam36>(&small_set)?;
    assert_eq!(
        admit_config(&previous, Some(too_small), now),
        (previous.clone(), false)
    );

    let mut too_large = previous.clone();
    let large_list = (1..=254u16)
        .map(|index| ValidatorDescription {
            public_key: HashBytes(
                PublicKey::from(&SecretKey::from_bytes([index as u8; 32])).to_bytes(),
            ),
            weight: 1,
            prev_total_weight: index as u64 - 1,
            ..validator.clone()
        })
        .collect();
    too_large.params.set::<ConfigParam36>(&ValidatorSet {
        utime_since: now,
        utime_until: now,
        main: 254u16.try_into()?,
        total_weight: 254,
        list: large_list,
    })?;
    assert_eq!(
        admit_config(&previous, Some(too_large), now),
        (previous.clone(), false)
    );

    let mut old_mandatory = previous.clone();
    old_mandatory.params.set_raw(42, Cell::default())?;
    old_mandatory.params.set_mandatory_params(&[42])?;
    let mut removed_mandatory = old_mandatory.clone();
    removed_mandatory.params.remove(42)?;
    removed_mandatory.params.set_mandatory_params(&[0])?;
    assert_eq!(
        admit_config(&old_mandatory, Some(removed_mandatory), now),
        (old_mandatory, false)
    );

    let mut valid = previous.clone();
    let mut reward = valid.get_block_creation_rewards()?;
    reward.masterchain_block_fee = Tokens::new(reward.masterchain_block_fee.into_inner() + 1);
    valid.params.set_block_creation_rewards(&reward)?;
    assert_eq!(
        admit_config(&previous, Some(valid.clone()), now),
        (valid, true)
    );

    Ok(())
}

#[test]
fn config_account_candidates_reach_masterchain_state_finalization() -> anyhow::Result<()> {
    use std::sync::Arc;

    use anyhow::Context;
    use tycho_block_util::state::{MinRefMcStateTracker, ShardStateStuff};
    use tycho_core::global_config::ZerostateId;
    use tycho_types::cell::{CellBuilder, CellFamily, HashBytes, Lazy};
    use tycho_types::prelude::{Boc, Store};

    use super::finalize::{FinalizeState, admission_validation_count, parse_config_account_data};
    use super::phase::Phase;
    use crate::collator::types::BlockCollationDataBuilder;
    use crate::types::CollatorConfig;

    let bytes = include_bytes!("../../../../test/data/zerostate.boc");
    let root = Boc::decode(bytes)?;
    let state = root.parse::<Box<ShardStateUnsplit>>()?;
    let zerostate = ZerostateId {
        seqno: state.seqno,
        root_hash: *root.repr_hash(),
        file_hash: Boc::file_hash_blake(bytes),
    };
    let prev_state = ShardStateStuff::from_root(
        &zerostate.as_block_id(),
        root,
        MinRefMcStateTracker::new().insert(&state),
    )?;
    let previous = prev_state.state_extra()?.config.clone();

    // Model the config account's post-transaction data layout. Finalization
    // parses its first reference into the candidate configuration.
    let from_account_data = |candidate: &BlockchainConfig| -> anyhow::Result<BlockchainConfig> {
        let mut data = CellBuilder::new();
        data.store_reference(
            candidate
                .params
                .as_dict()
                .root()
                .clone()
                .context("empty params")?,
        )?;
        data.store_u32(0)?;
        data.store_u256(&HashBytes::ZERO)?;
        data.store_bit_zero()?;
        let data = data.build()?;
        Ok(BlockchainConfig {
            address: previous.address,
            params: parse_config_account_data(&data).context("valid config account data")?,
        })
    };

    assert!(parse_config_account_data(&tycho_types::cell::Cell::default()).is_none());
    assert!(parse_config_account_data(&tycho_types::cell::Cell::default()).is_none());

    let finalize = |prev_state: &ShardStateStuff,
                    candidate: BlockchainConfig|
     -> anyhow::Result<McStateExtra> {
        let mut builder = BlockCollationDataBuilder::new(
            BlockIdShort {
                shard: ShardIdent::MASTERCHAIN,
                seqno: prev_state.block_id().seqno + 1,
            },
            HashBytes::ZERO,
            prev_state.block_id().seqno,
            (prev_state.state().gen_utime as u64 + 1) * 1000,
            HashBytes::ZERO,
            None,
        );
        builder.set_shards(
            prev_state
                .shards()?
                .iter()
                .map(|entry| entry.map(|(id, descr)| (id, Box::new(descr))))
                .collect::<Result<_, _>>()?,
        );
        let limits = prev_state.config_params()?.get_block_limits(true)?;
        let mut data = builder.build(prev_state.state().gen_lt, limits);
        let (extra, _) = Phase::<FinalizeState>::create_mc_state_extra(
            &mut data,
            0,
            Some(from_account_data(&candidate)?),
            prev_state,
            0,
            Arc::new(CollatorConfig::default()),
            zerostate,
        )?;
        Ok(extra)
    };

    let mut invalid = previous.clone();
    let mut collation = invalid.get_collation_config()?;
    collation.wu_used_to_import_next_anchor = 0;
    invalid.params.set_collation_config(&collation)?;
    let first = finalize(&prev_state, invalid.clone())?;
    let validation_count = admission_validation_count(&previous, &invalid);
    assert!(validation_count > 0);
    assert_eq!(first.config, previous);
    assert!(!first.after_key_block);
    assert_eq!(
        first.validator_info.validator_list_hash_short,
        prev_state
            .state_extra()?
            .validator_info
            .validator_list_hash_short
    );
    assert_eq!(
        first.validator_info.catchain_seqno,
        prev_state.state_extra()?.validator_info.catchain_seqno
    );

    // Recreate the state an applier would obtain from the authenticated
    // state extra, then process the same divergent account data again.
    let mut next_state = prev_state.state().clone();
    next_state.seqno += 1;
    next_state.gen_utime += 1;
    next_state.custom = Some(Lazy::new(&first)?);
    let next_root = CellBuilder::build_from(&next_state)?;
    let next_id = BlockId {
        shard: ShardIdent::MASTERCHAIN,
        seqno: next_state.seqno,
        root_hash: *next_root.repr_hash(),
        file_hash: Boc::file_hash_blake(Boc::encode(&next_root)),
    };
    let next = ShardStateStuff::from_state_and_root(
        &next_id,
        Box::new(next_state),
        next_root,
        MinRefMcStateTracker::new().insert_untracked(),
    )?;
    let second = finalize(&next, invalid.clone())?;
    assert_eq!(second.config, previous);
    assert!(!second.after_key_block);
    assert_eq!(
        admission_validation_count(&previous, &invalid),
        validation_count
    );

    use tycho_crypto::ed25519::{PublicKey, SecretKey};
    use tycho_types::dict::build_dict_from_sorted_iter;
    let validator = previous.get_current_validator_set()?.list[0].clone();
    let distinct_key = HashBytes(PublicKey::from(&SecretKey::from_bytes([0x43; 32])).to_bytes());
    let small_set = ValidatorSet {
        utime_since: prev_state.state().gen_utime,
        utime_until: prev_state.state().gen_utime,
        main: 2u16.try_into()?,
        total_weight: 2,
        list: vec![
            ValidatorDescription {
                weight: 1,
                prev_total_weight: 0,
                ..validator.clone()
            },
            ValidatorDescription {
                public_key: distinct_key,
                weight: 1,
                prev_total_weight: 1,
                ..validator.clone()
            },
        ],
    };
    let mut cases = Vec::new();
    let mut subset_too_small = previous.clone();
    subset_too_small.params.set::<ConfigParam36>(&small_set)?;
    cases.push(("subset too small", subset_too_small));

    let mut duplicate = previous.clone();
    let mut duplicate_set = small_set.clone();
    duplicate_set.list[1].public_key = validator.public_key;
    duplicate.params.set::<ConfigParam36>(&duplicate_set)?;
    cases.push(("duplicate key", duplicate));

    let mut weak = previous.clone();
    let mut weak_set = small_set.clone();
    weak_set.list[1].public_key = HashBytes::ZERO;
    weak.params.set::<ConfigParam36>(&weak_set)?;
    cases.push(("small-order key", weak));

    let mut malformed_dict = previous.clone();
    let mut other = validator.clone();
    other.public_key = distinct_key;
    let dict = build_dict_from_sorted_iter(
        [(0u16, &validator), (1u16, &other)],
        tycho_types::cell::Cell::empty_context(),
    )?;
    let mut builder = CellBuilder::new();
    builder.store_u8(0x12)?;
    builder.store_u32(prev_state.state().gen_utime)?;
    builder.store_u32(prev_state.state().gen_utime)?;
    builder.store_u16(1)?;
    builder.store_u16(1)?;
    builder.store_u64(validator.weight)?;
    dict.store_into(&mut builder, tycho_types::cell::Cell::empty_context())?;
    malformed_dict.params.set_raw(37, builder.build()?)?;
    cases.push(("malformed dictionary", malformed_dict));

    let mut malformed_slasher = previous.clone();
    malformed_slasher
        .params
        .set_raw(666, tycho_types::cell::Cell::default())?;
    cases.push(("malformed slasher", malformed_slasher));

    let mut removed_mandatory = previous.clone();
    removed_mandatory.params.remove(14)?;
    removed_mandatory.params.set_mandatory_params(&[0])?;
    cases.push(("removed mandatory", removed_mandatory));

    for (name, candidate) in cases {
        let first = finalize(&prev_state, candidate.clone()).with_context(|| name.to_owned())?;
        let validation_count = admission_validation_count(&previous, &candidate);
        assert!(validation_count > 0, "{name}");
        assert_eq!(first.config, previous, "{name}");
        assert!(!first.after_key_block, "{name}");
        let second = finalize(&next, candidate.clone()).with_context(|| name.to_owned())?;
        assert_eq!(
            admission_validation_count(&previous, &candidate),
            validation_count,
            "{name} was revalidated"
        );
        assert_eq!(second.config, previous, "{name} next block");
        assert!(!second.after_key_block, "{name} next block");
    }

    let mut valid = previous.clone();
    let mut reward = valid.get_block_creation_rewards()?;
    reward.masterchain_block_fee =
        tycho_types::num::Tokens::new(reward.masterchain_block_fee.into_inner() + 1);
    valid.params.set_block_creation_rewards(&reward)?;
    let accepted = finalize(&next, valid.clone())?;
    assert_eq!(accepted.config, valid);
    assert!(accepted.after_key_block);

    // The next block reads the same parameters from the config contract.
    // Its state must match the contract, without an output-only config value
    // that would turn this unchanged candidate into another key block.
    let mut after_accepted = next.state().clone();
    after_accepted.seqno += 1;
    after_accepted.gen_utime += 1;
    after_accepted.custom = Some(Lazy::new(&accepted)?);
    let after_accepted_root = CellBuilder::build_from(&after_accepted)?;
    let after_accepted_id = BlockId {
        shard: ShardIdent::MASTERCHAIN,
        seqno: after_accepted.seqno,
        root_hash: *after_accepted_root.repr_hash(),
        file_hash: Boc::file_hash_blake(Boc::encode(&after_accepted_root)),
    };
    let after_accepted_state = ShardStateStuff::from_state_and_root(
        &after_accepted_id,
        Box::new(after_accepted),
        after_accepted_root,
        MinRefMcStateTracker::new().insert_untracked(),
    )?;
    let unchanged = finalize(&after_accepted_state, valid.clone())?;
    assert_eq!(unchanged.config, valid);
    assert!(!unchanged.after_key_block);
    Ok(())
}

use crate::types::ProcessedToByPartitions;

#[test]
fn burned_shard_fees_are_not_recovered() -> anyhow::Result<()> {
    use std::num::NonZeroU32;

    use anyhow::Context;
    use tycho_types::cell::HashBytes;
    use tycho_types::num::Tokens;

    let mut config = BlockchainConfig::new_empty(HashBytes([1; 32]));
    config
        .set_burning_config(&BurningConfig {
            blackhole_addr: None,
            fee_burn_num: 1,
            fee_burn_denom: NonZeroU32::new(2).unwrap(),
        })
        .context("set burning config")?;
    config
        .set_fee_collector_address(&HashBytes([2; 32]))
        .context("set collector")?;
    config
        .set_gas_prices(true, &GasLimitsPrices {
            gas_price: 1 << 16,
            ..Default::default()
        })
        .context("set gas prices")?;
    config
        .set_block_creation_rewards(&BlockCreationRewards {
            masterchain_block_fee: Tokens::ZERO,
            basechain_block_fee: Tokens::ZERO,
        })
        .context("set rewards")?;

    let mut builder = BlockCollationDataBuilder::new(
        BlockIdShort {
            shard: ShardIdent::MASTERCHAIN,
            seqno: 1,
        },
        HashBytes::ZERO,
        0,
        0,
        HashBytes::ZERO,
        None,
    );
    builder
        .store_shard_fees(ShardIdent::new_full(0), ShardFeeCreated {
            fees: Tokens::new(4_000_000_000).into(),
            create: CurrencyCollection::ZERO,
        })
        .context("store shard fees")?;
    let limits = BlockParamLimits {
        underload: 0,
        soft_limit: 0,
        hard_limit: 0,
    };
    let mut data = builder.build(0, BlockLimits {
        bytes: limits,
        gas: limits,
        lt_delta: limits,
    });

    CollatorStdImpl::init_value_flow(
        &config,
        &CurrencyCollection::ZERO,
        &CurrencyCollection::ZERO,
        &CurrencyCollection::ZERO,
        &mut data,
    )
    .context("init value flow")?;
    assert_eq!(data.value_flow.burned.tokens, Tokens::new(2_000_000_000));
    let mut fee_pool = CurrencyCollection::ZERO;
    fee_pool
        .try_add_assign(&data.value_flow.fees_collected)
        .context("add collected fees")?;
    fee_pool
        .try_sub_assign(&data.value_flow.recovered)
        .context("subtract recovered fees")?;
    assert_eq!(fee_pool, CurrencyCollection::ZERO);
    Ok(())
}

fn calculate_min_internals_processed_to_for_shard(
    shard_id: &ShardIdent,
    shard_min_processed_to: Option<QueueKey>,
    mc_data_min_processed_to: Option<QueueKey>,
    mc_data_shards_processed_to: &FastHashMap<ShardIdent, (bool, ProcessedToByPartitions)>,
) -> Option<QueueKey> {
    fn find_min_processed_to(
        mc_data_shards_processed_to: &FastHashMap<ShardIdent, (bool, ProcessedToByPartitions)>,
        shard_id: &ShardIdent,
        min_processed_to: &mut Option<QueueKey>,
        skip_condition: impl Fn(&ShardIdent) -> bool,
    ) {
        for (shard, (_, processed_to_by_partitions)) in mc_data_shards_processed_to {
            if skip_condition(shard) {
                continue;
            }

            for partition_processed_to in processed_to_by_partitions.values() {
                if let Some(to_key) = partition_processed_to.get(shard_id) {
                    *min_processed_to = match *min_processed_to {
                        Some(min) => Some(min.min(*to_key)),
                        None => Some(*to_key),
                    };
                }
            }
        }
    }

    let mut min_processed_to: Option<QueueKey> = None;

    if shard_id.is_masterchain() {
        find_min_processed_to(
            mc_data_shards_processed_to,
            shard_id,
            &mut min_processed_to,
            |_| false,
        );

        // Combine with current and masterchain values
        min_processed_to = [shard_min_processed_to, min_processed_to]
            .into_iter()
            .flatten()
            .min();
    } else {
        find_min_processed_to(
            mc_data_shards_processed_to,
            shard_id,
            &mut min_processed_to,
            |shard| shard == shard_id || shard.is_masterchain(),
        );

        // Combine with current and masterchain values and shard values
        min_processed_to = [
            shard_min_processed_to,
            min_processed_to,
            mc_data_min_processed_to,
        ]
        .into_iter()
        .flatten()
        .min();
    }

    min_processed_to
}

#[test]
fn test_calculate_min_processed_to_masterchain() {
    // Mock data for masterchain test
    let shard_id = ShardIdent::MASTERCHAIN;

    let current_processed_to = Some(QueueKey::max_for_lt(5));
    let mc_processed_to = Some(QueueKey::max_for_lt(5));

    let updated_shard = ShardIdent::new_full(0);
    let not_updated_shard = ShardIdent::new_full(1);

    let mut mc_data_shards_processed_to_by_partitions = FastHashMap::default();

    let mut processed_to_by_partitions = ProcessedToByPartitions::default();
    processed_to_by_partitions.insert(
        QueuePartitionIdx(0),
        [(shard_id, QueueKey::max_for_lt(4))].into_iter().collect(),
    );
    processed_to_by_partitions.insert(
        QueuePartitionIdx(1),
        [(shard_id, QueueKey::max_for_lt(3))].into_iter().collect(),
    );

    // check updated
    mc_data_shards_processed_to_by_partitions
        .insert(updated_shard, (true, processed_to_by_partitions.clone()));

    let result = calculate_min_internals_processed_to_for_shard(
        &shard_id,
        current_processed_to,
        mc_processed_to,
        &mc_data_shards_processed_to_by_partitions,
    );

    // updated shard should override current_processed_to
    assert_eq!(result, Some(QueueKey::max_for_lt(3)));

    // check not updated.
    mc_data_shards_processed_to_by_partitions.clear();
    mc_data_shards_processed_to_by_partitions
        .insert(not_updated_shard, (false, processed_to_by_partitions));

    let result = calculate_min_internals_processed_to_for_shard(
        &shard_id,
        current_processed_to,
        mc_processed_to,
        &mc_data_shards_processed_to_by_partitions,
    );

    // not updated shard should override current_processed_to too
    assert_eq!(result, Some(QueueKey::max_for_lt(3)));
}

#[test]
fn test_calculate_min_processed_to_shard() {
    // Mock data for shard test
    let shard_id = ShardIdent::new_full(2);

    let current_processed_to = Some(QueueKey::max_for_lt(11));

    let updated_shard = ShardIdent::new_full(3);
    let not_updated_shard = ShardIdent::new_full(4);

    let mut mc_data_shards_processed_to_by_partitions = FastHashMap::default();

    // Check updated shard
    let mut processed_to_by_partitions = ProcessedToByPartitions::default();
    processed_to_by_partitions.insert(
        QueuePartitionIdx(0),
        [(shard_id, QueueKey::max_for_lt(8))].into_iter().collect(),
    );
    processed_to_by_partitions.insert(
        QueuePartitionIdx(1),
        [(shard_id, QueueKey::max_for_lt(7))].into_iter().collect(),
    );

    mc_data_shards_processed_to_by_partitions
        .insert(updated_shard, (true, processed_to_by_partitions.clone()));

    let mc_processed_to = Some(QueueKey::max_for_lt(9));

    let result = calculate_min_internals_processed_to_for_shard(
        &shard_id,
        current_processed_to,
        mc_processed_to,
        &mc_data_shards_processed_to_by_partitions,
    );

    // Updated shard should override current_processed_to
    assert_eq!(result, Some(QueueKey::max_for_lt(7)));

    // Check not updated shard
    mc_data_shards_processed_to_by_partitions.clear();
    mc_data_shards_processed_to_by_partitions
        .insert(not_updated_shard, (false, processed_to_by_partitions));

    let mc_processed_to = Some(QueueKey::max_for_lt(12));

    let result = calculate_min_internals_processed_to_for_shard(
        &shard_id,
        current_processed_to,
        mc_processed_to,
        &mc_data_shards_processed_to_by_partitions,
    );

    // Not updated shard should override current_processed_to too
    assert_eq!(result, Some(QueueKey::max_for_lt(7)));

    // Verify combination with masterchain value
    let mut processed_to_by_partitions = ProcessedToByPartitions::default();
    processed_to_by_partitions.insert(
        QueuePartitionIdx(0),
        [(shard_id, QueueKey::max_for_lt(12))].into_iter().collect(),
    );
    processed_to_by_partitions.insert(
        QueuePartitionIdx(1),
        [(shard_id, QueueKey::max_for_lt(10))].into_iter().collect(),
    );

    mc_data_shards_processed_to_by_partitions.clear();
    mc_data_shards_processed_to_by_partitions
        .insert(updated_shard, (true, processed_to_by_partitions.clone()));

    let mc_processed_to = Some(QueueKey::max_for_lt(9));

    let result = calculate_min_internals_processed_to_for_shard(
        &shard_id,
        current_processed_to,
        mc_processed_to,
        &mc_data_shards_processed_to_by_partitions,
    );

    // Minimum value from master should be returned
    assert_eq!(result, Some(QueueKey::max_for_lt(9)));
}

#[test]
fn min_processed_to_requires_every_top_and_partition() {
    use crate::types::processed_upto::find_min_processed_to_by_shards;

    let master = ShardIdent::MASTERCHAIN;
    let shard = ShardIdent::new_full(0);
    let mut all_tops = FastHashMap::from_iter([
        (
            master,
            (
                true,
                FastHashMap::from_iter([
                    (
                        QueuePartitionIdx(0),
                        [(master, QueueKey::max_for_lt(50))].into_iter().collect(),
                    ),
                    (
                        QueuePartitionIdx(1),
                        [(master, QueueKey::max_for_lt(50))].into_iter().collect(),
                    ),
                ]),
            ),
        ),
        (
            shard,
            (
                false,
                FastHashMap::from_iter([
                    (
                        QueuePartitionIdx(0),
                        [(shard, QueueKey::max_for_lt(20))].into_iter().collect(),
                    ),
                    (
                        QueuePartitionIdx(1),
                        [(shard, QueueKey::max_for_lt(20))].into_iter().collect(),
                    ),
                ]),
            ),
        ),
    ]);

    let missing_source = find_min_processed_to_by_shards(&all_tops);
    assert_eq!(missing_source[&master], QueueKey::default());

    let (_, shard_partitions) = all_tops.get_mut(&shard).unwrap();
    for partition in shard_partitions.values_mut() {
        partition.insert(master, QueueKey::max_for_lt(60));
    }
    let complete = find_min_processed_to_by_shards(&all_tops);
    assert_eq!(complete[&master], QueueKey::max_for_lt(50));

    all_tops
        .get_mut(&shard)
        .unwrap()
        .1
        .remove(&QueuePartitionIdx(1));
    let missing_partition = find_min_processed_to_by_shards(&all_tops);
    assert_eq!(missing_partition[&master], QueueKey::default());
}

#[test]
fn test_unified_min_processed_to_calculation() {
    use crate::types::ShardDescriptionShort;
    use crate::types::processed_upto::{
        build_all_shards_processed_to_by_partitions, find_min_processed_to_by_shards,
    };

    // Test masterchain case
    let shard_id = ShardIdent::MASTERCHAIN;
    let next_block_id_short = BlockIdShort {
        shard: shard_id,
        seqno: 100,
    };

    let current_processed_to_by_partitions = {
        let mut map = ProcessedToByPartitions::default();
        map.insert(
            QueuePartitionIdx(0),
            [(shard_id, QueueKey::max_for_lt(5))].into_iter().collect(),
        );
        map.insert(
            QueuePartitionIdx(1),
            [(shard_id, QueueKey::max_for_lt(5))].into_iter().collect(),
        );
        map
    };

    let mc_processed_to_by_partitions = current_processed_to_by_partitions.clone();

    let updated_shard = ShardIdent::new_full(0);
    let mut mc_data_shards_processed_to = FastHashMap::default();
    let mut test_processed_to = ProcessedToByPartitions::default();
    test_processed_to.insert(
        QueuePartitionIdx(0),
        [(shard_id, QueueKey::max_for_lt(4))].into_iter().collect(),
    );
    test_processed_to.insert(
        QueuePartitionIdx(1),
        [(shard_id, QueueKey::max_for_lt(3))].into_iter().collect(),
    );
    mc_data_shards_processed_to.insert(updated_shard, (true, test_processed_to));

    let mc_shards = vec![(updated_shard, ShardDescriptionShort::default())];

    // Test new approach
    let all_shards_processed_to = build_all_shards_processed_to_by_partitions(
        next_block_id_short,
        current_processed_to_by_partitions.clone(),
        mc_processed_to_by_partitions,
        mc_data_shards_processed_to.clone(),
        &mc_shards,
    );

    let min_by_shards = find_min_processed_to_by_shards(&all_shards_processed_to);
    let unified_result = min_by_shards.get(&shard_id).cloned();

    // Test legacy approach
    let legacy_result = calculate_min_internals_processed_to_for_shard(
        &shard_id,
        Some(QueueKey::max_for_lt(5)),
        Some(QueueKey::max_for_lt(5)),
        &mc_data_shards_processed_to,
    );

    // Both should produce the same result
    assert_eq!(unified_result, legacy_result);
    assert_eq!(unified_result, Some(QueueKey::max_for_lt(3)));
}

#[test]
fn test_unified_min_processed_to_calculation_shard() {
    use crate::types::ShardDescriptionShort;
    use crate::types::processed_upto::{
        build_all_shards_processed_to_by_partitions, find_min_processed_to_by_shards,
    };

    // Test shard case shard
    let shard_id = ShardIdent::new_full(0);
    let next_block_id_short = BlockIdShort {
        shard: shard_id,
        seqno: 100,
    };

    // Create test data for shard block
    let current_processed_to_by_partitions = {
        let mut map = ProcessedToByPartitions::default();
        map.insert(
            QueuePartitionIdx(0),
            [(shard_id, QueueKey::max_for_lt(11))].into_iter().collect(),
        );
        map.insert(
            QueuePartitionIdx(1),
            [(shard_id, QueueKey::max_for_lt(11))].into_iter().collect(),
        );
        map
    };

    let mc_processed_to_by_partitions = {
        let mut map = ProcessedToByPartitions::default();
        map.insert(
            QueuePartitionIdx(0),
            [(shard_id, QueueKey::max_for_lt(9))].into_iter().collect(),
        );
        map.insert(
            QueuePartitionIdx(1),
            [(shard_id, QueueKey::max_for_lt(9))].into_iter().collect(),
        );
        map
    };

    let updated_shard = ShardIdent::new_full(3);
    let mut mc_data_shards_processed_to = FastHashMap::default();
    let mut test_processed_to = ProcessedToByPartitions::default();
    test_processed_to.insert(
        QueuePartitionIdx(0),
        [(shard_id, QueueKey::max_for_lt(8))].into_iter().collect(),
    );
    test_processed_to.insert(
        QueuePartitionIdx(1),
        [(shard_id, QueueKey::max_for_lt(7))].into_iter().collect(),
    );
    mc_data_shards_processed_to.insert(updated_shard, (true, test_processed_to));

    let mc_shards = vec![
        (updated_shard, ShardDescriptionShort::default()),
        (shard_id, ShardDescriptionShort {
            seqno: 99,
            top_sc_block_updated: true,
            ..Default::default()
        }),
    ];

    // Test new approach
    let all_shards_processed_to = build_all_shards_processed_to_by_partitions(
        next_block_id_short,
        current_processed_to_by_partitions.clone(),
        mc_processed_to_by_partitions.clone(),
        mc_data_shards_processed_to.clone(),
        &mc_shards,
    );

    let min_by_shards = find_min_processed_to_by_shards(&all_shards_processed_to);
    let unified_result = min_by_shards.get(&shard_id).cloned();

    // Test legacy approach
    let legacy_result = calculate_min_internals_processed_to_for_shard(
        &shard_id,
        Some(QueueKey::max_for_lt(11)), // current_processed_to
        Some(QueueKey::max_for_lt(9)),  // mc_data_min_processed_to
        &mc_data_shards_processed_to,
    );

    // Both should produce the same result
    assert_eq!(unified_result, legacy_result);
    // For shard blocks, minimum should be from updated shard partitions (7)
    assert_eq!(unified_result, Some(QueueKey::max_for_lt(7)));
}

#[tokio::test]
async fn masterchain_external_shared_libraries_are_skipped() -> anyhow::Result<()> {
    use std::str::FromStr;
    use std::sync::Arc;

    use tycho_asm_macros::tvmasm;
    use tycho_block_util::message::ExtMsgRepr;
    use tycho_executor::{ExecutorParams, ParsedConfig};
    use tycho_types::boc::Boc;
    use tycho_types::cell::{Cell, CellBuilder, CellFamily, CellSlice, HashBytes, Lazy};
    use tycho_types::dict::Dict;
    use tycho_types::num::Tokens;
    use tycho_types::prelude::Store;

    use crate::collator::do_collate::work_units::ExecuteWu;
    use crate::collator::execution_manager::{MessagesExecutor, TransactionResult};
    use crate::collator::messages_buffer::{IncludeAllMessages, MessageGroup, MessagesBuffer};
    use crate::collator::types::{ParsedMessage, PrevData, ShardAccountStuff};
    use crate::test_utils::prepare_test_storage;
    use crate::types::McData;

    fn shared_libraries(depth: u16) -> anyhow::Result<Dict<HashBytes, SimpleLib>> {
        let remaining = 256 - depth;
        let mut leaf = CellBuilder::new();
        leaf.store_bit_one()?;
        leaf.store_bit_one()?;
        leaf.store_bit_zero()?;
        leaf.store_uint(remaining as u64, (16 - remaining.leading_zeros()) as u16)?;
        SimpleLib {
            root: Cell::empty_cell(),
            public: false,
        }
        .store_into(&mut leaf, Cell::empty_context())?;
        let mut root = leaf.build()?;
        for _ in 0..depth {
            let mut fork = CellBuilder::new();
            fork.store_bit_zero()?;
            fork.store_bit_zero()?;
            fork.store_reference(root.clone())?;
            fork.store_reference(root)?;
            root = fork.build()?;
        }
        Ok(Dict::from_raw(Some(root)))
    }

    let (storage, _temp_dir) = prepare_test_storage().await?;
    let block_id =
        BlockId::from_str(include_str!("../../../../test/data/first_block_id.txt").trim())?;
    let state = storage
        .shard_state_storage()
        .load_state(block_id.seqno, &block_id)
        .await?;
    let mc_data = McData::load_from_state(&state, None, Default::default())?;
    let (prev, _) = PrevData::build(vec![state], vec![HashBytes::ZERO])?;
    let config = Arc::new(ParsedConfig::parse(
        mc_data.config.clone(),
        mc_data.gen_chain_time as u32,
    )?);
    let params = Arc::new(ExecutorParams {
        libraries: mc_data.libraries.clone(),
        block_unixtime: mc_data.gen_chain_time as u32,
        block_lt: mc_data.gen_lt,
        strict_extra_currency: true,
        ..Default::default()
    });
    let wu_params = mc_data
        .config
        .get_collation_config()?
        .work_units_params
        .execute;

    let mut all_skipped = true;
    for depth in [16, 20] {
        let init = StateInit {
            code: Some(Boc::decode(tvmasm!("ACCEPT"))?),
            libraries: shared_libraries(depth)?,
            ..Default::default()
        };
        let address = StdAddr::new(-1, *CellBuilder::build_from(&init)?.repr_hash());
        let info = ExtInMsgInfo {
            dst: address.clone().into(),
            ..Default::default()
        };
        let cell = CellBuilder::build_from(BaseMessage {
            info: MsgInfo::ExtIn(info.clone()),
            init: Some(init.into()),
            body: CellSlice::default(),
            layout: None,
        })?;
        let admitted = ExtMsgRepr::validate(Boc::encode(&cell))?;
        assert_eq!(admitted.repr_hash(), cell.repr_hash());
        let parsed = ParsedMessage::from_ext(info, admitted, true, mc_data.gen_chain_time);
        if depth == 16 {
            let mut buffer = MessagesBuffer::default();
            buffer.add_message(parsed.clone());
            let mut group = MessageGroup::default();
            buffer.fill_message_group(
                &mut group,
                1,
                1,
                &mut Default::default(),
                |_| (false, 0),
                IncludeAllMessages,
            );
            let mut empty_executor = MessagesExecutor::new(
                ShardIdent::MASTERCHAIN,
                mc_data.gen_lt + 1,
                config.clone(),
                params.clone(),
                prev.observable_accounts().clone(),
                wu_params.clone(),
            );
            let empty_result = empty_executor.execute_group(group, &mut ExecuteWu::default())?;
            eprintln!("absent account: skipped={}", empty_result.ext_msgs_skipped);
            assert_eq!(empty_result.ext_msgs_skipped, 1);
            assert!(empty_result.items.is_empty());
        }
        let account = ShardAccount {
            account: Lazy::new(&OptionalAccount(Some(Account {
                address: address.clone().into(),
                storage_stat: StorageInfo::default(),
                last_trans_lt: 1001,
                balance: Tokens::new(1_000_000_000).into(),
                state: AccountState::Uninit,
            })))?,
            last_trans_hash: HashBytes([0x11; 32]),
            last_trans_lt: 1000,
        };
        let account = Box::new(ShardAccountStuff::new(-1, &address.address, account)?);
        let mut executor = MessagesExecutor::new(
            ShardIdent::MASTERCHAIN,
            mc_data.gen_lt + 1,
            config.clone(),
            params.clone(),
            prev.observable_accounts().clone(),
            wu_params.clone(),
        );
        let started = std::time::Instant::now();
        let result = executor.execute_ordinary_transaction(account, parsed)?;
        eprintln!(
            "shared libraries depth={depth} elapsed={:?}",
            started.elapsed()
        );
        all_skipped &= matches!(result.result, TransactionResult::Skipped(_));
        if depth == 16 {
            let zero_account = ShardAccount {
                account: Lazy::new(&OptionalAccount(Some(Account {
                    address: address.clone().into(),
                    storage_stat: StorageInfo::default(),
                    last_trans_lt: 1001,
                    balance: Tokens::ZERO.into(),
                    state: AccountState::Uninit,
                })))?,
                last_trans_hash: HashBytes([0x11; 32]),
                last_trans_lt: 1000,
            };
            let mut zero_executor = MessagesExecutor::new(
                ShardIdent::MASTERCHAIN,
                mc_data.gen_lt + 1,
                config.clone(),
                params.clone(),
                prev.observable_accounts().clone(),
                wu_params.clone(),
            );
            let zero_result = zero_executor.execute_ordinary_transaction(
                Box::new(ShardAccountStuff::new(-1, &address.address, zero_account)?),
                result.in_message,
            )?;
            let zero_skipped = matches!(zero_result.result, TransactionResult::Skipped(_));
            eprintln!("zero-balance uninit: skipped={zero_skipped}");
            assert!(zero_skipped);
        }
    }
    assert!(
        all_skipped,
        "shared-library deployments must be skipped before VM execution"
    );
    Ok(())
}

#[tokio::test]
async fn masterchain_variable_outputs_do_not_enter_collation() -> anyhow::Result<()> {
    use std::collections::BTreeMap;
    use std::str::FromStr;
    use std::sync::Arc;

    use tycho_asm_macros::tvmasm;
    use tycho_block_util::queue::QueueKey;
    use tycho_executor::{ExecutorParams, ParsedConfig};
    use tycho_storage::StorageContext;
    use tycho_types::boc::Boc;
    use tycho_types::cell::{Cell, CellBuilder, CellFamily, CellSlice, HashBytes, Lazy};
    use tycho_types::num::{Tokens, Uint9};

    use crate::collator::do_collate::execution_wrapper::ExecutorWrapper;
    use crate::collator::execution_manager::{MessagesExecutor, TransactionResult};
    use crate::collator::types::{
        BlockCollationDataBuilder, ParsedMessage, PrevData, ShardAccountStuff,
    };
    use crate::internal_queue::state::storage::{
        QueueState, QueueStateFactory, QueueStateImplFactory, QueueStateStdImpl,
    };
    use crate::internal_queue::types::diff::QueueDiffWithMessages;
    use crate::internal_queue::types::message::EnqueuedMessage;
    use crate::internal_queue::types::stats::DiffStatistics;
    use crate::test_utils::prepare_test_storage;
    use crate::types::McData;

    let (storage, _temp_dir) = prepare_test_storage().await?;
    let block_id =
        BlockId::from_str(include_str!("../../../../test/data/first_block_id.txt").trim())?;
    let state = storage
        .shard_state_storage()
        .load_state(block_id.seqno, &block_id)
        .await?;
    let mc_data = McData::load_from_state(&state, None, Default::default())?;
    let (prev, _) = PrevData::build(vec![state], vec![HashBytes::ZERO])?;
    let config = Arc::new(ParsedConfig::parse(
        mc_data.config.clone(),
        mc_data.gen_chain_time as u32,
    )?);
    let params = Arc::new(ExecutorParams {
        libraries: mc_data.libraries.clone(),
        block_unixtime: mc_data.gen_chain_time as u32,
        block_lt: mc_data.gen_lt,
        strict_extra_currency: true,
        ..Default::default()
    });

    let mut all_rejected = true;
    for source_shard in [ShardIdent::BASECHAIN, ShardIdent::MASTERCHAIN] {
        for address_len in [8, 264] {
            let dst = VarAddr {
                anycast: None,
                address_len: Uint9::new(address_len),
                workchain: -1,
                address: vec![0x42; (address_len as usize).div_ceil(8)],
            };
            let out_msg = Lazy::new(&OwnedRelaxedMessage {
                info: RelaxedIntMsgInfo {
                    dst: dst.clone().into(),
                    value: Tokens::new(100_000_000).into(),
                    ..Default::default()
                }
                .into(),
                init: None,
                body: Cell::empty_cell().into(),
                layout: None,
            })?;
            let actions = CellBuilder::build_from((Cell::default(), OutAction::SendMsg {
                mode: SendMsgFlags::PAY_FEE_SEPARATELY,
                out_msg,
            }))?;
            let template = Boc::decode(tvmasm!("ACCEPT PUSHREF x{} POP c5"))?;
            let mut builder = CellBuilder::from_raw_data(template.data(), template.bit_len())?;
            builder.store_reference(actions)?;
            let code = builder.build()?;
            let source = StdAddr::new(source_shard.workchain() as i8, HashBytes([0x37; 32]));
            let account = ShardAccount {
                account: Lazy::new(&OptionalAccount(Some(Account {
                    address: source.clone().into(),
                    storage_stat: StorageInfo::default(),
                    last_trans_lt: 1001,
                    balance: Tokens::new(10_000_000_000).into(),
                    state: AccountState::Active(StateInit {
                        code: Some(code),
                        ..Default::default()
                    }),
                })))?,
                last_trans_hash: HashBytes([0x11; 32]),
                last_trans_lt: 1000,
            };
            let info = IntMsgInfo {
                ihr_disabled: true,
                src: source.clone().into(),
                dst: source.clone().into(),
                value: Tokens::new(1_000_000_000).into(),
                created_lt: mc_data.gen_lt,
                created_at: mc_data.gen_chain_time as u32,
                ..Default::default()
            };
            let cell = CellBuilder::build_from(BaseMessage {
                info: MsgInfo::Int(info.clone()),
                init: None,
                body: CellSlice::default(),
                layout: None,
            })?;
            let parsed =
                ParsedMessage::from_int(info, cell, true, Some(block_id.seqno), Some(true));
            let account = Box::new(ShardAccountStuff::new(
                source.workchain,
                &source.address,
                account,
            )?);
            let executor = MessagesExecutor::new(
                source_shard,
                mc_data.gen_lt + 1,
                config.clone(),
                params.clone(),
                prev.observable_accounts().clone(),
                Default::default(),
            );
            let mut wrapper = ExecutorWrapper::new(executor, source_shard);
            let executed = wrapper
                .executor
                .execute_ordinary_transaction(account, parsed)?;
            let TransactionResult::Executed(transaction) = executed.result else {
                anyhow::bail!("internal send transaction was skipped");
            };
            let out_count = transaction.out_msgs.len();
            let next_block = BlockIdShort {
                shard: source_shard,
                seqno: block_id.seqno + 1,
            };
            let mut collation_data = BlockCollationDataBuilder::new(
                next_block,
                HashBytes([0x42; 32]),
                block_id.seqno,
                mc_data.gen_chain_time + 1000,
                HashBytes([0x24; 32]),
                None,
            )
            .build(
                mc_data.gen_lt + 1,
                mc_data
                    .config
                    .get_block_limits(source_shard.is_masterchain())?,
            );
            let new_messages = wrapper.process_transaction(
                transaction,
                Some(executed.in_message),
                &mut collation_data,
            )?;
            eprintln!(
                "source={} bits={address_len} emitted={out_count} enqueued={}",
                source_shard.workchain(),
                new_messages.len()
            );
            for message in &new_messages {
                let incoming = ParsedMessage::from_int(
                    message.info.clone(),
                    message.cell.clone(),
                    true,
                    Some(next_block.seqno),
                    Some(source_shard.is_masterchain()),
                );
                let mut receiver = MessagesExecutor::new(
                    ShardIdent::MASTERCHAIN,
                    mc_data.gen_lt + 100,
                    config.clone(),
                    params.clone(),
                    prev.observable_accounts().clone(),
                    Default::default(),
                );
                let recipient = Box::new(ShardAccountStuff::new_empty(-1, &HashBytes::ZERO));
                let receive_error = match receiver.execute_ordinary_transaction(recipient, incoming)
                {
                    Ok(_) => anyhow::bail!("unfixed variable destination reached a recipient"),
                    Err(err) => err,
                };
                eprintln!(
                    "source={} bits={address_len} receive error={receive_error:#}",
                    source_shard.workchain()
                );
                assert!(format!("{receive_error:#}").contains("addr_var"));

                if !source_shard.is_masterchain() {
                    let (ctx, _temp_dir) = StorageContext::new_temp().await?;
                    let factory = QueueStateImplFactory::new(ctx)?;
                    let queue: QueueStateStdImpl = <QueueStateImplFactory as QueueStateFactory<
                        EnqueuedMessage,
                    >>::create(&factory)?;
                    let diff = QueueDiffWithMessages {
                        messages: BTreeMap::from([(message.key(), message.clone())]),
                        processed_to: Default::default(),
                        partition_router: Default::default(),
                    };
                    let key = QueueKey {
                        lt: message.info.created_lt,
                        hash: *message.hash(),
                    };
                    let stats = DiffStatistics::from_diff(&diff, source_shard, key, key);
                    let queue_error =
                        match <QueueStateStdImpl as QueueState<EnqueuedMessage>>::prepare_diff(
                            &queue,
                            &next_block,
                            &stats,
                            HashBytes::ZERO,
                            diff,
                        ) {
                            Ok(_) => anyhow::bail!(
                                "unfixed variable destination entered queue statistics"
                            ),
                            Err(err) => err,
                        };
                    eprintln!(
                        "source={} bits={address_len} queue error={queue_error:#}",
                        source_shard.workchain()
                    );
                    assert_eq!(
                        queue_error.to_string(),
                        "cannot add VarAddr to router statistics"
                    );
                }
            }
            all_rejected &= out_count == 0 && new_messages.is_empty();
        }
    }
    assert!(
        all_rejected,
        "masterchain variable destinations must not enter the new-message queue"
    );
    Ok(())
}

async fn verify_external_block_ratio(message_count: usize) -> anyhow::Result<()> {
    use std::str::FromStr;
    use std::sync::Arc;

    use tycho_block_util::block::ValidatorSubsetInfo;
    use tycho_block_util::message::ExtMsgRepr;
    use tycho_block_util::queue::QueueDiffStuff;
    use tycho_block_util::state::{MinRefMcStateTracker, ShardStateStuff};
    use tycho_core::global_config::ZerostateId;
    use tycho_executor::{ExecutorParams, ParsedConfig};
    use tycho_types::boc::Boc;
    use tycho_types::cell::{CellBuilder, HashBytes, Lazy};
    use tycho_types::num::Tokens;
    use tycho_util::compression::zstd_compress;
    use tycho_util::sync::CancellationFlag;

    use crate::collator::CollatorStdImpl;
    use crate::collator::do_collate::execution_wrapper::ExecutorWrapper;
    use crate::collator::do_collate::finalize::{FinalizeBlockContext, FinalizeState};
    use crate::collator::do_collate::phase::{ActualState, Phase};
    use crate::collator::do_collate::work_units::{
        DoCollateWu, ExecuteWu, FinalizeWu, PrepareMsgGroupsWu,
    };
    use crate::collator::execution_manager::{MessagesExecutor, TransactionResult};
    use crate::collator::messages_reader::MessagesReaderMetrics;
    use crate::collator::types::{
        BlockCollationDataBuilder, BlockSerializerCache, ExecuteMetrics, ExecuteResult,
        FinalizeMetrics, ParsedMessage, PrevData, ShardAccountStuff,
    };
    use crate::test_utils::prepare_test_storage;
    use crate::types::{CollationSessionInfo, CollatorConfig, McData};

    let (storage, _temp_dir) = prepare_test_storage().await?;
    let original_block_id =
        BlockId::from_str(include_str!("../../../../test/data/first_block_id.txt").trim())?;
    let original_state = storage
        .shard_state_storage()
        .load_state(original_block_id.seqno, &original_block_id)
        .await?;

    // Seed funded ACCEPT accounts into the prior state, then recompute its block id.
    let mut previous_state = Box::new(original_state.state().clone());
    let mut previous_extra = previous_state.load_custom()?.unwrap();
    previous_extra.config.remove(7)?;
    previous_extra.config.remove(50)?;
    previous_extra
        .config
        .set_block_creation_rewards(&BlockCreationRewards {
            masterchain_block_fee: Tokens::ZERO,
            basechain_block_fee: Tokens::ZERO,
        })?;
    previous_state.total_validator_fees = CurrencyCollection::ZERO;
    previous_state.custom = Some(Lazy::new(&previous_extra)?);

    let mut accounts = previous_state.load_accounts()?;
    for msg_index in 0..message_count {
        let mut address_bytes = [0xb7; 32];
        address_bytes[31] = msg_index as u8;
        let address = StdAddr::new(-1, HashBytes(address_bytes));
        let shard_account = ShardAccount {
            account: Lazy::new(&OptionalAccount(Some(Account {
                address: address.clone().into(),
                storage_stat: StorageInfo::default(),
                last_trans_lt: 1001,
                balance: Tokens::new(10_000_000_000).into(),
                state: AccountState::Active(StateInit {
                    code: Some(CellBuilder::from_raw_data(&[0xf8, 0x00], 16)?.build()?),
                    ..Default::default()
                }),
            })))?,
            last_trans_hash: HashBytes([0x11; 32]),
            last_trans_lt: 1000,
        };
        accounts.set(
            address.address,
            DepthBalanceInfo {
                split_depth: 0,
                balance: Tokens::new(10_000_000_000).into(),
            },
            shard_account,
        )?;
        previous_state.total_balance = previous_state
            .total_balance
            .checked_add(&Tokens::new(10_000_000_000).into())?;
    }
    previous_state.accounts = Lazy::new(&accounts)?;

    let previous_root = CellBuilder::build_from(previous_state.as_ref())?;
    let previous_data = Boc::encode(&previous_root);
    let previous_block_id = BlockId {
        shard: previous_state.shard_ident,
        seqno: previous_state.seqno,
        root_hash: *previous_root.repr_hash(),
        file_hash: Boc::file_hash_blake(&previous_data),
    };
    let previous_state = ShardStateStuff::from_state_and_root(
        &previous_block_id,
        previous_state,
        previous_root,
        MinRefMcStateTracker::new().insert_untracked(),
    )?;

    let mc_data = McData::load_from_state(&previous_state, None, Default::default())?;
    let (prev_shard_data, usage_tree) =
        PrevData::build(vec![previous_state.clone()], vec![HashBytes::ZERO])?;
    let processed_upto = prev_shard_data.processed_upto().clone();
    let wu_used_from_last_anchor = prev_shard_data.wu_used_from_last_anchor();

    let next_block_id_short = BlockIdShort {
        shard: ShardIdent::MASTERCHAIN,
        seqno: previous_block_id.seqno + 1,
    };
    let next_chain_time = mc_data.gen_chain_time + 1_000;
    let mut collation_data_builder = BlockCollationDataBuilder::new(
        next_block_id_short,
        HashBytes([0x42; 32]),
        mc_data.block_id.seqno,
        next_chain_time,
        HashBytes([0x24; 32]),
        None,
    );
    let shards = previous_state
        .shards()?
        .iter()
        .map(|entry| entry.map(|(shard, descr)| (shard, Box::new(descr))))
        .collect::<Result<FastHashMap<_, _>, _>>()?;
    collation_data_builder.set_shards(shards);

    let start_lt = CollatorStdImpl::calc_start_lt(
        mc_data.gen_lt,
        mc_data.lt_align(),
        prev_shard_data.gen_lt(),
        true,
        collation_data_builder.shards_max_end_lt,
    )?;
    let mut collation_data =
        Box::new(collation_data_builder.build(start_lt, mc_data.config.get_block_limits(true)?));
    CollatorStdImpl::init_value_flow(
        &mc_data.config,
        &mc_data.global_balance,
        &prev_shard_data.observable_accounts().root_extra().balance,
        &mc_data.total_validator_fees,
        &mut collation_data,
    )?;
    assert!(collation_data.value_flow.minted.is_zero());
    assert!(collation_data.value_flow.recovered.is_zero());
    assert!(collation_data.value_flow.created.is_zero());

    let collation_config = Arc::new(mc_data.config.get_collation_config()?);
    let parsed_config = Arc::new(ParsedConfig::parse(
        mc_data.config.clone(),
        collation_data.gen_utime,
    )?);
    let capabilities = parsed_config.global.capabilities;
    let executor = MessagesExecutor::new(
        ShardIdent::MASTERCHAIN,
        collation_data.next_lt,
        parsed_config,
        Arc::new(ExecutorParams {
            libraries: mc_data.libraries.clone(),
            block_unixtime: collation_data.gen_utime,
            block_lt: collation_data.start_lt,
            prev_mc_block_id: Some(mc_data.block_id),
            rand_seed: collation_data.rand_seed,
            disable_delete_frozen_accounts: true,
            full_body_in_bounced: capabilities.contains(GlobalCapability::CapFullBodyInBounced),
            charge_action_fees_on_fail: true,
            strict_extra_currency: true,
            authority_marks_enabled: capabilities.contains(GlobalCapability::CapSuspendByMarks),
            vm_modifiers: tycho_vm::BehaviourModifiers {
                signature_with_id: capabilities
                    .contains(GlobalCapability::CapSignatureWithId)
                    .then_some(mc_data.global_id),
                enable_signature_domains: capabilities
                    .contains(GlobalCapability::CapSignatureDomain),
                ..Default::default()
            },
        }),
        prev_shard_data.observable_accounts().clone(),
        collation_config.work_units_params.execute.clone(),
    );
    let mut executor = ExecutorWrapper::new(executor, ShardIdent::MASTERCHAIN);

    for msg_index in 0..message_count {
        let mut leaves = Vec::new();
        // Each cell remains distinct in the BOC while most of its bits are zero.
        for leaf_index in 0..450u32 {
            let mut builder = CellBuilder::new();
            builder.store_u32(msg_index as u32 * 450 + leaf_index)?;
            builder.store_zeros(116 * 8)?;
            leaves.push(builder.build()?);
        }
        while leaves.len() > 1 {
            let mut parents = Vec::new();
            for children in leaves.chunks(4) {
                let mut builder = CellBuilder::new();
                for child in children {
                    builder.store_reference(child.clone())?;
                }
                parents.push(builder.build()?);
            }
            leaves = parents;
        }
        let body = leaves.pop().unwrap();
        let mut address_bytes = [0xb7; 32];
        address_bytes[31] = msg_index as u8;
        let address = StdAddr::new(-1, HashBytes(address_bytes));
        let account = ShardAccount {
            account: Lazy::new(&OptionalAccount(Some(Account {
                address: address.clone().into(),
                storage_stat: StorageInfo::default(),
                last_trans_lt: 1001,
                balance: Tokens::new(10_000_000_000).into(),
                state: AccountState::Active(StateInit {
                    code: Some(CellBuilder::from_raw_data(&[0xf8, 0x00], 16)?.build()?),
                    ..Default::default()
                }),
            })))?,
            last_trans_hash: HashBytes([0x11; 32]),
            last_trans_lt: 1000,
        };
        let info = ExtInMsgInfo {
            dst: address.clone().into(),
            ..Default::default()
        };
        let cell = CellBuilder::build_from(OwnedMessage {
            info: MsgInfo::ExtIn(info.clone()),
            init: None,
            body: body.into(),
            layout: None,
        })?;
        let admitted = ExtMsgRepr::validate(Boc::encode(&cell))?;
        let parsed = ParsedMessage::from_ext(info, admitted, true, mc_data.gen_chain_time);
        let executed = executor.executor.execute_ordinary_transaction(
            Box::new(ShardAccountStuff::new(-1, &address.address, account)?),
            parsed,
        )?;
        let TransactionResult::Executed(transaction) = executed.result else {
            anyhow::bail!("external transaction was skipped");
        };
        let raw_tx = Boc::encode(transaction.transaction.as_ref());
        let mut compressed_tx = Vec::new();
        zstd_compress(&raw_tx, &mut compressed_tx, 3);
        assert!(raw_tx.len() > compressed_tx.len() * 10);
        eprintln!(
            "trigger transaction count={} index={} raw={} compressed={} ratio={:.3}",
            message_count,
            msg_index,
            raw_tx.len(),
            compressed_tx.len(),
            raw_tx.len() as f64 / compressed_tx.len() as f64
        );
        let new_messages = executor.process_transaction(
            transaction,
            Some(executed.in_message),
            &mut collation_data,
        )?;
        assert!(new_messages.is_empty());
    }

    let phase = Phase::<FinalizeState> {
        state: Box::new(ActualState {
            collation_config: collation_config.clone(),
            collation_data,
            mc_data: mc_data.clone(),
            prev_shard_data,
            shard_id: ShardIdent::MASTERCHAIN,
            collation_is_cancelled: CancellationFlag::new(),
            is_first_block_after_prev_master: true,
            part_stat_ranges: None,
            do_collate_wu: DoCollateWu::default(),
        }),
        extra: FinalizeState {
            executor: executor.executor,
            execute_result: ExecuteResult {
                prepare_msg_groups_wu: PrepareMsgGroupsWu::default(),
                msgs_reader_metrics: MessagesReaderMetrics::default(),
                execute_wu: ExecuteWu::default(),
                execute_metrics: ExecuteMetrics::default(),
            },
            finalize_wu: FinalizeWu::default(),
            finalize_metrics: FinalizeMetrics::default(),
        },
    };
    let collator_config = Arc::new(CollatorConfig {
        check_value_flow: true,
        fast_sync: false,
        ..Default::default()
    });
    let serialized_diff = QueueDiffStuff::builder(
        ShardIdent::MASTERCHAIN,
        next_block_id_short.seqno,
        &HashBytes::ZERO,
    )
    .serialize();
    let session = Arc::new(CollationSessionInfo::new(
        ShardIdent::MASTERCHAIN,
        0,
        0,
        ValidatorSubsetInfo {
            validators: Vec::new(),
            short_hash: 0,
        },
        None,
    ));
    let (finalized, _) = phase.finalize_block(FinalizeBlockContext {
        collation_session: session,
        wu_used_from_last_anchor,
        usage_tree,
        serialized_diff,
        collator_config,
        processed_upto,
        diff_tail_len: 0,
        block_serializer_cache: BlockSerializerCache::with_capacity(0),
        zerostate_id: ZerostateId::default(),
    })?;

    // This is the exact BOC that the block candidate hands to storage.
    let raw_block = finalized.block_candidate.block.as_new_archive_data()?;
    let mut compressed_block = Vec::new();
    zstd_compress(&raw_block, &mut compressed_block, 3);
    assert!(raw_block.len() > compressed_block.len() * 10);
    eprintln!(
        "trigger block count={} raw={} compressed={} ratio={:.3}",
        message_count,
        raw_block.len(),
        compressed_block.len(),
        raw_block.len() as f64 / compressed_block.len() as f64
    );
    let stored_block = Boc::decode(&raw_block)?.parse::<Block>()?;
    let raw_update = Boc::encode(CellBuilder::build_from(stored_block.load_state_update()?)?);
    let mut compressed_update = Vec::new();
    zstd_compress(&raw_update, &mut compressed_update, 3);
    eprintln!(
        "trigger state update count={} raw={} compressed={} ratio={:.3}",
        message_count,
        raw_update.len(),
        compressed_update.len(),
        raw_update.len() as f64 / compressed_update.len() as f64
    );
    let raw_diff = finalized
        .block_candidate
        .queue_diff_aug
        .as_new_archive_data()?;
    let mut compressed_diff = Vec::new();
    zstd_compress(&raw_diff, &mut compressed_diff, 3);
    eprintln!(
        "trigger queue diff count={} raw={} compressed={} ratio={:.3}",
        message_count,
        raw_diff.len(),
        compressed_diff.len(),
        raw_diff.len() as f64 / compressed_diff.len() as f64
    );
    Ok(())
}

#[tokio::test]
async fn finalized_block_exceeds_tenfold_ratio_from_external_messages() -> anyhow::Result<()> {
    verify_external_block_ratio(1).await?;
    verify_external_block_ratio(4).await
}
