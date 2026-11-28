use std::sync::Arc;

use anyhow::Result;
use tycho_types::merkle::*;
use tycho_types::models::*;
use tycho_types::prelude::*;

use crate::archive::WithArchiveData;
use crate::state::ShardStateStuff;

pub type BlockProofStuffAug = WithArchiveData<BlockProofStuff>;

/// Deserialized block proof.
#[derive(Clone)]
#[repr(transparent)]
pub struct BlockProofStuff {
    inner: Arc<Inner>,
}

impl BlockProofStuff {
    #[cfg(any(test, feature = "test"))]
    pub fn new_empty(block_id: &BlockId) -> Self {
        use tycho_types::cell::Lazy;

        let block_info = BlockInfo {
            shard: block_id.shard,
            seqno: block_id.seqno,
            ..Default::default()
        };

        let block = Block {
            global_id: 0,
            info: Lazy::new(&block_info).unwrap(),
            value_flow: Lazy::new(&ValueFlow::default()).unwrap(),
            state_update: Lazy::new(&MerkleUpdate::default()).unwrap(),
            out_msg_queue_updates: OutMsgQueueUpdates {
                diff_hash: Default::default(),
                tail_len: 0,
            },
            extra: Lazy::new(&BlockExtra::default()).unwrap(),
        };

        let root = CellBuilder::build_from(&block).unwrap();
        let root = MerkleProofBuilder::new(root.as_ref(), AlwaysInclude)
            .build()
            .unwrap();

        Self::from_proof(Box::new(BlockProof {
            proof_for: *block_id,
            root: CellBuilder::build_from(root).unwrap(),
            signatures: block_id.is_masterchain().then_some(BlockSignatures {
                validator_info: ValidatorBaseInfo {
                    validator_list_hash_short: 0,
                    catchain_seqno: 0,
                },
                consensus_info: ConsensusInfo {
                    vset_switch_round: 0,
                    prev_vset_switch_round: 0,
                    genesis_info: GenesisInfo::default(),
                    prev_shuffle_mc_validators: true,
                },
                signature_count: 0,
                total_weight: 0,
                signatures: Dict::new(),
            }),
        }))
    }

    pub fn from_proof(proof: Box<BlockProof>) -> Self {
        Self {
            inner: Arc::new(Inner { proof }),
        }
    }

    pub fn deserialize(block_id: &BlockId, data: &[u8]) -> Result<Self> {
        let proof = BocRepr::decode::<Box<BlockProof>, _>(data)?;

        anyhow::ensure!(
            &proof.proof_for == block_id,
            "proof block id mismatch (found: {})",
            proof.proof_for,
        );

        Ok(Self {
            inner: Arc::new(Inner { proof }),
        })
    }

    pub fn with_archive_data(self, data: Vec<u8>) -> WithArchiveData<Self> {
        WithArchiveData::new(self, data)
    }

    pub fn id(&self) -> &BlockId {
        &self.inner.proof.proof_for
    }

    pub fn proof(&self) -> &BlockProof {
        &self.inner.proof
    }

    pub fn is_link(&self) -> bool {
        !self.inner.proof.proof_for.is_masterchain()
    }

    pub fn virtualize_block_root(&self) -> Result<&DynCell> {
        let merkle_proof = self.inner.proof.root.parse_exotic::<MerkleProofRef<'_>>()?;
        let block_virt_root = merkle_proof.cell.virtualize();

        anyhow::ensure!(
            &self.inner.proof.proof_for.root_hash == block_virt_root.repr_hash(),
            "merkle proof has invalid virtual hash (found: {}, expected: {})",
            block_virt_root.repr_hash(),
            self.inner.proof.proof_for
        );

        Ok(block_virt_root)
    }

    pub fn virtualize_block(&self) -> Result<(Block, HashBytes)> {
        let cell = self.virtualize_block_root()?;
        let hash = cell.repr_hash();
        Ok((cell.parse::<Block>()?, *hash))
    }

    pub fn check_with_prev_key_block_proof(
        &self,
        prev_key_block_proof: &BlockProofStuff,
    ) -> Result<()> {
        let (virt_block, virt_block_info) = self.pre_check_block_proof()?;
        check_with_prev_key_block_proof(self, prev_key_block_proof, &virt_block, &virt_block_info)?;
        Ok(())
    }

    pub fn check_with_master_state(&self, master_state: &ShardStateStuff) -> Result<()> {
        anyhow::ensure!(
            !self.is_link(),
            "cannot check proof link using master state"
        );

        let (virt_block, virt_block_info) = self.pre_check_block_proof()?;
        check_with_master_state(self, master_state, &virt_block, &virt_block_info)?;
        Ok(())
    }

    pub fn check_proof_link(&self) -> Result<()> {
        anyhow::ensure!(self.is_link(), "cannot check full proof as link");

        self.pre_check_block_proof()?;
        Ok(())
    }

    pub fn pre_check_block_proof(&self) -> Result<(Block, BlockInfo)> {
        let block_id = self.id();
        anyhow::ensure!(
            block_id.is_masterchain() || self.inner.proof.signatures.is_none(),
            "proof for non-masterchain block must not contain signatures",
        );

        let (virt_block, virt_block_hash) = self.virtualize_block()?;
        anyhow::ensure!(
            virt_block_hash == block_id.root_hash,
            "proof contains an invalid block (found: {virt_block_hash}, expected: {})",
            block_id.root_hash,
        );

        #[expect(
            clippy::disallowed_methods,
            reason = "We are working with a virtual block here, so `load_info` and other methods are necessary"
        )]
        let info = virt_block.load_info()?;
        let _value_flow = virt_block.load_value_flow()?;
        let _state_update = virt_block.load_state_update()?;

        anyhow::ensure!(
            info.version == 0,
            "proof has an unsupported block structure version: {}",
            info.version,
        );

        anyhow::ensure!(
            info.seqno == block_id.seqno,
            "proof has an incorrect block seqno (found: {}, expected: {})",
            info.seqno,
            block_id.seqno,
        );

        anyhow::ensure!(
            info.shard == block_id.shard,
            "proof has an incorrect block shard (found: {}, expected: {})",
            info.shard,
            block_id.shard,
        );

        anyhow::ensure!(
            info.load_master_ref()?.is_none() == info.shard.is_masterchain(),
            "proof has an invalid `not_master` flag in block info",
        );

        anyhow::ensure!(
            !block_id.is_masterchain()
                || !info.after_merge && !info.before_split && !info.after_split,
            "proof has incorrect split/merge flags in block info",
        );

        anyhow::ensure!(
            !info.after_merge || !info.after_split,
            "proof has both split and merge flags in block info",
        );

        anyhow::ensure!(
            !info.after_split || !info.shard.is_full(),
            "proof has `after_split` flag set for a full shard in block info",
        );

        anyhow::ensure!(
            !info.after_merge || info.shard.can_split(),
            "proof has `after_merge` flag set for the tiniest shard in block info",
        );

        anyhow::ensure!(
            !info.key_block || block_id.is_masterchain(),
            "proof has `key_block` flag set for a non-masterchain block in block info",
        );

        Ok((virt_block, info))
    }

    fn check_consensus_info(&self, mc_consensus_info: &ConsensusInfo) -> Result<()> {
        let Some(signatures) = self.inner.proof.signatures.as_ref() else {
            anyhow::bail!("proof doesn't have signatures to check");
        };

        anyhow::ensure!(
            &signatures.consensus_info == mc_consensus_info,
            "block consensus info does not match master state consensus info (found: {:?}, expected: {:?}",
            signatures.consensus_info,
            mc_consensus_info,
        );

        Ok(())
    }

    fn check_signatures(&self, subset: &ValidatorSubsetInfo) -> Result<()> {
        // Prepare
        let Some(signatures) = self.inner.proof.signatures.as_ref() else {
            anyhow::bail!("proof doesn't have signatures to check");
        };

        anyhow::ensure!(
            signatures.validator_info.validator_list_hash_short == subset.short_hash,
            "proof contains an invalid validator set hash (found: {}, expected: {})",
            signatures.validator_info.validator_list_hash_short,
            subset.short_hash,
        );

        let expected_count = signatures.signature_count as usize;

        {
            let mut count = 0usize;
            for value in signatures.signatures.raw_values() {
                value?;
                count += 1;
                if count > expected_count {
                    break;
                }
            }

            anyhow::ensure!(
                expected_count == count,
                "proof contains an invalid signature count (found: {count}, expected: {expected_count})",
            );
        }

        // Check signatures
        let checked_data = Block::build_data_for_sign(self.id());

        let mut total_weight = 0u64;
        for v in subset.validators.iter() {
            match total_weight.checked_add(v.weight) {
                Some(new_total_weight) => total_weight = new_total_weight,
                None => anyhow::bail!("overflow while computing total weight of validators subset"),
            }
        }

        let weight = match signatures
            .signatures
            .check_signatures(subset.validators.iter().map(AsRef::as_ref), &checked_data)
        {
            Ok(weight) => weight,
            Err(e) => anyhow::bail!("proof contains invalid signatures: {e:?}"),
        };

        // Check weight
        anyhow::ensure!(
            weight == signatures.total_weight,
            "total signature weight mismatch (found: {weight}, expected: {})",
            signatures.total_weight
        );

        check_weight_quorum(weight, total_weight)?;

        Ok(())
    }

    fn process_given_state(
        &self,
        master_state: &ShardStateStuff,
        block_info: &BlockInfo,
    ) -> Result<ValidatorSubsetInfo> {
        anyhow::ensure!(
            master_state.block_id().is_masterchain(),
            "state for {} doesn't belong to the masterchain",
            master_state.block_id(),
        );

        anyhow::ensure!(
            self.id().is_masterchain(),
            "cannot check proof for a non-masterchain block using master state",
        );

        anyhow::ensure!(
            block_info.prev_key_block_seqno <= master_state.block_id().seqno,
            "cannot check proof using the master state {}, because it is older than the previous key block with seqno {}",
            master_state.block_id(),
            block_info.prev_key_block_seqno,
        );

        anyhow::ensure!(
            master_state.block_id().seqno < self.id().seqno,
            "cannot check proof using a newer master state {}",
            master_state.block_id(),
        );

        let (validator_set, shuffle_validators) = {
            let Some(custom) = master_state.state().load_custom()? else {
                anyhow::bail!("no additional masterchain data found in the master state");
            };
            let validator_set = custom.config.get_current_validator_set()?;
            let shuffle_validators = custom.config.get_collation_config()?.shuffle_mc_validators;
            (validator_set, shuffle_validators)
        };

        let mode = CatchainSeqnoMode::from_capabilities(block_info.gen_software.capabilities);
        self.calc_validators_subset_standard(&validator_set, mode, shuffle_validators)
    }

    fn process_prev_key_block_proof(
        &self,
        prev_key_block_proof: &BlockProofStuff,
        checked_block_info: &BlockInfo,
    ) -> Result<ValidatorSubsetInfo> {
        let (virt_key_block, prev_key_block_info) = prev_key_block_proof.pre_check_block_proof()?;

        anyhow::ensure!(
            prev_key_block_info.key_block,
            "expected a proof for a key block",
        );

        #[expect(
            clippy::disallowed_methods,
            reason = "We are working with a virtual block here, so `load_extra` and other methods are necessary"
        )]
        let (validator_set, shuffle_validators) = {
            let extra = virt_key_block.load_extra()?;
            let Some(custom) = extra.load_custom()? else {
                anyhow::bail!("no additional masterchain data found in the key block");
            };
            let Some(config) = custom.config.as_ref() else {
                anyhow::bail!("no config found in the key block");
            };

            let validator_set = config.get_current_validator_set()?;
            let shuffle_validators = config.get_collation_config()?.shuffle_mc_validators;
            (validator_set, shuffle_validators)
        };

        // NOTE: `prev_key_block_info` is unused here. We only need the previous
        // key block to get the current validator set. All other stuff, like
        // vset switch round or gen capabilities, must be used from the current block.
        let caps = checked_block_info.gen_software.capabilities;
        let mode = CatchainSeqnoMode::from_capabilities(caps);
        self.calc_validators_subset_standard(&validator_set, mode, shuffle_validators)
    }

    /// NOTE: Despite the `mode` the only nonce used for subsets shuffling is
    /// `vset_switch_round`. Subset mode only controls from where we extract it.
    fn calc_validators_subset_standard(
        &self,
        validator_set: &ValidatorSet,
        mode: CatchainSeqnoMode,
        shuffle_validators: bool,
    ) -> Result<ValidatorSubsetInfo> {
        let Some(switch_round) = self.inner.proof.signatures.as_ref().map(|s| match mode {
            // Originally (before https://github.com/broxus/tycho/pull/1098) `catchain_seqno`
            // was initialized with `vset_switch_round`. However, we were reading this round
            // "indirectly" from `validator_info` and didn't notice that `consensus_info` was
            // set from the **next** state. So for old blocks/proofs we must continue to read
            // switch round this way.
            CatchainSeqnoMode::Original => s.validator_info.catchain_seqno,
            // This mode can only be enabled on a new version of the node, so `consensus_info`
            // is the same which was used to produce this block.
            CatchainSeqnoMode::Sequential => s.consensus_info.vset_switch_round,
        }) else {
            anyhow::bail!("no signatures info to compute subset from");
        };
        ValidatorSubsetInfo::compute_standard(validator_set, switch_round, shuffle_validators)
    }
}

fn check_weight_quorum(weight: u64, total_weight: u64) -> Result<()> {
    anyhow::ensure!(
        weight >= super::weight_threshold(total_weight),
        "proof contains too small signatures weight"
    );
    Ok(())
}

impl AsRef<BlockProof> for BlockProofStuff {
    #[inline]
    fn as_ref(&self) -> &BlockProof {
        &self.inner.proof
    }
}

unsafe impl arc_swap::RefCnt for BlockProofStuff {
    type Base = Inner;

    fn into_ptr(me: Self) -> *mut Self::Base {
        arc_swap::RefCnt::into_ptr(me.inner)
    }

    fn as_ptr(me: &Self) -> *mut Self::Base {
        arc_swap::RefCnt::as_ptr(&me.inner)
    }

    unsafe fn from_ptr(ptr: *const Self::Base) -> Self {
        Self {
            inner: unsafe { arc_swap::RefCnt::from_ptr(ptr) },
        }
    }
}

#[doc(hidden)]
pub struct Inner {
    proof: Box<BlockProof>,
}

pub fn check_with_prev_key_block_proof(
    proof: &BlockProofStuff,
    prev_key_block_proof: &BlockProofStuff,
    virt_block: &Block,
    virt_block_info: &BlockInfo,
) -> Result<()> {
    let proof_id = proof.id();
    let key_block_id = prev_key_block_proof.id();

    anyhow::ensure!(
        proof_id.is_masterchain(),
        "cannot check a non-masterchain block using the previous key block",
    );

    anyhow::ensure!(
        key_block_id.is_masterchain(),
        "given previous key block is not a masterchain block (id: {key_block_id})",
    );

    let (prev_key_block, _) = prev_key_block_proof.virtualize_block()?;
    anyhow::ensure!(
        virt_block.global_id == prev_key_block.global_id,
        "proof global id mismatch with previous key block (found: {}, expected: {})",
        virt_block.global_id,
        prev_key_block.global_id,
    );

    let prev_key_block_seqno = virt_block_info.prev_key_block_seqno;
    anyhow::ensure!(
        key_block_id.seqno == prev_key_block_seqno,
        "given previous key block is not the one expected \
        (found: {key_block_id}, expected seqno: {prev_key_block_seqno})",
    );

    anyhow::ensure!(
        key_block_id.seqno < proof_id.seqno,
        "given previous key block has a greater seqno than the proof block ({} >= {})",
        key_block_id.seqno,
        proof_id.seqno,
    );

    let subset = proof.process_prev_key_block_proof(prev_key_block_proof, virt_block_info)?;

    if virt_block_info.key_block {
        pre_check_key_block_proof(virt_block)?;
    }

    proof.check_signatures(&subset)
}

pub fn check_with_master_state(
    proof: &BlockProofStuff,
    master_state: &ShardStateStuff,
    virt_block: &Block,
    virt_block_info: &BlockInfo,
) -> Result<()> {
    anyhow::ensure!(
        virt_block.global_id == master_state.state().global_id,
        "proof global id mismatch with master state (found: {}, expected: {})",
        virt_block.global_id,
        master_state.state().global_id,
    );

    if virt_block_info.key_block {
        pre_check_key_block_proof(virt_block)?;
    } else {
        proof.check_consensus_info(&master_state.state_extra()?.consensus_info)?;
    }

    let subset = proof.process_given_state(master_state, virt_block_info)?;
    proof.check_signatures(&subset)
}

#[expect(
    clippy::disallowed_methods,
    reason = "We are working with a virtual block here, so `load_extra` and other methods are necessary"
)]
fn pre_check_key_block_proof(virt_block: &Block) -> Result<()> {
    let extra = virt_block.load_extra()?;
    let Some(mc_extra) = extra.load_custom()? else {
        anyhow::bail!("proof contains a virtual block without masterchain block extra")
    };

    let Some(config) = mc_extra.config.as_ref() else {
        anyhow::bail!("proof contains a virtual block without config params")
    };

    if config.get::<ConfigParam34>()?.is_none() {
        anyhow::bail!("proof contains a virtual block without current validators config param");
    }

    for param in 32..=38 {
        if let Some(mut vset) = config.get_raw(param)? {
            ValidatorSet::load_from(&mut vset)?;
        }
    }

    // TODO: remove this once the new consensus is implemented
    let _catchain_config = config.get::<ConfigParam28>()?;

    Ok(())
}

#[derive(Clone, Debug)]
pub struct ValidatorSubsetInfo {
    pub validators: Vec<IndexedValidatorDescription>,
    pub short_hash: u32,
}

impl ValidatorSubsetInfo {
    pub fn compute_standard(
        validator_set: &ValidatorSet,
        vset_switch_round: u32,
        shuffle_validators: bool,
    ) -> Result<Self> {
        let Some((validators, short_hash)) =
            validator_set.compute_mc_subset_indexed(vset_switch_round, shuffle_validators)
        else {
            anyhow::bail!("failed to compute a validator subset");
        };

        Ok(ValidatorSubsetInfo {
            validators,
            short_hash,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CatchainSeqnoMode {
    Original,
    Sequential,
}

impl CatchainSeqnoMode {
    pub fn from_capabilities(caps: GlobalCapabilities) -> Self {
        // NOTE: We are using this capability because it should be disabled for
        // Tycho-based networks, but for some reason it is enabled everywhere.
        // By relying on this capability we can do two things at once during
        // migration.
        if caps.contains(GlobalCapability::CapCreateStatsEnabled) {
            Self::Original
        } else {
            Self::Sequential
        }
    }
}

// TODO: Move into `types`.
pub struct AlwaysInclude;

impl MerkleFilter for AlwaysInclude {
    fn check(&self, _: &HashBytes) -> FilterAction {
        FilterAction::Include
    }
}

#[cfg(test)]
mod tests {
    use tycho_crypto::ed25519::{KeyPair, SecretKey};
    use tycho_types::dict;

    use super::*;

    #[test]
    fn proof_checker_accepts_valid_high_weight_certificate() {
        let block_id = BlockId {
            shard: ShardIdent::MASTERCHAIN,
            seqno: 1,
            root_hash: HashBytes::ZERO,
            file_hash: HashBytes::ZERO,
        };
        let data = Block::build_data_for_sign(&block_id);
        let per_validator = 2_049_638_230_412_172_402u64;
        let total_weight = per_validator * 3;
        assert_eq!(total_weight, u64::MAX / 3 + 1);

        let keypairs = (1..=3)
            .map(|byte| KeyPair::from(&SecretKey::from_bytes([byte; 32])))
            .collect::<Vec<_>>();
        let validators = keypairs
            .iter()
            .enumerate()
            .map(|(index, keypair)| IndexedValidatorDescription {
                desc: ValidatorDescription {
                    public_key: HashBytes(keypair.public_key.to_bytes()),
                    weight: per_validator,
                    adnl_addr: None,
                    mc_seqno_since: 0,
                    prev_total_weight: index as u64 * per_validator,
                },
                validator_idx: index as u16,
            })
            .collect::<Vec<_>>();
        let signatures = Dict::from_raw(
            dict::build_dict_from_sorted_iter(
                keypairs.iter().enumerate().map(|(index, keypair)| {
                    let node_id_short = tl_proto::hash(tycho_crypto::tl::PublicKey::Ed25519 {
                        key: keypair.public_key.as_bytes(),
                    });
                    (index as u16, BlockSignature {
                        node_id_short: node_id_short.into(),
                        signature: Signature(keypair.sign_raw(&data)),
                    })
                }),
                Cell::empty_context(),
            )
            .unwrap(),
        );
        let proof = BlockProofStuff::from_proof(Box::new(BlockProof {
            proof_for: block_id,
            root: Cell::empty_cell(),
            signatures: Some(BlockSignatures {
                validator_info: ValidatorBaseInfo {
                    validator_list_hash_short: 0,
                    catchain_seqno: 0,
                },
                consensus_info: ConsensusInfo {
                    vset_switch_round: 0,
                    prev_vset_switch_round: 0,
                    genesis_info: GenesisInfo::default(),
                    prev_shuffle_mc_validators: true,
                },
                signature_count: keypairs.len() as u32,
                total_weight,
                signatures,
            }),
        }));
        let subset = ValidatorSubsetInfo {
            validators,
            short_hash: 0,
        };

        proof
            .check_signatures(&subset)
            .expect("a valid all-signed certificate must exceed strict two thirds");
    }
}
