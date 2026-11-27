import {
  address,
  beginCell,
  Cell,
  Dictionary,
  DictionaryValue,
  toNano,
} from "@ton/core";
import {
  Blockchain,
  createShardAccount,
  SandboxContract,
  SmartContract,
} from "@ton/sandbox";
import "@ton/test-utils";
import { compile } from "@ton/blueprint";
import { KeyPair, keyPairFromSeed, sign } from "@ton/crypto";
import { TychoExecutor, cryptoWithSignatureId } from "@tychosdk/emulator";
import assert from "assert";
import { createHash } from "crypto";

import {
  Config,
  loadConfigData,
  storeConfigData,
} from "../wrappers/Config";
import { ELECTOR_OP_CONFIRM_VSET } from "../wrappers/Elector";
import {
  bufferToBigInt,
  ConfigParams,
  simpleInternal,
  storeValidatorSet,
  ValidatorDescrValue,
  ValidatorSet,
} from "../wrappers/util";

const CONFIG_OP_SET_NEXT_VALIDATOR_SET = 0x4e565354;
const CONFIG_OP_CREATE_PROPOSAL = 0x6e565052;
const CONFIG_OP_VOTE_FOR_PROPOSAL = 0x566f7465;
const SIGNED_PROPOSAL_VOTE_TAG = 0x566f7445;

const ANSWER_TAG_VOTE_PROCESSED = 0xd6745240;
const ANSWER_TAG_PROPOSAL_CREATED = 0xee565052;
const ANSWER_TAG_PROPOSAL_EXPECTED_CRITICAL = 0xc3726954;
const ANSWER_TAG_PROPOSAL_INVALID_VALUE = 0xc96e7656;
const VOTE_ACCEPTED = 2;

const PARAM_IDX_OWN_PUBKEY = -999;
const PARAM_IDX_CONFIG_CODE = -1000;
const PARAM_IDX_ELECTOR_CODE = -1001;

const CONFIG_ADDR = address(
  "-1:5555555555555555555555555555555555555555555555555555555555555555",
);
const ELECTOR_ADDR = address(
  "-1:3333333333333333333333333333333333333333333333333333333333333333",
);
const PROPOSER_ADDR = address(
  "-1:4444444444444444444444444444444444444444444444444444444444444444",
);
const RELAYER_ADDR = address(
  "-1:7777777777777777777777777777777777777777777777777777777777777777",
);

const NORMAL_MIN_STORE_SEC = 1_000_000;
const CRITICAL_MIN_STORE_SEC = 5_000_000;

type ConfigTransaction = Awaited<
  ReturnType<SmartContract["receiveMessage"]>
>;

type ValidatorRound = {
  keyPairs: KeyPair[];
  vset: ValidatorSet;
  cell: Cell;
};

const voteDomains = new Map<string, { instanceId: bigint; expireAt: number }>();

describe("Config P7 governance regression harness", () => {
  let code: Cell;
  let executor: TychoExecutor;
  let blockchain: Blockchain;
  let config: SmartContract;
  let params: ConfigParams;
  let masterKey: KeyPair;
  let initialRound: ValidatorRound;
  let queryId: number;

  beforeAll(async () => {
    code = await compile("Config");
    executor = await TychoExecutor.create();
  });

  beforeEach(async () => {
    voteDomains.clear();
    queryId = 1;
    masterKey = makeKeyPair(240);
    initialRound = makeValidatorRound(1, 1, 10_000);

    params = new ConfigParams(TychoExecutor.defaultConfig);
    params.setSignatureModifiers({
      signatureWithId: false,
      signatureDomain: false,
    });
    params.setRaw(1, beginCell().storeBuffer(ELECTOR_ADDR.hash).endCell());
    params.setRaw(10, makeCandidate010CriticalParams());
    params.setRaw(11, makeCandidate010VotingSetup());
    params.setCurrentVset(initialRound.vset);
    params.setNextVset(null);

    blockchain = await Blockchain.create({
      config: params.toCell(),
      executor,
    });
    blockchain.now = 10;

    await blockchain.setShardAccount(
      CONFIG_ADDR,
      createShardAccount({
        address: CONFIG_ADDR,
        balance: toNano(500),
        code,
        data: beginCell()
          .store(
            storeConfigData({
              configRoot: Dictionary.loadDirect(
                Dictionary.Keys.Int(32),
                Dictionary.Values.Cell(),
                params.toCell(),
              ),
              seqno: 0,
              publicKey: bufferToBigInt(masterKey.publicKey),
              proposals: Dictionary.empty(),
            }),
          )
          .endCell(),
      }),
    );
    config = await blockchain.getContract(CONFIG_ADDR);
  });

  it("starts a new validator-set round with an empty per-round voter set", async () => {
    const roundOne = initialRound;
    const roundTwo = makeValidatorRound(20, 20, 10_020);
    const proposal = await createProposal({
      paramIdx: 101,
      paramValue: beginCell().storeUint(0xdeadbeef, 32).endCell(),
      isCritical: false,
    });
    expect(responseTag(proposal.tx)).toBe(ANSWER_TAG_PROPOSAL_CREATED);

    await castQuorum(roundOne, proposal.hash);
    {
      const state = await getStoredProposal(proposal.hash);
      expect(state).not.toBeNull();
      expect(state!.wins).toBe(1);
      expect(state!.voters).toEqual(new Set([0, 1, 2, 3]));
    }

    await activateValidatorRound(roundTwo);

    const firstRoundTwoVote = await sendVote(
      makeVoteBody(
        roundTwo.keyPairs[0],
        0,
        proposal.hash,
        roundTwo.cell.hash(),
      ),
    );
    expectNotAborted(firstRoundTwoVote);
    expect(responseTag(firstRoundTwoVote)).toBe(
      ANSWER_TAG_VOTE_PROCESSED + VOTE_ACCEPTED,
    );

    const state = await getStoredProposal(proposal.hash);
    expect(state).not.toBeNull();
    expect(state!.vsetId).toBe(bufferToBigInt(roundTwo.cell.hash()));
    expect(state!.wins).toBe(1);
    expect(state!.voters).toEqual(new Set([0]));
  });

  it("rejects an exact prior-round signed vote after a correct round reset", async () => {
    const sharedKeys = [1, 2, 3, 4].map(makeKeyPair);
    const roundOne = makeValidatorRound(1, 1, 10_000, sharedKeys);
    const roundTwo = makeValidatorRound(20, 20, 10_020, sharedKeys);
    await replaceCurrentRound(roundOne);

    const proposal = await createProposal({
      paramIdx: 101,
      paramValue: beginCell().storeUint(0xcafebabe, 32).endCell(),
      isCritical: false,
    });
    expect(responseTag(proposal.tx)).toBe(ANSWER_TAG_PROPOSAL_CREATED);

    const capturedRoundOneVote = makeVoteBody(
      roundOne.keyPairs[0],
      0,
      proposal.hash,
      roundOne.cell.hash(),
    );
    const roundOneTx = await sendVote(capturedRoundOneVote);
    expectNotAborted(roundOneTx);

    await activateValidatorRound(roundTwo);

    const replayTx = await sendVote(capturedRoundOneVote);
    assert(replayTx.description.type === "generic");
    expect(replayTx.description.aborted).toBe(true);

    const freshRoundTwoTx = await sendVote(
      makeVoteBody(
        roundTwo.keyPairs[0],
        0,
        proposal.hash,
        roundTwo.cell.hash(),
      ),
    );
    expectNotAborted(freshRoundTwoTx);
    expect(responseTag(freshRoundTwoTx)).toBe(
      ANSWER_TAG_VOTE_PROCESSED + VOTE_ACCEPTED,
    );

    const state = await getStoredProposal(proposal.hash);
    expect(state).not.toBeNull();
    expect(state!.vsetId).toBe(bufferToBigInt(roundTwo.cell.hash()));
    expect(state!.voters).toEqual(new Set([0]));
    expect(state!.weightRemaining).toBe(2n);
  });

  it("reports proposal voters and the proposal list through getters", async () => {
    const proposal = await createProposal({
      paramIdx: 101,
      paramValue: beginCell().storeUint(0xa11ce, 32).endCell(),
      isCritical: false,
    });
    const vote = await sendVote(
      makeVoteBody(
        initialRound.keyPairs[0],
        0,
        proposal.hash,
        initialRound.cell.hash(),
      ),
    );
    expectNotAborted(vote);

    const byHash = await getters().getProposal(proposal.hash);
    expect(byHash).not.toBeNull();
    expect(byHash!.voters).toEqual(new Set([0]));

    const listed = await getters().getProposals();
    const proposalKey = bufferToBigInt(proposal.hash);
    expect([...listed.keys()]).toEqual([proposalKey]);
    expect(listed.get(proposalKey)!.voters).toEqual(new Set([0]));
  });

  it("rejects external validator votes without consuming the master seqno", async () => {
    const proposal = await createProposal({
      paramIdx: 101,
      paramValue: beginCell().storeUint(7, 8).endCell(),
      isCritical: false,
    });
    const signedVote = beginCell()
      .storeUint(CONFIG_OP_VOTE_FOR_PROPOSAL, 32)
      .storeUint(0, 32).storeUint(0xffffffff, 32)
      .storeUint(0, 16).storeBuffer(proposal.hash).endCell();
    const signature = sign(signedVote.beginParse().loadBuffer(46),
      initialRound.keyPairs[0].secretKey);
    const externalVote = beginCell().storeBuffer(signature)
      .storeSlice(signedVote.asSlice()).endCell();
    const sendExternal = (body: Cell) => config.receiveMessage({
      info: { type: "external-in" as const, dest: CONFIG_ADDR, importFee: 0n },
      body,
    });
    await expect(sendExternal(externalVote)).rejects.toMatchObject({ exitCode: 32 });
    expect((await getters().getData()).seqno).toBe(0);
    expect((await getStoredProposal(proposal.hash))!.voters.size).toBe(0);

    const signedMaster = beginCell().storeUint(0x43665021, 32)
      .storeUint(0, 32).storeUint(0xffffffff, 32)
      .storeInt(101, 32)
      .storeRef(beginCell().storeUint(8, 8).endCell()).endCell();
    const masterBody = beginCell()
      .storeBuffer(sign(signedMaster.hash(), masterKey.secretKey))
      .storeSlice(signedMaster.asSlice()).endCell();
    expectNotAborted(await sendExternal(masterBody));
    expect((await getters().getData()).seqno).toBe(1);
  });

  it("rejects a forged internal vote from a zero-key validator", async () => {
    const zeroKeyRound = makeValidatorRound(1, 1, 10_000);
    zeroKeyRound.vset.validators.set(0, { pubkey: 0n, weight: 1n, adnlAddr: null });
    zeroKeyRound.cell = beginCell().store(storeValidatorSet(zeroKeyRound.vset)).endCell();
    await replaceCurrentRound(zeroKeyRound);

    const r = Buffer.concat([Buffer.from([1]), Buffer.alloc(31)]);
    const groupOrder = (1n << 252n) + 27742317777372353535851937790883648493n;
    let forgedBody: Cell | undefined;
    let proposalHash: Buffer | undefined;
    for (let nonce = 0; nonce < 20; nonce++) {
      const proposal = await createProposal({ paramIdx: 101,
        paramValue: beginCell().storeUint(nonce, 8).endCell(), isCritical: false });
      const signedData = makeSignedVoteData(0, proposal.hash, zeroKeyRound.cell.hash());
      const challenge = createHash("sha512").update(r)
        .update(Buffer.alloc(32)).update(signedData).digest();
      const challengeInt = BigInt("0x" + Buffer.from(challenge).reverse().toString("hex"))
        % groupOrder;
      if (challengeInt % 4n === 0n) {
        proposalHash = proposal.hash;
        forgedBody = beginCell().storeUint(CONFIG_OP_VOTE_FOR_PROPOSAL, 32)
          .storeUint(1, 64).storeBuffer(r).storeBuffer(Buffer.alloc(32))
          .storeBuffer(signedData.subarray(0, 38)).endCell();
        break;
      }
    }
    expect(forgedBody).toBeDefined();
    const tx = await sendVote(forgedBody!);
    assert(tx.description.type === "generic");
    assert(tx.description.computePhase.type === "vm");
    expect(tx.description.computePhase.exitCode).toBe(34);
    expect((await getStoredProposal(proposalHash!))!.voters.size).toBe(0);
  });

  it("requires the network signature id for internal votes when enabled", async () => {
    params.setSignatureModifiers({ signatureWithId: true, signatureDomain: false });
    blockchain.setConfig(params.toCell());
    const proposal = await createProposal({ paramIdx: 101,
      paramValue: beginCell().storeUint(1, 8).endCell(), isCritical: false });
    const unsigned = makeVoteBody(initialRound.keyPairs[0], 0,
      proposal.hash, initialRound.cell.hash());
    const bad = await sendVote(unsigned);
    assert(bad.description.type === "generic");
    assert(bad.description.computePhase.type === "vm");
    expect(bad.description.computePhase.exitCode).toBe(34);
    expect((await getStoredProposal(proposal.hash))!.voters.size).toBe(0);

    const signedData = makeSignedVoteData(0, proposal.hash, initialRound.cell.hash());
    const signature = cryptoWithSignatureId(params.getGlobalId())
      .sign(signedData, initialRound.keyPairs[0].secretKey);
    const body = beginCell().storeUint(CONFIG_OP_VOTE_FOR_PROPOSAL, 32)
      .storeUint(2, 64).storeBuffer(signature)
      .storeBuffer(signedData.subarray(0, 38)).endCell();
    expectNotAborted(await sendVote(body));
    expect((await getStoredProposal(proposal.hash))!.voters).toEqual(new Set([0]));
  });

  it("creates a proposal to remove a non-mandatory config parameter", async () => {
    const data = await getters().getData();
    data.configRoot.set(101, beginCell().storeUint(7, 8).endCell());
    await replaceConfigData(data);
    const proposal = await createProposal({
      paramIdx: 101,
      paramValue: null,
      isCritical: false,
    });
    expect(responseTag(proposal.tx)).toBe(ANSWER_TAG_PROPOSAL_CREATED);
    expect((await getStoredProposal(proposal.hash))?.content.paramValue).toBeNull();
    const updated = await getters().getData();
    const stored = updated.proposals.get(bufferToBigInt(proposal.hash))!;
    stored.weightRemaining = 0n;
    stored.wins = 1;
    updated.proposals.set(bufferToBigInt(proposal.hash), stored);
    await replaceConfigData(updated);
    const vote = await sendVote(makeVoteBody(initialRound.keyPairs[0], 0,
      proposal.hash, initialRound.cell.hash()));
    expectNotAborted(vote);
    expect((await getters().getParams()).getRaw(101)).toBeUndefined();
  });

  it("requires critical voting to change parameter 11 even when omitted from the critical list", async () => {
    const proposal = await createProposal({
      paramIdx: 11,
      paramValue: makeCandidate010VotingSetup(),
      isCritical: false,
    });
    expect(responseTag(proposal.tx)).toBe(ANSWER_TAG_PROPOSAL_EXPECTED_CRITICAL);
    expect(await getStoredProposal(proposal.hash)).toBeNull();
  });

  it("rejects a voting setup that expires before its required rotations", async () => {
    const electedFor = params.getVsetTimings().electedFor;
    const shortNormal = makeProposalSetup({
      minTotalRounds: 2, maxTotalRounds: 3, minWins: 2, maxLosses: 2,
      minStoreSec: 1, maxStoreSec: 2 * electedFor - 1,
      bitPrice: 1, cellPrice: 500,
    });
    const value = beginCell().storeUint(0x91, 8).storeRef(shortNormal)
      .storeRef(makeCandidate010VotingSetup().refs[1]).endCell();
    const proposal = await createProposal({
      paramIdx: 11, paramValue: value, isCritical: true,
    });
    expect(responseTag(proposal.tx)).toBe(ANSWER_TAG_PROPOSAL_INVALID_VALUE);
    expect(await getStoredProposal(proposal.hash)).toBeNull();
  });

  it("cannot delete parameter 11 through an accepted proposal", async () => {
    const original = (await getters().getParams()).getRaw(11)!;
    const proposal = await createProposal({ paramIdx: 11, paramValue: null, isCritical: true });
    const data = await getters().getData();
    const key = bufferToBigInt(proposal.hash);
    const stored = data.proposals.get(key)!;
    stored.weightRemaining = 0n;
    stored.wins = 3;
    data.proposals.set(key, stored);
    await replaceConfigData(data);
    const tx = await sendVote(makeVoteBody(initialRound.keyPairs[0], 0,
      proposal.hash, initialRound.cell.hash()));
    expectNotAborted(tx);
    expect((await getters().getParams()).getRaw(11)).toEqualCell(original);
    expect(responseTag((await createProposal({ paramIdx: 101,
      paramValue: beginCell().storeUint(1, 1).endCell(), isCritical: false })).tx))
      .toBe(ANSWER_TAG_PROPOSAL_CREATED);
  });

  it("rejects an unwinnable parameter 11 proposal at creation", async () => {
    const original = (await getters().getParams()).getRaw(11)!;
    const badNormal = makeProposalSetup({
      minTotalRounds: 2, maxTotalRounds: 2, minWins: 3, maxLosses: 1,
      minStoreSec: 1, maxStoreSec: 10_000_000, bitPrice: 1, cellPrice: 500,
    });
    const invalid = beginCell().storeUint(0x91, 8).storeRef(badNormal)
      .storeRef(makeProposalSetup({ minTotalRounds: 4, maxTotalRounds: 7,
        minWins: 4, maxLosses: 2, minStoreSec: 5_000_000,
        maxStoreSec: 20_000_000, bitPrice: 2, cellPrice: 1000 })).endCell();
    const proposal = await createProposal({ paramIdx: 11, paramValue: invalid, isCritical: true });
    expect(responseTag(proposal.tx)).toBe(ANSWER_TAG_PROPOSAL_INVALID_VALUE);
    expect(await getStoredProposal(proposal.hash)).toBeNull();
    expect((await getters().getParams()).getRaw(11)).toEqualCell(original);
  });

  it("rejects a proposal to replace the master key with a weak key", async () => {
    const proposal = await createProposal({
      paramIdx: PARAM_IDX_OWN_PUBKEY,
      paramValue: beginCell().storeUint(0, 256).endCell(),
      isCritical: true,
    });
    expect(responseTag(proposal.tx)).toBe(ANSWER_TAG_PROPOSAL_INVALID_VALUE);
    expect(await getStoredProposal(proposal.hash)).toBeNull();
  });

  it("acknowledges a proposal when configured storage prices are zero", async () => {
    params.setRaw(11, makeCandidate010VotingSetup(true));
    blockchain.setConfig(params.toCell());
    const data = await getters().getData();
    data.configRoot.set(11, params.getRaw(11)!);
    await replaceConfigData(data);

    const proposal = await createProposal({
      paramIdx: 101,
      paramValue: beginCell().storeUint(1, 1).endCell(),
      isCritical: false,
    });
    expect(responseTag(proposal.tx)).toBe(ANSWER_TAG_PROPOSAL_CREATED);
    expect(await getStoredProposal(proposal.hash)).not.toBeNull();
  });

  it("does not execute a proposal that points config parameter zero elsewhere", async () => {
    const original = (await getters().getParams()).getRaw(0);
    const proposal = await createProposal({
      paramIdx: 0,
      paramValue: beginCell().storeUint(0, 256).endCell(),
      isCritical: true,
    });
    expect(responseTag(proposal.tx)).toBe(ANSWER_TAG_PROPOSAL_CREATED);
    const data = await getters().getData();
    const key = bufferToBigInt(proposal.hash);
    const stored = data.proposals.get(key)!;
    stored.weightRemaining = 0n;
    stored.wins = 3;
    data.proposals.set(key, stored);
    await replaceConfigData(data);

    const tx = await sendVote(makeVoteBody(
      initialRound.keyPairs[0], 0, proposal.hash, initialRound.cell.hash(),
    ));
    expectNotAborted(tx);
    expect((await getters().getParams()).getRaw(0)).toEqualCell(original!);
  });

  const specialProposalCases: Array<{
    name: string;
    paramIdx: number;
    makeValue: () => Cell;
  }> = [
    {
      name: "master-key replacement",
      paramIdx: PARAM_IDX_OWN_PUBKEY,
      makeValue: () =>
        beginCell().storeBuffer(makeKeyPair(241).publicKey).endCell(),
    },
    {
      name: "config-code replacement",
      paramIdx: PARAM_IDX_CONFIG_CODE,
      makeValue: () =>
        beginCell()
          .storeRef(beginCell().storeUint(0x11111111, 32).endCell())
          .endCell(),
    },
    {
      name: "elector-code replacement",
      paramIdx: PARAM_IDX_ELECTOR_CODE,
      makeValue: () =>
        beginCell()
          .storeRef(beginCell().storeUint(0x22222222, 32).endCell())
          .endCell(),
    },
  ];

  it.each(specialProposalCases)(
    "rejects normal classification for $name",
    async ({ paramIdx, makeValue }) => {
      const proposal = await createProposal({
        paramIdx,
        paramValue: makeValue(),
        isCritical: false,
      });

      expect(responseTag(proposal.tx)).toBe(
        ANSWER_TAG_PROPOSAL_EXPECTED_CRITICAL,
      );
      expect(await getStoredProposal(proposal.hash)).toBeNull();
    },
  );

  it.each(specialProposalCases)(
    "does not execute a stored normally classified $name",
    async ({ paramIdx, makeValue }) => {
      const proposalHash = await seedStoredNormalSpecialProposal(
        paramIdx,
        makeValue(),
      );
      const beforeData = await getters().getData();
      const beforeCodeHash = await getters().getCodeHash();

      const tx = await sendVote(
        makeVoteBody(
          initialRound.keyPairs[0],
          0,
          proposalHash,
          initialRound.cell.hash(),
        ),
      );
      expectNotAborted(tx);

      const afterData = await getters().getData();
      expect(tx.outMessages.size).toBe(1);
      expect(afterData.publicKey).toBe(beforeData.publicKey);
      expect(await getters().getCodeHash()).toEqual(beforeCodeHash);
      expect(await getStoredProposal(proposalHash)).toBeNull();
    },
  );

  it("applies a critical master-key proposal only after four winning vset rounds", async () => {
    const rounds = [
      initialRound,
      makeValidatorRound(20, 20, 10_020),
      makeValidatorRound(40, 40, 10_040),
      makeValidatorRound(60, 60, 10_060),
    ];
    const newMasterKey = makeKeyPair(242);
    const proposal = await createProposal({
      paramIdx: PARAM_IDX_OWN_PUBKEY,
      paramValue: beginCell().storeBuffer(newMasterKey.publicKey).endCell(),
      isCritical: true,
    });
    expect(responseTag(proposal.tx)).toBe(ANSWER_TAG_PROPOSAL_CREATED);

    for (let roundIndex = 0; roundIndex < rounds.length; roundIndex++) {
      if (roundIndex > 0) {
        await activateValidatorRound(rounds[roundIndex]);
      }

      await castQuorum(rounds[roundIndex], proposal.hash);

      const data = await getters().getData();
      if (roundIndex < rounds.length - 1) {
        const state = await getStoredProposal(proposal.hash);
        expect(state).not.toBeNull();
        expect(state!.wins).toBe(roundIndex + 1);
        expect(data.publicKey).toBe(bufferToBigInt(masterKey.publicKey));
      } else {
        expect(await getStoredProposal(proposal.hash)).toBeNull();
        expect(data.publicKey).toBe(bufferToBigInt(newMasterKey.publicKey));
      }
    }
  });

  it("rejects a replayed special-proposal vote on a new same-set instance", async () => {
    const value = beginCell().storeBuffer(makeKeyPair(244).publicKey).endCell();
    const first = await createProposal({ paramIdx: PARAM_IDX_OWN_PUBKEY,
      paramValue: value, isCritical: true });
    const capturedVote = makeVoteBody(initialRound.keyPairs[0], 0,
      first.hash, initialRound.cell.hash());
    const data = await getters().getData();
    const key = bufferToBigInt(first.hash);
    const stored = data.proposals.get(key)!;
    stored.weightRemaining = 0n;
    stored.wins = 3;
    data.proposals.set(key, stored);
    await replaceConfigData(data);
    expectNotAborted(await sendVote(capturedVote));
    expect(await getStoredProposal(first.hash)).toBeNull();

    const second = await createProposal({ paramIdx: PARAM_IDX_OWN_PUBKEY,
      paramValue: value, isCritical: true });
    expect(second.hash).toEqual(first.hash);
    expect(voteDomains.get(second.hash.toString("hex"))!.instanceId)
      .not.toBe(stored.instanceId);
    const replay = await sendVote(capturedVote);
    assert(replay.description.type === "generic");
    assert(replay.description.computePhase.type === "vm");
    expect(replay.description.computePhase.exitCode).toBe(34);
    expect((await getStoredProposal(second.hash))!.voters.size).toBe(0);
    expectNotAborted(await sendVote(makeVoteBody(initialRound.keyPairs[0], 0,
      second.hash, initialRound.cell.hash())));
  });

  it("invalidates old signatures when a proposal expiry is extended", async () => {
    const value = beginCell().storeUint(9, 8).endCell();
    const first = await createProposal({ paramIdx: 101,
      paramValue: value, isCritical: false });
    const oldVote = makeVoteBody(initialRound.keyPairs[0], 0,
      first.hash, initialRound.cell.hash());
    const oldDomain = voteDomains.get(first.hash.toString("hex"))!;
    blockchain.now = (blockchain.now ?? 10) + 1;
    const renewed = await createProposal({ paramIdx: 101,
      paramValue: value, isCritical: false });
    expect(renewed.hash).toEqual(first.hash);
    expect(responseTag(renewed.tx)).toBe(ANSWER_TAG_PROPOSAL_CREATED);
    const newDomain = voteDomains.get(first.hash.toString("hex"))!;
    expect(newDomain.instanceId).toBe(oldDomain.instanceId);
    expect(newDomain.expireAt).toBeGreaterThan(oldDomain.expireAt);
    const replay = await sendVote(oldVote);
    assert(replay.description.type === "generic");
    assert(replay.description.computePhase.type === "vm");
    expect(replay.description.computePhase.exitCode).toBe(34);
    expectNotAborted(await sendVote(makeVoteBody(initialRound.keyPairs[0], 0,
      first.hash, initialRound.cell.hash())));
  });

  it("removes and restores the master key through critical proposals", async () => {
    const removal = await createProposal({
      paramIdx: PARAM_IDX_OWN_PUBKEY,
      paramValue: null,
      isCritical: true,
    });
    expect(responseTag(removal.tx)).toBe(ANSWER_TAG_PROPOSAL_CREATED);
    const data = await getters().getData();
    const stored = data.proposals.get(bufferToBigInt(removal.hash))!;
    stored.weightRemaining = 0n;
    stored.wins = 3;
    data.proposals.set(bufferToBigInt(removal.hash), stored);
    await replaceConfigData(data);
    expectNotAborted(await sendVote(makeVoteBody(
      initialRound.keyPairs[0], 0, removal.hash, initialRound.cell.hash(),
    )));
    expect((await getters().getData()).publicKey).toBe(0n);

    const newMasterKey = makeKeyPair(243);
    const masterAction = (key: KeyPair, seqno: number) => {
      const signed = beginCell()
        .storeUint(0x43665021, 32)
        .storeUint(seqno, 32)
        .storeUint(0xffffffff, 32)
        .storeInt(101, 32)
        .storeRef(beginCell().storeUint(42, 32).endCell())
        .endCell();
      return beginCell()
        .storeBuffer(sign(signed.hash(), key.secretKey))
        .storeSlice(signed.asSlice())
        .endCell();
    };
    const sendMaster = (body: Cell) => config.receiveMessage({
      info: { type: "external-in" as const, dest: CONFIG_ADDR, importFee: 0n },
      body,
    });
    await expect(sendMaster(masterAction(masterKey, 0))).rejects.toMatchObject({ exitCode: 34 });

    const proposal = await createProposal({
      paramIdx: PARAM_IDX_OWN_PUBKEY,
      paramValue: beginCell().storeBuffer(newMasterKey.publicKey).endCell(),
      isCritical: true,
    });
    expect(responseTag(proposal.tx)).toBe(ANSWER_TAG_PROPOSAL_CREATED);
    const rounds = [initialRound, makeValidatorRound(20, 20, 10_020),
      makeValidatorRound(40, 40, 10_040), makeValidatorRound(60, 60, 10_060)];
    for (let i = 0; i < rounds.length; i++) {
      if (i > 0) await activateValidatorRound(rounds[i]);
      await castQuorum(rounds[i], proposal.hash);
    }
    expect((await getters().getData()).publicKey).toBe(bufferToBigInt(newMasterKey.publicKey));
    const tx = await sendMaster(masterAction(newMasterKey, 0));
    expectNotAborted(tx);
    expect((await getters().getParams()).getRaw(101))
      .toEqualCell(beginCell().storeUint(42, 32).endCell());
  });

  function getters(): SandboxContract<Config> {
    return blockchain.openContract(Config.createFromAddress(config.address));
  }

  async function getStoredProposal(proposalHash: Buffer) {
    const data = await getters().getData();
    const proposal = data.proposals.get(bufferToBigInt(proposalHash));
    return proposal == null
      ? null
      : { ...proposal, voters: new Set(proposal.voters.keys()) };
  }

  async function createProposal(args: {
    paramIdx: number;
    paramValue: Cell | null;
    isCritical: boolean;
  }): Promise<{ hash: Buffer; tx: ConfigTransaction }> {
    const rawContent = beginCell()
      .storeUint(0xf3, 8)
      .storeInt(args.paramIdx, 32)
      .storeMaybeRef(args.paramValue)
      .storeBit(0)
      .endCell();
    const hash = rawContent.hash();
    const ttl = args.isCritical
      ? CRITICAL_MIN_STORE_SEC
      : NORMAL_MIN_STORE_SEC;

    const tx = await config.receiveMessage(
      simpleInternal({
        src: PROPOSER_ADDR,
        dest: CONFIG_ADDR,
        value: toNano(100),
        body: beginCell()
          .storeUint(CONFIG_OP_CREATE_PROPOSAL, 32)
          .storeUint(nextQueryId(), 64)
          .storeUint(ttl, 32)
          .storeRef(rawContent)
          .storeBit(args.isCritical)
          .endCell(),
      }),
    );
    expectNotAborted(tx);
    const stored = await getStoredProposal(hash);
    if (stored != null) {
      voteDomains.set(hash.toString("hex"), {
        instanceId: stored.instanceId,
        expireAt: stored.expireAt,
      });
    }
    return { hash, tx };
  }

  async function sendVote(body: Cell): Promise<ConfigTransaction> {
    return config.receiveMessage(
      simpleInternal({
        src: RELAYER_ADDR,
        dest: CONFIG_ADDR,
        value: toNano(1),
        body,
      }),
    );
  }

  async function seedStoredNormalSpecialProposal(
    paramIdx: number,
    paramValue: Cell,
  ): Promise<Buffer> {
    const template = await createProposal({
      paramIdx: 101,
      paramValue: beginCell().storeUint(0x51eed, 32).endCell(),
      isCritical: false,
    });
    expect(responseTag(template.tx)).toBe(ANSWER_TAG_PROPOSAL_CREATED);

    const data = await getters().getData();
    const key = bufferToBigInt(template.hash);
    const proposal = data.proposals.get(key);
    assert(proposal != null);
    proposal.content = { paramIdx, paramValue, prevParamValueHash: null };
    proposal.weightRemaining = 0n;
    proposal.wins = 1;
    data.proposals.set(key, proposal);
    await replaceConfigData(data);
    return template.hash;
  }

  async function castQuorum(round: ValidatorRound, proposalHash: Buffer) {
    for (let validatorIdx = 0; validatorIdx < round.keyPairs.length; validatorIdx++) {
      const tx = await sendVote(
        makeVoteBody(
          round.keyPairs[validatorIdx],
          validatorIdx,
          proposalHash,
          round.cell.hash(),
        ),
      );
      expectNotAborted(tx);
    }
  }

  async function activateValidatorRound(round: ValidatorRound) {
    blockchain.now = round.vset.utimeSince - 1;
    const installTx = await config.receiveMessage(
      simpleInternal({
        src: ELECTOR_ADDR,
        dest: CONFIG_ADDR,
        value: toNano(1),
        body: beginCell()
          .storeUint(CONFIG_OP_SET_NEXT_VALIDATOR_SET, 32)
          .storeUint(nextQueryId(), 64)
          .storeRef(round.cell)
          .endCell(),
      }),
    );
    expectNotAborted(installTx);
    expect(responseTag(installTx)).toBe(ELECTOR_OP_CONFIRM_VSET);

    blockchain.now = round.vset.utimeSince;
    await config.runTickTock("tick");

    const storedParams = await getters().getParams();
    expect(storedParams.getCurrentVsetHash()).toEqual(round.cell.hash());
    blockchain.setConfig(storedParams.toCell());
    params = storedParams;
  }

  async function replaceCurrentRound(round: ValidatorRound) {
    const data = await getters().getData();
    data.configRoot.set(34, round.cell);
    data.configRoot.delete(36);
    await replaceConfigData(data);

    params.setCurrentVset(round.vset);
    params.setNextVset(null);
    blockchain.setConfig(params.toCell());
  }

  async function replaceConfigData(
    data: ReturnType<typeof loadConfigData>,
  ) {
    await blockchain.setShardAccount(
      CONFIG_ADDR,
      createShardAccount({
        address: CONFIG_ADDR,
        balance: toNano(500),
        code,
        data: beginCell().store(storeConfigData(data)).endCell(),
      }),
    );
    config = await blockchain.getContract(CONFIG_ADDR);
  }

  function nextQueryId(): number {
    return queryId++;
  }
});

function makeVoteBody(
  keyPair: KeyPair,
  validatorIdx: number,
  proposalHash: Buffer,
  vsetHash: Buffer,
): Cell {
  const signedData = makeSignedVoteData(validatorIdx, proposalHash, vsetHash);
  const signature = sign(signedData, keyPair.secretKey);

  return beginCell()
    .storeUint(CONFIG_OP_VOTE_FOR_PROPOSAL, 32)
    .storeUint(1, 64)
    .storeBuffer(signature)
    .storeBuffer(signedData.subarray(0, 38))
    .endCell();
}

function makeSignedVoteData(
  validatorIdx: number, proposalHash: Buffer, vsetHash: Buffer,
): Buffer {
  const domain = voteDomains.get(proposalHash.toString("hex"));
  assert(domain != null);
  const signedData = Buffer.alloc(4 + 2 + 32 + 32 + 8 + 4);
  signedData.writeUInt32BE(SIGNED_PROPOSAL_VOTE_TAG, 0);
  signedData.writeUInt16BE(validatorIdx, 4);
  proposalHash.copy(signedData, 6);
  vsetHash.copy(signedData, 38);
  signedData.writeBigUInt64BE(domain.instanceId, 70);
  signedData.writeUInt32BE(domain.expireAt, 78);
  return signedData;
}

function makeKeyPair(seedByte: number): KeyPair {
  return keyPairFromSeed(Buffer.alloc(32, seedByte));
}

function makeValidatorRound(
  seedBase: number,
  utimeSince: number,
  utimeUntil: number,
  keyPairs?: KeyPair[],
): ValidatorRound {
  keyPairs ??= [0, 1, 2, 3].map((offset) =>
    makeKeyPair(seedBase + offset),
  );
  const validators = Dictionary.empty(
    Dictionary.Keys.Uint(16),
    ValidatorDescrValue,
  );
  for (let validatorIdx = 0; validatorIdx < keyPairs.length; validatorIdx++) {
    validators.set(validatorIdx, {
      pubkey: bufferToBigInt(keyPairs[validatorIdx].publicKey),
      weight: 1n,
      adnlAddr: null,
    });
  }

  const vset: ValidatorSet = {
    utimeSince,
    utimeUntil,
    main: keyPairs.length,
    totalWeight: BigInt(keyPairs.length),
    validators,
  };
  const cell = beginCell().store(storeValidatorSet(vset)).endCell();
  return { keyPairs, vset, cell };
}

function makeCandidate010VotingSetup(free = false): Cell {
  const normal = makeProposalSetup({
    minTotalRounds: 2,
    maxTotalRounds: 3,
    minWins: 2,
    maxLosses: 2,
    minStoreSec: NORMAL_MIN_STORE_SEC,
    maxStoreSec: 10_000_000,
    bitPrice: free ? 0 : 1,
    cellPrice: free ? 0 : 500,
  });
  const critical = makeProposalSetup({
    minTotalRounds: 4,
    maxTotalRounds: 7,
    minWins: 4,
    maxLosses: 2,
    minStoreSec: CRITICAL_MIN_STORE_SEC,
    maxStoreSec: 20_000_000,
    bitPrice: free ? 0 : 2,
    cellPrice: free ? 0 : 1_000,
  });
  return beginCell()
    .storeUint(0x91, 8)
    .storeRef(normal)
    .storeRef(critical)
    .endCell();
}

function makeCandidate010CriticalParams(): Cell {
  const unitValue: DictionaryValue<boolean> = {
    serialize: () => {},
    parse: () => true,
  };
  const critical = Dictionary.empty(
    Dictionary.Keys.Int(32),
    unitValue,
  );
  for (const paramIdx of [0, 1, 9, 10, 12, 14, 15, 16, 17, 32, 34, 36]) {
    critical.set(paramIdx, true);
  }
  return beginCell().storeDictDirect(critical).endCell();
}

function makeProposalSetup(args: {
  minTotalRounds: number;
  maxTotalRounds: number;
  minWins: number;
  maxLosses: number;
  minStoreSec: number;
  maxStoreSec: number;
  bitPrice: number;
  cellPrice: number;
}): Cell {
  return beginCell()
    .storeUint(0x36, 8)
    .storeUint(args.minTotalRounds, 8)
    .storeUint(args.maxTotalRounds, 8)
    .storeUint(args.minWins, 8)
    .storeUint(args.maxLosses, 8)
    .storeUint(args.minStoreSec, 32)
    .storeUint(args.maxStoreSec, 32)
    .storeUint(args.bitPrice, 32)
    .storeUint(args.cellPrice, 32)
    .endCell();
}

function expectNotAborted(tx: ConfigTransaction) {
  assert(tx.description.type === "generic");
  expect(tx.description.aborted).toBe(false);
}

function responseTag(tx: ConfigTransaction): number {
  expect(tx.outMessages.size).toBe(1);
  return tx.outMessages.get(0)!.body.beginParse().loadUint(32);
}
