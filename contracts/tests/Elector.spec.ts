import fs from "fs";
import path from "path";
import assert from "assert";
import "@ton/test-utils";
import {
  Address,
  address,
  beginCell,
  Cell,
  Dictionary,
  SendMode,
  toNano,
} from "@ton/core";
import { compile } from "@ton/blueprint";
import {
  Blockchain,
  createShardAccount,
  SandboxContract,
  SmartContract,
} from "@ton/sandbox";
import { TychoExecutor, cryptoWithSignatureId } from "@tychosdk/emulator";

import {
  ELECTOR_OP_UPGRADE_CODE,
  ELECTOR_OP_RECOVER_STAKE,
  ELECTOR_OP_NEW_STAKE,
  ELECTOR_OP_CONFIRM_VSET,
  ELECTOR_OP_REJECT_VSET,
  ANSWER_TAG_STAKE_REJECTED,
  ANSWER_TAG_CODE_ACCEPTED,
  ANSWER_TAG_STAKE_RECOVERED,
  Elector,
  ElectorData,
  ParticipantListExtended,
  storeElectorData,
} from "../wrappers/Elector";
import {
  bufferToBigInt,
  Crypto,
  ConfigParams,
  makeStubValidatorSet,
  storeValidatorSet,
  ValidatorAccount,
  VsetTimings,
  simpleInternal,
} from "../wrappers/util";
import { storeConfigData } from "../wrappers/Config";

const ELECTOR_ADDR = address(
  "-1:3333333333333333333333333333333333333333333333333333333333333333"
);
const CONFIG_ADDR = address(
  "-1:5555555555555555555555555555555555555555555555555555555555555555"
);

describe("Elector", () => {
  let code: Cell;
  let executor: TychoExecutor;
  let globalId: number;
  let crypto: ReturnType<typeof cryptoWithSignatureId>;
  let blockchain: Blockchain;
  let elector: SmartContract;
  let timings: VsetTimings;

  beforeAll(async () => {
    code = await compile("Elector", { debugInfo: true });
    executor = await TychoExecutor.create();
  });

  beforeEach(async () => {
    const config = new ConfigParams(TychoExecutor.defaultConfig);
    config.setVsetSize({
      maxValidators: 1000,
      maxMainValidators: 100,
      minValidators: 3,
    });
    config.setVsetStakeConfig({
      minStake: toNano(10000),
      maxStake: toNano(100000),
      minTotalStake: toNano(20000),
    });
    globalId = config.getGlobalId();
    timings = config.getVsetTimings();
    crypto = cryptoWithSignatureId(globalId);

    blockchain = await Blockchain.create({
      config: config.toCell(),
      executor,
    });

    await blockchain.setShardAccount(
      ELECTOR_ADDR,
      createShardAccount({
        address: ELECTOR_ADDR,
        balance: toNano(500),
        code,
        data: beginCell()
          .store(
            storeElectorData({
              currentElection: null,
              credits: Dictionary.empty(),
              pastElections: Dictionary.empty(),
              grams: 0n,
              activeId: 0,
              activeHash: 0n,
            })
          )
          .endCell(),
        workchain: -1,
      })
    );

    elector = await blockchain.getContract(ELECTOR_ADDR);
    await blockchain.setVerbosityForAddress(elector.address, {
      blockchainLogs: true,
      debugLogs: true,
      //vmLogs: 'vm_logs',
    });
  });

  it("should parse data", async () => {
    const data = await getters(blockchain, elector).getData();
    expect(data).not.toBeNull();
  });

  it("credits every coin above the configured maximum stake", async () => {
    const validators = [0, 1, 2].map((i) =>
      ValidatorAccount.makeStub(address(`-1:${`e${i}`.repeat(32)}`))
    );
    const stakes = [toNano(150000), toNano(10000), toNano(10000)];
    blockchain.now = time(timings.electedFor - timings.electionsBeginBefore + 1);
    const electionId = await startElection({ blockchain, elector });
    for (let i = 0; i < validators.length; i++) {
      await elector.receiveMessage(
        validators[i].createStakeMessage(ELECTOR_ADDR, {
          stake: stakes[i], stakeAt: electionId, crypto,
        })
      );
    }
    blockchain.now = time(timings.electedFor - timings.electionsEndBefore + 1);
    await finishElection({ blockchain, elector, electionId });

    const state = await getters(blockchain, elector).getData();
    assert(state);
    const frozen = state.pastElections.get(electionId)?.frozenDict.get(
      bufferToBigInt(validators[0].keyPair.publicKey)
    );
    assert(frozen);
    expect(state.credits.get(bufferToBigInt(validators[0].address.hash)))
      .toBe(stakes[0] - frozen.stake);
  });

  it("rejects a forged stake signed by a small-order validator key", async () => {
    const wallet = address(`-1:${"ab".repeat(32)}`);
    blockchain.now = time(timings.electedFor - timings.electionsBeginBefore + 1);
    const electionId = await startElection({ blockchain, elector });
    const identity = Buffer.alloc(32);
    identity[0] = 1;
    const forgedSignature = Buffer.concat([identity, Buffer.alloc(32)]);
    const body = beginCell()
      .storeUint(ELECTOR_OP_NEW_STAKE, 32)
      .storeUint(1, 64)
      .storeBuffer(identity)
      .storeUint(electionId, 32)
      .storeUint(3 << 16, 32)
      .storeBuffer(identity)
      .storeRef(beginCell().storeBuffer(forgedSignature).endCell())
      .endCell();
    const tx = await elector.receiveMessage(simpleInternal({
      src: wallet, dest: ELECTOR_ADDR, bounce: true,
      value: toNano(10001), body,
    }));
    const response = tx.outMessages.get(0)?.body.beginParse();
    assert(response);
    expect(response.loadUint(32)).toBe(ANSWER_TAG_STAKE_REJECTED);
    const state = await getters(blockchain, elector).getData();
    expect(state?.currentElection?.participants.size).toBe(0);
  });

  it("returns frozen stakes when the config update message bounces", async () => {
    const validators = [0, 1, 2].map((i) =>
      ValidatorAccount.makeStub(address(`-1:${`e${i}`.repeat(32)}`))
    );
    const stake = toNano(10000);
    blockchain.now = time(timings.electedFor - timings.electionsBeginBefore + 1);
    const electionId = await startElection({ blockchain, elector });
    await sendStakes({ blockchain, elector, stake, validators,
      electionId, count: 3, crypto });
    blockchain.now = time(timings.electedFor - timings.electionsEndBefore + 1);
    const request = await elector.runTickTock("tick");
    const configContract = await blockchain.getContract(CONFIG_ADDR);
    const configTx = await configContract.receiveMessage(request.outMessages.get(0)!);
    expect(configTx.description.type).toBe("generic");
    if (configTx.description.type === "generic") expect(configTx.description.aborted).toBe(true);
    const bounce = configTx.outMessages.get(0)!;
    expect(bounce.info.type).toBe("internal");
    if (bounce.info.type === "internal") expect(bounce.info.bounced).toBe(true);
    await elector.receiveMessage(bounce);
    const state = await getters(blockchain, elector).getData();
    assert(state);
    expect(state.currentElection).toBeNull();
    expect(state.pastElections.has(electionId)).toBe(false);
    for (const validator of validators) {
      expect(state.credits.get(bufferToBigInt(validator.address.hash)))
        .toBe(stake);
    }
  });

  it("recovers only once from a real config rejection", async () => {
    const invalid = new ConfigParams(blockchain.config);
    invalid.setVsetSize({ maxValidators: 1000, maxMainValidators: 0, minValidators: 3 });
    blockchain.setConfig(invalid.toCell());
    await blockchain.setShardAccount(CONFIG_ADDR, createShardAccount({
      address: CONFIG_ADDR, balance: toNano(500), code: await compile("Config"),
      data: beginCell().store(storeConfigData({
        configRoot: Dictionary.loadDirect(Dictionary.Keys.Int(32),
          Dictionary.Values.Cell(), invalid.toCell()),
        seqno: 0, publicKey: 1n, proposals: Dictionary.empty(),
      })).endCell(), workchain: -1,
    }));
    const configContract = await blockchain.getContract(CONFIG_ADDR);
    const validators = [0, 1, 2].map((i) =>
      ValidatorAccount.makeStub(address(`-1:${`e${i}`.repeat(32)}`))
    );
    const stake = toNano(10000);
    blockchain.now = time(timings.electedFor - timings.electionsBeginBefore + 1);
    const electionId = await startElection({ blockchain, elector });
    await sendStakes({ blockchain, elector, stake, validators,
      electionId, count: 3, crypto });
    blockchain.now = time(timings.electedFor - timings.electionsEndBefore + 1);
    const request = await elector.runTickTock("tick");
    const configTx = await configContract.receiveMessage(request.outMessages.get(0)!);
    expect(configTx.description.type).toBe("generic");
    expect(configTx.outMessages.size).toBe(1);
    const rejected = configTx.outMessages.get(0)!;
    expect(rejected.info.type).toBe("internal");
    if (rejected.info.type === "internal") expect(rejected.info.bounced).toBe(false);
    expect(rejected.body.beginParse().loadUint(32)).toBe(ELECTOR_OP_REJECT_VSET);

    const outsider = address(`-1:${"aa".repeat(32)}`);
    await elector.receiveMessage(simpleInternal({
      src: outsider, dest: ELECTOR_ADDR,
      value: toNano(1), body: rejected.body,
    }));
    expect((await getters(blockchain, elector).getData())?.currentElection?.finished).toBe(true);
    await elector.receiveMessage(rejected);
    const recovered = await getters(blockchain, elector).getData();
    assert(recovered);
    expect(recovered.currentElection).toBeNull();
    expect(recovered.pastElections.has(electionId)).toBe(false);
    for (const validator of validators) {
      expect(recovered.credits.get(bufferToBigInt(validator.address.hash))).toBe(stake);
    }
    await elector.receiveMessage(rejected);
    const repeated = await getters(blockchain, elector).getData();
    expect(repeated?.credits.size).toBe(3);
    for (const validator of validators) {
      expect(repeated?.credits.get(bufferToBigInt(validator.address.hash))).toBe(stake);
    }
  });

  it("documents the pending election hang when the config address changes", async () => {
    const validators = [0, 1, 2].map((i) =>
      ValidatorAccount.makeStub(address(`-1:${`e${i}`.repeat(32)}`))
    );
    blockchain.now = time(timings.electedFor - timings.electionsBeginBefore + 1);
    const electionId = await startElection({ blockchain, elector });
    await sendStakes({ blockchain, elector, stake: toNano(10000),
      validators, electionId, count: 3, crypto });
    blockchain.now = time(timings.electedFor - timings.electionsEndBefore + 1);
    await finishElection({ blockchain, elector, electionId });

    const params = blockchain.config.asSlice().loadDictDirect(
      Dictionary.Keys.Int(32), Dictionary.Values.Cell());
    params.set(0, beginCell().storeBuffer(Buffer.alloc(32, 0x66)).endCell());
    blockchain.setConfig(beginCell().storeDictDirect(params).endCell());
    await elector.receiveMessage(simpleInternal({
      src: CONFIG_ADDR, dest: ELECTOR_ADDR, value: toNano(1),
      body: beginCell().storeUint(ELECTOR_OP_CONFIRM_VSET, 32)
        .storeUint(electionId, 64).endCell(),
    }));
    await elector.runTickTock("tick");
    const state = await getters(blockchain, elector).getData();
    expect(state?.currentElection?.finished).toBe(true);
    expect(state?.pastElections.has(electionId)).toBe(true);
  });

  it("documents the pending election hang when governance replaces its validator set", async () => {
    const validators = [0, 1, 2].map((i) =>
      ValidatorAccount.makeStub(address(`-1:${`e${i}`.repeat(32)}`))
    );
    blockchain.now = time(timings.electedFor - timings.electionsBeginBefore + 1);
    const electionId = await startElection({ blockchain, elector });
    await sendStakes({ blockchain, elector, stake: toNano(10000),
      validators, electionId, count: 3, crypto });
    blockchain.now = time(timings.electedFor - timings.electionsEndBefore + 1);
    const requested = await finishElection({ blockchain, elector, electionId });
    const config = new ConfigParams(blockchain.config);
    config.setNextVset(requested);
    blockchain.setConfig(config.toCell());
    const replacement = await makeStubValidatorSet({
      utimeSince: electionId + 100, utimeUntil: electionId + 100 + timings.electedFor,
      validatorCount: 3,
    });
    config.setNextVset(replacement);
    blockchain.setConfig(config.toCell());
    await elector.runTickTock("tick");
    const state = await getters(blockchain, elector).getData();
    expect(state?.currentElection?.finished).toBe(true);
    expect(state?.pastElections.has(electionId)).toBe(true);
  });

  it("forms elections after the signed 32-bit timestamp boundary", async () => {
    const boundary = 0x80000000;
    const config = new ConfigParams(blockchain.config);
    const vset = await makeStubValidatorSet({
      utimeSince: boundary,
      utimeUntil: boundary + timings.electedFor,
      validatorCount: 3,
    });
    config.setCurrentVset(vset);
    config.setNextVset(null);
    blockchain.setConfig(config.toCell());

    const validators = [0, 1, 2].map((i) =>
      ValidatorAccount.makeStub(address(`-1:${`e${i}`.repeat(32)}`))
    );
    blockchain.now = boundary + timings.electedFor - timings.electionsBeginBefore + 61;
    const electionId = await startElection({ blockchain, elector });
    await sendStakes({ blockchain, elector, stake: toNano(10000),
      validators, electionId, count: 3, crypto });
    blockchain.now = boundary + timings.electedFor - timings.electionsEndBefore + 61;
    await finishElection({ blockchain, elector, electionId });
  });

  it("should run full election cycle", async () => {
    const validators = Array(4)
      .fill(null)
      .map((_, i) =>
        ValidatorAccount.makeStub(address(`-1:${`e${i}`.repeat(32)}`))
      );

    const stake = toNano(10000);

    // Start election
    blockchain.now = time(
      timings.electedFor - timings.electionsBeginBefore + 1
    );
    const firstElectionId = await startElection({ blockchain, elector });

    await sendStakes({
      blockchain,
      elector,
      stake,
      validators,
      electionId: firstElectionId,
      count: 3,
      crypto,
    });

    // Shift time to when the first election ends
    blockchain.now = time(timings.electedFor - timings.electionsEndBefore + 1);
    const firstVset = await finishElection({
      blockchain,
      elector,
      electionId: firstElectionId,
    });

    // Simulate config change
    blockchain.now = time(timings.electedFor + 1);
    await syncVset({
      blockchain,
      elector,
      vset: firstVset,
      electionId: firstElectionId,
    });

    // Start next election
    blockchain.now = time(
      2 * timings.electedFor - timings.electionsBeginBefore + 1
    );
    const nextElectionId = await startElection({ blockchain, elector });

    await sendStakes({
      blockchain,
      elector,
      stake,
      validators,
      electionId: nextElectionId,
      count: 3,
      crypto,
    });

    // Shift time to when the next election ends
    blockchain.now = time(
      2 * timings.electedFor - timings.electionsEndBefore + 1
    );
    const nextVset = await finishElection({
      blockchain,
      elector,
      electionId: nextElectionId,
    });

    // Simulate config change
    blockchain.now = time(2 * timings.electedFor + 1);
    await syncVset({
      blockchain,
      elector,
      vset: nextVset,
      electionId: nextElectionId,
    });

    // Start next election
    blockchain.now = time(
      3 * timings.electedFor - timings.electionsBeginBefore + 1
    );
    await startElection({ blockchain, elector });

    // Check unfreeze
    await elector.runTickTock("tock");

    const data = await getters(blockchain, elector).getData();
    assert(data != null);
    expect(data.credits.size).toEqual(3);
    for (const validator of validators.slice(0, 3)) {
      const addr = bufferToBigInt(validator.address.hash);
      expect(data.credits.get(addr)).toEqual(stake);
    }
  });

  it("can restore failed election", async () => {
    const validators = Array(4)
      .fill(null)
      .map((_, i) =>
        ValidatorAccount.makeStub(address(`-1:${`e${i}`.repeat(32)}`))
      );

    const stake = toNano(10000);

    // Start election
    blockchain.now = time(
      timings.electedFor - timings.electionsBeginBefore + 1
    );
    const firstElectionId = await startElection({ blockchain, elector });

    await sendStakes({
      blockchain,
      elector,
      stake,
      validators,
      electionId: firstElectionId,
      count: 2, // 1 was left behind
      crypto,
    });

    // Shift time to when the first election ends
    blockchain.now = time(timings.electedFor - timings.electionsEndBefore + 1);
    {
      await elector.runTickTock("tick");

      const data = await getters(blockchain, elector).getData();
      assert(data != null);

      // Elections should not pass
      let pastElection = data.pastElections.get(firstElectionId);
      expect(pastElection).toBeUndefined();

      // Current election should be marked as `failed`.
      assert(data.currentElection != null);
      expect(data.currentElection.failed).toEqual(true);
      expect(data.currentElection.finished).toEqual(false);
    }

    // Send missing stake
    blockchain.now = time(timings.electedFor - timings.electionsEndBefore + 2);
    const stakeMessage = validators[2].createStakeMessage(elector.address, {
      stake,
      stakeAt: firstElectionId,
      crypto: crypto,
    });
    await elector.receiveMessage(stakeMessage);

    // Shift time a bit further
    blockchain.now = time(timings.electedFor - timings.electionsEndBefore + 3);

    // Elections must be successful now.
    await finishElection({
      blockchain,
      elector,
      electionId: firstElectionId,
    });
  });

  it("retries a failed election on the next tick after governance lowers the validator minimum", async () => {
    const initialConfig = new ConfigParams(blockchain.config);
    initialConfig.setVsetSize({ maxValidators: 1000, maxMainValidators: 100,
      minValidators: 4 });
    blockchain.setConfig(initialConfig.toCell());
    const validators = [0, 1, 2].map((i) =>
      ValidatorAccount.makeStub(address(`-1:${`e${i}`.repeat(32)}`))
    );
    blockchain.now = time(timings.electedFor - timings.electionsBeginBefore + 1);
    const electionId = await startElection({ blockchain, elector });
    await sendStakes({ blockchain, elector, stake: toNano(10000),
      validators, electionId, count: 3, crypto });
    blockchain.now = time(timings.electedFor - timings.electionsEndBefore + 1);
    await elector.runTickTock("tick");
    expect((await getters(blockchain, elector).getData())?.currentElection?.failed).toBe(true);

    const config = new ConfigParams(blockchain.config);
    config.setVsetSize({ maxValidators: 1000, maxMainValidators: 100, minValidators: 3 });
    blockchain.setConfig(config.toCell());
    const tx = await elector.runTickTock("tick");
    const state = await getters(blockchain, elector).getData();
    expect(state?.currentElection?.finished).toBe(true);
    expect(state?.pastElections.has(electionId)).toBe(true);
    expect(tx.outMessages.size).toBe(1);
  });

  it("can be upgraded from old code", async () => {
    const [oldCode] = Cell.fromBoc(
      fs.readFileSync(path.join(__dirname, "../res/old_elector_code.boc"))
    );

    const possibleData: ElectorData[] = [
      // Empty data
      {
        currentElection: null,
        credits: Dictionary.empty(),
        pastElections: Dictionary.empty(),
        grams: 0n,
        activeId: 0,
        activeHash: 0n,
      },
      // Non-empty elector state
      {
        currentElection: {
          electAt: 123,
          electClose: 123123,
          minStake: 345345n,
          totalStake: 234234n,
          failed: true,
          finished: false,
          participants: Dictionary.empty(),
        },
        credits: Dictionary.empty(),
        pastElections: Dictionary.empty(),
        grams: 123123n,
        activeId: 234234,
        activeHash: 456456n,
      },
    ];

    for (const electorData of possibleData) {
      const electorDataCell = beginCell()
        .store(storeElectorData(electorData))
        .endCell();

      await blockchain.setShardAccount(
        ELECTOR_ADDR,
        createShardAccount({
          address: ELECTOR_ADDR,
          balance: toNano(500),
          code: oldCode,
          data: electorDataCell,
          workchain: -1,
        })
      );
      assert(elector.accountState?.type === "active");
      expect(elector.accountState.state.code).toEqualCell(oldCode);

      const queryId = Date.now();
      const tx = await elector.receiveMessage(
        simpleInternal({
          src: CONFIG_ADDR,
          dest: ELECTOR_ADDR,
          value: toNano(1),
          body: beginCell()
            .storeUint(ELECTOR_OP_UPGRADE_CODE, 32)
            .storeUint(queryId, 64)
            .storeUint(0, 32)
            .storeRef(code)
            .endCell(),
        })
      );
      expect(Array.isArray(tx.outActions)).toBe(true);

      let updatedCode = undefined;
      let callback = undefined;
      for (const outAction of tx.outActions || []) {
        switch (outAction.type) {
          case "setCode": {
            updatedCode = outAction.newCode;
            break;
          }
          case "sendMsg": {
            callback = outAction.outMsg;
            expect(outAction.mode).toEqual(
              SendMode.CARRY_ALL_REMAINING_INCOMING_VALUE
            );
          }
        }
      }

      expect(updatedCode).toEqualCell(code);
      expect(callback?.body).toEqualCell(
        beginCell()
          .storeUint(ANSWER_TAG_CODE_ACCEPTED, 32)
          .storeUint(queryId, 64)
          .storeUint(ELECTOR_OP_UPGRADE_CODE, 32)
          .endCell()
      );

      assert(elector.accountState?.type === "active");
      expect(elector.accountState.state.data).toEqualCell(electorDataCell);
    }
  });

  async function makeReleasedUnconfirmedElection(useRc2: boolean) {
    if (useRc2) {
      const [rc2Code] = Cell.fromBoc(fs.readFileSync(
        path.join(__dirname, "../res/rc2_elector_code.boc")
      ));
      const state = elector.accountState;
      assert(state?.type === "active");
      await blockchain.setShardAccount(ELECTOR_ADDR, createShardAccount({
        address: ELECTOR_ADDR, balance: toNano(500), code: rc2Code,
        data: state.state.data!, workchain: -1,
      }));
    }
    const validators = [0, 1, 2].map((i) =>
      ValidatorAccount.makeStub(address(`-1:${`e${i}`.repeat(32)}`))
    );
    const stake = toNano(10000);
    blockchain.now = time(timings.electedFor - timings.electionsBeginBefore + 1);
    const electionId = await startElection({ blockchain, elector });
    await sendStakes({ blockchain, elector, stake, validators,
      electionId, count: 3, crypto });
    blockchain.now = time(timings.electedFor - timings.electionsEndBefore + 1);
    await finishElection({ blockchain, elector, electionId });
    const finished = await getters(blockchain, elector).getData();
    assert(finished?.currentElection?.finished);
    const past = finished.pastElections.get(electionId);
    assert(past);

    // The elected set is never installed as current or next.
    blockchain.now = past.unfreezeAt + 1;
    for (let i = 0; i < 4; i++) {
      await elector.runTickTock("tick");
      if (!(await getters(blockchain, elector).getData())?.pastElections.has(electionId)) break;
    }
    const released = await getters(blockchain, elector).getData();
    assert(released?.currentElection?.finished);
    expect(released.pastElections.has(electionId)).toBe(false);
    for (const validator of validators) {
      expect(released.credits.get(bufferToBigInt(validator.address.hash))).toBe(stake);
    }
    return { electionId, validators, stake };
  }

  it("leaves a released election finished on the rc2 binary", async () => {
    const { electionId } = await makeReleasedUnconfirmedElection(true);
    for (let i = 0; i < 3; i++) await elector.runTickTock("tick");
    const state = await getters(blockchain, elector).getData();
    expect(state?.currentElection?.electAt).toBe(electionId);
    expect(state?.currentElection?.finished).toBe(true);
  });

  it("clears a released election, allows stake recovery and confirms a new set", async () => {
    const { electionId, validators, stake } = await makeReleasedUnconfirmedElection(false);
    await elector.runTickTock("tick");
    expect((await getters(blockchain, elector).getData())?.currentElection).toBeNull();

    for (const validator of validators) {
      const recovered = await elector.receiveMessage(simpleInternal({
        src: validator.address, dest: ELECTOR_ADDR, value: toNano(1),
        body: beginCell().storeUint(ELECTOR_OP_RECOVER_STAKE, 32)
          .storeUint(1, 64).endCell(),
      }));
      expect(recovered.outMessages.get(0)?.body.beginParse().loadUint(32))
        .toBe(ANSWER_TAG_STAKE_RECOVERED);
    }
    const afterRecovery = await getters(blockchain, elector).getData();
    expect(afterRecovery?.credits.size).toBe(0);

    const nextId = await startElection({ blockchain, elector });
    expect(nextId).toBeGreaterThan(electionId);
    await sendStakes({ blockchain, elector, stake, validators,
      electionId: nextId, count: 3, crypto });
    const open = await getters(blockchain, elector).getData();
    assert(open?.currentElection);
    blockchain.now = open.currentElection.electClose + 1;
    const nextVset = await finishElection({ blockchain, elector, electionId: nextId });
    await syncVset({ blockchain, elector, vset: nextVset, electionId: nextId });
  });

  it("resumes a stalled rc2 elector after an authorized code upgrade", async () => {
    await makeReleasedUnconfirmedElection(true);
    const tx = await elector.receiveMessage(simpleInternal({
      src: CONFIG_ADDR, dest: ELECTOR_ADDR, value: toNano(1),
      body: beginCell().storeUint(ELECTOR_OP_UPGRADE_CODE, 32)
        .storeUint(1, 64).storeUint(0, 32).storeRef(code).endCell(),
    }));
    expect(tx.outMessages.get(0)?.body.beginParse().loadUint(32))
      .toBe(ANSWER_TAG_CODE_ACCEPTED);
    assert(elector.accountState?.type === "active");
    expect(elector.accountState.state.code).toEqualCell(code);
    await elector.runTickTock("tick");
    expect((await getters(blockchain, elector).getData())?.currentElection).toBeNull();
    await startElection({ blockchain, elector });
  });

  it("clears active id when current vset hash is absent from past elections", async () => {
    const validators = Array(4)
      .fill(null)
      .map((_, i) =>
        ValidatorAccount.makeStub(address(`-1:${`e${i}`.repeat(32)}`))
      );

    const stake = toNano(10000);

    blockchain.now = time(
      timings.electedFor - timings.electionsBeginBefore + 1
    );
    const electionId = await startElection({ blockchain, elector });

    await sendStakes({
      blockchain,
      elector,
      stake,
      validators,
      electionId,
      count: 3,
      crypto,
    });

    blockchain.now = time(timings.electedFor - timings.electionsEndBefore + 1);
    const firstVset = await finishElection({
      blockchain,
      elector,
      electionId,
    });

    blockchain.now = time(timings.electedFor + 1);
    await syncVset({
      blockchain,
      elector,
      vset: firstVset,
      electionId,
    });

    const missingVset = await makeStubValidatorSet({
      utimeSince: time(timings.electedFor + 10),
      utimeUntil: time(3 * timings.electedFor),
      validatorCount: 3,
    }).then((vset) => beginCell().store(storeValidatorSet(vset)).endCell());
    let config = new ConfigParams(blockchain.config);
    config.setCurrentVset(missingVset);
    config.setNextVset(null);
    blockchain.setConfig(config.toCell());

    blockchain.now = time(timings.electedFor + 2);
    await elector.runTickTock("tick");

    let data = await getters(blockchain, elector).getData();
    assert(data != null);
    expect(data.activeId).toEqual(0);
    expect(data.activeHash).toEqual(bufferToBigInt(missingVset.hash()));

    const anotherMissingVset = await makeStubValidatorSet({
      utimeSince: time(timings.electedFor + 20),
      utimeUntil: time(4 * timings.electedFor),
      validatorCount: 3,
    }).then((vset) => beginCell().store(storeValidatorSet(vset)).endCell());
    config = new ConfigParams(blockchain.config);
    config.setCurrentVset(anotherMissingVset);
    config.setNextVset(null);
    blockchain.setConfig(config.toCell());

    blockchain.now = time(timings.electedFor + 3);
    await elector.runTickTock("tick");

    data = await getters(blockchain, elector).getData();
    assert(data != null);
    expect(data.activeId).toEqual(0);
    expect(data.activeHash).toEqual(bufferToBigInt(anotherMissingVset.hash()));
  });
});

async function startElection(args: {
  blockchain: Blockchain;
  elector: SmartContract;
}): Promise<number> {
  await args.elector.runTickTock("tick");

  const elector = getters(args.blockchain, args.elector);

  const activeElectionId = await checkElectionId(args.blockchain, elector);
  let data = await elector.getData();
  assert(data != null);
  assert(data.currentElection != null);

  const electAt = data.currentElection.electAt;
  expect(electAt).toEqual(activeElectionId);

  return activeElectionId;
}

async function sendStakes(args: {
  blockchain: Blockchain;
  elector: SmartContract;
  stake: bigint;
  validators: ValidatorAccount[];
  electionId: number;
  count: number;
  crypto: Crypto;
}) {
  // Send stakes from validators
  for (const validator of args.validators.slice(0, args.count)) {
    const stakeMessage = validator.createStakeMessage(args.elector.address, {
      stake: args.stake,
      stakeAt: args.electionId,
      crypto: args.crypto,
    });
    await args.elector.receiveMessage(stakeMessage);
  }

  const elector = getters(args.blockchain, args.elector);
  await checkStakeEquals(elector, args.stake * BigInt(args.count));

  let participants = await elector.getParticipantListExtended();
  for (const validator of args.validators.slice(0, args.count)) {
    expect(hasParticipant(participants, validator.address)).toBeTruthy();
  }
  for (const notValidator of args.validators.slice(args.count)) {
    expect(hasParticipant(participants, notValidator.address)).toBeFalsy();
  }
}

async function finishElection(args: {
  blockchain: Blockchain;
  elector: SmartContract;
  electionId: number;
}): Promise<Cell> {
  let tx = await args.elector.runTickTock("tick");

  const data = await getters(args.blockchain, args.elector).getData();
  assert(data != null);

  // Check whether elections have passed
  let pastElection = data.pastElections.get(args.electionId);
  assert(pastElection != null);

  // Elector must send message to config with updated vset
  expect(tx.outMessages.size).toEqual(1);

  const message = tx.outMessages.get(0)!;
  assert(message.info.type === "internal");
  expect(message.info.dest).toEqualAddress(CONFIG_ADDR);

  const vset = message.body.asSlice().loadRef();
  expect(bufferToBigInt(vset.hash())).toEqual(pastElection.vsetHash);

  return vset;
}

async function syncVset(args: {
  blockchain: Blockchain;
  elector: SmartContract;
  vset: Cell;
  electionId: number;
}) {
  let config = new ConfigParams(args.blockchain.config);
  config.setCurrentVset(args.vset);
  config.setNextVset(null);
  args.blockchain.setConfig(config.toCell());

  await args.elector.runTickTock("tick");
  const data = await getters(args.blockchain, args.elector).getData();
  assert(data != null);
  expect(data.currentElection).toBeNull();
  expect(data.activeId).toEqual(args.electionId);
  expect(data.activeHash).toEqual(bufferToBigInt(args.vset.hash()));
}

async function checkElectionId(
  blockchain: Blockchain,
  elector: SandboxContract<Elector>
): Promise<number> {
  let { electionId } = await elector.getActiveElectionId();
  let timings = new ConfigParams(blockchain.config).getVsetTimings();
  expect(electionId).toEqual(blockchain.now! + timings.electionsBeginBefore);
  return electionId;
}

async function checkStakeEquals(
  elector: SandboxContract<Elector>,
  stake: bigint
) {
  let data = await elector.getData();
  assert(data != null);
  assert(data.currentElection != null);
  expect(data.currentElection.totalStake).toEqual(stake);
}

function hasParticipant(
  participants: ParticipantListExtended,
  address: Address
) {
  const x = bufferToBigInt(address.hash);
  return (
    address.workChain == -1 &&
    participants.participants.find((participant) => participant.address == x)
  );
}

function getters(blockchain: Blockchain, elector: SmartContract) {
  return blockchain.openContract(Elector.createFromAddress(elector.address));
}

function time(offset: number): number {
  return START + offset;
}

const START = 2000000000;
