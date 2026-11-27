import { createHash } from "crypto";
import { address, beginCell, Cell, Dictionary, toNano, Transaction } from "@ton/core";
import { compile } from "@ton/blueprint";
import { Blockchain, createShardAccount } from "@ton/sandbox";
import { TychoExecutor, cryptoWithSignatureId } from "@tychosdk/emulator";
import { CONFIG_OP_SET_NEXT_VALIDATOR_SET, storeConfigData } from "../wrappers/Config";
import { Elector, ElectionParticipant, FrozenStake, PastElection, storeElectionParticipant, storeElectorData, storeFrozenStake, storePastElection } from "../wrappers/Elector";
import { ConfigParams, makeStubValidatorSet, simpleInternal, storeValidatorSet, ValidatorAccount } from "../wrappers/util";

const ELECTOR_ADDR = address(`-1:${"33".repeat(32)}`);
const MIN_STAKE = toNano(10000);
const MAX_STAKE = toNano(100000);
const MIN_TOTAL = toNano(20000);
const GAS_LIMIT = 100_000_000n;
const CONFIG_ADDR = address(`-1:${"55".repeat(32)}`);

function participants(count: number) {
  const result = Dictionary.empty(Dictionary.Keys.BigUint(256), {
    serialize: (src: ElectionParticipant, builder: any) => builder.store(storeElectionParticipant(src)),
    parse: () => { throw new Error("not used by this test"); },
  });
  let total = 0n;
  for (let i = 0; i < count; i++) {
    const stake = MIN_STAKE + BigInt(i + 1) * 1_000_000_000n;
    const pubkey = BigInt(`0x${createHash("sha256").update(`elector-gas-${i}`).digest("hex")}`);
    result.set(pubkey, {
      stake, time: 100, maxFactor: 65536 + i * 17,
      addr: pubkey, adnlAddr: pubkey,
    });
    total += stake;
  }
  return { result, total };
}

async function electionGas(executor: TychoExecutor, code: Cell,
  maxValidators: number, count: number, probeRecovery = false) {
  const config = new ConfigParams(TychoExecutor.defaultConfig);
  config.setVsetSize({ maxValidators, maxMainValidators: 100, minValidators: 13 });
  config.setVsetStakeConfig({ minStake: MIN_STAKE, maxStake: MAX_STAKE,
    minTotalStake: MIN_TOTAL, maxStakeFactor: 3 << 16 });
  const blockchain = await Blockchain.create({ config: config.toCell(), executor });
  const { result, total } = participants(count);
  const recoveryWallet = address(`-1:${"ab".repeat(32)}`);
  const creditKey = BigInt(`0x${recoveryWallet.hash.toString("hex")}`);
  const credits = Dictionary.empty(Dictionary.Keys.BigUint(256), Dictionary.Values.BigVarUint(4));
  if (probeRecovery) credits.set(creditKey, MIN_STAKE);
  const electAt = 100000;
  await blockchain.setShardAccount(ELECTOR_ADDR, createShardAccount({
    address: ELECTOR_ADDR, balance: toNano(100000000), code, workchain: -1,
    data: beginCell().store(storeElectorData({
      currentElection: { electAt, electClose: electAt - 1, minStake: MIN_STAKE,
        totalStake: total, participants: result, failed: false, finished: false },
      credits, pastElections: Dictionary.empty(), grams: 0n,
      activeId: 0, activeHash: 0n,
    })).endCell(),
  }));
  blockchain.now = electAt;
  const tx = await (await blockchain.getContract(ELECTOR_ADDR)).runTickTock("tick");
  if (tx.description.type !== "tick-tock" || tx.description.computePhase.type !== "vm")
    throw new Error("unexpected compute phase");
  let recovery: { gas: bigint; exit: number } | undefined;
  let stillParticipating: boolean | undefined;
  if (probeRecovery) {
    const state = await blockchain.openContract(Elector.createFromAddress(ELECTOR_ADDR)).getData();
    stillParticipating = state?.currentElection?.participants.size === count && !state.currentElection.finished;
    recovery = computeGas(await (await blockchain.getContract(ELECTOR_ADDR)).receiveMessage(simpleInternal({
      src: recoveryWallet, dest: ELECTOR_ADDR, bounce: true, value: toNano(1),
      body: beginCell().storeUint(0x47657424, 32).storeUint(1, 64).endCell(),
    })));
    const after = await blockchain.openContract(Elector.createFromAddress(ELECTOR_ADDR)).getData();
    if (after?.credits.get(creditKey) != null) throw new Error("existing credit was not recovered");
  }
  return { gas: BigInt(tx.description.computePhase.gasUsed),
    exit: tx.description.computePhase.exitCode, messages: tx.outMessages.size,
    recovery, stillParticipating };
}

function computeGas(tx: Transaction) {
  if (tx.description.type !== "generic" && tx.description.type !== "tick-tock")
    throw new Error("unexpected transaction type");
  if (tx.description.computePhase.type !== "vm") throw new Error("unexpected compute phase");
  return { gas: BigInt(tx.description.computePhase.gasUsed), exit: tx.description.computePhase.exitCode };
}

async function participantPathGas(executor: TychoExecutor, code: Cell, count: number) {
  const config = new ConfigParams(TychoExecutor.defaultConfig);
  const blockchain = await Blockchain.create({ config: config.toCell(), executor });
  const { result, total } = participants(count);
  const wallet = ValidatorAccount.makeStub(address(`-1:${"ab".repeat(32)}`));
  const credits = Dictionary.empty(Dictionary.Keys.BigUint(256), Dictionary.Values.BigVarUint(4));
  for (let i = 0; i < count; i++) credits.set(BigInt(i + 1), MIN_STAKE);
  credits.set(BigInt(`0x${wallet.address.hash.toString("hex")}`), MIN_STAKE);
  const electAt = 100000;
  await blockchain.setShardAccount(ELECTOR_ADDR, createShardAccount({
    address: ELECTOR_ADDR, balance: toNano(100000000), code, workchain: -1,
    data: beginCell().store(storeElectorData({
      currentElection: { electAt, electClose: electAt + 1000, minStake: MIN_STAKE,
        totalStake: total, participants: result, failed: false, finished: false },
      credits, pastElections: Dictionary.empty(), grams: 0n,
      activeId: 0, activeHash: 0n,
    })).endCell(),
  }));
  blockchain.now = electAt;
  const elector = await blockchain.getContract(ELECTOR_ADDR);
  const stake = computeGas(await elector.receiveMessage(wallet.createStakeMessage(ELECTOR_ADDR, {
    stake: toNano(30000), stakeAt: electAt, crypto: cryptoWithSignatureId(config.getGlobalId()),
  })));
  const afterStake = await blockchain.openContract(Elector.createFromAddress(ELECTOR_ADDR)).getData();
  if (afterStake?.currentElection?.participants.size !== count + 1)
    throw new Error(`stake was not admitted with ${count} existing participants`);
  const recover = computeGas(await elector.receiveMessage(simpleInternal({
    src: wallet.address, dest: ELECTOR_ADDR, bounce: true, value: toNano(1),
    body: beginCell().storeUint(0x47657424, 32).storeUint(1, 64).endCell(),
  })));
  const afterRecover = await blockchain.openContract(Elector.createFromAddress(ELECTOR_ADDR)).getData();
  if (afterRecover?.credits.get(BigInt(`0x${wallet.address.hash.toString("hex")}`)) != null)
    throw new Error("recover did not clear the credit");
  return { stake, recover };
}

async function unfreezeGas(executor: TychoExecutor, code: Cell, count: number) {
  const config = new ConfigParams(TychoExecutor.defaultConfig);
  const blockchain = await Blockchain.create({ config: config.toCell(), executor });
  const frozen = Dictionary.empty(Dictionary.Keys.BigUint(256), {
    serialize: (src: FrozenStake, builder: any) => builder.store(storeFrozenStake(src)),
    parse: () => { throw new Error("not used by this test"); },
  });
  const { result } = participants(count);
  for (const pubkey of result.keys()) frozen.set(pubkey, {
    addr: pubkey, weight: 1n, stake: MIN_STAKE, banned: false,
  });
  const past = Dictionary.empty(Dictionary.Keys.Uint(32), {
    serialize: (src: PastElection, builder: any) => builder.store(storePastElection(src)),
    parse: () => { throw new Error("not used by this test"); },
  });
  past.set(1, { unfreezeAt: 99999, stakeHeld: 1, vsetHash: 1n,
    frozenDict: frozen, totalStake: MIN_STAKE * BigInt(count),
    bonuses: toNano(100), complaints: null });
  await blockchain.setShardAccount(ELECTOR_ADDR, createShardAccount({
    address: ELECTOR_ADDR, balance: toNano(100000000), code, workchain: -1,
    data: beginCell().store(storeElectorData({
      currentElection: { electAt: 100000, electClose: 101000, minStake: MIN_STAKE,
        totalStake: 0n, participants: Dictionary.empty(), failed: false, finished: false },
      credits: Dictionary.empty(), pastElections: past, grams: 0n,
      activeId: 0, activeHash: BigInt(`0x${config.getCurrentVsetHash()!.toString("hex")}`),
    })).endCell(),
  }));
  blockchain.now = 100000;
  const measured = computeGas(await (await blockchain.getContract(ELECTOR_ADDR)).runTickTock("tick"));
  const after = await blockchain.openContract(Elector.createFromAddress(ELECTOR_ADDR)).getData();
  if (after?.pastElections.has(1) || after?.credits.size !== count)
    throw new Error("previous round was not fully unfrozen");
  return measured;
}

async function configVsetGas(executor: TychoExecutor, code: Cell, count: number) {
  const params = new ConfigParams(TychoExecutor.defaultConfig);
  const blockchain = await Blockchain.create({ config: params.toCell(), executor });
  await blockchain.setShardAccount(CONFIG_ADDR, createShardAccount({
    address: CONFIG_ADDR, balance: toNano(500), code, workchain: -1,
    data: beginCell().store(storeConfigData({
      configRoot: Dictionary.loadDirect(Dictionary.Keys.Int(32), Dictionary.Values.Cell(), params.toCell()),
      seqno: 0, publicKey: 1n, proposals: Dictionary.empty(),
    })).endCell(),
  }));
  const vset = beginCell().store(storeValidatorSet(await makeStubValidatorSet({
    utimeSince: 101000, utimeUntil: 120000, validatorCount: count,
  }))).endCell();
  blockchain.now = 100000;
  const tx = await (await blockchain.getContract(CONFIG_ADDR)).receiveMessage(simpleInternal({
    src: ELECTOR_ADDR, dest: CONFIG_ADDR, bounce: true, value: toNano(1),
    body: beginCell().storeUint(CONFIG_OP_SET_NEXT_VALIDATOR_SET, 32)
      .storeUint(1, 64).storeRef(vset).endCell(),
  }));
  if (tx.outMessages.get(0)?.body.beginParse().loadUint(32) !== 0xee764f4b)
    throw new Error("config contract did not accept the validator set");
  return computeGas(tx);
}

describe("Elector measured gas envelope", () => {
  jest.setTimeout(1_200_000);
  let code: Awaited<ReturnType<typeof compile>>;
  let executor: TychoExecutor;
  beforeAll(async () => { code = await compile("Elector"); executor = await TychoExecutor.create(); });

  if (process.env.K2_GAS_PROBE === "1") {
    it("measures the full election matrix", async () => {
      for (const max of [100, 200, 300, 400, 500]) {
        for (const count of [...new Set([max, 2 * max, 2000, 4000])]) {
          const result = await electionGas(executor, code, max, count);
          console.log(`K2_ELECTION_GAS ${max} ${count} ${result.gas} ${result.exit} ${result.messages}`);
        }
      }
    });
  }

  if (process.env.K2_PATH_PROBE === "1") {
    it("measures other participant-dependent election paths", async () => {
      const configCode = await compile("Config");
      for (const count of [100, 400, 800, 1500, 2000, 4000]) {
        const result = await participantPathGas(executor, code, count);
        console.log(`K2_PATH_GAS stake ${count} ${result.stake.gas} ${result.stake.exit}`);
        console.log(`K2_PATH_GAS recover ${count} ${result.recover.gas} ${result.recover.exit}`);
      }
      for (const count of [100, 200, 300, 400, 500]) {
        const unfreeze = await unfreezeGas(executor, code, count);
        const config = await configVsetGas(executor, configCode, count);
        console.log(`K2_PATH_GAS unfreeze ${count} ${unfreeze.gas} ${unfreeze.exit}`);
        console.log(`K2_PATH_GAS config ${count} ${config.gas} ${config.exit}`);
      }
    });
  }

  it("pins the recommended maximum at twice as many participants", async () => {
    const result = await electionGas(executor, code, 400, 800);
    expect(result.exit).toBe(0);
    expect(result.messages).toBe(1);
    expect(result.gas).toBeLessThanOrEqual(GAS_LIMIT / 2n);
    const next = await electionGas(executor, code, 500, 1000);
    expect(next.exit).toBe(0);
    expect(next.gas).toBeGreaterThan(GAS_LIMIT / 2n);
  });

  it("keeps 1095 participants within half the tick budget at 400 validators", async () => {
    const result = await electionGas(executor, code, 400, 1095);
    expect(result.exit).toBe(0);
    expect(result.messages).toBe(1);
    expect(result.gas).toBeLessThanOrEqual(GAS_LIMIT / 2n);
  });

  it("documents that the default 1000-validator election exceeds the tick budget", async () => {
    const result = await electionGas(executor, code, 1000, 1000, true);
    expect(result.exit).toBe(-14);
    expect(result.gas).toBe(GAS_LIMIT);
    expect(result.messages).toBe(0);
    expect(result.stillParticipating).toBe(true);
    expect(result.recovery?.exit).toBe(0);
  });
});
