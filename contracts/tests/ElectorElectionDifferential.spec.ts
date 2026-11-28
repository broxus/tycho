import assert from "assert";
import { address, beginCell, Dictionary, toNano } from "@ton/core";
import { compile } from "@ton/blueprint";
import { Blockchain, createShardAccount } from "@ton/sandbox";
import { TychoExecutor } from "@tychosdk/emulator";
import { Elector, ElectionParticipant, storeElectorData, storeElectionParticipant } from "../wrappers/Elector";
import { ConfigParams, loadValidatorSet } from "../wrappers/util";

const ELECTOR_ADDR = address(`-1:${"33".repeat(32)}`);
const MIN_STAKE = toNano(10000);
const MAX_STAKE = toNano(100000);
const MIN_TOTAL = toNano(20000);
const FACTOR_LIMIT = 3 << 16;

type Member = { pubkey: bigint; value: ElectionParticipant };

// The reference is a direct translation of the original quadratic scoring loop.
// Keep it in the test: its exact tie and integer-rounding rules are the oracle.
function oldElection(members: Member[], minValidators: number, maxValidators: number) {
  const sorted = [...members].sort((a, b) => {
    if (a.value.stake !== b.value.stake) return a.value.stake > b.value.stake ? -1 : 1;
    if (a.value.time !== b.value.time) return a.value.time < b.value.time ? -1 : 1;
    return a.pubkey > b.pubkey ? -1 : a.pubkey < b.pubkey ? 1 : 0;
  });
  const count = Math.min(sorted.length, maxValidators);
  let bestStake = 0n;
  let selectedCount = 0;
  if (count >= minValidators) {
    for (let n = minValidators; n <= count; n++) {
      const lowest = sorted[n - 1].value.stake < MAX_STAKE
        ? sorted[n - 1].value.stake : MAX_STAKE;
      if (lowest < MIN_STAKE) continue;
      let total = 0n;
      for (let i = 0; i < n; i++) {
        const member = sorted[i].value;
        const stake = member.stake < MAX_STAKE ? member.stake : MAX_STAKE;
        const factor = BigInt(Math.min(member.maxFactor, FACTOR_LIMIT));
        const limited = (factor * lowest) >> 16n;
        total += stake < limited ? stake : limited;
      }
      if (total > bestStake) {
        bestStake = total;
        selectedCount = n;
      }
    }
  }
  if (selectedCount === 0 || bestStake < MIN_TOTAL) {
    return { selectedCount: 0, frozen: new Map<bigint, bigint>(), credits: new Map<bigint, bigint>(), ordered: [] as bigint[], bestStake };
  }
  const lowest = sorted[selectedCount - 1].value.stake < MAX_STAKE
    ? sorted[selectedCount - 1].value.stake : MAX_STAKE;
  const frozen = new Map<bigint, bigint>();
  const credits = new Map<bigint, bigint>();
  sorted.forEach(({ pubkey, value }, i) => {
    const capped = value.stake < MAX_STAKE ? value.stake : MAX_STAKE;
    const actual = i < selectedCount
      ? (capped < (BigInt(Math.min(value.maxFactor, FACTOR_LIMIT)) * lowest) >> 16n
          ? capped : (BigInt(Math.min(value.maxFactor, FACTOR_LIMIT)) * lowest) >> 16n)
      : 0n;
    if (i < selectedCount) frozen.set(pubkey, actual);
    if (value.stake > actual) credits.set(value.addr, (credits.get(value.addr) ?? 0n) + value.stake - actual);
  });
  return { selectedCount, frozen, credits, ordered: sorted.slice(0, selectedCount).map((m) => m.pubkey), bestStake };
}

function cases() {
  let seed = 0x423acfe1;
  const rand = () => {
    seed ^= seed << 13; seed ^= seed >>> 17; seed ^= seed << 5;
    return seed >>> 0;
  };
  const result: { members: Member[]; min: number; max: number; electAt: number }[] = [];
  const sizes = [0, 1, 2, 3, 4, 5, 8, 13, 21, 34, 50];
  for (let c = 0; c < 88; c++) {
    const size = sizes[c % sizes.length];
    const max = 2 + (rand() % 19);
    const min = 1 + (rand() % 6);
    const members: Member[] = [];
    for (let i = 0; i < size; i++) {
      const stake = toNano(5000 + (rand() % 25) * 5000);
      const pubkey = BigInt((c + 1) * 1000 + i + 1);
      members.push({ pubkey, value: {
        stake, time: (c % 2 ? 0x80000000 : 100) + (rand() % 4),
        maxFactor: 65536 + (rand() % 196609),
        addr: BigInt(i % 7 + 1), adnlAddr: pubkey + 900000n,
      } });
    }
    result.push({ members, min, max, electAt: (c % 2 ? 0x80010000 : 100000) + c });
  }
  return result;
}

describe("Elector election differential", () => {
  it("matches the old selection, ordering, frozen stakes, and every refund in 88 cases", async () => {
    const code = await compile("Elector");
    const executor = await TychoExecutor.create();
    const generated = cases();
    expect(generated.some(({ members }) => members.some(({ value }) => value.stake > MAX_STAKE))).toBe(true);
    expect(generated.some(({ members }) => members.some(({ value }) => value.time >= 0x80000000))).toBe(true);
    expect(generated.some(({ members }) => members.some(({ value }) => value.maxFactor > FACTOR_LIMIT))).toBe(true);
    for (const { members, min, max, electAt } of generated) {
      const config = new ConfigParams(TychoExecutor.defaultConfig);
      config.setVsetSize({ maxValidators: max, maxMainValidators: max, minValidators: min });
      config.setVsetStakeConfig({ minStake: MIN_STAKE, maxStake: MAX_STAKE,
        minTotalStake: MIN_TOTAL, maxStakeFactor: FACTOR_LIMIT });
      const blockchain = await Blockchain.create({ config: config.toCell(), executor });
      const participants = Dictionary.empty(Dictionary.Keys.BigUint(256), {
        serialize: (src: ElectionParticipant, builder: any) => builder.store(storeElectionParticipant(src)),
        parse: () => { throw new Error("not used by this test"); },
      });
      for (const member of members) participants.set(member.pubkey, member.value);
      await blockchain.setShardAccount(ELECTOR_ADDR, createShardAccount({
        address: ELECTOR_ADDR, balance: toNano(500), code, workchain: -1,
        data: beginCell().store(storeElectorData({
          currentElection: { electAt, electClose: electAt - 1, minStake: MIN_STAKE,
            totalStake: members.reduce((sum, m) => sum + m.value.stake, 0n),
            participants, failed: false, finished: false },
          credits: Dictionary.empty(), pastElections: Dictionary.empty(), grams: 0n,
          activeId: 0, activeHash: 0n,
        })).endCell(),
      }));
      blockchain.now = electAt;
      const contract = await blockchain.getContract(ELECTOR_ADDR);
      const tx = await contract.runTickTock("tick");
      expect(tx.description.type).toBe("tick-tock");
      if (tx.description.type === "tick-tock" && tx.description.computePhase.type === "vm")
        expect(tx.description.computePhase.exitCode).toBe(0);
      const actual = await blockchain.openContract(Elector.createFromAddress(ELECTOR_ADDR)).getData();
      assert(actual);
      const expected = oldElection(members, Math.max(min, 1), max);
      const past = actual.pastElections.get(electAt);
      expect(past != null).toBe(expected.selectedCount > 0);
      if (past) {
        expect(past.frozenDict.size).toBe(expected.selectedCount);
        for (const [pubkey, stake] of expected.frozen) expect(past.frozenDict.get(pubkey)?.stake).toBe(stake);
        const msg = tx.outMessages.get(0);
        assert(msg);
        const vset = loadValidatorSet(msg.body.asSlice().loadRef().beginParse());
        expect(vset.validators.size).toBe(expected.selectedCount);
        expect([...vset.validators.values()].map((v) => v.pubkey)).toEqual(expected.ordered);
        for (const validator of vset.validators.values()) {
          expect(validator.weight).toBe((expected.frozen.get(validator.pubkey)! << 60n) / expected.bestStake);
          expect(validator.adnlAddr).toBe(validator.pubkey + 900000n);
        }
      }
      expect(actual.credits.size).toBe(expected.credits.size);
      for (const [addr, amount] of expected.credits) expect(actual.credits.get(addr)).toBe(amount);
    }
  });
});
