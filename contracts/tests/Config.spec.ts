import { address, beginCell, Cell, Dictionary, toNano } from "@ton/core";
import assert from "assert";
import {
  Blockchain,
  createShardAccount,
  EmulationError,
  SandboxContract,
  SmartContract,
} from "@ton/sandbox";
import "@ton/test-utils";
import { compile } from "@ton/blueprint";
import { getSecureRandomBytes, KeyPair, keyPairFromSeed, sign } from "@ton/crypto";
import { TychoExecutor, cryptoWithSignatureId } from "@tychosdk/emulator";
import { createHash } from "crypto";

import { ELECTOR_OP_CONFIRM_VSET, ELECTOR_OP_REJECT_VSET } from "../wrappers/Elector";
import {
  CONFIG_OP_SET_NEXT_VALIDATOR_SET,
  Config,
  storeConfigData,
} from "../wrappers/Config";
import {
  bufferToBigInt,
  ConfigParams,
  simpleInternal,
  makeStubValidatorSet,
  storeValidatorSet,
} from "../wrappers/util";

const ELECTOR_ADDR = address(
  "-1:3333333333333333333333333333333333333333333333333333333333333333"
);
const CONFIG_ADDR = address(
  "-1:5555555555555555555555555555555555555555555555555555555555555555"
);

describe("Config", () => {
  let code: Cell;
  let executor: TychoExecutor;
  let masterKey: KeyPair;

  const params = new ConfigParams(TychoExecutor.defaultConfig);

  beforeAll(async () => {
    code = await compile("Config");
    executor = await TychoExecutor.create();
    masterKey = await getSecureRandomBytes(32).then(keyPairFromSeed);
  });

  let blockchain: Blockchain;
  let config: SmartContract;

  beforeEach(async () => {
    params.setSignatureModifiers({
      signatureWithId: false,
      signatureDomain: false,
    });
    let currentVset = await makeStubValidatorSet({
      utimeSince: 1,
      utimeUntil: 10,
      validatorCount: 10,
    });
    let nextVset = await makeStubValidatorSet({
      utimeSince: 11,
      utimeUntil: 20,
      validatorCount: 10,
    });
    params.setCurrentVset(currentVset);
    params.setNextVset(nextVset);

    blockchain = await Blockchain.create({
      config: params.toCell(),
      executor,
    });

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
                params.toCell()
              ),
              seqno: 0,
              publicKey: bufferToBigInt(masterKey.publicKey),
              proposals: Dictionary.empty(),
            })
          )
          .endCell(),
      })
    );
    config = await blockchain.getContract(CONFIG_ADDR);
  });

  it("should parse data", async () => {
    const data = await getters(blockchain, config).getData();

    const configRoot = beginCell().storeDictDirect(data.configRoot).endCell();
    expect(configRoot).toEqualCell(params.toCell());
    expect(data.seqno).toEqual(0);
    expect(data.publicKey).toEqual(bufferToBigInt(masterKey.publicKey));
    expect(data.proposals.size).toEqual(0);
  });

  it("should update vset", async () => {
    let customConfig = await getters(blockchain, config).getParams();
    const oldVsetInfo = customConfig.getVsetInfo();
    blockchain.now = 11;
    await config.runTickTock("tick");
    customConfig = await getters(blockchain, config).getParams();
    const newVsetInfo = customConfig.getVsetInfo();

    expect(newVsetInfo.currentHash).toEqual(oldVsetInfo.nextHash);
    expect(newVsetInfo.prevHash).toEqual(oldVsetInfo.currentHash);
    expect(newVsetInfo.nextHash).toBeUndefined();
  });

  it("rotates a 1000-validator set within special gas limits", async () => {
    const nextVset = await makeStubValidatorSet({
      utimeSince: 11,
      utimeUntil: 20,
      validatorCount: 1000,
    });
    const nextCell = beginCell().store(storeValidatorSet(nextVset)).endCell();
    params.setNextVset(nextCell);
    blockchain.setConfig(params.toCell());
    const data = await getters(blockchain, config).getData();
    data.configRoot.set(36, nextCell);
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

    blockchain.now = 11;
    const tick = await config.runTickTock("tick");
    assert(tick.description.type === "tick-tock");
    assert(tick.description.computePhase.type === "vm");
    console.log(`K1 gas config rotation 1000 validators: ${tick.description.computePhase.gasUsed}`);
    expect(tick.description.aborted).toBe(false);
    expect((await getters(blockchain, config).getParams()).getCurrentVsetHash())
      .toEqual(nextCell.hash());
  });

  it("syncs one proposal in a 1000-proposal dictionary", async () => {
    const data = await getters(blockchain, config).getData();
    const currentHash = bufferToBigInt(params.getCurrentVsetHash()!);
    for (let i = 0; i < 1000; i++) {
      data.proposals.set(((1n << 256n) * BigInt(i)) / 1000n, {
        expireAt: 1000,
        instanceId: BigInt(i + 1),
        content: {
          paramIdx: 101,
          paramValue: beginCell().storeUint(i, 16).endCell(),
          prevParamValueHash: null,
        },
        isCritical: false,
        voters: Dictionary.empty(),
        weightRemaining: 8n,
        vsetId: currentHash,
        roundsRemaining: 2,
        wins: 0,
        losses: 0,
      });
    }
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

    blockchain.now = 1;
    const tick = await config.runTickTock("tick");
    assert(tick.description.type === "tick-tock");
    assert(tick.description.computePhase.type === "vm");
    console.log(`K1 gas config tick 1000 proposals: ${tick.description.computePhase.gasUsed}`);
    expect(tick.description.aborted).toBe(false);
    expect((await getters(blockchain, config).getData()).proposals.size).toBe(1000);
  });

  it("should set next vset", async () => {
    blockchain.now = 20;

    const newVset = await makeStubValidatorSet({
      utimeSince: 21,
      utimeUntil: 30,
      validatorCount: 10,
    }).then((vset) => beginCell().store(storeValidatorSet(vset)).endCell());

    let transaction = await config.receiveMessage(
      simpleInternal({
        src: ELECTOR_ADDR,
        dest: CONFIG_ADDR,
        bounce: false,
        bounced: false,
        value: toNano(1),
        body: beginCell()
          .storeUint(CONFIG_OP_SET_NEXT_VALIDATOR_SET, 32)
          .storeUint(0, 64)
          .storeRef(newVset)
          .endCell(),
      })
    );
    expect(transaction.outMessages.size).toEqual(1);
    let resultTag = transaction.outMessages
      .get(0)!!
      .body.beginParse()
      .loadUint(32);

    expect(resultTag).toEqual(ELECTOR_OP_CONFIRM_VSET);

    const customConfig = await getters(blockchain, config).getParams();
    let newData = customConfig.getVsetInfo();
    expect(newData.nextHash).toEqual(bufferToBigInt(newVset.hash()));
  });

  it.each([2, 254])("rejects a %i-member masterchain subset", async (count) => {
    blockchain.now = 20;
    const vset = await makeStubValidatorSet({
      utimeSince: 21,
      utimeUntil: 30,
      validatorCount: count,
    }).then((value) => beginCell().store(storeValidatorSet(value)).endCell());

    const tx = await config.receiveMessage(simpleInternal({
      src: ELECTOR_ADDR,
      dest: CONFIG_ADDR,
      value: toNano(1),
      body: beginCell()
        .storeUint(CONFIG_OP_SET_NEXT_VALIDATOR_SET, 32)
        .storeUint(0, 64)
        .storeRef(vset)
        .endCell(),
    }));
    assert(tx.description.type === "generic");
    expect(tx.description.aborted).toBe(false);
    expect(tx.outMessages.get(0)!.body.beginParse().loadUint(32))
      .toBe(ELECTOR_OP_REJECT_VSET);
    expect((await getters(blockchain, config).getParams()).getVsetInfo().nextHash)
      .not.toEqual(bufferToBigInt(vset.hash()));
  });

  it("accepts 254 validators with a 253-member masterchain subset", async () => {
    blockchain.now = 20;
    const vset = await makeStubValidatorSet({
      utimeSince: 21,
      utimeUntil: 30,
      validatorCount: 254,
    });
    vset.main = 253;
    const vsetCell = beginCell().store(storeValidatorSet(vset)).endCell();
    const tx = await config.receiveMessage(simpleInternal({
      src: ELECTOR_ADDR,
      dest: CONFIG_ADDR,
      value: toNano(1),
      body: beginCell()
        .storeUint(CONFIG_OP_SET_NEXT_VALIDATOR_SET, 32)
        .storeUint(0, 64)
        .storeRef(vsetCell)
        .endCell(),
    }));
    assert(tx.description.type === "generic");
    expect(tx.description.aborted).toBe(false);
    expect(tx.outMessages.get(0)!.body.beginParse().loadUint(32))
      .toBe(ELECTOR_OP_CONFIRM_VSET);
  });

  it("rejects forged master actions when the stored public key is zero", async () => {
    const data = await getters(blockchain, config).getData();
    data.publicKey = 0n;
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

    // For an order-four zero public key, R = identity and S = 0 verify
    // whenever the Ed25519 challenge is divisible by four.
    const r = Buffer.concat([Buffer.from([1]), Buffer.alloc(31)]);
    const forgedSignature = Buffer.concat([r, Buffer.alloc(32)]);
    const groupOrder = (1n << 252n) + 27742317777372353535851937790883648493n;
    let signedBody: Cell | undefined;
    for (let nonce = 0; nonce < 100; nonce++) {
      const candidate = beginCell()
        .storeUint(0x43665021, 32)
        .storeUint(0, 32)
        .storeUint(0xffffffff, 32)
        .storeInt(101, 32)
        .storeRef(beginCell().storeUint(nonce, 32).endCell())
        .endCell();
      const challenge = createHash("sha512")
        .update(r)
        .update(Buffer.alloc(32))
        .update(candidate.hash())
        .digest();
      const challengeInt = BigInt(
        "0x" + Buffer.from(challenge).reverse().toString("hex"),
      ) % groupOrder;
      if (challengeInt % 4n === 0n) {
        signedBody = candidate;
        break;
      }
    }
    expect(signedBody).toBeDefined();
    const body = beginCell()
      .storeBuffer(forgedSignature)
      .storeSlice(signedBody!.asSlice())
      .endCell();

    await expect(
      config.receiveMessage({
        info: { type: "external-in", dest: CONFIG_ADDR, importFee: 0n },
        body,
      }),
    ).rejects.toMatchObject({ exitCode: 34 } satisfies Partial<EmulationError>);
    expect((await getters(blockchain, config).getData()).seqno).toBe(0);
  });

  it("rejects a master action that points config parameter zero elsewhere", async () => {
    const invalidAddress = beginCell().storeUint(0, 256).endCell();
    const signedBody = beginCell()
      .storeUint(0x43665021, 32)
      .storeUint(0, 32)
      .storeUint(0xffffffff, 32)
      .storeInt(0, 32)
      .storeRef(invalidAddress)
      .endCell();
    const body = beginCell()
      .storeBuffer(sign(signedBody.hash(), masterKey.secretKey))
      .storeSlice(signedBody.asSlice())
      .endCell();
    const original = (await getters(blockchain, config).getParams()).getRaw(0);

    const tx = await config.receiveMessage({
      info: { type: "external-in", dest: CONFIG_ADDR, importFee: 0n },
      body,
    });
    assert(tx.description.type === "generic");
    assert(tx.description.computePhase.type === "vm");
    expect(tx.description.computePhase.exitCode).toBe(42);
    expect((await getters(blockchain, config).getParams()).getRaw(0))
      .toEqualCell(original!);
  });

  it("accepts a master action that preserves config parameter zero", async () => {
    const original = (await getters(blockchain, config).getParams()).getRaw(0)!;
    const signedBody = beginCell()
      .storeUint(0x43665021, 32)
      .storeUint(0, 32)
      .storeUint(0xffffffff, 32)
      .storeInt(0, 32)
      .storeRef(original)
      .endCell();
    const body = beginCell()
      .storeBuffer(sign(signedBody.hash(), masterKey.secretKey))
      .storeSlice(signedBody.asSlice())
      .endCell();
    const tx = await config.receiveMessage({
      info: { type: "external-in", dest: CONFIG_ADDR, importFee: 0n },
      body,
    });
    assert(tx.description.type === "generic");
    expect(tx.description.aborted).toBe(false);
    expect((await getters(blockchain, config).getParams()).getRaw(0)).toEqualCell(original);
  });

  it("rejects malformed or unwinnable parameter 11 master updates", async () => {
    const original = (await getters(blockchain, config).getParams()).getRaw(11)!;
    const malformed = beginCell().storeUint(0x91, 8)
      .storeRef(beginCell().storeUint(0x36, 8).endCell())
      .storeRef(beginCell().storeUint(0x36, 8).endCell()).endCell();
    const impossible = beginCell().storeUint(0x91, 8)
      .storeRef(beginCell().storeUint(0x36, 8).storeUint(1, 8)
        .storeUint(1, 8).storeUint(2, 8).storeUint(0, 8)
        .storeUint(1, 32).storeUint(2, 32).storeUint(0, 32)
        .storeUint(0, 32).endCell())
      .storeRef(original.refs[1]).endCell();
    const shortStorage = beginCell().storeUint(0x91, 8)
      .storeRef(beginCell().storeUint(0x36, 8).storeUint(2, 8)
        .storeUint(3, 8).storeUint(2, 8).storeUint(2, 8)
        .storeUint(1, 32)
        .storeUint(2 * params.getVsetTimings().electedFor - 1, 32)
        .storeUint(1, 32).storeUint(500, 32).endCell())
      .storeRef(original.refs[1]).endCell();
    for (const value of [malformed, impossible, shortStorage]) {
      const seqno = (await getters(blockchain, config).getData()).seqno;
      const signed = beginCell().storeUint(0x43665021, 32)
        .storeUint(seqno, 32).storeUint(0xffffffff, 32)
        .storeInt(11, 32).storeRef(value).endCell();
      const body = beginCell()
        .storeBuffer(sign(signed.hash(), masterKey.secretKey))
        .storeSlice(signed.asSlice()).endCell();
      const tx = await config.receiveMessage({
        info: { type: "external-in", dest: CONFIG_ADDR, importFee: 0n }, body,
      });
      assert(tx.description.type === "generic");
      assert(tx.description.computePhase.type === "vm");
      expect(tx.description.computePhase.exitCode).toBe(42);
      expect((await getters(blockchain, config).getParams()).getRaw(11))
        .toEqualCell(original);
    }
  });

  it("accepts a valid parameter 11 master update", async () => {
    const value = (await getters(blockchain, config).getParams()).getRaw(11)!;
    const signed = beginCell().storeUint(0x43665021, 32)
      .storeUint(0, 32).storeUint(0xffffffff, 32)
      .storeInt(11, 32).storeRef(value).endCell();
    const body = beginCell()
      .storeBuffer(sign(signed.hash(), masterKey.secretKey))
      .storeSlice(signed.asSlice()).endCell();
    const tx = await config.receiveMessage({
      info: { type: "external-in", dest: CONFIG_ADDR, importFee: 0n }, body,
    });
    assert(tx.description.type === "generic");
    expect(tx.description.aborted).toBe(false);
    expect((await getters(blockchain, config).getParams()).getRaw(11)).toEqualCell(value);
  });

  it("rejects masterchain gas limits that strand the master path", async () => {
    const original = (await getters(blockchain, config).getParams()).getRaw(20)!;
    const lowGas = withSpecialGasLimit(original, 20_000n);
    const signed = beginCell().storeUint(0x43665021, 32)
      .storeUint(0, 32).storeUint(0xffffffff, 32)
      .storeInt(20, 32).storeRef(lowGas).endCell();
    const body = beginCell()
      .storeBuffer(sign(signed.hash(), masterKey.secretKey))
      .storeSlice(signed.asSlice()).endCell();
    const tx = await config.receiveMessage({
      info: { type: "external-in", dest: CONFIG_ADDR, importFee: 0n }, body,
    });
    assert(tx.description.type === "generic");
    assert(tx.description.computePhase.type === "vm");
    expect(tx.description.computePhase.exitCode).toBe(42);
    expect((await getters(blockchain, config).getParams()).getRaw(20))
      .toEqualCell(original);
  });

  it("rejects a weak replacement master key", async () => {
    const original = (await getters(blockchain, config).getData()).publicKey;
    for (const weakKey of [0n, 1n << 248n]) {
      const seqno = (await getters(blockchain, config).getData()).seqno;
      const signed = beginCell().storeUint(0x50624b21, 32)
        .storeUint(seqno, 32).storeUint(0xffffffff, 32)
        .storeUint(weakKey, 256).endCell();
      const body = beginCell()
        .storeBuffer(sign(signed.hash(), masterKey.secretKey))
        .storeSlice(signed.asSlice()).endCell();
      const tx = await config.receiveMessage({
        info: { type: "external-in", dest: CONFIG_ADDR, importFee: 0n }, body,
      });
      assert(tx.description.type === "generic");
      assert(tx.description.computePhase.type === "vm");
      expect(tx.description.computePhase.exitCode).toBe(42);
      expect((await getters(blockchain, config).getData()).publicKey).toBe(original);
    }
  });

  it("requires the network signature id for master messages when enabled", async () => {
    params.setSignatureModifiers({ signatureWithId: true, signatureDomain: false });
    blockchain.setConfig(params.toCell());
    const signed = beginCell().storeUint(0x43665021, 32)
      .storeUint(0, 32).storeUint(0xffffffff, 32)
      .storeInt(101, 32)
      .storeRef(beginCell().storeUint(1, 8).endCell()).endCell();
    const send = (signature: Buffer) => config.receiveMessage({
      info: { type: "external-in" as const, dest: CONFIG_ADDR, importFee: 0n },
      body: beginCell().storeBuffer(signature).storeSlice(signed.asSlice()).endCell(),
    });
    await expect(send(sign(signed.hash(), masterKey.secretKey)))
      .rejects.toMatchObject({ exitCode: 34 });
    expect((await getters(blockchain, config).getData()).seqno).toBe(0);
    const signature = cryptoWithSignatureId(params.getGlobalId())
      .sign(signed.hash(), masterKey.secretKey);
    const tx = await send(signature);
    assert(tx.description.type === "generic");
    expect(tx.description.aborted).toBe(false);
    expect((await getters(blockchain, config).getData()).seqno).toBe(1);
  });
});

function getters(
  blockchain: Blockchain,
  config: SmartContract
): SandboxContract<Config> {
  return blockchain.openContract(Config.createFromAddress(config.address));
}

function withSpecialGasLimit(source: Cell, limit: bigint): Cell {
  const cs = source.beginParse();
  const prefix = cs.loadUint(8);
  assert(prefix === 0xd1);
  const flatLimit = cs.loadUintBig(64);
  const flatPrice = cs.loadUintBig(64);
  const tag = cs.loadUint(8);
  assert(tag === 0xde);
  const gasPrice = cs.loadUintBig(64);
  const gasLimit = cs.loadUintBig(64);
  cs.loadUintBig(64);
  const suffix = Array.from({ length: 4 }, () => cs.loadUintBig(64));
  cs.endParse();
  let builder = beginCell().storeUint(prefix, 8).storeUint(flatLimit, 64)
    .storeUint(flatPrice, 64).storeUint(tag, 8)
    .storeUint(gasPrice, 64).storeUint(gasLimit, 64)
    .storeUint(limit, 64);
  for (const value of suffix) builder = builder.storeUint(value, 64);
  return builder.endCell();
}
