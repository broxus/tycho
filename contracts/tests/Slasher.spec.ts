import assert from "assert";
import { createHash } from "crypto";
import { compile } from "@ton/blueprint";
import {
  address,
  beginCell,
  BitString,
  Cell,
  Dictionary,
  toNano,
} from "@ton/core";
import { Blockchain, EmulationError, SmartContract } from "@ton/sandbox";
import {
  getSecureRandomBytes,
  KeyPair,
  keyPairFromSeed,
  sign,
} from "@ton/crypto";
import { TychoExecutor, cryptoWithSignatureId } from "@tychosdk/emulator";
import {
  PARAM_IDX_SLASHER_PARAMS,
  Slasher,
  storeSlasherParams,
  storeSlasherData,
  SLASHER_OP_SEND_BLOCKS_BATCH,
  loadSlasherData,
} from "../wrappers/Slasher";
import {
  bufferToBigInt,
  ConfigParams,
  makeStubValidatorSet,
} from "../wrappers/util";

const SLASHER_ADDR = address(
  "-1:6666666666666666666666666666666666666666666666666666666666666666",
);
const BLOCKS_BATCH_SIZE = 10;

const SAMPLE_BLOCKS_BATCH = Cell.fromBase64(
  "te6ccgEBCAEAMAABCwAAAObYYAECAswFAgIBIAQDAAfRCgDAAAdpRQBgAgEgBwYAB2UFAGAAB/SKAMA=",
);

const FIRST_MC_SEQNO = 241;

describe("Slasher", () => {
  let config: Cell;
  let code: Cell;
  let executor: TychoExecutor;
  let blockchain: Blockchain;
  let slasher: SmartContract;
  let keypair: KeyPair;
  let currentVsetHash: Buffer;

  beforeAll(async () => {
    keypair = await getSecureRandomBytes(32).then(keyPairFromSeed);

    const params = new ConfigParams(TychoExecutor.defaultConfig);
    params.setSignatureModifiers({
      signatureWithId: false,
      signatureDomain: false,
    });
    params.setRaw(
      PARAM_IDX_SLASHER_PARAMS,
      beginCell()
        .store(
          storeSlasherParams({
            address: SLASHER_ADDR.hash,
            blocksBatchSize: BLOCKS_BATCH_SIZE,
          }),
        )
        .endCell(),
    );

    const vset = await makeStubValidatorSet({
      utimeSince: 0,
      utimeUntil: 1 << 30,
      validatorCount: 13,
    });
    vset.validators.set(0, {
      pubkey: bufferToBigInt(keypair.publicKey),
      weight: 1n,
      adnlAddr: null,
    });
    params.setCurrentVset(vset);
    currentVsetHash = params.getCurrentVsetHash()!;

    const fundamentalAddresses = Dictionary.load(
      Dictionary.Keys.Buffer(32),
      Dictionary.Values.BitString(0),
      params.getRaw(31)!,
    );
    fundamentalAddresses.set(SLASHER_ADDR.hash, BitString.EMPTY);
    params.setRaw(31, beginCell().storeDict(fundamentalAddresses).endCell());

    config = params.toCell();

    code = await compile("Slasher", { debugInfo: true });
    executor = await TychoExecutor.create();
  });

  beforeEach(async () => {
    blockchain = await Blockchain.create({
      config,
      executor,
    });

    await blockchain.setShardAccount(SLASHER_ADDR, {
      account: {
        addr: SLASHER_ADDR,
        storage: {
          lastTransLt: 0n,
          balance: { coins: toNano(500) },
          state: {
            type: "active",
            state: {
              code,
              data: beginCell()
                .store(
                  storeSlasherData({
                    currentVsetHash: Buffer.alloc(32),
                    validatorCount: 0,
                    sentBatches: Dictionary.empty(),
                  }),
                )
                .endCell(),
              special: {
                tick: true,
                tock: false,
              },
            },
          },
        },
        storageStats: {
          used: {
            cells: 0n,
            bits: 0n,
          },
          lastPaid: 0,
          duePayment: null,
          storageExtra: null,
        },
      },
      lastTransactionLt: 0n,
      lastTransactionHash: 0n,
    });

    slasher = await blockchain.getContract(SLASHER_ADDR);
  });

  it("should accept valid blocks batch", async () => {
    const { isValid } = await getters(blockchain, slasher).isBlocksBatchValid({
      blocksBatch: SAMPLE_BLOCKS_BATCH,
      mcSeqno: FIRST_MC_SEQNO,
    });
    expect(isValid).toBe(true);
  });

  it("should accept valid messages", async () => {
    const now = 10000000;
    blockchain.now = now;

    const nowMs = now * 1000 + 500;
    const expireAt = ~~(nowMs / 1000) + 60;
    const validatorIdx = 0;

    const bodyToSign = beginCell()
      .storeUint(expireAt, 32)
      .storeUint(SLASHER_OP_SEND_BLOCKS_BATCH, 32)
      .storeBuffer(currentVsetHash, 32)
      .storeUint(validatorIdx, 16)
      .storeRef(SAMPLE_BLOCKS_BATCH)
      .endCell();
    const signature = sign(bodyToSign.hash(), keypair.secretKey);
    const body = beginCell()
      .storeBuffer(signature, 64)
      .storeSlice(bodyToSign.asSlice())
      .endCell();

    // slasher.setVerbosity({
    //   blockchainLogs: true,
    //   debugLogs: true,
    //   vmLogs: "vm_logs_full",
    // });

    blockchain.prevBlocks = {
      lastMcBlocks: [
        {
          workchain: -1,
          shard: 1n << 63n,
          seqno: FIRST_MC_SEQNO,
          rootHash: Buffer.alloc(32),
          fileHash: Buffer.alloc(32),
        },
      ],
      prevKeyBlock: {
        workchain: -1,
        shard: 1n << 63n,
        seqno: 0,
        rootHash: Buffer.alloc(32),
        fileHash: Buffer.alloc(32),
      },
    };

    await slasher.runTickTock("tick");

    // Check slasher state to have an updated vset
    {
      const state = slasher.accountState;
      assert(state?.type === "active");

      const slasherData = loadSlasherData(state.state.data!.asSlice());
      expect(slasherData.currentVsetHash).toEqual(currentVsetHash);
      expect(slasherData.validatorCount).toBe(13);
    }

    const tx = await slasher.receiveMessage({
      info: {
        type: "external-in",
        dest: SLASHER_ADDR,
        importFee: 0n,
      },
      body,
    });
    assert(tx.description.type === "generic");
    expect(tx.description.aborted).toBe(false);

    {
      const state = slasher.accountState;
      assert(state?.type === "active");

      const slasherData = loadSlasherData(state.state.data!.asSlice());
      expect(slasherData.currentVsetHash).toEqual(currentVsetHash);
      expect(slasherData.validatorCount).toBe(13);

      const ourState = slasherData.sentBatches.get(0)!;
      expect(ourState.pubkey).toEqual(keypair.publicKey);

      const firstSeqno = SAMPLE_BLOCKS_BATCH.asSlice().loadUint(32);
      expect(ourState.minSeqno).toBe(firstSeqno + BLOCKS_BATCH_SIZE);
    }

    try {
      await slasher.receiveMessage({
        info: {
          type: "external-in",
          dest: SLASHER_ADDR,
          importFee: 0n,
        },
        body,
      });
      assert(false, "tx must fail");
    } catch (error: any) {
      assert(error instanceof EmulationError);
      expect(error.exitCode).toBe(100);
    }
  });

  it("requires the network signature id for batches when enabled", async () => {
    const params = new ConfigParams(config);
    params.setSignatureModifiers({ signatureWithId: true, signatureDomain: false });
    blockchain.setConfig(params.toCell());
    blockchain.now = 10_000_000;
    blockchain.prevBlocks = {
      lastMcBlocks: [{ workchain: -1, shard: 1n << 63n,
        seqno: FIRST_MC_SEQNO, rootHash: Buffer.alloc(32),
        fileHash: Buffer.alloc(32) }],
      prevKeyBlock: { workchain: -1, shard: 1n << 63n,
        seqno: 0, rootHash: Buffer.alloc(32),
        fileHash: Buffer.alloc(32) },
    };
    await slasher.runTickTock("tick");
    const signed = beginCell().storeUint(blockchain.now + 60, 32)
      .storeUint(SLASHER_OP_SEND_BLOCKS_BATCH, 32)
      .storeBuffer(currentVsetHash).storeUint(0, 16)
      .storeRef(SAMPLE_BLOCKS_BATCH).endCell();
    const send = (signature: Buffer) => slasher.receiveMessage({
      info: { type: "external-in" as const, dest: SLASHER_ADDR, importFee: 0n },
      body: beginCell().storeBuffer(signature)
        .storeSlice(signed.asSlice()).endCell(),
    });
    await expect(send(sign(signed.hash(), keypair.secretKey)))
      .rejects.toMatchObject({ exitCode: 40 });
    const signature = cryptoWithSignatureId(params.getGlobalId())
      .sign(signed.hash(), keypair.secretKey);
    const tx = await send(signature);
    assert(tx.description.type === "generic");
    expect(tx.description.aborted).toBe(false);
    const state = slasher.accountState;
    assert(state?.type === "active");
    expect(loadSlasherData(state.state.data!.asSlice())
      .sentBatches.get(0)!.minSeqno).toBeGreaterThan(0);
  });

  it("accepts a maximum-validator batch within external gas limits", async () => {
    const maxValidators = 1000;
    const maxBatchSize = 255;
    const mcSeqno = 1000;
    const params = new ConfigParams(config);
    params.setRaw(
      PARAM_IDX_SLASHER_PARAMS,
      beginCell().store(storeSlasherParams({
        address: SLASHER_ADDR.hash,
        blocksBatchSize: maxBatchSize,
      })).endCell(),
    );
    const vset = await makeStubValidatorSet({
      utimeSince: 0,
      utimeUntil: 1 << 30,
      validatorCount: maxValidators,
    });
    vset.validators.set(0, {
      pubkey: bufferToBigInt(keypair.publicKey),
      weight: 1n,
      adnlAddr: null,
    });
    params.setCurrentVset(vset);
    blockchain.setConfig(params.toCell());
    blockchain.now = 10_000_000;
    blockchain.prevBlocks = {
      lastMcBlocks: [{
        workchain: -1,
        shard: 1n << 63n,
        seqno: mcSeqno,
        rootHash: Buffer.alloc(32),
        fileHash: Buffer.alloc(32),
      }],
      prevKeyBlock: {
        workchain: -1,
        shard: 1n << 63n,
        seqno: 0,
        rootHash: Buffer.alloc(32),
        fileHash: Buffer.alloc(32),
      },
    };

    const tick = await slasher.runTickTock("tick");
    assert(tick.description.type === "tick-tock");
    assert(tick.description.computePhase.type === "vm");
    console.log(`K1 gas slasher tick 1000 validators: ${tick.description.computePhase.gasUsed}`);
    expect(tick.description.aborted).toBe(false);

    const history = Dictionary.empty(
      Dictionary.Keys.Uint(16),
      Dictionary.Values.BitString(maxBatchSize * 2),
    );
    for (let idx = 0; idx < maxValidators; idx++) {
      history.set(idx, new BitString(Buffer.alloc(64), 0, maxBatchSize * 2));
    }
    const batch = beginCell()
      .storeUint(mcSeqno - maxBatchSize, 32)
      .storeBits(new BitString(Buffer.alloc(32), 0, maxBatchSize))
      .storeRef(beginCell().storeDictDirect(history).endCell())
      .endCell();
    const toSign = beginCell()
      .storeUint(blockchain.now + 60, 32)
      .storeUint(SLASHER_OP_SEND_BLOCKS_BATCH, 32)
      .storeBuffer(params.getCurrentVsetHash()!)
      .storeUint(0, 16)
      .storeRef(batch)
      .endCell();
    const body = beginCell()
      .storeBuffer(sign(toSign.hash(), keypair.secretKey))
      .storeSlice(toSign.asSlice())
      .endCell();
    const tx = await slasher.receiveMessage({
      info: { type: "external-in", dest: SLASHER_ADDR, importFee: 0n },
      body,
    });
    assert(tx.description.type === "generic");
    assert(tx.description.computePhase.type === "vm");
    console.log(`K1 gas slasher batch 1000 validators, 255 blocks: ${tx.description.computePhase.gasUsed}`);
    expect(tx.description.aborted).toBe(false);
    const state = slasher.accountState;
    assert(state?.type === "active");
    expect(loadSlasherData(state.state.data!.asSlice())
      .sentBatches.get(0)?.minSeqno).toBe(mcSeqno);
  });

  it("charges a malformed maximum-size batch once and rejects its replay early", async () => {
    const maxValidators = 1000;
    const batchSize = 255;
    const mcSeqno = 1000;
    const params = new ConfigParams(config);
    params.setRaw(PARAM_IDX_SLASHER_PARAMS, beginCell().store(storeSlasherParams({
      address: SLASHER_ADDR.hash, blocksBatchSize: batchSize,
    })).endCell());
    const vset = await makeStubValidatorSet({
      utimeSince: 0, utimeUntil: 1 << 30, validatorCount: maxValidators,
    });
    vset.validators.set(0, { pubkey: bufferToBigInt(keypair.publicKey),
      weight: 1n, adnlAddr: null });
    params.setCurrentVset(vset);
    blockchain.setConfig(params.toCell());
    blockchain.now = 10_000_000;
    blockchain.prevBlocks = {
      lastMcBlocks: [{ workchain: -1, shard: 1n << 63n, seqno: mcSeqno,
        rootHash: Buffer.alloc(32), fileHash: Buffer.alloc(32) }],
      prevKeyBlock: { workchain: -1, shard: 1n << 63n, seqno: 0,
        rootHash: Buffer.alloc(32), fileHash: Buffer.alloc(32) },
    };
    await slasher.runTickTock("tick");

    const history = Dictionary.empty(Dictionary.Keys.Uint(16),
      Dictionary.Values.BitString(batchSize * 2));
    for (let idx = 0; idx <= maxValidators; idx++) {
      history.set(idx, new BitString(Buffer.alloc(64), 0, batchSize * 2));
    }
    const batch = beginCell().storeUint(mcSeqno - batchSize, 32)
      .storeBits(new BitString(Buffer.alloc(32), 0, batchSize))
      .storeRef(beginCell().storeDictDirect(history).endCell()).endCell();
    const signed = beginCell().storeUint(blockchain.now + 60, 32)
      .storeUint(SLASHER_OP_SEND_BLOCKS_BATCH, 32)
      .storeBuffer(params.getCurrentVsetHash()!)
      .storeUint(0, 16).storeRef(batch).endCell();
    const body = beginCell().storeBuffer(sign(signed.hash(), keypair.secretKey))
      .storeSlice(signed.asSlice()).endCell();
    const send = () => slasher.receiveMessage({
      info: { type: "external-in" as const, dest: SLASHER_ADDR, importFee: 0n },
      body,
    });
    const first = await send();
    assert(first.description.type === "generic");
    assert(first.description.computePhase.type === "vm");
    console.log(`K1 gas slasher malformed first attempt: ${first.description.computePhase.gasUsed}`);
    expect(first.description.computePhase.exitCode).toBe(100);
    const state = slasher.accountState;
    assert(state?.type === "active");
    expect(loadSlasherData(state.state.data!.asSlice())
      .sentBatches.get(0)?.minSeqno).toBe(mcSeqno);
    slasher.setVerbosity({ vmLogs: "vm_logs_full" });
    try {
      await send();
      assert.fail("replay should be rejected");
    } catch (error) {
      assert(error instanceof EmulationError);
      const samples = [...(error.vmLogs ?? "").matchAll(/gas remaining: (\d+)/g)];
      const replayGas = Number(samples[0]?.[1]) - Number(samples.at(-1)?.[1]);
      console.log(`K1 gas slasher malformed replay before acceptance: ${replayGas}`);
      expect(replayGas).toBeLessThan(10_000);
      expect(error.exitCode).toBe(100);
    }
  });

  it("rejects a forged batch from a zero-key validator", async () => {
    const params = new ConfigParams(config);
    const vset = await makeStubValidatorSet({
      utimeSince: 0,
      utimeUntil: 1 << 30,
      validatorCount: 13,
    });
    vset.validators.set(0, { pubkey: 0n, weight: 1n, adnlAddr: null });
    params.setCurrentVset(vset);
    blockchain.setConfig(params.toCell());
    blockchain.now = 10_000_000;
    blockchain.prevBlocks = {
      lastMcBlocks: [{
        workchain: -1,
        shard: 1n << 63n,
        seqno: FIRST_MC_SEQNO,
        rootHash: Buffer.alloc(32),
        fileHash: Buffer.alloc(32),
      }],
      prevKeyBlock: {
        workchain: -1,
        shard: 1n << 63n,
        seqno: 0,
        rootHash: Buffer.alloc(32),
        fileHash: Buffer.alloc(32),
      },
    };
    await slasher.runTickTock("tick");

    const state = slasher.accountState;
    assert(state?.type === "active");
    expect(loadSlasherData(state.state.data!.asSlice()).sentBatches.get(0)).toBeUndefined();

    const r = Buffer.concat([Buffer.from([1]), Buffer.alloc(31)]);
    const groupOrder = (1n << 252n) + 27742317777372353535851937790883648493n;
    let toSign: Cell | undefined;
    for (let nonce = 0; nonce < 100; nonce++) {
      const candidate = beginCell()
        .storeUint(blockchain.now + 60 + nonce, 32)
        .storeUint(SLASHER_OP_SEND_BLOCKS_BATCH, 32)
        .storeBuffer(params.getCurrentVsetHash()!)
        .storeUint(0, 16)
        .storeRef(SAMPLE_BLOCKS_BATCH)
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
        toSign = candidate;
        break;
      }
    }
    expect(toSign).toBeDefined();
    const body = beginCell()
      .storeBuffer(Buffer.concat([r, Buffer.alloc(32)]))
      .storeSlice(toSign!.asSlice())
      .endCell();
    await expect(slasher.receiveMessage({
      info: { type: "external-in", dest: SLASHER_ADDR, importFee: 0n },
      body,
    })).rejects.toMatchObject({ exitCode: 50 } satisfies Partial<EmulationError>);
  });
});

function getters(blockchain: Blockchain, slasher: SmartContract) {
  return blockchain.openContract(Slasher.createFromAddress(slasher.address));
}
