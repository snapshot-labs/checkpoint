import { afterEach, describe, expect, it, setSystemTime } from 'bun:test';
import knex from 'knex';
import { Container } from '../../src/container';
import { GqlEntityController } from '../../src/graphql/controller';
import {
  BaseIndexer,
  BaseProvider,
  BlockNotFoundError,
  Instance,
  ReorgDetectedError
} from '../../src/providers';
import { register } from '../../src/register';
import {
  CheckpointsStore,
  MetadataId,
  Table
} from '../../src/stores/checkpoints';
import { CheckpointConfig } from '../../src/types';
import { createLogger } from '../../src/utils/logger';

const INDEXER = 'test';
const CONTRACT = '0x01';
const CHILD = '0x02';
const log = createLogger({ level: 'silent' });

/** Number of random chains per test, raise it with SEEDS=1000 for a longer run. */
const SEEDS = Number(process.env.SEEDS ?? 20);
const FUZZ_TIMEOUT = SEEDS * 3000;

/** A chain whose last blocks can be replaced. Events are keyed by block. */
class Chain {
  hashes = ['genesis'];
  events = new Map<number, string>();
  private fork = 0;

  get head() {
    return this.hashes.length - 1;
  }

  /** Mines `count` blocks, `events` lists which of them (1-based) emit. */
  mine(count: number, events: number[] = []) {
    for (let i = 1; i <= count; i++) {
      this.hashes.push(`${this.fork}:${this.hashes.length}`);
      if (events.includes(i)) {
        this.events.set(this.head, `${this.fork}:${this.head}`);
      }
    }
  }

  /** Replaces the last `depth` blocks with `count` new ones. */
  reorg(depth: number, count: number, events: number[] = []) {
    this.fork++;
    for (let i = 0; i < depth && this.head > 0; i++) {
      this.events.delete(this.head);
      this.hashes.pop();
    }
    this.mine(count, events);
  }
}

type Step = (chain: Chain) => void;
type Request = 'latest' | 'hash' | 'range' | 'block' | 'check';
type Row = { block: number; event: string };

type Options = {
  rangePolling: boolean;
  /** Changes the chain right before the `at`-th request of a kind. */
  hook?: { on: Request; at: number; run: Step };
  /** The process dies right before the `at`-th request of a kind. */
  crash?: { on: Request; at: number };
  /** Blocks handled a minute after the last flush, which forces a flush. */
  slow?: number[];
  /** Blocks registered as checkpoints before the start. */
  checkpoints?: number[];
  /** Blocks the node has no hash for, whatever its head. */
  missing?: number[];
  /**
   * The writer of block `at` adds the source CHILD from block `start`. The
   * events of `blocks` are from CHILD: a range only has them once CHILD is a
   * source. With `fails` the block fails once after adding the source.
   */
  template?: { at: number; start: number; blocks: number[]; fails?: boolean };
  /**
   * The node answers the `at`-th range request (every one without `at`) from
   * another fork: `change` edits the events it returns for the last 50 blocks
   * of the chain, the only ones forks can differ on.
   */
  fork?: {
    at?: number;
    change: (events: Map<number, string>, blocks: number[]) => void;
  };
  /** A block whose handled logs differ from the chain in every check. */
  disputed?: number;
};

/**
 * What the writers stored. Rows are pending until the entity buffer is
 * flushed, are lost when the buffer is reset, and are removed above the block
 * a reorg rolls back to, like entity rows.
 */
type Env = {
  db: ReturnType<typeof knex>;
  store: CheckpointsStore;
  indexed: Row[];
  pending: Row[];
  rollbacks: number[];
};

let current: Env;

const buffer = register.getEntityBuffer(INDEXER);
const flushBuffer = buffer.flush.bind(buffer);
const resetBuffer = buffer.reset.bind(buffer);
buffer.flush = async () => {
  const rows = current.pending.splice(0);
  await flushBuffer();
  current.indexed.push(...rows);
};
buffer.reset = () => {
  current.pending.length = 0;
  resetBuffer();
};

class FakeProvider extends BaseProvider {
  ranges: [number, number][] = [];
  processed: number[] = [];
  /**
   * Whether the hook, the crash and the failure of the options happened, and
   * whether a range answer was changed by the fork.
   */
  fired = { hook: false, crash: false, failure: false, fork: false };
  done: Promise<void>;
  private finish!: () => void;
  requests = { latest: 0, hash: 0, range: 0, block: 0, check: 0 };
  checks: [number, number][] = [];
  /** The blocks each check was told to leave out. */
  excepts: number[][] = [];
  /** The blocks the checks reported, and how many blocks each one undoes. */
  differences: number[] = [];
  depths: number[] = [];
  private preloaded = new Map<number, string[]>();
  private handled = new Map<number, string[]>();

  constructor(
    instance: Instance,
    private readonly chain: Chain,
    private readonly steps: Step[],
    private readonly options: Options
  ) {
    super({ instance, log });
    this.done = new Promise(resolve => (this.finish = resolve));
  }

  private async stop() {
    this.finish();
    await new Promise(() => {});
  }

  /** The indexer has nothing left to do: time passes on the chain. */
  private async idle() {
    const step = this.steps.shift();
    if (!step) await this.stop();

    step?.(this.chain);
  }

  private async request(kind: Request) {
    const count = ++this.requests[kind];
    const { hook, crash } = this.options;

    if (crash?.on === kind && crash.at === count) {
      this.fired.crash = true;
      await this.stop();
    }
    if (hook?.on === kind && hook.at === count) {
      this.fired.hook = true;
      await hook.run(this.chain);
    }
  }

  formatAddresses(addresses: string[]) {
    return addresses;
  }

  async getNetworkIdentifier() {
    return 'fake';
  }

  async getLatestBlockNumber() {
    if (this.instance.isRangePolling) {
      throw new Error('not used with range polling');
    }

    return this.chain.head;
  }

  async getLatestBlock() {
    await this.idle();
    await this.request('latest');

    return { blockNumber: this.chain.head, hash: this.chain.hashes.at(-1)! };
  }

  async getBlockHash(blockNumber: number) {
    await this.request('hash');
    const hash = this.chain.hashes[blockNumber];
    if (!hash || this.options.missing?.includes(blockNumber)) {
      // the indexer waits for the block: time passes
      await this.idle();
      throw new BlockNotFoundError();
    }

    return hash;
  }

  async getCheckpointsRange(fromBlock: number, toBlock: number) {
    this.ranges.push([fromBlock, toBlock]);
    // like the EVM provider, which drops the logs of an earlier range and
    // what it handled from this block on
    if (this.options.rangePolling) this.preloaded.clear();
    for (const block of this.handled.keys()) {
      if (block >= fromBlock) this.handled.delete(block);
    }
    await this.request('range');
    if (toBlock > this.chain.head) {
      // the chain got shorter: time passes while the request is retried
      await this.idle();
      throw new Error('block not available');
    }

    const hasChild = this.instance
      .getCurrentSources(toBlock)
      .some(source => source.contract === CHILD);
    const { fork } = this.options;
    const events = new Map(this.chain.events);
    if (fork && (fork.at ?? this.requests.range) === this.requests.range) {
      const blocks: number[] = [];
      for (let block = fromBlock; block <= toBlock; block++) {
        if (block > this.chain.head - 50) blocks.push(block);
      }
      const changed = new Map(events);
      if (blocks.length > 0) fork.change(changed, blocks);

      for (const block of blocks) {
        const event = changed.get(block);
        if (event === events.get(block)) continue;

        this.fired.fork = true;
        if (event) events.set(block, event);
        else events.delete(block);
      }
    }

    const checkpoints: { blockNumber: number; contractAddress: string }[] = [];
    for (let block = fromBlock; block <= toBlock; block++) {
      const event = events.get(block);
      if (!event) continue;
      if (this.options.template?.blocks.includes(block) && !hasChild) continue;

      this.preloaded.set(block, [...(this.preloaded.get(block) ?? []), event]);
      checkpoints.push({ blockNumber: block, contractAddress: CONTRACT });
    }

    return checkpoints;
  }

  async checkHandledLogs(
    fromBlock: number,
    toBlock: number,
    except: Set<number>
  ) {
    this.checks.push([fromBlock, toBlock]);
    this.excepts.push([...except]);
    await this.request('check');

    const hasChild = this.instance
      .getCurrentSources(toBlock)
      .some(source => source.contract === CHILD);
    let firstBlock: number | null = null;
    for (let block = toBlock; block >= fromBlock; block--) {
      const event = this.chain.events.get(block);
      const isHidden =
        this.options.template?.blocks.includes(block) && !hasChild;
      const handled = this.handled.get(block) ?? [];
      this.handled.delete(block);

      if (
        !except.has(block) &&
        (handled.join() !== (event && !isHidden ? event : '') ||
          block === this.options.disputed)
      ) {
        firstBlock = block;
      }
    }
    if (firstBlock !== null) {
      this.differences.push(firstBlock);
      this.depths.push((await getLastIndexedBlock(current)) - firstBlock + 1);
    }

    return firstBlock;
  }

  async processBlock(blockNumber: number, parentHash: string | null) {
    if (blockNumber > this.chain.head) {
      await this.idle();
      throw new BlockNotFoundError();
    }

    await this.request('block');
    const { template } = this.options;
    if (template?.at === blockNumber) {
      await this.instance
        .getWriterHelpers()
        .executeTemplate('Child', { contract: CHILD, start: template.start });
      if (template.fails && !this.fired.failure) {
        this.fired.failure = true;
        throw new Error('writer failed');
      }
    }
    const chainEvent = this.chain.events.get(blockNumber);
    const events =
      this.preloaded.get(blockNumber) ?? (chainEvent ? [chainEvent] : []);
    this.preloaded.delete(blockNumber);

    if (parentHash && parentHash !== this.chain.hashes[blockNumber - 1]) {
      throw new ReorgDetectedError();
    }

    this.processed.push(blockNumber);
    // like the EVM provider, which keeps nothing for settled blocks
    if (blockNumber > (this.instance.settledBlock ?? -1)) {
      this.handled.set(blockNumber, events);
    }
    current.pending.push(
      ...events.map(event => ({ block: blockNumber, event }))
    );
    if (events.length > 0) {
      await this.instance.insertCheckpoints([
        { blockNumber, contractAddress: CONTRACT }
      ]);
    }
    if (this.options.slow?.includes(blockNumber)) {
      setSystemTime(new Date(Date.now() + 61 * 1000));
    }
    await this.instance.setBlockHash(
      blockNumber,
      this.chain.hashes[blockNumber]
    );
    await this.instance.setLastIndexedBlock(blockNumber);

    return blockNumber + 1;
  }
}

class FakeIndexer extends BaseIndexer {
  constructor(private readonly create: (instance: Instance) => BaseProvider) {
    super();
  }

  init({ instance }: { instance: Instance }) {
    this.provider = this.create(instance);
  }

  getHandlers() {
    return [];
  }
}

async function createEnv() {
  const db = knex({
    client: 'sqlite3',
    connection: { filename: ':memory:' },
    useNullAsDefault: true
  });
  const store = new CheckpointsStore(db, log);
  await store.createStore();
  register.setKnex(db);

  const env: Env = { db, store, indexed: [], pending: [], rollbacks: [] };
  const removeFutureData = store.removeFutureData.bind(store);
  store.removeFutureData = async (indexer, blockNumber, trx) => {
    env.rollbacks.push(blockNumber);
    env.indexed = env.indexed.filter(row => row.block <= blockNumber);
    return removeFutureData(indexer, blockNumber, trx);
  };
  current = env;
  setSystemTime();

  return env;
}

function createContainer(
  env: Env,
  config: Partial<CheckpointConfig>,
  createProvider?: (instance: Instance) => FakeProvider
) {
  return new Container(
    INDEXER,
    log,
    env.db,
    env.store,
    { schemaObjects: [] } as unknown as GqlEntityController,
    {
      network_node_url: 'http://localhost',
      fetch_interval: 1,
      sources: [{ contract: CONTRACT, start: 1, events: [] }],
      templates: { Child: { events: [] } },
      ...config
    },
    new FakeIndexer(
      createProvider ?? (instance => new BaseProvider({ instance, log }))
    ),
    'schema'
  );
}

/**
 * Runs a new container, like a process start, until every step is consumed
 * and the indexer is idle again, or until it crashes.
 */
async function run(env: Env, chain: Chain, steps: Step[], options: Options) {
  let provider!: FakeProvider;
  const container = createContainer(
    env,
    { range_polling: options.rangePolling },
    instance => {
      provider = new FakeProvider(instance, chain, [...steps], options);
      return provider;
    }
  );

  await container.resetMetadata();
  if (options.checkpoints) {
    await container.seedCheckpoints([
      { contract: CONTRACT, blocks: options.checkpoints }
    ]);
  }

  await Promise.race([container.start(), provider.done]);

  return provider;
}

async function getLastIndexedBlock(env: Env) {
  return env.store.getMetadataNumber(INDEXER, MetadataId.LastIndexedBlock);
}

async function getStoredBlocks(env: Env) {
  const blocks = await env.db
    .select('block_number')
    .from(Table.Blocks)
    .orderBy('block_number');

  return blocks.map(({ block_number }) => Number(block_number));
}

function sorted(rows: Row[]): Row[] {
  return [...rows].sort((a, b) => a.block - b.block);
}

/** The indexer handled exactly the events of the chain as it is now, once each. */
async function expectCanonical(env: Env, chain: Chain, seed?: number) {
  const canonical = [...chain.events.entries()].map(([block, event]) => ({
    block,
    event
  }));

  expect({ seed, rows: sorted(env.indexed) }).toEqual({
    seed,
    rows: sorted(canonical)
  });
  expect(await getLastIndexedBlock(env)).toBe(chain.head);
}

function createChain() {
  const chain = new Chain();
  chain.mine(40, [5, 8, 30, 38]);
  return chain;
}

const quiet: Step[] = [c => c.mine(2), c => c.mine(1), c => c.mine(2)];
/** Enough quiet polls for the indexer to notice a reorg and catch up again. */
const settle: Step[] = Array(6).fill(quiet).flat();

function mulberry32(seed: number) {
  return () => {
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

function randomSteps(random: () => number, count: number): Step[] {
  const int = (max: number) => Math.floor(random() * (max + 1));
  const events = (blocks: number) =>
    Array.from({ length: blocks }, (_, i) => i + 1).filter(
      () => random() < 0.4
    );

  return Array.from({ length: count }, (): Step => {
    const blocks = int(5);
    const emitted = events(blocks);
    if (random() < 0.3) {
      const depth = 1 + int(5);
      return chain => chain.reorg(depth, blocks, emitted);
    }

    return chain => chain.mine(blocks, emitted);
  });
}

describe('Container', () => {
  afterEach(() => {
    setSystemTime();
  });

  describe('range polling', () => {
    it('follows the head range by range and only fetches blocks with events', async () => {
      const env = await createEnv();
      const chain = createChain();

      const provider = await run(
        env,
        chain,
        [c => c.mine(3, [2]), () => {}, c => c.mine(5), c => c.mine(2, [1, 2])],
        { rangePolling: true }
      );

      await expectCanonical(env, chain);
      expect(env.rollbacks).toEqual([]);
      expect(provider.processed).toEqual([5, 8, 30, 38, 42, 49, 50]);
      // one range per poll, plus the rest of the range after a block with events
      expect(provider.ranges).toEqual([
        [1, 43],
        [43, 43],
        [44, 48],
        [49, 50]
      ]);
      // only range ends are stored, and the block before the first range
      expect(await getStoredBlocks(env)).toEqual([0, 43, 48, 50]);
      // per poll: the latest block and, when there is a new block, the hash
      // of the stored range end (of the block before the first range at first)
      expect(provider.requests).toEqual({
        latest: 4,
        hash: 3,
        range: 4,
        block: 7,
        check: 0
      });
    });

    it('fetches a range at the head in one request and keeps the preload step', async () => {
      const env = await createEnv();
      const chain = createChain();
      let provider!: FakeProvider;
      const container = createContainer(
        env,
        { range_polling: true },
        instance => {
          provider = new FakeProvider(
            instance,
            chain,
            [c => c.mine(60), ...quiet],
            { rangePolling: true }
          );
          return provider;
        }
      );
      container['preloadStep'] = 10;

      await container.resetMetadata();
      await Promise.race([container.start(), provider.done]);

      await expectCanonical(env, chain);
      expect(provider.ranges).toEqual([
        [1, 100],
        [39, 100],
        [101, 102],
        [103, 103],
        [104, 105]
      ]);
      expect(container['preloadStep']).toBe(10);
    });

    it('saves progress when a range has no events', async () => {
      const env = await createEnv();
      const chain = createChain();

      await run(env, chain, [c => c.mine(4), c => c.mine(4)], {
        rangePolling: true
      });

      expect(await getLastIndexedBlock(env)).toBe(48);
    });

    it('stays behind the head while catching up', async () => {
      const env = await createEnv();
      const chain = createChain();
      chain.mine(100, [50]);

      const provider = await run(env, chain, [() => {}, () => {}, () => {}], {
        rangePolling: true
      });

      await expectCanonical(env, chain);
      expect(await getStoredBlocks(env)).toEqual([90, 140]);
      expect(provider.ranges[0]).toEqual([1, 90]);
    });

    it('catches up short of the head after falling behind', async () => {
      const env = await createEnv();
      const chain = createChain();

      const provider = await run(
        env,
        chain,
        [c => c.mine(3), c => c.mine(160), () => {}],
        { rangePolling: true }
      );

      expect(provider.ranges.slice(-2)).toEqual([
        [44, 153],
        [154, 203]
      ]);
      expect(await getStoredBlocks(env)).toEqual([0, 43, 153, 203]);
    });

    it('ends a range at the head when it covers 100 blocks at most', async () => {
      for (const [blocks, end] of [
        [100, 143],
        [101, 94]
      ]) {
        const env = await createEnv();
        const chain = createChain();

        const provider = await run(
          env,
          chain,
          [c => c.mine(3), c => c.mine(blocks)],
          { rangePolling: true }
        );

        expect(provider.ranges.at(-1)).toEqual([44, end]);
      }
    });

    it('rolls back to the last range end that is still on the chain', async () => {
      const env = await createEnv();
      const chain = createChain();

      await run(
        env,
        chain,
        [
          c => c.mine(3),
          c => c.mine(2),
          c => c.mine(2, [2]),
          c => c.reorg(2, 2, [1]),
          ...quiet
        ],
        { rangePolling: true }
      );

      expect(env.rollbacks).toEqual([45]);
      await expectCanonical(env, chain);
    });

    for (const blocks of [3, 49, 50, 51, 80, 400]) {
      it(`checks the stored range end after a restart ${blocks} blocks later`, async () => {
        const env = await createEnv();
        const chain = createChain();

        await run(env, chain, [c => c.mine(3), c => c.mine(2, [2])], {
          rangePolling: true
        });
        expect(await getLastIndexedBlock(env)).toBe(45);

        chain.reorg(2, blocks, [1]);
        const provider = await run(env, chain, quiet, { rangePolling: true });

        // rolled back before anything new is indexed
        expect(env.rollbacks).toEqual([43]);
        expect(provider.ranges[0][0]).toBe(44);
        await expectCanonical(env, chain);
      });
    }

    // the first requests of each kind that happen at the head
    for (const [on, at] of [
      ['hash', 2],
      ['range', 2],
      ['block', 6]
    ] as const) {
      it(`recovers from a reorg that lands before the ${on} request of a poll`, async () => {
        const env = await createEnv();
        const chain = createChain();

        const provider = await run(
          env,
          chain,
          [c => c.mine(3, [3]), c => c.mine(2, [2]), ...quiet, ...quiet],
          {
            rangePolling: true,
            hook: { on, at, run: c => c.reorg(2, 3, [1, 3]) }
          }
        );

        expect(provider.fired.hook).toBe(true);
        expect(env.rollbacks).toEqual([43]);
        await expectCanonical(env, chain);
      });
    }

    it('recovers from a crash after progress was saved in the middle of a range', async () => {
      const env = await createEnv();
      const chain = createChain();

      // range 44 to 48, the flush after block 45 saves progress, then the
      // process dies before block 47
      const crashed = await run(
        env,
        chain,
        [c => c.mine(3), c => c.mine(5, [2, 4])],
        { rangePolling: true, slow: [45], crash: { on: 'block', at: 6 } }
      );
      expect(crashed.fired.crash).toBe(true);
      expect(await getLastIndexedBlock(env)).toBe(45);

      chain.reorg(4, 6, [2]);
      await run(env, chain, quiet, { rangePolling: true });

      expect(env.rollbacks).toEqual([43]);
      await expectCanonical(env, chain);
    });

    it('does a range again from the previous range end after a crash in the middle of it', async () => {
      const env = await createEnv();
      const chain = createChain();

      // range 44 to 48: progress saved after block 45, dies before block 46
      const crashed = await run(
        env,
        chain,
        [c => c.mine(3), c => c.mine(5, [2, 3, 4])],
        { rangePolling: true, slow: [45], crash: { on: 'block', at: 6 } }
      );
      expect(crashed.fired.crash).toBe(true);
      expect(await getLastIndexedBlock(env)).toBe(45);
      expect(await getStoredBlocks(env)).toEqual([0, 43, 48]);

      // the chain did not change, but the hash of 48 was stored for a range
      // that was not finished: it says nothing about blocks handled later
      chain.mine(2);
      const provider = await run(env, chain, quiet, { rangePolling: true });

      expect(env.rollbacks).toEqual([43]);
      expect(provider.ranges[0][0]).toBe(44);
      await expectCanonical(env, chain);
    });

    it('never moves progress forward when the stored block is far ahead of it', async () => {
      const env = await createEnv();
      const chain = new Chain();
      chain.mine(200, [160, 180]);

      // not a state range polling leaves behind: no stored block near progress
      await env.store.setMetadata(INDEXER, MetadataId.LastIndexedBlock, 150);
      await env.store.setBlockHash(INDEXER, 200, chain.hashes[200]);

      await run(env, chain, settle, { rangePolling: true });

      expect(env.rollbacks).toEqual([150]);
      await expectCanonical(env, chain);
    });

    it('waits during a rollback for a stored block the node does not have', async () => {
      const env = await createEnv();
      const chain = createChain();

      await run(
        env,
        chain,
        [c => c.mine(3), c => c.mine(2, [2]), c => c.mine(3, [1])],
        { rangePolling: true }
      );
      expect(await getStoredBlocks(env)).toEqual([0, 43, 45, 48]);

      // 48 was replaced, the node does not have 45: nothing is rolled back
      chain.reorg(1, 3, [1]);
      await run(env, chain, settle, { rangePolling: true, missing: [45] });
      expect(env.rollbacks).toEqual([]);
      expect(await getLastIndexedBlock(env)).toBe(48);

      await run(env, chain, settle, { rangePolling: true });
      expect(env.rollbacks).toEqual([45]);
      await expectCanonical(env, chain);
    });

    it('does not use the checkpoints list, which can be stale', async () => {
      const env = await createEnv();
      const chain = new Chain();
      chain.mine(140, [5, 8, 30, 38, 100, 120]);

      // the event is at 100, not at 110
      const provider = await run(env, chain, quiet, {
        rangePolling: true,
        checkpoints: [5, 8, 30, 38, 110]
      });

      expect(provider.processed).toEqual([5, 8, 30, 38, 100, 120]);
      expect(provider.ranges[0]).toEqual([1, 92]);
      await expectCanonical(env, chain);
    });

    it('waits at start while the chain is shorter than the stored range ends', async () => {
      const env = await createEnv();
      const chain = createChain();

      await run(
        env,
        chain,
        [c => c.mine(3), c => c.mine(2, [2]), c => c.mine(3, [1])],
        { rangePolling: true }
      );
      expect(await getStoredBlocks(env)).toEqual([0, 43, 45, 48]);

      // the chain now ends at 44, below two stored range ends, and stays
      // there: this looks the same as a node that is behind
      chain.reorg(5, 1, [1]);
      await run(
        env,
        chain,
        Array(5).fill(() => {}),
        { rangePolling: true }
      );

      expect(chain.head).toBe(44);
      expect(env.rollbacks).toEqual([]);
      expect(await getLastIndexedBlock(env)).toBe(48);

      // the stored range ends can be checked once the chain is past them
      await run(env, chain, [c => c.mine(5), ...settle], {
        rangePolling: true
      });

      expect(env.rollbacks).toEqual([43]);
      await expectCanonical(env, chain);
    });

    it('does not roll back when the node does not have a stored block', async () => {
      const env = await createEnv();
      const chain = createChain();
      const options = { rangePolling: true, missing: [45] };

      // while running: the range end 45 cannot be checked, nothing moves
      await run(
        env,
        chain,
        [c => c.mine(3), c => c.mine(2, [1]), c => c.mine(2), c => c.mine(2)],
        options
      );
      expect(await getLastIndexedBlock(env)).toBe(45);

      // at start
      await run(env, chain, quiet, options);
      expect(env.rollbacks).toEqual([]);
      expect(await getLastIndexedBlock(env)).toBe(45);

      await run(env, chain, quiet, { rangePolling: true });
      expect(env.rollbacks).toEqual([]);
      await expectCanonical(env, chain);
    });

    for (const [name, template] of [
      ['from a later block', { start: 7 }],
      ['in a block that fails once', { start: 5, fails: true }]
    ] as const) {
      it(`fetches the rest of a range again when a block adds a source ${name}`, async () => {
        const env = await createEnv();
        const chain = createChain();

        // the event of block 8 is from the source that block 5 adds
        const provider = await run(env, chain, quiet, {
          rangePolling: true,
          template: { at: 5, blocks: [8], ...template }
        });

        await expectCanonical(env, chain);
        expect(provider.ranges.slice(0, 2)).toEqual([
          [1, 42],
          [6, 42]
        ]);
      });
    }

    describe('settled check', () => {
      const grow: Step[] = Array(5).fill((c: Chain) => c.mine(30));

      it('compares the logs handled at the head with the chain once they are 50 blocks behind', async () => {
        const env = await createEnv();
        const chain = createChain();

        const provider = await run(
          env,
          chain,
          [c => c.mine(10, [5]), ...grow],
          { rangePolling: true }
        );

        await expectCanonical(env, chain);
        expect(env.rollbacks).toEqual([]);
        expect(provider.checks).toEqual([
          [1, 60],
          [61, 120]
        ]);
      });

      it('waits until 50 blocks are 50 blocks behind the head', async () => {
        const env = await createEnv();
        const chain = createChain();

        // heads 40, 49, 99 and 100: the blocks up to 49 are handled when the
        // head is 99, and block 50 is the 50th one behind the head at 100
        const provider = await run(
          env,
          chain,
          [() => {}, c => c.mine(9), c => c.mine(50), c => c.mine(1), ...quiet],
          { rangePolling: true }
        );

        expect(provider.checks).toEqual([[1, 50]]);
      });

      it('rolls back to the block before the first difference when a range was answered from another fork', async () => {
        for (const [change, block] of [
          // an event is missing
          [(events: Map<number, string>) => events.delete(45), 45],
          // an event is from a replaced block
          [(events: Map<number, string>) => events.set(45, 'replaced'), 45],
          // an event is in a block that has none
          [(events: Map<number, string>) => events.set(44, 'replaced'), 44]
        ] as const) {
          const env = await createEnv();
          const chain = createChain();

          const provider = await run(
            env,
            chain,
            [c => c.mine(10, [5]), ...grow],
            { rangePolling: true, fork: { change } }
          );

          expect(provider.fired.fork).toBe(true);
          expect(provider.differences).toEqual([block]);
          expect(env.rollbacks).toEqual([block - 1]);
          // the events before the difference are not handled again
          expect(provider.processed.filter(b => b === 5)).toHaveLength(1);
          await expectCanonical(env, chain);
        }
      });

      it('does not check blocks fetched far behind the head', async () => {
        const env = await createEnv();
        const chain = createChain();
        chain.mine(200, [100]);

        const provider = await run(env, chain, grow, { rangePolling: true });

        await expectCanonical(env, chain);
        expect(provider.ranges[0]).toEqual([1, 220]);
        expect(provider.checks[0]).toEqual([221, 280]);
      });

      it('checks what is left before catching up after falling behind', async () => {
        const env = await createEnv();
        const chain = createChain();

        const provider = await run(
          env,
          chain,
          [c => c.mine(5, [3]), c => c.mine(300), () => {}, () => {}],
          {
            rangePolling: true,
            fork: { change: events => events.delete(43) }
          }
        );

        // fewer than 50 blocks: they would not be checked yet at the head
        expect(provider.checks).toEqual([[1, 45]]);
        expect(env.rollbacks).toEqual([42]);
        await expectCanonical(env, chain);
      });

      it('forgets the stored hashes below the difference, which were not compared', async () => {
        const env = await createEnv();
        const chain = createChain();
        let updated = 0;

        // the stored hash of block 40 is from an abandoned fork, and passed
        // its check on a node that was still on that fork
        const provider = await run(
          env,
          chain,
          [() => {}, c => c.mine(10, [5]), ...grow],
          {
            rangePolling: true,
            fork: { change: events => events.delete(45) },
            hook: {
              on: 'check',
              at: 1,
              run: async () => {
                updated = await env
                  .db(Table.Blocks)
                  .where({ indexer: INDEXER, block_number: 40 })
                  .update({ hash: 'abandoned' });
              }
            }
          }
        );

        expect(updated).toBe(1);
        expect(provider.differences).toEqual([45]);
        // no second rollback, from block 40 to the stored block before it
        expect(env.rollbacks).toEqual([44]);
        expect((await getStoredBlocks(env))[0]).toBe(44);
        await expectCanonical(env, chain);
      });

      it('undoes the progress in the transaction of the rollback', async () => {
        const env = await createEnv();
        const chain = createChain();

        // the first rollback fails after the progress was moved back
        const progress: (number | null)[] = [];
        const removeFutureData = env.store.removeFutureData;
        env.store.removeFutureData = async (indexer, blockNumber, trx) => {
          progress.push(
            await new CheckpointsStore(trx ?? env.db, log).getMetadataNumber(
              INDEXER,
              MetadataId.LastIndexedBlock
            )
          );
          await removeFutureData(indexer, blockNumber, trx);
          if (progress.length === 1) throw new Error('connection lost');
        };

        await run(env, chain, [c => c.mine(10, [5]), ...grow], {
          rangePolling: true,
          fork: { change: events => events.delete(45) }
        });

        // the second try starts from the progress the first one found
        expect(progress).toEqual([80, 80]);
        expect(env.rollbacks).toEqual([44, 44]);
        await expectCanonical(env, chain);
      });

      it('handles the earlier events of a source added with a start block in the past', async () => {
        const env = await createEnv();
        const chain = createChain();

        // the writer of block 48 adds CHILD from block 44, which has an event
        const provider = await run(
          env,
          chain,
          [c => c.mine(10, [4, 8]), ...grow],
          {
            rangePolling: true,
            template: { at: 48, start: 44, blocks: [44] }
          }
        );

        expect(provider.differences).toEqual([44]);
        expect(env.rollbacks).toEqual([43]);
        await expectCanonical(env, chain);
      });

      it('rolls back once for a block that still differs, and still for another block of the same check', async () => {
        const env = await createEnv();
        const chain = createChain();

        // block 95 differs in every check, and the event of block 115 is
        // missing from every range answered while it is near the head: the
        // first time, and when it is handled again after the rollback for 95
        const provider = await run(
          env,
          chain,
          Array(23).fill((c: Chain) => c.mine(10, [5])),
          {
            rangePolling: true,
            disputed: 95,
            fork: { change: events => events.delete(115) }
          }
        );

        expect(provider.checks).toEqual([
          [1, 50],
          [51, 100],
          [95, 150],
          [115, 170],
          [171, 220]
        ]);
        // a block is left out until it is settled
        expect(provider.excepts).toEqual([[], [], [95], [115], []]);
        expect(provider.differences).toEqual([95, 115]);
        expect(env.rollbacks).toEqual([94, 114]);
        await expectCanonical(env, chain);
      });

      it(
        'ends with the events of the chain when ranges are answered from another fork',
        async () => {
          const fired = { fork: 0, difference: 0 };
          const depths: number[] = [];

          for (let seed = 1; seed <= SEEDS; seed++) {
            const random = mulberry32(seed * 15485863);
            const int = (max: number) => Math.floor(random() * max);
            const env = await createEnv();
            const chain = createChain();
            const kind = int(3);

            const provider = await run(
              env,
              chain,
              // the fork is over long before the end: every block it touched
              // is settled, checked and done again by then
              [...randomSteps(random, 10), ...grow, ...grow, ...settle],
              {
                rangePolling: true,
                fork: {
                  at: 1 + int(6),
                  change: (events, blocks) => {
                    const block = blocks[int(blocks.length)];
                    if (kind === 0) events.delete(block);
                    else events.set(block, 'replaced');
                    if (kind === 2) events.clear();
                  }
                }
              }
            );

            fired.fork += Number(provider.fired.fork);
            fired.difference += Number(provider.differences.length > 0);
            depths.push(...provider.depths);
            await expectCanonical(env, chain, seed);
            await env.db.destroy();
          }

          expect(fired.fork).toBeGreaterThan(SEEDS / 5);
          expect(fired.difference).toBeGreaterThan(SEEDS / 5);
          // the limit state_retention_blocks is documented against
          expect(Math.max(...depths)).toBeLessThan(150);
          if (process.env.SEEDS) console.log(fired, Math.max(...depths));
        },
        FUZZ_TIMEOUT
      );
    });

    it('is ignored with tx_fn, global_events or optimistic_indexing', async () => {
      const env = await createEnv();
      const isRangePolling = (config: Partial<CheckpointConfig>) =>
        createContainer(env, { range_polling: true, ...config }).isRangePolling;

      expect(isRangePolling({})).toBe(true);
      expect(isRangePolling({ range_polling: false })).toBe(false);
      expect(isRangePolling({ tx_fn: 'handleTx' })).toBe(false);
      expect(isRangePolling({ global_events: [] })).toBe(false);
      expect(isRangePolling({ optimistic_indexing: true })).toBe(false);
    });

    it('recovers from a reorg below the range start that lands while a block is handled', async () => {
      const env = await createEnv();
      const chain = createChain();

      // range 44 to 48 with events at 44 and 46, block 44 is the 5th handled
      const provider = await run(
        env,
        chain,
        [c => c.mine(3), c => c.mine(5, [1, 3]), ...quiet, ...quiet],
        {
          rangePolling: true,
          hook: { on: 'block', at: 5, run: c => c.reorg(6, 6, [2, 4]) }
        }
      );

      expect(provider.fired.hook).toBe(true);
      expect(env.rollbacks).toEqual([0]);
      await expectCanonical(env, chain);
    });

    it('recovers from a reorg below the stored range end while catching up', async () => {
      const env = await createEnv();
      const chain = createChain();

      await run(env, chain, [c => c.mine(3), c => c.mine(2, [1])], {
        rangePolling: true
      });

      chain.mine(152);
      const provider = await run(env, chain, settle, {
        rangePolling: true,
        hook: { on: 'range', at: 1, run: c => c.reorg(156, 160, [2, 100]) }
      });

      expect(provider.fired.hook).toBe(true);
      expect(env.rollbacks).toEqual([43]);
      // the catch up (in two parts, block 143 has an event), then a range
      // that stops 50 blocks short of the head because the indexer is far
      // behind after the rollback
      expect(provider.ranges.slice(0, 3)).toEqual([
        [46, 149],
        [144, 149],
        [44, 156]
      ]);
      await expectCanonical(env, chain);
    });

    it('waits when a reorg makes the chain shorter', async () => {
      const env = await createEnv();
      const chain = createChain();
      let rollbacksWhileShorter: number[] | undefined;

      await run(
        env,
        chain,
        [
          c => c.mine(3),
          c => c.mine(2, [2]),
          c => c.mine(3),
          // the chain ends at 45, block 48 is indexed
          c => c.reorg(4, 1, [1]),
          () => {},
          () => (rollbacksWhileShorter = [...env.rollbacks]),
          ...quiet,
          ...quiet
        ],
        { rangePolling: true }
      );

      expect(rollbacksWhileShorter).toEqual([]);
      expect(env.rollbacks).toEqual([43]);
      await expectCanonical(env, chain);
    });

    it('recovers from a reorg while switching from block by block indexing', async () => {
      const env = await createEnv();
      const chain = createChain();

      await run(env, chain, [c => c.mine(3), c => c.mine(2, [1])], {
        rangePolling: false
      });

      chain.reorg(2, 70, [2]);
      await run(env, chain, quiet, { rangePolling: true });

      expect(env.rollbacks).toEqual([43]);
      await expectCanonical(env, chain);
    });

    it(
      'ends with the same data as block by block indexing on random chains',
      async () => {
        for (let seed = 1; seed <= SEEDS; seed++) {
          for (const rangePolling of [true, false]) {
            const env = await createEnv();
            const chain = createChain();
            const steps = [...randomSteps(mulberry32(seed), 12), ...settle];

            await run(env, chain, steps, { rangePolling });

            await expectCanonical(env, chain, seed);
            await env.db.destroy();
          }
        }
      },
      FUZZ_TIMEOUT
    );

    it(
      'recovers from reorgs at random moments inside a poll',
      async () => {
        const requests = ['latest', 'hash', 'range', 'block'] as const;
        let fired = 0;

        for (let seed = 1; seed <= SEEDS; seed++) {
          const random = mulberry32(seed * 7919);
          const int = (max: number) => Math.floor(random() * max);
          const env = await createEnv();
          const chain = createChain();
          const depth = 1 + int(6);

          const steps = [...randomSteps(random, 8), ...settle];

          const provider = await run(env, chain, steps, {
            rangePolling: true,
            hook: {
              on: requests[int(requests.length)],
              at: 1 + int(12),
              run: c => c.reorg(depth, int(depth + 3), [1, 2])
            }
          });

          fired += Number(provider.fired.hook);
          await expectCanonical(env, chain, seed);
          await env.db.destroy();
        }

        expect(fired).toBeGreaterThan(SEEDS / 2);
      },
      FUZZ_TIMEOUT
    );

    it(
      'recovers from crashes, restarts and reorgs while stopped',
      async () => {
        const requests = ['latest', 'hash', 'range', 'block'] as const;
        const fired = { hook: 0, crash: 0 };

        for (let seed = 1; seed <= SEEDS; seed++) {
          const random = mulberry32(seed * 104729);
          const int = (max: number) => Math.floor(random() * max);
          const env = await createEnv();
          const chain = createChain();

          for (let restart = 0; restart < 3; restart++) {
            const depth = 1 + int(6);

            const provider = await run(env, chain, randomSteps(random, 6), {
              rangePolling: true,
              slow: [chain.head + 1 + int(8)],
              crash: { on: requests[int(requests.length)], at: 1 + int(8) },
              hook: {
                on: requests[int(requests.length)],
                at: 1 + int(8),
                run: c => c.reorg(depth, int(depth + 3), [1, 2])
              }
            });
            fired.hook += Number(provider.fired.hook);
            fired.crash += Number(provider.fired.crash);

            // while the process is down
            if (random() < 0.6) chain.reorg(1 + int(6), 6 + int(3), [1, 4]);
            if (random() < 0.5) chain.mine(int(120), [1, 30, 60]);
          }

          await run(env, chain, settle, { rangePolling: true });

          await expectCanonical(env, chain, seed);
          await env.db.destroy();
        }

        expect(fired.hook).toBeGreaterThan(SEEDS);
        expect(fired.crash).toBeGreaterThan(SEEDS);
      },
      FUZZ_TIMEOUT
    );
  });

  describe('block by block indexing', () => {
    it('uses the checkpoints list', async () => {
      const env = await createEnv();
      const chain = new Chain();
      chain.mine(140, [5, 8, 30, 38, 100]);

      const provider = await run(env, chain, quiet, {
        rangePolling: false,
        checkpoints: [5, 8, 30, 38]
      });

      // nothing is preloaded below the last block of the list
      expect(provider.ranges[0]).toEqual([39, 90]);
      await expectCanonical(env, chain);
    });

    it('waits for a block the node does not have during a rollback', async () => {
      const env = await createEnv();
      const chain = createChain();
      chain.mine(50);

      // the chain gets shorter while the rollback checks block 89
      const provider = await run(
        env,
        chain,
        [c => c.reorg(5, 6), () => {}, () => {}, c => c.mine(10)],
        {
          rangePolling: false,
          hook: { on: 'hash', at: 2, run: c => c.reorg(10, 2) }
        }
      );

      expect(provider.fired.hook).toBe(true);
      expect(env.rollbacks).toEqual([81]);
      // block 89 is asked 4 times, until the chain has it again
      expect(provider.requests.hash).toBe(13);
      await expectCanonical(env, chain);
    });

    it('stops a rollback at a block without a stored hash', async () => {
      const env = await createEnv();
      const chain = createChain();
      chain.mine(90);

      // blocks 1 to 80 are preloaded, block 82 is the 6th handled
      const provider = await run(env, chain, quiet, {
        rangePolling: false,
        hook: { on: 'block', at: 6, run: c => c.reorg(50, 50, [3]) }
      });

      expect(provider.fired.hook).toBe(true);
      expect(env.rollbacks).toEqual([80]);
      await expectCanonical(env, chain);
    });
  });
});
