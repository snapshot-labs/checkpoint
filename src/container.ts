import { Knex } from 'knex';
import { GqlEntityController } from './graphql/controller';
import { EntityBuffer } from './orm/entity-buffer';
import {
  BaseIndexer,
  BlockNotFoundError,
  Instance,
  ReorgDetectedError
} from './providers';
import { register } from './register';
import {
  CheckpointRecord,
  CheckpointsStore,
  MetadataId
} from './stores/checkpoints';
import {
  CheckpointConfig,
  CheckpointOptions,
  ContractSourceConfig,
  TemplateSource
} from './types';
import { getConfigChecksum, getContractsFromConfig } from './utils/checkpoint';
import { getTableName } from './utils/database';
import { sleep } from './utils/helpers';
import { Logger } from './utils/logger';

const SCHEMA_VERSION = 1;

const BLOCK_PRELOAD_START_RANGE = 1000;
const BLOCK_RELOAD_MIN_RANGE = 10;
const BLOCK_PRELOAD_STEP = 100;
const BLOCK_PRELOAD_TARGET = 10;
const BLOCK_PRELOAD_OFFSET = 50;
/**
 * With range polling, an indexer more than this many blocks behind catches up
 * like the initial preload. A range that ends at the head is never longer, so
 * this is also how far a rollback looks for the previous range end.
 */
const MAX_HEAD_RANGE = BLOCK_PRELOAD_OFFSET * 2;

const CHECK_LATEST_BLOCK_INTERVAL = 50;

const DEFAULT_FETCH_INTERVAL = 2000;

/** Maximum time buffered writes are held before a flush is forced. */
const FLUSH_INTERVAL = 60 * 1000;

/** Maximum entity buffer size before a flush is forced. */
const MAX_BUFFER_SIZE = 10000;

/** Maximum delay between flush retries when backing off. */
const MAX_FLUSH_RETRY_DELAY = 60 * 1000;

export class Container implements Instance {
  private indexerName: string;

  public config: CheckpointConfig;
  public opts?: CheckpointOptions;
  public schema: string;

  private store: CheckpointsStore;
  private readonly log: Logger;
  private readonly indexer: BaseIndexer;
  private readonly entityController: GqlEntityController;
  private knex: Knex;

  private activeTemplates: TemplateSource[] = [];
  private cpBlocksCache: number[] | null = [];
  private blockHashCache: { blockNumber: number; hash: string } | null = null;
  private entityBuffer: EntityBuffer;

  private preloadStep: number = BLOCK_PRELOAD_START_RANGE;
  private preloadedBlocks: number[] = [];
  private preloadEndBlock = 0;
  /**
   * Range polling: the logs handled up to this block were compared with the
   * chain once it had settled, were fetched far behind the head, or were
   * handled before this process started.
   */
  public settledBlock = 0;
  /**
   * Blocks not settled yet that were rolled back for a difference: a second
   * time would never end.
   */
  private disputedBlocks = new Set<number>();

  private lastPurgeBlock: number | null = null;
  private lastFlushAt = Date.now();

  constructor(
    indexerName: string,
    log: Logger,
    knex: Knex,
    store: CheckpointsStore,
    entityController: GqlEntityController,
    config: CheckpointConfig,
    indexer: BaseIndexer,
    schema: string,
    opts?: CheckpointOptions
  ) {
    this.indexerName = indexerName;
    this.entityBuffer = register.getEntityBuffer(indexerName);
    this.entityBuffer.reset();
    this.log = log.child({ component: 'container', indexer: indexerName });
    this.knex = knex;
    this.store = store;
    this.entityController = entityController;
    this.config = config;
    this.indexer = indexer;
    this.schema = schema;
    this.opts = opts;

    this.indexer.init({
      instance: this,
      log: this.log,
      abis: config.abis
    });
  }

  public get isRangePolling() {
    return (
      !!this.config.range_polling &&
      !this.config.tx_fn &&
      !this.config.global_events &&
      !this.config.optimistic_indexing
    );
  }

  public get sourceContracts() {
    return this.indexer
      .getProvider()
      .formatAddresses(getContractsFromConfig(this.config));
  }

  public getCurrentSources(blockNumber: number) {
    if (!this.config.sources) return [];

    return this.config.sources.filter(source => source.start <= blockNumber);
  }

  private async getNextCheckpointBlock(
    blockNum: number
  ): Promise<number | null> {
    if (this.cpBlocksCache && this.cpBlocksCache.length !== 0) {
      return this.cpBlocksCache.shift() || null;
    }

    const checkpointBlocks = await this.store.getNextCheckpointBlocks(
      this.indexerName,
      blockNum,
      this.sourceContracts,
      15
    );

    if (checkpointBlocks.length === 0) return null;

    this.cpBlocksCache = checkpointBlocks;
    return this.cpBlocksCache.shift() || null;
  }

  private async getBlockHash(blockNumber: number): Promise<string | null> {
    if (
      this.blockHashCache &&
      this.blockHashCache.blockNumber === blockNumber
    ) {
      return this.blockHashCache.hash;
    }

    return (
      this.entityBuffer.getBlockHash(blockNumber) ??
      this.store.getBlockHash(this.indexerName, blockNumber)
    );
  }

  private addSource(source: ContractSourceConfig) {
    if (!this.config.sources) this.config.sources = [];

    this.config.sources.push(source);
    this.cpBlocksCache = [];
    // With range polling the blocks left of the range were found without it.
    if (this.isRangePolling) this.preloadedBlocks = [];
  }

  public async executeTemplate(
    name: string,
    { contract, start }: { contract: string; start: number },
    persist = true
  ) {
    const template = this.config.templates?.[name];

    if (!template) {
      this.log.warn({ name }, 'template not found');
      return;
    }

    const existingTemplate = this.activeTemplates.find(
      template =>
        template.template === name &&
        template.contractAddress === contract &&
        template.startBlock === start
    );

    if (existingTemplate) return;
    this.activeTemplates.push({
      template: name,
      contractAddress: contract,
      startBlock: start
    });

    if (persist) {
      await this.store.insertTemplateSource(
        this.indexerName,
        contract,
        start,
        name
      );
    }

    this.addSource({
      contract,
      start,
      abi: template.abi,
      events: template.events
    });
  }

  getWriterHelpers() {
    return {
      executeTemplate: this.executeTemplate.bind(this)
    };
  }

  public async setBlockHash(blockNum: number, hash: string) {
    // With range polling a block is fetched after its logs, so its hash says
    // nothing about the chain those logs came from. pollRange stores the hash
    // of the range end instead.
    if (this.isRangePolling) return;

    this.blockHashCache = { blockNumber: blockNum, hash };

    this.entityBuffer.setBlockHash(blockNum, hash);
  }

  public async setLastIndexedBlock(block: number) {
    this.entityBuffer.setLastIndexedBlock(block);
  }

  public async insertCheckpoints(checkpoints: CheckpointRecord[]) {
    this.entityBuffer.addCheckpoints(checkpoints);
  }

  /**
   * Starts the indexer.
   *
   * The indexer will invoker the respective writer functions when a contract
   * event is found.
   *
   */
  public async start() {
    await this.validateStore();

    const templateSources = await this.store.getTemplateSources(
      this.indexerName
    );
    await Promise.all(
      templateSources.map(source =>
        this.executeTemplate(
          source.template,
          {
            contract: source.contractAddress,
            start: source.startBlock
          },
          false
        )
      )
    );

    const blockNum = await this.getStartBlockNum();
    // With range polling the first poll checks the stored block before
    // anything is fetched.
    this.preloadEndBlock = this.isRangePolling
      ? blockNum - 1
      : (await this.indexer.getProvider().getLatestBlockNumber()) -
        BLOCK_PRELOAD_OFFSET;

    this.settledBlock = blockNum - 1;

    return this.process(blockNum);
  }

  private async preload(blockNum: number) {
    if (this.preloadedBlocks.length > 0)
      return this.preloadedBlocks.shift() as number;

    const providerRange = this.indexer.getProvider().getPreloadRange();
    let currentBlock = blockNum;

    while (currentBlock <= this.preloadEndBlock) {
      // With range polling a range at the head is fetched in one request and
      // does not change the step used far behind the head.
      const isHeadRange =
        this.isRangePolling &&
        this.preloadEndBlock - currentBlock < MAX_HEAD_RANGE;
      const endBlock = isHeadRange
        ? this.preloadEndBlock
        : Math.min(
            currentBlock + (providerRange ?? this.preloadStep),
            this.preloadEndBlock
          );
      let checkpoints: CheckpointRecord[];
      try {
        this.log.info(
          { start: currentBlock, end: endBlock },
          'preloading blocks'
        );
        checkpoints = await this.indexer
          .getProvider()
          .getCheckpointsRange(currentBlock, endBlock);
      } catch (err) {
        this.log.error(
          { blockNumber: currentBlock, err },
          'error occurred during checkpoint fetching'
        );
        await sleep(this.config.fetch_interval || DEFAULT_FETCH_INTERVAL);
        continue;
      }

      if (!providerRange && !isHeadRange) {
        const increase =
          checkpoints.length > BLOCK_PRELOAD_TARGET
            ? -BLOCK_PRELOAD_STEP
            : +BLOCK_PRELOAD_STEP;
        this.preloadStep = Math.max(
          BLOCK_RELOAD_MIN_RANGE,
          this.preloadStep + increase
        );
      }

      if (checkpoints.length > 0) {
        this.preloadedBlocks = [
          ...new Set(
            checkpoints.map(cp => cp.blockNumber).sort((a, b) => a - b)
          )
        ];
        return this.preloadedBlocks.shift() as number;
      }

      currentBlock = endBlock + 1;
    }

    return null;
  }

  /**
   * Range polling: every block before `blockNumber` is handled. Saves that
   * progress, waits one fetch interval, then moves the preload range up to the
   * latest block.
   *
   * The hash of the last block of a range is read and stored before its logs
   * are fetched, and compared with the chain on the next poll. If it changed,
   * some logs may have come from another fork: the indexer rolls back to the
   * previous range end. It does the same when the stored block is not behind
   * `blockNumber`: the process stopped in the middle of that range. If the
   * node does not have the stored block, the poll fails and is tried again: a
   * missing block says nothing about the chain.
   *
   * A logs query by range does not say which fork answered it, so the hash
   * check cannot see an event that was never returned. Once blocks are far
   * enough behind the head to count as final, the logs handled for them are
   * compared with the chain, and the indexer rolls back to before the first
   * block where they differ.
   */
  private async pollRange(blockNumber: number) {
    const provider = this.indexer.getProvider();
    const lastBlock = blockNumber - 1;

    await this.setLastIndexedBlock(lastBlock);
    await this.flushBuffer(blockNumber);

    await sleep(this.config.fetch_interval || DEFAULT_FETCH_INTERVAL);

    const latest = await provider.getLatestBlock();
    if (latest.blockNumber < blockNumber) return blockNumber;

    const stored = await this.store.getLastBlock(this.indexerName);
    if (
      stored &&
      (stored.blockNumber >= blockNumber ||
        (await provider.getBlockHash(stored.blockNumber)) !== stored.hash)
    ) {
      return this.rollBack(Math.min(stored.blockNumber, blockNumber));
    }

    const isFarBehind = latest.blockNumber - lastBlock > MAX_HEAD_RANGE;
    const settledTo = Math.min(
      lastBlock,
      latest.blockNumber - BLOCK_PRELOAD_OFFSET
    );
    const unchecked = settledTo - this.settledBlock;
    if (unchecked >= BLOCK_PRELOAD_OFFSET || (isFarBehind && unchecked > 0)) {
      for (const block of this.disputedBlocks) {
        if (block <= this.settledBlock) this.disputedBlocks.delete(block);
      }

      const block = await provider.checkHandledLogs(
        this.settledBlock + 1,
        settledTo,
        this.disputedBlocks
      );
      this.settledBlock = settledTo;

      if (block !== null) {
        this.log.error(
          { blockNumber: block },
          'handled logs differ from the chain'
        );
        this.disputedBlocks.add(block);

        // Every block before it was compared: nothing else is done again.
        return this.rollBack(block, true);
      }
    }

    // Far behind: catch up like the initial preload, short of the head.
    if (isFarBehind) {
      this.preloadEndBlock = latest.blockNumber - BLOCK_PRELOAD_OFFSET;
      this.settledBlock = this.preloadEndBlock;
      return blockNumber;
    }

    // Nothing is stored for the block the range starts after (first poll, or
    // after catching up): a later rollback must have a block to stop at.
    if (lastBlock >= 0 && (stored?.blockNumber ?? -1) < lastBlock) {
      this.entityBuffer.setBlockHash(
        lastBlock,
        await provider.getBlockHash(lastBlock)
      );
    }

    this.entityBuffer.setBlockHash(latest.blockNumber, latest.hash);
    this.preloadEndBlock = latest.blockNumber;

    return blockNumber;
  }

  /** Range polling: rolls back and returns the block to continue from. */
  private async rollBack(blockNumber: number, isPreviousBlockGood = false) {
    const nextBlock = await this.handleReorg(blockNumber, isPreviousBlockGood);
    this.preloadEndBlock = nextBlock - 1;
    this.settledBlock = Math.min(this.settledBlock, nextBlock - 1);

    return nextBlock;
  }

  private async process(startBlockNumber: number) {
    let blockNumber = startBlockNumber;

    while (true) {
      let checkpointBlock: number | null = null;
      let preloadedBlock: number | null = null;

      if (!this.config.tx_fn && !this.config.global_events) {
        try {
          // With range polling the checkpoints list is not used: it can be
          // stale for blocks that were not final when it was written.
          if (!this.isRangePolling) {
            checkpointBlock = await this.getNextCheckpointBlock(blockNumber);
          }

          if (checkpointBlock) {
            blockNumber = checkpointBlock;
          } else if (blockNumber <= this.preloadEndBlock) {
            preloadedBlock = await this.preload(blockNumber);
            blockNumber = preloadedBlock || this.preloadEndBlock + 1;
          }

          if (this.isRangePolling && !preloadedBlock) {
            blockNumber = await this.pollRange(blockNumber);
            continue;
          }
        } catch (err) {
          this.log.error(
            { blockNumber, err },
            'error occurred while fetching next block, retrying'
          );
          await sleep(this.config.fetch_interval || DEFAULT_FETCH_INTERVAL);
          continue;
        }
      }

      if (!checkpointBlock && !preloadedBlock) {
        if (blockNumber % CHECK_LATEST_BLOCK_INTERVAL === 0) {
          try {
            const latestBlock = await this.indexer
              .getProvider()
              .getLatestBlockNumber();

            this.log.info(
              { latestBlock, behind: latestBlock - blockNumber },
              'checking latest block'
            );

            if (latestBlock > blockNumber + BLOCK_PRELOAD_OFFSET * 2) {
              this.log.info(
                { latestBlock, blockNum: blockNumber },
                `fell more than ${BLOCK_PRELOAD_OFFSET * 2} blocks behind, reverting to preload`
              );

              this.preloadEndBlock = latestBlock - BLOCK_PRELOAD_OFFSET;
            }
          } catch (err) {
            this.log.error(
              { blockNumber: blockNumber, err },
              'error occurred during latest block check, ignoring for now'
            );
          }
        }
      }

      this.log.debug({ blockNumber: blockNumber }, 'next block');

      try {
        register.setCurrentBlock(this.indexerName, BigInt(blockNumber));
        this.entityBuffer.beginBlock();

        const initialSources = this.getCurrentSources(blockNumber);
        // With range polling reorgs are detected by pollRange.
        const parentHash = this.isRangePolling
          ? null
          : await this.getBlockHash(blockNumber - 1);
        const nextBlockNumber = await this.indexer
          .getProvider()
          .processBlock(blockNumber, parentHash);
        this.entityBuffer.commitBlock();

        const sources = this.getCurrentSources(nextBlockNumber);

        if (initialSources.length !== sources.length) {
          this.preloadedBlocks = [];
        }

        blockNumber = nextBlockNumber;
      } catch (err) {
        this.entityBuffer.rollbackBlock();

        if (err instanceof BlockNotFoundError) {
          if (this.config.optimistic_indexing) {
            try {
              this.entityBuffer.beginBlock();
              await this.indexer.getProvider().processPool(blockNumber);
              this.entityBuffer.commitBlock();
              await this.flushBuffer(blockNumber);
            } catch (err) {
              this.entityBuffer.rollbackBlock();
              this.log.error(
                { blockNumber: blockNumber, err },
                'error occurred during pool processing'
              );
            }
          }
        } else if (err instanceof ReorgDetectedError) {
          blockNumber = await this.handleReorg(blockNumber);
          continue;
        } else {
          this.log.error(
            { blockNumber: blockNumber, err },
            'error occurred during block processing'
          );
        }

        // NOTE: should we do it on reorg?

        if (checkpointBlock && this.cpBlocksCache) {
          this.cpBlocksCache.unshift(checkpointBlock);
        }

        if (preloadedBlock && this.preloadedBlocks) {
          this.preloadedBlocks.unshift(preloadedBlock);
        }

        await sleep(this.config.fetch_interval || DEFAULT_FETCH_INTERVAL);
        continue;
      }

      await this.maybeFlush(blockNumber);
    }
  }

  private async flushBuffer(currentBlock: number) {
    let retryDelay = this.config.fetch_interval || DEFAULT_FETCH_INTERVAL;
    while (true) {
      try {
        await this.entityBuffer.flush();
        this.lastFlushAt = Date.now();

        break;
      } catch (err) {
        this.log.error(
          { err, currentBlock, bufferSize: this.entityBuffer.size },
          'flush failed, retrying'
        );
        await sleep(retryDelay);
        retryDelay = Math.min(retryDelay * 2, MAX_FLUSH_RETRY_DELAY);
      }
    }

    if (!this.config.state_retention_blocks) return;

    try {
      if (this.lastPurgeBlock === null) {
        this.lastPurgeBlock = currentBlock;
      } else if (
        currentBlock - this.lastPurgeBlock >=
        this.config.state_retention_blocks
      ) {
        await this.purgeOldState(currentBlock);
        this.lastPurgeBlock = currentBlock;
      }
    } catch (err) {
      this.log.error({ err }, 'purging old state failed');
    }
  }

  private async maybeFlush(currentBlock: number) {
    const atTip = currentBlock > this.preloadEndBlock;
    const stale = Date.now() - this.lastFlushAt >= FLUSH_INTERVAL;
    const full = this.entityBuffer.size >= MAX_BUFFER_SIZE;

    if (atTip || stale || full) {
      await this.flushBuffer(currentBlock);
    }
  }

  private async purgeOldState(currentBlock: number) {
    const retention = this.config.state_retention_blocks as number;
    const cutoff = currentBlock - retention;
    if (cutoff <= 0) return;

    const tables = this.entityController.schemaObjects.map(entity =>
      getTableName(entity.name.toLowerCase())
    );

    this.log.info({ cutoff, currentBlock }, 'purging old state');

    for (const tableName of tables) {
      const deleted = await this.knex
        .table(tableName)
        .where('_indexer', this.indexerName)
        .andWhereRaw('upper(block_range) <= ?', [cutoff])
        .delete();

      this.log.debug({ table: tableName, deleted }, 'purged rows');
    }
  }

  private async handleReorg(blockNumber: number, isPreviousBlockGood = false) {
    this.log.info({ blockNumber }, 'handling reorg');

    await this.flushBuffer(blockNumber);

    // A block without a stored hash was preloaded far behind the head and
    // counts as good. With range polling blocks at the head have no stored
    // hash either: the walk goes back to the previous range end.
    const maxGap = this.isRangePolling ? MAX_HEAD_RANGE : 0;

    let current = blockNumber - 1;
    let lastGoodBlock: null | number = isPreviousBlockGood ? current : null;
    while (lastGoodBlock === null) {
      try {
        const stored = await this.store.getLastBlock(this.indexerName, current);

        if (!stored || current - stored.blockNumber > maxGap) {
          lastGoodBlock = current;
        } else if (
          (await this.indexer
            .getProvider()
            .getBlockHash(stored.blockNumber)) === stored.hash
        ) {
          lastGoodBlock = stored.blockNumber;
        } else {
          current = stored.blockNumber - 1;
        }
      } catch (err) {
        this.log.error(
          { blockNumber: current, err },
          'error occurred during block hash check'
        );
        await sleep(this.config.fetch_interval || DEFAULT_FETCH_INTERVAL);
      }
    }

    const entities = this.entityController.schemaObjects;
    const tables = entities.map(entity =>
      getTableName(entity.name.toLowerCase())
    );

    let retryDelay = this.config.fetch_interval || DEFAULT_FETCH_INTERVAL;
    while (true) {
      try {
        await this.knex.transaction(async trx => {
          for (const tableName of tables) {
            await trx
              .table(tableName)
              .where('_indexer', this.indexerName)
              .andWhereRaw('lower(block_range) > ?', [lastGoodBlock])
              .delete();

            await trx
              .table(tableName)
              .where('_indexer', this.indexerName)
              .andWhereRaw('block_range @> ?::int8', [lastGoodBlock])
              .andWhereRaw('NOT upper_inf(block_range)')
              .update({
                block_range: this.knex.raw(
                  'int8range(lower(block_range), NULL)'
                )
              });
          }

          // In the same transaction: a crash in between would leave the
          // progress above entities that are gone.
          await this.store.removeFutureData(
            this.indexerName,
            lastGoodBlock,
            trx
          );

          // The logs before this block were compared, the stored hashes were
          // not: a later rollback must not walk back through them.
          if (isPreviousBlockGood) {
            await this.store.removeBlocks(this.indexerName, trx);
          }
        });

        break;
      } catch (err) {
        this.log.error(
          { err, blockNumber: lastGoodBlock },
          'reorg cleanup failed, retrying'
        );
        await sleep(retryDelay);
        retryDelay = Math.min(retryDelay * 2, MAX_FLUSH_RETRY_DELAY);
      }
    }

    this.entityBuffer.reset();
    this.cpBlocksCache = null;
    this.blockHashCache = null;

    this.log.info({ blockNumber: lastGoodBlock }, 'reorg resolved');

    return lastGoodBlock + 1;
  }

  public async reset() {
    this.entityBuffer.reset();

    await this.store.setMetadata(
      this.indexerName,
      MetadataId.LastIndexedBlock,
      0
    );
    await this.store.setMetadata(
      this.indexerName,
      MetadataId.SchemaVersion,
      SCHEMA_VERSION
    );
    await this.store.removeBlocks(this.indexerName);
  }

  public async resetMetadata() {
    await this.store.setMetadata(
      this.indexerName,
      MetadataId.SchemaVersion,
      SCHEMA_VERSION
    );
  }

  /**
   * Registers the blocks where a contracts event can be found.
   * This will be used as a skip list for checkpoints while
   * indexing relevant blocks. Using this seed function can significantly
   * reduce the time for Checkpoint to re-index blocks.
   *
   * This should be called before the start() method is called.
   *
   */
  public async seedCheckpoints(
    checkpointBlocks: { contract: string; blocks: number[] }[]
  ): Promise<void> {
    const checkpoints: CheckpointRecord[] = [];

    let finalBlock = 0;
    checkpointBlocks.forEach(cp => {
      cp.blocks.forEach(blockNumber => {
        finalBlock = Math.max(finalBlock, blockNumber);
        checkpoints.push({
          blockNumber,
          contractAddress: cp.contract
        });
      });
    });

    await this.store.insertCheckpoints(this.indexerName, checkpoints);
  }

  public getConfigStartBlock() {
    if (this.config.start && (this.config.tx_fn || this.config.global_events)) {
      return this.config.start;
    }

    return Math.min(
      ...(this.config.sources?.map(source => source.start) || [])
    );
  }

  public async getStartBlockNum() {
    const start = this.getConfigStartBlock();
    const lastBlock =
      (await this.store.getMetadataNumber(
        this.indexerName,
        MetadataId.LastIndexedBlock
      )) ?? 0;

    const nextBlock = lastBlock + 1;

    return nextBlock > start ? nextBlock : start;
  }

  public validateConfig() {
    const sources = this.config.sources ?? [];
    const templates = Object.values(this.config.templates ?? {});

    const usedAbis = [
      ...sources.map(source => source.abi),
      ...templates.map(template => template.abi)
    ].filter(abi => abi) as string[];
    const usedWriters = [
      ...sources.flatMap(source => source.events),
      ...templates.flatMap(template => template.events)
    ];

    const missingAbis = usedAbis.filter(abi => !this.config.abis?.[abi]);
    const missingWriters = usedWriters.filter(
      writer => !this.indexer.getHandlers().includes(writer.fn)
    );

    if (missingAbis.length > 0) {
      throw new Error(
        `Following ABIs are used (${missingAbis.join(', ')}), but they are missing in opts.abis`
      );
    }

    if (missingWriters.length > 0) {
      throw new Error(
        `Following writers are used (${missingWriters
          .map(writer => writer.fn)
          .join(', ')}), but they are not defined`
      );
    }
  }

  public async validateStore() {
    const networkIdentifier = await this.indexer
      .getProvider()
      .getNetworkIdentifier();
    const configChecksum = getConfigChecksum(this.config);

    const storedNetworkIdentifier = await this.store.getMetadata(
      this.indexerName,
      MetadataId.NetworkIdentifier
    );
    const storedStartBlock = await this.store.getMetadataNumber(
      this.indexerName,
      MetadataId.StartBlock
    );
    const storedConfigChecksum = await this.store.getMetadata(
      this.indexerName,
      MetadataId.ConfigChecksum
    );
    const storedSchemaVersion = await this.store.getMetadataNumber(
      this.indexerName,
      MetadataId.SchemaVersion
    );

    const hasNetworkChanged =
      storedNetworkIdentifier && storedNetworkIdentifier !== networkIdentifier;
    const hasStartBlockChanged =
      storedStartBlock && storedStartBlock !== this.getConfigStartBlock();
    const hasConfigChanged =
      storedConfigChecksum && storedConfigChecksum !== configChecksum;
    const hasSchemaChanged = storedSchemaVersion !== SCHEMA_VERSION;

    if (
      (hasNetworkChanged ||
        hasStartBlockChanged ||
        hasConfigChanged ||
        hasSchemaChanged) &&
      this.opts?.resetOnConfigChange
    ) {
      await this.resetMetadata();
      await this.reset();

      await this.store.setMetadata(
        this.indexerName,
        MetadataId.NetworkIdentifier,
        networkIdentifier
      );
      await this.store.setMetadata(
        this.indexerName,
        MetadataId.StartBlock,
        this.getConfigStartBlock()
      );
      await this.store.setMetadata(
        this.indexerName,
        MetadataId.ConfigChecksum,
        configChecksum
      );
    } else if (hasNetworkChanged) {
      this.log.error(
        `network identifier changed from ${storedNetworkIdentifier} to ${networkIdentifier}.
        You probably should reset the database by calling .reset() and resetMetadata().
          You can also set resetOnConfigChange to true in Checkpoint options to do this automatically.`
      );

      throw new Error('network identifier changed');
    } else if (hasStartBlockChanged) {
      this.log.error(
        `start block changed from ${storedStartBlock} to ${this.getConfigStartBlock()}.
        You probably should reset the database by calling .reset() and resetMetadata().
        You can also set resetOnConfigChange to true in Checkpoint options to do this automatically.`
      );

      throw new Error('start block changed');
    } else if (hasConfigChanged) {
      this.log.error(
        `config checksum changed from ${storedConfigChecksum} to ${configChecksum} to due to a change in the config.
          You probably should reset the database by calling .reset() and resetMetadata().
          You can also set resetOnConfigChange to true in Checkpoint options to do this automatically.`
      );

      throw new Error('config changed');
    } else if (hasSchemaChanged) {
      this.log.error(
        `schema version changed from ${storedSchemaVersion} to ${SCHEMA_VERSION}.
          You probably should reset the database by calling .reset() and resetMetadata().
          You can also set resetOnConfigChange to true in Checkpoint options to do this automatically.`
      );

      throw new Error('schema changed');
    } else {
      if (!storedNetworkIdentifier) {
        await this.store.setMetadata(
          this.indexerName,
          MetadataId.NetworkIdentifier,
          networkIdentifier
        );
      }

      if (!storedStartBlock) {
        await this.store.setMetadata(
          this.indexerName,
          MetadataId.StartBlock,
          this.getConfigStartBlock()
        );
      }

      if (!storedConfigChecksum) {
        await this.store.setMetadata(
          this.indexerName,
          MetadataId.ConfigChecksum,
          configChecksum
        );
      }
    }
  }
}
