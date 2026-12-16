import {
  createPublicClient,
  formatLog,
  getAddress,
  http,
  keccak256,
  Log,
  parseEventLogs,
  ParseEventLogsReturnType,
  PublicClient,
  RpcLog,
  stringToBytes,
  BlockNotFoundError as ViemBlockNotFoundError
} from 'viem';
import { getRangeHint } from './helpers';
import { Block, CustomJsonRpcError, EventsData, Writer } from './types';
import { CheckpointRecord } from '../../stores/checkpoints';
import { ContractSourceConfig } from '../../types';
import { sleep } from '../../utils/helpers';
import { BaseProvider, BlockNotFoundError, ReorgDetectedError } from '../base';

type GetLogsBlockHashFilter = {
  blockHash: string;
};

type GetLogsBlockRangeFilter = {
  fromBlock: number;
  toBlock: number;
};

/**
 * Timeout for client requests in milliseconds.
 * This timeout is also used when fetching latest blocks in getLogs.
 */
const CLIENT_TIMEOUT = 5 * 1000;

/**
 * With range polling, ranges of up to this many blocks are on the live path:
 * their logs requests get a timeout.
 */
export const LIVE_RANGE = 1000;
const LIVE_RANGE_TIMEOUT = 30 * 1000;

const MAX_BLOCKS_PER_REQUEST = 10000;

export class EvmProvider extends BaseProvider {
  private readonly client: PublicClient;
  private readonly maxBlocksPerRequest: number;

  private readonly writers: Record<string, Writer>;
  private sourceHashes = new Map<string, string>();
  protected logsCache = new Map<bigint, Log[]>();
  /**
   * Range polling: the logs handled per block that is not settled yet, until
   * they are checked.
   */
  protected handledLogs = new Map<number, Set<string>>();

  constructor({
    instance,
    log,
    abis,
    writers
  }: ConstructorParameters<typeof BaseProvider>[0] & {
    writers: Record<string, Writer>;
  }) {
    super({ instance, log, abis });

    this.client = createPublicClient({
      transport: http(instance.config.network_node_url, {
        timeout: CLIENT_TIMEOUT
      })
    });
    this.maxBlocksPerRequest =
      instance.config.max_blocks_per_request ?? MAX_BLOCKS_PER_REQUEST;

    this.writers = writers;
  }

  formatAddresses(addresses: string[]): string[] {
    return addresses.map(address => getAddress(address));
  }

  async getNetworkIdentifier(): Promise<string> {
    const chainId = await this.client.getChainId();

    return `evm_${chainId}`;
  }

  async getLatestBlockNumber(): Promise<number> {
    const blockNumber = await this.client.getBlockNumber();

    return Number(blockNumber);
  }

  async getLatestBlock() {
    const block = await this.client.getBlock();

    return { blockNumber: Number(block.number), hash: block.hash };
  }

  async getBlockHash(blockNumber: number) {
    const block = await this.fetchBlockFromRpc(blockNumber);

    return block.hash;
  }

  async processBlock(blockNumber: number, parentHash: string | null) {
    let block: Block | null = null;
    let eventsData: EventsData;

    this.handledLogs.delete(blockNumber);

    const skipBlockFetching = this.instance.opts?.skipBlockFetching ?? false;
    const hasPreloadedBlockEvents =
      skipBlockFetching && this.logsCache.has(BigInt(blockNumber));

    try {
      if (!hasPreloadedBlockEvents) {
        block = await this.fetchBlock(blockNumber);
      }
    } catch (err) {
      if (err instanceof BlockNotFoundError) {
        this.log.info({ blockNumber }, 'block not found');
        throw err;
      }

      this.log.error({ blockNumber, err }, 'getting block failed... retrying');
      throw err;
    }

    try {
      eventsData = await this.getEvents({
        blockNumber: BigInt(blockNumber),
        blockHash: block?.hash ?? null
      });
    } catch (err: unknown) {
      if (err instanceof CustomJsonRpcError && err.code === -32000) {
        this.log.info({ blockNumber }, 'block events not found');
        throw new BlockNotFoundError();
      }

      this.log.error({ blockNumber, err }, 'getting events failed... retrying');
      throw err;
    }

    if (block && parentHash && block.parentHash !== parentHash) {
      this.log.error({ blockNumber }, 'reorg detected');
      throw new ReorgDetectedError();
    }

    await this.handleBlock(blockNumber, block, eventsData);

    if (block) {
      await this.instance.setBlockHash(blockNumber, block.hash);
    }

    await this.instance.setLastIndexedBlock(blockNumber);

    return blockNumber + 1;
  }

  private async handleBlock(
    blockNumber: number,
    block: Block | null,
    eventsData: EventsData
  ) {
    this.log.info({ blockNumber }, 'handling block');

    const blockTransactions = Object.keys(eventsData.events);

    for (const txId of blockTransactions) {
      await this.handleTx(
        block,
        blockNumber,
        txId,
        eventsData.isPreloaded,
        eventsData.events[txId] || []
      );
    }

    this.log.debug({ blockNumber }, 'handling block done');
  }

  private async handleTx(
    block: Block | null,
    blockNumber: number,
    txId: string,
    isPreloaded: boolean,
    logs: Log[]
  ) {
    this.log.debug({ txId }, 'handling transaction');

    const helpers = this.instance.getWriterHelpers();

    if (this.instance.config.tx_fn) {
      await this.writers[this.instance.config.tx_fn]({
        blockNumber,
        block,
        txId,
        helpers
      });
    }

    if (this.instance.config.global_events) {
      const globalEventHandlers = this.instance.config.global_events.reduce(
        (handlers, event) => {
          handlers[this.getEventHash(event.name)] = {
            name: event.name,
            fn: event.fn
          };
          return handlers;
        },
        {}
      );

      for (const event of logs) {
        const eventHash = event.topics[0];
        if (!eventHash) continue;

        const handler = globalEventHandlers[eventHash];
        if (!handler) continue;

        this.log.info(
          {
            contract: event.address,
            event: handler.name,
            handlerFn: handler.fn
          },
          'found contract event'
        );

        await this.writers[handler.fn]({
          block,
          blockNumber,
          txId,
          rawEvent: event,
          helpers
        });
      }
    }

    let lastSources = this.instance.getCurrentSources(blockNumber);
    let sourcesQueue = [...lastSources];

    let source: ContractSourceConfig | undefined;
    while ((source = sourcesQueue.shift())) {
      let foundContractData = false;
      for (const log of logs) {
        if (this.compareAddress(source.contract, log.address)) {
          for (const sourceEvent of source.events) {
            const targetTopic = this.getEventHash(sourceEvent.name);

            if (targetTopic === log.topics[0]) {
              foundContractData = true;
              this.log.info(
                {
                  contract: source.contract,
                  event: sourceEvent.name,
                  handlerFn: sourceEvent.fn
                },
                'found contract event'
              );

              let parsedEvent: ParseEventLogsReturnType[number] | undefined;
              if (source.abi && this.abis?.[source.abi]) {
                try {
                  const parsedLogs = parseEventLogs({
                    abi: this.abis[source.abi],
                    logs: [log]
                  });
                  parsedEvent =
                    parsedLogs[0] as ParseEventLogsReturnType[number];
                } catch (err) {
                  this.log.warn(
                    {
                      err,
                      contract: source.contract,
                      txId,
                      handlerFn: sourceEvent.fn
                    },
                    'failed to parse event'
                  );
                }
              }

              if (
                this.instance.isRangePolling &&
                blockNumber > (this.instance.settledBlock ?? -1)
              ) {
                this.addLog(this.handledLogs, blockNumber, log);
              }

              await this.writers[sourceEvent.fn]({
                source,
                block,
                blockNumber,
                txId,
                rawEvent: log,
                event: parsedEvent,
                helpers
              });
            }
          }
        }
      }

      if (foundContractData) {
        await this.instance.insertCheckpoints([
          { blockNumber, contractAddress: getAddress(source.contract) }
        ]);

        const nextSources = this.instance.getCurrentSources(blockNumber);
        const newSources = nextSources.slice(lastSources.length);

        sourcesQueue = sourcesQueue.concat(newSources);
        lastSources = this.instance.getCurrentSources(blockNumber);

        if (isPreloaded && newSources.length) {
          this.handleNewSourceAdded();

          this.log.info(
            { newSources: newSources.map(s => s.contract) },
            'new sources added, fetching missing logs'
          );

          // With range polling the logs are fetched by block hash, as block
          // by block: a range can be answered from another fork.
          const newSourcesLogs =
            this.instance.isRangePolling && block?.hash
              ? (await this._getLogs({ blockHash: block.hash })).filter(log =>
                  newSources.some(source =>
                    this.compareAddress(source.contract, log.address)
                  )
                )
              : await this.getLogsForSources({
                  fromBlock: blockNumber,
                  toBlock: blockNumber,
                  sources: newSources
                });
          this.checkBlockHash(newSourcesLogs, block?.hash);

          logs = logs.concat(newSourcesLogs);
        }
      }
    }

    this.log.debug({ txId }, 'handling transaction done');
  }

  private async getEvents({
    blockHash,
    blockNumber
  }: {
    blockHash: string | null;
    blockNumber: bigint;
  }): Promise<EventsData> {
    let isPreloaded = false;
    let events: Log[] = [];

    if (this.logsCache.has(blockNumber)) {
      isPreloaded = true;
      events = this.logsCache.get(blockNumber) || [];
      this.logsCache.delete(blockNumber);
    } else {
      if (!blockHash) {
        throw new Error('Block hash is required to fetch logs from network');
      }

      events = await this._getLogs({
        blockHash
      });
    }

    this.checkBlockHash(events, blockHash);

    return {
      isPreloaded,
      events: events.reduce((acc, event) => {
        if (event.transactionHash === null) return acc;

        if (!acc[event.transactionHash]) acc[event.transactionHash] = [];

        acc[event.transactionHash] = acc[event.transactionHash].concat(event);

        return acc;
      }, {})
    };
  }

  /**
   * This method is simpler implementation of getLogs method.
   * This allows using two filters that are not supported in ethers v5:
   * - `blockHash` to get logs for a specific block - if node doesn't know about that block it will fail.
   * - `address` as a single address or an array of addresses.
   * @param filter Logs filter
   */
  private async _getLogs(
    filter: (GetLogsBlockHashFilter | GetLogsBlockRangeFilter) & {
      address?: string | string[];
      topics?: (string | string[])[];
    }
  ): Promise<Log[]> {
    const params: {
      fromBlock?: string;
      toBlock?: string;
      blockHash?: string;
      address?: string | string[];
      topics?: (string | string[])[];
    } = {};

    let signal: AbortSignal | undefined;

    if ('blockHash' in filter) {
      signal = AbortSignal.timeout(CLIENT_TIMEOUT);
      params.blockHash = filter.blockHash;
    } else if (
      this.instance.isRangePolling &&
      filter.toBlock - filter.fromBlock < LIVE_RANGE
    ) {
      signal = AbortSignal.timeout(LIVE_RANGE_TIMEOUT);
    }

    if ('fromBlock' in filter) {
      params.fromBlock = `0x${filter.fromBlock.toString(16)}`;
    }

    if ('toBlock' in filter) {
      params.toBlock = `0x${filter.toBlock.toString(16)}`;
    }

    if ('address' in filter) {
      params.address = filter.address;
    }

    if ('topics' in filter) {
      params.topics = filter.topics;
    }

    const res = await fetch(this.instance.config.network_node_url, {
      method: 'POST',
      signal,
      headers: {
        'Content-Type': 'application/json'
      },
      body: JSON.stringify({
        jsonrpc: '2.0',
        id: 1,
        method: 'eth_getLogs',
        params: [params]
      })
    });

    if (!res.ok) {
      throw new Error(`Request failed: ${res.statusText}`);
    }

    const json = await res.json();

    if (json.error) {
      throw new CustomJsonRpcError(
        json.error.message,
        json.error.code,
        json.error.data
      );
    }

    return json.result.map((log: RpcLog) => formatLog(log));
  }

  async getLogs(
    fromBlock: number,
    toBlock: number,
    address: string | string[],
    topics: (string | string[])[] = []
  ): Promise<Log[]> {
    let result = [] as Log[];

    let currentFrom = fromBlock;
    let currentTo = Math.min(
      toBlock,
      currentFrom + this.maxBlocksPerRequest - 1
    );
    while (true) {
      try {
        const logs = await this._getLogs({
          fromBlock: currentFrom,
          toBlock: currentTo,
          address,
          topics
        });

        result = result.concat(logs);

        if (currentTo === toBlock) break;
        currentFrom = currentTo + 1;
        currentTo = Math.min(
          toBlock,
          currentFrom + this.maxBlocksPerRequest - 1
        );
      } catch (err: unknown) {
        const rangeHint = getRangeHint(err, {
          from: currentFrom,
          to: currentTo
        });

        if (rangeHint) {
          this.log.warn(
            { err, rangeHint, fromBlock: currentFrom, toBlock: currentTo },
            'getLogs failed. Received new range hint'
          );

          currentFrom = rangeHint.from;
          currentTo = rangeHint.to;
          continue;
        }

        this.log.error(
          { fromBlock: currentFrom, toBlock: currentTo, address, err },
          'getLogs failed'
        );

        await sleep(5000);
      }
    }

    return result;
  }

  async getCheckpointsRange(
    fromBlock: number,
    toBlock: number
  ): Promise<CheckpointRecord[]> {
    // With range polling logs left from an earlier range can be from a
    // replaced block, and so can the logs handled from this block on.
    if (this.instance.isRangePolling) {
      this.logsCache.clear();

      for (const blockNumber of this.handledLogs.keys()) {
        if (blockNumber >= fromBlock) this.handledLogs.delete(blockNumber);
      }
    }

    const events = await this.getLogsForSources({
      fromBlock,
      toBlock,
      sources: this.instance.getCurrentSources(toBlock)
    });

    for (const log of events) {
      if (log.blockNumber === null) continue;

      if (!this.logsCache.has(log.blockNumber)) {
        this.logsCache.set(log.blockNumber, []);
      }

      this.logsCache.get(log.blockNumber)?.push(log);
    }

    return events.map(log => ({
      blockNumber: Number(log.blockNumber),
      contractAddress: log.address
    }));
  }

  async checkHandledLogs(
    fromBlock: number,
    toBlock: number,
    except: Set<number>
  ) {
    const sources = this.instance.getCurrentSources(toBlock);
    const logs = await this.getLogsForSources({ fromBlock, toBlock, sources });

    const chainLogs = new Map<number, Set<string>>();
    for (const log of logs) {
      const blockNumber = Number(log.blockNumber);
      const isHandled = sources.some(
        source =>
          source.start <= blockNumber &&
          this.compareAddress(source.contract, log.address) &&
          source.events.some(
            event => this.getEventHash(event.name) === log.topics[0]
          )
      );

      if (isHandled && log.transactionHash !== null) {
        this.addLog(chainLogs, blockNumber, log);
      }
    }

    let firstBlock: number | null = null;
    for (let blockNumber = toBlock; blockNumber >= fromBlock; blockNumber--) {
      const handled = this.handledLogs.get(blockNumber);
      const chain = chainLogs.get(blockNumber);
      this.handledLogs.delete(blockNumber);

      if (
        !except.has(blockNumber) &&
        ((handled?.size ?? 0) !== (chain?.size ?? 0) ||
          [...(chain ?? [])].some(log => !handled?.has(log)))
      ) {
        firstBlock = blockNumber;
      }
    }

    return firstBlock;
  }

  private addLog(
    logs: Map<number, Set<string>>,
    blockNumber: number,
    log: Log
  ) {
    if (!logs.has(blockNumber)) logs.set(blockNumber, new Set());

    logs
      .get(blockNumber)
      ?.add(`${log.blockHash?.toLowerCase()}-${log.logIndex}`);
  }

  getEventHash(eventName: string) {
    if (!this.sourceHashes.has(eventName)) {
      this.sourceHashes.set(eventName, keccak256(stringToBytes(eventName)));
    }

    return this.sourceHashes.get(eventName) as string;
  }

  /**
   * With range polling the logs of a block are fetched by range, before the
   * block. If they are from another block, the block fails and the next try
   * fetches its logs by block hash.
   */
  private checkBlockHash(logs: Log[], blockHash?: string | null) {
    if (
      this.instance.isRangePolling &&
      blockHash &&
      logs.some(log => log.blockHash !== blockHash)
    ) {
      throw new Error('logs are from another block');
    }
  }

  compareAddress(a: string, b: string) {
    return a.toLowerCase() === b.toLowerCase();
  }

  handleNewSourceAdded(): void {
    this.log.info('new source added, clearing logs cache');
    this.logsCache.clear();
  }

  protected async getChainId(): Promise<number> {
    return this.client.getChainId();
  }

  protected async fetchBlock(blockNumber: number): Promise<Block> {
    return this.fetchBlockFromRpc(blockNumber);
  }

  private async fetchBlockFromRpc(blockNumber: number): Promise<Block> {
    try {
      return await this.client.getBlock({
        blockNumber: BigInt(blockNumber)
      });
    } catch (err) {
      if (err instanceof ViemBlockNotFoundError) {
        throw new BlockNotFoundError();
      }

      throw err;
    }
  }

  protected async getLogsForSources({
    fromBlock,
    toBlock,
    sources
  }: {
    fromBlock: number;
    toBlock: number;
    sources: ContractSourceConfig[];
  }): Promise<Log[]> {
    const chunks: ContractSourceConfig[][] = [];
    for (let i = 0; i < sources.length; i += 20) {
      chunks.push(sources.slice(i, i + 20));
    }

    let events: Log[] = [];
    for (const chunk of chunks) {
      const address = chunk.map(source => source.contract);
      const topics = [
        ...new Set(
          chunk.flatMap(source =>
            source.events.map(event => this.getEventHash(event.name))
          )
        )
      ];

      const chunkEvents = await this.getLogs(fromBlock, toBlock, address, [
        topics
      ]);
      events = events.concat(chunkEvents);
    }

    return events;
  }
}
