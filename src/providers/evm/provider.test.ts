import { createServer, Server } from 'http';
import { afterEach, describe, expect, it, spyOn } from 'bun:test';
import { InvalidParamsRpcError, keccak256, stringToBytes } from 'viem';
import { HyperSyncEvmProvider } from './hypersync-provider';
import { EvmProvider } from './provider';
import { createLogger } from '../../utils/logger';
import { BlockNotFoundError, Instance } from '../base';

type JsonRpcResponse = { result: unknown } | { error: unknown };

const MISSING_BLOCK: JsonRpcResponse = { result: null };

const servers: Server[] = [];

async function startRpcServer(response: JsonRpcResponse): Promise<string> {
  const server = createServer((req, res) => {
    let body = '';
    req.on('data', chunk => (body += chunk));
    req.on('end', () => {
      const payload = JSON.parse(body);
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ jsonrpc: '2.0', id: payload.id, ...response }));
    });
  });

  servers.push(server);
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));

  const address = server.address();
  if (address === null || typeof address === 'string') {
    throw new Error('failed to start test rpc server');
  }

  return `http://127.0.0.1:${address.port}`;
}

async function createProviderFixture(response: JsonRpcResponse) {
  const url = await startRpcServer(response);
  const log = createLogger({ level: 'silent' });

  return {
    infoSpy: spyOn(log, 'info'),
    errorSpy: spyOn(log, 'error'),
    params: {
      instance: { config: { network_node_url: url } } as unknown as Instance,
      log,
      writers: {}
    }
  };
}

afterEach(() => {
  for (const server of servers.splice(0)) {
    server.close();
  }
});

describe('EvmProvider.getBlockHash', () => {
  it('should throw checkpoint BlockNotFoundError when the block is missing', async () => {
    const { params } = await createProviderFixture(MISSING_BLOCK);
    const provider = new EvmProvider(params);

    await expect(provider.getBlockHash(1000)).rejects.toBeInstanceOf(
      BlockNotFoundError
    );
  });
});

describe('EvmProvider.getLatestBlock', () => {
  it('should return the number and hash of the latest block', async () => {
    const { params } = await createProviderFixture({
      result: { number: '0x3e8', hash: '0xabc', transactions: [] }
    });
    const provider = new EvmProvider(params);

    expect(await provider.getLatestBlock()).toEqual({
      blockNumber: 1000,
      hash: '0xabc'
    });
  });
});

describe('EvmProvider.processBlock', () => {
  it('should throw checkpoint BlockNotFoundError when the block is missing', async () => {
    const { infoSpy, errorSpy, params } =
      await createProviderFixture(MISSING_BLOCK);
    const provider = new EvmProvider(params);

    await expect(provider.processBlock(1000, null)).rejects.toBeInstanceOf(
      BlockNotFoundError
    );

    expect(infoSpy).toHaveBeenCalledWith(
      { blockNumber: 1000 },
      'block not found'
    );
    expect(errorSpy).not.toHaveBeenCalled();
  });

  it('should rethrow other block fetching errors and log them at error level', async () => {
    const { errorSpy, params } = await createProviderFixture({
      error: { code: -32602, message: 'invalid params' }
    });
    const provider = new EvmProvider(params);

    await expect(provider.processBlock(1000, null)).rejects.toBeInstanceOf(
      InvalidParamsRpcError
    );

    expect(errorSpy).toHaveBeenCalledWith(
      expect.objectContaining({ blockNumber: 1000 }),
      'getting block failed... retrying'
    );
  });
});

describe('HyperSyncEvmProvider.processBlock', () => {
  it('should throw checkpoint BlockNotFoundError when the block is missing from rpc (cache empty)', async () => {
    const { errorSpy, params } = await createProviderFixture(MISSING_BLOCK);
    const provider = new HyperSyncEvmProvider({
      ...params,
      apiToken: 'test-token'
    });

    await expect(provider.processBlock(1000, null)).rejects.toBeInstanceOf(
      BlockNotFoundError
    );

    expect(errorSpy).not.toHaveBeenCalled();
  });
});

describe('getCheckpointsRange', () => {
  const RPC_URL = 'http://rpc.test';
  const SOURCE = {
    contract: '0x0000000000000000000000000000000000000001',
    start: 1,
    events: [{ name: 'Event()', fn: 'fn' }]
  };

  /**
   * Answers every logs request with `logs` and every block request with
   * `block`, and records what was asked.
   */
  function mockNetwork(
    logs: unknown[] | ((request: string) => unknown[]) = [],
    block?: unknown
  ) {
    const requests: string[] = [];
    const fetchSpy = spyOn(globalThis, 'fetch').mockImplementation((async (
      input: string | Request,
      init?: RequestInit
    ) => {
      const request = new Request(input, init);
      const body = await request.json();

      if (!request.url.startsWith(RPC_URL)) {
        requests.push(`hypersync ${body.from_block}-${body.to_block - 1}`);
        return Response.json({ next_block: body.to_block, data: [] });
      }

      if (body.method === 'eth_getLogs') {
        const [{ fromBlock, toBlock, blockHash }] = body.params;
        requests.push(
          blockHash
            ? `rpc hash ${blockHash}`
            : `rpc ${Number(fromBlock)}-${Number(toBlock)}`
        );
      }

      return Response.json({
        jsonrpc: '2.0',
        id: body.id,
        result:
          body.method === 'eth_chainId'
            ? '0x1'
            : body.method === 'eth_getBlockByNumber'
              ? block
              : typeof logs === 'function'
                ? logs(requests[requests.length - 1])
                : logs
      });
    }) as unknown as typeof fetch);

    return { requests, fetchSpy };
  }

  function createParams(isRangePolling = false) {
    return {
      instance: {
        config: { network_node_url: RPC_URL },
        isRangePolling,
        getCurrentSources: () => [SOURCE],
        getWriterHelpers: () => ({}),
        insertCheckpoints: () => {},
        setBlockHash: () => {},
        setLastIndexedBlock: () => {}
      } as unknown as Instance,
      log: createLogger({ level: 'silent' }),
      writers: { fn: async () => {} },
      apiToken: 'test-token'
    };
  }

  let fetchSpy: ReturnType<typeof mockNetwork>['fetchSpy'] | undefined;

  afterEach(() => {
    fetchSpy?.mockRestore();
  });

  it('should use HyperSync for the whole range without range polling', async () => {
    const network = mockNetwork();
    fetchSpy = network.fetchSpy;
    const provider = new HyperSyncEvmProvider(createParams());

    await provider.getCheckpointsRange(1000, 1005);

    expect(network.requests).toEqual(['hypersync 1000-1005']);
  });

  it('should fetch short ranges over rpc with range polling', async () => {
    const network = mockNetwork();
    fetchSpy = network.fetchSpy;
    const provider = new HyperSyncEvmProvider(createParams(true));

    await provider.getCheckpointsRange(1000, 1005);
    await provider.getCheckpointsRange(1, 1000);
    await provider.getCheckpointsRange(1, 1001);

    expect(network.requests).toEqual([
      'rpc 1000-1005',
      'rpc 1-1000',
      'hypersync 1-1001'
    ]);
  });

  it('should only drop logs of an earlier range with range polling', async () => {
    const network = mockNetwork([
      { address: SOURCE.contract, blockNumber: '0x5', topics: [], data: '0x' }
    ]);
    fetchSpy = network.fetchSpy;

    for (const [isRangePolling, count] of [
      [false, 2],
      [true, 1]
    ] as const) {
      const provider = new EvmProvider(createParams(isRangePolling));
      await provider.getCheckpointsRange(1, 10);
      await provider.getCheckpointsRange(1, 10);

      expect(provider['logsCache'].get(5n)).toHaveLength(count);
    }

    // also when the new range is fetched from HyperSync
    const provider = new HyperSyncEvmProvider(createParams(true));
    await provider.getCheckpointsRange(1, 10);
    expect(provider['logsCache'].size).toBe(1);
    await provider.getCheckpointsRange(1, 1001);
    expect(provider['logsCache'].size).toBe(0);
  });

  const BLOCK = { number: '0x5', hash: '0x0b', transactions: [] };
  const createLog = (address: string, blockHash: string, extra = {}) => ({
    address,
    blockNumber: '0x5',
    blockHash,
    logIndex: '0x0',
    transactionHash: '0x01',
    topics: [keccak256(stringToBytes('Event()'))],
    data: '0x',
    ...extra
  });

  it('should fetch the logs by block hash when the preloaded ones are from another block', async () => {
    let byHash = '0x0b';
    const network = mockNetwork(
      request => [
        createLog(SOURCE.contract, request.includes('hash') ? byHash : '0x0a')
      ],
      BLOCK
    );
    fetchSpy = network.fetchSpy;

    // without range polling the logs are used as they are
    const blockByBlock = new EvmProvider(createParams());
    await blockByBlock.getCheckpointsRange(1, 10);
    expect(await blockByBlock.processBlock(5, null)).toBe(6);
    expect(network.requests.splice(0)).toEqual(['rpc 1-10']);

    const provider = new EvmProvider(createParams(true));
    await provider.getCheckpointsRange(1, 10);
    await expect(provider.processBlock(5, null)).rejects.toThrow(
      'logs are from another block'
    );
    expect(await provider.processBlock(5, null)).toBe(6);
    expect(network.requests.splice(0)).toEqual(['rpc 1-10', 'rpc hash 0x0b']);

    // logs by block hash are checked too
    byHash = '0x0a';
    await expect(provider.processBlock(5, null)).rejects.toThrow(
      'logs are from another block'
    );
  });

  it('should fetch the logs of a source added in the block by block hash with range polling', async () => {
    const [OTHER, CHILD] = [2, 3].map(id => ({
      ...SOURCE,
      contract: `${SOURCE.contract.slice(0, -1)}${id}`
    }));
    let byHash = '0x0b';
    const createLogs = (sources: (typeof SOURCE)[], blockHash = '0x0b') =>
      sources.map(({ contract }) => createLog(contract, blockHash));
    const network = mockNetwork(
      request =>
        request === 'rpc 1-10'
          ? createLogs([SOURCE, OTHER])
          : request === 'rpc 5-5'
            ? createLogs([CHILD])
            : createLogs([SOURCE, OTHER, CHILD], byHash),
      BLOCK
    );
    fetchSpy = network.fetchSpy;

    const handle = async (isRangePolling: boolean) => {
      const params = createParams(isRangePolling);
      const sources = [SOURCE, OTHER];
      const handled: string[] = [];
      const provider = new EvmProvider({
        ...params,
        instance: {
          ...params.instance,
          getCurrentSources: () => [...sources]
        } as unknown as Instance,
        writers: {
          fn: async ({ rawEvent }) => {
            handled.push(rawEvent?.address);
            if (sources.length === 2) sources.push(CHILD);
          }
        }
      });

      await provider.getCheckpointsRange(1, 10);
      await provider.processBlock(5, null);

      return { handled, requests: network.requests.splice(0) };
    };

    expect(await handle(false)).toEqual({
      handled: [SOURCE, OTHER, CHILD].map(source => source.contract),
      requests: ['rpc 1-10', 'rpc 5-5']
    });
    expect(await handle(true)).toEqual({
      handled: [SOURCE, OTHER, CHILD].map(source => source.contract),
      requests: ['rpc 1-10', 'rpc hash 0x0b']
    });

    byHash = '0x0a';
    await expect(handle(true)).rejects.toThrow('logs are from another block');
  });

  describe('checkHandledLogs', () => {
    const OTHER = `${SOURCE.contract.slice(0, -1)}2`;
    const handled = createLog(SOURCE.contract, '0x0b');
    let logs: unknown[];

    /** A provider that handled `handled` in block 5 of the range 1 to 10. */
    async function handle(
      isRangePolling = true,
      settledBlock = 0,
      Provider = EvmProvider
    ) {
      logs = [handled];
      fetchSpy = mockNetwork(() => logs, BLOCK).fetchSpy;

      const params = createParams(isRangePolling);
      const provider = new Provider({
        ...params,
        instance: {
          ...params.instance,
          settledBlock,
          getCurrentSources: (block: number) =>
            block >= 5 ? [{ ...SOURCE, start: 5 }] : []
        } as unknown as Instance
      });
      await provider.getCheckpointsRange(1, 10);
      await provider.processBlock(5, null);

      return provider;
    }

    it('should return the first block where the handled logs differ from the chain', async () => {
      for (const [chain, block] of [
        [[handled], null],
        // the same hash in other letter case
        [[createLog(SOURCE.contract, '0x0B')], null],
        // logs no source handles: another contract, another event, a block
        // before the start of the source
        [[handled, createLog(OTHER, '0x0b', { logIndex: '0x1' })], null],
        [
          [
            handled,
            createLog(SOURCE.contract, '0x0b', { logIndex: '0x1', topics: [] })
          ],
          null
        ],
        // a log without a transaction, which is never handled
        [
          [
            handled,
            createLog(SOURCE.contract, '0x0b', {
              logIndex: '0x1',
              transactionHash: null
            })
          ],
          null
        ],
        [
          [handled, createLog(SOURCE.contract, '0x0c', { blockNumber: '0x4' })],
          null
        ],
        // a handled log that the chain does not have
        [[], 5],
        // a handled log that is from a replaced block
        [[createLog(SOURCE.contract, '0x0c')], 5],
        // logs that were not handled
        [[handled, createLog(SOURCE.contract, '0x0b', { logIndex: '0x1' })], 5],
        [
          [
            handled,
            createLog(SOURCE.contract, '0x0d', { blockNumber: '0x7' }),
            createLog(SOURCE.contract, '0x0c', { blockNumber: '0x6' })
          ],
          6
        ]
      ] as const) {
        const provider = await handle();
        logs = [...chain];

        expect(await provider.checkHandledLogs(1, 10, new Set())).toBe(block);
        fetchSpy?.mockRestore();
      }
    });

    it('should leave out the blocks that were rolled back for a difference before', async () => {
      const provider = await handle();
      logs = [
        createLog(SOURCE.contract, '0x0d', { blockNumber: '0x7' }),
        createLog(SOURCE.contract, '0x0c', { blockNumber: '0x6' })
      ];

      expect(await provider.checkHandledLogs(1, 10, new Set([5, 6]))).toBe(7);
    });

    it('should forget the handled logs of checked blocks', async () => {
      const provider = await handle();

      expect(await provider.checkHandledLogs(6, 10, new Set())).toBe(null);
      expect(await provider.checkHandledLogs(1, 10, new Set())).toBe(null);
      // nothing is known about block 5 any more
      expect(await provider.checkHandledLogs(1, 10, new Set())).toBe(5);
    });

    it('should forget the handled logs of blocks that are fetched or handled again', async () => {
      for (const forget of [
        (provider: EvmProvider) => provider.getCheckpointsRange(5, 10),
        (provider: EvmProvider) => provider.processBlock(5, null)
      ]) {
        const provider = await handle();
        expect(provider['handledLogs'].size).toBe(1);
        logs = [];

        await forget(provider);

        expect([...(provider['handledLogs'].get(5) ?? [])]).toEqual([]);
        fetchSpy?.mockRestore();
      }

      // a range above the block leaves it
      const provider = await handle();
      await provider.getCheckpointsRange(6, 10);
      expect(provider['handledLogs'].size).toBe(1);
      fetchSpy?.mockRestore();

      // a long range from HyperSync is a catch-up: nothing is left to check
      const hyperSync = await handle(true, 0, HyperSyncEvmProvider);
      expect(hyperSync['handledLogs'].size).toBe(1);
      await hyperSync.getCheckpointsRange(6, 1006);
      expect(hyperSync['handledLogs'].size).toBe(0);
    });

    it('should only keep the handled logs of blocks that are not settled, with range polling', async () => {
      expect((await handle(true, 4))['handledLogs'].size).toBe(1);
      fetchSpy?.mockRestore();
      expect((await handle(true, 5))['handledLogs'].size).toBe(0);
      fetchSpy?.mockRestore();
      expect((await handle(false))['handledLogs'].size).toBe(0);
    });
  });

  it('should only set a timeout on short range requests with range polling', async () => {
    const network = mockNetwork();
    fetchSpy = network.fetchSpy;
    const timeoutSpy = spyOn(AbortSignal, 'timeout');

    await new EvmProvider(createParams()).getCheckpointsRange(1, 10);
    await new EvmProvider(createParams(true)).getCheckpointsRange(1, 1001);
    expect(timeoutSpy).not.toHaveBeenCalled();

    await new EvmProvider(createParams(true)).getCheckpointsRange(1, 1000);
    expect(timeoutSpy).toHaveBeenCalledWith(30000);
    expect(network.fetchSpy.mock.calls.at(-1)?.[1]?.signal).toBe(
      timeoutSpy.mock.results[0].value
    );

    timeoutSpy.mockRestore();
  });
});
