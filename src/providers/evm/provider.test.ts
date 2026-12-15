import { createServer, Server } from 'http';
import { afterEach, describe, expect, it, spyOn } from 'bun:test';
import { InvalidParamsRpcError } from 'viem';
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

  /** Answers every logs request with `logs` and records what was asked. */
  function mockNetwork(logs: unknown[] = []) {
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
        const [{ fromBlock, toBlock }] = body.params;
        requests.push(`rpc ${Number(fromBlock)}-${Number(toBlock)}`);
      }

      return Response.json({
        jsonrpc: '2.0',
        id: body.id,
        result: body.method === 'eth_chainId' ? '0x1' : logs
      });
    }) as unknown as typeof fetch);

    return { requests, fetchSpy };
  }

  function createParams(isRangePolling = false) {
    return {
      instance: {
        config: { network_node_url: RPC_URL },
        isRangePolling,
        getCurrentSources: () => [SOURCE]
      } as unknown as Instance,
      log: createLogger({ level: 'silent' }),
      writers: {},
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

    timeoutSpy.mockRestore();
  });
});
