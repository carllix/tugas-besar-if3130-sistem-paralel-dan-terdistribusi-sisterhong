import path from 'path';
import { spawn, ChildProcess } from 'child_process';
import { Address, AddressInfo } from '../../src/lib/Address';
import { RpcClient } from '../../src/lib/RpcClient';
import { LogEntry } from '../../src/lib/types';

const RUN_REAL_CLUSTER = process.env.RUN_REAL_CLUSTER === '1';
const describeIf = RUN_REAL_CLUSTER ? describe : describe.skip;

const sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));

async function waitFor(predicate: () => Promise<boolean>, timeout = 20000, interval = 200): Promise<void> {
  const start = Date.now();
  while (Date.now() - start < timeout) {
    if (await predicate()) {
      return;
    }
    await sleep(interval);
  }
  throw new Error('Timed out waiting for condition');
}

interface NodeProcess {
  address: Address;
  child: ChildProcess;
}

describeIf('Real Raft cluster via spawned processes', () => {
  jest.setTimeout(60000);

  const rootDir = path.resolve(__dirname, '../../');
  const rpc = new RpcClient();
  const processes: NodeProcess[] = [];
  const basePort = 6400;

  const maybePipeOutput = process.env.DEBUG_REAL_CLUSTER === '1';

  const removeProcess = (node: NodeProcess): void => {
    const idx = processes.indexOf(node);
    if (idx >= 0) {
      processes.splice(idx, 1);
    }
  };

  async function startNode(index: number, contact?: Address): Promise<NodeProcess> {
    const port = basePort + index;
    const args = [
      '-r',
      'ts-node/register',
      'src/server.ts',
      '--ip',
      '127.0.0.1',
      '--port',
      port.toString(),
    ];

    if (contact) {
      args.push('--contact', `${contact.ip}:${contact.port}`);
    }

    const child = spawn('node', args, {
      cwd: rootDir,
      env: { ...process.env },
      stdio: maybePipeOutput ? 'inherit' : 'pipe',
    });

    const node: NodeProcess = { address: new Address('127.0.0.1', port), child };
    processes.push(node);

    if (!maybePipeOutput) {
      if (child.stdout) {
        child.stdout.on('data', () => {
          /* drain buffer silently to prevent backpressure */
        });
      }
      if (child.stderr) {
        child.stderr.on('data', () => {
          /* drain buffer silently */
        });
      }
    }

    await waitFor(async () => {
      try {
        await rpc.send(node.address, 'request_cluster', {});
        return true;
      } catch {
        return false;
      }
    }, 20000);

    return node;
  }

  async function stopNode(node: NodeProcess | undefined): Promise<void> {
    if (!node || node.child.killed) return;

    await new Promise<void>((resolve) => {
      const timeout = setTimeout(() => {
        if (!node.child.killed) {
          node.child.kill('SIGKILL');
        }
      }, 2000);

      node.child.once('exit', () => {
        clearTimeout(timeout);
        resolve();
      });

      node.child.kill('SIGINT');
    });
  }

  afterEach(async () => {
    while (processes.length > 0) {
      await stopNode(processes.pop());
    }
  });

  async function waitForClusterSize(leader: Address, size: number): Promise<void> {
    await waitFor(async () => {
      try {
        const response = await rpc.send<{
          success: boolean;
          clusterAddresses?: AddressInfo[];
        }>(leader, 'request_cluster', {});
        return Boolean(response.success && response.clusterAddresses && response.clusterAddresses.length >= size);
      } catch {
        return false;
      }
    }, 20000);
  }

  const executeCommand = async (target: Address, command: string) =>
    rpc.send<{
      success: boolean;
      result?: string;
      error?: string;
      leaderAddress?: AddressInfo;
    }>(target, 'execute', { command });

  it('replicates state and elects a new leader when the original one dies', async () => {
    const leader = await startNode(1);
    await waitForClusterSize(leader.address, 1);

    const followerA = await startNode(2, leader.address);
    await waitForClusterSize(leader.address, 2);

    const followerB = await startNode(3, leader.address);
    await waitForClusterSize(leader.address, 3);

    const setResponse = await executeCommand(leader.address, 'set integration real-process');
    expect(setResponse.success).toBe(true);

    await waitFor(async () => {
      try {
        const logResponse = await rpc.send<{
          success: boolean;
          log?: LogEntry[];
        }>(leader.address, 'request_log', {});
        return Boolean(
          logResponse.success &&
          logResponse.log?.some(entry =>
            entry.command.type === 'set' &&
            entry.command.key === 'integration' &&
            entry.command.value === 'real-process'
          )
        );
      } catch {
        return false;
      }
    }, 20000);

    await stopNode(leader);
    removeProcess(leader);

    let newLeader: NodeProcess | null = null;
    await waitFor(async () => {
      for (const candidate of [followerA, followerB]) {
        try {
          const response = await rpc.send<{
            success: boolean;
            leaderAddress?: AddressInfo;
          }>(candidate.address, 'request_cluster', {});
          if (response.success) {
            newLeader = candidate;
            return true;
          }
        } catch {
          // ignore connection issues while the node is still restarting elections
        }
      }
      return false;
    }, 20000);

    expect(newLeader).not.toBeNull();

    const getResponse = await executeCommand(newLeader!.address, 'get integration');
    expect(getResponse.success).toBe(true);
    expect(getResponse.result).toBe('real-process');
  });
});
