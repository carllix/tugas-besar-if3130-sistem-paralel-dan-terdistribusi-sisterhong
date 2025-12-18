import { Address } from '../../src/lib/Address';
import { RaftNode } from '../../src/lib/RaftNode';
import { NodeType } from '../../src/lib/types';

jest.setTimeout(10000);

const sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));
const waitFor = async (predicate: () => boolean, timeout = 3000) => {
  const start = Date.now();
  while (Date.now() - start < timeout) {
    if (predicate()) return;
    await sleep(50);
  }
  throw new Error('timeout waiting for condition');
};

class InMemoryNetwork {
  private nodes = new Map<string, RaftNode>();

  register(node: RaftNode) {
    this.nodes.set(node.getAddress().toString(), node);
  }

  unregister(node: RaftNode) {
    this.nodes.delete(node.getAddress().toString());
  }

  createClient() {
    return {
      send: async (addr: Address, method: string, params?: unknown) => {
        const target = this.nodes.get(addr.toString());
        if (!target) {
          return Promise.reject(new Error(`Node ${addr.toString()} offline`));
        }
        return await (target as any).handleRpc(method, params);
      },
    };
  }
}

describe('In-memory Raft cluster cooperation', () => {
  const createdNodes: RaftNode[] = [];
  const network = new InMemoryNetwork();
  let portCounter = 10000;

  const createNode = (): RaftNode => {
    const port = portCounter++;
    const node = new RaftNode(new Address('127.0.0.1', port));
    network.register(node);
    (node as any).rpcClient = network.createClient();
    createdNodes.push(node);
    return node;
  };

  const configureCluster = (nodes: RaftNode[]) => {
    const addresses = nodes.map(n => n.getAddress());
    for (const node of nodes) {
      (node as any).clusterAddresses = addresses.map(addr => new Address(addr.ip, addr.port));
    }
  };

  afterEach(async () => {
    while (createdNodes.length > 0) {
      const node = createdNodes.pop();
      if (node) {
        network.unregister(node);
        await node.stop();
      }
    }
  });

  it('replicates commands across three nodes', async () => {
    const leader = createNode();
    const followerA = createNode();
    const followerB = createNode();
    configureCluster([leader, followerA, followerB]);

    (leader as any).becomeLeader();
    followerA['leaderAddress'] = leader.getAddress();
    followerB['leaderAddress'] = leader.getAddress();

    const response = await (leader as any).handleExecute({ command: 'set foo integration' });
    expect(response.success).toBe(true);

    await waitFor(() => {
      return [leader, followerA, followerB].every(node => (node as any).app.get('foo') === 'integration');
    });
  });

  it('continues serving after leader replacement', async () => {
    const leader = createNode();
    const followerA = createNode();
    const followerB = createNode();
    configureCluster([leader, followerA, followerB]);

    (leader as any).becomeLeader();
    followerA['leaderAddress'] = leader.getAddress();
    followerB['leaderAddress'] = leader.getAddress();

    await (leader as any).handleExecute({ command: 'set key initial' });
    await waitFor(() => [leader, followerA, followerB].every(node => (node as any).app.get('key') === 'initial'));

    network.unregister(leader);
    await leader.stop();

    (followerA as any).becomeLeader();
    const response = await (followerA as any).handleExecute({ command: 'set key failover' });
    expect(response.success).toBe(true);

    await waitFor(() => [followerA, followerB].every(node => (node as any).app.get('key') === 'failover'));
    expect(followerA.getNodeType()).toBe(NodeType.LEADER);
  });
});
