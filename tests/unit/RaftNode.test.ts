import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import { Address } from '../../src/lib/Address';
import { RaftNode } from '../../src/lib/RaftNode';
import { CONFIG, NodeType, InstallSnapshotRequest } from '../../src/lib/types';

const mockSend = jest.fn();
let mockTerm = 1;

jest.mock('../../src/lib/RpcClient', () => {
  return {
    RpcClient: jest.fn().mockImplementation(() => ({
      send: mockSend,
    })),
  };
});

const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), 'raft-node-test-'));
const snapshotDir = path.join(tmpRoot, 'snapshots');
const logDir = path.join(tmpRoot, 'logs');
const originalThreshold = CONFIG.LOG_COMPACTION_THRESHOLD;

beforeAll(() => {
  if (!fs.existsSync(snapshotDir)) fs.mkdirSync(snapshotDir, { recursive: true });
  if (!fs.existsSync(logDir)) fs.mkdirSync(logDir, { recursive: true });
  CONFIG.SNAPSHOT_DIR = snapshotDir;
  CONFIG.LOG_DIR = logDir;
});

afterAll(() => {
  fs.rmSync(tmpRoot, { recursive: true, force: true });
  CONFIG.LOG_COMPACTION_THRESHOLD = originalThreshold;
});

beforeEach(() => {
  mockSend.mockReset();
  mockTerm = 1;
  mockSend.mockImplementation(async (_addr, rpcName) => {
    if (rpcName === 'append_entries') {
      return { term: mockTerm, success: true };
    }
    if (rpcName === 'request_vote') {
      return { term: mockTerm, voteGranted: true };
    }
    if (rpcName === 'install_snapshot') {
      return { term: mockTerm, success: true };
    }
    return {};
  });
});

describe('RaftNode behaviour', () => {
const createLeader = (): RaftNode => {
  const node = new RaftNode(new Address('127.0.0.1', 6001));
  (node as any).clusterAddresses = [new Address('127.0.0.1', 6001), new Address('127.0.0.1', 6002)];
  (node as any).currentTerm = mockTerm;
  (node as any).becomeLeader();
    return node;
  };

  it('commits write command after majority ACK and updates state machine', async () => {
    const node = createLeader();
    try {
      const result = await (node as any).handleExecute({ command: 'set foo bar' });

      expect(result.success).toBe(true);
      expect(result.result).toBe('OK');
      expect((node as any).app.get('foo')).toBe('bar');
      expect((node as any).commitIndex).toBeGreaterThan(1);
    } finally {
      await node.stop();
    }
  });

  it('redirects follower clients with leader address', async () => {
    const node = new RaftNode(new Address('127.0.0.1', 6101));
    try {
      (node as any).nodeType = NodeType.FOLLOWER;
      const leader = new Address('10.0.0.2', 7000);
      (node as any).leaderAddress = leader;

      const response = await (node as any).handleExecute({ command: 'set x y' });

      expect(response.success).toBe(false);
      expect(response.error).toBe('Bukan leader');
      expect(response.leaderAddress).toEqual(leader.toJSON());
    } finally {
      await node.stop();
    }
  });

  it('applies membership add node entries and replicates metadata', async () => {
    const node = createLeader();
    try {
      const newMember = new Address('127.0.0.1', 6005);
      const result = await (node as any).handleApplyMembership({ address: newMember.toJSON() });

      expect(result.success).toBe(true);
      const cluster = (node as any).clusterAddresses as Address[];
      expect(cluster.some(addr => addr.equals(newMember))).toBe(true);
      expect(mockSend).toHaveBeenCalledWith(expect.objectContaining({ ip: '127.0.0.1', port: 6002 }), 'append_entries', expect.anything());
    } finally {
      await node.stop();
    }
  });

  it('serves read-only requests immediately without adding new log entries', async () => {
    const node = createLeader();
    try {
      const initialLogLength = (node as any).log.length;
      const result = await (node as any).handleExecute({ command: 'ping' });
      expect(result.success).toBe(true);
      expect(result.result).toBe('PONG');
      expect((node as any).log.length).toBe(initialLogLength);
    } finally {
      await node.stop();
    }
  });

  it('removes follower membership and updates cluster state', async () => {
    const node = createLeader();
    try {
      const removeAddr = new Address('127.0.0.1', 6002);

      const response = await (node as any).handleRemoveMember({ address: removeAddr.toJSON() });

      expect(response.success).toBe(true);
      const cluster = (node as any).clusterAddresses as Address[];
      expect(cluster.some(addr => addr.equals(removeAddr))).toBe(false);
    } finally {
      await node.stop();
    }
  });

  it('creates snapshots automatically after threshold and truncates log', async () => {
    CONFIG.LOG_COMPACTION_THRESHOLD = 1;
    const node = new RaftNode(new Address('127.0.0.1', 6301));
    try {
      jest.useFakeTimers();
      (node as any).clusterAddresses = [new Address('127.0.0.1', 6301)];
      (node as any).currentTerm = mockTerm;
      (node as any).nodeType = NodeType.LEADER;
      await (node as any).handleExecute({ command: 'set snap test' });
      jest.runOnlyPendingTimers();
      const storage = (node as any).storage;
      const metadata = storage.getSnapshotMetadata();
      expect(metadata).not.toBeNull();
      expect(metadata?.lastIncludedIndex).toBeGreaterThan(0);
      expect((node as any).log.length).toBe(0);
    } finally {
      await node.stop();
      CONFIG.LOG_COMPACTION_THRESHOLD = originalThreshold;
      jest.useRealTimers();
    }
  });

  it('installs snapshot from leader and updates state machine', async () => {
    const node = new RaftNode(new Address('127.0.0.1', 6401));
    try {
      const req: InstallSnapshotRequest = {
        term: 5,
        leaderId: new Address('10.0.0.5', 7001).toJSON(),
        lastIncludedIndex: 12,
        lastIncludedTerm: 3,
        data: {
          kvStore: { hello: 'world' },
          clusterAddresses: [new Address('10.0.0.5', 7001).toJSON()],
        },
      };

      const response = await (node as any).handleInstallSnapshot(req);

      expect(response.success).toBe(true);
      expect((node as any).lastIncludedIndex).toBe(12);
      expect((node as any).commitIndex).toBe(12);
      expect((node as any).app.get('hello')).toBe('world');
      expect(((node as any).clusterAddresses as Address[])[0].equals(new Address('10.0.0.5', 7001))).toBe(true);
    } finally {
      await node.stop();
    }
  });

  it('rejects pending client command when higher term is observed', async () => {
    const node = createLeader();
    try {
      mockSend.mockImplementation(async () => {
        mockTerm += 1;
        return { term: mockTerm, success: false };
      });

      const result = await (node as any).handleExecute({ command: 'set fail over' });
      expect(result.success).toBe(false);
      expect(result.error).toContain('Leadership changed');
    } finally {
      await node.stop();
    }
  });
});
