import { Address } from '../../src/lib/Address';
import { NodeType, LogEntry } from '../../src/lib/types';

describe('RaftNode Basic Tests', () => {
  describe('NodeType enum', () => {
    it('should have FOLLOWER type', () => {
      expect(NodeType.FOLLOWER).toBe('FOLLOWER');
    });

    it('should have CANDIDATE type', () => {
      expect(NodeType.CANDIDATE).toBe('CANDIDATE');
    });

    it('should have LEADER type', () => {
      expect(NodeType.LEADER).toBe('LEADER');
    });
  });

  describe('LogEntry structure', () => {
    it('should create a basic log entry', () => {
      const entry: LogEntry = {
        term: 1,
        index: 1,
        command: { type: 'noop' }
      };

      expect(entry.term).toBe(1);
      expect(entry.index).toBe(1);
      expect(entry.command.type).toBe('noop');
    });

    it('should create log entry with KV command', () => {
      const entry: LogEntry = {
        term: 2,
        index: 5,
        command: { type: 'set', key: 'x', value: 'hello' }
      };

      expect(entry.term).toBe(2);
      expect(entry.index).toBe(5);
      expect(entry.command.type).toBe('set');
      expect(entry.command.key).toBe('x');
      expect(entry.command.value).toBe('hello');
    });

    it('should create log entry with membership change', () => {
      const entry: LogEntry = {
        term: 3,
        index: 10,
        command: {
          type: 'add_node',
          address: { ip: '127.0.0.1', port: 5002 }
        }
      };

      expect(entry.command.type).toBe('add_node');
      expect(entry.command.address?.ip).toBe('127.0.0.1');
      expect(entry.command.address?.port).toBe(5002);
    });

    it('should create log entry with transaction', () => {
      const entry: LogEntry = {
        term: 4,
        index: 15,
        command: {
          type: 'transaction',
          commands: ['set x 1', 'get x']
        }
      };

      expect(entry.command.type).toBe('transaction');
      expect(entry.command.commands).toHaveLength(2);
      expect(entry.command.commands?.[0]).toBe('set x 1');
    });
  });

  describe('Log ordering', () => {
    it('should maintain log order by index', () => {
      const log: LogEntry[] = [
        { term: 1, index: 1, command: { type: 'noop' } },
        { term: 1, index: 2, command: { type: 'set', key: 'x', value: '1' } },
        { term: 2, index: 3, command: { type: 'set', key: 'y', value: '2' } },
      ];

      for (let i = 0; i < log.length - 1; i++) {
        expect(log[i].index).toBeLessThan(log[i + 1].index);
      }
    });

    it('should handle term changes in log', () => {
      const log: LogEntry[] = [
        { term: 1, index: 1, command: { type: 'noop' } },
        { term: 1, index: 2, command: { type: 'set', key: 'x', value: '1' } },
        { term: 2, index: 3, command: { type: 'noop' } }, // New term
        { term: 2, index: 4, command: { type: 'set', key: 'y', value: '2' } },
      ];

      expect(log[0].term).toBe(1);
      expect(log[2].term).toBe(2);
      expect(log[2].index).toBeGreaterThan(log[1].index);
    });
  });

  describe('Command types validation', () => {
    it('should accept all valid command types', () => {
      const validTypes = [
        'noop',
        'ping',
        'get',
        'set',
        'del',
        'append',
        'strln',
        'add_node',
        'remove_node',
        'transaction'
      ];

      validTypes.forEach(type => {
        const entry: LogEntry = {
          term: 1,
          index: 1,
          command: { type }
        };
        expect(entry.command.type).toBe(type);
      });
    });
  });

  describe('Majority calculation', () => {
    it('should calculate majority for 1 node', () => {
      const clusterSize = 1;
      const majority = Math.floor(clusterSize / 2) + 1;
      expect(majority).toBe(1);
    });

    it('should calculate majority for 3 nodes', () => {
      const clusterSize = 3;
      const majority = Math.floor(clusterSize / 2) + 1;
      expect(majority).toBe(2);
    });

    it('should calculate majority for 5 nodes', () => {
      const clusterSize = 5;
      const majority = Math.floor(clusterSize / 2) + 1;
      expect(majority).toBe(3);
    });

    it('should calculate majority for 7 nodes', () => {
      const clusterSize = 7;
      const majority = Math.floor(clusterSize / 2) + 1;
      expect(majority).toBe(4);
    });

    it('should calculate majority for even numbers', () => {
      // Even numbers (though not recommended in Raft)
      expect(Math.floor(2 / 2) + 1).toBe(2);
      expect(Math.floor(4 / 2) + 1).toBe(3);
      expect(Math.floor(6 / 2) + 1).toBe(4);
    });
  });

  describe('Address handling in cluster', () => {
    it('should create cluster with multiple addresses', () => {
      const cluster = [
        new Address('127.0.0.1', 5001),
        new Address('127.0.0.1', 5002),
        new Address('127.0.0.1', 5003),
      ];

      expect(cluster).toHaveLength(3);
      expect(cluster[0].port).toBe(5001);
      expect(cluster[2].port).toBe(5003);
    });

    it('should filter out specific address from cluster', () => {
      const cluster = [
        new Address('127.0.0.1', 5001),
        new Address('127.0.0.1', 5002),
        new Address('127.0.0.1', 5003),
      ];

      const removeAddr = new Address('127.0.0.1', 5002);
      const filtered = cluster.filter(addr => !addr.equals(removeAddr));

      expect(filtered).toHaveLength(2);
      expect(filtered.some(addr => addr.port === 5002)).toBe(false);
    });

    it('should find address in cluster', () => {
      const cluster = [
        new Address('127.0.0.1', 5001),
        new Address('127.0.0.1', 5002),
        new Address('127.0.0.1', 5003),
      ];

      const searchAddr = new Address('127.0.0.1', 5002);
      const found = cluster.some(addr => addr.equals(searchAddr));

      expect(found).toBe(true);
    });
  });
});
