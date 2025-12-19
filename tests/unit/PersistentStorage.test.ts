import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import { PersistentStorage } from '../../src/lib/PersistentStorage';
import { CONFIG, LogEntry } from '../../src/lib/types';
import { Address } from '../../src/lib/Address';

describe('PersistentStorage', () => {
  const originalSnapshotDir = CONFIG.SNAPSHOT_DIR;
  const originalLogDir = CONFIG.LOG_DIR;
  let baseDir: string;
  let storage: PersistentStorage;

  beforeEach(() => {
    baseDir = fs.mkdtempSync(path.join(os.tmpdir(), 'raft-storage-'));
    CONFIG.SNAPSHOT_DIR = path.join(baseDir, 'snapshots');
    CONFIG.LOG_DIR = path.join(baseDir, 'logs');
    storage = new PersistentStorage(new Address('127.0.0.1', 6000).toJSON());
  });

  afterEach(() => {
    if (fs.existsSync(baseDir)) {
      fs.rmSync(baseDir, { recursive: true, force: true });
    }
  });

  afterAll(() => {
    CONFIG.SNAPSHOT_DIR = originalSnapshotDir;
    CONFIG.LOG_DIR = originalLogDir;
  });

  it('persists and loads raft state (term/votedFor/commitIndex)', () => {
    const votedFor = new Address('127.0.0.1', 7000).toJSON();

    storage.saveRaftState({ currentTerm: 5, votedFor, commitIndex: 7 });

    const loaded = storage.loadRaftState();
    expect(loaded).not.toBeNull();
    expect(loaded?.currentTerm).toBe(5);
    expect(loaded?.votedFor).toEqual(votedFor);
    expect(loaded?.commitIndex).toBe(7);
  });

  it('saves snapshots and returns the latest snapshot data', () => {
    const snapshotA = {
      lastIncludedIndex: 10,
      lastIncludedTerm: 2,
      data: new Map([['alpha', 'beta']]),
      clusterAddresses: [new Address('127.0.0.1', 5001).toJSON()],
    };

    const snapshotB = {
      lastIncludedIndex: 20,
      lastIncludedTerm: 3,
      data: new Map([['gamma', 'delta']]),
      clusterAddresses: [new Address('127.0.0.1', 5002).toJSON()],
    };

    storage.saveSnapshot(snapshotA);
    storage.saveSnapshot(snapshotB);

    const files = fs.readdirSync(CONFIG.SNAPSHOT_DIR);
    expect(files).toHaveLength(1); // snapshotA should be cleaned up

    const loaded = storage.loadLatestSnapshot();
    expect(loaded?.lastIncludedIndex).toBe(20);
    expect(loaded?.data.get('gamma')).toBe('delta');
    expect(loaded?.clusterAddresses[0].port).toBe(5002);
  });

  it('saves and loads log entries', () => {
    const log: LogEntry[] = [
      { term: 1, index: 1, command: { type: 'set', key: 'x', value: '1' } },
      { term: 1, index: 2, command: { type: 'append', key: 'x', value: '2' } },
    ];

    storage.saveLog(log);

    const loaded = storage.loadLog();
    expect(loaded).toHaveLength(2);
    expect(loaded[0].command.key).toBe('x');
    expect(loaded[1].command.value).toBe('2');
  });

  it('handles malformed log file gracefully', () => {
    const filename = path.join(CONFIG.LOG_DIR, '127.0.0.1_6000_log.json');
    fs.writeFileSync(filename, '{not-json');
    const loaded = storage.loadLog();
    expect(loaded).toEqual([]);
  });

  it('exposes helper flags for persisted data', () => {
    expect(storage.hasPersistedData()).toBe(false);
    storage.saveLog([{ term: 1, index: 1, command: { type: 'noop' } }]);
    expect(storage.hasLog()).toBe(true);
    expect(storage.hasPersistedData()).toBe(true);
    storage.deleteLog();
    expect(storage.hasLog()).toBe(false);
    expect(storage.hasPersistedData()).toBe(false);
  });

  it('cleanAll removes snapshots, logs, and state files', () => {
    storage.saveSnapshot({
      lastIncludedIndex: 5,
      lastIncludedTerm: 1,
      data: new Map([['k', 'v']]),
      clusterAddresses: [],
    });
    storage.saveLog([{ term: 1, index: 1, command: { type: 'noop' } }]);
    storage.saveRaftState({ currentTerm: 1, votedFor: null, commitIndex: 0 });

    expect(fs.existsSync(CONFIG.SNAPSHOT_DIR)).toBe(true);
    expect(fs.existsSync(CONFIG.LOG_DIR)).toBe(true);

    storage.cleanAll();

    const snapshotFiles = fs.existsSync(CONFIG.SNAPSHOT_DIR)
      ? fs.readdirSync(CONFIG.SNAPSHOT_DIR)
      : [];
    const logFiles = fs.existsSync(CONFIG.LOG_DIR)
      ? fs.readdirSync(CONFIG.LOG_DIR)
      : [];

    expect(snapshotFiles).toHaveLength(0);
    expect(logFiles).toHaveLength(0);
  });
});
