import * as fs from 'fs';
import * as path from 'path';
import { LogEntry, Snapshot, SnapshotMetadata, CONFIG } from './types';
import { AddressInfo } from './Address';

/**
 * PersistentStorage - Handles reading and writing snapshots and logs to disk
 *
 * File Structure:
 * - snapshots/{ip}_{port}_snapshot_{index}.json - Snapshot files
 * - logs/{ip}_{port}_log.json - Log entries file
 * - logs/{ip}_{port}_state.json - Term/VotedFor metadata
 */
export class PersistentStorage {
  private nodeId: string;
  private snapshotDir: string;
  private logDir: string;
  private stateFile: string;

  constructor(address: AddressInfo) {
    this.nodeId = `${address.ip}_${address.port}`;
    this.snapshotDir = CONFIG.SNAPSHOT_DIR;
    this.logDir = CONFIG.LOG_DIR;
    this.stateFile = path.join(this.logDir, `${this.nodeId}_state.json`);

    // Ensure directories exist
    this.ensureDirectories();
  }

  private ensureDirectories(): void {
    if (!fs.existsSync(this.snapshotDir)) {
      fs.mkdirSync(this.snapshotDir, { recursive: true });
    }
    if (!fs.existsSync(this.logDir)) {
      fs.mkdirSync(this.logDir, { recursive: true });
    }
  }

  // ===== Snapshot Operations =====

  /**
   * Save snapshot to disk
   */
  saveSnapshot(snapshot: Snapshot): void {
    const filename = this.getSnapshotFilename(snapshot.lastIncludedIndex);
    const filepath = path.join(this.snapshotDir, filename);

    // Convert Map to plain object for serialization
    const dataObj: Record<string, string> = {};
    snapshot.data.forEach((value, key) => {
      dataObj[key] = value;
    });

    const snapshotData = {
      lastIncludedIndex: snapshot.lastIncludedIndex,
      lastIncludedTerm: snapshot.lastIncludedTerm,
      data: dataObj,
      clusterAddresses: snapshot.clusterAddresses,
      timestamp: Date.now(),
    };

    fs.writeFileSync(filepath, JSON.stringify(snapshotData, null, 2), 'utf-8');

    // Clean up old snapshots
    this.cleanOldSnapshots(snapshot.lastIncludedIndex);
  }

  /**
   * Load the latest snapshot from disk
   */
  loadLatestSnapshot(): Snapshot | null {
    const snapshots = this.listSnapshots();

    if (snapshots.length === 0) {
      return null;
    }

    // Get the latest snapshot (highest index)
    const latestSnapshot = snapshots[snapshots.length - 1];
    const filepath = path.join(this.snapshotDir, latestSnapshot.filename);

    try {
      const content = fs.readFileSync(filepath, 'utf-8');
      const parsed = JSON.parse(content);

      // Convert plain object back to Map
      const dataMap = new Map<string, string>();
      Object.entries(parsed.data).forEach(([key, value]) => {
        dataMap.set(key, value as string);
      });

      return {
        lastIncludedIndex: parsed.lastIncludedIndex,
        lastIncludedTerm: parsed.lastIncludedTerm,
        data: dataMap,
        clusterAddresses: parsed.clusterAddresses,
      };
    } catch (error) {
      console.error(`Failed to load snapshot from ${filepath}:`, error);
      return null;
    }
  }

  /**
   * List all snapshots for this node, sorted by index
   */
  private listSnapshots(): Array<{ filename: string; index: number }> {
    if (!fs.existsSync(this.snapshotDir)) {
      return [];
    }

    const files = fs.readdirSync(this.snapshotDir);
    const snapshots: Array<{ filename: string; index: number }> = [];

    const pattern = new RegExp(`^${this.nodeId}_snapshot_(\\d+)\\.json$`);

    for (const file of files) {
      const match = file.match(pattern);
      if (match) {
        snapshots.push({
          filename: file,
          index: parseInt(match[1], 10),
        });
      }
    }

    // Sort by index ascending
    return snapshots.sort((a, b) => a.index - b.index);
  }

  /**
   * Delete snapshots older than the given index
   */
  private cleanOldSnapshots(currentIndex: number): void {
    const snapshots = this.listSnapshots();

    for (const snapshot of snapshots) {
      if (snapshot.index < currentIndex) {
        const filepath = path.join(this.snapshotDir, snapshot.filename);
        try {
          fs.unlinkSync(filepath);
        } catch (error) {
          console.error(`Failed to delete old snapshot ${filepath}:`, error);
        }
      }
    }
  }

  /**
   * Get snapshot metadata without loading full snapshot
   */
  getSnapshotMetadata(): SnapshotMetadata | null {
    const snapshots = this.listSnapshots();

    if (snapshots.length === 0) {
      return null;
    }

    const latest = snapshots[snapshots.length - 1];
    const filepath = path.join(this.snapshotDir, latest.filename);

    try {
      const stats = fs.statSync(filepath);
      const content = fs.readFileSync(filepath, 'utf-8');
      const parsed = JSON.parse(content);

      return {
        lastIncludedIndex: parsed.lastIncludedIndex,
        lastIncludedTerm: parsed.lastIncludedTerm,
        timestamp: parsed.timestamp,
        size: stats.size,
      };
    } catch (error) {
      console.error(`Failed to read snapshot metadata:`, error);
      return null;
    }
  }

  private getSnapshotFilename(index: number): string {
    return `${this.nodeId}_snapshot_${index}.json`;
  }

  // ===== Log Operations =====

  /**
   * Save log entries to disk
   */
  saveLog(log: LogEntry[]): void {
    const filename = `${this.nodeId}_log.json`;
    const filepath = path.join(this.logDir, filename);

    const logData = {
      entries: log,
      timestamp: Date.now(),
    };

    fs.writeFileSync(filepath, JSON.stringify(logData, null, 2), 'utf-8');
  }

  /**
   * Load log entries from disk
   */
  loadLog(): LogEntry[] {
    const filename = `${this.nodeId}_log.json`;
    const filepath = path.join(this.logDir, filename);

    if (!fs.existsSync(filepath)) {
      return [];
    }

    try {
      const content = fs.readFileSync(filepath, 'utf-8');
      const parsed = JSON.parse(content);
      return parsed.entries || [];
    } catch (error) {
      console.error(`Failed to load log from ${filepath}:`, error);
      return [];
    }
  }

  /**
   * Delete log file (for cleanup)
   */
  deleteLog(): void {
    const filename = `${this.nodeId}_log.json`;
    const filepath = path.join(this.logDir, filename);

    if (fs.existsSync(filepath)) {
      try {
        fs.unlinkSync(filepath);
      } catch (error) {
        console.error(`Failed to delete log file ${filepath}:`, error);
      }
    }
  }

  // ===== Utility Methods =====

  /**
   * Check if any persisted data exists for this node
   */
  hasPersistedData(): boolean {
    return this.hasSnapshot() || this.hasLog();
  }

  /**
   * Check if snapshot exists
   */
  hasSnapshot(): boolean {
    return this.listSnapshots().length > 0;
  }

  /**
   * Check if log exists
   */
  hasLog(): boolean {
    const filename = `${this.nodeId}_log.json`;
    const filepath = path.join(this.logDir, filename);
    return fs.existsSync(filepath);
  }

  // ===== State Operations =====

  saveRaftState(state: { currentTerm: number; votedFor: AddressInfo | null; commitIndex: number }): void {
    const data = {
      currentTerm: state.currentTerm,
      votedFor: state.votedFor,
      commitIndex: state.commitIndex,
      timestamp: Date.now(),
    };

    fs.writeFileSync(this.stateFile, JSON.stringify(data, null, 2), 'utf-8');
  }

  loadRaftState(): { currentTerm: number; votedFor: AddressInfo | null; commitIndex: number } | null {
    if (!fs.existsSync(this.stateFile)) {
      return null;
    }

    try {
      const content = fs.readFileSync(this.stateFile, 'utf-8');
      const parsed = JSON.parse(content);
      return {
        currentTerm: typeof parsed.currentTerm === 'number' ? parsed.currentTerm : 0,
        votedFor: parsed.votedFor ?? null,
        commitIndex: typeof parsed.commitIndex === 'number' ? parsed.commitIndex : 0,
      };
    } catch (error) {
      console.error(`Failed to load raft state from ${this.stateFile}:`, error);
      return null;
    }
  }

  /**
   * Clean all persisted data for this node (for testing)
   */
  cleanAll(): void {
    // Clean snapshots
    const snapshots = this.listSnapshots();
    for (const snapshot of snapshots) {
      const filepath = path.join(this.snapshotDir, snapshot.filename);
      try {
        fs.unlinkSync(filepath);
      } catch (error) {
        console.error(`Failed to delete snapshot ${filepath}:`, error);
      }
    }

    // Clean log
    this.deleteLog();

    if (fs.existsSync(this.stateFile)) {
      try {
        fs.unlinkSync(this.stateFile);
      } catch (error) {
        console.error(`Failed to delete state file ${this.stateFile}:`, error);
      }
    }
  }
}
