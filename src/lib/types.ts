import { AddressInfo } from './Address';

// Konfiguasi (ini pake .env aja kali ya?)
export const CONFIG = {
  HEARTBEAT_INTERVAL: 150,
  ELECTION_TIMEOUT_MIN: 300,
  ELECTION_TIMEOUT_MAX: 500,
  RPC_TIMEOUT: 2000,
  CLIENT_REQUEST_TIMEOUT: 5000,
  LOG_COMPACTION_THRESHOLD: 100,  // Trigger snapshot saat log > 100 entries
  SNAPSHOT_DIR: 'snapshots',       // Directory untuk menyimpan snapshots
  LOG_DIR: 'logs',                 // Directory untuk menyimpan log entries
};

export enum NodeType {
  FOLLOWER = 'FOLLOWER',
  CANDIDATE = 'CANDIDATE',
  LEADER = 'LEADER',
}

export interface LogEntry {
  term: number;                           // Term saat entry dibuat
  index: number;                          // Index dalam log
  command: {
    type: string;
    key?: string;
    value?: string;
    address?: AddressInfo;                // Untuk membership change
    commands?: string[];                  // Untuk transaction 
  };
}

export interface AppendEntriesRequest {
  term: number;                           // Term leader saat ini
  leaderId: AddressInfo;                  // Alamat leader
  publicAddress?: AddressInfo;            // Alamat publik (opsional)
  prevLogIndex: number;                   // Index entry sebelum entries baru
  prevLogTerm: number;                    // Term dari prevLogIndex
  entries: LogEntry[];                    // Entries baru (untuk heartbeat kosong)
  leaderCommit: number;                   // CommitIndex leader
  publicAddressMap?: Record<string, AddressInfo>;  // Mapping internal->public addresses
}

export interface AppendEntriesResponse {
  term: number;                           // Term node yang merespons
  success: boolean;                       // True jika follower cocok dengan prevLog
}

export interface RequestVoteRequest {
  term: number;                           // Term candidate
  candidateId: AddressInfo;               // Alamat candidate
  publicAddress?: AddressInfo;            // Alamat publik candidate
  lastLogIndex: number;                   // Index entry terakhir candidate
  lastLogTerm: number;                    // Term entry terakhir candidate
}

export interface RequestVoteResponse {
  term: number;                           // Term node yang merespons
  voteGranted: boolean;
}

// ===== Log Compaction Interfaces =====

export interface Snapshot {
  lastIncludedIndex: number;              // Index log entry terakhir dalam snapshot
  lastIncludedTerm: number;               // Term dari lastIncludedIndex
  data: Map<string, string>;              // State KVStore saat snapshot dibuat
  clusterAddresses: AddressInfo[];        // Cluster addresses saat snapshot
}

export interface SnapshotMetadata {
  lastIncludedIndex: number;
  lastIncludedTerm: number;
  timestamp: number;                      // Unix timestamp saat snapshot dibuat
  size: number;                           // Ukuran snapshot dalam bytes
}

export interface InstallSnapshotRequest {
  term: number;                           // Term leader saat ini
  leaderId: AddressInfo;                  // Alamat leader
  lastIncludedIndex: number;              // Index log entry terakhir dalam snapshot
  lastIncludedTerm: number;               // Term dari lastIncludedIndex
  data: {                                 // Snapshot data
    kvStore: Record<string, string>;      // KVStore state sebagai plain object
    clusterAddresses: AddressInfo[];      // Cluster addresses
    publicAddressMap?: Record<string, AddressInfo>;  // Mapping internal->public addresses
  };
}

export interface InstallSnapshotResponse {
  term: number;                           // Term node yang merespons
  success: boolean;                       // True jika snapshot berhasil diinstall
}
