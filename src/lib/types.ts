import { AddressInfo } from './Address';

// Konfiguasi (ini pake .env aja kali ya?)
export const CONFIG = {
  HEARTBEAT_INTERVAL: 150,    
  ELECTION_TIMEOUT_MIN: 300,  
  ELECTION_TIMEOUT_MAX: 500,  
  RPC_TIMEOUT: 100,           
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
  prevLogIndex: number;                   // Index entry sebelum entries baru
  prevLogTerm: number;                    // Term dari prevLogIndex
  entries: LogEntry[];                    // Entries baru (untuk heartbeat kosong)
  leaderCommit: number;                   // CommitIndex leader
}

export interface AppendEntriesResponse {
  term: number;                           // Term node yang merespons
  success: boolean;                       // True jika follower cocok dengan prevLog
}

export interface RequestVoteRequest {
  term: number;                           // Term candidate
  candidateId: AddressInfo;               // Alamat candidate
  lastLogIndex: number;                   // Index entry terakhir candidate
  lastLogTerm: number;                    // Term entry terakhir candidate
}

export interface RequestVoteResponse {
  term: number;                           // Term node yang merespons
  voteGranted: boolean;                   
}
