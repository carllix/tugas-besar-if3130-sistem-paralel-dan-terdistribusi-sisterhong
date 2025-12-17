import * as http from 'http';
import { Address, AddressInfo } from './Address';
import { KVStore, parseCommand, executeCommand } from './KVStore';
import {
  CONFIG,
  NodeType,
  LogEntry,
  AppendEntriesRequest,
  AppendEntriesResponse,
  RequestVoteRequest,
  RequestVoteResponse,
} from './types';
import { Logger } from './Logger';
import { RpcClient } from './RpcClient';

export class RaftNode {
  private address: Address;
  private nodeType: NodeType = NodeType.FOLLOWER;
  private logger: Logger;

  private currentTerm = 0;
  private votedFor: AddressInfo | null = null;
  private log: LogEntry[] = [];

  private commitIndex = 0;
  private lastApplied = 0;

  private nextIndex: Map<string, number> = new Map();
  private matchIndex: Map<string, number> = new Map();

  private clusterAddresses: Address[] = [];
  private leaderAddress: Address | null = null;

  private votesReceived = 0;
  private electionTimer: NodeJS.Timeout | null = null;
  private heartbeatTimer: NodeJS.Timeout | null = null;

  private server: http.Server | null = null;
  private rpcClient = new RpcClient();

  private app = new KVStore();


  constructor(address: Address, private contactAddress?: Address) {
    this.address = address;
    this.logger = new Logger(address, NodeType.FOLLOWER);
    this.clusterAddresses.push(address);
  }

  async start(): Promise<void> {
    await this.startServer();

    if (this.contactAddress) {
      await this.joinCluster();
    } else {
      this.becomeLeader();
    }

    this.logger.info('Node started');
  }

  async stop(): Promise<void> {
    this.stopTimers();
    if (this.server) {
      await new Promise<void>(resolve => this.server!.close(() => resolve()));
    }
    this.logger.info('Node stopped');
  }

  private async startServer(): Promise<void> {
    return new Promise((resolve) => {
      this.server = http.createServer(async (req, res) => {
        if (req.method !== 'POST') {
          res.writeHead(405);
          res.end();
          return;
        }

        let body = '';
        for await (const chunk of req) body += chunk;

        try {
          const request = JSON.parse(body);
          const result = await this.handleRpc(request.method, request.params);
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ jsonrpc: '2.0', result, id: request.id }));
        } catch (error) {
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({
            jsonrpc: '2.0',
            error: { code: -1, message: error instanceof Error ? error.message : 'Error' },
            id: null,
          }));
        }
      });

      this.server.listen(this.address.port, () => resolve());
    });
  }

  private async handleRpc(method: string, params: unknown): Promise<unknown> {
    switch (method) {
      case 'append_entries':
        return this.handleAppendEntries(params as AppendEntriesRequest);
      case 'request_vote':
        return this.handleRequestVote(params as RequestVoteRequest);
      case 'execute':
        return this.handleExecute(params as { command: string });
      case 'request_log':
        return this.handleRequestLog();
      case 'request_cluster':
        return this.handleRequestCluster();
      case 'apply_membership':
        return this.handleApplyMembership(params as { address: AddressInfo });
      case 'remove_member':
        return this.handleRemoveMember(params as { address: AddressInfo });
      default:
        throw new Error(`Method tidak dikenal: ${method}`);
    }
  }

  private async joinCluster(): Promise<void> {
    if (!this.contactAddress) return;

    this.logger.info(`Joining cluster via ${this.contactAddress}`);

    try {
      const response = await this.rpcClient.send<{
        success: boolean;
        leaderAddress?: AddressInfo;
        clusterAddresses?: AddressInfo[];
        log?: LogEntry[];
        error?: string;
      }>(this.contactAddress, 'apply_membership', { address: this.address.toJSON() });

      if (response.success) {
        if (response.clusterAddresses) {
          this.clusterAddresses = response.clusterAddresses.map(a => Address.fromInfo(a));
        }
        if (response.log) {
          this.log = response.log;
          this.applyCommittedEntries();
        }
        this.leaderAddress = this.contactAddress;
        this.becomeFollower(this.currentTerm, 'joined cluster');
      } else if (response.leaderAddress) {
        this.contactAddress = Address.fromInfo(response.leaderAddress);
        await this.joinCluster();
      } else {
        throw new Error(response.error || 'Gagal join cluster');
      }
    } catch (error) {
      this.logger.error(`Gagal join cluster: ${error}`);
      throw error;
    }
  }

  private becomeFollower(term: number, reason: string): void {
    const wasLeader = this.nodeType === NodeType.LEADER;

    this.nodeType = NodeType.FOLLOWER;
    this.logger.setNodeType(NodeType.FOLLOWER);

    if (term > this.currentTerm) {
      this.currentTerm = term;
      this.votedFor = null;
    }

    this.votesReceived = 0;
    this.nextIndex.clear();
    this.matchIndex.clear();

    if (wasLeader) this.stopHeartbeat();
    this.resetElectionTimer();

    this.logger.info(`Menjadi FOLLOWER. Alasan: ${reason}`);
  }

  private becomeCandidate(): void {
    this.nodeType = NodeType.CANDIDATE;
    this.logger.setNodeType(NodeType.CANDIDATE);

    this.currentTerm++;
    this.votedFor = this.address.toJSON();
    this.votesReceived = 1;

    this.logger.info(`Memulai election untuk term ${this.currentTerm}`);

    this.resetElectionTimer();
    this.requestVotes();
  }

  private becomeLeader(): void {
    this.nodeType = NodeType.LEADER;
    this.logger.setNodeType(NodeType.LEADER);
    this.leaderAddress = this.address;

    this.stopElectionTimer();

    const lastLogIndex = this.getLastLogIndex();
    for (const peer of this.clusterAddresses) {
      if (!peer.equals(this.address)) {
        this.nextIndex.set(peer.toString(), lastLogIndex + 1);
        this.matchIndex.set(peer.toString(), 0);
      }
    }

    this.log.push({
      term: this.currentTerm,
      index: this.getLastLogIndex() + 1,
      command: { type: 'noop' },
    });

    this.logger.info(`Menjadi LEADER untuk term ${this.currentTerm}`);

    this.startHeartbeat();
  }

  private stopTimers(): void {
    this.stopElectionTimer();
    this.stopHeartbeat();
  }

  private resetElectionTimer(): void {
    this.stopElectionTimer();
    const timeout = CONFIG.ELECTION_TIMEOUT_MIN +
      Math.random() * (CONFIG.ELECTION_TIMEOUT_MAX - CONFIG.ELECTION_TIMEOUT_MIN);

    this.electionTimer = setTimeout(() => {
      if (this.nodeType !== NodeType.LEADER) {
        this.logger.info('Election timeout - memulai election');
        this.becomeCandidate();
      }
    }, timeout);
  }

  private stopElectionTimer(): void {
    if (this.electionTimer) {
      clearTimeout(this.electionTimer);
      this.electionTimer = null;
    }
  }

  private startHeartbeat(): void {
    this.sendHeartbeat();
    this.heartbeatTimer = setInterval(() => this.sendHeartbeat(), CONFIG.HEARTBEAT_INTERVAL);
  }

  private stopHeartbeat(): void {
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
  }

  private async requestVotes(): Promise<void> {
    const peers = this.clusterAddresses.filter(a => !a.equals(this.address));

    if (peers.length === 0) {
      this.becomeLeader();
      return;
    }

    const request: RequestVoteRequest = {
      term: this.currentTerm,
      candidateId: this.address.toJSON(),
      lastLogIndex: this.getLastLogIndex(),
      lastLogTerm: this.getLastLogTerm(),
    };

    for (const peer of peers) {
      this.rpcClient.send<RequestVoteResponse>(peer, 'request_vote', request)
        .then(response => this.handleVoteResponse(response))
        .catch(() => {});
    }
  }

  private handleVoteResponse(response: RequestVoteResponse): void {
    if (this.nodeType !== NodeType.CANDIDATE) return;

    if (response.term > this.currentTerm) {
      this.becomeFollower(response.term, 'menerima term lebih tinggi di vote response');
      return;
    }

    if (response.voteGranted && response.term === this.currentTerm) {
      this.votesReceived++;
      const majority = Math.floor(this.clusterAddresses.length / 2) + 1;

      if (this.votesReceived >= majority) {
        this.becomeLeader();
      }
    }
  }

  private async sendHeartbeat(): Promise<void> {
    if (this.nodeType !== NodeType.LEADER) return;

    const peers = this.clusterAddresses.filter(a => !a.equals(this.address));
    peers.map((p)=>{
      this.logger.info(`Mengirim heartbeat ke ${p}`);
    })

    for (const peer of peers) {
      this.sendAppendEntries(peer);
    }

    this.updateCommitIndex();
  }

  private async sendAppendEntries(peer: Address): Promise<void> {
    const peerKey = peer.toString();
    const nextIdx = this.nextIndex.get(peerKey) ?? this.getLastLogIndex() + 1;
    const prevLogIndex = nextIdx - 1;
    const prevLogTerm = this.getLogTerm(prevLogIndex);
    const entries = this.log.filter(e => e.index >= nextIdx);

    const request: AppendEntriesRequest = {
      term: this.currentTerm,
      leaderId: this.address.toJSON(),
      prevLogIndex,
      prevLogTerm,
      entries,
      leaderCommit: this.commitIndex,
    };

    try {
      const response = await this.rpcClient.send<AppendEntriesResponse>(
        peer, 'append_entries', request
      );

      if (response.term > this.currentTerm) {
        this.becomeFollower(response.term, 'menerima term lebih tinggi di AppendEntries response');
        return;
      }

      if (response.success) {
        if (entries.length > 0) {
          const lastEntry = entries[entries.length - 1];
          this.nextIndex.set(peerKey, lastEntry.index + 1);
          this.matchIndex.set(peerKey, lastEntry.index);
        }
      } else {
        const current = this.nextIndex.get(peerKey) ?? 1;
        this.nextIndex.set(peerKey, Math.max(1, current - 1));
      }
    } catch {}
  }

  private updateCommitIndex(): void {
    const indices = Array.from(this.matchIndex.values());
    indices.push(this.getLastLogIndex());
    indices.sort((a, b) => b - a);

    const majority = Math.floor(this.clusterAddresses.length / 2) + 1;

    for (let i = 0; i < indices.length; i++) {
      if (i + 1 >= majority) {
        const index = indices[i];
        const entry = this.log.find(e => e.index === index);
        if (entry && entry.term === this.currentTerm && index > this.commitIndex) {
          this.commitIndex = index;
          this.logger.info(`Commit index updated ke ${index}`);
          this.applyCommittedEntries();
        }
        break;
      }
    }
  }

  private applyCommittedEntries(): void {
    while (this.lastApplied < this.commitIndex) {
      this.lastApplied++;
      const entry = this.log.find(e => e.index === this.lastApplied);
      if (entry) this.applyEntry(entry);
    }
  }

  private applyEntry(entry: LogEntry): void {
    const cmd = entry.command;

    if (cmd.type === 'add_node' && cmd.address) {
      const addr = Address.fromInfo(cmd.address);
      if (!this.clusterAddresses.some(a => a.equals(addr))) {
        this.clusterAddresses.push(addr);
        this.logger.info(`Node ${addr} ditambahkan ke cluster`);
      }
    } else if (cmd.type === 'remove_node' && cmd.address) {
      const addr = Address.fromInfo(cmd.address);
      this.clusterAddresses = this.clusterAddresses.filter(a => !a.equals(addr));

      const addrKey = addr.toString();
      this.nextIndex.delete(addrKey);
      this.matchIndex.delete(addrKey);

      this.logger.info(`Node ${addr} dihapus dari cluster`);

      if (addr.equals(this.address)) {
        this.logger.info('Node ini telah dihapus dari cluster - berhenti berpartisipasi');
        this.stopTimers();
        this.nodeType = NodeType.FOLLOWER;
        this.leaderAddress = null;
      }
    } else if (cmd.type !== 'noop') {
      try {
        executeCommand(this.app, cmd);
      } catch (e) {
        this.logger.error(`Gagal apply command: ${e}`);
      }
    }
  }

  private getLastLogIndex(): number {
    return this.log.length > 0 ? this.log[this.log.length - 1].index : 0;
  }

  private getLastLogTerm(): number {
    return this.log.length > 0 ? this.log[this.log.length - 1].term : 0;
  }

  private getLogTerm(index: number): number {
    const entry = this.log.find(e => e.index === index);
    return entry ? entry.term : 0;
  }


  private handleAppendEntries(req: AppendEntriesRequest): AppendEntriesResponse {
    if (req.term < this.currentTerm) {
      return { term: this.currentTerm, success: false };
    }

    // Cek apakah leader adalah anggota cluster yang valid
    const leaderAddr = Address.fromInfo(req.leaderId);
    const isMember = this.clusterAddresses.some(a => a.equals(leaderAddr));
    if (!isMember) {
      this.logger.info(`Menolak AppendEntries dari ${req.leaderId.ip}:${req.leaderId.port} - bukan anggota cluster`);
      return { term: this.currentTerm, success: false };
    }

    if (req.term > this.currentTerm || this.nodeType === NodeType.CANDIDATE) {
      this.becomeFollower(req.term, 'menerima AppendEntries dari leader');
    }

    this.resetElectionTimer();
    this.leaderAddress = Address.fromInfo(req.leaderId);

    if (req.prevLogIndex > 0) {
      const entry = this.log.find(e => e.index === req.prevLogIndex);
      if (!entry || entry.term !== req.prevLogTerm) {
        return { term: this.currentTerm, success: false };
      }
    }

    for (const entry of req.entries) {
      const existing = this.log.find(e => e.index === entry.index);
      if (existing) {
        if (existing.term !== entry.term) {
          this.log = this.log.filter(e => e.index < entry.index);
          this.log.push(entry);
        }
      } else {
        this.log.push(entry);
      }
    }

    if (req.leaderCommit > this.commitIndex) {
      const lastNewIndex = req.entries.length > 0
        ? req.entries[req.entries.length - 1].index
        : this.getLastLogIndex();
      this.commitIndex = Math.min(req.leaderCommit, lastNewIndex);
      this.applyCommittedEntries();
    }

    return { term: this.currentTerm, success: true };
  }

  private handleRequestVote(req: RequestVoteRequest): RequestVoteResponse {
    if (req.term < this.currentTerm) {
      return { term: this.currentTerm, voteGranted: false };
    }

    // Cek apakah candidate adalah anggota cluster yang valid
    const candidateAddr = Address.fromInfo(req.candidateId);
    const isMember = this.clusterAddresses.some(a => a.equals(candidateAddr));
    if (!isMember) {
      this.logger.info(`Menolak vote dari ${req.candidateId.ip}:${req.candidateId.port} - bukan anggota cluster`);
      return { term: this.currentTerm, voteGranted: false };
    }

    if (req.term > this.currentTerm) {
      this.becomeFollower(req.term, 'menerima RequestVote dengan term lebih tinggi');
    }

    const canVote = this.votedFor === null ||
      (this.votedFor.ip === req.candidateId.ip && this.votedFor.port === req.candidateId.port);

    const myLastTerm = this.getLastLogTerm();
    const myLastIndex = this.getLastLogIndex();
    const logOk = req.lastLogTerm > myLastTerm ||
      (req.lastLogTerm === myLastTerm && req.lastLogIndex >= myLastIndex);

    if (canVote && logOk) {
      this.votedFor = req.candidateId;
      this.resetElectionTimer();
      this.logger.info(`Vote diberikan ke ${req.candidateId.ip}:${req.candidateId.port}`);
      return { term: this.currentTerm, voteGranted: true };
    }

    return { term: this.currentTerm, voteGranted: false };
  }

  private handleExecute(req: { command: string }): {
    success: boolean;
    result?: string;
    error?: string;
    leaderAddress?: AddressInfo;
  } {
    if (this.nodeType !== NodeType.LEADER) {
      return {
        success: false,
        error: 'Bukan leader',
        leaderAddress: this.leaderAddress?.toJSON(),
      };
    }

    try {
      const command = parseCommand(req.command);

      // Read-only commands dieksekusi langsung tanpa masuk log
      if (['ping', 'get', 'strln'].includes(command.type)) {
        const result = executeCommand(this.app, command);
        return { success: true, result };
      }

      if (command.type === 'transaction') {
        const entry: LogEntry = {
          term: this.currentTerm,
          index: this.getLastLogIndex() + 1,
          command,
        };
        this.log.push(entry);

        if (this.clusterAddresses.length === 1) {
          this.commitIndex = entry.index;
          this.applyCommittedEntries();
        }

        this.sendHeartbeat();

        try {
          const result = executeCommand(this.app, command);
          return { success: true, result };
        } catch (error) {
          return { success: true, result: `Transaction queued (will execute after commit)` };
        }
      }

      // Write commands (set, append, del) masuk log
      const entry: LogEntry = {
        term: this.currentTerm,
        index: this.getLastLogIndex() + 1,
        command,
      };
      this.log.push(entry);

      if (this.clusterAddresses.length === 1) {
        this.commitIndex = entry.index;
        this.applyCommittedEntries();
      }

      this.sendHeartbeat();

      return { success: true, result: 'OK' };
    } catch (error) {
      return {
        success: false,
        error: error instanceof Error ? error.message : 'Error',
      };
    }
  }

  private formatLogEntry(entry: LogEntry): string {
    const cmd = entry.command;
    let details = '';

    switch (cmd.type) {
      case 'noop':
        details = 'NOOP';
        break;
      case 'add_node':
        details = `ADD_NODE ${cmd.address?.ip}:${cmd.address?.port}`;
        break;
      case 'remove_node':
        details = `REMOVE_NODE ${cmd.address?.ip}:${cmd.address?.port}`;
        break;
      case 'set':
        details = `SET ${cmd.key}="${cmd.value}"`;
        break;
      case 'append':
        details = `APPEND ${cmd.key}="${cmd.value}"`;
        break;
      case 'del':
        details = `DEL ${cmd.key}`;
        break;
      case 'get':
        details = `GET ${cmd.key}`;
        break;
      case 'ping':
        details = 'PING';
        break;
      case 'strln':
        details = `STRLN ${cmd.key}`;
        break;
      case 'transaction':
        details = `TRANSACTION [${cmd.commands?.join('; ')}]`;
        break;
      default:
        details = `${cmd.type.toUpperCase()}`;
    }

    return `[${entry.index}] Term ${entry.term}: ${details}`;
  }

  private handleRequestLog(): {
    success: boolean;
    log?: LogEntry[];
    formattedLog?: string[];
    error?: string;
    leaderAddress?: AddressInfo;
  } {
    if (this.nodeType !== NodeType.LEADER) {
      return {
        success: false,
        error: 'Bukan leader',
        leaderAddress: this.leaderAddress?.toJSON(),
      };
    }

    const formattedLog = this.log.map(entry => this.formatLogEntry(entry));
    return { success: true, log: this.log, formattedLog };
  }

  private handleRequestCluster(): {
    success: boolean;
    clusterAddresses?: AddressInfo[];
    leaderAddress?: AddressInfo;
    error?: string;
  } {
    if (this.nodeType !== NodeType.LEADER) {
      return {
        success: false,
        error: 'Bukan leader',
        leaderAddress: this.leaderAddress?.toJSON(),
      };
    }

    return {
      success: true,
      clusterAddresses: this.clusterAddresses.map(a => a.toJSON()),
      leaderAddress: this.address.toJSON(),
    };
  }

  private handleApplyMembership(req: { address: AddressInfo }): {
    success: boolean;
    error?: string;
    leaderAddress?: AddressInfo;
    clusterAddresses?: AddressInfo[];
    log?: LogEntry[];
  } {
    if (this.nodeType !== NodeType.LEADER) {
      return {
        success: false,
        error: 'Bukan leader',
        leaderAddress: this.leaderAddress?.toJSON(),
      };
    }

    const newAddr = Address.fromInfo(req.address);

    if (this.clusterAddresses.some(a => a.equals(newAddr))) {
      return {
        success: true,
        clusterAddresses: this.clusterAddresses.map(a => a.toJSON()),
        log: this.log,
      };
    }

    const entry: LogEntry = {
      term: this.currentTerm,
      index: this.getLastLogIndex() + 1,
      command: { type: 'add_node', address: req.address },
    };
    this.log.push(entry);

    this.clusterAddresses.push(newAddr);
    this.nextIndex.set(newAddr.toString(), this.getLastLogIndex() + 1);
    this.matchIndex.set(newAddr.toString(), 0);

    this.logger.info(`Node ${newAddr} bergabung ke cluster`);
    this.sendHeartbeat();

    return {
      success: true,
      clusterAddresses: this.clusterAddresses.map(a => a.toJSON()),
      log: this.log,
    };
  }

  private handleRemoveMember(req: { address: AddressInfo }): {
    success: boolean;
    error?: string;
    leaderAddress?: AddressInfo;
    clusterAddresses?: AddressInfo[];
  } {
    if (this.nodeType !== NodeType.LEADER) {
      return {
        success: false,
        error: 'Bukan leader',
        leaderAddress: this.leaderAddress?.toJSON(),
      };
    }

    const removeAddr = Address.fromInfo(req.address);

    if (!this.clusterAddresses.some(a => a.equals(removeAddr))) {
      return { success: false, error: 'Node tidak ada di cluster' };
    }

    if (this.clusterAddresses.length === 1) {
      return { success: false, error: 'Tidak bisa hapus node terakhir' };
    }

    const entry: LogEntry = {
      term: this.currentTerm,
      index: this.getLastLogIndex() + 1,
      command: { type: 'remove_node', address: req.address },
    };
    this.log.push(entry);
    this.logger.info(`Menambahkan entry remove_node untuk ${removeAddr}`);
    this.sendHeartbeat();

    const futureCluster = this.clusterAddresses.filter(a => !a.equals(removeAddr));
    return {
      success: true,
      clusterAddresses: futureCluster.map(a => a.toJSON()),
    };
  }

  getAddress(): Address { return this.address; }
  getNodeType(): NodeType { return this.nodeType; }
  isLeader(): boolean { return this.nodeType === NodeType.LEADER; }
  getLeaderAddress(): Address | null { return this.leaderAddress; }
}
