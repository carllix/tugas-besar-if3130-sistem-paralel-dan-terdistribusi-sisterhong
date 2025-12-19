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
  Snapshot,
  InstallSnapshotRequest,
  InstallSnapshotResponse,
} from './types';
import { Logger } from './Logger';
import { RpcClient } from './RpcClient';
import { PersistentStorage } from './PersistentStorage';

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

  private publicAddressMap: Map<string, Address> = new Map();

  private votesReceived = 0;
  private electionTimer: NodeJS.Timeout | null = null;
  private heartbeatTimer: NodeJS.Timeout | null = null;

  private server: http.Server | null = null;
  private rpcClient = new RpcClient();

  private app = new KVStore();

  // Snapshot-related fields
  private lastIncludedIndex = 0;  // Index dari log entry terakhir dalam snapshot
  private lastIncludedTerm = 0;   // Term dari lastIncludedIndex
  private storage: PersistentStorage;
  private publicAddress?: Address;
  private leaderPublicAddress: Address | null = null;
  private pendingCommands: Map<number, {
    resolve: (result: string) => void;
    reject: (error: Error) => void;
  }> = new Map();

  private persistState(): void {
    this.storage.saveRaftState({
      currentTerm: this.currentTerm,
      votedFor: this.votedFor,
      commitIndex: this.commitIndex,
    });
  }

  private persistLog(): void {
    this.storage.saveLog(this.log);
  }

  private getSelfPublicAddress(): Address {
    return this.publicAddress ?? this.address;
  }

  private getLeaderRedirectAddress(): AddressInfo | undefined {
    if (!this.leaderAddress) return undefined;
    const addr = this.leaderPublicAddress ?? this.leaderAddress;
    return addr.toJSON();
  }

  private getPublicAddressFor(internalAddr: Address): Address {
    const publicAddr = this.publicAddressMap.get(internalAddr.toString());
    return publicAddr ?? internalAddr;
  }

  private registerPublicAddress(internalAddr: Address, publicAddr?: Address): void {
    if (publicAddr) {
      this.publicAddressMap.set(internalAddr.toString(), publicAddr);
      this.logger.info(`Registered public address: ${internalAddr} -> ${publicAddr}`);
    }
  }

  private getClusterPublicAddresses(): AddressInfo[] {
    return this.clusterAddresses.map(addr => this.getPublicAddressFor(addr).toJSON());
  }

  private exportPublicAddressMap(): Record<string, AddressInfo> {
    const result: Record<string, AddressInfo> = {};
    this.publicAddressMap.forEach((publicAddr, internalKey) => {
      result[internalKey] = publicAddr.toJSON();
    });
    return result;
  }

  private importPublicAddressMap(map: Record<string, AddressInfo>): void {
    let newMappings = 0;
    for (const [internalKey, publicAddrInfo] of Object.entries(map)) {
      const existing = this.publicAddressMap.get(internalKey);
      const newAddr = Address.fromInfo(publicAddrInfo);
      if (!existing || !existing.equals(newAddr)) {
        this.publicAddressMap.set(internalKey, newAddr);
        newMappings++;
      }
    }
    if (newMappings > 0) {
      this.logger.info(`Imported ${newMappings} new public address mappings`);
    }
  }


  constructor(address: Address, private contactAddress?: Address, publicAddress?: Address) {
    this.address = address;
    this.logger = new Logger(address, NodeType.FOLLOWER);
    this.clusterAddresses.push(address);
    this.storage = new PersistentStorage(address.toJSON());
    this.publicAddress = publicAddress;

    // Register own public address mapping
    if (publicAddress) {
      this.publicAddressMap.set(address.toString(), publicAddress);
    }
  }

  async start(): Promise<void> {
    await this.startServer();

    // Restore dari persisted snapshot dan log
    this.restoreFromPersistence();

    const hasSnapshot = this.storage.hasSnapshot();
    const hasLogFile = this.storage.hasLog();

    // Consider state "meaningful" only if ada snapshot/log atau sudah ada entry/commit
    const hasMeaningfulState =
      hasSnapshot ||
      hasLogFile ||
      this.getLastLogIndex() > 0 ||
      this.commitIndex > 0 ||
      this.lastIncludedIndex > 0;

    // Jika ada contact dan tidak ada state bermakna, tetap coba join cluster
    const shouldJoin = this.contactAddress && (
      !hasMeaningfulState ||
      (this.clusterAddresses.length === 1 &&
        this.commitIndex === 0 &&
        this.getLastLogIndex() === 0 &&
        !hasSnapshot &&
        !hasLogFile)
    );

    if (shouldJoin) {
      await this.joinCluster();
    } else if (!hasMeaningfulState && !this.contactAddress) {
      this.becomeLeader();
    } else {
      this.becomeFollower(this.currentTerm, 'startup with existing state');
    }

    this.logger.info('Node started');
  }

  async stop(): Promise<void> {
    this.stopTimers();
    this.rejectPendingCommands('Node stopped');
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

      this.server.listen(this.address.port, this.address.ip, () => resolve());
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
      case 'install_snapshot':
        return this.handleInstallSnapshot(params as InstallSnapshotRequest);
      case 'create_snapshot':
        return this.handleCreateSnapshotRequest();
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
        publicAddressMap?: Record<string, AddressInfo>;
        log?: LogEntry[];
        error?: string;
      }>(this.contactAddress, 'apply_membership', {
        address: this.address.toJSON(),
        publicAddress: this.publicAddress?.toJSON(),
      });

      if (response.success) {
        if (response.clusterAddresses) {
          this.clusterAddresses = response.clusterAddresses.map(a => Address.fromInfo(a));
        }
        if (response.publicAddressMap) {
          this.importPublicAddressMap(response.publicAddressMap);
        }
        if (response.log) {
          this.log = response.log;
          this.persistLog();
          this.applyCommittedEntries();
        }
        this.leaderAddress = this.contactAddress;
        this.leaderPublicAddress = this.contactAddress;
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

    let stateChanged = false;
    if (term > this.currentTerm) {
      this.currentTerm = term;
      this.votedFor = null;
       stateChanged = true;
    }

    if (stateChanged) {
      this.persistState();
    }

    this.votesReceived = 0;
    this.nextIndex.clear();
    this.matchIndex.clear();
    this.leaderAddress = null;
    this.leaderPublicAddress = null;

    if (wasLeader) {
      this.stopHeartbeat();
      this.rejectPendingCommands('Leadership changed before command committed');
    }
    this.resetElectionTimer();

    this.logger.info(`Menjadi FOLLOWER. Alasan: ${reason}`);
  }

  private becomeCandidate(): void {
    this.nodeType = NodeType.CANDIDATE;
    this.logger.setNodeType(NodeType.CANDIDATE);

    this.currentTerm++;
    this.votedFor = this.address.toJSON();
    this.votesReceived = 1;
    this.persistState();

    this.logger.info(`Memulai election untuk term ${this.currentTerm}`);

    this.resetElectionTimer();
    this.requestVotes();
  }

  private becomeLeader(): void {
    this.nodeType = NodeType.LEADER;
    this.logger.setNodeType(NodeType.LEADER);
    this.leaderAddress = this.address;
    this.leaderPublicAddress = this.getSelfPublicAddress();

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
    this.persistLog();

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
      publicAddress: this.publicAddress?.toJSON(),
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

    for (const peer of peers) {
      this.logger.info(`Mengirim heartbeat ke ${peer}`);
      this.sendAppendEntries(peer);
    }

    this.updateCommitIndex();
  }

  private async sendAppendEntries(peer: Address): Promise<void> {
    const peerKey = peer.toString();
    const nextIdx = this.nextIndex.get(peerKey) ?? this.getLastLogIndex() + 1;

    // Jika follower terlalu jauh tertinggal (nextIdx <= lastIncludedIndex),
    // kirim InstallSnapshot instead of AppendEntries
    if (nextIdx <= this.lastIncludedIndex) {
      await this.sendInstallSnapshot(peer);
      return;
    }

    const prevLogIndex = nextIdx - 1;
    const prevLogTerm = this.getLogTerm(prevLogIndex);
    const entries = this.log.filter(e => e.index >= nextIdx);

    const request: AppendEntriesRequest = {
      term: this.currentTerm,
      leaderId: this.address.toJSON(),
      publicAddress: this.publicAddress?.toJSON(),
      prevLogIndex,
      prevLogTerm,
      entries,
      leaderCommit: this.commitIndex,
      publicAddressMap: this.exportPublicAddressMap(),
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

  /**
   * Send InstallSnapshot RPC ke follower yang tertinggal
   */
  private async sendInstallSnapshot(peer: Address): Promise<void> {
    const peerKey = peer.toString();

    this.logger.info(`Sending InstallSnapshot to ${peer} (nextIndex: ${this.nextIndex.get(peerKey)}, lastIncludedIndex: ${this.lastIncludedIndex})`);

    const snapshot = this.storage.loadLatestSnapshot();
    if (!snapshot || snapshot.lastIncludedIndex !== this.lastIncludedIndex) {
      this.logger.error(`No snapshot available on disk for lastIncludedIndex=${this.lastIncludedIndex}, skipping InstallSnapshot to ${peer}`);
      return;
    }

    const request: InstallSnapshotRequest = {
      term: this.currentTerm,
      leaderId: this.address.toJSON(),
      lastIncludedIndex: snapshot.lastIncludedIndex,
      lastIncludedTerm: snapshot.lastIncludedTerm,
      data: {
        kvStore: Object.fromEntries(snapshot.data),
        clusterAddresses: snapshot.clusterAddresses,
        publicAddressMap: this.exportPublicAddressMap(),
      },
    };

    try {
      const response = await this.rpcClient.send<InstallSnapshotResponse>(
        peer, 'install_snapshot', request
      );

      if (response.term > this.currentTerm) {
        this.becomeFollower(response.term, 'received higher term in InstallSnapshot response');
        return;
      }

      if (response.success) {
        // Update nextIndex and matchIndex setelah snapshot terinstall
        this.nextIndex.set(peerKey, this.lastIncludedIndex + 1);
        this.matchIndex.set(peerKey, this.lastIncludedIndex);
        this.logger.info(`InstallSnapshot successful for ${peer}`);
      }
    } catch (error) {
      this.logger.error(`Failed to send InstallSnapshot to ${peer}: ${error}`);
    }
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
          this.persistState();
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

    // Check jika perlu create snapshot setelah apply entries
    if (this.nodeType === NodeType.LEADER) {
      this.checkAndCreateSnapshot();
    }
  }

  private applyEntry(entry: LogEntry): void {
    const cmd = entry.command;

    if (cmd.type === 'set') {
      this.logger.info(`[SET] Menulis data: SET key="${cmd.key}" value="${cmd.value}"`);
    } else if (cmd.type === 'append') {
      this.logger.info(`[APPEND] Menambahkan data: APPEND key="${cmd.key}" value="${cmd.value}"`);
    } else if (cmd.type === 'del') {
      this.logger.info(`[DEL] Menghapus data: DEL key="${cmd.key}"`);
    } else if (cmd.type === 'transaction') {
      this.logger.info(`[TRANSACTION] Mengeksekusi Transaksi: [${cmd.commands?.join('; ')}]`);
    }

    if (cmd.type === 'add_node' && cmd.address) {
      const addr = Address.fromInfo(cmd.address);
      if (!this.clusterAddresses.some(a => a.equals(addr))) {
        this.clusterAddresses.push(addr);
        this.logger.info(`[MEMBERSHIP] Node ${addr} ditambahkan ke cluster`);

        if (this.nodeType === NodeType.LEADER) {
          this.nextIndex.set(addr.toString(), this.getLastLogIndex() + 1);
          this.matchIndex.set(addr.toString(), 0);

          // Kirim heartbeat supaya node baru langsung sync
          this.sendHeartbeat();
        }
      }
      this.resolvePendingCommand(entry.index, `Node ${addr} ditambahkan`);
      return;
    } else if (cmd.type === 'remove_node' && cmd.address) {
      const addr = Address.fromInfo(cmd.address);
      this.clusterAddresses = this.clusterAddresses.filter(a => !a.equals(addr));

      const addrKey = addr.toString();
      this.nextIndex.delete(addrKey);
      this.matchIndex.delete(addrKey);

      this.logger.info(`[MEMBERSHIP] Node ${addr} dihapus dari cluster`);

      if (addr.equals(this.address)) {
        this.logger.info('[STOP] Node ini telah dihapus dari cluster - berhenti berpartisipasi');
        this.stopTimers();
        this.nodeType = NodeType.FOLLOWER;
        this.leaderAddress = null;
        this.leaderPublicAddress = null;
      }
      this.resolvePendingCommand(entry.index, `Node ${addr} dihapus`);
      return;
    } else if (cmd.type !== 'noop') {
      try {
        const result = executeCommand(this.app, cmd);
        // Convert undefined to empty string for internal use, but RPC response will handle it correctly
        this.resolvePendingCommand(entry.index, result ?? '');
      } catch (e) {
        const error = e instanceof Error ? e : new Error(String(e));
        this.rejectPendingCommand(entry.index, error);
        this.logger.error(`[FAIL] Gagal apply command ${cmd.type}: ${error.message}`);
      }
    }
  }

  private waitForCommit(index: number): Promise<string> {
    return new Promise((resolve, reject) => {
      if (this.pendingCommands.has(index)) {
        reject(new Error('Pending command already registered'));
        return;
      }

      this.pendingCommands.set(index, {
        resolve: (result: string) => {
          this.pendingCommands.delete(index);
          resolve(result);
        },
        reject: (error: Error) => {
          this.pendingCommands.delete(index);
          reject(error);
        },
      });
    });
  }

  private resolvePendingCommand(index: number, result: string): void {
    const pending = this.pendingCommands.get(index);
    if (!pending) return;
    pending.resolve(result);
  }

  private rejectPendingCommand(index: number, error: Error): void {
    const pending = this.pendingCommands.get(index);
    if (!pending) return;
    pending.reject(error);
  }

  private rejectPendingCommands(reason: string): void {
    for (const pending of this.pendingCommands.values()) {
      pending.reject(new Error(reason));
    }
    this.pendingCommands.clear();
  }

  private getLastLogIndex(): number {
    return this.log.length > 0 ? this.log[this.log.length - 1].index : this.lastIncludedIndex;
  }

  private getLastLogTerm(): number {
    return this.log.length > 0 ? this.log[this.log.length - 1].term : this.lastIncludedTerm;
  }

  private getLogTerm(index: number): number {
    // Check jika index adalah lastIncludedIndex (dari snapshot)
    if (index === this.lastIncludedIndex) {
      return this.lastIncludedTerm;
    }

    const entry = this.log.find(e => e.index === index);
    return entry ? entry.term : 0;
  }


  private handleAppendEntries(req: AppendEntriesRequest): AppendEntriesResponse {
    if (req.term < this.currentTerm) {
      return { term: this.currentTerm, success: false };
    }

    // Cek apakah leader adalah anggota cluster yang valid
    const leaderAddr = Address.fromInfo(req.leaderId);
    let isMember = this.clusterAddresses.some(a => a.equals(leaderAddr));
    if (!isMember && req.entries) {
      const containsMyMembership = req.entries.some(entry => 
        entry.command.type === 'add_node' && 
        entry.command.address &&
        this.address.equals(Address.fromInfo(entry.command.address))
      );

      if (containsMyMembership) {
        this.becomeFollower(req.term, 'menerima AppendEntries dari leader');
        this.logger.info(`[Membership] Menerima log inisialisasi membership dari Leader ${leaderAddr}`);
        isMember = true; 
        
        if (!this.clusterAddresses.some(a => a.equals(leaderAddr))) {
             this.clusterAddresses.push(leaderAddr);
        }
      }
    }
    
    if (!isMember) {
      this.logger.info(`Menolak AppendEntries dari ${req.leaderId.ip}:${req.leaderId.port} - bukan anggota cluster`);
      return { term: this.currentTerm, success: false };
    }

    if (req.term > this.currentTerm || this.nodeType === NodeType.CANDIDATE) {
      this.becomeFollower(req.term, 'menerima AppendEntries dari leader');
    }

    this.resetElectionTimer();
    this.leaderAddress = Address.fromInfo(req.leaderId);
    this.leaderPublicAddress = req.publicAddress
      ? Address.fromInfo(req.publicAddress)
      : this.leaderAddress;

    // Import public address mappings from leader
    if (req.publicAddressMap) {
      this.importPublicAddressMap(req.publicAddressMap);
    }

    if (req.prevLogIndex < this.lastIncludedIndex) {
      return { term: this.currentTerm, success: false };
    }

    if (req.prevLogIndex === this.lastIncludedIndex) {
      if (req.prevLogTerm !== this.lastIncludedTerm) {
        return { term: this.currentTerm, success: false };
      }
    } else if (req.prevLogIndex > 0) {
      const entry = this.log.find(e => e.index === req.prevLogIndex);
      if (!entry || entry.term !== req.prevLogTerm) {
        return { term: this.currentTerm, success: false };
      }
    }

    let logChanged = false;
    for (const entry of req.entries) {
      const existing = this.log.find(e => e.index === entry.index);
      if (existing) {
        if (existing.term !== entry.term) {
          this.log = this.log.filter(e => e.index < entry.index);
          this.log.push(entry);
          logChanged = true;
        }
      } else {
        this.log.push(entry);
        logChanged = true;
      }
    }

    if (logChanged) {
      this.persistLog();
    }

    if (req.leaderCommit > this.commitIndex) {
      const lastNewIndex = req.entries.length > 0
        ? req.entries[req.entries.length - 1].index
        : this.getLastLogIndex();
      this.commitIndex = Math.min(req.leaderCommit, lastNewIndex);
      this.persistState();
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
      this.persistState();
      this.resetElectionTimer();
      this.logger.info(`Vote diberikan ke ${req.candidateId.ip}:${req.candidateId.port}`);
      return { term: this.currentTerm, voteGranted: true };
    }

    return { term: this.currentTerm, voteGranted: false };
  }

  private async handleExecute(req: { command: string }): Promise<{
    success: boolean;
    result?: string;
    error?: string;
    leaderAddress?: AddressInfo;
  }> {
    if (this.nodeType !== NodeType.LEADER) {
      return {
        success: false,
        error: 'Bukan leader',
        leaderAddress: this.getLeaderRedirectAddress(),
      };
    }

    try {
      const command = parseCommand(req.command);

      // Read-only commands dieksekusi langsung tanpa masuk log
      if (['ping', 'get', 'strln'].includes(command.type)) {
        // Pastikan leader masih current (linearizable read: get quorum acks)
        try {
          await this.ensureLinearizableRead();
        } catch (error) {
          return {
            success: false,
            error: error instanceof Error ? error.message : 'Tidak bisa memastikan linearizable read',
            leaderAddress: this.getLeaderRedirectAddress(),
          };
        }

        const logMsg = (() => {
          switch (command.type) {
            case 'ping':
              return '[CLIENT] PING request';
            case 'get':
              return `[CLIENT] GET key="${command.key}"`;
            case 'strln':
              return `[CLIENT] STRLN key="${command.key}"`;
            default:
              return '[CLIENT] READ command';
          }
        })();
        this.logger.info(logMsg);
        const result = executeCommand(this.app, command);
        return { success: true, result };
      }

      const entry: LogEntry = {
        term: this.currentTerm,
        index: this.getLastLogIndex() + 1,
        command,
      };
      this.log.push(entry);
      this.persistLog();

      const waitForCommit = this.waitForCommit(entry.index);

      if (this.clusterAddresses.length === 1) {
        this.commitIndex = entry.index;
        this.persistState();
        this.applyCommittedEntries();
      } else {
        this.sendHeartbeat();
      }

      const result = await waitForCommit;
      return { success: true, result };
    } catch (error) {
      return {
        success: false,
        error: error instanceof Error ? error.message : 'Error',
      };
    }
  }

  /**
   * Pastikan leader masih aktif dengan quorum (linearizable read barrier)
   * Kirim AppendEntries kosong ke semua peer dan tunggu mayoritas ACK.
   */
  private async ensureLinearizableRead(): Promise<void> {
    const peers = this.clusterAddresses.filter(a => !a.equals(this.address));
    const majority = Math.floor(this.clusterAddresses.length / 2) + 1;

    // Single-node cluster: always safe
    if (majority <= 1) return;

    let successCount = 1; // self
    const lastIdx = this.getLastLogIndex();
    const request: AppendEntriesRequest = {
      term: this.currentTerm,
      leaderId: this.address.toJSON(),
      publicAddress: this.publicAddress?.toJSON(),
      prevLogIndex: lastIdx,
      prevLogTerm: this.getLogTerm(lastIdx),
      entries: [],
      leaderCommit: this.commitIndex,
      publicAddressMap: this.exportPublicAddressMap(),
    };

    const tasks = peers.map(async (peer) => {
      try {
        const res = await this.rpcClient.send<AppendEntriesResponse>(peer, 'append_entries', request);

        if (res.term > this.currentTerm) {
          this.becomeFollower(res.term, 'menerima term lebih tinggi saat linearizable read');
          throw new Error('Kehilangan kepemimpinan');
        }

        if (res.success) {
          successCount++;
        }
      } catch {
        // ignore individual failures; quorum check below
      }
    });

    await Promise.all(tasks);

    if (successCount < majority) {
      throw new Error('Tidak bisa memastikan linearizable read (quorum tidak tercapai)');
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
        leaderAddress: this.getLeaderRedirectAddress(),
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
        leaderAddress: this.getLeaderRedirectAddress(),
      };
    }

    // Return public addresses for client consumption
    return {
      success: true,
      clusterAddresses: this.getClusterPublicAddresses(),
      leaderAddress: this.getSelfPublicAddress().toJSON(),
    };
  }

  private async handleApplyMembership(req: { address: AddressInfo; publicAddress?: AddressInfo }): Promise<{
    success: boolean;
    error?: string;
    leaderAddress?: AddressInfo;
    clusterAddresses?: AddressInfo[];
    publicAddressMap?: Record<string, AddressInfo>;
    log?: LogEntry[];
  }> {
    if (this.nodeType !== NodeType.LEADER) {
      return {
        success: false,
        error: 'Bukan leader',
        leaderAddress: this.getLeaderRedirectAddress(),
      };
    }

    const newAddr = Address.fromInfo(req.address);

    // Register public address for the new node
    if (req.publicAddress) {
      this.registerPublicAddress(newAddr, Address.fromInfo(req.publicAddress));
    }

    if (this.clusterAddresses.some(a => a.equals(newAddr))) {
      return {
        success: true,
        clusterAddresses: this.clusterAddresses.map(a => a.toJSON()),
        publicAddressMap: this.exportPublicAddressMap(),
        log: this.log,
      };
    }

    const entry: LogEntry = {
      term: this.currentTerm,
      index: this.getLastLogIndex() + 1,
      command: { type: 'add_node', address: req.address },
    };
    this.log.push(entry);
    this.persistLog();

    const waitForCommit = this.waitForCommit(entry.index);
    this.sendHeartbeat();

    await waitForCommit;
    // Best-effort: trigger catch-up but don't block the join response
    this.waitForNodeCatchup(newAddr, this.commitIndex).catch(() => {});

    return {
      success: true,
      clusterAddresses: this.clusterAddresses.map(a => a.toJSON()),
      publicAddressMap: this.exportPublicAddressMap(),
      log: this.log,
    };
  }

  private async handleRemoveMember(req: { address: AddressInfo }): Promise<{
    success: boolean;
    error?: string;
    leaderAddress?: AddressInfo;
    clusterAddresses?: AddressInfo[];
  }> {
    if (this.nodeType !== NodeType.LEADER) {
      return {
        success: false,
        error: 'Bukan leader',
        leaderAddress: this.getLeaderRedirectAddress(),
      };
    }

    const removeAddr = Address.fromInfo(req.address);

    let internalAddr = this.clusterAddresses.find(a => a.equals(removeAddr));

    if (!internalAddr) {
      internalAddr = this.clusterAddresses.find(a => {
        const publicAddr = this.getPublicAddressFor(a);
        return publicAddr.equals(removeAddr);
      });
    }

    if (!internalAddr) {
      return { success: false, error: 'Node tidak ada di cluster' };
    }

    if (this.clusterAddresses.length === 1) {
      return { success: false, error: 'Tidak bisa hapus node terakhir' };
    }

    const entry: LogEntry = {
      term: this.currentTerm,
      index: this.getLastLogIndex() + 1,
      command: { type: 'remove_node', address: internalAddr.toJSON() },
    };
    this.log.push(entry);
    this.persistLog();

    const waitForCommit = this.waitForCommit(entry.index);

    if (this.clusterAddresses.length === 1) {
      this.commitIndex = entry.index;
      this.applyCommittedEntries();
    } else {
      this.sendHeartbeat();
    }

    await waitForCommit;

    return {
      success: true,
      clusterAddresses: this.clusterAddresses.map(a => a.toJSON()),
    };
  }

  /**
   * Tunggu sampai node tertentu memiliki log index >= target (best effort)
   */
  private async waitForNodeCatchup(addr: Address, targetIndex: number, timeoutMs = 5000): Promise<void> {
    if (this.nodeType !== NodeType.LEADER) return;
    const start = Date.now();

    // Jika node belum ada dalam matchIndex (belum apply), tidak perlu menunggu
    if (!this.matchIndex.has(addr.toString())) return;

    // Kick off immediate heartbeat to speed up sync
    this.sendHeartbeat();

    while (Date.now() - start < timeoutMs) {
      if (this.nodeType !== NodeType.LEADER) return;
      const match = this.matchIndex.get(addr.toString()) ?? 0;
      if (match >= targetIndex) return;
      await new Promise(res => setTimeout(res, 50));
    }
    // Timeout; continue without blocking join response
  }

  // ===== Snapshot Methods =====

  /**
   * Create snapshot dari current state
   */
  private createSnapshot(): void {
    const snapshotIndex = this.lastApplied;

    if (snapshotIndex <= this.lastIncludedIndex) {
      this.logger.info(`Skip snapshot: tidak ada entry baru yang sudah committed`);
      return;
    }

    const snapshotTerm = this.getLogTerm(snapshotIndex);

    this.logger.info(`Creating snapshot at index ${snapshotIndex}, term ${snapshotTerm}`);

    // Create snapshot object
    const snapshot: Snapshot = {
      lastIncludedIndex: snapshotIndex,
      lastIncludedTerm: snapshotTerm,
      data: new Map(Object.entries(this.app.exportState())),  // Convert Record to Map
      clusterAddresses: this.clusterAddresses.map(a => a.toJSON()),
    };

    // Save snapshot to disk
    this.storage.saveSnapshot(snapshot);

    // Update snapshot metadata
    this.lastIncludedIndex = snapshotIndex;
    this.lastIncludedTerm = snapshotTerm;

    // Truncate log
    this.truncateLog(snapshotIndex);

    // Save remaining log to disk
    this.storage.saveLog(this.log);

    this.logger.info(`Snapshot created successfully. Log truncated sampai index ${snapshotIndex}`);
  }

  /**
   * Truncate log entries sampai lastIncludedIndex
   */
  private truncateLog(lastIncludedIndex: number): void {
    // Keep only entries after lastIncludedIndex
    this.log = this.log.filter(entry => entry.index > lastIncludedIndex);

    this.logger.info(`Log truncated. Remaining entries: ${this.log.length}`);
  }

  /**
   * Check jika log size melebihi threshold, trigger snapshot
   */
  private checkAndCreateSnapshot(): void {
    const committedEntriesSinceSnapshot = this.lastApplied - this.lastIncludedIndex;
    if (committedEntriesSinceSnapshot >= CONFIG.LOG_COMPACTION_THRESHOLD) {
      this.logger.info(`Committed entries since snapshot (${committedEntriesSinceSnapshot}) exceeds threshold (${CONFIG.LOG_COMPACTION_THRESHOLD}). Creating snapshot...`);
      this.createSnapshot();
    }
  }

  /**
   * Handle InstallSnapshot RPC dari leader
   */
  private handleInstallSnapshot(req: InstallSnapshotRequest): InstallSnapshotResponse {
    this.logger.info(`Received InstallSnapshot from ${req.leaderId.ip}:${req.leaderId.port}`);

    // Reply false jika term lebih kecil
    if (req.term < this.currentTerm) {
      return { term: this.currentTerm, success: false };
    }

    // Update term jika lebih besar
    if (req.term > this.currentTerm) {
      this.becomeFollower(req.term, 'received InstallSnapshot with higher term');
    }

    // Reset election timer
    this.resetElectionTimer();

    // Update leader address
    this.leaderAddress = Address.fromInfo(req.leaderId);

    try {
      // Restore KVStore state dari snapshot
      this.app.importState(req.data.kvStore);

      // Update cluster addresses
      this.clusterAddresses = req.data.clusterAddresses.map(a => Address.fromInfo(a));

      // Import public address mappings
      if (req.data.publicAddressMap) {
        this.importPublicAddressMap(req.data.publicAddressMap);
      }

      // Update snapshot metadata
      this.lastIncludedIndex = req.lastIncludedIndex;
      this.lastIncludedTerm = req.lastIncludedTerm;

      // Discard log entries sampai lastIncludedIndex
      this.log = this.log.filter(entry => entry.index > req.lastIncludedIndex);

      // Save snapshot to disk
      const snapshot: Snapshot = {
        lastIncludedIndex: req.lastIncludedIndex,
        lastIncludedTerm: req.lastIncludedTerm,
        data: new Map(Object.entries(req.data.kvStore)),
        clusterAddresses: req.data.clusterAddresses,
      };
      this.storage.saveSnapshot(snapshot);
      this.storage.saveLog(this.log);

      // Update commitIndex and lastApplied
      if (this.commitIndex < req.lastIncludedIndex) {
        this.commitIndex = req.lastIncludedIndex;
      }
      if (this.lastApplied < req.lastIncludedIndex) {
        this.lastApplied = req.lastIncludedIndex;
      }
      this.persistState();

      this.logger.info(`Snapshot installed successfully at index ${req.lastIncludedIndex}`);

      return { term: this.currentTerm, success: true };
    } catch (error) {
      this.logger.error(`Failed to install snapshot: ${error}`);
      return { term: this.currentTerm, success: false };
    }
  }

  /**
   * Handle manual snapshot creation request (untuk testing)
   */
  private handleCreateSnapshotRequest(): { success: boolean; message: string; lastIncludedIndex?: number } {
    if (this.nodeType !== NodeType.LEADER) {
      return {
        success: false,
        message: 'Only leader can create snapshot',
      };
    }

    try {
      const beforeSize = this.log.length;
      this.createSnapshot();
      const afterSize = this.log.length;

      return {
        success: true,
        message: `Snapshot created. Log size reduced from ${beforeSize} to ${afterSize}`,
        lastIncludedIndex: this.lastIncludedIndex,
      };
    } catch (error) {
      return {
        success: false,
        message: `Failed to create snapshot: ${error instanceof Error ? error.message : error}`,
      };
    }
  }

  /**
   * Restore state dari persisted snapshot dan log saat startup
   */
  private restoreFromPersistence(): void {
    const persistedState = this.storage.loadRaftState();
    let persistedCommit = 0;
    if (persistedState) {
      this.currentTerm = persistedState.currentTerm;
      this.votedFor = persistedState.votedFor;
      persistedCommit = persistedState.commitIndex ?? 0;
      this.logger.info(`Memuat state persisten: term=${this.currentTerm}, votedFor=${this.votedFor ? `${this.votedFor.ip}:${this.votedFor.port}` : 'null'}`);
    }

    // Load snapshot terakhir
    const snapshot = this.storage.loadLatestSnapshot();

    if (snapshot) {
      this.logger.info(`Restoring from snapshot at index ${snapshot.lastIncludedIndex}`);

      // Restore KVStore state
      const stateObj: Record<string, string> = {};
      snapshot.data.forEach((value, key) => {
        stateObj[key] = value;
      });
      this.app.importState(stateObj);

      // Update snapshot metadata
      this.lastIncludedIndex = snapshot.lastIncludedIndex;
      this.lastIncludedTerm = snapshot.lastIncludedTerm;

      // Update cluster addresses
      this.clusterAddresses = snapshot.clusterAddresses.map(a => Address.fromInfo(a));

      // Start from snapshot boundary; apply remaining committed entries after log load
      this.lastApplied = this.lastIncludedIndex;
      this.commitIndex = Math.max(persistedCommit, this.lastIncludedIndex);

      this.logger.info(`Snapshot restored. lastIncludedIndex: ${this.lastIncludedIndex}`);
    }

    // Load log entries
    const persistedLog = this.storage.loadLog();
    if (persistedLog.length > 0) {
      // Filter out entries yang sudah ada di snapshot
      this.log = persistedLog.filter(entry => entry.index > this.lastIncludedIndex);
      this.logger.info(`Loaded ${this.log.length} log entries from disk`);
    }

    // Apply committed entries only up to persisted commit index (or snapshot)
    this.commitIndex = Math.max(this.commitIndex, persistedCommit);
    this.applyCommittedEntries();
    this.persistState();
  }

  getAddress(): Address { return this.address; }
  getNodeType(): NodeType { return this.nodeType; }
  isLeader(): boolean { return this.nodeType === NodeType.LEADER; }
  getLeaderAddress(): Address | null { return this.leaderAddress; }
}
