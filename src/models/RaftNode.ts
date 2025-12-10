import express, { Request, Response } from 'express';
import bodyParser from 'body-parser';
import axios from 'axios';

export enum NodeState {
  FOLLOWER = 'FOLLOWER',
  CANDIDATE = 'CANDIDATE',
  LEADER = 'LEADER'
}

interface LogEntry {
  term: number;
  command: string;
  key: string;
  value: string;
}

interface RequestVoteBody {
  term: number;
  candidateId: string;
  lastLogIndex: number;
  lastLogTerm: number;
}

interface AppendEntriesBody {
  term: number;
  leaderId: string;
  prevLogIndex: number;
  prevLogTerm: number;
  entries: LogEntry[];
  leaderCommit: number;
  leaderPeers: string[];
}


export class RaftNode {
  public address: string;
  public peers: string[] = [];

  private currentTerm: number = 0;
  private votedFor: string | null = null;
  private log: LogEntry[] = [];

  private commitIndex: number = -1;
  private lastApplied: number = -1;
  private state: NodeState = NodeState.FOLLOWER;
  private leaderId: string | null = null;

  private nextIndex: Map<string, number> = new Map();
  private matchIndex: Map<string, number> = new Map();

  private kvStore: Map<string, string> = new Map();

  private electionTimeout: NodeJS.Timeout | null = null;
  private heartbeatInterval: NodeJS.Timeout | null = null;

  private pendingResponses: Map<number, Response> = new Map();

  constructor(address: string, initialPeer?: string) {
    this.address = address.startsWith('http') ? address : `http://${address}`;
    
    if (initialPeer) {
        const peerAddr = initialPeer.startsWith('http') ? initialPeer : `http://${initialPeer}`;
        this.peers.push(peerAddr);
    }

    this.initializeServer();
    this.resetElectionTimer();
  }

  private initializeServer() {
    const app = express();
    app.use(bodyParser.json());

    app.post('/execute', (req, res) => this.handleClientExecute(req, res));
    app.get('/request_log', (req, res) => this.handleClientRequestLog(req, res));
    app.post('/raft/request_vote', (req, res) => this.handleRequestVote(req, res));
    app.post('/raft/append_entries', (req, res) => this.handleAppendEntries(req, res));
    app.post('/cluster/join', (req, res) => this.handleJoinCluster(req, res));

    const url = new URL(this.address);
    const port = parseInt(url.port);

    app.listen(port, () => {
      console.log(`   Node berjalan di port ${port}`);
      console.log(`   State: ${this.state} | Term: ${this.currentTerm}`);
    });
  }

  private logData(msg: string) {
    console.log(`[${new Date().toISOString()}] [${this.state}] [Term:${this.currentTerm}] ${msg}`);
  }

  private resetElectionTimer() {
    if (this.electionTimeout) clearTimeout(this.electionTimeout);
    
    const timeoutDuration = Math.floor(Math.random() * 1500) + 1500;
    
    this.electionTimeout = setTimeout(() => {
      this.startElection();
    }, timeoutDuration);
  }

  private startElection() {
    if (this.state === NodeState.LEADER) return;

    this.state = NodeState.CANDIDATE;
    this.currentTerm++;
    this.votedFor = this.address;
    this.logData(`Menjadi CANDIDATE. Memulai pemilihan (Term ${this.currentTerm})`);

    let votesReceived = 1;
    const neededVotes = Math.floor((this.peers.length + 1) / 2) + 1;

    this.resetElectionTimer();

    this.peers.forEach(async (peer) => {
      try {
        const body: RequestVoteBody = {
          term: this.currentTerm,
          candidateId: this.address,
          lastLogIndex: this.log.length - 1,
          lastLogTerm: this.log.length > 0 ? this.log[this.log.length - 1].term : 0
        };

        const response = await axios.post(`${peer}/raft/request_vote`, body, { timeout: 1000 });
        
        if (response.data.term > this.currentTerm) {
          this.stepDown(response.data.term);
          return;
        }

        if (response.data.voteGranted && this.state === NodeState.CANDIDATE) {
          votesReceived++;
          this.logData(`Menerima suara dari ${peer}. Total: ${votesReceived}/${this.peers.length + 1}`);

          if (votesReceived >= neededVotes) {
            this.becomeLeader();
          }
        }
      } catch (error: any) {
      }
    });
  }

  private becomeLeader() {
    if (this.state !== NodeState.CANDIDATE) return;

    this.state = NodeState.LEADER;
    this.leaderId = this.address;
    this.logData("Node menjadi leader");

    this.peers.forEach(peer => {
        this.nextIndex.set(peer, 0);
        this.matchIndex.set(peer, -1);
    });

    if (this.electionTimeout) clearTimeout(this.electionTimeout);
    
    setTimeout(() => this.replicateLog(), 50);
    
    this.startHeartbeat();
  }

  private startHeartbeat() {
    this.heartbeatInterval = setInterval(() => {
      this.sendHeartbeat();
    }, 100); 
  }

  private sendHeartbeat() {
    this.peers.forEach(async (peer) => {
      const nextIdx = this.nextIndex.get(peer) ?? this.log.length;
      
      const prevLogIndex = nextIdx - 1;
      const prevLogTerm = prevLogIndex >= 0 ? this.log[prevLogIndex].term : 0;

      const payload: AppendEntriesBody = {
        term: this.currentTerm,
        leaderId: this.address,
        prevLogIndex: prevLogIndex,
        prevLogTerm: prevLogTerm,
        entries: [],
        leaderCommit: this.commitIndex,
        leaderPeers: [...this.peers, this.address]
      };

      try {
        const res = await axios.post(`${peer}/raft/append_entries`, payload, { timeout: 500 });
        
        if (res.data.term > this.currentTerm) {
            this.stepDown(res.data.term);
            return;
        }

        if (!res.data.success) {
            const currentNext = this.nextIndex.get(peer) || 1;
            this.nextIndex.set(peer, Math.max(0, currentNext - 1));
            // this.logData(`Heartbeat ditolak oleh ${peer}, nextIndex mundur ke ${this.nextIndex.get(peer)}`); //debug
            
            setTimeout(() => this.replicateLogToPeer(peer), 50);
        }
      } catch (err) {
      }
    });
  }

  private async replicateLog() {    
    const promises = this.peers.map(async (peer) => {
      return await this.replicateLogToPeer(peer);
    });

    const results = await Promise.all(promises);
    const successCount = results.filter(r => r === true).length;
        
    this.updateCommitIndex();
    
    return successCount;
  }

  private async replicateLogToPeer(peer: string): Promise<boolean> {
    const nextIdx = this.nextIndex.get(peer) ?? 0;
    const entriesToSend = this.log.slice(nextIdx);
    
    if (entriesToSend.length === 0) {
        return true;
    }
    
    const prevLogIndex = nextIdx - 1;
    const prevLogTerm = prevLogIndex >= 0 ? this.log[prevLogIndex].term : 0;

    // this.logData(`Mengirim ${entriesToSend.length} entries ke ${peer} (nextIdx=${nextIdx}, prevLogIdx=${prevLogIndex})`); //debug

    const payload: AppendEntriesBody = {
      term: this.currentTerm,
      leaderId: this.address,
      prevLogIndex: prevLogIndex,
      prevLogTerm: prevLogTerm,
      entries: entriesToSend,
      leaderCommit: this.commitIndex,
      leaderPeers: [...this.peers, this.address]
    };

    try {
      const res = await axios.post(`${peer}/raft/append_entries`, payload, { timeout: 1000 });
      
      if (res.data.term > this.currentTerm) {
          this.stepDown(res.data.term);
          return false;
      }

      if (res.data.success) {
          const newMatchIndex = prevLogIndex + entriesToSend.length;
          this.matchIndex.set(peer, newMatchIndex);
          this.nextIndex.set(peer, newMatchIndex + 1);
          // this.logData(`${peer} menerima log, matchIndex=${newMatchIndex}, nextIndex=${newMatchIndex + 1}`); //debug
          return true;
      } else {
          const currentNext = this.nextIndex.get(peer) ?? 1;
          const newNext = Math.max(0, currentNext - 1);
          this.nextIndex.set(peer, newNext);
          // this.logData(`${peer} menolak log (conflict), nextIndex mundur ke ${newNext}, retry...`); //debug
          
          return this.replicateLogToPeer(peer);
      }
    } catch (err: any) {
      // this.logData(`Gagal menghubungi ${peer}: ${err.message}`); //debug
      return false;
    }
  }

  private updateCommitIndex() {
    const needed = Math.floor((this.peers.length + 1) / 2) + 1;
    
    for (let N = this.log.length - 1; N > this.commitIndex; N--) {
        if (this.log[N].term !== this.currentTerm) continue;

        let count = 1; 
        this.peers.forEach(peer => {
            const peerMatchIndex = this.matchIndex.get(peer) ?? -1;
            if (peerMatchIndex >= N) {
                count++;
            }
        });

        if (count >= needed) {
            this.commitIndex = N;
            this.applyLogs();
            break;
        }
    }
  }

  private applyLogs() {
    while (this.lastApplied < this.commitIndex) {
        this.lastApplied++;
        const entry = this.log[this.lastApplied];
        
        const result = this.executeToStateMachine(entry);

        const clientRes = this.pendingResponses.get(this.lastApplied);
        if (clientRes) {
            clientRes.json({ 
                success: true, 
                result: result, 
                key: entry.key, 
                value: entry.value 
            });
            this.pendingResponses.delete(this.lastApplied);
        }
    }
  }

  private executeToStateMachine(entry: LogEntry): string {
      switch (entry.command) {
          case 'set':
              this.kvStore.set(entry.key, entry.value);
              return "OK";
          case 'append':
              const oldVal = this.kvStore.get(entry.key) || "";
              this.kvStore.set(entry.key, oldVal + entry.value);
              return "OK";
          case 'del':
              this.kvStore.delete(entry.key);
              return "OK";
          case 'get':
              return this.kvStore.get(entry.key) || "";
          case 'strln':
              const valToLen = this.kvStore.get(entry.key) || "";
              return valToLen.length.toString();
          case 'ping':
              return "PONG";
          default:
              return "UNKNOWN COMMAND";
      }
  }

  private stepDown(newTerm: number) {
    this.currentTerm = newTerm;
    this.state = NodeState.FOLLOWER;
    this.votedFor = null;
    this.leaderId = null;
    
    if (this.heartbeatInterval) clearInterval(this.heartbeatInterval);
    
    this.resetElectionTimer();
  }

  private handleRequestVote(req: Request, res: Response) {
    const body: RequestVoteBody = req.body;
    
    if (body.term < this.currentTerm) {
      return res.json({ term: this.currentTerm, voteGranted: false });
    }

    if (body.term > this.currentTerm) {
      this.stepDown(body.term);
    }

    if (this.votedFor === null || this.votedFor === body.candidateId) {
      this.votedFor = body.candidateId;
      this.resetElectionTimer();
      return res.json({ term: this.currentTerm, voteGranted: true });
    }

    return res.json({ term: this.currentTerm, voteGranted: false });
  }

  private handleAppendEntries(req: Request, res: Response) {
    const body: AppendEntriesBody = req.body;

    if (body.term < this.currentTerm) {
       return res.json({ term: this.currentTerm, success: false });
    }

    this.currentTerm = body.term;
    this.state = NodeState.FOLLOWER;
    this.leaderId = body.leaderId;
    this.resetElectionTimer();

    if (body.prevLogIndex >= 0) {
        if (this.log.length <= body.prevLogIndex) {
            return res.json({ term: this.currentTerm, success: false });
        }
        if (this.log[body.prevLogIndex].term !== body.prevLogTerm) {
            return res.json({ term: this.currentTerm, success: false });
        }
    }

    let index = body.prevLogIndex + 1;
    body.entries.forEach(entry => {
        if (index < this.log.length) {
             if (this.log[index].term !== entry.term) {
                 this.log = this.log.slice(0, index);
                 this.log.push(entry);
             }
        } else {
             this.log.push(entry);
        }
        index++;
    });

    if (body.leaderCommit > this.commitIndex) {
        this.commitIndex = Math.min(body.leaderCommit, this.log.length - 1);
        this.applyLogs();
    }

    if (body.leaderPeers) {
        body.leaderPeers.forEach(peerUrl => {
            if (peerUrl !== this.address && !this.peers.includes(peerUrl)) {
                this.peers.push(peerUrl);
            }
        });
    }

    return res.json({ term: this.currentTerm, success: true });
  }

  private async handleClientExecute(req: Request, res: Response) {
    if (this.state !== NodeState.LEADER) {
         res.json({ 
            success: false, 
            leaderId: this.leaderId, 
            message: "Not Leader" 
        });
    }

    const { command } = req.body;
    const parts = command.split(' ');
    const cmdType = parts[0].toLowerCase();
    const key = parts[1] || "";
    const value = parts.slice(2).join(' ') || "";

    const newEntry: LogEntry = {
        term: this.currentTerm,
        command: cmdType,
        key: key,
        value: value
    };

    this.log.push(newEntry);
    const entryIndex = this.log.length - 1;

    this.pendingResponses.set(entryIndex, res);
    
    const successCount = await this.replicateLog();
    const needed = Math.floor((this.peers.length + 1) / 2);
    if (successCount < needed) {
        this.logData(`Replikasi tidak mencapai mayoritas (${successCount}/${needed})`);
    }
    setTimeout(() => {
        if (this.pendingResponses.has(entryIndex)) {
            this.pendingResponses.delete(entryIndex);
            res.json({ 
                success: false, 
                message: "Replication timeout - not enough nodes responding" 
            });
        }
    }, 5000);
  }

  private handleClientRequestLog(_req: Request, res: Response) {
    return res.json({ 
        success: true, 
        log: this.log,
        term: this.currentTerm,
        commitIndex: this.commitIndex,
        lastApplied: this.lastApplied
    });
  }

  private handleJoinCluster(req: Request, res: Response) {
      const { nodeAddress } = req.body;
      
      if (!this.peers.includes(nodeAddress)) {
          this.peers.push(nodeAddress);
          if (this.state === NodeState.LEADER) {
              this.nextIndex.set(nodeAddress, 0); 
              this.matchIndex.set(nodeAddress, -1);
              
              setTimeout(() => this.replicateLog(), 200);
          }
      }
      
      return res.json({ success: true, peers: this.peers, leaderId: this.leaderId });
  }
}