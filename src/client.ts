import * as readline from 'readline';
import { Address, AddressInfo } from './lib/Address';
import { RpcClient } from './lib/RpcClient';

class Client {
  private rpc = new RpcClient();
  private server: Address | null = null;
  private knownNodes: Address[] = [];
  private rl: readline.Interface;
  private readonly MAX_REDIRECT_ATTEMPTS = 5;
  private readonly NODE_RETRY_COUNT = 3;
  private readonly RETRY_DELAY_MS = 500;

  constructor() {
    this.rl = readline.createInterface({
      input: process.stdin,
      output: process.stdout,
    });
  }

  private disconnect(): void {
    if (this.server) {
      console.log(`Memutus koneksi dari ${this.server}`);
    } else {
      console.log('Tidak sedang terhubung ke server mana pun');
    }
    this.server = null;
  }

  async start(initialServer?: string): Promise<void> {
    this.printHelp();

    if (initialServer) {
      await this.connect(initialServer);
    }

    this.prompt();
  }

  private isNotLeaderError(error?: string | null): boolean {
    if (!error) return false;
    return error.toLowerCase().includes('bukan leader');
  }

  private delay(ms: number): Promise<void> {
    return new Promise(resolve => setTimeout(resolve, ms));
  }

  private async sendWithRetry<T>(
    node: Address,
    method: string,
    params: object
  ): Promise<{ response: T | null; lastError: Error | null }> {
    let lastError: Error | null = null;

    for (let retry = 1; retry <= this.NODE_RETRY_COUNT; retry++) {
      try {
        const response = await this.rpc.send<T>(node, method, params);
        return { response, lastError: null };
      } catch (error) {
        lastError = error instanceof Error ? error : new Error(String(error));

        if (retry < this.NODE_RETRY_COUNT) {
          console.log(`Server ${node} tidak merespon (percobaan ${retry}/${this.NODE_RETRY_COUNT}): ${lastError.message}`);
          console.log(`Mencoba lagi dalam ${this.RETRY_DELAY_MS}ms...`);
          await this.delay(this.RETRY_DELAY_MS);
        } else {
          console.log(`Server ${node} tidak merespon setelah ${this.NODE_RETRY_COUNT} percobaan: ${lastError.message}`);
        }
      }
    }

    return { response: null, lastError };
  }

  private async findAvailableNodeExcluding(excludeNode?: Address): Promise<Address | null> {
    for (const node of this.knownNodes) {
      // Skip the excluded node
      if (excludeNode && node.equals(excludeNode)) {
        continue;
      }

      try {
        const response = await this.rpc.send<{ success: boolean }>(node, 'execute', { command: 'ping' });
        if (response) {
          console.log(`Menemukan node aktif: ${node}`);
          return node;
        }
      } catch {
        continue;
      }
    }
    return null;
  }

  private prompt(): void {
    const serverStr = this.server ? this.server.toString() : 'tidak terhubung';
    this.rl.question(`[${serverStr}]> `, async (input) => {
      await this.handleCommand(input.trim());
      this.prompt();
    });
  }

  private async handleCommand(input: string): Promise<void> {
    if (!input) return;

    const parts = input.split(/\s+/);
    const cmd = parts[0].toLowerCase();

    try {
      switch (cmd) {
        case 'connect':
          await this.connect(parts[1]);
          break;

        case 'ping':
          await this.execute('ping');
          break;

        case 'get':
          if (!parts[1]) { console.log('Usage: get <key>'); return; }
          await this.execute(`get ${parts[1]}`);
          break;

        case 'set':
          // if (!parts[1] || !parts[2]) { console.log('Usage: set <key> <value>'); return; } 
          //debug set key value:kosong, part[2] = value kosong
          if (!parts[1]) { console.log('Usage: set <key> <value>'); return; } 
          await this.execute(`set ${parts[1]} ${parts.slice(2).join(' ')}`);
          break;

        case 'strln':
          if (!parts[1]) { console.log('Usage: strln <key>'); return; }
          await this.execute(`strln ${parts[1]}`);
          break;

        case 'del':
          if (!parts[1]) { console.log('Usage: del <key>'); return; }
          await this.execute(`del ${parts[1]}`);
          break;

        case 'append':
          // if (!parts[1] || !parts[2]) { console.log('Usage: append <key> <value>'); return; }
          //debug append key value:kosong, part[2] = value kosong
          if (!parts[1]) { console.log('Usage: append <key> <value>'); return; }
          await this.execute(`append ${parts[1]} ${parts.slice(2).join(' ')}`);
          break;

        case 'transaction':
          if (!parts[1]) { console.log('Usage: transaction "<cmd1; cmd2; cmd3>"'); return; }
          await this.execute(input);
          break;

        case 'log':
          await this.requestLog();
          break;

        case 'cluster':
          await this.requestCluster();
          break;

        case 'remove':
          if (!parts[1]) { console.log('Usage: remove <ip:port>'); return; }
          await this.removeMember(parts[1]);
          break;

        case 'snapshot':
          await this.createSnapshot();
          break;

        case 'connect_node':
          if (!parts[1]) { console.log('Usage: connect_node <ip:port>'); return; }
          this.server = Address.fromString(parts[1]); 
          console.log(`Terhubung ke node: ${this.server}`);
          break;

        case 'add':
          if (!parts[1]) { console.log('Usage: add <ip:port>'); return; }
          await this.addMember(parts[1]);
          break;

        case 'exit':
        case 'quit':
          console.log('Sampai jumpa!');
          this.rl.close();
          process.exit(0);

        case 'disconnect':
          this.disconnect();
          break;

        case 'help':
        case '?':
          this.printHelp();
          break;

        default:
          console.log(`Perintah tidak dikenal: ${cmd}`);
      }
    } catch (error) {
      console.log(`Error: ${error instanceof Error ? error.message : error}`);
    }
  }

  private printHelp(): void {
    console.log('='.repeat(50));
    console.log('Raft KV Store Client');
    console.log('='.repeat(50));
    console.log('Perintah:');
    console.log('  connect <ip:port>     - Connect ke server');
    console.log('  ping                  - Cek koneksi');
    console.log('  get <key>             - Ambil value');
    console.log('  set <key> <value>     - Set value');
    console.log('  strln <key>           - Panjang string');
    console.log('  del <key>             - Hapus key');
    console.log('  append <key> <val>    - Append value');
    console.log('  transaction "<cmds>"  - Execute transaction (cmds separated by ;)');
    console.log('  log                   - Lihat log leader');
    console.log('  cluster               - Lihat daftar node cluster');
    console.log('  remove <ip:port>      - Hapus node dari cluster');
    console.log('  snapshot              - Create snapshot (leader only, for testing)');
    console.log('  disconnect            - Putuskan koneksi dari server aktif');
    console.log('  help / ?              - Tampilkan daftar perintah ini');
    console.log('  exit                  - Keluar');
    console.log('='.repeat(50));
    console.log('');
  }

  private async connect(serverAddr: string): Promise<void> {
    if (!serverAddr) {
      console.log('Usage: connect <ip:port>');
      return;
    }

    let target: Address;
    try {
      target = Address.fromString(serverAddr);
    } catch (error) {
      console.log(`Format alamat tidak valid: ${error instanceof Error ? error.message : error}`);
      return;
    }

    let attempts = 0;

    while (attempts < 5) {
      console.log(`Menghubungi ${target}...`);
      const { response } = await this.sendWithRetry<{
        success: boolean;
        leaderAddress?: AddressInfo;
        error?: string;
      }>(target, 'execute', { command: 'ping' });

      if (response) {
        if (response.success) {
          this.server = target;
          console.log(`Terhubung ke ${this.server}`);
          await this.fetchClusterInfo();
          return;
        }

        if (response.leaderAddress) {
          target = Address.fromInfo(response.leaderAddress);
          console.log(`Redirect ke leader: ${target}`);
          attempts++;
          continue;
        }

        console.log(`Gagal connect: ${response.error || 'Unknown error'}`);
        return;
      } else {
        // All retries failed, check if we have known nodes to try
        if (this.knownNodes.length > 0) {
          console.log(`Mencari node lain di cluster...`);
          const availableNode = await this.findAvailableNodeExcluding(target);
          if (availableNode) {
            target = availableNode;
            attempts++;
            continue;
          }
        }
        console.log(`Gagal connect ke ${target} setelah ${this.NODE_RETRY_COUNT} percobaan`);
        return;
      }
    }
  }

  private async addMember(addrStr: string): Promise<void> {
    if (!this.server) {
      console.log('Belum terhubung. Gunakan "connect <ip:port>"');
      return;
    }

    let targetAddr: Address;
    try {
      targetAddr = Address.fromString(addrStr);
    } catch {
      console.log('Format alamat tidak valid. Gunakan format ip:port');
      return;
    }

    let server = this.server;
    let attempts = 0;

    while (attempts < 5) {
      const { response } = await this.sendWithRetry<{
        success: boolean;
        clusterAddresses?: AddressInfo[];
        error?: string;
        leaderAddress?: AddressInfo;
      }>(server, 'apply_membership', { address: targetAddr.toJSON() });

      if (response) {
        if (response.success) {
          console.log(`Node ${targetAddr} berhasil ditambahkan ke cluster!`);
          if (response.clusterAddresses) {
            console.log('Cluster saat ini:');
            for (const addr of response.clusterAddresses) {
              console.log(`  - ${addr.ip}:${addr.port}`);
            }
          }
          return;
        } else if (response.leaderAddress) {
          server = Address.fromInfo(response.leaderAddress);
          console.log(`Redirect ke leader: ${server}`);
          this.server = server;
          attempts++;
        } else {
          console.log(`Gagal menambah member: ${response.error || 'Unknown error'}`);
          return;
        }
      } else {
        // All retries failed, try finding another node
        console.log(`Mencari node lain di cluster...`);
        const availableNode = await this.findAvailableNodeExcluding(server);
        if (availableNode) {
          this.server = availableNode;
          server = availableNode;
          await this.fetchClusterInfo(); // Update cluster info
          attempts++;
        } else {
          console.log('Tidak ada node aktif yang ditemukan');
          return;
        }
      }
    }
  }

  private async fetchClusterInfo(): Promise<void> {
    if (!this.server) return;

    let server = this.server;
    let attempts = 0;

    while (attempts < this.MAX_REDIRECT_ATTEMPTS) {
      try {
        const response = await this.rpc.send<{
          success: boolean;
          clusterAddresses?: AddressInfo[];
          leaderAddress?: AddressInfo;
          error?: string;
        }>(server, 'request_cluster', {});

        if (response.success && response.clusterAddresses) {
          this.knownNodes = response.clusterAddresses.map(addr => Address.fromInfo(addr));
          if (response.leaderAddress) {
            const leader = Address.fromInfo(response.leaderAddress);
            if (!leader.equals(this.server)) {
              this.server = leader;
              console.log(`Leader saat ini: ${this.server}`);
            }
          } else {
            this.server = server;
          }
          return;
        }

        if (response.leaderAddress) {
          server = Address.fromInfo(response.leaderAddress);
          if (!server.equals(this.server ?? server)) {
            console.log(`Redirect ke leader: ${server}`);
          }
          this.server = server;
          attempts++;
          continue;
        }

        if (this.isNotLeaderError(response.error)) {
          attempts++;
          continue;
        }

        return;
      } catch (error) {
        return;
      }
    }
  }


  private async execute(command: string, printResult = true): Promise<void> {
    if (!this.server) {
      console.log('Belum terhubung. Gunakan "connect <ip:port>"');
      return;
    }

    let server = this.server;
    let attempts = 0;

    while (attempts < 5) {
      const { response } = await this.sendWithRetry<{
        success: boolean;
        result?: string;
        error?: string;
        leaderAddress?: AddressInfo;
      }>(server, 'execute', { command });

      if (response) {
        if (response.success) {
          if (printResult) {
            const cmd = command.split(/\s+/)[0].toLowerCase();
            if (cmd === 'get' || cmd === 'del') {
              console.log(`"${response.result || ''}"`);
            } else {
              console.log(response.result || 'OK');
            }
          }
          return;
        } else if (response.leaderAddress) {
          server = Address.fromInfo(response.leaderAddress);
          console.log(`Redirect ke leader: ${server}`);
          this.server = server;
          attempts++;
        } else if (this.isNotLeaderError(response.error)) {
          console.log(`Server ${server} bukan leader, mencoba mencari leader baru...`);
          await this.fetchClusterInfo();
          if (this.server && !this.server.equals(server)) {
            server = this.server;
            attempts++;
            continue;
          } else {
            // Tidak mendapatkan info leader baru, coba cari node aktif lain
            const availableNode = await this.findAvailableNodeExcluding(server);
            if (availableNode) {
              this.server = availableNode;
              server = availableNode;
              attempts++;
              continue;
            }
          }
        } else {
          console.log(`Error: ${response.error || 'Unknown error'}`);
          return;
        }
      } else {
        console.log(`Mencari node lain di cluster...`);
        const availableNode = await this.findAvailableNodeExcluding(server);
        if (availableNode) {
          this.server = availableNode;
          server = availableNode;
          await this.fetchClusterInfo(); // Update cluster info
          attempts++;
        } else {
          console.log('Tidak ada node aktif yang ditemukan');
          return;
        }
      }
    }
  }

  private async requestLog(): Promise<void> {
    if (!this.server) {
      console.log('Belum terhubung. Gunakan "connect <ip:port>"');
      return;
    }

    let server = this.server;
    let attempts = 0;

    while (attempts < 5) {
      const { response } = await this.sendWithRetry<{
        success: boolean;
        formattedLog?: string[];
        error?: string;
        leaderAddress?: AddressInfo;
      }>(server, 'request_log', {});

      if (response) {
        if (response.success) {
          console.log('\n--- Log Leader ---');

          if (response.formattedLog && response.formattedLog.length > 0) {
            response.formattedLog.forEach(line => console.log(line));
          } else {
            console.log('(kosong)');
          }

          console.log('------------------\n');
          return;
        } else if (response.leaderAddress) {
          server = Address.fromInfo(response.leaderAddress);
          console.log(`Redirect ke leader: ${server}`);
          this.server = server;
          attempts++;
        } else {
          console.log(`Error: ${response.error || 'Unknown error'}`);
          return;
        }
      } else {
        // All retries failed, try finding another node
        console.log(`Mencari node lain di cluster...`);
        const availableNode = await this.findAvailableNodeExcluding(server);
        if (availableNode) {
          this.server = availableNode;
          server = availableNode;
          await this.fetchClusterInfo(); // Update cluster info
          attempts++;
        } else {
          console.log('Tidak ada node aktif yang ditemukan');
          return;
        }
      }
    }
  }

  private async requestCluster(): Promise<void> {
    if (!this.server) {
      console.log('Belum terhubung. Gunakan "connect <ip:port>"');
      return;
    }

    let server = this.server;
    let attempts = 0;

    while (attempts < 5) {
      const { response } = await this.sendWithRetry<{
        success: boolean;
        clusterAddresses?: AddressInfo[];
        leaderAddress?: AddressInfo;
        error?: string;
      }>(server, 'request_cluster', {});

      if (response) {
        if (response.success && response.clusterAddresses) {
          console.log(`\n--- Cluster Info ---`);
          console.log(`Leader: ${response.leaderAddress?.ip}:${response.leaderAddress?.port}`);
          console.log(`Total nodes: ${response.clusterAddresses.length}`);
          console.log('Nodes:');
          for (const addr of response.clusterAddresses) {
            const isLeader = response.leaderAddress &&
              addr.ip === response.leaderAddress.ip &&
              addr.port === response.leaderAddress.port;
            console.log(`  - ${addr.ip}:${addr.port}${isLeader ? ' (LEADER)' : ''}`);
          }
          console.log('--------------------\n');
          return;
        } else if (response.leaderAddress) {
          server = Address.fromInfo(response.leaderAddress);
          console.log(`Redirect ke leader: ${server}`);
          this.server = server;
          attempts++;
        } else {
          console.log(`Error: ${response.error || 'Unknown error'}`);
          return;
        }
      } else {
        // All retries failed, try finding another node
        console.log(`Mencari node lain di cluster...`);
        const availableNode = await this.findAvailableNodeExcluding(server);
        if (availableNode) {
          this.server = availableNode;
          server = availableNode;
          await this.fetchClusterInfo(); // Update cluster info
          attempts++;
        } else {
          console.log('Tidak ada node aktif yang ditemukan');
          return;
        }
      }
    }
  }

  private async removeMember(addrStr: string): Promise<void> {
    if (!this.server) {
      console.log('Belum terhubung. Gunakan "connect <ip:port>"');
      return;
    }

    let targetAddr: Address;
    try {
      targetAddr = Address.fromString(addrStr);
    } catch {
      console.log('Format alamat tidak valid. Gunakan format ip:port');
      return;
    }

    let server = this.server;
    let attempts = 0;

    while (attempts < 5) {
      const { response } = await this.sendWithRetry<{
        success: boolean;
        clusterAddresses?: AddressInfo[];
        error?: string;
        leaderAddress?: AddressInfo;
      }>(server, 'remove_member', { address: targetAddr.toJSON() });

      if (response) {
        if (response.success) {
          console.log(`Node ${targetAddr} berhasil dihapus dari cluster`);
          if (response.clusterAddresses) {
            console.log('Cluster saat ini:');
            for (const addr of response.clusterAddresses) {
              console.log(`  - ${addr.ip}:${addr.port}`);
            }
          }
          return;
        } else if (response.leaderAddress) {
          server = Address.fromInfo(response.leaderAddress);
          console.log(`Redirect ke leader: ${server}`);
          this.server = server;
          attempts++;
        } else {
          console.log(`Error: ${response.error || 'Unknown error'}`);
          return;
        }
      } else {
        // All retries failed, try finding another node
        console.log(`Mencari node lain di cluster...`);
        const availableNode = await this.findAvailableNodeExcluding(server);
        if (availableNode) {
          this.server = availableNode;
          server = availableNode;
          await this.fetchClusterInfo(); // Update cluster info
          attempts++;
        } else {
          console.log('Tidak ada node aktif yang ditemukan');
          return;
        }
      }
    }
  }

  private async createSnapshot(): Promise<void> {
    if (!this.server) {
      console.log('Belum terhubung. Gunakan "connect <ip:port>"');
      return;
    }

    try {
      const response = await this.rpc.send<{
        success: boolean;
        message: string;
        lastIncludedIndex?: number;
      }>(this.server, 'create_snapshot', {});

      console.log(response.message);
      if (response.lastIncludedIndex !== undefined) {
        console.log(`Last included index: ${response.lastIncludedIndex}`);
      }
    } catch (error) {
      console.log(`Error: ${error instanceof Error ? error.message : error}`);
    }
  }
}

function parseArgs(): { server?: string } {
  const args = process.argv.slice(2);
  let server: string | undefined;

  for (let i = 0; i < args.length; i++) {
    if (args[i] === '--server' || args[i] === '-s') {
      server = args[++i];
    } else if (args[i] === '--help' || args[i] === '-h') {
      console.log(`
Raft KV Store Client

Usage: npm run start:client -- [options]

Options:
  --server, -s <addr>  Alamat server (ip:port)
  --help, -h           Tampilkan bantuan
`);
      process.exit(0);
    }
  }

  return { server };
}

async function main(): Promise<void> {
  const { server } = parseArgs();
  const client = new Client();
  await client.start(server);
}

main().catch(console.error);
