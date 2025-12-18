import { RaftNode } from './lib/RaftNode';
import { Address } from './lib/Address';

function parseArgs(): { ip: string; port: number; contact?: string; publicAddress?: string } {
  const args = process.argv.slice(2);
  let ip = '127.0.0.1';
  let port = 5000;
  let contact: string | undefined;
  let publicAddress: string | undefined;

  for (let i = 0; i < args.length; i++) {
    switch (args[i]) {
      case '--ip':
      case '-i':
        ip = args[++i];
        break;
      case '--port':
      case '-p':
        port = parseInt(args[++i], 10);
        break;
      case '--contact':
      case '-c':
        contact = args[++i];
        break;
      case '--public-address':
        publicAddress = args[++i];
        break;
      case '--help':
      case '-h':
        console.log(`
Raft KV Store Server

Usage: npm run start:server -- [options]

Options:
  --ip, -i <ip>          IP address (default: 127.0.0.1)
  --port, -p <port>      Port (default: 5000)
  --public-address <ip:port>  Alamat publik untuk client (opsional)
  --contact, -c <addr>   Contact node untuk join cluster (ip:port)
  --help, -h             Tampilkan bantuan

Contoh:
  # Node pertama (jadi leader)
  npm run start:server -- --ip 127.0.0.1 --port 5001

  # Node lain (join cluster)
  npm run start:server -- --ip 127.0.0.1 --port 5002 --contact 127.0.0.1:5001
`);
        process.exit(0);
    }
  }

  return { ip, port, contact, publicAddress };
}

async function main(): Promise<void> {
  const { ip, port, contact, publicAddress } = parseArgs();

  console.log('='.repeat(50));
  console.log('Raft KV Store Server');
  console.log('='.repeat(50));
  console.log(`Address: ${ip}:${port}`);
  console.log(`Contact: ${contact || '(tidak ada - akan jadi leader)'}`);
  console.log('='.repeat(50));
  console.log('');

  const address = new Address(ip, port);
  const contactAddress = contact ? Address.fromString(contact) : undefined;
  const publicAddr = publicAddress ? Address.fromString(publicAddress) : undefined;
  const node = new RaftNode(address, contactAddress, publicAddr);

  const shutdown = async () => {
    console.log('\nMematikan server...');
    await node.stop();
    process.exit(0);
  };

  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);

  try {
    await node.start();
    console.log('Server berjalan. Tekan Ctrl+C untuk stop.\n');
  } catch (error) {
    console.error('Gagal start server:', error);
    process.exit(1);
  }
}

main().catch(console.error);
