import axios from 'axios';
import { Address } from './models/Address';
import { RaftNode } from './models/RaftNode';

function parseArgs(): {
  address: Address;
  contactAddress?: Address;
} {
  const args = process.argv.slice(2);

  if (args.length < 2) {
    console.error('Usage: node server.js <ip> <port> [contact_ip] [contact_port]');
    console.error('');
    console.error('Examples:');
    console.error('  # Start leader node');
    console.error('  node server.js 127.0.0.1 8001');
    console.error('');
    console.error('  # Start follower node');
    console.error('  node server.js 127.0.0.1 8002 127.0.0.1 8001');
    process.exit(1);
  }

  const [ip, portStr, contactIp, contactPortStr] = args;
  const port = parseInt(portStr, 10);

  if (isNaN(port) || port < 1 || port > 65535) {
    console.error(`Invalid port: ${portStr}`);
    process.exit(1);
  }

  const address = new Address(ip, port);
  let contactAddress: Address | undefined;

  if (contactIp && contactPortStr) {
    const contactPort = parseInt(contactPortStr, 10);
    if (isNaN(contactPort)) {
      console.error(`Invalid contact port: ${contactPortStr}`);
      process.exit(1);
    }
    contactAddress = new Address(contactIp, contactPort);
  }

  return { address, contactAddress };
}

async function main() {
  console.log('RAFT Server Started');
  console.log('='.repeat(30));
  console.log('');

  const { address, contactAddress } = parseArgs();
  
  const myUrl = `http://${address.ip}:${address.port}`;
  
  let contactUrl: string | undefined;
  if (contactAddress) {
      contactUrl = `http://${contactAddress.ip}:${contactAddress.port}`;
  }

  const node = new RaftNode(myUrl, contactUrl);
  console.log(`Node instance created for: ${node.address}`);

  if (contactUrl) {
      console.log(`Mencoba bergabung ke cluster via ${contactUrl}...`);
      try {
          await axios.post(`${contactUrl}/cluster/join`, {
              nodeAddress: myUrl
          });
          console.log("Berhasil mengirim request join.");
      } catch (error: any) {
          console.error("Gagal menghubungi contact node:", error.message);
      }
  }
}

main().catch(error => {
  console.error('Fatal error:', error);
  process.exit(1);
});
