import { Address } from './models/Address';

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

  console.log(`Starting Raft node at ${address}`);
  if (contactAddress) {
    console.log(`Joining cluster via ${contactAddress}`);
  } else {
    console.log('No contact address provided, starting as initial leader');
  }
  console.log('');
}

main().catch(error => {
  console.error('Fatal error:', error);
  process.exit(1);
});
