import * as readline from "readline";
import axios from "axios";

class RaftClient {
  private currentServer: string;

  constructor(initialServer: string = "http://localhost:8001") {
    this.currentServer = initialServer;
  }

  async execute(command: string): Promise<void> {
    try {
      const response = await axios.post(
        `${this.currentServer}/execute`,
        { command },
        { timeout: 5000 }
      );

      if (response.data.success) {
        console.log(response.data.result);
      } else if (response.data.leaderId) {
        // Redirect to leader
        const newServer = `http://${response.data.leaderId}`;
        console.log(`[Redirecting to leader: ${response.data.leaderId}]`);
        this.currentServer = newServer;
        // Retry with leader
        await this.execute(command);
      } else {
        console.error(`Error: ${response.data.error || "Unknown error"}`);
      }
    } catch (error: any) {
      if (error.code === "ECONNREFUSED") {
        console.error(`Error: Cannot connect to ${this.currentServer}`);
        console.error("Make sure the server is running");
      } else if (error.code === "ETIMEDOUT") {
        console.error("Error: Request timed out");
      } else {
        console.error(`Error: ${error.message}`);
      }
    }
  }

  async getLog(): Promise<void> {
    try {
      const response = await axios.get(`${this.currentServer}/request_log`, {
        timeout: 5000,
      });

      if (response.data.success) {
        const log = response.data.log || [];
        if (log.length === 0) {
          console.log("Log is empty");
        } else {
          console.log(`\nLog (${log.length} entries):`);
          console.log("─".repeat(60));
          log.forEach((entry: any, index: number) => {
            console.log(`[${index}] Term:${entry.term} | ${entry.command}`);
          });
          console.log("─".repeat(60));
        }
      } else if (response.data.leaderId) {
        const newServer = `http://${response.data.leaderId}`;
        console.log(`[Redirecting to leader: ${response.data.leaderId}]`);
        this.currentServer = newServer;
        await this.getLog();
      } else {
        console.error("Error: Unable to get log");
      }
    } catch (error: any) {
      console.error(`Error: ${error.message}`);
    }
  }

  changeServer(address: string): void {
    if (!address.startsWith("http://")) {
      address = `http://${address}`;
    }
    this.currentServer = address;
    console.log(`Switched to server: ${this.currentServer}`);
  }

  getCurrentServer(): string {
    return this.currentServer;
  }
}

function printMenu() {
  console.clear();
  console.log("=".repeat(60));
  console.log("RAFT Client");
  console.log("=".repeat(60));
  console.log("");
  console.log("Available commands:");
  console.log("  ping                      - Test connection");
  console.log("  get <key>                 - Get value");
  console.log("  set <key> <value>         - Set value");
  console.log("  strln <key>               - Get value length");
  console.log("  del <key>                 - Delete key");
  console.log("  append <key> <value>      - Append to value");
  console.log("");
  console.log("Special commands:");
  console.log("  log                       - Show log entries");
  console.log("  server <ip:port>          - Change server");
  console.log("  help                      - Show this help");
  console.log("  exit                      - Exit client");
  console.log("");
  console.log("=".repeat(60));
  console.log("");
}

async function main() {
  printMenu();

  const args = process.argv.slice(2);
  const initialServer = args[0] || "http://localhost:8001";

  const client = new RaftClient(initialServer);
  console.log(`Connected to: ${client.getCurrentServer()}`);
  console.log("");

  const rl = readline.createInterface({
    input: process.stdin,
    output: process.stdout,
    prompt: "raft-client> ",
  });

  rl.prompt();

  rl.on("line", async (line: string) => {
    const input = line.trim();

    if (!input) {
      rl.prompt();
      return;
    }

    const [command, ...args] = input.split(" ");

    switch (command.toLowerCase()) {
      case "exit":
        rl.close();
        process.exit(0);
        break;

      case "help":
        printMenu();
        break;

      case "log":
        await client.getLog();
        break;

      case "server":
        if (args.length > 0) {
          client.changeServer(args[0]);
        } else {
          console.log(`Current server: ${client.getCurrentServer()}`);
        }
        break;

      case "clear":
        console.clear();
        break;

      default:
        await client.execute(input);
        break;
    }

    rl.prompt();
  });

  rl.on("close", () => {
    console.log("");
    console.log("Goodbye!");
    process.exit(0);
  });
}

main().catch((error) => {
  console.error("Fatal error:", error);
  process.exit(1);
});