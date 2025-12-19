export class KVStore {
  private data: Map<string, string> = new Map();

  ping(): string {
    return 'PONG';
  }

  get(key: string): string | undefined {
    return this.data.get(key);
  }

  set(key: string, value: string): string {
    this.data.set(key, value);
    return 'OK';
  }

  strln(key: string): number {
    return this.data.get(key)?.length ?? 0;
  }

  del(key: string): string | undefined {
    const value = this.data.get(key);
    this.data.delete(key);
    return value;
  }

  append(key: string, value: string): string {
    const existing = this.data.get(key) ?? '';
    this.data.set(key, existing + value);
    return 'OK';
  }

  // ===== Snapshot Support Methods =====

  /**
   * Export state sebagai plain object untuk serialization
   */
  exportState(): Record<string, string> {
    const state: Record<string, string> = {};
    this.data.forEach((value, key) => {
      state[key] = value;
    });
    return state;
  }

  /**
   * Import state dari plain object untuk restore dari snapshot
   */
  importState(state: Record<string, string>): void {
    this.data.clear();
    Object.entries(state).forEach(([key, value]) => {
      this.data.set(key, value);
    });
  }

  /**
   * Clear semua data (untuk testing)
   */
  clear(): void {
    this.data.clear();
  }
}

function parseQuotedValue(commandStr: string, commandType: string): { key: string; value: string } {
  const afterCommand = commandStr.substring(commandType.length).trim();

  const firstSpaceIndex = afterCommand.indexOf(' ');
  if (firstSpaceIndex === -1) {
    throw new Error(`${commandType.toUpperCase()} memerlukan key dan value`);
  }

  const key = afterCommand.substring(0, firstSpaceIndex);
  const rest = afterCommand.substring(firstSpaceIndex + 1).trim();

  if (!rest) {
    throw new Error(`${commandType.toUpperCase()} memerlukan value`);
  }

  let value: string;

  if (rest.startsWith('"')) {
    const closingQuoteIndex = rest.indexOf('"', 1);
    if (closingQuoteIndex === -1) {
      throw new Error(`${commandType.toUpperCase()}: Missing closing quote`);
    }
    value = rest.substring(1, closingQuoteIndex);
  } else if (rest.startsWith("'")) {
    const closingQuoteIndex = rest.indexOf("'", 1);
    if (closingQuoteIndex === -1) {
      throw new Error(`${commandType.toUpperCase()}: Missing closing quote`);
    }
    value = rest.substring(1, closingQuoteIndex);
  } else {
    value = rest;
  }

  return { key, value };
}

export function parseCommand(commandStr: string): {
  type: string;
  key?: string;
  value?: string;
  commands?: string[];
} {
  const parts = commandStr.trim().split(/\s+/);
  const type = parts[0]?.toLowerCase();

  switch (type) {
    case 'ping':
      return { type: 'ping' };

    case 'get':
      if (!parts[1]) throw new Error('GET memerlukan key');
      return { type: 'get', key: parts[1] };

    case 'set': {
      if (!parts[1]) throw new Error('SET memerlukan key dan value');
      const { key, value } = parseQuotedValue(commandStr, type);
      return { type: 'set', key, value };
    }

    case 'strln':
      if (!parts[1]) throw new Error('STRLN memerlukan key');
      return { type: 'strln', key: parts[1] };

    case 'del':
      if (!parts[1]) throw new Error('DEL memerlukan key');
      return { type: 'del', key: parts[1] };

    case 'append': {
      if (!parts[1]) throw new Error('APPEND memerlukan key dan value');
      const { key, value } = parseQuotedValue(commandStr, type);
      return { type: 'append', key, value };
    }

    case 'transaction': {
      const txContent = commandStr.substring(type.length).trim();
      if (!txContent) throw new Error('TRANSACTION memerlukan list command');

      const content = txContent.replace(/^["']|["']$/g, '');
      const commands = content.split(';').map(cmd => cmd.trim()).filter(cmd => cmd.length > 0);

      if (commands.length === 0) throw new Error('TRANSACTION memerlukan minimal 1 command');

      return { type: 'transaction', commands };
    }

    default:
      throw new Error(`Command tidak dikenal: ${type}`);
  }
}

export function executeCommand(
  store: KVStore,
  command: { type: string; key?: string; value?: string; commands?: string[] }
): string | undefined {
  switch (command.type) {
    case 'ping':
      return store.ping();
    case 'get':
      return store.get(command.key!); 
    case 'set':
      return store.set(command.key!, command.value!);
    case 'strln':
      return store.strln(command.key!).toString();
    case 'del':
      return store.del(command.key!);
    case 'append':
      return store.append(command.key!, command.value!);
    case 'transaction':
      return executeTransaction(store, command.commands!);
    default:
      return '';
  }
}

export function executeTransaction(store: KVStore, commandStrs: string[]): string {
  // Simpan snapshot untuk rollback
  const snapshot = new Map(store['data']);
  const results: string[] = [];

  try {
    // Execute semua command dalam transaction
    for (let i = 0; i < commandStrs.length; i++) {
      const cmdStr = commandStrs[i];
      const cmd = parseCommand(cmdStr);

      if (cmd.type === 'transaction') {
        throw new Error('Nested transaction tidak diperbolehkan');
      }

      const result = executeCommand(store, cmd);
      results.push(`[${i + 1}] ${cmdStr} : ${result}`);
    }

    return `TRANSACTION OK (${commandStrs.length} commands):\n` + results.join('\n');
  } catch (error) {
    // Rollback jika ada error
    store['data'] = snapshot;
    throw new Error(`Transaction failed: ${error instanceof Error ? error.message : error}`);
  }
}
