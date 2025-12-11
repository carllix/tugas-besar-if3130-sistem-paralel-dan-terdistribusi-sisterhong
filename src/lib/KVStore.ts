export class KVStore {
  private data: Map<string, string> = new Map();

  ping(): string {
    return 'PONG';
  }

  get(key: string): string {
    return this.data.get(key) ?? '';
  }

  set(key: string, value: string): string {
    this.data.set(key, value);
    return 'OK';
  }

  strln(key: string): number {
    return this.data.get(key)?.length ?? 0;
  }

  del(key: string): string {
    const value = this.data.get(key) ?? '';
    this.data.delete(key);
    return value;
  }

  append(key: string, value: string): string {
    const existing = this.data.get(key) ?? '';
    this.data.set(key, existing + value);
    return 'OK';
  }
}

export function parseCommand(commandStr: string): {
  type: string;
  key?: string;
  value?: string
} {
  const parts = commandStr.trim().split(/\s+/);
  const type = parts[0]?.toLowerCase();

  switch (type) {
    case 'ping':
      return { type: 'ping' };

    case 'get':
      if (!parts[1]) throw new Error('GET memerlukan key');
      return { type: 'get', key: parts[1] };

    case 'set':
      if (!parts[1] || !parts[2]) throw new Error('SET memerlukan key dan value');
      return { type: 'set', key: parts[1], value: parts.slice(2).join(' ') };

    case 'strln':
      if (!parts[1]) throw new Error('STRLN memerlukan key');
      return { type: 'strln', key: parts[1] };

    case 'del':
      if (!parts[1]) throw new Error('DEL memerlukan key');
      return { type: 'del', key: parts[1] };

    case 'append':
      if (!parts[1] || !parts[2]) throw new Error('APPEND memerlukan key dan value');
      return { type: 'append', key: parts[1], value: parts.slice(2).join(' ') };

    default:
      throw new Error(`Command tidak dikenal: ${type}`);
  }
}

export function executeCommand(
  store: KVStore,
  command: { type: string; key?: string; value?: string }
): string {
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
    default:
      return '';
  }
}
