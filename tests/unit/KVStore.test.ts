import { KVStore, parseCommand, executeCommand, executeTransaction } from '../../src/lib/KVStore';

describe('KVStore', () => {
  let store: KVStore;

  beforeEach(() => {
    store = new KVStore();
  });

  describe('ping', () => {
    it('should return PONG', () => {
      expect(store.ping()).toBe('PONG');
    });
  });

  describe('set and get', () => {
    it('should set and get a value', () => {
      expect(store.set('key1', 'value1')).toBe('OK');
      expect(store.get('key1')).toBe('value1');
    });

    it('should return empty string for non-existent key', () => {
      expect(store.get('nonexistent')).toBe('');
    });

    it('should overwrite existing value', () => {
      store.set('key1', 'value1');
      store.set('key1', 'value2');
      expect(store.get('key1')).toBe('value2');
    });

    it('should handle multi-word values', () => {
      store.set('key1', 'hello world');
      expect(store.get('key1')).toBe('hello world');
    });
  });

  describe('del', () => {
    it('should delete a key and return its value', () => {
      store.set('key1', 'value1');
      expect(store.del('key1')).toBe('value1');
      expect(store.get('key1')).toBe('');
    });

    it('should return empty string for non-existent key', () => {
      expect(store.del('nonexistent')).toBe('');
    });
  });

  describe('append', () => {
    it('should append to existing value', () => {
      store.set('key1', 'hello');
      expect(store.append('key1', ' world')).toBe('OK');
      expect(store.get('key1')).toBe('hello world');
    });

    it('should create new key if not exists', () => {
      expect(store.append('newkey', 'value')).toBe('OK');
      expect(store.get('newkey')).toBe('value');
    });

    it('should handle multiple appends', () => {
      store.set('key1', 'a');
      store.append('key1', 'b');
      store.append('key1', 'c');
      expect(store.get('key1')).toBe('abc');
    });
  });

  describe('strln', () => {
    it('should return length of value', () => {
      store.set('key1', 'hello');
      expect(store.strln('key1')).toBe(5);
    });

    it('should return 0 for non-existent key', () => {
      expect(store.strln('nonexistent')).toBe(0);
    });

    it('should return 0 for empty string', () => {
      store.set('key1', '');
      expect(store.strln('key1')).toBe(0);
    });
  });
});

describe('parseCommand', () => {
  it('should parse ping command', () => {
    expect(parseCommand('ping')).toEqual({ type: 'ping' });
  });

  it('should parse get command', () => {
    expect(parseCommand('get mykey')).toEqual({
      type: 'get',
      key: 'mykey'
    });
  });

  it('should parse set command', () => {
    expect(parseCommand('set mykey myvalue')).toEqual({
      type: 'set',
      key: 'mykey',
      value: 'myvalue'
    });
  });

  it('should parse set command with multi-word value', () => {
    expect(parseCommand('set mykey hello world')).toEqual({
      type: 'set',
      key: 'mykey',
      value: 'hello world'
    });
  });

  it('should parse del command', () => {
    expect(parseCommand('del mykey')).toEqual({
      type: 'del',
      key: 'mykey'
    });
  });

  it('should parse append command', () => {
    expect(parseCommand('append mykey value')).toEqual({
      type: 'append',
      key: 'mykey',
      value: 'value'
    });
  });

  it('should parse strln command', () => {
    expect(parseCommand('strln mykey')).toEqual({
      type: 'strln',
      key: 'mykey'
    });
  });

  it('should parse transaction command', () => {
    const result = parseCommand('transaction "set x 1; get x"');
    expect(result.type).toBe('transaction');
    expect(result.commands).toEqual(['set x 1', 'get x']);
  });

  it('should parse transaction without quotes', () => {
    const result = parseCommand('transaction set x 1; get x');
    expect(result.type).toBe('transaction');
    expect(result.commands?.length).toBeGreaterThan(0);
  });

  it('should throw error for invalid command', () => {
    expect(() => parseCommand('invalid')).toThrow('Command tidak dikenal');
  });

  it('should throw error for get without key', () => {
    expect(() => parseCommand('get')).toThrow('GET memerlukan key');
  });

  it('should allow set without explicit value (treated as empty string)', () => {
    expect(parseCommand('set key')).toEqual({ type: 'set', key: 'key', value: '' });
  });
});

describe('executeCommand', () => {
  let store: KVStore;

  beforeEach(() => {
    store = new KVStore();
  });

  it('should execute ping', () => {
    const result = executeCommand(store, { type: 'ping' });
    expect(result).toBe('PONG');
  });

  it('should execute set', () => {
    const result = executeCommand(store, { type: 'set', key: 'k', value: 'v' });
    expect(result).toBe('OK');
    expect(store.get('k')).toBe('v');
  });

  it('should execute get', () => {
    store.set('k', 'v');
    const result = executeCommand(store, { type: 'get', key: 'k' });
    expect(result).toBe('v');
  });

  it('should execute del', () => {
    store.set('k', 'v');
    const result = executeCommand(store, { type: 'del', key: 'k' });
    expect(result).toBe('v');
    expect(store.get('k')).toBe('');
  });

  it('should execute append', () => {
    store.set('k', 'hello');
    const result = executeCommand(store, { type: 'append', key: 'k', value: ' world' });
    expect(result).toBe('OK');
    expect(store.get('k')).toBe('hello world');
  });

  it('should execute strln', () => {
    store.set('k', 'hello');
    const result = executeCommand(store, { type: 'strln', key: 'k' });
    expect(result).toBe('5');
  });
});

describe('executeTransaction', () => {
  let store: KVStore;

  beforeEach(() => {
    store = new KVStore();
  });

  it('should execute all commands atomically', () => {
    const output = executeTransaction(store, [
      'set foo bar',
      'append foo baz',
      'strln foo',
    ]);

    expect(store.get('foo')).toBe('barbaz');
    expect(output).toContain('TRANSACTION OK');
    expect(output).toContain('strln foo');
  });

  it('should rollback state when a command fails', () => {
    store.set('foo', 'initial');

    expect(() => executeTransaction(store, [
      'set foo should-not-stick',
      'unknown command',
    ])).toThrow(/Transaction failed/);

    expect(store.get('foo')).toBe('initial');
  });
});

describe('executeTransaction', () => {
  let store: KVStore;

  beforeEach(() => {
    store = new KVStore();
  });

  it('should execute simple transaction', () => {
    const commands = ['set x 1', 'set y 2'];
    const result = executeTransaction(store, commands);

    expect(result).toContain('TRANSACTION OK');
    expect(result).toContain('2 commands');
    expect(store.get('x')).toBe('1');
    expect(store.get('y')).toBe('2');
  });

  it('should execute transaction with get and show results', () => {
    const commands = ['set x hello', 'get x'];
    const result = executeTransaction(store, commands);

    expect(result).toContain('TRANSACTION OK');
    expect(result).toContain('hello');
  });

  it('should rollback on error', () => {
    store.set('x', 'original');
    const commands = ['set x changed', 'invalid_command'];

    expect(() => executeTransaction(store, commands)).toThrow('Transaction failed');
    expect(store.get('x')).toBe('original'); // Should be rolled back
  });

  it('should prevent nested transactions', () => {
    const commands = ['set x 1', 'transaction "set y 2"'];

    expect(() => executeTransaction(store, commands)).toThrow('Nested transaction');
  });

  it('should execute complex transaction', () => {
    const commands = [
      'set counter 10',
      'append counter 20',
      'get counter',
      'strln counter'
    ];
    const result = executeTransaction(store, commands);

    expect(result).toContain('TRANSACTION OK');
    expect(result).toContain('4 commands');
    expect(result).toContain('1020'); // get result
    expect(result).toContain('4'); // strln result
    expect(store.get('counter')).toBe('1020');
  });

  it('should maintain atomicity - all or nothing', () => {
    const commands = ['set a 1', 'set b 2', 'get']; // invalid command to force failure

    expect(() => executeTransaction(store, commands)).toThrow();
    expect(store.get('a')).toBe(''); // Nothing should be committed
    expect(store.get('b')).toBe('');
  });
});
