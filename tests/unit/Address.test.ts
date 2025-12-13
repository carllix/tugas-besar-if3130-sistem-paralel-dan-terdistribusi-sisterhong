import { Address, AddressInfo } from '../../src/lib/Address';

describe('Address', () => {
  describe('constructor', () => {
    it('should create address with ip and port', () => {
      const addr = new Address('127.0.0.1', 5001);
      expect(addr.ip).toBe('127.0.0.1');
      expect(addr.port).toBe(5001);
    });

    it('should create address with different ip and port', () => {
      const addr = new Address('192.168.1.1', 8080);
      expect(addr.ip).toBe('192.168.1.1');
      expect(addr.port).toBe(8080);
    });
  });

  describe('toString', () => {
    it('should convert to string format', () => {
      const addr = new Address('127.0.0.1', 5001);
      expect(addr.toString()).toBe('127.0.0.1:5001');
    });

    it('should work with implicit string conversion', () => {
      const addr = new Address('192.168.1.1', 3000);
      expect(`${addr}`).toBe('192.168.1.1:3000');
    });
  });

  describe('toJSON', () => {
    it('should convert to AddressInfo object', () => {
      const addr = new Address('127.0.0.1', 5001);
      const json = addr.toJSON();

      expect(json).toEqual({
        ip: '127.0.0.1',
        port: 5001
      });
    });

    it('should create serializable object', () => {
      const addr = new Address('192.168.1.1', 8080);
      const json = addr.toJSON();
      const serialized = JSON.stringify(json);
      const deserialized = JSON.parse(serialized);

      expect(deserialized.ip).toBe('192.168.1.1');
      expect(deserialized.port).toBe(8080);
    });
  });

  describe('equals', () => {
    it('should return true for same address', () => {
      const addr1 = new Address('127.0.0.1', 5001);
      const addr2 = new Address('127.0.0.1', 5001);

      expect(addr1.equals(addr2)).toBe(true);
    });

    it('should return false for different ip', () => {
      const addr1 = new Address('127.0.0.1', 5001);
      const addr2 = new Address('192.168.1.1', 5001);

      expect(addr1.equals(addr2)).toBe(false);
    });

    it('should return false for different port', () => {
      const addr1 = new Address('127.0.0.1', 5001);
      const addr2 = new Address('127.0.0.1', 5002);

      expect(addr1.equals(addr2)).toBe(false);
    });

    it('should return false for different ip and port', () => {
      const addr1 = new Address('127.0.0.1', 5001);
      const addr2 = new Address('192.168.1.1', 8080);

      expect(addr1.equals(addr2)).toBe(false);
    });
  });

  describe('fromString', () => {
    it('should parse valid address string', () => {
      const addr = Address.fromString('127.0.0.1:5001');

      expect(addr.ip).toBe('127.0.0.1');
      expect(addr.port).toBe(5001);
    });

    it('should parse different valid address', () => {
      const addr = Address.fromString('192.168.1.1:8080');

      expect(addr.ip).toBe('192.168.1.1');
      expect(addr.port).toBe(8080);
    });

    it('should throw error for invalid format - no colon', () => {
      expect(() => Address.fromString('127.0.0.1')).toThrow('Format alamat tidak valid');
    });

    it('should throw error for invalid format - multiple colons', () => {
      expect(() => Address.fromString('127.0.0.1:5001:extra')).toThrow('Format alamat tidak valid');
    });

    it('should throw error for invalid port - not a number', () => {
      expect(() => Address.fromString('127.0.0.1:abc')).toThrow('Port tidak valid');
    });

    it('should throw error for empty string', () => {
      expect(() => Address.fromString('')).toThrow('Format alamat tidak valid');
    });
  });

  describe('fromInfo', () => {
    it('should create address from AddressInfo', () => {
      const info: AddressInfo = { ip: '127.0.0.1', port: 5001 };
      const addr = Address.fromInfo(info);

      expect(addr.ip).toBe('127.0.0.1');
      expect(addr.port).toBe(5001);
    });

    it('should work with different info', () => {
      const info: AddressInfo = { ip: '192.168.1.1', port: 3000 };
      const addr = Address.fromInfo(info);

      expect(addr.ip).toBe('192.168.1.1');
      expect(addr.port).toBe(3000);
    });

    it('should roundtrip toJSON and fromInfo', () => {
      const original = new Address('127.0.0.1', 5001);
      const json = original.toJSON();
      const restored = Address.fromInfo(json);

      expect(restored.equals(original)).toBe(true);
    });
  });

  describe('edge cases', () => {
    it('should handle localhost', () => {
      const addr = Address.fromString('localhost:5001');
      expect(addr.ip).toBe('localhost');
      expect(addr.port).toBe(5001);
    });

    it('should handle IPv6 format (simplified)', () => {
      const addr = new Address('::1', 5001);
      expect(addr.ip).toBe('::1');
      expect(addr.port).toBe(5001);
    });

    it('should handle port 0', () => {
      const addr = new Address('127.0.0.1', 0);
      expect(addr.port).toBe(0);
    });

    it('should handle high port numbers', () => {
      const addr = new Address('127.0.0.1', 65535);
      expect(addr.port).toBe(65535);
    });
  });

  describe('equality and comparison', () => {
    it('should be symmetric', () => {
      const addr1 = new Address('127.0.0.1', 5001);
      const addr2 = new Address('127.0.0.1', 5001);

      expect(addr1.equals(addr2)).toBe(addr2.equals(addr1));
    });

    it('should be transitive', () => {
      const addr1 = new Address('127.0.0.1', 5001);
      const addr2 = new Address('127.0.0.1', 5001);
      const addr3 = new Address('127.0.0.1', 5001);

      expect(addr1.equals(addr2)).toBe(true);
      expect(addr2.equals(addr3)).toBe(true);
      expect(addr1.equals(addr3)).toBe(true);
    });

    it('should handle array of addresses', () => {
      const addr1 = new Address('127.0.0.1', 5001);
      const addr2 = new Address('127.0.0.1', 5002);
      const addr3 = new Address('127.0.0.1', 5001); // duplicate of addr1

      const addresses = [addr1, addr2, addr3];
      const unique = addresses.filter((addr, index) =>
        addresses.findIndex(a => a.equals(addr)) === index
      );

      expect(unique.length).toBe(2);
    });
  });
});
