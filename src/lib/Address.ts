export interface AddressInfo {
  ip: string;
  port: number;
}

export class Address implements AddressInfo {
  public readonly ip: string;
  public readonly port: number;

  constructor(ip: string, port: number) {
    this.ip = ip;
    this.port = port;
  }

  static fromString(addressStr: string): Address {
    const parts = addressStr.split(':');
    if (parts.length !== 2 || !parts[0]) {
      throw new Error(`Format alamat tidak valid: ${addressStr}`);
    }
    const port = parseInt(parts[1], 10);
    if (isNaN(port) || port < 0 || port > 65535) {
      throw new Error(`Port tidak valid: ${parts[1]}`);
    }
    return new Address(parts[0], port);
  }

  static fromInfo(info: AddressInfo): Address {
    return new Address(info.ip, info.port);
  }

  toString(): string {
    return `${this.ip}:${this.port}`;
  }

  toJSON(): AddressInfo {
    return { ip: this.ip, port: this.port };
  }

  equals(other: Address | AddressInfo | null | undefined): boolean {
    if (!other) return false;
    return this.ip === other.ip && this.port === other.port;
  }
}
