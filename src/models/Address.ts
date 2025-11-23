export class Address {
  constructor(public readonly ip: string, public readonly port: number) {}

  toString(): string {
    return `${this.ip}:${this.port}`;
  }

  toURL(): string {
    return `http://${this.ip}:${this.port}`;
  }

  static fromString(addressStr: string): Address {
    const [ip, portStr] = addressStr.split(":");
    const port = parseInt(portStr, 10);

    if (!ip || isNaN(port)) {
      throw new Error(`Invalid address format: ${addressStr}`);
    }

    return new Address(ip, port);
  }
}
