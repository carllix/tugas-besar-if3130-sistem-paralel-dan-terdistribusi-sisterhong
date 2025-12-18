import { Address } from './Address';
import { NodeType } from './types';

export class Logger {
  constructor(private address: Address, private nodeType: NodeType) {}

  setNodeType(type: NodeType): void {
    this.nodeType = type;
  }

  private getTime(): string {
    return new Date().toTimeString().split(' ')[0];
  }

  private getTypeColor(): string {
    switch (this.nodeType) {
      case NodeType.LEADER: return '\x1b[32m';     
      case NodeType.CANDIDATE: return '\x1b[33m'; 
      default: return '\x1b[36m';                
    }
  }

  info(msg: string): void {
    const color = this.getTypeColor();
    console.log(`[${this.getTime()}] [${this.address}] [${color}${this.nodeType}\x1b[0m] ${msg}`);
  }

  error(msg: string): void {
    console.log(`[${this.getTime()}] [${this.address}] [\x1b[31mERROR\x1b[0m] ${msg}`);
  }
}
