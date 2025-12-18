/**
 * RpcClient - JSON-RPC Client untuk komunikasi antar node
 */

import * as http from 'http';
import { Address } from './Address';
import { CONFIG } from './types';

export class RpcClient {
  private reqId = 0;

  /** Kirim request JSON-RPC ke node lain */
  async send<T>(addr: Address, method: string, params?: unknown): Promise<T> {
    return new Promise((resolve, reject) => {
      const timeout = setTimeout(() => reject(new Error('Timeout')), CONFIG.RPC_TIMEOUT);

      const data = JSON.stringify({
        jsonrpc: '2.0',
        method,
        params,
        id: ++this.reqId,
      });

      const req = http.request({
        hostname: addr.ip,
        port: addr.port,
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
      }, (res) => {
        let body = '';
        res.on('data', chunk => body += chunk);
        res.on('end', () => {
          clearTimeout(timeout);
          try {
            const json = JSON.parse(body);
            if (json.error) reject(new Error(json.error.message));
            else resolve(json.result as T);
          } catch (e) {
            reject(e);
          }
        });
      });

      req.on('error', (e) => {
        clearTimeout(timeout);
        reject(e);
      });

      req.write(data);
      req.end();
    });
  }
}
