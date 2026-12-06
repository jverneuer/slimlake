/**
 * AWS Lambda Web Function adapter. `toWebHandler` returns a dependency-free
 * Node HTTP request listener; `startWebServer` binds it to the endpoint the
 * Lambda runtime advertises in `AWS_LAMBDA_HTTP_ENDPOINT`.
 */

import { createServer } from 'node:http';
import type { IncomingMessage, ServerResponse } from 'node:http';
import type { Server } from 'node:http';

import type { Dag } from '../core.js';
import { errorMessage } from '../runtime.js';
import type { RuntimeDependencies } from '../runtime.js';
import type { Store } from '../store.js';
import { parseJsonBody, runDagRequest } from './runner.js';

export type WebRequestHandler = (req: IncomingMessage, res: ServerResponse) => Promise<void>;

function endpointFromEnv(): string | undefined {
  const value = process.env.AWS_LAMBDA_HTTP_ENDPOINT;
  return value === undefined || value.length === 0 ? undefined : value;
}

function sendJson(res: ServerResponse, statusCode: number, payload: unknown): void {
  const body = JSON.stringify(payload);
  res.writeHead(statusCode, {
    'content-type': 'application/json',
    'content-length': Buffer.byteLength(body),
  });
  res.end(body);
}

function readBody(req: IncomingMessage): Promise<string> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    req.on('data', (chunk: Buffer) => {
      chunks.push(chunk);
    });
    req.on('end', () => {
      resolve(Buffer.concat(chunks).toString('utf8'));
    });
    req.on('error', reject);
  });
}

function pathOf(req: IncomingMessage): string {
  try {
    return new URL(req.url ?? '/', 'http://localhost').pathname;
  } catch {
    return '/';
  }
}

/** Node HTTP request listener routing `POST /run` through the shared runner. */
export function toWebHandler(
  dag: Dag,
  store: Store,
  deps: RuntimeDependencies | undefined = undefined,
): WebRequestHandler {
  return async (req, res) => {
    const path = pathOf(req);
    const method = req.method ?? 'GET';

    if (method === 'GET' && (path === '/' || path === '/health')) {
      sendJson(res, 200, { status: 'ok', endpoint: endpointFromEnv() ?? null });
      return;
    }

    if (method === 'POST' && path === '/run') {
      try {
        const body = await readBody(req);
        const request = parseJsonBody(body);
        const result = await runDagRequest(dag, store, request, deps);
        sendJson(res, result.status === 'COMPLETE' ? 200 : 500, result);
      } catch (error) {
        sendJson(res, 400, { status: 'BAD_REQUEST', error: errorMessage(error) });
      }
      return;
    }

    sendJson(res, 404, { status: 'NOT_FOUND', path });
  };
}

export interface WebServerHandle {
  server: Server;
  endpoint: string;
}

/**
 * Bind the web handler to `AWS_LAMBDA_HTTP_ENDPOINT` (falling back to
 * `127.0.0.1:8080`). Returns the listening server so callers can close it.
 */
export function startWebServer(
  dag: Dag,
  store: Store,
  deps: RuntimeDependencies | undefined = undefined,
): WebServerHandle {
  const endpoint = endpointFromEnv() ?? '127.0.0.1:8080';
  const url = new URL(endpoint.includes('://') ? endpoint : `http://${endpoint}`);
  const server = createServer(toWebHandler(dag, store, deps));
  server.listen({
    host: url.hostname,
    port: url.port.length === 0 ? 8080 : Number(url.port),
  });
  return { server, endpoint };
}
