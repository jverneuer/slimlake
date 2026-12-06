/**
 * AWS Lambda Event Function adapter (API Gateway v2 / Function URL event).
 * The returned handler builds a `RunContext` and runs the DAG.
 */

import type { Dag } from '../core.js';
import { errorMessage } from '../runtime.js';
import type { RuntimeDependencies } from '../runtime.js';
import type { Store } from '../store.js';
import { parseJsonBody, runDagRequest } from './runner.js';
import type { RunnerRequest } from './runner.js';

/** The subset of an API Gateway v2 / Function URL event slimlake reads. */
export interface LambdaHttpRequest {
  rawPath?: string;
  headers?: Record<string, string | undefined>;
  body?: string | null;
  isBase64Encoded?: boolean;
  requestContext?: {
    http?: { method?: string };
  };
}

export interface LambdaHttpResponse {
  statusCode: number;
  headers?: Record<string, string>;
  body: string;
  isBase64Encoded?: boolean;
}

export type LambdaHandler = (event: LambdaHttpRequest) => Promise<LambdaHttpResponse>;

function jsonResponse(statusCode: number, payload: unknown): LambdaHttpResponse {
  return {
    statusCode,
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(payload),
  };
}

/** Wrap a DAG in an API Gateway v2 / Function URL Lambda handler. */
export function toLambdaHandler(
  dag: Dag,
  store: Store,
  deps: RuntimeDependencies | undefined = undefined,
): LambdaHandler {
  return async (event) => {
    let body = event.body ?? null;
    if (event.isBase64Encoded === true && body !== null) {
      body = Buffer.from(body, 'base64').toString('utf8');
    }
    let request: RunnerRequest;
    try {
      request = parseJsonBody(body);
    } catch (error) {
      return jsonResponse(400, { status: 'BAD_REQUEST', error: errorMessage(error) });
    }
    const result = await runDagRequest(dag, store, request, deps);
    return result.status === 'COMPLETE'
      ? jsonResponse(200, result)
      : jsonResponse(500, result);
  };
}
