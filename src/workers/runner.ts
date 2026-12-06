/**
 * Shared request runner for the Event Function and Web Function adapters: the
 * same body, the same run semantics, the same store.
 */

import { randomUUID } from 'node:crypto';

import type { Dag, Materialization } from '../core.js';
import { errorMessage, runDag, createRunContext } from '../runtime.js';
import type { RuntimeDependencies } from '../runtime.js';
import type { Store } from '../store.js';

export interface RunnerRequest {
  runId?: unknown;
  parentRunId?: unknown;
  attempt?: unknown;
  input?: unknown;
}

export interface RunnerResult {
  runId: string;
  status: 'COMPLETE' | 'FAIL';
  output?: unknown;
  error?: string;
  materializations: Materialization[];
}

/** Parse a JSON object body, rejecting arrays and scalars. */
export function parseJsonBody(body: string | null | undefined): RunnerRequest {
  if (body === null || body === undefined || body.trim().length === 0) return {};
  const parsed: unknown = JSON.parse(body);
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
    throw new Error('request body must be a JSON object');
  }
  return parsed as RunnerRequest;
}

function normalizeParentRunId(value: unknown): string | undefined {
  return typeof value === 'string' && value.length > 0 ? value : undefined;
}

function normalizeAttempt(value: unknown): number {
  return typeof value === 'number' && Number.isInteger(value) && value > 0 ? value : 1;
}

/** Run a DAG for one request and record the run's final status. */
export async function runDagRequest(
  dag: Dag,
  store: Store,
  request: RunnerRequest,
  deps: RuntimeDependencies | undefined = undefined,
): Promise<RunnerResult> {
  const startedAt = new Date().toISOString();
  const runId = typeof request.runId === 'string' && request.runId.length > 0
    ? request.runId
    : randomUUID();
  const parentRunId = normalizeParentRunId(request.parentRunId);
  const attempt = normalizeAttempt(request.attempt);
  const parent = parentRunId === undefined ? {} : { parentRunId };

  const materializations: Materialization[] = [];
  const ctx = createRunContext({
    runId,
    attempt,
    startedAt,
    ...parent,
    transport: store.transport,
    recordMaterialization: async (m) => {
      materializations.push(m);
      await store.recordMaterialization(m);
    },
  });

  await store.recordRun({
    runId,
    jobId: dag.id,
    status: 'RUNNING',
    startedAt,
    attempt,
    ...parent,
  });

  try {
    const output = await runDag(dag, request.input, ctx, deps);
    await store.recordRun({
      runId,
      jobId: dag.id,
      status: 'COMPLETE',
      startedAt,
      endedAt: new Date().toISOString(),
      attempt,
      ...parent,
    });
    return { runId, status: 'COMPLETE', output, materializations };
  } catch (error) {
    try {
      await store.recordRun({
        runId,
        jobId: dag.id,
        status: 'FAIL',
        startedAt,
        endedAt: new Date().toISOString(),
        attempt,
        ...parent,
      });
    } catch {
      // Recording the failure is best effort; the original error wins.
    }
    return { runId, status: 'FAIL', error: errorMessage(error), materializations };
  }
}
