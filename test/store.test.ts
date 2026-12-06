import { describe, expect, it } from 'vitest';

import { createStore } from '../src/index.js';
import type { Materialization } from '../src/index.js';

function materialization(runId: string, assetId: string, digest: string): Materialization {
  return {
    runId,
    assetId,
    schemaVersion: '1',
    rows: 2,
    bytes: 10,
    digest,
    publishedAt: '2026-01-01T00:00:00.000Z',
  };
}

describe('createStore (in-memory)', () => {
  it('records and fetches a run with its materializations', async () => {
    const store = createStore();
    await store.recordRun({
      runId: 'r1',
      jobId: 'job-a',
      status: 'RUNNING',
      startedAt: '2026-01-01T00:00:00.000Z',
      attempt: 1,
    });
    await store.recordMaterialization(materialization('r1', 'asset-1', 'digest-1'));

    const run = await store.getRun('r1');
    expect(run?.status).toBe('RUNNING');
    expect(run?.jobId).toBe('job-a');
    expect(run?.materializations).toEqual([materialization('r1', 'asset-1', 'digest-1')]);
    expect(await store.getRun('missing')).toBeUndefined();
  });

  it('lists runs newest-first and filters by status, job and limit', async () => {
    const store = createStore();
    await store.recordRun({
      runId: 'r1',
      jobId: 'job-a',
      status: 'COMPLETE',
      startedAt: '2026-01-01T00:00:00.000Z',
      attempt: 1,
    });
    await store.recordRun({
      runId: 'r2',
      jobId: 'job-b',
      status: 'FAIL',
      startedAt: '2026-01-02T00:00:00.000Z',
      attempt: 1,
    });
    await store.recordRun({
      runId: 'r3',
      jobId: 'job-a',
      status: 'COMPLETE',
      startedAt: '2026-01-03T00:00:00.000Z',
      attempt: 1,
    });

    expect((await store.listRuns()).map((run) => run.runId)).toEqual(['r3', 'r2', 'r1']);
    expect((await store.listRuns({ status: 'COMPLETE' })).map((run) => run.runId)).toEqual([
      'r3',
      'r1',
    ]);
    expect((await store.listRuns({ jobId: 'job-a' })).map((run) => run.runId)).toEqual(['r3', 'r1']);
    expect((await store.listRuns({ limit: 2 })).map((run) => run.runId)).toEqual(['r3', 'r2']);
  });

  it('overwrites a run record when the status is updated', async () => {
    const store = createStore();
    const base = { runId: 'r1', jobId: 'job-a', startedAt: '2026-01-01T00:00:00.000Z', attempt: 1 };
    await store.recordRun({ ...base, status: 'RUNNING' });
    await store.recordRun({ ...base, status: 'COMPLETE', endedAt: '2026-01-01T00:01:00.000Z' });

    const run = await store.getRun('r1');
    expect(run?.status).toBe('COMPLETE');
    expect(run?.endedAt).toBe('2026-01-01T00:01:00.000Z');
  });

  it('rejects a materialization for an unknown run', async () => {
    const store = createStore();
    await expect(store.recordMaterialization(materialization('nope', 'a', 'd'))).rejects.toThrow(
      /unknown run/,
    );
  });

  it('falls back to a noop lineage transport when nothing is configured', () => {
    const store = createStore();
    expect(store.transport).toBeDefined();
  });
});
