import { describe, expect, it } from 'vitest';

import {
  AssertionError,
  createRunContext,
  runDataQualityTransformation,
  runDag,
  schema,
  topologicalOrder,
} from '../src/index.js';
import type {
  Asset,
  Dag,
  DataQualityTransformation,
  Materialization,
  RetryPolicy,
  RunContext,
  SqlPort,
} from '../src/index.js';
import { runDagRequest } from '../src/workers/runner.js';
import { createStore } from '../src/store.js';

class FakeSql implements SqlPort {
  readonly calls: string[] = [];
  readonly queries: string[] = [];
  shouldFail = false;
  rows: unknown[] = [];

  async run(_statement: string): Promise<{ rowsAffected: number }> {
    this.calls.push(_statement);
    if (this.shouldFail) throw new Error('run failed');
    return { rowsAffected: 0 };
  }

  async runQuery(statement: string): Promise<unknown[]> {
    this.queries.push(statement);
    if (this.shouldFail) throw new Error('query failed');
    return this.rows;
  }
}

// Fails the first `failUntil` queries overall, then succeeds: every attempt
// re-runs the query from the top, exercising the step's retry policy.
class FlakySql implements SqlPort {
  readonly queries: string[] = [];
  constructor(private failUntil: number) {}
  async run(_statement: string): Promise<{ rowsAffected: number }> {
    return { rowsAffected: 0 };
  }
  async runQuery(_statement: string): Promise<unknown[]> {
    this.queries.push(_statement);
    if (this.queries.length <= this.failUntil) throw new Error('transient');
    return [{ id: 1 }];
  }
}

class RecordingTransport {
  readonly events: { eventType: string; inputs?: unknown[]; outputs?: unknown[] }[] = [];
  async send(event: { eventType: string; inputs?: unknown[]; outputs?: unknown[] }): Promise<void> {
    this.events.push(event);
  }
}

function asset(id: string, uri: string): Asset {
  return { id, uri, format: 'jsonl', location: 'lake' };
}

function checkStep(
  id: string,
  inputs: Asset[],
  query: string,
  opts?: {
    maxRows?: number;
    assert?: (rows: unknown[], ctx: RunContext) => void | Promise<void>;
    retry?: RetryPolicy;
  },
): DataQualityTransformation {
  return {
    id,
    inputs,
    kind: 'check',
    query,
    ...(opts?.maxRows === undefined ? {} : { maxRows: opts.maxRows }),
    ...(opts?.assert === undefined ? {} : { assert: opts.assert }),
    ...(opts?.retry === undefined ? {} : { retry: opts.retry }),
  };
}

function makeEventsCtx(): {
  ctx: RunContext;
  materializations: Materialization[];
  types: string[];
  transport: RecordingTransport;
} {
  const types: string[] = [];
  const materializations: Materialization[] = [];
  const transport = new RecordingTransport();
  const ctx = createRunContext({
    runId: 'run-1',
    attempt: 1,
    startedAt: '2026-01-01T00:00:00.000Z',
    transport: {
      send: async (event) => {
        types.push(event.eventType);
        await transport.send(event);
      },
    },
    recordMaterialization: async (m) => {
      materializations.push(m);
    },
  });
  return { ctx, materializations, types, transport };
}

describe('runDataQualityTransformation', () => {
  it('passes when the query returns no rows (maxRows defaults to 0)', async () => {
    const sql = new FakeSql();
    const { ctx, types, materializations } = makeEventsCtx();
    const step = checkStep('stale-rows', [asset('raw', 's3://bucket/raw')], 'SELECT * FROM raw WHERE stale');

    await runDataQualityTransformation(step, ctx, { sql });

    expect(sql.queries).toEqual(['SELECT * FROM raw WHERE stale']);
    expect(sql.calls).toHaveLength(0); // the check uses runQuery, not run
    expect(types).toEqual(['START', 'COMPLETE']);
    expect(materializations).toHaveLength(0); // a check produces no data
  });

  it('passes when rows are within maxRows', async () => {
    const sql = new FakeSql();
    sql.rows = [{ id: 1 }, { id: 2 }];
    const { ctx, types } = makeEventsCtx();
    const step = checkStep('violations', [], 'SELECT * FROM t WHERE bad', { maxRows: 2 });

    await runDataQualityTransformation(step, ctx, { sql });

    expect(types).toEqual(['START', 'COMPLETE']);
  });

  it('fails over maxRows with an AssertionError and does not retry', async () => {
    const sql = new FakeSql();
    sql.rows = [{ id: 1 }, { id: 2 }, { id: 3 }];
    const { ctx, types, materializations } = makeEventsCtx();
    const step = checkStep('violations', [], 'SELECT * FROM t WHERE bad', {
      maxRows: 0,
      retry: { attempts: 3, backoff: 'fixed', delayMs: 0 },
    });

    await expect(runDataQualityTransformation(step, ctx, { sql, sleep: async () => {} })).rejects.toBeInstanceOf(
      AssertionError,
    );
    expect(sql.queries).toHaveLength(1); // a deterministic violation is not retried
    expect(types).toEqual(['START', 'FAIL']);
    expect(materializations).toHaveLength(0);
  });

  it('fails with the maxRows detail', async () => {
    const sql = new FakeSql();
    sql.rows = [{ id: 1 }];
    const { ctx } = makeEventsCtx();
    const step = checkStep('violations', [], 'SELECT * FROM t WHERE bad', { maxRows: 0 });

    await expect(runDataQualityTransformation(step, ctx, { sql })).rejects.toThrow(
      'data quality check failed: violations: check "violations" returned 1 rows, maxRows is 0',
    );
  });

  it('passes with the predicate form when the predicate asserts ok', async () => {
    const sql = new FakeSql();
    sql.rows = [{ id: 1, amount: 10 }];
    const { ctx, types } = makeEventsCtx();
    const seen: unknown[][] = [];
    const step = checkStep('violations', [], 'SELECT * FROM t WHERE bad', {
      maxRows: 5,
      assert: (rows) => {
        seen.push(rows);
        if (rows.length > 0) ctx.assert({ id: 'non-empty', ok: true, detail: 'has violations but allowed' });
      },
    });

    await runDataQualityTransformation(step, ctx, { sql });

    expect(seen).toEqual([[{ id: 1, amount: 10 }]]);
    expect(types).toEqual(['START', 'COMPLETE']);
  });

  it('fails with the predicate form when the predicate asserts not ok', async () => {
    const sql = new FakeSql();
    sql.rows = [{ id: 1 }];
    const { ctx, types } = makeEventsCtx();
    const step = checkStep('violations', [], 'SELECT * FROM t WHERE bad', {
      maxRows: 5,
      assert: (_rows) => ctx.assert({ id: 'violations', ok: false, detail: 'found bad rows' }),
    });

    await expect(runDataQualityTransformation(step, ctx, { sql })).rejects.toThrow(
      'data quality check failed: violations: found bad rows',
    );
    expect(types).toEqual(['START', 'FAIL']);
  });

  it('fails the predicate form when the predicate throws directly', async () => {
    const sql = new FakeSql();
    sql.rows = [{ id: 1 }];
    const { ctx, types } = makeEventsCtx();
    const step = checkStep('violations', [], 'SELECT * FROM t WHERE bad', {
      maxRows: 5,
      assert: () => {
        throw new Error('boom');
      },
    });

    await expect(runDataQualityTransformation(step, ctx, { sql })).rejects.toThrow('boom');
    expect(types).toEqual(['START', 'FAIL']);
  });

  it('retries a failing query and then passes', async () => {
    const sql = new FlakySql(2); // fail the first 2 queries, succeed on the 3rd
    const { ctx, types } = makeEventsCtx();
    const step = checkStep('violations', [], 'SELECT * FROM t WHERE bad', {
      maxRows: 5,
      retry: { attempts: 3, backoff: 'fixed', delayMs: 0 },
    });

    await runDataQualityTransformation(step, ctx, { sql, sleep: async () => {} });

    expect(sql.queries).toHaveLength(3);
    expect(types).toEqual(['START', 'COMPLETE']);
  });

  it('fails the run when retries are exhausted', async () => {
    const sql = new FakeSql();
    sql.shouldFail = true;
    const { ctx, types, materializations } = makeEventsCtx();
    const step = checkStep('doomed', [], 'SELECT * FROM t WHERE bad', {
      retry: { attempts: 2, backoff: 'exp', delayMs: 0 },
    });

    await expect(runDataQualityTransformation(step, ctx, { sql, sleep: async () => {} })).rejects.toThrow(
      'query failed',
    );
    expect(sql.queries).toHaveLength(2);
    expect(types).toEqual(['START', 'FAIL']);
    expect(materializations).toHaveLength(0);
  });

  it('requires a SqlPort that implements runQuery', async () => {
    const { ctx, types } = makeEventsCtx();
    const step = checkStep('no-port', [], 'SELECT 1');
    await expect(runDataQualityTransformation(step, ctx, {})).rejects.toThrow(/deps\.sql/);
    expect(types).toEqual(['START', 'FAIL']);
  });

  it('emits lineage with the check inputs and no outputs', async () => {
    const sql = new FakeSql();
    const raw = asset('raw', 's3://bucket/raw');
    const { ctx, transport } = makeEventsCtx();
    const step = checkStep('violations', [raw], 'SELECT * FROM raw WHERE bad');

    await runDataQualityTransformation(step, ctx, { sql });

    const start = transport.events[0];
    expect(start?.eventType).toBe('START');
    expect(start?.inputs).toEqual([{ namespace: 's3://bucket', name: 'raw' }]);
    expect(start?.outputs).toEqual([]);
    const complete = transport.events[1];
    expect(complete?.eventType).toBe('COMPLETE');
    expect(complete?.inputs).toEqual([{ namespace: 's3://bucket', name: 'raw' }]);
    expect(complete?.outputs).toEqual([]);
  });
});

describe('runDag with check steps', () => {
  it('orders check steps after the steps producing their inputs', () => {
    const raw = asset('raw', 's3://bucket/raw');
    const enriched = asset('enriched', 's3://bucket/enriched');
    const validate = checkStep('validate', [enriched], 'SELECT * FROM enriched WHERE bad');
    const enrich = {
      id: 'enrich',
      inputs: [raw],
      output: enriched,
      kind: 'rows',
      execute: async () => [{ id: 1 }],
    };

    const order = topologicalOrder({ id: 'dag', steps: [validate, enrich] });
    expect(order.map((step) => step.id)).toEqual(['enrich', 'validate']);
  });

  it('orchestrates a mixed row + SQL + check dag in topological order', async () => {
    const s3 = new (class {
      readonly objects = new Map<string, string>();
      puts = 0;
      async headObject(): Promise<{ found: boolean }> {
        return { found: false };
      }
      async putObject(): Promise<void> {
        this.puts += 1;
      }
    })();
    const sql = new FakeSql();
    sql.rows = [];
    const raw = asset('raw', 's3://bucket/raw');
    const enriched = asset('enriched', 's3://bucket/enriched');
    const mart = {
      ...asset('mart', 's3://bucket/mart'),
      schema: schema({ version: '1', columns: [{ name: 'total', type: 'number' }] }),
    };
    const report = asset('report', 's3://bucket/report');

    const order: string[] = [];
    const enrich = {
      id: 'enrich',
      inputs: [raw],
      output: enriched,
      kind: 'rows',
      execute: async () => {
        order.push('enrich');
        return [{ id: 1 }];
      },
    };
    const aggregate = {
      id: 'aggregate',
      inputs: [enriched],
      output: mart,
      kind: 'sql',
      statements: ['CREATE TABLE mart AS SELECT 1 AS total'],
    };
    const validate = checkStep('validate', [mart], 'SELECT * FROM mart WHERE total < 0', {
      maxRows: 0,
    });
    const summarize = {
      id: 'summarize',
      inputs: [mart],
      output: report,
      kind: 'rows',
      execute: async (input) => {
        order.push('summarize');
        expect(input).toEqual({ rowsAffected: 0 });
        return [{ total: 1 }];
      },
    };

    const dag: Dag = { id: 'mixed', steps: [validate, aggregate, enrich, summarize] };
    const { ctx } = makeEventsCtx();
    const result = await runDag(dag, null, ctx, { publish: { s3 }, sql });

    expect(topologicalOrder(dag).map((step) => step.id)).toEqual([
      'enrich',
      'aggregate',
      'validate',
      'summarize',
    ]); // check runs after its producer, before consumers
    expect(order).toEqual(['enrich', 'summarize']);
    expect(sql.queries).toEqual(['SELECT * FROM mart WHERE total < 0']);
    expect(result).toEqual([{ total: 1 }]);
    expect(s3.puts).toBe(2); // only the row stages write; the SQL stage and the check write nothing
  });

  it('check-only dag runs every check and returns no output', async () => {
    const sql = new FakeSql();
    sql.rows = [];
    const step = checkStep('validate', [], 'SELECT 1 WHERE false');
    const { ctx } = makeEventsCtx();
    const result = await runDag({ id: 'monitor', steps: [step] }, null, ctx, { sql });

    expect(result).toBeUndefined();
    expect(sql.queries).toEqual(['SELECT 1 WHERE false']);
  });

  it('runDagRequest runs a check stage, records the run, and no materialization', async () => {
    const sql = new FakeSql();
    sql.rows = [{ id: 1 }];
    const step = checkStep('violations', [], 'SELECT * FROM t WHERE bad', { maxRows: 0 });

    const store = createStore();
    const result = await runDagRequest({ id: 'nightly', steps: [step] }, store, { input: null }, { sql });

    expect(result.status).toBe('FAIL');
    expect(result.materializations).toHaveLength(0);
    const run = await store.getRun(result.runId);
    expect(run?.status).toBe('FAIL');
  });
});
