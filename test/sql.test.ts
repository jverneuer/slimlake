import { createHash } from 'node:crypto';
import { describe, expect, it } from 'vitest';

import {
  GetQueryExecutionCommand,
  GetQueryResultsCommand,
  QueryExecutionState,
  StartQueryExecutionCommand,
} from '@aws-sdk/client-athena';
import type { AthenaClient as AthenaClientType } from '@aws-sdk/client-athena';

import {
  SchemaError,
  AthenaSqlPort,
  createRunContext,
  runDag,
  runSqlTransformation,
  schema,
  topologicalOrder,
} from '../src/index.js';
import type {
  Asset,
  Dag,
  Materialization,
  RetryPolicy,
  RunContext,
  SqlPort,
  SqlTransformation,
  Transformation,
} from '../src/index.js';
import { runDagRequest } from '../src/workers/runner.js';
import { createStore } from '../src/store.js';

class FakeSql implements SqlPort {
  readonly calls: string[] = [];
  shouldFail = false;
  rowsAffected = 1;

  async run(statement: string): Promise<{ rowsAffected: number }> {
    this.calls.push(statement);
    if (this.shouldFail) throw new Error('query failed');
    return { rowsAffected: this.rowsAffected };
  }
}

// Fails the first `failUntil` calls overall, then succeeds. Exercises the
// step's retry policy: every attempt re-runs every statement from the top.
class FlakySql implements SqlPort {
  readonly calls: string[] = [];
  constructor(private failUntil: number) {}
  async run(statement: string): Promise<{ rowsAffected: number }> {
    this.calls.push(statement);
    if (this.calls.length <= this.failUntil) throw new Error('transient');
    return { rowsAffected: 2 };
  }
}

class FakeS3 {
  readonly objects = new Map<string, string>();
  puts = 0;

  async headObject(params: { bucket: string; key: string }): Promise<{ found: boolean }> {
    return { found: this.objects.has(`${params.bucket}/${params.key}`) };
  }

  async putObject(params: {
    bucket: string;
    key: string;
    body: string;
    contentType: string;
  }): Promise<void> {
    this.puts += 1;
    this.objects.set(`${params.bucket}/${params.key}`, params.body);
  }
}

function asset(id: string, uri: string): Asset {
  return { id, uri, format: 'jsonl', location: 'lake' };
}

function sqlStep(
  id: string,
  inputs: Asset[],
  output: Asset,
  statements: string[],
  retry?: RetryPolicy,
): SqlTransformation {
  return { id, inputs, output, kind: 'sql', statements, ...(retry === undefined ? {} : { retry }) };
}

function rowStep(
  id: string,
  inputs: Asset[],
  output: Asset,
  execute: (input: unknown) => Promise<unknown>,
  retry?: RetryPolicy,
): Transformation<unknown, unknown> {
  return {
    id,
    inputs,
    output,
    kind: 'rows',
    execute,
    ...(retry === undefined ? {} : { retry }),
  };
}

// simpler: reuse emit capture directly
function makeEventsCtx(): {
  ctx: RunContext;
  materializations: Materialization[];
  types: string[];
} {
  const types: string[] = [];
  const materializations: Materialization[] = [];
  const ctx = createRunContext({
    runId: 'run-1',
    attempt: 1,
    startedAt: '2026-01-01T00:00:00.000Z',
    transport: {
      send: async (event: { eventType: string }) => {
        types.push(event.eventType);
      },
    },
    recordMaterialization: async (m) => {
      materializations.push(m);
    },
  });
  return { ctx, materializations, types };
}

describe('runSqlTransformation', () => {
  it('runs the statements in order', async () => {
    const sql = new FakeSql();
    const { ctx, types } = makeEventsCtx();
    const out = {
      ...asset('out', 's3://bucket/out'),
      schema: schema({ version: '1', columns: [{ name: 'x', type: 'number' }] }),
    };
    const step = sqlStep('load', [], out, [
      'CREATE TABLE t AS SELECT 1',
      'INSERT INTO t VALUES (2)',
    ]);

    await runSqlTransformation(step, ctx, { sql });

    expect(sql.calls).toEqual(['CREATE TABLE t AS SELECT 1', 'INSERT INTO t VALUES (2)']);
    expect(types).toEqual(['START', 'COMPLETE']);
  });

  it('retries failed statements under the step policy and then succeeds', async () => {
    const sql = new FlakySql(2); // fail the first 2 calls, succeed on the 3rd
    const { ctx, materializations, types } = makeEventsCtx();
    const out = {
      ...asset('out', 's3://bucket/out'),
      schema: schema({ version: '1', columns: [{ name: 'x', type: 'number' }] }),
    };
    const step = sqlStep('flaky', [], out, ['UPDATE t SET x = 1'], {
      attempts: 3,
      backoff: 'fixed',
      delayMs: 0,
    });

    await runSqlTransformation(step, ctx, { sql, sleep: async () => {} });

    expect(sql.calls).toHaveLength(3);
    expect(materializations).toHaveLength(1);
    const m = materializations[0];
    if (m === undefined) throw new Error('expected one materialization');
    expect(m.rows).toBe(2);
    // START/COMPLETE wrap the whole retry loop, not each attempt
    expect(sql.calls).toHaveLength(3);
    expect(types).toEqual(['START', 'COMPLETE']);
  });

  it('fails the run when retries are exhausted', async () => {
    const sql = new FakeSql();
    sql.shouldFail = true;
    const { ctx, materializations, types } = makeEventsCtx();
    const out = {
      ...asset('out', 's3://bucket/out'),
      schema: schema({ version: '1', columns: [{ name: 'x', type: 'number' }] }),
    };
    const step = sqlStep('doomed', [], out, ['DROP TABLE everything'], {
      attempts: 2,
      backoff: 'exp',
      delayMs: 0,
    });

    await expect(runSqlTransformation(step, ctx, { sql, sleep: async () => {} })).rejects.toThrow(
      'query failed',
    );
    expect(sql.calls).toHaveLength(2);
    expect(materializations).toHaveLength(0);
    expect(types).toEqual(['START', 'FAIL']);
  });

  it('records a materialization: digest of the joined statements, text-length bytes, summed rows', async () => {
    const sql = new FakeSql();
    sql.rowsAffected = 3;
    const statements = ['CREATE TABLE m AS SELECT 1', 'INSERT INTO m VALUES (2), (3)'];
    const out = {
      ...asset('out', 's3://bucket/out'),
      schema: schema({ version: '9', columns: [{ name: 'x', type: 'number' }] }),
    };
    const { ctx, materializations } = makeEventsCtx();
    await runSqlTransformation(sqlStep('mart', [], out, statements), ctx, { sql });

    const joined = statements.join('\n');
    expect(materializations).toHaveLength(1);
    const m = materializations[0];
    if (m === undefined) throw new Error('expected one materialization');
    expect(m.assetId).toBe('out');
    expect(m.schemaVersion).toBe('9');
    // two statements, each reporting 3 rows affected
    expect(m.rows).toBe(6);
    expect(m.bytes).toBe(Buffer.byteLength(joined, 'utf8'));
    expect(m.digest).toBe(createHash('sha256').update(joined, 'utf8').digest('hex'));
    expect(m.publishedAt).toBeTruthy();
  });

  it('requires the output asset to declare a schema', async () => {
    const sql = new FakeSql();
    const { ctx, types } = makeEventsCtx();
    const step = sqlStep('schema-less', [], asset('out', 's3://bucket/out'), ['SELECT 1']);

    await expect(runSqlTransformation(step, ctx, { sql })).rejects.toBeInstanceOf(SchemaError);
    expect(sql.calls).toHaveLength(0);
    // a declaration defect fails the step, so FAIL is emitted best-effort
    expect(types).toEqual(['FAIL']);
  });
});

describe('runDag with SQL steps', () => {
  it('orders SQL steps topologically by asset id, whatever the declaration order', () => {
    const s1 = asset('s1', 's3://bucket/s1');
    const s2 = asset('s2', 's3://bucket/s2');
    const s3 = asset('s3', 's3://bucket/s3');

    const load = sqlStep('load', [s1], s2, ['CREATE TABLE t AS SELECT 1']);
    const mart = sqlStep('mart', [s2], s3, ['CREATE TABLE m AS SELECT * FROM t']);

    const order = topologicalOrder({ id: 'dag', steps: [mart, load] });
    expect(order.map((step) => step.id)).toEqual(['load', 'mart']);
    expect(order[1]?.kind).toBe('sql');
  });

  it('orchestrates a mixed row + SQL dag in topological order; the SQL output is a marker', async () => {
    const s3 = new FakeS3();
    const sql = new FakeSql();
    sql.rowsAffected = 7;
    const raw = asset('raw', 's3://bucket/raw');
    const enriched = asset('enriched', 's3://bucket/enriched');
    const mart = {
      ...asset('mart', 's3://bucket/mart'),
      schema: schema({ version: '1', columns: [{ name: 'total', type: 'number' }] }),
    };
    const report = asset('report', 's3://bucket/report');

    const order: string[] = [];
    const enrich = rowStep('enrich', [raw], enriched, async () => {
      order.push('enrich');
      return [{ id: 1 }];
    });
    const aggregate = sqlStep('aggregate', [enriched], mart, ['CREATE TABLE mart AS SELECT * FROM enriched']);
    const summarize = rowStep('summarize', [mart], report, async (input) => {
      order.push('summarize');
      expect(input).toEqual({ rowsAffected: 7 });
      return [{ total: 1 }];
    });

    const dag: Dag = { id: 'mixed', steps: [summarize, aggregate, enrich] };
    const { ctx } = makeEventsCtx();
    const result = await runDag(dag, null, ctx, { publish: { s3 }, sql });

    expect(order).toEqual(['enrich', 'summarize']);
    expect(sql.calls).toEqual(['CREATE TABLE mart AS SELECT * FROM enriched']);
    expect(result).toEqual([{ total: 1 }]);
    // the SQL stage publishes nothing: only the two row stages write
    expect(s3.puts).toBe(2);
  });

  it('requires an injected SqlPort', async () => {
    const { ctx } = makeEventsCtx();
    const out = {
      ...asset('out', 's3://bucket/out'),
      schema: schema({ version: '1', columns: [{ name: 'x', type: 'number' }] }),
    };
    const step = sqlStep('no-port', [], out, ['SELECT 1']);
    await expect(runSqlTransformation(step, ctx, {})).rejects.toThrow(/deps\.sql/);
  });
});

describe('runDagRequest with SQL stages', () => {
  it('records one run and one materialization per stage', async () => {
    const s3 = new FakeS3();
    const sql = new FakeSql();
    sql.rowsAffected = 5;
    const raw = asset('raw', 's3://bucket/raw');
    const staged = asset('staged', 's3://bucket/staged');
    const mart = {
      ...asset('mart', 's3://bucket/mart'),
      schema: schema({ version: '1', columns: [{ name: 'x', type: 'number' }] }),
    };

    const load = rowStep('load', [raw], staged, async () => [{ id: 1 }]);
    const transform = sqlStep('transform', [staged], mart, ['CREATE TABLE mart AS SELECT 1']);

    const store = createStore();
    const result = await runDagRequest(
      { id: 'nightly', steps: [transform, load] },
      store,
      { input: null },
      { publish: { s3 }, sql },
    );

    expect(result.status).toBe('COMPLETE');
    expect(result.materializations).toHaveLength(2);
    const run = await store.getRun(result.runId);
    expect(run?.status).toBe('COMPLETE');
    expect(run?.materializations).toHaveLength(2);
    expect(run?.materializations.map((m) => m.assetId)).toEqual(['staged', 'mart']);
    const runs = await store.listRuns({ jobId: 'nightly' });
    expect(runs).toHaveLength(1);
  });
});

describe('AthenaSqlPort', () => {
  class FakeAthenaClient {
    readonly calls: string[] = [];
    state = QueryExecutionState.SUCCEEDED;
    stateChangeReason = '';
    pages: Array<{
      ResultSet?: {
        ResultSetMetadata?: { ColumnInfo?: Array<{ Name?: string }> };
        Rows?: Array<{ Data?: Array<{ VarCharValue?: string }> }>;
      };
      NextToken?: string;
    }> = [];

    async send(command: unknown): Promise<unknown> {
      this.calls.push(command.constructor.name);
      if (command instanceof StartQueryExecutionCommand) {
        return { QueryExecutionId: 'qe-1' };
      }
      if (command instanceof GetQueryExecutionCommand) {
        return {
          QueryExecution: { Status: { State: this.state, StateChangeReason: this.stateChangeReason } },
        };
      }
      if (command instanceof GetQueryResultsCommand) {
        return this.pages.shift() ?? { ResultSet: { Rows: [] } };
      }
      return {};
    }
  }

  function portWith(client: FakeAthenaClient): AthenaSqlPort {
    return new AthenaSqlPort({
      client: client as unknown as AthenaClientType,
      database: 'db',
      workgroup: 'wg',
      resultsLocation: 's3://bucket/results/',
      pollIntervalMs: 0,
    });
  }

  it('skips the header row even when ColumnInfo is present (Athena repeats it as row 0)', async () => {
    const client = new FakeAthenaClient();
    client.pages = [
      {
        ResultSet: {
          ResultSetMetadata: { ColumnInfo: [{ Name: 'id' }, { Name: 'amount' }] },
          Rows: [
            { Data: [{ VarCharValue: 'id' }, { VarCharValue: 'amount' }] }, // row 0: repeated header
            { Data: [{ VarCharValue: '1' }, { VarCharValue: '10' }] },
            { Data: [{ VarCharValue: '2' }, { VarCharValue: '20' }] },
          ],
        },
      },
    ];
    const rows = await portWith(client).runQuery('SELECT id, amount FROM t');

    expect(client.calls).toEqual([
      'StartQueryExecutionCommand',
      'GetQueryExecutionCommand',
      'GetQueryResultsCommand',
    ]);
    // column names come from ColumnInfo; row 0 is the repeated header, not data
    expect(rows).toEqual([
      { id: '1', amount: '10' },
      { id: '2', amount: '20' },
    ]);
  });

  it('falls back to the first result row as the column header when there is no metadata', async () => {
    const client = new FakeAthenaClient();
    client.pages = [
      {
        ResultSet: {
          Rows: [
            { Data: [{ VarCharValue: 'id' }, { VarCharValue: 'amount' }] },
            { Data: [{ VarCharValue: '1' }, { VarCharValue: '10' }] },
          ],
        },
      },
    ];
    const rows = await portWith(client).runQuery('SELECT id, amount FROM t');

    expect(rows).toEqual([{ id: '1', amount: '10' }]);
  });

  it('paginates on NextToken until the last page', async () => {
    const client = new FakeAthenaClient();
    client.pages = [
      {
        ResultSet: {
          ResultSetMetadata: { ColumnInfo: [{ Name: 'id' }] },
          Rows: [
            { Data: [{ VarCharValue: 'id' }] }, // row 0: repeated header
            { Data: [{ VarCharValue: '1' }] },
            { Data: [{ VarCharValue: '2' }] },
          ],
        },
        NextToken: 'token-2',
      },
      {
        ResultSet: {
          ResultSetMetadata: { ColumnInfo: [{ Name: 'id' }] },
          Rows: [{ Data: [{ VarCharValue: '3' }] }],
        },
      },
    ];
    const rows = await portWith(client).runQuery('SELECT id FROM t');

    expect(rows).toEqual([{ id: '1' }, { id: '2' }, { id: '3' }]);
    expect(client.calls.filter((name) => name === 'GetQueryResultsCommand')).toHaveLength(2);
  });

  it('falls back to the first result row as the column header when there is no metadata', async () => {
    const client = new FakeAthenaClient();
    client.pages = [
      {
        ResultSet: {
          Rows: [
            { Data: [{ VarCharValue: 'id' }, { VarCharValue: 'amount' }] },
            { Data: [{ VarCharValue: '1' }, { VarCharValue: '10' }] },
          ],
        },
      },
    ];
    const rows = await portWith(client).runQuery('SELECT id, amount FROM t');

    expect(rows).toEqual([{ id: '1', amount: '10' }]);
  });

  it('returns no rows for an empty result set', async () => {
    const client = new FakeAthenaClient();
    client.pages = [{ ResultSet: { ResultSetMetadata: { ColumnInfo: [{ Name: 'id' }] }, Rows: [] } }];
    const rows = await portWith(client).runQuery('SELECT id FROM t WHERE false');

    expect(rows).toEqual([]);
  });

  it('run still returns rowsAffected: 0 on success', async () => {
    const client = new FakeAthenaClient();
    const result = await portWith(client).run('CREATE TABLE t AS SELECT 1');

    expect(result).toEqual({ rowsAffected: 0 });
  });

  it('throws on a failed query, naming the execution and the reason', async () => {
    const client = new FakeAthenaClient();
    client.state = QueryExecutionState.FAILED;
    client.stateChangeReason = 'Invalid column';
    await expect(portWith(client).runQuery('SELECT nope FROM t')).rejects.toThrow(
      'Athena query qe-1 FAILED: Invalid column',
    );
  });

  it('throws on a cancelled query', async () => {
    const client = new FakeAthenaClient();
    client.state = QueryExecutionState.CANCELLED;
    await expect(portWith(client).run('DROP TABLE t')).rejects.toThrow('Athena query qe-1 CANCELLED: ');
  });
});
