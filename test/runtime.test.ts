import { describe, expect, it } from 'vitest';

import {
  AssertionError,
  SchemaError,
  createRunContext,
  runDag,
  runTransformation,
  schema,
  topologicalOrder,
} from '../src/index.js';
import type {
  Asset,
  Dag,
  GlueCatalogPort,
  Materialization,
  RunContext,
  RetryPolicy,
  Transformation,
} from '../src/index.js';
import type {
  LineageTransport,
  OpenLineageRunEvent,
  PartitionInput,
  S3ObjectPort,
  TableInput,
} from '../src/index.js';

class RecordingGlue implements GlueCatalogPort {
  created: string[] = [];
  updated: string[] = [];
  partitions: string[] = [];
  fail = false;

  async getTable(): Promise<{ found: boolean; columns: string[] }> {
    return { found: false, columns: [] };
  }

  async createTable(params: { database: string; input: TableInput }): Promise<void> {
    if (this.fail) throw new Error('AccessDenied: glue:CreateTable');
    this.created.push(`${params.database}.${params.input.Name ?? ''}`);
  }

  async updateTable(params: { database: string; input: TableInput }): Promise<void> {
    if (this.fail) throw new Error('AccessDenied: glue:UpdateTable');
    this.updated.push(`${params.database}.${params.input.Name ?? ''}`);
  }

  async createPartition(params: {
    database: string;
    table: string;
    input: PartitionInput;
  }): Promise<{ created: boolean }> {
    if (this.fail) throw new Error('AccessDenied: glue:CreatePartition');
    this.partitions.push(`${params.database}.${params.table}:${(params.input.Values ?? []).join('/')}`);
    return { created: true };
  }
}

class FakeS3 implements S3ObjectPort {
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

class RecordingTransport implements LineageTransport {
  readonly events: OpenLineageRunEvent[] = [];

  async send(event: OpenLineageRunEvent): Promise<void> {
    this.events.push(event);
  }
}

function makeCtx(): {
  ctx: RunContext;
  materializations: Materialization[];
  transport: RecordingTransport;
} {
  const transport = new RecordingTransport();
  const materializations: Materialization[] = [];
  const ctx = createRunContext({
    runId: 'run-1',
    attempt: 1,
    startedAt: '2026-01-01T00:00:00.000Z',
    transport,
    recordMaterialization: async (m) => {
      materializations.push(m);
    },
  });
  return { ctx, materializations, transport };
}

function asset(id: string, uri: string): Asset {
  return { id, uri, format: 'jsonl', location: 'lake' };
}

function makeTransformation<I, O>(
  id: string,
  inputs: Asset[],
  output: Asset,
  execute: (input: I, ctx: RunContext) => Promise<O>,
  retry?: RetryPolicy,
): Transformation<I, O> {
  return {
    id,
    inputs,
    output,
    kind: 'rows',
    execute,
    ...(retry === undefined ? {} : { retry }),
  };
}

const outputSchema = schema({
  version: '3',
  columns: [{ name: 'id', type: 'number' }],
});

describe('runTransformation', () => {
  it('publishes, records a materialization and emits COMPLETE', async () => {
    const s3 = new FakeS3();
    const { ctx, materializations, transport } = makeCtx();
    const output = { ...asset('curated', 's3://bucket/curated'), schema: outputSchema };
    const t = makeTransformation('enrich', [asset('raw', 's3://bucket/raw')], output, async () => [
      { id: 1 },
    ]);

    const result = await runTransformation(t, { anything: true }, ctx, { publish: { s3 } });

    expect(result).toEqual([{ id: 1 }]);
    expect(materializations).toHaveLength(1);
    expect(materializations[0]?.assetId).toBe('curated');
    expect(materializations[0]?.schemaVersion).toBe('3');
    expect(s3.puts).toBe(1);
    expect(transport.events.map((event) => event.eventType)).toEqual(['START', 'COMPLETE']);
    expect(transport.events[0]?.job.name).toBe('enrich');
    // START carries both the declared inputs and the output, per the OpenLineage spec.
    expect(transport.events[0]?.inputs.map((d) => d.name)).toEqual(['raw']);
    expect(transport.events[0]?.outputs.map((d) => d.name)).toEqual(['curated']);
    expect(transport.events[1]?.inputs.map((d) => d.name)).toEqual(['raw']);
    expect(transport.events[1]?.outputs.map((d) => d.name)).toEqual(['curated']);
  });

  it('registers a Glue table AND its partitions for the published dataset', async () => {
    const s3 = new FakeS3();
    const glue = new RecordingGlue();
    const { ctx, transport } = makeCtx();
    // the partition column is declared in the schema too (as the lake assets do)
    const partitionedSchema = schema({
      version: '1',
      columns: [
        { name: 'id', type: 'number' },
        { name: 'dt', type: 'string' },
      ],
    });
    const output = {
      ...asset('curated', 's3://bucket/lake/curated'),
      schema: partitionedSchema,
      partition: ['dt'],
    };
    const t = makeTransformation('enrich', [asset('raw', 's3://bucket/raw')], output, async () => [
      { id: 1, dt: '2026-12-06' },
    ]);

    await runTransformation(t, null, ctx, { publish: { s3 }, catalog: { glue } });

    expect(glue.created).toEqual(['lake.curated']);
    // a partitioned table with no catalog partitions returns nothing
    expect(glue.partitions).toEqual(['lake.curated:2026-12-06']);
    expect(transport.events.map((event) => event.eventType)).toEqual(['START', 'COMPLETE']);
  });

  it('fails the run when the Glue registration fails', async () => {
    const s3 = new FakeS3();
    const glue = new RecordingGlue();
    glue.fail = true;
    const { ctx, transport } = makeCtx();
    const output = { ...asset('curated', 's3://bucket/lake/curated'), schema: outputSchema };
    const t = makeTransformation('enrich', [], output, async () => [{ id: 1 }]);

    await expect(runTransformation(t, null, ctx, { publish: { s3 }, catalog: { glue } })).rejects.toThrow(
      'AccessDenied',
    );
    expect(transport.events.map((event) => event.eventType)).toEqual(['START', 'FAIL']);
  });

  it('does not register a table when the catalog dependency is absent and SLIMLAKE_CATALOG=off', async () => {
    const previous = process.env['SLIMLAKE_CATALOG'];
    process.env['SLIMLAKE_CATALOG'] = 'off';
    try {
      const s3 = new FakeS3();
      const { ctx } = makeCtx();
      const output = { ...asset('curated', 's3://bucket/lake/curated'), schema: outputSchema };
      const t = makeTransformation('enrich', [], output, async () => [{ id: 1 }]);
      await expect(runTransformation(t, null, ctx, { publish: { s3 } })).resolves.toEqual([{ id: 1 }]);
    } finally {
      if (previous === undefined) delete process.env['SLIMLAKE_CATALOG'];
      else process.env['SLIMLAKE_CATALOG'] = previous;
    }
  });

  it('throws a failing assertion and never publishes', async () => {
    const s3 = new FakeS3();
    const { ctx, materializations, transport } = makeCtx();
    const t = makeTransformation('checked', [], asset('out', 's3://bucket/out'), async (_input, c) => {
      c.assert({ id: 'rows-non-empty', ok: false, detail: 'zero rows' });
      return [];
    });

    await expect(runTransformation(t, null, ctx, { publish: { s3 } })).rejects.toBeInstanceOf(
      AssertionError,
    );
    expect(s3.puts).toBe(0);
    expect(materializations).toHaveLength(0);
    expect(transport.events.map((event) => event.eventType)).toEqual(['START', 'FAIL']);
    expect(transport.events[1]?.errorMessage?.message).toContain('rows-non-empty');
  });

  it('validates the output and never publishes', async () => {
    const s3 = new FakeS3();
    const { ctx, transport } = makeCtx();
    const output = { ...asset('out', 's3://bucket/out'), schema: outputSchema };
    const t = makeTransformation('bad-output', [], output, async () => [{ id: 'not-a-number' }]);

    await expect(runTransformation(t, null, ctx, { publish: { s3 } })).rejects.toBeInstanceOf(
      SchemaError,
    );
    expect(s3.puts).toBe(0);
    expect(transport.events.map((event) => event.eventType)).toEqual(['START', 'FAIL']);
  });

  it('validates the input before executing', async () => {
    const s3 = new FakeS3();
    const { ctx, transport } = makeCtx();
    const inputSchema = schema({ version: '1', columns: [{ name: 'id', type: 'number' }] });
    const inputAsset = { ...asset('raw', 's3://bucket/raw'), schema: inputSchema };
    let executed = false;
    const t = makeTransformation('guarded', [inputAsset], asset('out', 's3://bucket/out'), async () => {
      executed = true;
      return [{ id: 1 }];
    });

    await expect(runTransformation(t, { id: 'nope' }, ctx, { publish: { s3 } })).rejects.toBeInstanceOf(
      SchemaError,
    );
    expect(executed).toBe(false);
    expect(s3.puts).toBe(0);
    expect(transport.events.map((event) => event.eventType)).toEqual(['START', 'FAIL']);
  });

  it('validates every row of an array input', async () => {
    const s3 = new FakeS3();
    const { ctx } = makeCtx();
    const inputSchema = schema({ version: '1', columns: [{ name: 'id', type: 'number' }] });
    const inputAsset = { ...asset('raw', 's3://bucket/raw'), schema: inputSchema };
    let received: unknown;
    const t = makeTransformation<unknown, { id: number }[]>(
      'batch',
      [inputAsset],
      asset('out', 's3://bucket/out'),
      async (input) => {
        received = input;
        return [{ id: 1 }];
      },
    );

    await runTransformation(t, [{ id: 1 }, { id: 2 }], ctx, { publish: { s3 } });
    expect(received).toEqual([{ id: 1 }, { id: 2 }]);
    await expect(
      runTransformation(t, [{ id: 'bad' }], ctx, { publish: { s3 } }),
    ).rejects.toBeInstanceOf(SchemaError);
  });

  it('retries transient failures and succeeds', async () => {
    const s3 = new FakeS3();
    const { ctx } = makeCtx();
    let calls = 0;
    const t = makeTransformation(
      'flaky',
      [],
      asset('out', 's3://bucket/out'),
      async () => {
        calls += 1;
        if (calls < 3) throw new Error('transient');
        return [{ id: 1 }];
      },
      { attempts: 3, backoff: 'fixed', delayMs: 0 },
    );

    const result = await runTransformation(t, null, ctx, {
      publish: { s3 },
      sleep: async () => {},
    });

    expect(calls).toBe(3);
    expect(result).toEqual([{ id: 1 }]);
    expect(s3.puts).toBe(1);
  });

  it('rethrows the last error after exhausting retries without publishing', async () => {
    const s3 = new FakeS3();
    const { ctx } = makeCtx();
    let calls = 0;
    const t = makeTransformation(
      'doomed',
      [],
      asset('out', 's3://bucket/out'),
      async () => {
        calls += 1;
        throw new Error(`failure ${calls}`);
      },
      { attempts: 2, backoff: 'exp', delayMs: 0 },
    );

    await expect(runTransformation(t, null, ctx, { publish: { s3 }, sleep: async () => {} })).rejects.toThrow(
      'failure 2',
    );
    expect(calls).toBe(2);
    expect(s3.puts).toBe(0);
  });

  it('does not retry a failing assertion', async () => {
    const s3 = new FakeS3();
    const { ctx } = makeCtx();
    let calls = 0;
    const t = makeTransformation(
      'assert-once',
      [],
      asset('out', 's3://bucket/out'),
      async (_input, c) => {
        calls += 1;
        c.assert({ id: 'always-false', ok: false });
        return [];
      },
      { attempts: 5, backoff: 'fixed', delayMs: 0 },
    );

    await expect(runTransformation(t, null, ctx, { publish: { s3 }, sleep: async () => {} })).rejects.toBeInstanceOf(
      AssertionError,
    );
    expect(calls).toBe(1);
  });
});

describe('runDag', () => {
  const a1 = asset('a1', 's3://bucket/a1');
  const a2 = asset('a2', 's3://bucket/a2');
  const a3 = asset('a3', 's3://bucket/a3');

  it('runs steps in topological order and feeds outputs downstream', async () => {
    const s3 = new FakeS3();
    const { ctx } = makeCtx();
    const order: string[] = [];
    const step1 = makeTransformation('step1', [a1], a2, async () => {
      order.push('step1');
      return { v: 1 };
    });
    const step2 = makeTransformation('step2', [a2], a3, async (input) => {
      order.push('step2');
      const value = input as { v: number };
      return { v: value.v + 1 };
    });
    const dag: Dag = { id: 'dag-1', steps: [step2, step1] };

    const result = await runDag(dag, [{ v: 0 }], ctx, { publish: { s3 } });

    expect(order).toEqual(['step1', 'step2']);
    expect(result).toEqual({ v: 2 });
    expect(s3.puts).toBe(2);
  });

  it('rejects a cyclic dag', () => {
    const step1 = makeTransformation('s1', [a2], a1, async () => ({}));
    const step2 = makeTransformation('s2', [a1], a2, async () => ({}));
    const dag: Dag = { id: 'cyclic', steps: [step1, step2] };
    expect(() => topologicalOrder(dag)).toThrow(/cycle/);
  });
});

describe('createRunContext', () => {
  it('assert throws with the check id and detail', () => {
    const { ctx } = makeCtx();
    try {
      ctx.assert({ id: 'freshness', ok: false, detail: 'stale' });
      throw new Error('expected assert to throw');
    } catch (error) {
      expect(error).toBeInstanceOf(AssertionError);
      expect((error as AssertionError).checkId).toBe('freshness');
      expect((error as AssertionError).detail).toBe('stale');
    }
  });

  it('propagates the parent run id into emitted events', async () => {
    const transport = new RecordingTransport();
    const ctx = createRunContext({
      runId: 'child-run',
      parentRunId: 'parent-run',
      attempt: 2,
      startedAt: '2026-01-01T00:00:00.000Z',
      transport,
      recordMaterialization: async () => {},
    });

    await ctx.emit({ eventType: 'COMPLETE', runId: 'child-run', job: { namespace: 'n', name: 'j' } });

    expect(transport.events[0]?.run.runId).toBe('child-run');
    expect(transport.events[0]?.run.facets?.parent?.run.runId).toBe('parent-run');
  });
});
