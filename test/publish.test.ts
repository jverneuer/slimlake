import { createHash } from 'node:crypto';
import { describe, expect, it } from 'vitest';

import { buildObjectKey, digestRows, publishRows, schema } from '../src/index.js';
import type { Asset, RunContext } from '../src/index.js';
import type { S3ObjectPort } from '../src/index.js';

class FakeS3 implements S3ObjectPort {
  readonly objects = new Map<string, string>();
  heads = 0;
  puts = 0;
  deletes = 0;

  async headObject(params: { bucket: string; key: string }): Promise<{ found: boolean }> {
    this.heads += 1;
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

  async listObjects(params: { bucket: string; prefix: string }): Promise<string[]> {
    const root = `${params.bucket}/`;
    return [...this.objects.keys()]
      .filter((key) => key.startsWith(root + params.prefix))
      .map((key) => key.slice(root.length));
  }

  async deleteObject(params: { bucket: string; key: string }): Promise<void> {
    this.deletes += 1;
    this.objects.delete(`${params.bucket}/${params.key}`);
  }
}

function ctx(): RunContext {
  return {
    runId: 'run-1',
    attempt: 1,
    startedAt: '2026-01-01T00:00:00.000Z',
    emit: async () => {},
    recordMaterialization: async () => {},
    assert: () => {},
  };
}

function asset(overrides: {
  id?: string;
  uri?: string;
  format?: Asset['format'];
  partition?: string[];
  schema?: Asset['schema'];
  mode?: Asset['mode'];
} = {}): Asset {
  return {
    id: overrides.id ?? 'events',
    uri: overrides.uri ?? 's3://bucket/raw',
    format: overrides.format ?? 'jsonl',
    location: 'lake',
    ...(overrides.partition === undefined ? {} : { partition: overrides.partition }),
    ...(overrides.schema === undefined ? {} : { schema: overrides.schema }),
    ...(overrides.mode === undefined ? {} : { mode: overrides.mode }),
  };
}

const rows = [{ id: 1, name: 'a' }, { id: 2, name: 'b' }];

describe('publishRows', () => {
  it('is idempotent: same rows land on one key and one write', async () => {
    const s3 = new FakeS3();
    const first = await publishRows(asset(), rows, ctx(), { s3 });
    const second = await publishRows(asset(), rows, ctx(), { s3 });

    expect(second.digest).toBe(first.digest);
    expect(s3.puts).toBe(1);
    expect(s3.heads).toBe(2);
    expect([...s3.objects.keys()]).toEqual([`bucket/raw/part-${first.digest}.jsonl`]);
  });

  it("mode 'latest' keeps ONE object per partition across re-publishes", async () => {
    const s3 = new FakeS3();
    const silver = asset({ partition: ['data_date'], mode: 'latest' });
    const key = 'bucket/raw/data_date=2026-12-05/part-latest.jsonl';

    await publishRows(silver, [{ id: 1, data_date: '2026-12-05' }], ctx(), { s3 });
    expect([...s3.objects.keys()]).toEqual([key]);

    // a re-computed date REPLACES the previous object instead of adding one
    await publishRows(silver, [{ id: 2, data_date: '2026-12-05' }], ctx(), { s3 });
    expect([...s3.objects.keys()]).toEqual([key]);
    expect(s3.objects.get(key)).toContain('"id":2');
    expect(s3.deletes).toBe(1);
  });

  it("mode 'append' (default) keeps every object", async () => {
    const s3 = new FakeS3();
    const bronze = asset({ partition: ['data_date'] });
    await publishRows(bronze, [{ id: 1, data_date: '2026-12-05' }], ctx(), { s3 });
    await publishRows(bronze, [{ id: 2, data_date: '2026-12-05' }], ctx(), { s3 });
    expect(s3.objects.size).toBe(2);
    expect(s3.deletes).toBe(0);
  });

  it('keys on content: different rows produce a different digest and write', async () => {
    const s3 = new FakeS3();
    const first = await publishRows(asset(), rows, ctx(), { s3 });
    const second = await publishRows(asset(), [{ id: 3, name: 'c' }], ctx(), { s3 });

    expect(second.digest).not.toBe(first.digest);
    expect(s3.puts).toBe(2);
    expect(s3.objects.size).toBe(2);
  });

  it('encodes partition values in the key and materialization', async () => {
    const s3 = new FakeS3();
    const partitioned = asset({ partition: ['dt'] });
    const materialization = await publishRows(
      partitioned,
      [{ dt: '2026-01-02', value: 1 }],
      ctx(),
      { s3 },
    );

    expect(materialization.partition).toBe('dt=2026-01-02');
    expect([...s3.objects.keys()][0]).toContain('raw/dt=2026-01-02/part-');
  });

  it('groups a multi-partition output into one object per partition', async () => {
    const s3 = new FakeS3();
    const partitioned = asset({ partition: ['dt'] });
    const materialization = await publishRows(
      partitioned,
      [
        { dt: '2026-01-02', value: 1 },
        { dt: '2026-01-03', value: 2 },
        { dt: '2026-01-02', value: 3 },
      ],
      ctx(),
      { s3 },
    );

    expect(s3.puts).toBe(2);
    const keys = [...s3.objects.keys()];
    expect(keys.some((key) => key.includes('raw/dt=2026-01-02/part-'))).toBe(true);
    expect(keys.some((key) => key.includes('raw/dt=2026-01-03/part-'))).toBe(true);
    // a multi-partition materialization carries no single partition
    expect(materialization.partition).toBeUndefined();
    expect(materialization.rows).toBe(3);
  });

  it('reports rows, bytes, schema version and digest', async () => {
    const s3 = new FakeS3();
    const withSchema = asset({ schema: schema({ version: '7', columns: [{ name: 'id', type: 'number' }] }) });
    const materialization = await publishRows(withSchema, rows, ctx(), { s3 });

    expect(materialization.runId).toBe('run-1');
    expect(materialization.assetId).toBe('events');
    expect(materialization.schemaVersion).toBe('7');
    expect(materialization.rows).toBe(2);
    expect(materialization.bytes).toBe(Buffer.byteLength('{"id":1,"name":"a"}\n{"id":2,"name":"b"}', 'utf8'));
    expect(materialization.digest).toBe(digestRows(rows));
    expect(materialization.publishedAt).toBeTruthy();
  });

  it('uses the .parquet extension for parquet assets (JSONL bytes in W1)', async () => {
    const s3 = new FakeS3();
    const materialization = await publishRows(asset({ format: 'parquet' }), rows, ctx(), { s3 });
    const key = [...s3.objects.keys()][0];
    if (key === undefined) throw new Error('expected a published object');
    expect(key).toMatch(/\.parquet$/);
    expect(s3.objects.get(key)).toContain('\n');
    expect(materialization.digest).toBe(digestRows(rows));
  });

  it('throws when a partition column is missing from the first row', async () => {
    const s3 = new FakeS3();
    await expect(
      publishRows(asset({ partition: ['dt'] }), [{ value: 1 }], ctx(), { s3 }),
    ).rejects.toThrow(/partition column "dt"/);
    expect(s3.puts).toBe(0);
  });
});

describe('digestRows', () => {
  it('is the sha256 of the canonical rows', () => {
    const canonical = '{"id":1,"name":"a"}\n{"id":2,"name":"b"}';
    expect(digestRows(rows)).toBe(createHash('sha256').update(canonical, 'utf8').digest('hex'));
  });

  it('is order-insensitive for object keys but sensitive to row order', () => {
    expect(digestRows([{ a: 1, b: 2 }])).toBe(digestRows([{ b: 2, a: 1 }]));
    expect(digestRows([{ id: 1 }, { id: 2 }])).not.toBe(digestRows([{ id: 2 }, { id: 1 }]));
  });
});

describe('buildObjectKey', () => {
  it('omits the partition segment when there is none', () => {
    expect(buildObjectKey('raw', undefined, 'abc', 'jsonl')).toBe('raw/part-abc.jsonl');
  });

  it('keeps the partition segment when present', () => {
    expect(buildObjectKey('raw', 'dt=2026-01-02', 'abc', 'jsonl')).toBe(
      'raw/dt=2026-01-02/part-abc.jsonl',
    );
  });
});
