import { describe, expect, it } from 'vitest';

import {
  ensurePartitions,
  ensureTable,
  isTableNotFound,
  NoopCatalogPort,
  partitionTuples,
  schema,
  toGluePartitionInput,
  toGlueTableInput,
} from '../src/index.js';
import type { Asset, GlueCatalogPort, PartitionInput, TableInput } from '../src/index.js';

class FakeGlue implements GlueCatalogPort {
  tables = new Map<string, string[]>();
  partitions = new Map<string, string[]>();
  created: string[] = [];
  updated: string[] = [];
  partitionCalls: string[] = [];
  gets = 0;

  seed(database: string, table: string, columns: string[]): void {
    this.tables.set(`${database}.${table}`, columns);
  }

  async getTable(params: { database: string; table: string }): Promise<{ found: boolean; columns: string[] }> {
    this.gets += 1;
    const columns = this.tables.get(`${params.database}.${params.table}`);
    return columns === undefined ? { found: false, columns: [] } : { found: true, columns };
  }

  async createTable(params: { database: string; input: TableInput }): Promise<void> {
    const name = params.input.Name ?? '';
    this.created.push(`${params.database}.${name}`);
    this.tables.set(
      `${params.database}.${name}`,
      (params.input.StorageDescriptor?.Columns ?? []).map((column) => column.Name ?? ''),
    );
  }

  async updateTable(params: { database: string; input: TableInput }): Promise<void> {
    const name = params.input.Name ?? '';
    this.updated.push(`${params.database}.${name}`);
    this.tables.set(
      `${params.database}.${name}`,
      (params.input.StorageDescriptor?.Columns ?? []).map((column) => column.Name ?? ''),
    );
  }

  async createPartition(params: {
    database: string;
    table: string;
    input: PartitionInput;
  }): Promise<{ created: boolean }> {
    const key = `${params.database}.${params.table}`;
    const values = (params.input.Values ?? []).join('/');
    this.partitionCalls.push(`${key}:${values}`);
    const existing = this.partitions.get(key) ?? [];
    if (existing.includes(values)) return { created: false };
    this.partitions.set(key, [...existing, values]);
    return { created: true };
  }
}

function asset(overrides: Partial<Asset> = {}): Asset {
  return {
    id: 'events',
    uri: 's3://bucket/lake/events',
    format: 'jsonl',
    location: 'lake',
    ...overrides,
  };
}

const base = schema({
  version: '1',
  columns: [
    { name: 'id', type: 'number' },
    { name: 'name', type: 'string', nullable: true },
  ],
});

describe('ensureTable', () => {
  it('creates the table when it does not exist', async () => {
    const glue = new FakeGlue();
    const result = await ensureTable(asset({ schema: base }), { glue });

    expect(result.created).toBe(true);
    expect(result.altered).toBe(false);
    expect(result.columnsAdded).toEqual([]);
    expect(result.skipped).toBeNull();
    expect(glue.created).toEqual(['lake.events']);
    expect(glue.updated).toEqual([]);
  });

  it('adds columns when the schema grew (additive evolution)', async () => {
    const glue = new FakeGlue();
    glue.seed('lake', 'events', ['id']);

    const grown = schema({
      version: '2',
      columns: [
        { name: 'id', type: 'number' },
        { name: 'name', type: 'string', nullable: true },
      ],
    });
    const result = await ensureTable(asset({ schema: grown }), { glue });

    expect(result.created).toBe(false);
    expect(result.altered).toBe(true);
    expect(result.columnsAdded).toEqual(['name']);
    expect(glue.updated).toEqual(['lake.events']);
    expect(glue.tables.get('lake.events')).toEqual(['id', 'name']);
  });

  it('is a no-op when the table already matches the schema', async () => {
    const glue = new FakeGlue();
    glue.seed('lake', 'events', ['id', 'name']);

    const result = await ensureTable(asset({ schema: base }), { glue });

    expect(result).toMatchObject({ created: false, altered: false, columnsAdded: [], skipped: null });
    expect(glue.created).toEqual([]);
    expect(glue.updated).toEqual([]);
  });

  it('skips assets that are not in the lake', async () => {
    const glue = new FakeGlue();
    const result = await ensureTable(asset({ location: 'external', schema: base }), { glue });
    expect(result.skipped).toBe('location');
    expect(glue.gets).toBe(0);
  });

  it('skips iceberg assets (engine-created tables)', async () => {
    const glue = new FakeGlue();
    const result = await ensureTable(asset({ format: 'iceberg', schema: base }), { glue });
    expect(result.skipped).toBe('format');
    expect(glue.gets).toBe(0);
  });

  it('skips assets without a schema', async () => {
    const glue = new FakeGlue();
    const result = await ensureTable(asset(), { glue });
    expect(result.skipped).toBe('schema');
    expect(glue.gets).toBe(0);
  });

  it('uses asset.database over the URI-derived database', async () => {
    const glue = new FakeGlue();
    const result = await ensureTable(asset({ schema: base, database: 'str_analytics_production' }), { glue });
    expect(result.database).toBe('str_analytics_production');
    expect(glue.created).toEqual(['str_analytics_production.events']);
  });

  it('registers partition columns as string columns, not as duplicate columns', async () => {
    const glue = new FakeGlue();
    // a schema that declares the partition column (as the lake assets do)
    const withPartitionColumn = schema({
      version: '1',
      columns: [
        { name: 'id', type: 'number' },
        { name: 'data_date', type: 'date', description: 'partition key' },
      ],
    });
    const partitioned = asset({ partition: ['data_date'], schema: withPartitionColumn });
    await ensureTable(partitioned, { glue });
    const input = toGlueTableInput(partitioned);
    expect(input.PartitionKeys).toEqual([{ Name: 'data_date', Type: 'string' }]);
    // Hive partition columns live ONLY in PartitionKeys — repeating them in
    // Columns makes the descriptor invalid ("duplicate columns").
    expect(input.StorageDescriptor?.Columns).toEqual([{ Name: 'id', Type: 'double' }]);
    expect(glue.tables.get('lake.events')).toEqual(['id']);
  });
});

describe('toGlueTableInput', () => {
  it('builds a JSON external table over the asset location', () => {
    const input = toGlueTableInput(asset({ partition: ['data_date'], schema: base }));

    expect(input.Name).toBe('events');
    expect(input.TableType).toBe('EXTERNAL_TABLE');
    expect(input.Parameters).toEqual({ classification: 'json' });
    expect(input.StorageDescriptor?.Location).toBe('s3://bucket/lake/events');
    expect(input.StorageDescriptor?.SerdeInfo?.SerializationLibrary).toBe(
      'org.openx.data.jsonserde.JsonSerDe',
    );
    expect(input.StorageDescriptor?.Columns).toEqual([
      { Name: 'id', Type: 'double' },
      { Name: 'name', Type: 'string' },
    ]);
  });

  it('maps a parquet asset onto the parquet SerDe', () => {
    const input = toGlueTableInput(asset({ format: 'parquet', schema: base }));
    expect(input.Parameters).toEqual({ classification: 'parquet' });
    expect(input.StorageDescriptor?.SerdeInfo?.SerializationLibrary).toBe(
      'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe',
    );
  });
});

describe('ensurePartitions', () => {
  const rows = [
    { id: 1, data_date: '2026-12-05' },
    { id: 2, data_date: '2026-12-05' },
    { id: 3, data_date: '2026-12-06' },
  ];

  it('registers one partition per distinct value tuple, idempotently', async () => {
    const glue = new FakeGlue();
    const partitioned = asset({ partition: ['data_date'], schema: base });
    expect(partitionTuples(partitioned, rows)).toEqual([['2026-12-05'], ['2026-12-06']]);

    expect((await ensurePartitions(partitioned, rows, { glue })).registered).toBe(2);
    // a re-run of the same window is a no-op
    expect((await ensurePartitions(partitioned, rows, { glue })).registered).toBe(0);
    expect(glue.partitions.get('lake.events')).toEqual(['2026-12-05', '2026-12-06']);
  });

  it('points each partition at its own S3 prefix', () => {
    const input = toGluePartitionInput(asset({ partition: ['data_date'], schema: base }), [
      '2026-12-06',
    ]);
    expect(input.Values).toEqual(['2026-12-06']);
    expect(input.StorageDescriptor?.Location).toBe('s3://bucket/lake/events/data_date=2026-12-06');
  });

  it('does nothing for unpartitioned or non-lake assets', async () => {
    const glue = new FakeGlue();
    expect(await ensurePartitions(asset({ schema: base }), rows, { glue })).toEqual({ registered: 0 });
    expect(
      await ensurePartitions(
        asset({ location: 'external', partition: ['data_date'], schema: base }),
        rows,
        { glue },
      ),
    ).toEqual({ registered: 0 });
    expect(glue.partitionCalls).toEqual([]);
  });
});

describe('isTableNotFound', () => {
  it('recognises Glue\'s EntityNotFoundException (the real GetTable error)', () => {
    // Proven live: Glue throws EntityNotFoundException, not TableNotFoundException.
    expect(isTableNotFound({ name: 'EntityNotFoundException' })).toBe(true);
    expect(isTableNotFound({ name: 'TableNotFoundException' })).toBe(true);
    expect(isTableNotFound({ $metadata: { httpStatusCode: 404 } })).toBe(true);
    expect(isTableNotFound({ name: 'AccessDeniedException' })).toBe(false);
    expect(isTableNotFound(new Error('nope'))).toBe(false);
    expect(isTableNotFound(undefined)).toBe(false);
  });
});

describe('NoopCatalogPort', () => {
  it('never reports a table and never writes', async () => {
    const port = new NoopCatalogPort();
    await expect(port.getTable({ database: 'd', table: 't' })).resolves.toEqual({ found: false, columns: [] });
    await expect(port.createTable({ database: 'd', input: { Name: 't' } })).resolves.toBeUndefined();
    await expect(port.updateTable({ database: 'd', input: { Name: 't' } })).resolves.toBeUndefined();
  });
});
