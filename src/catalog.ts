/**
 * Glue catalog registration. Publishing rows is only half of making a dataset
 * queryable: the dataset also needs a table in the Glue Data Catalog. This
 * module ensures that table exists — creating it when absent and adding
 * columns when the asset's schema grew (the framework's additive-only rule) —
 * so a published dataset is always queryable through Athena.
 *
 * The Glue calls go through an injectable port (the same pattern as the S3
 * publish), so tests run against a fake and production runs against the real
 * `@aws-sdk/client-glue` client.
 */

import {
  CreatePartitionCommand,
  CreateTableCommand,
  GetTableCommand,
  GlueClient,
  UpdateTableCommand,
} from '@aws-sdk/client-glue';
import type {
  Column as GlueColumn,
  PartitionInput,
  StorageDescriptor,
  TableInput,
} from '@aws-sdk/client-glue';

import type { Asset } from './core.js';
import { glueColumnType } from './schema.js';
import { parseS3Uri, resolveGlueTable } from './uri.js';

/** What {@link ensureTable} did for one asset. */
export interface CatalogEnsureResult {
  database: string;
  table: string;
  /** A table was created. */
  created: boolean;
  /** An existing table gained columns. */
  altered: boolean;
  /** The added column names, in schema order. */
  columnsAdded: string[];
  /** Why nothing was done, when it was skipped. */
  skipped: 'location' | 'format' | 'schema' | null;
}

/** The slice of Glue the catalog needs, so tests can inject a fake. */
export interface GlueCatalogPort {
  getTable(params: { database: string; table: string }): Promise<{ found: boolean; columns: string[] }>;
  createTable(params: { database: string; input: TableInput }): Promise<void>;
  updateTable(params: { database: string; input: TableInput }): Promise<void>;
  createPartition(params: {
    database: string;
    table: string;
    input: PartitionInput;
  }): Promise<{ created: boolean }>;
}

export interface CatalogDependencies {
  glue: GlueCatalogPort;
}

/** A port that does nothing — for tests, local runs and `SLIMLAKE_CATALOG=off`. */
export class NoopCatalogPort implements GlueCatalogPort {
  async getTable(): Promise<{ found: boolean; columns: string[] }> {
    return { found: false, columns: [] };
  }

  async createTable(): Promise<void> {}

  async updateTable(): Promise<void> {}

  async createPartition(): Promise<{ created: boolean }> {
    return { created: false };
  }
}

/**
 * Glue reports a missing table as `EntityNotFoundException` (NOT
 * `TableNotFoundException` — that is a different API's error). A 404 is
 * accepted too so a proxied/http client behaves the same.
 */
export function isTableNotFound(error: unknown): boolean {
  if (typeof error !== 'object' || error === null) return false;
  const record = error as { name?: unknown; $metadata?: { httpStatusCode?: unknown } };
  return (
    record.name === 'EntityNotFoundException' ||
    record.name === 'TableNotFoundException' ||
    record.$metadata?.httpStatusCode === 404
  );
}

function createDefaultGluePort(): GlueCatalogPort {
  const client = new GlueClient({});
  return {
    async getTable({ database, table }) {
      try {
        const output = await client.send(new GetTableCommand({ DatabaseName: database, Name: table }));
        const columns = [
          ...(output.Table?.StorageDescriptor?.Columns ?? []),
          ...(output.Table?.PartitionKeys ?? []),
        ]
          .map((column) => column.Name)
          .filter((name): name is string => typeof name === 'string');
        return { found: true, columns };
      } catch (error) {
        if (isTableNotFound(error)) return { found: false, columns: [] };
        throw error;
      }
    },
    async createTable({ database, input }) {
      await client.send(new CreateTableCommand({ DatabaseName: database, TableInput: input }));
    },
    async updateTable({ database, input }) {
      await client.send(new UpdateTableCommand({ DatabaseName: database, TableInput: input }));
    },
    async createPartition({ database, table, input }) {
      try {
        await client.send(
          new CreatePartitionCommand({
            DatabaseName: database,
            TableName: table,
            PartitionInput: input,
          }),
        );
        return { created: true };
      } catch (error) {
        // Idempotent: a re-run re-publishes the same partitions.
        if (isPartitionExists(error)) return { created: false };
        throw error;
      }
    },
  };
}

/** Glue reports an existing partition as `AlreadyExistsException`. */
function isPartitionExists(error: unknown): boolean {
  if (typeof error !== 'object' || error === null) return false;
  const record = error as { name?: unknown };
  return record.name === 'AlreadyExistsException';
}

let defaultPort: GlueCatalogPort | undefined;

function getDefaultPort(): GlueCatalogPort {
  defaultPort ??= createDefaultGluePort();
  return defaultPort;
}

/** `SLIMLAKE_CATALOG=off` disables registration (local runs, tests). */
export function catalogDisabled(): boolean {
  return process.env['SLIMLAKE_CATALOG'] === 'off';
}

function storageDescriptor(asset: Asset): StorageDescriptor {
  const { bucket, prefix } = parseS3Uri(asset.uri);
  // Hive partition columns live ONLY in PartitionKeys — declaring them as
  // regular columns too makes the table descriptor invalid ("duplicate
  // columns"). The partition value comes from the path segment, so the JSONL
  // row's own copy of the field is simply not mapped.
  const partitionColumns = new Set(asset.partition ?? []);
  const columns: GlueColumn[] = (asset.schema?.columns ?? [])
    .filter((column) => !partitionColumns.has(column.name))
    .map((column) => ({
      Name: column.name,
      Type: glueColumnType(column.type),
      ...(column.description === undefined ? {} : { Comment: column.description }),
    }));
  const isParquet = asset.format === 'parquet';
  return {
    Columns: columns,
    Location: `s3://${bucket}/${prefix}`,
    InputFormat: isParquet
      ? 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
      : 'org.apache.hadoop.mapred.TextInputFormat',
    OutputFormat: isParquet
      ? 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
      : 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat',
    SerdeInfo: {
      SerializationLibrary: isParquet
        ? 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
        : 'org.openx.data.jsonserde.JsonSerDe',
    },
    BucketColumns: [],
    SortColumns: [],
  };
}

/** The Glue `TableInput` for an asset (columns, partition keys, SerDe, location). */
export function toGlueTableInput(asset: Asset): TableInput {
  const { table } = resolveGlueTable(asset);
  const partitionKeys: GlueColumn[] = (asset.partition ?? []).map((name) => ({
    Name: name,
    Type: 'string',
  }));
  return {
    Name: table,
    TableType: 'EXTERNAL_TABLE',
    Parameters: { classification: asset.format === 'parquet' ? 'parquet' : 'json' },
    StorageDescriptor: storageDescriptor(asset),
    PartitionKeys: partitionKeys,
  };
}

function skipped(
  asset: Asset,
  reason: CatalogEnsureResult['skipped'],
): CatalogEnsureResult {
  const { database, table } = resolveGlueTable(asset);
  return { database, table, created: false, altered: false, columnsAdded: [], skipped: reason };
}

/**
 * Ensure the asset's dataset has a Glue table. Creates it when absent; when it
 * exists and the schema grew, adds the new columns (additive-only). Skips
 * non-lake assets, iceberg (engine-created) and schema-less assets.
 */
export async function ensureTable(
  asset: Asset,
  deps: CatalogDependencies | undefined = undefined,
): Promise<CatalogEnsureResult> {
  if (asset.location !== 'lake') return skipped(asset, 'location');
  if (asset.format === 'iceberg') return skipped(asset, 'format');
  const columns = asset.schema?.columns ?? [];
  if (columns.length === 0) return skipped(asset, 'schema');

  const { database, table } = resolveGlueTable(asset);
  const port = deps?.glue ?? (catalogDisabled() ? new NoopCatalogPort() : getDefaultPort());
  const existing = await port.getTable({ database, table });

  if (!existing.found) {
    await port.createTable({ database, input: toGlueTableInput(asset) });
    return { database, table, created: true, altered: false, columnsAdded: [], skipped: null };
  }

  const present = new Set(existing.columns);
  const missing = columns.filter((column) => !present.has(column.name));
  if (missing.length === 0) {
    return { database, table, created: false, altered: false, columnsAdded: [], skipped: null };
  }

  await port.updateTable({ database, input: toGlueTableInput(asset) });
  return {
    database,
    table,
    created: false,
    altered: true,
    columnsAdded: missing.map((column) => column.name),
    skipped: null,
  };
}

/** The distinct partition value tuples present in `rows`, in partition order. */
export function partitionTuples(asset: Asset, rows: readonly unknown[]): string[][] {
  const columns = asset.partition ?? [];
  if (columns.length === 0) return [];
  const seen = new Set<string>();
  const tuples: string[][] = [];
  for (const row of rows) {
    if (typeof row !== 'object' || row === null || Array.isArray(row)) continue;
    const record = row as Record<string, unknown>;
    const values: string[] = [];
    let complete = true;
    for (const column of columns) {
      const value = record[column];
      if (value === undefined) {
        complete = false;
        break;
      }
      values.push(String(value));
    }
    if (!complete) continue;
    const key = values.join('\u0000');
    if (seen.has(key)) continue;
    seen.add(key);
    tuples.push(values);
  }
  return tuples;
}

/** The Glue `PartitionInput` for one partition tuple (its own S3 location). */
export function toGluePartitionInput(asset: Asset, values: readonly string[]): PartitionInput {
  const { bucket, prefix } = parseS3Uri(asset.uri);
  const columns = asset.partition ?? [];
  const segment = columns.map((column, index) => `${column}=${values[index] ?? ''}`).join('/');
  const descriptor = storageDescriptor(asset);
  descriptor.Location = `s3://${bucket}/${prefix}/${segment}`;
  return { Values: [...values], StorageDescriptor: descriptor };
}

/**
 * Register the partitions a publish wrote. A Hive-partitioned table whose
 * catalog entry has no partitions returns NOTHING in Athena, so the partitions
 * are as much a part of "queryable" as the table itself. Idempotent: an
 * existing partition is ignored.
 */
export async function ensurePartitions(
  asset: Asset,
  rows: readonly unknown[],
  deps: CatalogDependencies | undefined = undefined,
): Promise<{ registered: number }> {
  const columns = asset.partition ?? [];
  if (columns.length === 0 || rows.length === 0) return { registered: 0 };
  if (asset.location !== 'lake' || asset.format === 'iceberg') return { registered: 0 };
  const { database, table } = resolveGlueTable(asset);
  const port = deps?.glue ?? (catalogDisabled() ? new NoopCatalogPort() : getDefaultPort());
  let registered = 0;
  for (const values of partitionTuples(asset, rows)) {
    const result = await port.createPartition({
      database,
      table,
      input: toGluePartitionInput(asset, values),
    });
    if (result.created) registered += 1;
  }
  return { registered };
}
