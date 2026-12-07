/**
 * Schema DSL, row validation, additive-compatibility checks and the two code
 * generators (Glue DDL, Parquet schema) the framework ships.
 */

import type { Asset, Column, Schema } from './core.js';
import { parseS3Uri, resolveGlueTable } from './uri.js';

export interface ColumnDefinition {
  name: string;
  type: string;
  nullable?: boolean;
  description?: string;
}

export interface SchemaDefinition {
  version: string;
  columns: ColumnDefinition[];
  compatibility?: 'additive';
}

/** Build a {@link Schema} from the ergonomic DSL. `nullable` defaults to false. */
export function schema(definition: SchemaDefinition): Schema {
  return {
    version: definition.version,
    compatibility: 'additive',
    columns: definition.columns.map((column) => ({
      name: column.name,
      type: column.type,
      nullable: column.nullable ?? false,
      ...(column.description === undefined ? {} : { description: column.description }),
    })),
  };
}

export type ValidationResult = { ok: true } | { ok: false; errors: string[] };

function describe(value: unknown): string {
  if (value === null) return 'null';
  if (Array.isArray(value)) return 'array';
  return typeof value;
}

function isObjectValue(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function stripPrecision(type: string): string {
  return type.trim().toLowerCase().replace(/\(.*\)$/, '').trim();
}

function isStringType(base: string): boolean {
  return (
    base === 'string' ||
    base === 'text' ||
    base === 'varchar' ||
    base === 'char' ||
    base === 'uuid' ||
    base === 'date' ||
    base === 'timestamp' ||
    base === 'timestamptz'
  );
}

function isNumericType(base: string): boolean {
  return (
    base === 'number' ||
    base === 'numeric' ||
    base === 'decimal' ||
    base === 'float' ||
    base === 'double' ||
    base === 'real'
  );
}

function isIntegerType(base: string): boolean {
  return base === 'int' || base === 'integer' || base === 'bigint' || base === 'smallint';
}

/**
 * Type check a single value against a column type. Recognised SQL-ish types
 * are checked; an unrecognised type is treated as opaque (`json`) so custom
 * types stay usable without weakening the common cases.
 */
export function matchesType(type: string, value: unknown): boolean {
  const base = stripPrecision(type);
  if (isStringType(base)) return typeof value === 'string';
  if (isNumericType(base)) return typeof value === 'number' && Number.isFinite(value);
  if (isIntegerType(base)) return typeof value === 'number' && Number.isInteger(value);
  if (base === 'boolean' || base === 'bool') return typeof value === 'boolean';
  if (base === 'array' || base === 'list') return Array.isArray(value);
  if (base === 'object' || base === 'struct' || base === 'record' || base === 'map') {
    return isObjectValue(value);
  }
  return true;
}

/**
 * Validate rows against a schema. Reports unknown columns, missing/null values
 * in non-nullable columns and type mismatches (a string in a number column is
 * an error). Returns every problem found, not just the first.
 */
export function validateRows(schema: Schema, rows: readonly unknown[]): ValidationResult {
  const errors: string[] = [];
  const columnsByName = new Map<string, Column>(schema.columns.map((column) => [column.name, column]));

  for (let index = 0; index < rows.length; index++) {
    const row: unknown = rows[index];
    if (!isObjectValue(row)) {
      errors.push(`row ${index}: expected object, got ${describe(row)}`);
      continue;
    }
    for (const key of Object.keys(row)) {
      if (!columnsByName.has(key)) {
        errors.push(`row ${index}: unknown column "${key}"`);
      }
    }
    for (const column of schema.columns) {
      const hasValue = Object.prototype.hasOwnProperty.call(row, column.name);
      const value: unknown = row[column.name];
      if (!hasValue || value === null) {
        if (!column.nullable) {
          errors.push(
            `row ${index}: column "${column.name}" is ${hasValue ? 'null' : 'missing'} but not nullable`,
          );
        }
        continue;
      }
      if (!matchesType(column.type, value)) {
        errors.push(
          `row ${index}: column "${column.name}" expected ${column.type}, got ${describe(value)}`,
        );
      }
    }
  }

  return errors.length === 0 ? { ok: true } : { ok: false, errors };
}

export interface CompatibilityResult {
  ok: boolean;
  errors: string[];
}

/**
 * Additive-only compatibility: the only legal change is adding a nullable
 * column. Removal, rename, type change and nullability change are rejected.
 */
export function checkCompatibility(prev: Schema, next: Schema): CompatibilityResult {
  const errors: string[] = [];
  const nextByName = new Map<string, Column>(next.columns.map((column) => [column.name, column]));
  const prevNames = new Set(prev.columns.map((column) => column.name));

  for (const column of prev.columns) {
    const matching = nextByName.get(column.name);
    if (matching === undefined) {
      errors.push(`column "${column.name}" was removed`);
      continue;
    }
    if (matching.type !== column.type) {
      errors.push(`column "${column.name}" type changed from ${column.type} to ${matching.type}`);
    }
    if (matching.nullable !== column.nullable) {
      errors.push(
        `column "${column.name}" nullability changed from ${column.nullable} to ${matching.nullable}`,
      );
    }
  }

  for (const column of next.columns) {
    if (!prevNames.has(column.name) && !column.nullable) {
      errors.push(`new column "${column.name}" must be nullable for additive compatibility`);
    }
  }

  return { ok: errors.length === 0, errors };
}

/**
 * Map a slimlake schema type onto a Glue/Hive column type. Exported because the
 * catalog uses the same mapping to build a `StorageDescriptor`.
 */
export function glueColumnType(type: string): string {
  const base = stripPrecision(type);
  if (isStringType(base)) return 'string';
  if (isIntegerType(base)) {
    return base === 'bigint' ? 'bigint' : 'int';
  }
  if (isNumericType(base)) return 'double';
  if (base === 'boolean' || base === 'bool') return 'boolean';
  if (base === 'array' || base === 'list') return 'array<string>';
  if (base === 'object' || base === 'struct' || base === 'record' || base === 'map') {
    return 'struct<string,string>';
  }
  return 'string';
}

function escapeSingleQuotes(value: string): string {
  return value.replace(/'/g, "''");
}

/**
 * Render a Glue `CREATE EXTERNAL TABLE` statement for the asset. Partition
 * columns are declared `string` because the partition values are the path
 * segments written by {@link import('./publish.js').publishRows}.
 */
export function toGlueDdl(asset: Asset): string {
  const { bucket, prefix } = parseS3Uri(asset.uri);
  const { database, table } = resolveGlueTable(asset);
  // Partition columns are declared once, in PARTITIONED BY — repeating them in
  // the column list makes the descriptor invalid ("duplicate columns").
  const partitionColumns = asset.partition ?? [];
  const partitionSet = new Set(partitionColumns);
  const columns = (asset.schema?.columns ?? []).filter(
    (column) => !partitionSet.has(column.name),
  );
  const columnLines =
    columns.length === 0
      ? []
      : columns.map((column) => {
          const comment =
            column.description === undefined
              ? ''
              : ` COMMENT '${escapeSingleQuotes(column.description)}'`;
          return `  \`${column.name}\` ${glueColumnType(column.type)}${comment}`;
        });
  const partitionLines =
    partitionColumns.length === 0
      ? []
      : partitionColumns.map((column) => `  \`${column}\` string`);

  const storedAs =
    asset.format === 'parquet'
      ? 'STORED AS PARQUET'
      : asset.format === 'iceberg'
        ? 'STORED AS ICEBERG'
        : "ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'\nSTORED AS INPUTFORMAT 'org.apache.hadoop.mapred.TextInputFormat'\nOUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat'";

  const body = [
    `CREATE EXTERNAL TABLE IF NOT EXISTS \`${database}\`.\`${table}\` (`,
    columnLines.length === 0 ? '  -- no columns declared' : columnLines.join(',\n'),
    ')',
    ...(partitionLines.length === 0
      ? []
      : ['PARTITIONED BY (', partitionLines.join(',\n'), ')']),
    storedAs,
    `LOCATION 's3://${bucket}/${prefix}'`,
    '',
  ];

  return body.join('\n');
}

export type ParquetType =
  | 'binary'
  | 'string'
  | 'int64'
  | 'double'
  | 'boolean'
  | 'timestamp'
  | 'list'
  | 'struct';

export interface ParquetField {
  name: string;
  type: ParquetType;
  repetition: 'REQUIRED' | 'OPTIONAL';
  fields?: ParquetField[];
}

export interface ParquetSchema {
  type: 'struct';
  fields: ParquetField[];
}

function parquetType(type: string): ParquetType {
  const base = stripPrecision(type);
  if (base === 'string' || base === 'text' || base === 'varchar' || base === 'char') return 'string';
  if (base === 'uuid' || base === 'json' || base === 'binary') return 'binary';
  if (base === 'date' || base === 'timestamp' || base === 'timestamptz') return 'timestamp';
  if (isIntegerType(base)) return 'int64';
  if (isNumericType(base)) return 'double';
  if (base === 'boolean' || base === 'bool') return 'boolean';
  if (base === 'array' || base === 'list') return 'list';
  if (base === 'object' || base === 'struct' || base === 'record' || base === 'map') return 'struct';
  return 'binary';
}

/**
 * A JSON-serialisable Parquet schema (`{ type: 'struct', fields: [...] }`) for
 * the asset. This is the shape consumed by writers such as DuckDB's
 * `parquet_schema()` and the Apache Parquet tools.
 */
export function toParquetSchema(asset: Asset): ParquetSchema {
  const fields: ParquetField[] = (asset.schema?.columns ?? []).map((column) => ({
    name: column.name,
    type: parquetType(column.type),
    repetition: column.nullable ? 'OPTIONAL' : 'REQUIRED',
  }));
  return { type: 'struct', fields };
}
