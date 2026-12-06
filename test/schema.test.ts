import { describe, expect, it } from 'vitest';

import {
  checkCompatibility,
  schema,
  toGlueDdl,
  toParquetSchema,
  validateRows,
} from '../src/index.js';
import type { Asset } from '../src/index.js';

const base = schema({
  version: '1',
  columns: [
    { name: 'id', type: 'number' },
    { name: 'name', type: 'string', nullable: true },
  ],
});

describe('schema DSL', () => {
  it('defaults nullable to false and compatibility to additive', () => {
    const s = schema({ version: '1', columns: [{ name: 'id', type: 'number' }] });
    expect(s.compatibility).toBe('additive');
    expect(s.columns[0]).toMatchObject({ name: 'id', type: 'number', nullable: false });
    expect(s.columns[0]?.description).toBeUndefined();
  });
});

describe('validateRows', () => {
  it('accepts matching rows and honours nullability', () => {
    expect(validateRows(base, [{ id: 1, name: 'a' }]).ok).toBe(true);
    expect(validateRows(base, [{ id: 1 }]).ok).toBe(true);
    expect(validateRows(base, [{ id: 1, name: null }]).ok).toBe(true);
  });

  it('rejects a string in a number column', () => {
    const result = validateRows(base, [{ id: 'nope', name: 'a' }]);
    expect(result.ok).toBe(false);
    if (!result.ok) {
      expect(result.errors.some((error) => error.includes('id') && error.includes('number'))).toBe(true);
    }
  });

  it('reports unknown columns', () => {
    const result = validateRows(base, [{ id: 1, surprise: true }]);
    expect(result.ok).toBe(false);
    if (!result.ok) {
      expect(result.errors.some((error) => error.includes('unknown column "surprise"'))).toBe(true);
    }
  });

  it('enforces missing values in non-nullable columns', () => {
    const result = validateRows(base, [{ name: 'a' }]);
    expect(result.ok).toBe(false);
    if (!result.ok) {
      expect(result.errors.some((error) => error.includes('missing') && error.includes('id'))).toBe(true);
    }
  });

  it('rejects non-object rows', () => {
    expect(validateRows(base, [42]).ok).toBe(false);
  });
});

describe('checkCompatibility', () => {
  const nextVersion = (columns: ReturnType<typeof schema>['columns']): ReturnType<typeof schema> =>
    schema({ version: '2', columns });

  it('allows adding a nullable column', () => {
    const next = nextVersion([
      ...base.columns,
      { name: 'email', type: 'string', nullable: true },
    ]);
    const result = checkCompatibility(base, next);
    expect(result.ok).toBe(true);
    expect(result.errors).toEqual([]);
  });

  it('rejects removing a column', () => {
    const result = checkCompatibility(base, nextVersion([{ name: 'id', type: 'number' }]));
    expect(result.ok).toBe(false);
    expect(result.errors.some((error) => error.includes('removed'))).toBe(true);
  });

  it('rejects a rename (remove + add)', () => {
    const result = checkCompatibility(
      base,
      nextVersion([
        { name: 'id', type: 'number' },
        { name: 'full_name', type: 'string', nullable: true },
      ]),
    );
    expect(result.ok).toBe(false);
    expect(result.errors.some((error) => error.includes('"name" was removed'))).toBe(true);
  });

  it('rejects a type change', () => {
    const result = checkCompatibility(
      base,
      nextVersion([
        { name: 'id', type: 'string' },
        { name: 'name', type: 'string', nullable: true },
      ]),
    );
    expect(result.ok).toBe(false);
    expect(result.errors.some((error) => error.includes('type changed'))).toBe(true);
  });

  it('rejects a non-nullable new column', () => {
    const result = checkCompatibility(
      base,
      nextVersion([
        ...base.columns,
        { name: 'email', type: 'string', nullable: false },
      ]),
    );
    expect(result.ok).toBe(false);
    expect(result.errors.some((error) => error.includes('must be nullable'))).toBe(true);
  });

  it('rejects a nullability change', () => {
    const result = checkCompatibility(
      base,
      nextVersion([
        { name: 'id', type: 'number', nullable: true },
        { name: 'name', type: 'string', nullable: true },
      ]),
    );
    expect(result.ok).toBe(false);
    expect(result.errors.some((error) => error.includes('nullability changed'))).toBe(true);
  });
});

describe('codegen', () => {
  const asset: Asset = {
    id: 'users',
    uri: 's3://bucket/lake/raw',
    format: 'jsonl',
    location: 'lake',
    partition: ['dt'],
    schema: base,
  };

  it('renders Glue DDL with columns, partitions and location', () => {
    const ddl = toGlueDdl(asset);
    expect(ddl).toContain('`lake`.`raw`');
    expect(ddl).toContain('`id` double');
    expect(ddl).toContain('PARTITIONED BY');
    expect(ddl).toContain('`dt` string');
    expect(ddl).toContain("LOCATION 's3://bucket/lake/raw'");
  });

  it('renders a Parquet schema with repetition from nullability', () => {
    const parquet = toParquetSchema(asset);
    expect(parquet.type).toBe('struct');
    expect(parquet.fields).toEqual([
      { name: 'id', type: 'double', repetition: 'REQUIRED' },
      { name: 'name', type: 'string', repetition: 'OPTIONAL' },
    ]);
  });
});
