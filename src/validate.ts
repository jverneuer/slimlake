/**
 * Writer-side validation used by the runtime. Unlike `validateRows`, these
 * helpers throw a {@link SchemaError} so a bad publish stops the run.
 */

import type { Schema } from './core.js';
import { SchemaError } from './errors.js';
import { validateRows } from './schema.js';

function asRows(value: unknown): unknown[] {
  if (Array.isArray(value)) {
    const rows: unknown[] = [];
    for (const item of value) rows.push(item);
    return rows;
  }
  return [value];
}

/**
 * Validate a transformation input against its first input asset's schema. An
 * array input is validated row by row; any other value is validated as one row.
 */
export function validateInput(schema: Schema | undefined, input: unknown): void {
  if (schema === undefined) return;
  const result = validateRows(schema, asRows(input));
  if (!result.ok) {
    throw new SchemaError('transformation input does not match its schema', result.errors);
  }
}

/** Validate a transformation output before it is published. */
export function validateOutput(schema: Schema | undefined, rows: readonly unknown[]): void {
  if (schema === undefined) return;
  const result = validateRows(schema, rows);
  if (!result.ok) {
    throw new SchemaError('transformation output does not match its schema', result.errors);
  }
}
