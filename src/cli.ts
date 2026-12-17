#!/usr/bin/env node
/**
 * Hand-rolled CLI (no dependencies):
 *   slimlake validate <fixture.json> --schema <schema.json>
 *   slimlake plan <dag.module>
 *   slimlake run <dag.module> --input <json>
 */

import { randomUUID } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';

import type { Dag, Schema } from './core.js';
import { createRunContext, errorMessage, runDag, topologicalOrder } from './runtime.js';
import { schema, validateRows } from './schema.js';
import type { ColumnDefinition, SchemaDefinition } from './schema.js';
import { createStore } from './store.js';

class CliError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'CliError';
  }
}

function printUsage(): void {
  console.log(`slimlake — lean lake pipeline framework

Usage:
  slimlake validate <fixture.json> --schema <schema.json>
  slimlake plan <dag.module>
  slimlake run <dag.module> --input <json>
`);
}

function asRecord(value: unknown): Record<string, unknown> | undefined {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return undefined;
  return value as Record<string, unknown>;
}

function parseArgs(args: readonly string[]): { positionals: string[]; options: Map<string, string> } {
  const positionals: string[] = [];
  const options = new Map<string, string>();
  for (let index = 0; index < args.length; index += 1) {
    const arg = args[index];
    if (arg === undefined) continue;
    if (arg.startsWith('--')) {
      const value = args[index + 1];
      if (value === undefined || value.startsWith('--')) {
        throw new CliError(`missing value for ${arg}`);
      }
      options.set(arg, value);
      index += 1;
    } else {
      positionals.push(arg);
    }
  }
  return { positionals, options };
}

async function readJsonFile(path: string): Promise<unknown> {
  const text = await readFile(path, 'utf8');
  try {
    return JSON.parse(text) as unknown;
  } catch (error) {
    throw new CliError(`${path}: invalid JSON (${errorMessage(error)})`);
  }
}

function toSchema(value: unknown): Schema {
  const record = asRecord(value);
  if (record === undefined) throw new CliError('schema must be a JSON object');
  const version = record['version'];
  const columns = record['columns'];
  if (typeof version !== 'string') throw new CliError('schema.version must be a string');
  if (!Array.isArray(columns)) throw new CliError('schema.columns must be an array');

  const definitions: ColumnDefinition[] = columns.map((column) => {
    const columnRecord = asRecord(column);
    if (columnRecord === undefined) throw new CliError('each schema column must be an object');
    const name = columnRecord['name'];
    const type = columnRecord['type'];
    if (typeof name !== 'string' || typeof type !== 'string') {
      throw new CliError('each schema column needs name:string and type:string');
    }
    const nullable = columnRecord['nullable'];
    const description = columnRecord['description'];
    return {
      name,
      type,
      ...(typeof nullable === 'boolean' ? { nullable } : {}),
      ...(typeof description === 'string' ? { description } : {}),
    };
  });

  const definition: SchemaDefinition = { version, columns: definitions };
  return schema(definition);
}

function isDag(value: unknown): value is Dag {
  const record = asRecord(value);
  if (record === undefined) return false;
  if (typeof record['id'] !== 'string' || !Array.isArray(record['steps'])) return false;
  return record['steps'].every((step) => asRecord(step) !== undefined);
}

async function loadDag(modulePath: string): Promise<Dag> {
  const url = pathToFileURL(resolve(modulePath)).href;
  let mod: unknown;
  try {
    mod = await import(url);
  } catch (error) {
    throw new CliError(`cannot import ${modulePath}: ${errorMessage(error)}`);
  }
  const record = asRecord(mod);
  const candidate =
    record?.['dag'] ??
    asRecord(record?.['default'])?.['dag'] ??
    record?.['default'];
  if (!isDag(candidate)) {
    throw new CliError(`${modulePath} does not export a dag`);
  }
  return candidate;
}

async function cmdValidate(args: readonly string[]): Promise<number> {
  const { positionals, options } = parseArgs(args);
  const fixturePath = positionals[0];
  const schemaPath = options.get('--schema');
  if (fixturePath === undefined || schemaPath === undefined) {
    throw new CliError('usage: slimlake validate <fixture.json> --schema <schema.json>');
  }
  const schema = toSchema(await readJsonFile(schemaPath));
  const fixture = await readJsonFile(fixturePath);
  if (!Array.isArray(fixture)) throw new CliError('fixture must be a JSON array of rows');

  const result = validateRows(schema, fixture);
  if (result.ok) {
    console.log(`OK: ${fixture.length} rows match schema ${schema.version}`);
    return 0;
  }
  for (const error of result.errors) console.error(error);
  return 1;
}

async function cmdPlan(args: readonly string[]): Promise<number> {
  const { positionals } = parseArgs(args);
  const modulePath = positionals[0];
  if (modulePath === undefined) throw new CliError('usage: slimlake plan <dag.module>');
  const dag = await loadDag(modulePath);
  console.log(`dag ${dag.id}:`);
  for (const step of topologicalOrder(dag)) {
    const inputs =
      step.inputs.map((asset) => `${asset.id} (${asset.uri})`).join(', ') || '(none)';
    // A check declares no output: it asserts on a query and records nothing.
    if (step.kind === 'check') {
      console.log(`  ${step.id}: ${inputs} -> (check) ${step.query}`);
      continue;
    }
    const partition =
      step.output.partition === undefined ? '' : ` partition=${step.output.partition.join('/')}`;
    console.log(
      `  ${step.id}: ${inputs} -> ${step.output.id} (${step.output.uri}) [${step.output.format}]${partition}`,
    );
  }
  return 0;
}

async function cmdRun(args: readonly string[]): Promise<number> {
  const { positionals, options } = parseArgs(args);
  const modulePath = positionals[0];
  const inputJson = options.get('--input');
  if (modulePath === undefined || inputJson === undefined) {
    throw new CliError('usage: slimlake run <dag.module> --input <json>');
  }
  let input: unknown;
  try {
    input = JSON.parse(inputJson) as unknown;
  } catch (error) {
    throw new CliError(`--input is not valid JSON: ${errorMessage(error)}`);
  }

  const dag = await loadDag(modulePath);
  const store = createStore();
  const runId = randomUUID();
  const startedAt = new Date().toISOString();
  const ctx = createRunContext({
    runId,
    attempt: 1,
    startedAt,
    transport: store.transport,
    recordMaterialization: (m) => store.recordMaterialization(m),
  });
  await store.recordRun({ runId, jobId: dag.id, status: 'RUNNING', startedAt, attempt: 1 });
  const output = await runDag(dag, input, ctx);
  await store.recordRun({
    runId,
    jobId: dag.id,
    status: 'COMPLETE',
    startedAt,
    endedAt: new Date().toISOString(),
    attempt: 1,
  });
  const run = await store.getRun(runId);
  console.log(
    JSON.stringify({ runId, output, materializations: run?.materializations ?? [] }, null, 2),
  );
  return 0;
}

/** Entry point. Returns the process exit code; never throws. */
export async function main(argv: readonly string[] = process.argv.slice(2)): Promise<number> {
  const command = argv[0];
  const rest = argv.slice(1);
  try {
    switch (command) {
      case 'validate':
        return await cmdValidate(rest);
      case 'plan':
        return await cmdPlan(rest);
      case 'run':
        return await cmdRun(rest);
      case 'help':
      case '--help':
      case '-h':
        printUsage();
        return 0;
      default:
        printUsage();
        return 1;
    }
  } catch (error) {
    console.error(error instanceof Error ? error.message : String(error));
    return 1;
  }
}

const invokedDirectly: boolean = ((): boolean => {
  const entry = process.argv[1];
  if (entry === undefined) return false;
  try {
    return import.meta.url === pathToFileURL(entry).href;
  } catch {
    return false;
  }
})();

if (invokedDirectly) {
  void main().then((code) => {
    process.exitCode = code;
  });
}
