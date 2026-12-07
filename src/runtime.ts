/**
 * The runner. `runTransformation` is the single-step pipeline (validate,
 * execute with retry, validate, publish, record, emit); `runDag` walks a DAG
 * in topological order and feeds each step's output to its consumers.
 */

import type {
  Dag,
  DatasetSpec,
  Materialization,
  RunContext,
  RunEventInput,
  Transformation,
} from './core.js';
import { ensurePartitions, ensureTable } from './catalog.js';
import type { CatalogDependencies } from './catalog.js';
import { AssertionError, SchemaError } from './errors.js';
import { buildRunEvent } from './lineage.js';
import type { LineageTransport } from './lineage.js';
import { publishRows } from './publish.js';
import type { PublishDependencies } from './publish.js';
import { assetToDataset } from './uri.js';
import { validateInput, validateOutput } from './validate.js';

export interface RunContextInit {
  runId: string;
  parentRunId?: string;
  attempt: number;
  startedAt: string;
  transport: LineageTransport;
  recordMaterialization: (m: Materialization) => Promise<void>;
}

export interface RuntimeDependencies {
  publish?: PublishDependencies;
  /**
   * Glue catalog registration. Defaults to the real `@aws-sdk/client-glue`
   * port (a published dataset always gets a table); inject a fake in tests, or
   * set `SLIMLAKE_CATALOG=off` to skip. Failures are loud — a dataset that is
   * published but not queryable is a defect, not a warning.
   */
  catalog?: CatalogDependencies;
  sleep?: (ms: number) => Promise<void>;
}

/** Build the `RunContext` a transformation sees. */
export function createRunContext(init: RunContextInit): RunContext {
  return {
    runId: init.runId,
    attempt: init.attempt,
    startedAt: init.startedAt,
    ...(init.parentRunId === undefined ? {} : { parentRunId: init.parentRunId }),
    emit: async (event) => {
      const parentRunId = event.parentRunId ?? init.parentRunId;
      await init.transport.send(
        buildRunEvent({
          ...event,
          ...(parentRunId === undefined ? {} : { parentRunId }),
        }),
      );
    },
    recordMaterialization: async (m) => {
      await init.recordMaterialization(m);
    },
    assert: (check) => {
      if (!check.ok) throw new AssertionError(check.id, check.detail);
    },
  };
}

function defaultSleep(ms: number): Promise<void> {
  return new Promise((resolve) => {
    setTimeout(resolve, ms);
  });
}

function toRows(value: unknown): unknown[] {
  if (Array.isArray(value)) {
    const rows: unknown[] = [];
    for (const item of value) rows.push(item);
    return rows;
  }
  return [value];
}

export function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

async function emitBestEffort(
  ctx: RunContext,
  event: RunEventInput,
): Promise<void> {
  try {
    await ctx.emit(event);
  } catch {
    // Lineage must never mask the run or its failure.
  }
}

function jobOf(transformation: Transformation<unknown, unknown>): {
  namespace: string;
  name: string;
} {
  return { namespace: 'slimlake', name: transformation.id };
}

function inputDatasets(transformation: Transformation<unknown, unknown>): DatasetSpec[] {
  return transformation.inputs.map((asset) => assetToDataset(asset));
}

function outputDatasets(transformation: Transformation<unknown, unknown>): DatasetSpec[] {
  return [assetToDataset(transformation.output)];
}

/**
 * Validate the input, execute with the transformation's retry policy, validate
 * the output, publish it, record the materialization and emit COMPLETE (or
 * FAIL). Throws whatever the transformation threw once retries are exhausted.
 */
export async function runTransformation<I, O>(
  transformation: Transformation<I, O>,
  input: I,
  ctx: RunContext,
  deps: RuntimeDependencies | undefined = undefined,
): Promise<O> {
  const job = jobOf(transformation);
  try {
    // OpenLineage requires exactly one START per run, best-effort.
    await emitBestEffort(ctx, {
      eventType: 'START',
      runId: ctx.runId,
      ...(ctx.parentRunId === undefined ? {} : { parentRunId: ctx.parentRunId }),
      job,
      inputs: inputDatasets(transformation),
      outputs: outputDatasets(transformation),
    });

    const inputAsset = transformation.inputs[0];
    validateInput(inputAsset?.schema, input);

    const policy = transformation.retry;
    const attempts = policy?.attempts ?? 1;
    if (attempts < 1) throw new Error('retry.attempts must be at least 1');
    const baseDelay = policy?.delayMs ?? 1000;
    const sleepFn = deps?.sleep ?? defaultSleep;

    let result: O | undefined;
    let succeeded = false;
    let lastError: unknown;
    for (let attempt = 1; attempt <= attempts; attempt += 1) {
      try {
        result = await transformation.execute(input, ctx);
        succeeded = true;
        break;
      } catch (error) {
        lastError = error;
        if (error instanceof AssertionError || error instanceof SchemaError) throw error;
        if (attempt >= attempts) break;
        const delay = policy?.backoff === 'exp' ? baseDelay * 2 ** (attempt - 1) : baseDelay;
        await sleepFn(delay);
      }
    }
    if (!succeeded) throw lastError;

    const value = result as O;
    const rows = toRows(value);
    validateOutput(transformation.output.schema, rows);

    const materialization = await publishRows(transformation.output, rows, ctx, deps?.publish);
    await ctx.recordMaterialization(materialization);
    // A published dataset must also be queryable: register/refresh its Glue
    // table. Runs after the publish so a catalog failure cannot lose data, and
    // before COMPLETE so the run does not claim success without a table.
    await ensureTable(transformation.output, deps?.catalog);
    // A partitioned table with no catalog partitions returns nothing, so the
    // partitions are registered too (idempotent).
    await ensurePartitions(transformation.output, rows, deps?.catalog);

    await emitBestEffort(ctx, {
      eventType: 'COMPLETE',
      runId: ctx.runId,
      ...(ctx.parentRunId === undefined ? {} : { parentRunId: ctx.parentRunId }),
      job,
      inputs: inputDatasets(transformation),
      outputs: outputDatasets(transformation),
    });

    return value;
  } catch (error) {
    await emitBestEffort(ctx, {
      eventType: 'FAIL',
      runId: ctx.runId,
      ...(ctx.parentRunId === undefined ? {} : { parentRunId: ctx.parentRunId }),
      job,
      inputs: inputDatasets(transformation),
      outputs: outputDatasets(transformation),
      errorMessage: errorMessage(error),
    });
    throw error;
  }
}

/**
 * Kahn's algorithm over the asset-id edges between steps. A step depends on
 * another when one of its input asset ids equals the other step's output id.
 */
export function topologicalOrder(dag: Dag): Transformation[] {
  const steps = dag.steps;
  const indexByOutputId = new Map<string, number>();
  for (let index = 0; index < steps.length; index += 1) {
    const step = steps[index];
    if (step !== undefined) indexByOutputId.set(step.output.id, index);
  }

  const indegree: number[] = steps.map(() => 0);
  const dependents: number[][] = steps.map(() => []);

  for (let index = 0; index < steps.length; index += 1) {
    const step = steps[index];
    if (step === undefined) continue;
    for (const asset of step.inputs) {
      const producer = indexByOutputId.get(asset.id);
      if (producer === undefined || producer === index) continue;
      dependents[producer]?.push(index);
      indegree[index] = (indegree[index] ?? 0) + 1;
    }
  }

  const queue: number[] = [];
  for (let index = 0; index < steps.length; index += 1) {
    if ((indegree[index] ?? 0) === 0) queue.push(index);
  }

  const order: Transformation[] = [];
  while (queue.length > 0) {
    const index = queue.shift();
    if (index === undefined) break;
    const step = steps[index];
    if (step === undefined) continue;
    order.push(step);
    for (const dependent of dependents[index] ?? []) {
      indegree[dependent] = (indegree[dependent] ?? 0) - 1;
      if ((indegree[dependent] ?? 0) === 0) queue.push(dependent);
    }
  }

  if (order.length !== steps.length) {
    throw new Error(`dag "${dag.id}" has a cycle or duplicate output asset ids`);
  }
  return order;
}

function resolveStepInput(
  step: Transformation<unknown, unknown>,
  produced: Map<string, unknown>,
  fallback: unknown,
): unknown {
  if (step.inputs.length === 0) return fallback;
  if (step.inputs.length === 1) {
    const asset = step.inputs[0];
    if (asset === undefined) return fallback;
    const value = produced.get(asset.id);
    return value === undefined ? fallback : value;
  }
  const values: unknown[] = [];
  for (const asset of step.inputs) {
    const value = produced.get(asset.id);
    values.push(value === undefined ? fallback : value);
  }
  return values;
}

/**
 * Run every step in topological order, feeding each output to the steps that
 * declare it as an input. Returns the last step's output.
 */
export async function runDag(
  dag: Dag,
  input: unknown,
  ctx: RunContext,
  deps: RuntimeDependencies | undefined = undefined,
): Promise<unknown> {
  const order = topologicalOrder(dag);
  if (order.length === 0) throw new Error(`dag "${dag.id}" has no steps`);

  const produced = new Map<string, unknown>();
  let lastOutput: unknown;
  let hasOutput = false;
  for (const step of order) {
    const stepInput = resolveStepInput(step, produced, input);
    const output = await runTransformation(step, stepInput, ctx, deps);
    produced.set(step.output.id, output);
    lastOutput = output;
    hasOutput = true;
  }
  if (!hasOutput) throw new Error(`dag "${dag.id}" produced no output`);
  return lastOutput;
}
