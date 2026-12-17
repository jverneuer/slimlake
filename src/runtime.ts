/**
 * The runner. `runTransformation` is the single-step pipeline (validate,
 * execute with retry, validate, publish, record, emit); `runDag` walks a DAG
 * in topological order and feeds each step's output to its consumers.
 */

import { createHash } from 'node:crypto';

import type {
  Asset,
  Dag,
  DataQualityTransformation,
  DatasetSpec,
  Materialization,
  RunContext,
  RunEventInput,
  SqlPort,
  SqlTransformation,
  Step,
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
  /**
   * SQL stage execution. Required whenever a DAG contains a `sql` step;
   * inject `@aws-sdk/client-athena`-backed `AthenaSqlPort` in production or a
   * fake in tests. The core never imports Athena itself.
   */
  sql?: SqlPort;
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

function jobOf(step: { id: string }): { namespace: string; name: string } {
  return { namespace: 'slimlake', name: step.id };
}

function inputDatasets(step: { inputs: Asset[] }): DatasetSpec[] {
  return step.inputs.map((asset) => assetToDataset(asset));
}

function outputDatasets(step: { output: Asset }): DatasetSpec[] {
  return [assetToDataset(step.output)];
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
  // A SQL stage's output is a `{ rowsAffected }` marker, not rows; a downstream
  // row step that lists it as an input receives the marker as-is and is not
  // validated against the output's schema.
  skipInputValidation = false,
): Promise<O> {
  const job = jobOf(transformation as Transformation<unknown, unknown>);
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
    if (!skipInputValidation) validateInput(inputAsset?.schema, input);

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
 * Run one SQL stage: emit lineage START, run its statements in order under the
 * step's retry policy (a failure throws and the whole batch is retried from the
 * first statement), sum `rowsAffected`, record a `Materialization` whose digest
 * is the sha256 of the joined statements and whose bytes are the statement text
 * length, then emit COMPLETE (or FAIL). Throws whatever the port threw once
 * retries are exhausted.
 *
 * The SQL owns the output's schema: this does NOT call `publishRows` or
 * `ensureTable`, and records no rows — a SQL stage's output is a marker, not a
 * row set.
 */
export async function runSqlTransformation(
  transformation: SqlTransformation,
  ctx: RunContext,
  deps: RuntimeDependencies | undefined = undefined,
): Promise<{ rowsAffected: number }> {
  const job = jobOf(transformation);
  try {
    // The output schema is the stage's contract: a SQL step without one is a
    // defect, not something slimlake can guess. Column-level lineage is out of
    // scope — dataset-level lineage (inputs/outputs) is emitted below.
    if (
      transformation.output.schema === undefined ||
      transformation.output.schema.columns.length === 0
    ) {
      throw new SchemaError(`sql step "${transformation.id}" declares no output schema`);
    }

    await emitBestEffort(ctx, {
      eventType: 'START',
      runId: ctx.runId,
      ...(ctx.parentRunId === undefined ? {} : { parentRunId: ctx.parentRunId }),
      job,
      inputs: inputDatasets(transformation),
      outputs: outputDatasets(transformation),
    });

    const port = deps?.sql;
    if (port === undefined) {
      throw new Error(`sql step "${transformation.id}" needs a SqlPort (deps.sql)`);
    }

    const policy = transformation.retry;
    const attempts = policy?.attempts ?? 1;
    if (attempts < 1) throw new Error('retry.attempts must be at least 1');
    const baseDelay = policy?.delayMs ?? 1000;
    const sleepFn = deps?.sleep ?? defaultSleep;

    let rowsAffected = 0;
    let succeeded = false;
    let lastError: unknown;
    for (let attempt = 1; attempt <= attempts; attempt += 1) {
      let attemptRows = 0;
      try {
        for (const statement of transformation.statements) {
          const result = await port.run(statement);
          attemptRows += result.rowsAffected;
        }
        rowsAffected = attemptRows;
        succeeded = true;
        break;
      } catch (error) {
        lastError = error;
        if (attempt >= attempts) break;
        const delay = policy?.backoff === 'exp' ? baseDelay * 2 ** (attempt - 1) : baseDelay;
        await sleepFn(delay);
      }
    }
    if (!succeeded) throw lastError;

    const statementsText = transformation.statements.join('\n');
    const materialization: Materialization = {
      runId: ctx.runId,
      assetId: transformation.output.id,
      schemaVersion: transformation.output.schema?.version ?? '0.0.0',
      rows: rowsAffected,
      bytes: Buffer.byteLength(statementsText, 'utf8'),
      digest: createHash('sha256').update(statementsText, 'utf8').digest('hex'),
      publishedAt: new Date().toISOString(),
    };
    await ctx.recordMaterialization(materialization);

    await emitBestEffort(ctx, {
      eventType: 'COMPLETE',
      runId: ctx.runId,
      ...(ctx.parentRunId === undefined ? {} : { parentRunId: ctx.parentRunId }),
      job,
      inputs: inputDatasets(transformation),
      outputs: outputDatasets(transformation),
    });

    return { rowsAffected };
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
 * Run one data-quality check: emit lineage START, run `query` through the
 * injected `SqlPort` under the step's retry policy, evaluate `maxRows` (default
 * 0 — any row fails) and/or the `assert` predicate, then emit COMPLETE (or
 * FAIL). Throws whatever the query or the assertion threw once retries are
 * exhausted.
 *
 * A check produces no data: it records no materialization and no output. The
 * query runs against the store the port talks to; slimlake neither publishes
 * rows nor registers a Glue table for a check. Its `inputs` are lineage and
 * ordering only — they are declared on the START event and still make the check
 * run after the steps that produce them.
 */
export async function runDataQualityTransformation(
  transformation: DataQualityTransformation,
  ctx: RunContext,
  deps: RuntimeDependencies | undefined = undefined,
): Promise<void> {
  const job = jobOf(transformation);
  try {
    await emitBestEffort(ctx, {
      eventType: 'START',
      runId: ctx.runId,
      ...(ctx.parentRunId === undefined ? {} : { parentRunId: ctx.parentRunId }),
      job,
      inputs: inputDatasets(transformation),
      outputs: [],
    });

    const port = deps?.sql;
    if (port === undefined || typeof port.runQuery !== 'function') {
      throw new Error(`check step "${transformation.id}" needs a SqlPort with runQuery (deps.sql)`);
    }

    const policy = transformation.retry;
    const attempts = policy?.attempts ?? 1;
    if (attempts < 1) throw new Error('retry.attempts must be at least 1');
    const baseDelay = policy?.delayMs ?? 1000;
    const sleepFn = deps?.sleep ?? defaultSleep;

    let rows: unknown[] = [];
    let succeeded = false;
    let lastError: unknown;
    for (let attempt = 1; attempt <= attempts; attempt += 1) {
      try {
        rows = await port.runQuery(transformation.query);
        succeeded = true;
        break;
      } catch (error) {
        lastError = error;
        if (error instanceof AssertionError) throw error;
        if (attempt >= attempts) break;
        const delay = policy?.backoff === 'exp' ? baseDelay * 2 ** (attempt - 1) : baseDelay;
        await sleepFn(delay);
      }
    }
    if (!succeeded) throw lastError;

    const maxRows = transformation.maxRows ?? 0;
    if (rows.length > maxRows) {
      ctx.assert({
        id: transformation.id,
        ok: false,
        detail: `check "${transformation.id}" returned ${rows.length} rows, maxRows is ${maxRows}`,
      });
    }
    if (transformation.assert !== undefined) {
      await transformation.assert(rows, ctx);
    }

    await emitBestEffort(ctx, {
      eventType: 'COMPLETE',
      runId: ctx.runId,
      ...(ctx.parentRunId === undefined ? {} : { parentRunId: ctx.parentRunId }),
      job,
      inputs: inputDatasets(transformation),
      outputs: [],
    });
  } catch (error) {
    await emitBestEffort(ctx, {
      eventType: 'FAIL',
      runId: ctx.runId,
      ...(ctx.parentRunId === undefined ? {} : { parentRunId: ctx.parentRunId }),
      job,
      inputs: inputDatasets(transformation),
      outputs: [],
      errorMessage: errorMessage(error),
    });
    throw error;
  }
}

/**
 * Kahn's algorithm over the asset-id edges between steps. A step depends on
 * another when one of its input asset ids equals the other step's output id.
 * A check step declares no output, so it registers nothing — but its inputs
 * still make it run after their producers.
 */
export function topologicalOrder(dag: Dag): Step[] {
  const steps = dag.steps;
  const indexByOutputId = new Map<string, number>();
  for (let index = 0; index < steps.length; index += 1) {
    const step = steps[index];
    if (step !== undefined && step.kind !== 'check') indexByOutputId.set(step.output.id, index);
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

  const order: Step[] = [];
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
  for (const step of order) {
    if (step.kind === 'sql') {
      // A SQL stage owns its output's schema: slimlake neither publishes rows
      // nor registers a Glue table for it. Record a marker under its output id
      // so downstream steps still order after it; the marker is not rows.
      const { rowsAffected } = await runSqlTransformation(step, ctx, deps);
      const output = { rowsAffected };
      produced.set(step.output.id, output);
      lastOutput = output;
      continue;
    }
    if (step.kind === 'check') {
      // A check produces nothing: no output is recorded, so nothing can
      // consume it. Its inputs are lineage and ordering only.
      await runDataQualityTransformation(step, ctx, deps);
      continue;
    }
    const stepInput = resolveStepInput(step, produced, input);
    // A step consuming a SQL stage's output receives the `{ rowsAffected }`
    // marker, not rows: skip input schema validation for it.
    const inputIsSqlMarker =
      typeof stepInput === 'object' &&
      stepInput !== null &&
      !Array.isArray(stepInput) &&
      'rowsAffected' in stepInput;
    const output = await runTransformation(step, stepInput, ctx, deps, inputIsSqlMarker);
    produced.set(step.output.id, output);
    lastOutput = output;
  }
  return lastOutput;
}
