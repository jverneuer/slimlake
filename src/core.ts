/**
 * The wire types of slimlake. These are deliberately small: an asset is a
 * typed pointer at a URI, a transformation is a typed function over assets,
 * and a run context is the only thing a transformation sees of the world.
 */

export interface Column {
  name: string;
  type: string;
  nullable: boolean;
  description?: string;
}

export interface Schema {
  version: string;
  columns: Column[];
  compatibility: 'additive';
}

// `T` is the row type callers attach to an asset. The wire shape is
// type-erased, so the interface body intentionally does not read it.
// eslint-disable-next-line @typescript-eslint/no-unused-vars
export interface Asset<T = unknown> {
  id: string;
  uri: string;
  schema?: Schema;
  format: 'jsonl' | 'parquet' | 'iceberg';
  partition?: string[];
  location: 'lake' | 'staging' | 'external';
  /**
   * The Glue database the published dataset is registered in. Optional: when
   * omitted the catalog derives it from the URI (the last-but-one prefix
   * segment, see `glueTable`). Set it when the lake tables live in a named
   * database that the URI does not carry (e.g. `str_analytics_production`).
   */
  database?: string;
  /**
   * How a re-publish of the same partition behaves. `append` (default) keeps
   * every object — right for raw/bronze observations, where each pull is
   * history. `latest` keeps ONE object per partition (the newest publish) —
   * right for a latest-observation-wins silver, where a re-computed date must
   * replace the previous one instead of accumulating duplicates that a query
   * would read side by side.
   */
  mode?: 'append' | 'latest';
}

export interface Materialization {
  runId: string;
  assetId: string;
  schemaVersion: string;
  partition?: string;
  rows: number;
  bytes: number;
  digest: string;
  publishedAt: string;
}

export type RunEventType = 'START' | 'RUNNING' | 'COMPLETE' | 'FAIL' | 'ABORT';

/**
 * A dataset reference in an OpenLineage event. Give `uri` (an `s3://` URI) or
 * an explicit `namespace`/`name` pair; `uri` wins because it carries both.
 */
export interface DatasetSpec {
  uri?: string;
  namespace?: string;
  name?: string;
  facets?: Record<string, unknown>;
}

/** The slimlake-shaped input to {@link import('./lineage.js').buildRunEvent}. */
export interface RunEventInput {
  eventType: RunEventType;
  runId: string;
  parentRunId?: string;
  job: { namespace: string; name: string; type?: 'BATCH' | 'STREAM' };
  inputs?: DatasetSpec[];
  outputs?: DatasetSpec[];
  eventTime?: string;
  producer?: string;
  errorMessage?: string;
}

export interface RunContext {
  runId: string;
  parentRunId?: string;
  attempt: number;
  startedAt: string;
  emit(event: RunEventInput): Promise<void>;
  recordMaterialization(m: Materialization): Promise<void>;
  assert(check: DataQualityCheck): void;
}

export interface RetryPolicy {
  attempts: number;
  backoff: 'fixed' | 'exp';
  delayMs?: number;
}

/** A SQL stage: its statements run against the data store through an injected `SqlPort`. */
export interface SqlPort {
  /** Run one statement, returning the rows it affected (port-dependent; Athena reports 0). */
  run(statement: string): Promise<{ rowsAffected: number }>;
  /**
   * Run one statement and return its rows, each row an object keyed by column
   * name. Port-dependent; Athena returns every value as a string. The core
   * never interprets the values — a check step's `assert` or `maxRows` does.
   */
  runQuery(statement: string): Promise<unknown[]>;
}

/** A row-in/row-out transformation (the original slimlake step). */
export interface Transformation<I = unknown, O = unknown> {
  id: string;
  inputs: Asset[];
  output: Asset<O>;
  kind: 'rows';
  worker?: 'event' | 'web';
  retry?: RetryPolicy;
  execute(input: I, ctx: RunContext): Promise<O>;
}

/**
 * A SQL stage. Its `statements` run in order through the injected `SqlPort`;
 * the SQL itself owns the schema, so slimlake neither publishes rows nor
 * registers a Glue table for the output asset. The output is a marker
 * (`{ rowsAffected }`), not rows.
 */
export interface SqlTransformation {
  id: string;
  inputs: Asset[];
  output: Asset;
  kind: 'sql';
  statements: string[];
  worker?: 'event' | 'web';
  retry?: RetryPolicy;
}

/**
 * A data-quality check. It runs `query` through the injected `SqlPort` and
 * asserts on the result: `maxRows` (default 0 — any row fails) and/or an
 * `assert` predicate that calls `ctx.assert` (or throws) on failure.
 *
 * A check produces no data: it records no materialization and no output, so it
 * cannot be an input to another step. Its `inputs` are lineage only — the
 * datasets the query reads — and they still order the check after their
 * producers in the DAG. Lineage (START/COMPLETE/FAIL) is emitted with those
 * inputs so the check is attributable in OpenLineage even though it writes
 * nothing.
 */
export interface DataQualityTransformation {
  id: string;
  /** The datasets the query reads — lineage and ordering only, never validated as rows. */
  inputs: Asset[];
  kind: 'check';
  /** A statement that returns violation rows (or a single count row). */
  query: string;
  /** Fail when the query returns more than this many rows. Defaults to 0. */
  maxRows?: number;
  /**
   * Predicate form: called with the query rows and the run context. A failure
   * is reported by calling `ctx.assert({ ok: false, detail })` from within it,
   * or by throwing. Not retried on failure — same as `Transformation` and
   * `SqlTransformation` assertion failures.
   */
  assert?: (rows: unknown[], ctx: RunContext) => void | Promise<void>;
  worker?: 'event' | 'web';
  retry?: RetryPolicy;
}

/** One step of a DAG: a row transformation, a SQL stage, or a data-quality check. */
export type Step =
  | Transformation<unknown, unknown>
  | SqlTransformation
  | DataQualityTransformation;

export interface Dag {
  id: string;
  steps: Step[];
}

export interface DataQualityCheck {
  id: string;
  ok: boolean;
  detail?: string;
}
