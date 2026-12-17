# slimlake

A lean, opinionated framework for lake pipelines. Slim to use (a handful of
types), real machinery underneath:

- **typed assets** — every input and output carries a schema;
- **schema validation** — rows are checked before they enter and before they
  leave a transformation;
- **additive-only evolution** — the only legal schema change is adding a
  nullable column;
- **materialization records** — rows, bytes, digest, schema version, partition;
- **run / parent-run ids** — every execution and event is attributable;
- **OpenLineage lineage** — spec `2-0-2` `RunEvent` JSON to S3;
- **idempotent S3 publish** — the key is a pure function of coordinates,
  partition and content digest, so a re-run is a no-op;
- **Glue catalog registration** — a published dataset automatically gets a
  Glue table, kept in sync as the schema grows;
- **retry** — fixed or exponential backoff around the transformation body;
- **data-quality assertions** — `ctx.assert` throws and stops the publish.

Workers are AWS Lambda **Event Functions** (W1) and **Web Functions**; the same
transformation code runs in both.

## Install

```bash
npm install slimlake
```

Node.js 20+.

## Worked example

```ts
import { createRunContext, createStore, NoopTransport, runDag, schema } from 'slimlake';
import type { Asset, Dag, Transformation } from 'slimlake';

const raw = schema({
  version: '1',
  columns: [
    { name: 'id', type: 'number' },
    { name: 'amount', type: 'number' },
  ],
});

// Adding a nullable column is additive; removing or retyping is rejected.
const curated = schema({
  version: '2',
  columns: [
    { name: 'id', type: 'number' },
    { name: 'amount', type: 'number' },
    { name: 'currency', type: 'string', nullable: true },
    // Partition columns live in the rows; the framework reads them to build
    // the object key (`.../dt=2026-12-06/part-<digest>.jsonl`).
    { name: 'dt', type: 'string', nullable: true },
  ],
});

type RawRow = { id: number; amount: number };
type CuratedRow = RawRow & { currency: string; dt: string };

const rawAsset: Asset = {
  id: 'raw',
  uri: 's3://my-bucket/lake/raw',
  format: 'jsonl',
  location: 'lake',
  schema: raw,
};

const curatedAsset: Asset = {
  id: 'curated',
  uri: 's3://my-bucket/lake/curated',
  format: 'jsonl',
  location: 'lake',
  partition: ['dt'],
  schema: curated,
};

const enrich: Transformation<RawRow[], CuratedRow[]> = {
  id: 'enrich',
  inputs: [rawAsset],
  output: curatedAsset,
  retry: { attempts: 3, backoff: 'exp', delayMs: 100 },
  async execute(rows, ctx) {
    ctx.assert({ id: 'non-empty', ok: rows.length > 0, detail: 'no rows' });
    return rows.map((row) => ({ ...row, currency: 'EUR', dt: '2026-12-06' }));
  },
};

const dag: Dag = { id: 'enrich-dag', steps: [enrich] };

const store = createStore(); // in-memory; pass { dynamoTable: 'slimlake-runs' } in prod
const runId = 'run-2026-12-06-0001';
const startedAt = new Date().toISOString();
await store.recordRun({ runId, jobId: dag.id, status: 'RUNNING', startedAt, attempt: 1 });

const ctx = createRunContext({
  runId,
  attempt: 1,
  startedAt,
  transport: new NoopTransport(), // or new S3LineageTransport({ bucket })
  recordMaterialization: (m) => store.recordMaterialization(m),
});

const result = await runDag(dag, [{ id: 1, amount: 10 }], ctx);
await store.recordRun({ runId, jobId: dag.id, status: 'COMPLETE', startedAt, attempt: 1 });
console.log(result); // [{ id: 1, amount: 10, currency: 'EUR', dt: '2026-12-06' }]
```

With no `publish` dependency injected, `runDag` publishes through
`@aws-sdk/client-s3` and therefore needs AWS credentials and a real `s3://`
URI. Tests and local scripts inject a fake port (see
[Testing](#testing-with-fakes)).

## Public API

### Types (`core.ts`)

```ts
interface Column { name: string; type: string; nullable: boolean; description?: string }
interface Schema { version: string; columns: Column[]; compatibility: 'additive' }
interface Asset<T = unknown> {
  id: string; uri: string; schema?: Schema;
  format: 'jsonl' | 'parquet' | 'iceberg';
  partition?: string[]; location: 'lake' | 'staging' | 'external';
  database?: string;   // Glue database; defaults to the URI-derived one
}
interface Materialization {
  runId: string; assetId: string; schemaVersion: string; partition?: string;
  rows: number; bytes: number; digest: string; publishedAt: string;
}
interface RunContext {
  runId: string; parentRunId?: string; attempt: number; startedAt: string;
  emit(event: RunEventInput): Promise<void>;
  recordMaterialization(m: Materialization): Promise<void>;
  assert(check: DataQualityCheck): void; // throws AssertionError on failure
}
interface RetryPolicy { attempts: number; backoff: 'fixed' | 'exp'; delayMs?: number }
/** A row-in/row-out step. */
interface Transformation<I = unknown, O = unknown> {
  id: string; inputs: Asset[]; output: Asset<O>; kind: 'rows';
  worker?: 'event' | 'web'; retry?: RetryPolicy;
  execute(input: I, ctx: RunContext): Promise<O>;
}
/** The slice of SQL execution slimlake needs, so any engine can be injected. */
interface SqlPort {
  run(statement: string): Promise<{ rowsAffected: number }>;
  runQuery(statement: string): Promise<unknown[]>; // rows keyed by column name
}
/** A SQL stage: its statements run in order through an injected `SqlPort`. */
interface SqlTransformation {
  id: string; inputs: Asset[]; output: Asset; kind: 'sql';
  statements: string[]; worker?: 'event' | 'web'; retry?: RetryPolicy;
}
/**
 * A data-quality check: runs `query` and asserts on the result. Produces no
 * data — records no materialization and no output (see below).
 */
interface DataQualityTransformation {
  id: string; inputs: Asset[]; kind: 'check';
  query: string; maxRows?: number;   // default 0 — fail if more rows come back
  assert?: (rows: unknown[], ctx: RunContext) => void | Promise<void>;
  worker?: 'event' | 'web'; retry?: RetryPolicy;
}
/** One step of a DAG: a row transformation, a SQL stage, or a data-quality check. */
type Step = Transformation<unknown, unknown> | SqlTransformation | DataQualityTransformation;
interface Dag { id: string; steps: Step[] }
interface DataQualityCheck { id: string; ok: boolean; detail?: string }
```

### Schemas (`schema.ts`)

- `schema({ version, columns })` — DSL; `nullable` defaults to `false`.
- `validateRows(schema, rows)` — returns `{ ok: true }` or
  `{ ok: false, errors }`. Unknown columns, missing/null values in
  non-nullable columns and type mismatches are all reported.
- `checkCompatibility(prev, next)` — additive-only: adding a nullable column
  is `ok`; remove, rename, type change and nullability change are errors.
- `toGlueDdl(asset)` — `CREATE EXTERNAL TABLE` DDL.
- `toParquetSchema(asset)` — `{ type: 'struct', fields: [...] }`.

### Publishing (`publish.ts`)

`publishRows(asset, rows, ctx, deps?)` writes to the asset URI and returns a
`Materialization`. The key is deterministic:

```
<s3 prefix>/<partition values>/part-<sha256>.jsonl
```

The digest is the sha256 of the canonical rows (object keys sorted). A
repeat publish of the same rows finds the existing object with `HeadObject` and
skips the write.

### Catalog (`catalog.ts`)

Every published asset is registered in the Glue Data Catalog, so the dataset is
queryable through Athena without a separate DDL step. `runTransformation`
ensures the table after a successful publish.

- `ensureTable(asset, deps?)` — creates the table when absent; when it exists
  and the schema grew, adds the new columns (additive-only); returns
  `{ database, table, created, altered, columnsAdded, skipped }`.
- `toGlueTableInput(asset)` — the Glue `TableInput` (columns, partition keys,
  SerDe, location).
- `NoopCatalogPort` — does nothing (tests, local runs).
- Skips non-lake assets (`location !== 'lake'`), `iceberg` (engine-created)
  and schema-less assets.

The Glue calls go through an injectable port, so tests stay hermetic:

```ts
import { runTransformation, NoopCatalogPort } from 'slimlake';

await runTransformation(t, input, ctx, {
  catalog: { glue: new NoopCatalogPort() },   // or a fake
});
```

The default port talks to `@aws-sdk/client-glue` (`GetTable`/`CreateTable`/
`UpdateTable`). Grant the job's role those actions on the database, or set
`SLIMLAKE_CATALOG=off` to skip registration. A registration failure fails the
run — a dataset that is published but not queryable is a defect.

The table's database is `asset.database` when set, otherwise derived from the
URI (the last-but-one prefix segment). The table name is always the last
prefix segment.

### Lineage (`lineage.ts`)

- `buildRunEvent(input)` — a spec `2-0-2` `RunEvent` object:
  `eventTime`, `producer`, `schemaURL`, `run.runId`, `run.facets.parent`
  (when `parentRunId` is set), `job.namespace/name`, `job.facets.jobType`,
  and `inputs`/`outputs` datasets (`namespace: s3://<bucket>`, `name: <prefix>`).
- `S3LineageTransport` — writes
  `s3://<bucket>/lake/lineage/dt=<date>/<runId>-<eventType>.json`.
- `NoopTransport`, `CompositeTransport`.

### Store (`store.ts`)

```ts
const store = createStore();                                  // in-memory
const store = createStore({ dynamoTable: 'slimlake-runs' });  // DynamoDB
const store = createStore({ s3Bucket: 'my-bucket' });         // + S3 lineage
```

`recordRun`, `recordMaterialization`, `listRuns({ status?, jobId?, limit? })`,
`getRun(runId)`. The DynamoDB layout is `pk RUN#<runId>` / `sk META` for run
metadata and `sk MAT#<assetId>#<partition>` for materializations, with
`GSI1 JOB#<jobId>` and `GSI2 STATUS#<status>` (both sorted by `startedAt`).

### Runtime (`runtime.ts`)

- `runTransformation(t, input, ctx, deps?)` — validate input → execute with
  retry → validate output → publish → record materialization → ensure the Glue
  table → emit `COMPLETE`/`FAIL`.
- `runDag(dag, input, ctx, deps?)` — topological order over `dag.steps`,
  feeding outputs to downstream inputs. Steps may be row transformations or
  SQL stages; a SQL stage's output is stored as a `{ rowsAffected }` marker
  under its output asset id so downstream steps order after it.
- `createRunContext(...)` — build a `RunContext`.
- `topologicalOrder(dag)` — exposed for the CLI and tests.

### SQL stages (`sql.ts`)

A DAG step can be a `SqlTransformation` instead of a `Transformation`: its
`statements` run in order through an injected `SqlPort`, so no table, lake or
Athena detail is hardcoded in slimlake's core.

- `SqlPort.run(statement): Promise<{ rowsAffected }>` — injectable; production
  ships `AthenaSqlPort` (`@aws-sdk/client-athena`) with workgroup/database/
  results-location options.
- `SqlPort.runQuery(statement): Promise<unknown[]>` — runs a statement and
  returns its rows, each an object keyed by column name. `AthenaSqlPort`
  starts the query, polls to a terminal state, and pages `GetQueryResults` on
  `NextToken` (Athena returns up to 1,000 rows per call). Every value comes
  back as a string from Athena; the core never interprets values.
- `runSqlTransformation(t, ctx, deps?)` — emits lineage START, runs the
  statements under the step's retry policy, sums `rowsAffected`, records a
  `Materialization` (digest = sha256 of the joined statements, bytes = statement
  text length, rows = the sum), emits COMPLETE/FAIL. **The SQL owns the output's
  schema**: the output asset must declare a schema (columns), and slimlake
  neither publishes rows nor registers a Glue table for a SQL stage — the
  stage's SQL does. The output is stored under its asset id as a marker
  `{ rowsAffected }`, not as rows, so downstream steps can still order after it.
- Lineage is dataset-level: the declared `inputs`/`outputs` assets become the
  OpenLineage datasets, and the asset ids form the stage graph (a stage's
  output id is another stage's input id). Column-level lineage is out of scope
  — it would require SQL parsing — and is deliberately not implemented.
- The digest pins the exact SQL text that produced the output. A stage's SQL
  should live in a named, versioned file in the consumer repo; one stage = one
  job ("copy from raw", "do this mart") rather than one huge inline query.
- Athena does not report rows affected, so Athena-backed stages record
  `rows: 0`; bytes and digest still reflect the statements.

### Data-quality checks (`runtime.ts`)

A check step runs a query and asserts on its result — slimlake's answer to
"run this query and fail if it returns violation rows":

```ts
{
  id: 'no-stale-rows';
  inputs: [curated];              // lineage: the datasets the check reads
  kind: 'check';
  query: 'SELECT * FROM curated WHERE stale = true';
  maxRows: 0;                     // default 0: any row fails the check
  // or a predicate:
  assert: (rows, ctx) => {
    if (rows.length > 0) ctx.assert({ id: 'no-stale-rows', ok: false, detail: `${rows.length} stale rows` });
  };
  retry: { attempts: 3, backoff: 'exp', delayMs: 100 };
}
```

- `maxRows` (default `0`): fail when the query returns more rows than `maxRows`.
  A count query (`SELECT count(*) ...`) returns one row, so pair it with a
  `maxRows` suited to the count or with `assert`.
- `assert`: a predicate called with `(rows, ctx)`. Report failure by calling
  `ctx.assert({ ok: false, detail })` from within it, or by throwing.
- On failure the run stops: `ctx.assert` throws `AssertionError`, the check
  emits `FAIL`, and `runDag` throws — downstream steps never run.
- `retry` applies to the query only: a failing query is retried under the
  step's policy; an assertion failure is not retried (the data won't change
  between attempts).
- A check produces no data, so it records **no materialization and no output**:
  it asserts on datasets the store already holds, and recording a materialization
  would claim a dataset exists that doesn't. It still emits lineage
  (`START`/`COMPLETE`/`FAIL`) with its `inputs`, so the check is attributable
  in OpenLineage, and its inputs order it after the steps that produce them.
  A check cannot be an input to another step.

### Workers (`workers/`)

```ts
import { toLambdaHandler } from 'slimlake';
export const handler = toLambdaHandler(dag, store);

import { toWebHandler, startWebServer } from 'slimlake';
// Lambda Web Function: bind to AWS_LAMBDA_HTTP_ENDPOINT
startWebServer(dag, store);
// or use the listener directly
const server = http.createServer(toWebHandler(dag, store));
```

`POST /run` with `{ "input": ..., "runId"?: ..., "parentRunId"?: ... }` runs the
DAG; `GET /health` reports the endpoint. The Lambda adapter accepts an API
Gateway v2 / Function URL event and returns `{ statusCode, body }`.

### Errors (`errors.ts`)

`SchemaError`, `AssertionError`, `LineageError`.

## CLI

```bash
slimlake validate <fixture.json> --schema <schema.json>
slimlake plan <dag.module>
slimlake run <dag.module> --input <json>
```

`plan` prints the topological order; `run` executes the DAG and prints the
output plus materializations. `validate` exits `1` and prints every row error
when the fixture does not match.

## Testing with fakes

No AWS calls are needed in tests: inject an `S3ObjectPort` and a
`LineageTransport`, and use the in-memory store.

```ts
const s3: S3ObjectPort = {
  async headObject({ bucket, key }) { return { found: false }; },
  async putObject({ bucket, key, body }) { /* record */ },
};
await runTransformation(t, input, ctx, { publish: { s3 }, sleep: async () => {} });
```

## W1 limitations

- Every format is written as JSONL. `parquet` assets use the `.parquet`
  extension so readers can route on it, but the bytes are JSONL until a real
  Parquet writer lands; `iceberg` assets are written as JSONL staging files.
- `toParquetSchema` is a schema description, not a writer.
- No CDK/infra; this is the library surface only.

## Orchestration (the single-Lambda boundary)

`runDag` runs as one Lambda invocation, so a multi-stage pipeline is bounded by
the Lambda timeout. For long nightly pipelines, orchestrate stage-by-stage: a
Step Functions state machine calls slimlake once per stage (each invocation
writes its own run row), or run a single slimlake DAG for short jobs. slimlake
does not ship an SFN orchestrator — the DAG declaration plus the per-stage
materialization digest is what makes each stage comprehensible on its own.

## Releasing

⚑ **Work on a branch and open a PR — never push straight to `main`.** Merging
the PR is what publishes: `.github/workflows/publish.yml` runs the gates on the
merge (`typecheck`, `lint`, `test`, `build`) and then `npm publish`es the
version found in `package.json` (it skips when that version is already on npm).
Bump the version in the PR. The publish uses npm trusted publishing (OIDC), so
it only runs from the merge — a local `npm publish` is not the release path.

The workflow actions are pinned to majors that do not run on the deprecated
Node 20 runtime (`actions/checkout@v7`, `actions/setup-node@v7`); the steps
themselves run on Node 26.

## License

MIT — see [LICENSE](./LICENSE).
