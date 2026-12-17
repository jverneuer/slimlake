/**
 * Athena-backed `SqlPort`: each statement is started with `StartQueryExecution`,
 * polled via `GetQueryExecution` until it reaches a terminal state, and failed
 * queries throw. The core never imports Athena — this adapter lives at the
 * edge and is injected into `runDag` through `RuntimeDependencies.sql`.
 *
 * Athena does not report rows affected for a statement execution, so `run`
 * returns `rowsAffected: 0`; a stage's materialization still records the
 * statements' digest and byte length, and `rows: 0` honestly reflects that
 * Athena cannot supply the count.
 */

import {
  AthenaClient,
  GetQueryExecutionCommand,
  QueryExecutionState,
  StartQueryExecutionCommand,
} from '@aws-sdk/client-athena';

import type { SqlPort } from './core.js';

export interface AthenaSqlPortOptions {
  /** Athena workgroup the statements run in. */
  workgroup: string;
  /** Database each statement is executed against. */
  database: string;
  /** S3 location query results are written to (e.g. `s3://bucket/results/`). */
  resultsLocation: string;
  /** Inject an `AthenaClient` (tests); defaults to a real one. */
  client?: AthenaClient;
  /** Poll interval in milliseconds between `GetQueryExecution` calls (default 1000). */
  pollIntervalMs?: number;
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/** `SqlPort` backed by Athena. One invocation = one started query execution. */
export class AthenaSqlPort implements SqlPort {
  private readonly client: AthenaClient;
  private readonly database: string;
  private readonly workgroup: string;
  private readonly resultsLocation: string;
  private readonly pollIntervalMs: number;

  constructor(options: AthenaSqlPortOptions) {
    this.client = options.client ?? new AthenaClient({});
    this.database = options.database;
    this.workgroup = options.workgroup;
    this.resultsLocation = options.resultsLocation;
    this.pollIntervalMs = options.pollIntervalMs ?? 1000;
  }

  async run(statement: string): Promise<{ rowsAffected: number }> {
    const started = await this.client.send(
      new StartQueryExecutionCommand({
        QueryString: statement,
        QueryExecutionContext: { Database: this.database },
        WorkGroup: this.workgroup,
        ResultConfiguration: { OutputLocation: this.resultsLocation },
      }),
    );
    const queryExecutionId = started.QueryExecutionId;
    if (queryExecutionId === undefined) {
      throw new Error('Athena started no query execution');
    }

    for (;;) {
      await sleep(this.pollIntervalMs);
      const execution = await this.client.send(
        new GetQueryExecutionCommand({ QueryExecutionId: queryExecutionId }),
      );
      const state = execution.QueryExecution?.Status?.State;
      switch (state) {
        case QueryExecutionState.SUCCEEDED:
          return { rowsAffected: 0 };
        case QueryExecutionState.FAILED:
        case QueryExecutionState.CANCELLED:
          throw new Error(
            `Athena query ${queryExecutionId} ${state}: ${execution.QueryExecution?.Status?.StateChangeReason ?? ''}`,
          );
        default:
          // RUNNING or QUEUED: keep polling. The Lambda timeout bounds the wait.
      }
    }
  }
}
