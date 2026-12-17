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
  GetQueryResultsCommand,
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
    await this.startAndPoll(statement);
    // Athena does not report rows affected for a statement execution, so 0 is
    // the honest answer; bytes/digest still reflect the statement text.
    return { rowsAffected: 0 };
  }

  /** Run a statement and return its rows, each an object keyed by column name. */
  async runQuery(statement: string): Promise<unknown[]> {
    const queryExecutionId = await this.startAndPoll(statement);

    const rows: unknown[] = [];
    let nextToken: string | undefined;
    // Athena repeats the column header as result row 0 of the first page, even
    // when ColumnInfo is present. Row 0 is skipped on that page only; subsequent
    // pages carry data rows from index 0.
    let columnLabels: string[] = [];
    let dataStart = 0;
    let headerSkipped = false;

    for (;;) {
      const result = await this.client.send(
        new GetQueryResultsCommand({
          QueryExecutionId: queryExecutionId,
          NextToken: nextToken,
        }),
      );
      const resultSet = result.ResultSet;
      if (resultSet === undefined) break;

      const metadata = resultSet.ResultSetMetadata?.ColumnInfo ?? [];
      if (columnLabels.length === 0) {
        // Column names come from ColumnInfo when available, otherwise from the
        // header row itself; row 0 is the repeated header and is not data.
        if (metadata.length > 0) {
          columnLabels = metadata.map((column) => column.Name ?? '');
          dataStart = 1;
        } else {
          const header = resultSet.Rows?.[0];
          columnLabels = (header?.Data?.map((cell) => cell.VarCharValue) ?? []).filter(
            (value): value is string => value !== undefined,
          );
          dataStart = 1;
        }
      }

      const start = headerSkipped ? 0 : dataStart;
      headerSkipped = true;
      for (let rowIndex = start; rowIndex < (resultSet.Rows?.length ?? 0); rowIndex += 1) {
        const cells = resultSet.Rows?.[rowIndex]?.Data ?? [];
        const row: Record<string, unknown> = {};
        for (let cellIndex = 0; cellIndex < columnLabels.length; cellIndex += 1) {
          const label = columnLabels[cellIndex];
          if (label === undefined) continue;
          row[label] = cells[cellIndex]?.VarCharValue;
        }
        rows.push(row);
      }

      nextToken = result.NextToken;
      if (nextToken === undefined || nextToken.length === 0) break;
    }

    return rows;
  }

  /**
   * Start a query execution and poll it to a terminal state. Failed or cancelled
   * queries throw; the Lambda timeout bounds the wait.
   */
  private async startAndPoll(statement: string): Promise<string> {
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
          return queryExecutionId;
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
