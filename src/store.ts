/**
 * Run store. With no `dynamoTable` configured it is a purely in-memory store
 * (tests, CLI, local runs); with a table it persists run metadata and
 * materializations to DynamoDB.
 *
 * Table layout (`slimlake-runs`):
 *   pk `RUN#<runId>` / sk `META`                       run metadata
 *   pk `RUN#<runId>` / sk `MAT#<assetId>#<partition>`  one materialization
 *   GSI1 `JOB#<jobId>`    (sk `startedAt`)
 *   GSI2 `STATUS#<status>` (sk `startedAt`)
 */

import { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import {
  DynamoDBDocumentClient,
  GetCommand,
  PutCommand,
  QueryCommand,
  ScanCommand,
} from '@aws-sdk/lib-dynamodb';

import type { Materialization } from './core.js';
import { NoopTransport, S3LineageTransport } from './lineage.js';
import type { LineageTransport } from './lineage.js';

export const DYNAMO_TABLE = 'slimlake-runs';

export type RunStatus = 'RUNNING' | 'COMPLETE' | 'FAIL';

export interface RecordRunInput {
  runId: string;
  jobId: string;
  status: RunStatus;
  startedAt: string;
  parentRunId?: string;
  attempt: number;
  endedAt?: string;
}

export interface RunRecord extends RecordRunInput {
  materializations: Materialization[];
}

export interface ListRunsOptions {
  status?: RunStatus;
  jobId?: string;
  limit?: number;
}

export interface RunStore {
  recordRun(input: RecordRunInput): Promise<void>;
  recordMaterialization(m: Materialization): Promise<void>;
  listRuns(options?: ListRunsOptions): Promise<RunRecord[]>;
  getRun(runId: string): Promise<RunRecord | undefined>;
}

export interface CreateStoreOptions {
  dynamoTable?: string;
  s3Bucket?: string;
  lineageTransport?: LineageTransport;
}

export interface Store extends RunStore {
  transport: LineageTransport;
}

function resolveTransport(options: CreateStoreOptions): LineageTransport {
  if (options.lineageTransport !== undefined) return options.lineageTransport;
  if (options.s3Bucket !== undefined) return new S3LineageTransport({ bucket: options.s3Bucket });
  return new NoopTransport();
}

function createInMemoryStore(): RunStore {
  const runs = new Map<string, RunRecord>();

  return {
    async recordRun(input) {
      const existing = runs.get(input.runId);
      runs.set(input.runId, {
        runId: input.runId,
        jobId: input.jobId,
        status: input.status,
        startedAt: input.startedAt,
        attempt: input.attempt,
        ...(input.parentRunId === undefined ? {} : { parentRunId: input.parentRunId }),
        ...(input.endedAt === undefined ? {} : { endedAt: input.endedAt }),
        // A status update must not drop materializations recorded during the run.
        materializations: existing?.materializations ?? [],
      });
    },

    async recordMaterialization(m) {
      const run = runs.get(m.runId);
      if (run === undefined) {
        throw new Error(`cannot record a materialization for unknown run "${m.runId}"`);
      }
      run.materializations.push(m);
    },

    async listRuns(options = {}) {
      let records = [...runs.values()];
      if (options.status !== undefined) {
        records = records.filter((record) => record.status === options.status);
      }
      if (options.jobId !== undefined) {
        records = records.filter((record) => record.jobId === options.jobId);
      }
      records.sort((a, b) => b.startedAt.localeCompare(a.startedAt));
      const limit = options.limit;
      return limit === undefined ? records : records.slice(0, limit);
    },

    async getRun(runId) {
      const run = runs.get(runId);
      if (run === undefined) return undefined;
      return { ...run, materializations: [...run.materializations] };
    },
  };
}

function asRecord(value: unknown): Record<string, unknown> | undefined {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return undefined;
  return value as Record<string, unknown>;
}

function asString(record: Record<string, unknown>, key: string): string | undefined {
  const value: unknown = record[key];
  return typeof value === 'string' ? value : undefined;
}

function asNumber(record: Record<string, unknown>, key: string): number | undefined {
  const value: unknown = record[key];
  return typeof value === 'number' ? value : undefined;
}

function toRunRecord(item: Record<string, unknown>): RunRecord {
  const statusValue = asString(item, 'status') ?? 'RUNNING';
  const record: RunRecord = {
    runId: asString(item, 'runId') ?? '',
    jobId: asString(item, 'jobId') ?? '',
    status: statusValue === 'COMPLETE' || statusValue === 'FAIL' ? statusValue : 'RUNNING',
    startedAt: asString(item, 'startedAt') ?? '',
    attempt: asNumber(item, 'attempt') ?? 1,
    materializations: [],
  };
  const parentRunId = asString(item, 'parentRunId');
  if (parentRunId !== undefined) record.parentRunId = parentRunId;
  const endedAt = asString(item, 'endedAt');
  if (endedAt !== undefined) record.endedAt = endedAt;
  return record;
}

function toRecords(items: readonly unknown[] | undefined): Record<string, unknown>[] {
  const records: Record<string, unknown>[] = [];
  for (const item of items ?? []) {
    const record = asRecord(item);
    if (record !== undefined) records.push(record);
  }
  return records;
}

function toMaterialization(item: unknown): Materialization | undefined {
  const record = asRecord(item);
  if (record === undefined) return undefined;
  const runId = asString(record, 'runId');
  const assetId = asString(record, 'assetId');
  const digest = asString(record, 'digest');
  const publishedAt = asString(record, 'publishedAt');
  const rows = asNumber(record, 'rows');
  const bytes = asNumber(record, 'bytes');
  if (
    runId === undefined ||
    assetId === undefined ||
    digest === undefined ||
    publishedAt === undefined ||
    rows === undefined ||
    bytes === undefined
  ) {
    return undefined;
  }
  const materialization: Materialization = {
    runId,
    assetId,
    schemaVersion: asString(record, 'schemaVersion') ?? '0.0.0',
    rows,
    bytes,
    digest,
    publishedAt,
  };
  const partition = asString(record, 'partition');
  if (partition !== undefined) materialization.partition = partition;
  return materialization;
}

function metaItem(input: RecordRunInput): Record<string, unknown> {
  return {
    pk: `RUN#${input.runId}`,
    sk: 'META',
    runId: input.runId,
    jobId: input.jobId,
    status: input.status,
    startedAt: input.startedAt,
    attempt: input.attempt,
    gsi1pk: `JOB#${input.jobId}`,
    gsi1sk: input.startedAt,
    gsi2pk: `STATUS#${input.status}`,
    gsi2sk: input.startedAt,
    ...(input.parentRunId === undefined ? {} : { parentRunId: input.parentRunId }),
    ...(input.endedAt === undefined ? {} : { endedAt: input.endedAt }),
  };
}

function materializationItem(m: Materialization): Record<string, unknown> {
  return {
    pk: `RUN#${m.runId}`,
    sk: `MAT#${m.assetId}#${m.partition ?? 'none'}`,
    ...m,
  };
}

function createDynamoStore(tableName: string): RunStore {
  let client: DynamoDBDocumentClient | undefined;

  function getClient(): DynamoDBDocumentClient {
    client ??= DynamoDBDocumentClient.from(new DynamoDBClient({}));
    return client;
  }

  return {
    async recordRun(input) {
      await getClient().send(
        new PutCommand({ TableName: tableName, Item: metaItem(input) }),
      );
    },

    async recordMaterialization(m) {
      await getClient().send(
        new PutCommand({ TableName: tableName, Item: materializationItem(m) }),
      );
    },

    async getRun(runId) {
      const pk = `RUN#${runId}`;
      const getResult = await getClient().send(
        new GetCommand({ TableName: tableName, Key: { pk, sk: 'META' } }),
      );
      const meta = asRecord(getResult.Item);
      if (meta === undefined) return undefined;
      const queryResult = await getClient().send(
        new QueryCommand({
          TableName: tableName,
          KeyConditionExpression: 'pk = :pk AND begins_with(sk, :sk)',
          ExpressionAttributeValues: { ':pk': pk, ':sk': 'MAT#' },
        }),
      );
      const materializations = (queryResult.Items ?? [])
        .map((item) => toMaterialization(asRecord(item)))
        .filter((m): m is Materialization => m !== undefined);
      const record = toRunRecord(meta);
      record.materializations = materializations;
      return record;
    },

    async listRuns(options = {}) {
      const client = getClient();
      let items: readonly Record<string, unknown>[];
      if (options.status !== undefined) {
        const result = await client.send(
          new QueryCommand({
            TableName: tableName,
            IndexName: 'GSI2',
            KeyConditionExpression: 'gsi2pk = :pk',
            ExpressionAttributeValues: { ':pk': `STATUS#${options.status}` },
            ScanIndexForward: false,
          }),
        );
        items = toRecords(result.Items);
      } else if (options.jobId !== undefined) {
        const result = await client.send(
          new QueryCommand({
            TableName: tableName,
            IndexName: 'GSI1',
            KeyConditionExpression: 'gsi1pk = :pk',
            ExpressionAttributeValues: { ':pk': `JOB#${options.jobId}` },
            ScanIndexForward: false,
          }),
        );
        items = toRecords(result.Items);
      } else {
        const result = await client.send(
          new ScanCommand({
            TableName: tableName,
            FilterExpression: 'sk = :meta',
            ExpressionAttributeValues: { ':meta': 'META' },
          }),
        );
        items = toRecords(result.Items);
      }

      let records = items
        .map((item) => toRunRecord(item))
        .filter((record) => record.runId.length > 0);
      if (options.status !== undefined && options.jobId !== undefined) {
        records = records.filter((record) => record.jobId === options.jobId);
      }
      records.sort((a, b) => b.startedAt.localeCompare(a.startedAt));
      const limit = options.limit;
      return limit === undefined ? records : records.slice(0, limit);
    },
  };
}

/**
 * Build a store. No `dynamoTable` means the in-memory store; `s3Bucket` (or an
 * explicit `lineageTransport`) decides where run events go.
 */
export function createStore(options: CreateStoreOptions = {}): Store {
  const transport = resolveTransport(options);
  const store: RunStore =
    options.dynamoTable === undefined
      ? createInMemoryStore()
      : createDynamoStore(options.dynamoTable);
  return { ...store, transport };
}
