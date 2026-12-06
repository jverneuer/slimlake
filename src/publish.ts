/**
 * Idempotent S3 publish. The key is a pure function of the asset coordinates,
 * the partition values and the content digest, so re-publishing the same rows
 * lands on the same object and is skipped.
 */

import { createHash } from 'node:crypto';
import { HeadObjectCommand, PutObjectCommand, S3Client } from '@aws-sdk/client-s3';

import type { Asset, Materialization, RunContext } from './core.js';
import { parseS3Uri } from './uri.js';

/** The slice of S3 slimlake needs, so tests can inject a fake. */
export interface S3ObjectPort {
  headObject(params: { bucket: string; key: string }): Promise<{ found: boolean }>;
  putObject(params: {
    bucket: string;
    key: string;
    body: string;
    contentType: string;
  }): Promise<void>;
}

export interface PublishDependencies {
  s3: S3ObjectPort;
}

function isNotFoundError(error: unknown): boolean {
  if (typeof error !== 'object' || error === null) return false;
  const record = error as { name?: unknown; $metadata?: { httpStatusCode?: unknown } };
  if (record.name === 'NotFound' || record.name === 'NoSuchKey') return true;
  return record.$metadata?.httpStatusCode === 404;
}

function createDefaultS3Port(): S3ObjectPort {
  const client = new S3Client({});
  return {
    async headObject({ bucket, key }) {
      try {
        await client.send(new HeadObjectCommand({ Bucket: bucket, Key: key }));
        return { found: true };
      } catch (error) {
        if (isNotFoundError(error)) return { found: false };
        throw error;
      }
    },
    async putObject({ bucket, key, body, contentType }) {
      await client.send(
        new PutObjectCommand({ Bucket: bucket, Key: key, Body: body, ContentType: contentType }),
      );
    },
  };
}

let defaultPort: S3ObjectPort | undefined;

function getDefaultPort(): S3ObjectPort {
  defaultPort ??= createDefaultS3Port();
  return defaultPort;
}

/** Deterministic JSON encoding: object keys are sorted, arrays keep order. */
export function canonicalValue(value: unknown): string {
  if (Array.isArray(value)) {
    return `[${value.map((item) => canonicalValue(item)).join(',')}]`;
  }
  if (typeof value === 'object' && value !== null) {
    const record = value as Record<string, unknown>;
    const keys = Object.keys(record).sort();
    const body = keys
      .map((key) => `${JSON.stringify(key)}:${canonicalValue(record[key])}`)
      .join(',');
    return `{${body}}`;
  }
  return JSON.stringify(value) ?? 'null';
}

/** Canonical newline-delimited encoding of a row set. */
export function canonicalRows(rows: readonly unknown[]): string {
  return rows.map((row) => canonicalValue(row)).join('\n');
}

/** sha256 hex digest of the canonical rows. */
export function digestRows(rows: readonly unknown[]): string {
  return createHash('sha256').update(canonicalRows(rows), 'utf8').digest('hex');
}

/**
 * The deterministic object key: `<prefix>/<partition values>/part-<digest>.<ext>`.
 * With no partition columns the segment is omitted.
 */
export function buildObjectKey(
  prefix: string,
  partition: string | undefined,
  digest: string,
  format: Asset['format'],
): string {
  const extension = format === 'parquet' ? 'parquet' : 'jsonl';
  const segments =
    partition === undefined || partition.length === 0
      ? [prefix, `part-${digest}.${extension}`]
      : [prefix, partition, `part-${digest}.${extension}`];
  return segments.filter((segment) => segment.length > 0).join('/');
}

/** `col=value/col=value` from the first row, or undefined when unpartitioned. */
export function partitionSegment(
  asset: Asset,
  rows: readonly unknown[],
): string | undefined {
  const partitionColumns = asset.partition ?? [];
  if (partitionColumns.length === 0 || rows.length === 0) return undefined;
  const first: unknown = rows[0];
  if (typeof first !== 'object' || first === null || Array.isArray(first)) return undefined;
  const record = first as Record<string, unknown>;
  const parts: string[] = [];
  for (const column of partitionColumns) {
    const value: unknown = record[column];
    if (value === undefined) {
      throw new Error(`partition column "${column}" is missing from the first row`);
    }
    parts.push(`${column}=${String(value)}`);
  }
  return parts.join('/');
}

/**
 * Write `rows` to the asset URI and return the materialization record.
 *
 * W1 limitation: every format is written as JSONL. `parquet` assets use the
 * `.parquet` extension so downstream readers can route on it, but the bytes
 * are still JSONL until a real Parquet writer lands. Iceberg assets are
 * likewise written as JSONL staging files.
 */
export async function publishRows(
  asset: Asset,
  rows: readonly unknown[],
  ctx: RunContext,
  deps: PublishDependencies | undefined = undefined,
): Promise<Materialization> {
  const port = deps?.s3 ?? getDefaultPort();
  const canonical = canonicalRows(rows);
  const digest = createHash('sha256').update(canonical, 'utf8').digest('hex');
  const partition = partitionSegment(asset, rows);
  const { bucket, prefix } = parseS3Uri(asset.uri);
  const key = buildObjectKey(prefix, partition, digest, asset.format);

  const existing = await port.headObject({ bucket, key });
  if (!existing.found) {
    await port.putObject({
      bucket,
      key,
      body: canonical,
      contentType: 'application/x-ndjson',
    });
  }

  return {
    runId: ctx.runId,
    assetId: asset.id,
    schemaVersion: asset.schema?.version ?? '0.0.0',
    rows: rows.length,
    bytes: Buffer.byteLength(canonical, 'utf8'),
    digest,
    publishedAt: new Date().toISOString(),
    ...(partition === undefined ? {} : { partition }),
  };
}
