/**
 * Internal helpers for turning asset URIs into S3 coordinates, Glue table
 * names and OpenLineage datasets. Not part of the public barrel.
 */

import type { Asset, DatasetSpec } from './core.js';

export interface S3Parts {
  bucket: string;
  prefix: string;
}

/** Split `s3://bucket/a/b/c` into `{ bucket: 'bucket', prefix: 'a/b/c' }`. */
export function parseS3Uri(uri: string): S3Parts {
  const withoutScheme = uri.replace(/^s3:\/\//i, '');
  const slash = withoutScheme.indexOf('/');
  if (slash === -1) {
    if (withoutScheme.length === 0) {
      throw new Error(`invalid s3 uri: ${uri}`);
    }
    return { bucket: withoutScheme, prefix: '' };
  }
  const bucket = withoutScheme.slice(0, slash);
  if (bucket.length === 0) {
    throw new Error(`invalid s3 uri: ${uri}`);
  }
  const prefix = withoutScheme.slice(slash + 1).replace(/^\/+|\/+$/g, '');
  return { bucket, prefix };
}

/** Lower-case, Glue-safe identifier. */
export function sanitizeIdentifier(name: string): string {
  const cleaned = name.toLowerCase().replace(/[^a-z0-9_]/g, '_');
  return cleaned.replace(/^[^a-z_]/, '_');
}

export interface GlueTable {
  database: string;
  table: string;
}

/**
 * The Glue database/table a published asset is registered under. The table is
 * always the last URI prefix segment; the database is `asset.database` when it
 * is set, otherwise the URI-derived convention ({@link glueTable}).
 */
export function resolveGlueTable(asset: Asset): GlueTable {
  const derived = glueTable(asset);
  return {
    database: asset.database ?? derived.database,
    table: derived.table,
  };
}

/**
 * Derive a Glue database/table pair from the asset URI. The last two prefix
 * segments win (`s3://b/lake/raw` -> `lake.raw`); a shorter prefix falls back
 * to the `slimlake` database and the asset id.
 */
export function glueTable(asset: Asset): GlueTable {
  const { prefix } = parseS3Uri(asset.uri);
  const segments = prefix.split('/').filter((segment) => segment.length > 0);
  const last = segments[segments.length - 1];
  const secondLast = segments[segments.length - 2];
  if (last !== undefined && secondLast !== undefined) {
    return { database: sanitizeIdentifier(secondLast), table: sanitizeIdentifier(last) };
  }
  if (last !== undefined) {
    return { database: 'slimlake', table: sanitizeIdentifier(last) };
  }
  return { database: 'slimlake', table: sanitizeIdentifier(asset.id) };
}

/** The OpenLineage dataset for an asset: namespace `s3://<bucket>`, name `<prefix>`. */
export function assetToDataset(asset: Asset): DatasetSpec {
  return { uri: asset.uri };
}
