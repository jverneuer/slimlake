/**
 * OpenLineage (spec 2-0-2) event construction and transports.
 *
 * An event is a plain JSON object, so it can be inspected, logged or shipped
 * to any backend. The S3 transport writes one object per event under
 * `s3://<bucket>/lake/lineage/dt=<date>/<runId>-<eventType>.json`.
 */

import { PutObjectCommand, S3Client } from '@aws-sdk/client-s3';

import type { DatasetSpec, RunEventInput } from './core.js';
import { parseS3Uri } from './uri.js';

export const OPENLINEAGE_SCHEMA_URL =
  'https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent';
export const OPENLINEAGE_PRODUCER = 'https://github.com/jverneuer/slimlake';
export const PARENT_RUN_FACET_SCHEMA_URL =
  'https://openlineage.io/spec/facets/1-0-0/ParentRunFacet.json#/$defs/ParentRunFacet';
export const JOB_TYPE_FACET_SCHEMA_URL =
  'https://openlineage.io/spec/facets/2-0-0/JobTypeJobFacet.json#/$defs/JobTypeJobFacet';
export const ERROR_MESSAGE_FACET_SCHEMA_URL =
  'https://openlineage.io/spec/facets/2-0-0/ErrorMessageRunFacet.json#/$defs/ErrorMessageRunFacet';

export interface OpenLineageDataset {
  namespace: string;
  name: string;
  facets?: Record<string, unknown>;
}

export interface OpenLineageParentRunFacet {
  _producer: string;
  _schemaURL: string;
  run: { runId: string };
  job: { namespace: string; name: string };
}

export interface OpenLineageRunFacets {
  parent?: OpenLineageParentRunFacet;
}

export interface OpenLineageRun {
  runId: string;
  facets?: OpenLineageRunFacets;
}

export interface OpenLineageJobTypeFacet {
  _producer: string;
  _schemaURL: string;
  jobType: string;
  integration: string;
  processingType: string;
}

export interface OpenLineageJob {
  namespace: string;
  name: string;
  facets: {
    jobType: OpenLineageJobTypeFacet;
  };
}

export interface OpenLineageErrorMessageFacet {
  _producer: string;
  _schemaURL: string;
  message: string;
  programmingLanguage: string;
}

export interface OpenLineageRunEvent {
  eventTime: string;
  eventType: string;
  producer: string;
  schemaURL: string;
  run: OpenLineageRun;
  job: OpenLineageJob;
  inputs: OpenLineageDataset[];
  outputs: OpenLineageDataset[];
  errorMessage?: OpenLineageErrorMessageFacet;
}

function toDataset(spec: DatasetSpec): OpenLineageDataset {
  if (spec.uri !== undefined) {
    const { bucket, prefix } = parseS3Uri(spec.uri);
    return {
      namespace: `s3://${bucket}`,
      name: prefix.length === 0 ? (spec.name ?? bucket) : prefix,
      ...(spec.facets === undefined ? {} : { facets: spec.facets }),
    };
  }
  return {
    namespace: spec.namespace ?? 's3://slimlake',
    name: spec.name ?? '',
    ...(spec.facets === undefined ? {} : { facets: spec.facets }),
  };
}

/** Build a spec 2-0-2 `RunEvent` object from a slimlake run event input. */
export function buildRunEvent(input: RunEventInput): OpenLineageRunEvent {
  const event: OpenLineageRunEvent = {
    eventTime: input.eventTime ?? new Date().toISOString(),
    eventType: input.eventType,
    producer: input.producer ?? OPENLINEAGE_PRODUCER,
    schemaURL: OPENLINEAGE_SCHEMA_URL,
    run: {
      runId: input.runId,
      ...(input.parentRunId === undefined
        ? {}
        : {
            facets: {
              parent: {
                _producer: OPENLINEAGE_PRODUCER,
                _schemaURL: PARENT_RUN_FACET_SCHEMA_URL,
                run: { runId: input.parentRunId },
                job: { namespace: input.job.namespace, name: input.job.name },
              },
            },
          }),
    },
    job: {
      namespace: input.job.namespace,
      name: input.job.name,
      facets: {
        jobType: {
          _producer: OPENLINEAGE_PRODUCER,
          _schemaURL: JOB_TYPE_FACET_SCHEMA_URL,
          jobType: input.job.type ?? 'BATCH',
          integration: 'S3',
          processingType: 'BATCH',
        },
      },
    },
    inputs: (input.inputs ?? []).map(toDataset),
    outputs: (input.outputs ?? []).map(toDataset),
  };
  if (input.errorMessage !== undefined) {
    event.errorMessage = {
      _producer: OPENLINEAGE_PRODUCER,
      _schemaURL: ERROR_MESSAGE_FACET_SCHEMA_URL,
      message: input.errorMessage,
      programmingLanguage: 'typescript',
    };
  }
  return event;
}

export interface LineageTransport {
  send(event: OpenLineageRunEvent): Promise<void>;
}

/** Discards events. The default when no lineage backend is configured. */
export class NoopTransport implements LineageTransport {
  async send(_event: OpenLineageRunEvent): Promise<void> {
    /* noop */
  }
}

/** Fans an event out to several transports in order. */
export class CompositeTransport implements LineageTransport {
  private readonly transports: readonly LineageTransport[];

  constructor(transports: readonly LineageTransport[]) {
    this.transports = transports;
  }

  async send(event: OpenLineageRunEvent): Promise<void> {
    for (const transport of this.transports) {
      await transport.send(event);
    }
  }
}

/** The S3 slice the lineage transport needs, so tests can inject a fake. */
export interface LineageS3Port {
  putObject(params: {
    bucket: string;
    key: string;
    body: string;
    contentType: string;
  }): Promise<void>;
}

export interface S3LineageTransportOptions {
  bucket: string;
  prefix?: string;
  s3?: LineageS3Port;
}

function createDefaultLineagePort(): LineageS3Port {
  const client = new S3Client({});
  return {
    async putObject({ bucket, key, body, contentType }) {
      await client.send(
        new PutObjectCommand({ Bucket: bucket, Key: key, Body: body, ContentType: contentType }),
      );
    },
  };
}

/** Writes one OpenLineage JSON object per event to S3. */
export class S3LineageTransport implements LineageTransport {
  private readonly bucket: string;
  private readonly prefix: string;
  private readonly port: LineageS3Port;

  constructor(options: S3LineageTransportOptions | string) {
    const resolved = typeof options === 'string' ? { bucket: options } : options;
    this.bucket = resolved.bucket;
    this.prefix = resolved.prefix ?? 'lake/lineage';
    this.port = resolved.s3 ?? createDefaultLineagePort();
  }

  async send(event: OpenLineageRunEvent): Promise<void> {
    const date = event.eventTime.slice(0, 10);
    const key = `${this.prefix}/dt=${date}/${event.run.runId}-${event.eventType}.json`;
    await this.port.putObject({
      bucket: this.bucket,
      key,
      body: JSON.stringify(event),
      contentType: 'application/json',
    });
  }
}
