import { describe, expect, it } from 'vitest';

import {
  CompositeTransport,
  NoopTransport,
  S3LineageTransport,
  buildRunEvent,
} from '../src/index.js';
import type { LineageS3Port, LineageTransport, OpenLineageRunEvent } from '../src/index.js';
import type { RunEventInput } from '../src/index.js';

class FakeLineageS3 implements LineageS3Port {
  readonly objects = new Map<string, string>();

  async putObject(params: {
    bucket: string;
    key: string;
    body: string;
    contentType: string;
  }): Promise<void> {
    this.objects.set(`${params.bucket}/${params.key}`, params.body);
  }
}

class RecordingTransport implements LineageTransport {
  readonly events: OpenLineageRunEvent[] = [];

  async send(event: OpenLineageRunEvent): Promise<void> {
    this.events.push(event);
  }
}

const input: RunEventInput = {
  eventType: 'COMPLETE',
  runId: 'run-1',
  parentRunId: 'run-0',
  job: { namespace: 'slimlake', name: 'enrich' },
  inputs: [{ uri: 's3://bucket/lake/raw' }],
  outputs: [{ uri: 's3://bucket/lake/curated' }],
  eventTime: '2026-02-03T10:00:00.000Z',
};

describe('buildRunEvent', () => {
  it('produces a spec 2-0-2 RunEvent with datasets and a parent facet', () => {
    const event = buildRunEvent(input);

    expect(event.schemaURL).toBe(
      'https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent',
    );
    expect(event.eventType).toBe('COMPLETE');
    expect(event.eventTime).toBe('2026-02-03T10:00:00.000Z');
    expect(event.producer).toContain('slimlake');
    expect(event.run.runId).toBe('run-1');
    expect(event.run.facets?.parent?.run.runId).toBe('run-0');
    expect(event.job.namespace).toBe('slimlake');
    expect(event.job.name).toBe('enrich');
    expect(event.job.facets.jobType.jobType).toBe('BATCH');
    expect(event.inputs[0]?.namespace).toBe('s3://bucket');
    expect(event.inputs[0]?.name).toBe('lake/raw');
    expect(event.outputs[0]?.namespace).toBe('s3://bucket');
    expect(event.outputs[0]?.name).toBe('lake/curated');
  });

  it('omits the parent facet when there is no parent run', () => {
    const event = buildRunEvent({ ...input, parentRunId: undefined });
    expect(event.run.facets).toBeUndefined();
  });

  it('adds an errorMessage facet for FAIL events', () => {
    const event = buildRunEvent({ ...input, eventType: 'FAIL', errorMessage: 'boom' });
    expect(event.errorMessage?.message).toBe('boom');
    expect(event.errorMessage?.programmingLanguage).toBe('typescript');
  });
});

describe('S3LineageTransport', () => {
  it('writes one JSON object under lake/lineage/dt=<date>/<runId>-<eventType>.json', async () => {
    const port = new FakeLineageS3();
    const transport = new S3LineageTransport({ bucket: 'bucket', s3: port });

    await transport.send(buildRunEvent(input));

    const key = 'bucket/lake/lineage/dt=2026-02-03/run-1-COMPLETE.json';
    expect(port.objects.has(key)).toBe(true);
    const written = JSON.parse(port.objects.get(key) ?? '{}') as OpenLineageRunEvent;
    expect(written.run.runId).toBe('run-1');
    expect(written.job.name).toBe('enrich');
  });

  it('honours a custom prefix', async () => {
    const port = new FakeLineageS3();
    const transport = new S3LineageTransport({ bucket: 'bucket', prefix: 'custom/lineage', s3: port });
    await transport.send(buildRunEvent(input));
    expect([...port.objects.keys()][0]).toBe(
      'bucket/custom/lineage/dt=2026-02-03/run-1-COMPLETE.json',
    );
  });
});

describe('transports', () => {
  it('CompositeTransport fans out to every transport in order', async () => {
    const first = new RecordingTransport();
    const second = new RecordingTransport();
    const composite = new CompositeTransport([first, second]);
    const event = buildRunEvent(input);

    await composite.send(event);

    expect(first.events).toEqual([event]);
    expect(second.events).toEqual([event]);
  });

  it('NoopTransport resolves without doing anything', async () => {
    const transport = new NoopTransport();
    await expect(transport.send(buildRunEvent(input))).resolves.toBeUndefined();
  });
});
