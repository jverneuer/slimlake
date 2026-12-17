import { createServer } from 'node:http';
import { afterEach, describe, expect, it } from 'vitest';

import { schema, createStore, toLambdaHandler, toWebHandler } from '../src/index.js';
import type { Asset, Dag, Transformation } from '../src/index.js';
import type { S3ObjectPort } from '../src/index.js';

class FakeS3 implements S3ObjectPort {
  readonly objects = new Map<string, string>();
  puts = 0;

  async headObject(params: { bucket: string; key: string }): Promise<{ found: boolean }> {
    return { found: this.objects.has(`${params.bucket}/${params.key}`) };
  }

  async putObject(params: {
    bucket: string;
    key: string;
    body: string;
    contentType: string;
  }): Promise<void> {
    this.puts += 1;
    this.objects.set(`${params.bucket}/${params.key}`, params.body);
  }
}

const outputSchema = schema({
  version: '1',
  columns: [{ name: 'value', type: 'number' }],
});

const output: Asset = {
  id: 'out',
  uri: 's3://bucket/out',
  format: 'jsonl',
  location: 'lake',
  schema: outputSchema,
};

const double: Transformation<{ value: number }, { value: number }[]> = {
  id: 'double',
  inputs: [],
  output,
  kind: 'rows',
  execute: async (input: { value: number }) => [{ value: input.value * 2 }],
};

const boom: Transformation<unknown, never[]> = {
  id: 'boom',
  inputs: [],
  output,
  kind: 'rows',
  execute: async () => {
    throw new Error('kaput');
  },
};

const dag: Dag = { id: 'worker-dag', steps: [double] };
const failing: Dag = { id: 'failing-dag', steps: [boom] };

const servers: ReturnType<typeof createServer>[] = [];

afterEach(async () => {
  await Promise.all(
    servers.splice(0).map(
      (server) =>
        new Promise<void>((resolve) => {
          server.close(() => resolve());
        }),
    ),
  );
});

describe('toLambdaHandler', () => {
  it('runs the dag and records COMPLETE', async () => {
    const s3 = new FakeS3();
    const store = createStore();
    const handler = toLambdaHandler(dag, store, { publish: { s3 } });

    const response = await handler({
      body: JSON.stringify({ input: { value: 21 } }),
      isBase64Encoded: false,
    });

    expect(response.statusCode).toBe(200);
    const body = JSON.parse(response.body) as { runId: string; status: string; output: unknown };
    expect(body.status).toBe('COMPLETE');
    expect(body.output).toEqual([{ value: 42 }]);
    expect(s3.puts).toBe(1);

    const run = await store.getRun(body.runId);
    expect(run?.status).toBe('COMPLETE');
    expect(run?.materializations).toHaveLength(1);
  });

  it('returns 500 and records FAIL when the transformation throws', async () => {
    const s3 = new FakeS3();
    const store = createStore();
    const handler = toLambdaHandler(failing, store, { publish: { s3 } });

    const response = await handler({ body: JSON.stringify({ input: null }) });

    expect(response.statusCode).toBe(500);
    const body = JSON.parse(response.body) as { runId: string; status: string; error: string };
    expect(body.status).toBe('FAIL');
    expect(body.error).toContain('kaput');
    expect(s3.puts).toBe(0);

    const run = await store.getRun(body.runId);
    expect(run?.status).toBe('FAIL');
  });

  it('rejects a non-object body with 400', async () => {
    const store = createStore();
    const handler = toLambdaHandler(dag, store);
    const response = await handler({ body: JSON.stringify([1, 2, 3]) });
    expect(response.statusCode).toBe(400);
  });
});

describe('toWebHandler', () => {
  it('routes POST /run and records the run', async () => {
    const s3 = new FakeS3();
    const store = createStore();
    const server = createServer(toWebHandler(dag, store, { publish: { s3 } }));
    servers.push(server);
    await new Promise<void>((resolve) => {
      server.listen(0, '127.0.0.1', resolve);
    });
    const address = server.address();
    if (address === null || typeof address === 'string') throw new Error('no port');
    const port = address.port;

    const response = await fetch(`http://127.0.0.1:${port}/run`, {
      method: 'POST',
      body: JSON.stringify({ input: { value: 4 } }),
    });
    const body = (await response.json()) as { runId: string; status: string; output: unknown };

    expect(response.status).toBe(200);
    expect(body.status).toBe('COMPLETE');
    expect(body.output).toEqual([{ value: 8 }]);
    expect((await store.getRun(body.runId))?.status).toBe('COMPLETE');
  });

  it('serves GET /health and 404s unknown routes', async () => {
    const store = createStore();
    const server = createServer(toWebHandler(dag, store));
    servers.push(server);
    await new Promise<void>((resolve) => {
      server.listen(0, '127.0.0.1', resolve);
    });
    const address = server.address();
    if (address === null || typeof address === 'string') throw new Error('no port');
    const base = `http://127.0.0.1:${address.port}`;

    const health = await fetch(`${base}/health`);
    expect(health.status).toBe(200);
    expect(((await health.json()) as { status: string }).status).toBe('ok');

    const missing = await fetch(`${base}/nope`);
    expect(missing.status).toBe(404);
  });
});
