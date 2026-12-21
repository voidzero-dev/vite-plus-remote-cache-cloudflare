import assert from 'node:assert/strict';
import { writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { URL } from 'node:url';
import { arch, platform, cpus } from 'node:os';
import { harness, bytes } from '../test/helpers.ts';
import { defaults, MiB } from '../src/limits.ts';

// Profile only the application isolate, not the Node client or D1/R2 emulators.
// - A measurement samples the isolate while its requests run, so it covers every request that
//   the measured action sends.
// - The Worker reads no byte of a store's value or of an upload's blob: the runtime hands the
//   body to R2, and the Worker's JS waits. The sampler gives that wait to `(idle)` in one run
//   and to a function of the Worker in another, so the `sampled_cpu_ms` of a write lies anywhere
//   between a few milliseconds and its `wall_ms`. The CPU time of a deployed Worker comes from
//   Cloudflare's tail, which `scripts/ci/cpu.ts` reads.
class Inspector {
  private id = 0;
  private pending = new Map<
    number,
    { resolve: (value: Record<string, unknown>) => void; reject: (error: Error) => void }
  >();
  constructor(private socket: WebSocket) {
    socket.addEventListener('message', (event) => {
      const response = JSON.parse(String(event.data));
      const request = this.pending.get(response.id);
      if (!request) return;
      this.pending.delete(response.id);
      if (response.error) request.reject(new Error(response.error.message));
      else request.resolve(response.result);
    });
  }
  async call(method: string, params = {}): Promise<Record<string, unknown>> {
    const id = ++this.id;
    const response = new Promise<Record<string, unknown>>((resolve, reject) =>
      this.pending.set(id, { resolve, reject }),
    );
    this.socket.send(JSON.stringify({ id, method, params }));
    return response;
  }
  close() {
    this.socket.close();
  }
}

function sampledCpu(profile: Record<string, unknown>): number {
  const nodes = profile['nodes'] as { id: number; callFrame: { functionName: string } }[];
  const samples = profile['samples'] as number[];
  const deltas = profile['timeDeltas'] as number[];
  const excluded = new Set(
    nodes
      .filter((node) => ['(idle)', '(root)'].includes(node.callFrame.functionName))
      .map((node) => node.id),
  );
  return (
    samples.reduce((sum, node, i) => sum + (excluded.has(node) ? 0 : (deltas[i] ?? 0)), 0) / 1000
  );
}

const h = await harness({ inspector: true });
let inspector: Inspector | undefined;
const measurements: Record<string, unknown>[] = [];
try {
  const address = await h.mf.getInspectorURL();
  const listing = new URL('/json', address.href);
  listing.protocol = 'http:';
  const targets = (await (await fetch(listing)).json()) as {
    id: string;
    webSocketDebuggerUrl: string;
    title: string;
  }[];
  const target =
    targets.find((target) => target.id.includes('core:user:')) ??
    targets.find((target) => !target.id.includes('core:'));
  if (!target) throw new Error('Cannot find application isolate in inspector targets');
  const socket = new WebSocket(target.webSocketDebuggerUrl);
  await new Promise<void>((resolve, reject) => {
    socket.addEventListener('open', () => resolve(), { once: true });
    socket.addEventListener('error', () => reject(new Error('Inspector connection failed')), {
      once: true,
    });
  });
  inspector = new Inspector(socket);
  await inspector.call('Profiler.enable');
  await inspector.call('Profiler.setSamplingInterval', { interval: 100 });
  const token = await h.token();
  async function measure(name: string, action: () => Promise<void>) {
    await inspector!.call('Profiler.start');
    const start = performance.now();
    await action();
    const wall = performance.now() - start;
    const profile = (await inspector!.call('Profiler.stop'))['profile'] as Record<string, unknown>;
    const heap = await inspector!.call('Runtime.getHeapUsage');
    const row = {
      name,
      wall_ms: Math.round(wall * 100) / 100,
      sampled_cpu_ms: sampledCpu(profile),
      heap_bytes: heap['usedSize'],
      backing_storage_bytes: heap['backingStorageSize'],
    };
    measurements.push(row);
    console.log(JSON.stringify(row));
  }
  // The requests of one kind that a measurement sends at once, each answered `200`.
  async function all(
    concurrency: number,
    send: (i: number) => ReturnType<typeof h.store>,
  ): Promise<void> {
    const result = await Promise.all(Array.from({ length: concurrency }, (_, i) => send(i)));
    for (const response of result) {
      assert.equal(response.status, 200, await response.clone().text());
      await response.arrayBuffer();
    }
  }
  // A store without a blob is one request, whose body is the value. The harness has the default
  // limits, where no store reserves: a store of any value length reads its namespace's row, puts
  // its value and publishes its entry, and writes no row of `uploads` in between.
  // The first store fetches GitHub's keys to verify its token, and the second uses the keys the
  // isolate kept.
  for (const mode of ['cold-jwks', 'warm-jwks'])
    await measure(mode, async () => {
      const response = await h.store(bytes(mode), new Uint8Array(250000), undefined, { token });
      assert.equal(response.status, 200, await response.clone().text());
      await response.arrayBuffer();
    });
  for (const valueSize of [250000, defaults.value]) {
    const value = new Uint8Array(valueSize);
    // The store of a value, and the fetch that answers it.
    await measure(`store-value-${valueSize}`, async () => {
      assert.equal((await h.store(bytes('fetch'), value, undefined, { token })).status, 200);
    });
    await measure(`fetch-response-${valueSize}`, async () => {
      const response = await h.fetch(bytes('fetch'));
      assert.equal(response.status, 200);
      await response.arrayBuffer();
    });
  }
  for (const blobSize of [5_000_000, 20_000_000, 50_000_000, 64 * MiB]) {
    const blob = new Uint8Array(blobSize);
    const value = new Uint8Array(defaults.value);
    // An entry with a blob takes two requests, measured apart. `h.store` given a blob's bytes
    // would send both.
    // - The upload reserves the blob's length in the one row it writes, and puts the bytes.
    // - The store of the largest value names the blob. It asks R2 with one `head` whether the
    //   upload's bytes arrived, puts its value, and publishes the waiting bytes with its entry.
    for (const concurrency of [1, 2]) {
      // A blob's name is the client's choice. Each upload gets a name of its own, as blobs of
      // different bytes have, so every store takes the bytes of the one upload of its name.
      const names = Array.from(
        { length: concurrency },
        (_, i) => `blob-${blobSize}-${concurrency}-${i}`,
      );
      await measure(`upload-${blobSize}-concurrency-${concurrency}`, () =>
        all(concurrency, (i) => h.upload(names[i]!, blob, { token })),
      );
      await measure(
        `store-value-${defaults.value}-waiting-blob-${blobSize}-concurrency-${concurrency}`,
        () =>
          all(concurrency, (i) =>
            h.store(bytes(`size-${blobSize}-${concurrency}-${i}`), value, undefined, {
              token,
              blobName: names[i]!,
            }),
          ),
      );
    }
  }
  const result = {
    measured_at: new Date().toISOString(),
    platform: platform(),
    arch: arch(),
    cpu: cpus()[0]?.model,
    node: process.version,
    // The workerd that the installed Miniflare runs.
    runtime: `workerd ${createRequire(import.meta.resolve('miniflare'))('workerd/package.json').version}`,
    // The most requests of a kind that a measurement sends at once.
    concurrency: { uploads: 2, stores: 2 },
    free_cpu_verified: false,
    // The limits of the measured Worker. No measured store reserves: each value is at most
    // `unreserved` bytes long.
    limits: { value: defaults.value, blob: defaults.blob, unreserved: defaults.unreserved },
    caveat:
      "Local V8 sampling is diagnostic. It excludes some native work, it can count the time a write's body takes to reach R2 as CPU, and it is not provider CPU billing. The stores ran under the default limits, where no store reserves: a deployment that lowers `unreserved` adds a reservation in D1 to each store of a longer value. Validate production CPU before enabling a Free release profile.",
    measurements,
  };
  await writeFile(
    new URL('../benchmark-results.json', import.meta.url),
    JSON.stringify(result, null, 2) + '\n',
  );
} finally {
  inspector?.close();
  await h.close();
}
