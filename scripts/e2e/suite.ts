import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { decode, encode } from 'cborg';
import { defaults, MiB } from '../../src/limits.ts';
import { bytes, seed, sqlBytes, type Admin } from './fixtures.ts';

export interface Result {
  name: string;
  status: 'passed' | 'failed';
  duration_ms: number;
  error?: string;
}
export interface Report {
  deployment: string;
  endpoint: string;
  mode: 'push' | 'read-only';
  started_at: string;
  results: Result[];
}
export interface Options {
  origin: string;
  deployment: string;
  admin: Admin;
  request: (url: string, init?: RequestInit) => Promise<Response>;
  token: (audience: string) => Promise<string>;
  writes: boolean;
  // The head branch of the pull request this run verifies, when it is one.
  pullRequest?: string;
  full: boolean;
  cron: boolean;
  cronTimeoutMs?: number;
  pollMs?: number;
  record?: (report: Report) => Promise<void>;
}

function digest(value: Uint8Array): string {
  return createHash('sha256').update(value).digest('hex');
}
// A fetch lists a key's entries: partitions in the order it names them, newest first within one.
function entries(result: Record<string, unknown>): Record<string, unknown>[] {
  assert.equal(result['kind'], 'exact');
  assert.ok(Array.isArray(result['entries']) && result['entries'].length > 0);
  return result['entries'] as Record<string, unknown>[];
}
function newest(result: Record<string, unknown>): Record<string, unknown> {
  return entries(result)[0]!;
}
function blobId(result: Record<string, unknown>): string {
  assert.equal(typeof result['blob_id'], 'string');
  return result['blob_id'] as string;
}

export async function runSuite(options: Options): Promise<Report> {
  const { origin, admin, deployment } = options;
  const report: Report = {
    deployment,
    endpoint: `${origin}/projects/e2e`,
    mode: options.writes ? 'push' : 'read-only',
    started_at: new Date().toISOString(),
    results: [],
  };
  const prefix = randomUUID();
  async function check<T>(name: string, action: () => Promise<T>): Promise<T> {
    const start = Date.now();
    let result: T;
    try {
      result = await action();
      report.results.push({ name, status: 'passed', duration_ms: Date.now() - start });
    } catch (error) {
      // Reports contain test names, never request headers, tokens, or server bodies.
      report.results.push({
        name,
        status: 'failed',
        duration_ms: Date.now() - start,
        error:
          error instanceof assert.AssertionError
            ? 'Assertion failed'
            : 'Request or administration failed',
      });
      await options.record?.(report);
      throw new Error(`Cloudflare e2e failed: ${name}`, { cause: error });
    }
    await options.record?.(report);
    return result;
  }
  async function call(scope: string, path: string, status: number, init: RequestInit = {}) {
    const response = await options.request(`${origin}/projects/${scope}/${path}`, {
      ...init,
      redirect: 'error',
      signal: AbortSignal.timeout(path === 'store' ? 130000 : 30000),
    });
    assert.equal(response.status, status, `${scope}/${path}: unexpected HTTP status`);
    assert.equal(
      response.headers.get('X-Remote-Cache-Deployment'),
      deployment,
      'Deployment changed during verification',
    );
    assert.equal(response.headers.get('Cache-Control'), 'no-store');
    assert.equal(response.headers.get('VP-Remote-Cache-Protocol'), '2');
    assert.ok(response.headers.get('X-Request-Id'));
    if (status === 200 && path.startsWith('blob/'))
      assert.equal(response.headers.get('Content-Type'), 'application/octet-stream');
    if (status >= 400)
      assert.equal(response.headers.get('Content-Type'), 'text/plain; charset=utf-8');
    return response;
  }
  async function body(response: Response): Promise<Uint8Array> {
    const reader = response.body?.getReader();
    if (!reader) return new Uint8Array();
    const chunks: Uint8Array[] = [];
    let size = 0;
    try {
      while (true) {
        const part = await reader.read();
        if (part.done) break;
        size += part.value.length;
        assert.ok(size <= defaults.blob + MiB, 'Response exceeds the test limit');
        chunks.push(part.value);
      }
      const combined = Buffer.concat(chunks);
      return new Uint8Array(combined.buffer, combined.byteOffset, combined.byteLength);
    } finally {
      await reader.cancel();
    }
  }
  async function envelope(response: Response): Promise<Record<string, unknown>> {
    assert.equal(response.headers.get('Content-Type'), 'application/cbor');
    const value: unknown = decode(await body(response));
    assert.ok(value && typeof value === 'object' && !Array.isArray(value));
    return value as Record<string, unknown>;
  }
  // Without `accept` the request names no partition, as a version 1 client's.
  async function lookup(key: Uint8Array, accept?: string[], status = 200, scope = 'e2e') {
    return call(scope, 'fetch', status, {
      method: 'POST',
      headers: { 'Content-Type': 'application/cbor' },
      body: encode({ key, ...(accept ? { accept } : {}) }),
    });
  }
  async function store(
    key: Uint8Array,
    value: Uint8Array,
    blob?: Uint8Array,
    options: {
      blobFirst?: boolean;
      status?: number;
      token?: string;
      stream?: boolean;
      blobId?: string;
    } = {},
  ) {
    const form = new FormData();
    function addBlob(): void {
      if (blob !== undefined)
        form.append('blob', new Blob([blob], { type: 'application/octet-stream' }));
    }
    if (options.blobFirst) addBlob();
    form.append(
      'metadata',
      new Blob([encode({ key, value, ...(options.blobId ? { blob_id: options.blobId } : {}) })], {
        type: 'application/cbor',
      }),
    );
    if (!options.blobFirst) addBlob();
    const authorization = `Bearer ${options.token ?? (await storeToken())}`;
    if (!options.stream)
      return call('e2e', 'store', options.status ?? 200, {
        method: 'POST',
        headers: { Authorization: authorization },
        body: form,
      });
    const request = new Request(`${origin}/projects/e2e/store`, { method: 'POST', body: form });
    return call('e2e', 'store', options.status ?? 200, {
      method: 'POST',
      headers: { ...Object.fromEntries(request.headers), Authorization: authorization },
      body: request.body,
      duplex: 'half',
    } as RequestInit);
  }
  function storeToken(): Promise<string> {
    return options.token(`${origin}/projects/e2e`);
  }
  const fixture = await check('deployed revision and D1/R2 readiness', async () => {
    const seeded = await seed(
      admin,
      'e2e',
      `${prefix}-fixture`,
      bytes(`value:${deployment}`),
      bytes(`blob:${deployment}`),
    );
    const until = Date.now() + 120000;
    while (true) {
      const response = await options.request(`${origin}/projects/e2e/fetch`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/cbor' },
        body: encode({ key: seeded.key }),
        redirect: 'error',
        signal: AbortSignal.timeout(15000),
      });
      if (
        response.status === 200 &&
        response.headers.get('X-Remote-Cache-Deployment') === deployment
      ) {
        assert.deepEqual(newest(await envelope(response))['value'], seeded.value);
        return seeded;
      }
      await response.body?.cancel();
      assert.ok(Date.now() < until, 'Deployment did not become ready');
      await delay(options.pollMs ?? 3000);
    }
  });
  await check('manual verification fixture is available at the advertised endpoint', async () => {
    const manual = await envelope(
      await lookup(bytes('manual-verification'), undefined, 200, 'manual'),
    );
    assert.deepEqual(newest(manual)['value'], bytes(`deployment:${deployment}`));
    assert.deepEqual(
      await body(await call('manual', `blob/${blobId(newest(manual))}`, 200)),
      bytes('Public remote cache verification blob\n'),
    );
  });
  await check('anonymous reads preserve data and counters', async () => {
    // Real Cron can delete older runs during these reads. Compare invariants and
    // this live fixture, rather than assuming global totals cannot decrease.
    const accounting = `SELECT
      charged_bytes - (SELECT coalesce(sum(charged_bytes), 0) FROM generations) AS bytes_delta,
      entry_count - (SELECT count(*) FROM (SELECT DISTINCT scope_id, key, partition FROM entries)) AS entries_delta
      FROM deployment`;
    const before = await admin.sql(
      'SELECT charged_bytes, expires_at, state FROM generations WHERE generation_id = ?',
      [fixture.generation],
    );
    assert.deepEqual(await admin.sql(accounting), [{ bytes_delta: 0, entries_delta: 0 }]);
    assert.deepEqual(await envelope(await lookup(fixture.key)), {
      kind: 'exact',
      entries: [{ value: fixture.value, blob_id: fixture.blobId, class: 'protected' }],
    });
    assert.deepEqual(await body(await call('e2e', `blob/${fixture.blobId}`, 200)), fixture.blob);
    assert.deepEqual(
      await admin.sql(
        'SELECT charged_bytes, expires_at, state FROM generations WHERE generation_id = ?',
        [fixture.generation],
      ),
      before,
    );
    assert.deepEqual(await admin.sql(accounting), [{ bytes_delta: 0, entries_delta: 0 }]);
  });
  await check('a fetch reads the partitions it names, in their order', async () => {
    const shared = `shared:${prefix}/branch`,
      queue = `queue:${digest(bytes(prefix)).slice(0, 40)}`;
    const branch = await seed(
      admin,
      'e2e',
      `${prefix}-fixture`,
      bytes('branch'),
      undefined,
      shared,
    );
    const queued = await seed(admin, 'e2e', `${prefix}-fixture`, bytes('queued'), undefined, queue);
    const read = async (accept?: string[]) =>
      entries(await envelope(await lookup(fixture.key, accept))).map((entry) => [
        entry['class'],
        entry['value'],
      ]);
    // More entries than the six R2 reads a Worker starts at a time.
    const earlier = [];
    for (let i = 0; i < 7; i++)
      earlier.push(
        await seed(
          admin,
          'e2e',
          `${prefix}-fixture`,
          bytes(`many-${i}`),
          undefined,
          `${shared}/many`,
        ),
      );
    assert.deepEqual(await read([`${shared}/many`, 'protected', shared]), [
      ...earlier.reverse().map((entry) => [`${shared}/many`, entry.value]),
      ['protected', fixture.value],
      [shared, branch.value],
    ]);
    // A request that names no partition reads `protected` alone.
    assert.deepEqual(await read(), [['protected', fixture.value]]);
    assert.deepEqual(await read(['protected']), [['protected', fixture.value]]);
    assert.deepEqual(await read([shared]), [[shared, branch.value]]);
    // Names of no partition, of an empty one, and repeated names are skipped.
    assert.deepEqual(
      await read([queue, 'local', shared, `shared:${prefix}/none`, 'protected', queue]),
      [
        [queue, queued.value],
        [shared, branch.value],
        ['protected', fixture.value],
      ],
    );
    await body(await lookup(fixture.key, [], 404));
    await body(await lookup(fixture.key, ['local'], 404));
    await body(await lookup(fixture.key, [`shared:${prefix}/none`], 404));
    // A version 1 request carries a secondary key, which finds nothing.
    const legacy = (key: Uint8Array, status: number) =>
      call('e2e', 'fetch', status, {
        method: 'POST',
        headers: { 'Content-Type': 'application/cbor' },
        body: encode({ key, secondary_key: fixture.key }),
      });
    assert.deepEqual(entries(await envelope(await legacy(fixture.key, 200))), [
      { value: fixture.value, blob_id: fixture.blobId, class: 'protected' },
    ]);
    await body(await legacy(bytes(`${prefix}-missing`), 404));
  });
  await check('missing data, namespace isolation, and malformed reads', async () => {
    await body(await lookup(bytes(`${prefix}-missing`), undefined, 404));
    await body(await lookup(fixture.key, undefined, 404, 'other'));
    await body(await call('other', `blob/${fixture.blobId}`, 404));
    await body(await call('unknown', 'fetch', 404, { method: 'POST' }));
    await body(
      await call('e2e', 'fetch', 400, {
        method: 'POST',
        headers: { 'Content-Type': 'application/cbor' },
        body: Uint8Array.of(255),
      }),
    );
    await body(await lookup(new Uint8Array(defaults.key + 1), undefined, 413));
  });
  await check('missing, forged, and wrong-audience credentials cannot write', async () => {
    const before = new Set(
      (await admin.sql('SELECT generation_id FROM generations')).map((row) => row['generation_id']),
    );
    await body(await call('e2e', 'store', 401, { method: 'POST' }));
    await body(
      await call('e2e', 'store', 401, {
        method: 'POST',
        headers: { Authorization: 'Bearer forged' },
      }),
    );
    await body(
      await store(fixture.key, bytes('rejected'), undefined, {
        token: await options.token(`${origin}/projects/other`),
        status: 403,
      }),
    );
    // A pull request's token stores under its own branch, which a later check covers.
    if (!options.writes && options.pullRequest === undefined)
      await body(await store(fixture.key, bytes('rejected'), undefined, { status: 403 }));
    assert.ok(
      (await admin.sql('SELECT generation_id FROM generations')).every((row) =>
        before.has(row['generation_id']),
      ),
    );
  });
  await check('policy withdrawal takes effect without redeployment', async () => {
    try {
      await admin.sql("UPDATE scopes SET enabled = 0 WHERE scope_id = 'e2e'");
      await body(await lookup(fixture.key, undefined, 404));
      await body(await call('e2e', `blob/${fixture.blobId}`, 404));
    } finally {
      await admin.sql("UPDATE scopes SET enabled = 1 WHERE scope_id = 'e2e'");
    }
    assert.deepEqual(newest(await envelope(await lookup(fixture.key)))['value'], fixture.value);
  });
  await check('missing live R2 objects have the correct errors', async () => {
    try {
      await admin.delete(fixture.valueObject);
      await body(await lookup(fixture.key, undefined, 503));
      await body(await lookup(bytes(`${prefix}-missing`), undefined, 404));
    } finally {
      await admin.put(fixture.valueObject, fixture.value);
    }
    try {
      await admin.delete(fixture.blobObject);
      await body(await call('e2e', `blob/${fixture.blobId}`, 404));
    } finally {
      await admin.put(fixture.blobObject, fixture.blob!);
    }
  });

  if (options.pullRequest !== undefined)
    await check(
      'a pull request token stores under its branch until the namespace turns that off',
      async () => {
        const key = bytes(`${prefix}-pull-request`),
          partition = `shared:${options.pullRequest}`;
        assert.deepEqual(await envelope(await store(key, bytes('branch'))), { blob_id: null });
        try {
          await admin.sql("UPDATE scopes SET pull_requests = 0 WHERE scope_id = 'e2e'");
          await body(await store(key, bytes('rejected'), undefined, { status: 403 }));
        } finally {
          await admin.sql("UPDATE scopes SET pull_requests = 1 WHERE scope_id = 'e2e'");
        }
        // A reader that doesn't name the branch never sees its entry.
        await body(await lookup(key, undefined, 404));
        await body(await lookup(key, ['protected'], 404));
        assert.deepEqual(await envelope(await lookup(key, ['protected', partition])), {
          kind: 'exact',
          entries: [{ value: bytes('branch'), blob_id: null, class: partition }],
        });
      },
    );

  if (options.writes) {
    await check('real GitHub OIDC permits opaque and empty HTTP stores', async () => {
      const key = new Uint8Array();
      const value = Uint8Array.of(0, 255, 159, 255);
      assert.deepEqual(await envelope(await store(key, value)), { blob_id: null });
      const empty = await envelope(
        await store(key, value, new Uint8Array(), { blobFirst: true, stream: true }),
      );
      assert.equal(typeof empty.blob_id, 'string');
      assert.equal((await body(await call('e2e', `blob/${blobId(empty)}`, 200))).length, 0);
      const stored = newest(await envelope(await lookup(key)));
      assert.deepEqual(stored['value'], value);
      // A push to the default branch stores a protected entry.
      assert.equal(stored['class'], 'protected');
    });
    await check('added entries keep a key coherent, newest first', async () => {
      const a = bytes(`${prefix}-A`),
        b = bytes(`${prefix}-B`);
      const old = await envelope(await store(a, bytes('old'), bytes('old-blob')));
      await body(await store(b, bytes('B')));
      assert.deepEqual(newest(await envelope(await lookup(a)))['value'], bytes('old'));
      await body(await store(a, bytes('added')));
      assert.deepEqual(
        entries(await envelope(await lookup(a))).map((entry) => entry['value']),
        [bytes('added'), bytes('old')],
      );
      assert.deepEqual(
        entries(await envelope(await lookup(b))).map((entry) => entry['value']),
        [bytes('B')],
      );
      assert.deepEqual(
        await body(await call('e2e', `blob/${blobId(old)}`, 200)),
        bytes('old-blob'),
      );
    });
    await check('a store that names a blob shares it instead of uploading', async () => {
      const source = bytes(`${prefix}-source`),
        sharer = bytes(`${prefix}-sharer`),
        blob = bytes(`shared-blob:${prefix}`);
      const id = blobId(await envelope(await store(source, bytes('source'), blob)));
      assert.deepEqual(
        await envelope(await store(sharer, bytes('sharer'), undefined, { blobId: id })),
        {
          blob_id: id,
        },
      );
      assert.deepEqual(entries(await envelope(await lookup(sharer))), [
        { value: bytes('sharer'), blob_id: id, class: 'protected' },
      ]);
      assert.deepEqual(await body(await call('e2e', `blob/${id}`, 200)), blob);
      // Both entries name one object, and one of them pays for it.
      assert.deepEqual(
        await admin.sql(
          `SELECT count(*) AS generations, count(DISTINCT blob_object) AS objects, sum(charged_bytes) AS bytes
          FROM generations WHERE scope_id = 'e2e' AND blob_id = ?`,
          [id],
        ),
        [{ generations: 2, objects: 1, bytes: 6 + 6 + blob.length }],
      );
      // The ID of no blob is a miss, and a blob ID takes the place of a blob part.
      await body(
        await store(sharer, bytes('rejected'), undefined, { blobId: randomUUID(), status: 404 }),
      );
      await body(await store(sharer, bytes('rejected'), blob, { blobId: id, status: 400 }));
      assert.equal(entries(await envelope(await lookup(sharer))).length, 1);
    });
    await check('R2 multipart upload and download preserve bytes', async () => {
      const value = new Uint8Array(250000).fill(149),
        blob = new Uint8Array(5 * MiB + 17).fill(61);
      const key = bytes(`${prefix}-large`);
      const stored = await envelope(await store(key, value, blob, { blobFirst: true }));
      assert.deepEqual(newest(await envelope(await lookup(key)))['value'], value);
      assert.equal(
        digest(await body(await call('e2e', `blob/${blobId(stored)}`, 200))),
        digest(blob),
      );
    });
    await check('concurrent HTTP stores keep both complete generations', async () => {
      const key = bytes(`${prefix}-concurrent`);
      await Promise.all(
        [0, 1].map(async (i) => body(await store(key, bytes(String(i)), bytes(String(i))))),
      );
      const kept = entries(await envelope(await lookup(key)));
      assert.equal(kept.length, 2);
      for (const entry of kept)
        assert.deepEqual(
          await body(await call('e2e', `blob/${blobId(entry)}`, 200)),
          entry['value'],
        );
    });
    await check('malformed uploads and exhausted quotas preserve published data', async () => {
      const token = await storeToken();
      await body(
        await call('e2e', 'store', 400, {
          method: 'POST',
          headers: {
            Authorization: `Bearer ${token}`,
            'Content-Type': 'multipart/form-data; boundary=x',
          },
          body: '--x\r\nContent-Disposition: form-data; name="metadata"\r\nContent-Type: application/cbor\r\n\r\ntruncated',
        }),
      );
      const limit = (await admin.sql("SELECT byte_limit FROM scopes WHERE scope_id = 'e2e'"))[0]![
        'byte_limit'
      ];
      assert.equal(typeof limit, 'number');
      try {
        await admin.sql(
          "UPDATE scopes SET byte_limit = max(1, charged_bytes) WHERE scope_id = 'e2e'",
        );
        await body(await store(fixture.key, bytes('rejected'), undefined, { status: 503 }));
      } finally {
        await admin.sql("UPDATE scopes SET byte_limit = ? WHERE scope_id = 'e2e'", [Number(limit)]);
      }
      assert.deepEqual(newest(await envelope(await lookup(fixture.key)))['value'], fixture.value);
    });
    if (options.full)
      await check('maximum values and concurrent 64 MiB HTTP uploads', async () => {
        await Promise.all(
          [0, 1].map(async (i) => {
            const key = bytes(`${prefix}-maximum-${i}`),
              value = new Uint8Array(defaults.value).fill(17 + i);
            const blob = new Uint8Array(defaults.blob).fill(29 + i);
            const stored = await envelope(await store(key, value, blob, { blobFirst: i === 0 }));
            assert.equal(
              digest(newest(await envelope(await lookup(key)))['value'] as Uint8Array),
              digest(value),
            );
            assert.equal(
              digest(await body(await call('e2e', `blob/${blobId(stored)}`, 200))),
              digest(blob),
            );
          }),
        );
      });
  }

  await check(
    options.cron
      ? 'real Cron deletes expired objects and releases accounting'
      : 'expired generations are immediately unavailable',
    async () => {
      const expired = await seed(
        admin,
        'e2e',
        `${prefix}-expired`,
        bytes('expired'),
        bytes('expired-blob'),
      );
      await admin.sql(
        'UPDATE generations SET expires_at = 0, gc_after = 0 WHERE generation_id = ?',
        [expired.generation],
      );
      await body(await lookup(expired.key, undefined, 404));
      await body(await call('e2e', `blob/${expired.blobId}`, 404));
      if (options.cron) {
        const until = Date.now() + (options.cronTimeoutMs ?? 25 * 60000);
        while (
          (
            await admin.sql('SELECT generation_id FROM generations WHERE generation_id = ?', [
              expired.generation,
            ])
          ).length
        ) {
          assert.ok(Date.now() < until, 'Cron did not remove the generation');
          await delay(options.pollMs ?? 30000);
        }
        assert.equal(await admin.exists(expired.valueObject), false);
        assert.equal(await admin.exists(expired.blobObject), false);
        assert.equal(
          (
            await admin.sql(
              `SELECT count(*) AS count FROM entries WHERE scope_id = 'e2e' AND key = ${sqlBytes(expired.key)}`,
            )
          )[0]!['count'],
          0,
        );
        const accounting = (
          await admin.sql(
            'SELECT charged_bytes, (SELECT coalesce(sum(charged_bytes), 0) FROM generations) AS expected FROM deployment',
          )
        )[0]!;
        assert.equal(accounting['charged_bytes'], accounting['expected']);
      }
    },
  );
  return report;
}
