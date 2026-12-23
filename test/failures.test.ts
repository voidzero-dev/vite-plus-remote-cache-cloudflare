import assert from 'node:assert/strict';
import { connect } from 'node:net';
import { test, vi } from 'vite-plus/test';
import { encode } from 'cborg';
import { exportJWK, generateKeyPair } from 'jose';
import {
  harness,
  bytes,
  blobName,
  decodeResponse,
  eventually,
  protocol,
  recount,
} from './helpers.ts';
import {
  binary,
  cleanup,
  dropBlob,
  getScope,
  publish,
  reserve,
  unreserved,
  type Scope,
} from '../src/database.ts';
import {
  BLOB_HEADER,
  KEY_HEADER,
  store,
  storeRequest,
  upload as uploadBlob,
  uploadRequest,
} from '../src/store.ts';
import { fetchEntries } from '../src/fetch.ts';
import { defaults, objectAge, type Limits } from '../src/limits.ts';
import { Deadline } from '../src/streams.ts';
import { Observations } from '../src/observations.ts';
import { Admission } from '../src/admission.ts';
import worker from '../src/index.ts';
import { githubKeys } from '../src/auth.ts';
import { errorResponse, HttpError } from '../src/errors.ts';

type Harness = Awaited<ReturnType<typeof harness>>;

const pause = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

// By default no store reserves: `unreserved` is the value limit. A test whose store must reserve
// lowers the limit to this length, and `STATED` is one byte over it: a store that states it
// reserves it.
const UNRESERVED = 64 * 1024;
const STATED = UNRESERVED + 1;

// An R2 binding with some of its methods replaced, to fail an operation or to act just before it.
function replaced(bucket: R2Bucket, methods: Partial<Record<keyof R2Bucket, unknown>>): R2Bucket {
  return new Proxy(bucket, {
    get(target, prop) {
      if (prop in methods) return methods[prop as keyof R2Bucket];
      const value = Reflect.get(target, prop);
      return typeof value === 'function' ? value.bind(target) : value;
    },
  });
}

// These tests run `store` and `upload` in Node, where the bindings are Miniflare's proxies. A
// write hands its request's body to R2 as a stream. A proxy sends a stream without its length,
// which R2 refuses, so the bucket below reads the stream and R2 gets its bytes. A stream that
// fails stores nothing, as in R2. The service tests run the same code in workerd, against its own
// R2.
async function bindings(h: Harness): Promise<Env> {
  const env = await h.mf.getBindings<Env>();
  return {
    ...env,
    ARTIFACTS: replaced(env.ARTIFACTS, {
      put: async (key: string, value: ArrayBufferView | ReadableStream<Uint8Array>) => {
        if (!(value instanceof ReadableStream)) return env.ARTIFACTS.put(key, value);
        const chunks: Uint8Array[] = [];
        for await (const chunk of value) chunks.push(chunk);
        return env.ARTIFACTS.put(key, Buffer.concat(chunks));
      },
    }),
  };
}

// A D1 binding that fails the statements `fails` picks, by their SQL and by whether they run in a
// batch. A statement fails when it runs, as a D1 error does, and a batch fails as a whole.
function failingStatements(
  db: D1Database,
  fails: (sql: string, batched: boolean) => boolean,
): D1Database {
  const failure = () => Promise.reject(new Error('Injected D1 failure'));
  const prepared = new Map<unknown, { sql: string; statement: D1PreparedStatement }>();
  const wrap = (sql: string, statement: D1PreparedStatement): D1PreparedStatement => {
    const alone = () => fails(sql, false);
    const wrapped = {
      bind: (...values: unknown[]) => wrap(sql, statement.bind(...values)),
      all: () => (alone() ? failure() : statement.all()),
      run: () => (alone() ? failure() : statement.run()),
      first: (column?: string) =>
        alone() ? failure() : column === undefined ? statement.first() : statement.first(column),
    };
    prepared.set(wrapped, { sql, statement });
    return wrapped as unknown as D1PreparedStatement;
  };
  return new Proxy(db, {
    get(target, prop) {
      if (prop === 'prepare') return (sql: string) => wrap(sql, target.prepare(sql));
      if (prop === 'batch')
        return (statements: D1PreparedStatement[]) => {
          const batch = statements.map((statement) => prepared.get(statement)!);
          return batch.some(({ sql }) => fails(sql, true))
            ? failure()
            : target.batch(batch.map(({ statement }) => statement));
        };
      const value = Reflect.get(target, prop);
      return typeof value === 'function' ? value.bind(target) : value;
    },
  });
}

// A D1 binding whose batches answer once `count` of them ran. Writes that arrive together then all
// read what every one of them added, before the first of them drops an entry.
function together(db: D1Database, count: number): D1Database {
  let ran = 0;
  let release!: () => void;
  const all = new Promise<void>((resolve) => (release = resolve));
  return {
    prepare: (sql: string) => db.prepare(sql),
    batch: async (statements: D1PreparedStatement[]) => {
      const results = await db.batch(statements);
      if (++ran === count) release();
      await all;
      return results;
    },
  } as unknown as D1Database;
}

// What a verified token gives a write: its expiry and its repository.
const writer = () => ({ exp: Math.floor(Date.now() / 1000) + 300, repository_id: '123' });

// A body that arrives as `source` gives it, under the `length` that its request states.
interface Arriving {
  source: UnderlyingSource<Uint8Array>;
  length: number;
}
// A write as the Worker receives it: `content` is its body, with its length stated.
function written(
  method: string,
  path: string,
  headers: Record<string, string>,
  content: Uint8Array | Arriving,
): Request {
  const init = {
    method,
    headers: {
      'Content-Type': 'application/octet-stream',
      'Content-Length': String(content.length),
      ...headers,
    },
    ...(content instanceof Uint8Array
      ? { body: content }
      : // Pull only when R2 reads.
        { body: new ReadableStream(content.source, { highWaterMark: 0 }), duplex: 'half' }),
  };
  return new Request(`https://cache.example.com/projects/test/${path}`, init);
}
// A store request: its body is the value, and its headers state the key and the blob's name.
const storing = (key: Uint8Array, value: Uint8Array | Arriving, blob?: string) =>
  written(
    'POST',
    'store',
    {
      [KEY_HEADER]: Buffer.from(key).toString('base64url'),
      ...(blob === undefined ? {} : { [BLOB_HEADER]: blob }),
    },
    value,
  );
// An upload request: its body is the blob that will wait under `name`.
const uploading = (name: string, blob: Uint8Array | Arriving) =>
  written('PUT', `blob/${name}`, {}, blob);

// A fetch request for `keys` as the Worker receives it.
const fetchRequest = (...keys: Uint8Array[]) =>
  new Request('https://cache.example.com/projects/test/fetch', {
    method: 'POST',
    headers: { 'Content-Type': 'application/cbor' },
    body: encode({ keys }),
  });

// What a test changes about a write that it runs in Node.
interface Run {
  limits?: Limits;
  // The namespace's row as an earlier read gave it. Without it the write reads the row itself.
  scope?: Scope;
  // Cancels the request.
  signal?: AbortSignal;
  deadlineMs?: number;
  // Receives the work that the write leaves for after its response. Without it, `run` waits for
  // that work.
  after?: Promise<unknown>[];
}
// Run a store or an upload against `env` as the Worker does once it verified the token: it reads
// the request's headers, then the namespace's row, then writes.
async function run(h: Harness, env: Env, request: Request, options: Run = {}): Promise<Response> {
  const limits = options.limits ?? defaults;
  const after = options.after ?? [];
  const ctx = { waitUntil: (promise: Promise<unknown>) => void after.push(promise) };
  const deadline = new Deadline(options.deadlineMs ?? 30000, options.signal);
  const stats = new Observations();
  try {
    if (request.method === 'PUT') {
      const length = uploadRequest(request, limits);
      const scope = options.scope ?? (await getScope(h.db, 'test'));
      const name = new URL(request.url).pathname.split('/').at(-1)!;
      return await uploadBlob(request, env, ctx, scope, writer(), name, length, deadline, stats);
    }
    const input = storeRequest(request, limits);
    const scope = options.scope ?? (await getScope(h.db, 'test', undefined, input.blob));
    return await store(request, env, ctx, scope, writer(), input, limits, deadline, stats);
  } finally {
    if (!options.after) await Promise.all(after);
    deadline.dispose();
  }
}

// Add an entry without objects, last used `age` seconds ago.
async function addEntry(h: Harness, scope: string, key: string, size: number, age = 0) {
  const upload = await reserve(h.db, await getScope(h.db, scope), writer(), size);
  await publish(h.db, upload, { key: bytes(key), valueSize: size, blob: null, waiting: null });
  await h.db
    .prepare('UPDATE entries SET used_at = unixepoch() - ? WHERE scope_id = ? AND key = ?')
    .bind(age, scope, binary(bytes(key)))
    .run();
}

// Add `count` entries of `size` bytes to `scope`, without objects: `<prefix>-0001` was last used
// `age` seconds ago, and each next one a second later.
async function fill(
  h: Harness,
  scope: string,
  prefix: string,
  count: number,
  size: number,
  blob: string | null,
  age: number,
) {
  await h.db
    .prepare(`WITH RECURSIVE numbers(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM numbers WHERE i < ?2)
      INSERT INTO entries (scope_id, key, seq, value_object, value_size, blob, used_at)
      SELECT ?1, CAST(printf('%s-%04d', ?3, i) AS BLOB), 1, printf('v2_/%s/%s-%d/value', ?1, ?3, i),
        ?4, ?5, unixepoch() - ?6 + i - 1 FROM numbers`)
    .bind(scope, count, prefix, size, blob, age)
    .run();
  await recount(h.db);
}

// The keys a namespace holds entries of, as text.
async function keysOf(h: Harness, scope = 'test'): Promise<string[]> {
  const { results } = await h.db
    .prepare(
      'SELECT DISTINCT CAST(key AS TEXT) AS key FROM entries WHERE scope_id = ? ORDER BY key',
    )
    .bind(scope)
    .all<{ key: string }>();
  return results.map((row) => row.key);
}

// The rows of each table, and the bytes that count against the limits of all namespaces: their
// counters, and what the uploads in flight reserve.
interface Counts {
  entries: number;
  blobs: number;
  uploads: number;
  garbage: number;
  charged: number;
}
async function counts(h: Harness): Promise<Counts> {
  const row = await h.db
    .prepare(`SELECT (SELECT count(*) FROM entries) AS entries, (SELECT count(*) FROM blobs) AS blobs,
      (SELECT count(*) FROM uploads) AS uploads, (SELECT count(*) FROM garbage) AS garbage,
      (SELECT sum(charged_bytes) FROM scopes)
        + (SELECT coalesce(sum(charged_bytes), 0) FROM uploads) AS charged`)
    .first<Counts>();
  return row!;
}
// The same on one line, to compare.
async function state(h: Harness): Promise<string> {
  const { entries, blobs, uploads, garbage, charged } = await counts(h);
  return `entries=${entries} blobs=${blobs} uploads=${uploads} garbage=${garbage} charged=${charged}`;
}

// The keys of the objects the bucket holds.
async function objects(h: Harness): Promise<string[]> {
  return (await h.bucket.list()).objects.map((object) => object.key).sort();
}

// Cleanup's switch. It is 1 only inside the transaction that deletes the rows of entries whose
// value objects the run deleted, so every read from outside finds 0.
async function objectsDeleted(h: Harness): Promise<number> {
  const row = await h.db
    .prepare('SELECT objects_deleted FROM cleanup')
    .first<{ objects_deleted: number }>();
  return row!.objects_deleted;
}

// The bytes a download of the blob `name` returns.
async function download(h: Harness, name: string): Promise<Uint8Array> {
  const response = await h.blob(name);
  assert.equal(response.status, 200);
  return new Uint8Array(await response.arrayBuffer());
}

// The entries a fetch of `key` returns, or null for a miss.
async function entriesOf(h: Harness, key: Uint8Array) {
  const response = await h.fetch(key);
  if (response.status === 404) return null;
  assert.equal(response.status, 200);
  return (await decodeResponse(response)).results[0].entries;
}

// The status of an answer. Its body is read to the end, so the request is over.
async function statusOf(
  answer: Promise<{ status: number; arrayBuffer(): Promise<unknown> }>,
): Promise<number> {
  const response = await answer;
  await response.arrayBuffer();
  return response.status;
}

// A row of `uploads`: whether an entry holds its value object, whether it is the row of an upload
// of a blob, which holds the blob's name, what it reserves, and whether its lease has ended.
interface UploadRow {
  published: number;
  named: number;
  charged_bytes: number;
  ended: number;
}
// The rows of `uploads`, the ones that reserve the least first, and a store's before an upload's.
async function uploadRows(h: Harness): Promise<UploadRow[]> {
  const { results } = await h.db
    .prepare(`SELECT (SELECT count(*) FROM entries e WHERE e.value_object = uploads.value_object) AS published,
      blob IS NOT NULL AS named, charged_bytes, lease_until <= unixepoch() AS ended FROM uploads
      ORDER BY charged_bytes, named`)
    .all<UploadRow>();
  return results;
}

test('a miss reads no object, and a value that is resized or unreadable fails the whole fetch', async () => {
  const h = await harness();
  try {
    const original = await bindings(h);
    const first = Uint8Array.of(0, 255),
      second = Uint8Array.of(0);
    assert.equal((await h.store(first, bytes('one'), bytes('blob'))).status, 200);
    assert.equal((await h.store(second, bytes('two'))).status, 200);
    const stored = await h.db
      .prepare('SELECT value_object FROM entries')
      .all<{ value_object: string }>();
    const values = stored.results.map((row) => row.value_object).sort();
    assert.equal(values.length, 2);

    const reads: string[] = [];
    let failure: { object: string; mode: string } | undefined;
    const env = {
      ...original,
      ARTIFACTS: replaced(original.ARTIFACTS, {
        get: async (key: string) => {
          reads.push(key);
          if (key !== failure?.object) return original.ARTIFACTS.get(key);
          if (failure.mode === 'unreadable') throw new Error('Injected R2 read failure');
          const object = (await original.ARTIFACTS.get(key))!;
          return { size: object.size + 1, body: object.body };
        },
      }),
    };
    const deadline = new Deadline(10000);
    const stats = new Observations();
    const fetched = (...keys: Uint8Array[]) =>
      fetchEntries(
        fetchRequest(...keys),
        env,
        { waitUntil: () => {} },
        'test',
        defaults,
        deadline,
        stats,
      );
    try {
      await assert.rejects(fetched(bytes('missing')), { status: 404, code: 'miss' });
      await assert.rejects(fetched(bytes('missing'), bytes('absent')), { status: 404 });
      assert.deepEqual(reads, []);
      assert.equal(stats.r2_operations, 0);
      // The value of either key fails the fetch of both.
      for (const mode of ['unreadable', 'resized'])
        for (const object of values) {
          failure = { object, mode };
          reads.length = 0;
          await assert.rejects(
            fetched(first, second),
            { status: 503, code: 'unavailable' },
            `${mode} ${object}`,
          );
          // The fetch reads every value before it answers.
          assert.deepEqual(new Set(reads), new Set(values));
          assert.equal(reads.length, 2);
        }
      assert.equal(stats.r2_operations, 8);
      // Neither fault dropped a row: the entries are there for a fetch that can read them.
      assert.equal(await state(h), 'entries=2 blobs=1 uploads=0 garbage=0 charged=10');
      // An expired entry is a miss, and reads no object either.
      failure = undefined;
      reads.length = 0;
      await h.db.prepare('UPDATE entries SET used_at = unixepoch() - 11 * 86400').run();
      await assert.rejects(fetched(first, second), { status: 404, code: 'miss' });
      assert.deepEqual(reads, []);
    } finally {
      deadline.dispose();
    }
  } finally {
    await h.close();
  }
});

test('a fetch whose only value R2 does not find is a miss, and it deletes the row at the next fetch when D1 fails', async () => {
  const h = await harness();
  try {
    const original = await bindings(h);
    assert.equal((await h.store(bytes('A'), bytes('one'), bytes('blob'))).status, 200);
    assert.equal((await h.store(bytes('B'), bytes('two'))).status, 200);
    const lost = await h.db
      .prepare("SELECT value_object FROM entries WHERE key = CAST('A' AS BLOB)")
      .first<{ value_object: string }>();
    // R2 answers that the object of `A` doesn't exist.
    const bucket = replaced(original.ARTIFACTS, {
      get: async (key: string) => (key === lost!.value_object ? null : original.ARTIFACTS.get(key)),
    });
    const deadline = new Deadline(10000);
    // Fetch `A` with `index`, and wait for what the fetch left for after its response.
    const missed = async (index: D1Database) => {
      const pending: Promise<unknown>[] = [];
      await assert.rejects(
        fetchEntries(
          fetchRequest(bytes('A')),
          { INDEX: index, ARTIFACTS: bucket },
          { waitUntil: (promise) => pending.push(promise) },
          'test',
          defaults,
          deadline,
          new Observations(),
        ),
        { status: 404, code: 'miss' },
      );
      assert.equal(pending.length, 1);
      await Promise.all(pending);
    };
    try {
      // D1 fails the deletion. The fetch is a miss all the same, and the row stays.
      await missed(
        failingStatements(original.INDEX, (sql) => sql.startsWith('DELETE FROM entries')),
      );
      assert.equal(await state(h), 'entries=2 blobs=1 uploads=0 garbage=0 charged=10');
      // The next fetch misses again, and deletes the row with the blob that it alone named.
      await missed(original.INDEX);
      assert.equal(await state(h), 'entries=1 blobs=0 uploads=0 garbage=2 charged=3');
      assert.deepEqual(await keysOf(h), ['B']);
    } finally {
      deadline.dispose();
    }
  } finally {
    await h.close();
  }
});

// The keys a fetch of `keys` answers, or the status of its failure.
async function answer(h: Harness, ...keys: Uint8Array[]): Promise<string[] | number> {
  const response = await h.fetch(keys);
  if (response.status !== 200) {
    await response.arrayBuffer();
    return response.status;
  }
  const { results } = await decodeResponse(response);
  return results.map((result: { key: Uint8Array }) => Buffer.from(result.key).toString());
}

// The value object of the one entry of `key`.
async function objectOf(h: Harness, key: Uint8Array): Promise<string> {
  const row = await h.db
    .prepare('SELECT value_object FROM entries WHERE key = ?')
    .bind(binary(key))
    .first<{ value_object: string }>();
  return row!.value_object;
}

test('a fetch reads no value of a key its budget leaves out, so it neither misses that value nor drops its row', async () => {
  // The answer holds the values of the first two keys, 5 and 6 bytes.
  const h = await harness({ limits: { answer: 11 } });
  try {
    const [a, b, c] = [bytes('A'), bytes('B'), bytes('C')];
    for (const [key, value] of [
      [a, 'first'],
      [b, 'second'],
      [c, 'third'],
    ] as const)
      assert.equal((await h.store(key, bytes(value))).status, 200);
    assert.deepEqual(await answer(h, a, b, c), ['A', 'B']);

    // The budget leaves `C` out, so the fetch doesn't learn that its value is gone.
    await h.bucket.delete(await objectOf(h, c));
    assert.deepEqual(await answer(h, a, b, c), ['A', 'B']);
    assert.deepEqual(await keysOf(h), ['A', 'B', 'C']);
    // The first key is always answered, and now the fetch finds no value for it. The budget
    // counted that value before the read, so this fetch still leaves `B` out.
    assert.deepEqual(await answer(h, c, a, b), ['A']);
    await eventually(async () => (await counts(h)).entries === 2, 'the removal of the entry');
    assert.deepEqual(await keysOf(h), ['A', 'B']);
    assert.deepEqual(await answer(h, c, a, b), ['A', 'B']);
  } finally {
    await h.close();
  }
});

test('a value object of another size fails the fetch of every key, and a missing one beside it drops no row', async () => {
  const h = await harness();
  try {
    const [a, b, c] = [bytes('A'), bytes('B'), bytes('C')];
    for (const [key, value] of [
      [a, 'first'],
      [b, 'second'],
      [c, 'third'],
    ] as const)
      assert.equal((await h.store(key, bytes(value))).status, 200);
    await h.bucket.put(await objectOf(h, b), 'resized');
    const failed = await h.fetch([a, b]);
    assert.equal(failed.status, 503);
    assert.equal(failed.headers.get('Retry-After'), '60');
    assert.equal(await failed.text(), 'Service unavailable (unavailable)');
    assert.equal(await answer(h, b, a), 503);
    assert.equal(await answer(h, b), 503);
    assert.deepEqual(await answer(h, a), ['A']);
    assert.deepEqual(await answer(h, bytes('missing'), a), ['A']);

    // A fault outweighs a missing object: the fetch fails as a whole, and drops no row.
    await h.bucket.delete(await objectOf(h, c));
    assert.equal(await answer(h, c, b), 503);
    assert.equal(await answer(h, a, b, c), 503);
    assert.deepEqual(await keysOf(h), ['A', 'B', 'C']);
    // Without the fault, the fetch leaves the missing value's entry out and drops its row.
    assert.deepEqual(await answer(h, c, a), ['A']);
    await eventually(async () => (await counts(h)).entries === 2, 'the removal of the entry');
    assert.deepEqual(await keysOf(h), ['A', 'B']);
  } finally {
    await h.close();
  }
});

test('a value stored under a higher value limit is fetched after the limit goes down', async () => {
  const h = await harness({ limits: { value: 8 } });
  try {
    // Two entries from before the limit went down to 8 bytes: one of 10 bytes, one of 3.
    await h.bucket.put('v2_/test/big/value', '0123456789');
    await h.bucket.put('v2_/test/small/value', 'abc');
    await h.db
      .prepare(`INSERT INTO entries (scope_id, key, seq, value_object, value_size, blob, used_at)
        VALUES ('test', CAST('big' AS BLOB), 1, 'v2_/test/big/value', 10, NULL, unixepoch()),
               ('test', CAST('small' AS BLOB), 1, 'v2_/test/small/value', 3, NULL, unixepoch())`)
      .run();
    await recount(h.db);
    // The limit bounds what a store sends. A stored value is returned whole, and it fails no
    // fetch: a `503` would last until the entry expires, for every request that names its key.
    const response = await h.fetch([bytes('small'), bytes('big')]);
    assert.equal(response.status, 200);
    const { results } = await decodeResponse(response);
    assert.deepEqual(
      results.map((result: { key: Uint8Array; entries: { value: Uint8Array }[] }) => [
        Buffer.from(result.key).toString(),
        result.entries.map((entry) => Buffer.from(entry.value).toString()),
      ]),
      [
        ['small', ['abc']],
        ['big', ['0123456789']],
      ],
    );
  } finally {
    await h.close();
  }
});

test('a blob whose object changed size is a 503, and one whose object is gone is a 404', async () => {
  const h = await harness();
  try {
    const archive = bytes('archive');
    const name = await blobName(archive);
    assert.equal((await h.store(bytes('A'), bytes('value'), archive)).status, 200);
    const { object } = (await h.db
      .prepare('SELECT object FROM blobs')
      .first<{ object: string }>())!;
    assert.deepEqual(await download(h, name), archive);

    await h.bucket.put(object, 'another archive');
    const resized = await h.blob(name);
    assert.equal(resized.status, 503);
    assert.equal(await resized.text(), 'Service unavailable (unavailable)');

    await h.bucket.delete(object);
    assert.equal((await h.blob(name)).status, 404);
    // The entry still names the blob. The client takes the 404 as a miss.
    assert.deepEqual(await entriesOf(h, bytes('A')), [{ value: bytes('value'), blob: name }]);
  } finally {
    await h.close();
  }
});

test('a blob stored under a higher blob limit is downloaded after the limit goes down', async () => {
  const h = await harness({ limits: { blob: 8 } });
  try {
    // A blob from before the limit went down to 8 bytes: 15 bytes.
    const archive = bytes('another archive');
    const name = await blobName(archive);
    await h.bucket.put('v2_/test/big/blob', archive);
    await h.db
      .prepare(`INSERT INTO blobs (scope_id, name, object, size, stored_at)
        VALUES ('test', ?, 'v2_/test/big/blob', ?, unixepoch())`)
      .bind(name, archive.length)
      .run();
    await recount(h.db);
    // The limit bounds the bytes a store sends. A download returns a stored blob whole: a `503`
    // would fail every download of the name for as long as an entry names the blob.
    const response = await h.blob(name);
    assert.equal(response.status, 200);
    assert.equal(response.headers.get('Content-Length'), '15');
    assert.deepEqual(new Uint8Array(await response.arrayBuffer()), archive);
  } finally {
    await h.close();
  }
});

test('a download that finds its object gone removes the blob row, so no store shares it and the next bytes write it again', async () => {
  const h = await harness();
  try {
    const archive = bytes('archive');
    const name = await blobName(archive);
    assert.equal((await h.store(bytes('A'), bytes('value'), archive)).status, 200);
    const row = () =>
      h.db.prepare('SELECT object, size FROM blobs').first<{ object: string; size: number }>();
    const { object } = (await row())!;
    // The row stays while nothing reads the object: a store still shares the blob by name.
    await h.bucket.delete(object);
    const blind = await h.store(bytes('B'), bytes('value'), undefined, { blobName: name });
    assert.equal(blind.status, 200, await blind.text());

    // R2 deletes objects by age. The first download that finds the object gone is a 404, and the
    // row goes after the response.
    const missing = await h.blob(name);
    assert.equal(missing.status, 404);
    await missing.arrayBuffer();
    await eventually(async () => (await row()) === null, 'the row of the blob to go');
    const counted = await h.db
      .prepare("SELECT charged_bytes FROM scopes WHERE scope_id = 'test'")
      .first<{ charged_bytes: number }>();
    // The namespace is charged for the two values and no longer for the blob.
    assert.equal(counted!.charged_bytes, 2 * bytes('value').length);
    // The entries keep the name, and a download stays a 404 without the row.
    assert.deepEqual(await entriesOf(h, bytes('A')), [{ value: bytes('value'), blob: name }]);
    assert.equal((await h.blob(name)).status, 404);

    // A store can't share what the namespace no longer holds.
    const shared = await h.store(bytes('C'), bytes('value'), undefined, { blobName: name });
    assert.equal(shared.status, 404);
    await shared.arrayBuffer();
    // The next store that carries the bytes writes the blob again, for every entry that names it.
    assert.equal((await h.store(bytes('D'), bytes('value'), archive)).status, 200);
    assert.deepEqual(await download(h, name), archive);
    assert.notEqual((await row())!.object, object);
    assert.deepEqual(await entriesOf(h, bytes('A')), [{ value: bytes('value'), blob: name }]);
  } finally {
    await h.close();
  }
});

test('a download that finds its object gone keeps a row that names newer bytes', async () => {
  const h = await harness();
  try {
    const archive = bytes('archive');
    const name = await blobName(archive);
    assert.equal((await h.store(bytes('A'), bytes('value'), archive)).status, 200);
    const { object } = (await h.db
      .prepare('SELECT object FROM blobs')
      .first<{ object: string }>())!;
    // New bytes arrive for the name while the row of the old object is being removed.
    assert.equal((await h.store(bytes('B'), bytes('value'), archive)).status, 200);
    const charged = async () =>
      (await h.db
        .prepare("SELECT charged_bytes FROM scopes WHERE scope_id = 'test'")
        .first<{ charged_bytes: number }>())!.charged_bytes;
    const values = 2 * bytes('value').length;
    await dropBlob(h.db, 'test', name, object);
    const kept = await h.db.prepare('SELECT object FROM blobs').first<{ object: string }>();
    assert.ok(kept && kept.object !== object);
    assert.deepEqual(await download(h, name), archive);
    // The newer bytes stay charged.
    assert.equal(await charged(), values + archive.length);
    // The row of the object it was asked about goes, and its bytes are uncharged.
    await dropBlob(h.db, 'test', name, kept.object);
    assert.equal(await h.db.prepare('SELECT object FROM blobs').first(), null);
    assert.equal(await charged(), values);
  } finally {
    await h.close();
  }
});

test('a store shares a blob by name until two days before R2 deletes its object', async () => {
  const h = await harness();
  try {
    const archive = bytes('archive');
    const name = await blobName(archive);
    const day = 86400;
    assert.equal((await h.store(bytes('A'), bytes('value'), archive)).status, 200);
    const aged = (days: number, seconds = 0) =>
      h.db
        .prepare('UPDATE blobs SET stored_at = unixepoch() - ?')
        .bind(days * day + seconds)
        .run();
    let stores = 0;
    const share = async () => {
      const response = await h.store(bytes(`shared-${stores++}`), bytes('value'), undefined, {
        blobName: name,
      });
      await response.arrayBuffer();
      return response.status;
    };
    // R2 deletes a namespace's objects at 90 days. A blob of 88 days or more is no longer shared.
    assert.equal(objectAge(7 * day), 90 * day);
    await aged(87);
    assert.equal(await share(), 200);
    await aged(88, -60);
    assert.equal(await share(), 200);
    await aged(88, 60);
    assert.equal(await share(), 404);
    // Its download is served for as long as R2 holds the object.
    assert.deepEqual(await download(h, name), archive);
    // A store that carries the bytes makes the blob new.
    assert.equal((await h.store(bytes('B'), bytes('value'), archive)).status, 200);
    assert.equal(await share(), 200);

    // A retention of 80 days keeps an entry for 120 days after its recorded use. The namespace's
    // objects stay two days past that, and a blob is shared for the 120 days.
    await h.db
      .prepare("UPDATE scopes SET retention_seconds = ? WHERE scope_id = 'test'")
      .bind(80 * day)
      .run();
    assert.equal(objectAge(80 * day), 122 * day);
    await aged(120, -60);
    assert.equal(await share(), 200);
    await aged(120, 60);
    assert.equal(await share(), 404);
    // Up to a retention of 58 days, entries exist for 87 days at most and the 90 days hold.
    assert.equal(objectAge(58 * day), 90 * day);
    assert.equal(objectAge(59 * day), 90.5 * day);
  } finally {
    await h.close();
  }
});

test('a failed R2 PUT is a 503 that leaves no entry and no waiting blob: a small store deletes what it wrote, and Cron removes what a store that reserved or an upload wrote', async () => {
  const h = await harness();
  try {
    const archive = bytes('old archive');
    assert.equal(
      (await h.store(bytes('A'), bytes('old'), archive, { blobName: 'archive' })).status,
      200,
    );
    const blobs = async () =>
      (await h.db.prepare('SELECT name, object, size FROM blobs').all()).results;
    const held = await blobs();
    const original = await bindings(h);
    const uploads: UploadRow[] = [];
    let charged = 3 + archive.length;
    // The old value and blob.
    let kept = 2;
    // Each write sends 4 bytes. A small store and a store that reserves send them as a new value
    // of `A`, and an upload sends them for the name that the namespace holds.
    // - `rejected` is a PUT that R2 fails before it read a byte.
    // - `midway` is a PUT that fails after it read the body's first chunk, as when the body ends
    //   early: the Worker can't tell the two apart.
    // - `refused` is a PUT that R2 answers with null, after it read the bytes.
    // - `short` is a PUT that R2 answers with an object a byte shorter than the request stated.
    //   It is the one failure here that leaves an object.
    const sent = new Uint8Array(4).fill(1);
    for (const failure of ['rejected', 'midway', 'refused', 'short'] as const)
      for (const write of ['small', 'reserved', 'upload'] as const) {
        const what = `${failure}, ${write}`;
        // The bytes of the body that R2 read.
        let read = 0;
        const bucket = replaced(original.ARTIFACTS, {
          put: async (key: string, value: ReadableStream<Uint8Array>) => {
            if (failure === 'rejected') throw new Error('Injected PUT failure');
            const chunks: Uint8Array[] = [];
            for await (const chunk of value) {
              read += chunk.length;
              if (failure === 'midway') throw new Error('Injected PUT failure');
              chunks.push(chunk);
            }
            if (failure === 'refused') return null;
            return original.ARTIFACTS.put(key, Buffer.concat(chunks).subarray(0, -1));
          },
        });
        const env = { ...original, ARTIFACTS: bucket };
        await assert.rejects(
          write === 'upload'
            ? run(h, env, uploading('archive', sent))
            : run(h, env, storing(bytes('A'), sent, 'archive'), {
                limits: { ...defaults, unreserved: write === 'small' ? defaults.unreserved : 1 },
              }),
          { status: 503, code: 'unavailable' },
          what,
        );
        assert.equal(read, failure === 'rejected' ? 0 : sent.length, what);

        // The key keeps its one entry, and the name its old bytes.
        assert.deepEqual(
          await entriesOf(h, bytes('A')),
          [{ value: bytes('old'), blob: 'archive' }],
          what,
        );
        assert.deepEqual(await blobs(), held);
        assert.deepEqual(await download(h, 'archive'), archive);
        // A store that reserved and an upload keep their length charged. Each row stays until
        // Cron removes it, with its lease ended: the store published nothing, and no store takes
        // the bytes of an upload whose lease has ended. The short object stays with its row.
        // A small store has no row, and deleted the object it wrote.
        if (write !== 'small') {
          charged += sent.length;
          uploads.push({
            published: 0,
            named: write === 'upload' ? 1 : 0,
            charged_bytes: sent.length,
            ended: 1,
          });
          if (failure === 'short') kept++;
        }
        assert.equal((await objects(h)).length, kept, what);
        assert.deepEqual(
          await uploadRows(h),
          [...uploads].sort((a, b) => a.named - b.named),
          what,
        );
        assert.equal(
          await state(h),
          `entries=1 blobs=1 uploads=${uploads.length} garbage=0 charged=${charged}`,
        );
      }
    assert.equal(uploads.length, 8);
    assert.equal(kept, 4);

    // Inside the grace period Cron leaves the uploads. After it, Cron removes them with their
    // objects.
    await h.cron();
    assert.equal((await counts(h)).uploads, 8);
    await h.db.prepare('UPDATE uploads SET lease_until = 0').run();
    await h.cron();
    assert.equal(
      await state(h),
      `entries=1 blobs=1 uploads=0 garbage=0 charged=${3 + archive.length}`,
    );
    assert.equal((await objects(h)).length, 2);
    assert.deepEqual(await entriesOf(h, bytes('A')), [{ value: bytes('old'), blob: 'archive' }]);
    assert.deepEqual(await download(h, 'archive'), archive);
  } finally {
    await h.close();
  }
});

test('a failed R2 delete keeps the garbage rows, and the next run deletes their objects', async () => {
  const h = await harness();
  try {
    await h.db.prepare("UPDATE scopes SET entries_per_key = 1 WHERE scope_id = 'test'").run();
    assert.equal((await h.store(bytes('A'), bytes('old'), bytes('blob'))).status, 200);
    assert.equal((await h.store(bytes('A'), bytes('new'))).status, 200);
    // The old entry left with its blob. Their two objects wait in `garbage`, no longer charged.
    const dropped = 'entries=1 blobs=0 uploads=0 garbage=2 charged=3';
    assert.equal(await state(h), dropped);
    assert.equal((await objects(h)).length, 3);
    await h.db.prepare('UPDATE garbage SET delete_after = 0').run();

    const original = await bindings(h);
    await cleanup({
      ...original,
      ARTIFACTS: replaced(original.ARTIFACTS, {
        delete: async () => {
          throw new Error('Injected deletion failure');
        },
      }),
    });
    assert.equal(await state(h), dropped);
    assert.equal((await objects(h)).length, 3);

    await cleanup(original);
    assert.equal(await state(h), 'entries=1 blobs=0 uploads=0 garbage=0 charged=3');
    const [value] = await objects(h);
    assert.deepEqual(await h.db.prepare('SELECT value_object FROM entries').first(), {
      value_object: value,
    });
    assert.deepEqual(await entriesOf(h, bytes('A')), [{ value: bytes('new'), blob: null }]);
  } finally {
    await h.close();
  }
});

test('cleanup leaves objects inside their grace period, an upload until 600 seconds after its lease, and an entry until 600 seconds after it ended', async () => {
  const h = await harness();
  try {
    await h.db.prepare("UPDATE scopes SET entries_per_key = 1 WHERE scope_id = 'test'").run();
    assert.equal((await h.store(bytes('A'), bytes('old'), bytes('blob'))).status, 200);
    const old = await objects(h);
    assert.equal((await h.store(bytes('A'), bytes('new'))).status, 200);
    // A fetch or a download that selected the old objects just before the store can still read
    // them for 600 seconds.
    const grace = await h.db
      .prepare('SELECT min(delete_after) - unixepoch() AS least, count(*) AS n FROM garbage')
      .first<{ least: number; n: number }>();
    assert.equal(grace!.n, 2);
    assert.ok(grace!.least > 590 && grace!.least <= 600, `grace of ${grace!.least} seconds`);
    await h.cron();
    assert.equal((await counts(h)).garbage, 2);
    for (const object of old) assert.ok(await h.bucket.head(object), object);
    await h.db.prepare('UPDATE garbage SET delete_after = unixepoch() + 30').run();
    await h.cron();
    assert.equal((await counts(h)).garbage, 2);
    await h.db.prepare('UPDATE garbage SET delete_after = unixepoch()').run();
    await h.cron();
    assert.equal((await counts(h)).garbage, 0);
    for (const object of old) assert.equal(await h.bucket.head(object), null, object);

    // An upload in flight stays, and so does one whose lease ended less than 600 seconds ago.
    const upload = await reserve(h.db, await getScope(h.db, 'test'), writer(), 100);
    await h.bucket.put(upload.value_object, 'value');
    for (const lease of ['unixepoch() + 60', 'unixepoch()', 'unixepoch() - 570']) {
      await h.db.prepare(`UPDATE uploads SET lease_until = ${lease}`).run();
      await h.cron();
      assert.equal(await state(h), 'entries=1 blobs=0 uploads=1 garbage=0 charged=103');
      assert.ok(await h.bucket.head(upload.value_object), lease);
    }
    await h.db.prepare('UPDATE uploads SET lease_until = unixepoch() - 600').run();
    await h.cron();
    assert.equal(await state(h), 'entries=1 blobs=0 uploads=0 garbage=0 charged=3');
    assert.equal(await h.bucket.head(upload.value_object), null);

    // An entry is live for a retention and a half after its recorded use, 10 and a half days. It
    // stays for 600 seconds more: a fetch that selected it just before can still read its value.
    const [value] = await objects(h);
    const kept = '(7 * 86400 + 7 * 43200)';
    for (const age of [`${kept} - 30`, kept, `${kept} + 570`]) {
      await h.db.prepare(`UPDATE entries SET used_at = unixepoch() - (${age})`).run();
      await h.cron();
      assert.equal(await state(h), 'entries=1 blobs=0 uploads=0 garbage=0 charged=3', age);
      assert.ok(await h.bucket.head(value!), age);
    }
    // Then the run deletes the value object and the row, and queues nothing.
    await h.db.prepare(`UPDATE entries SET used_at = unixepoch() - (${kept} + 600)`).run();
    await h.cron();
    assert.equal(await state(h), 'entries=0 blobs=0 uploads=0 garbage=0 charged=0');
    assert.deepEqual(await objects(h), []);
  } finally {
    await h.close();
  }
});

test('a store that arrives while cleanup deletes the old object of its blob name keeps its entry and its blob', async () => {
  const h = await harness();
  try {
    const archive = bytes('archive');
    const name = await blobName(archive);
    assert.equal((await h.store(bytes('A'), bytes('old'), archive)).status, 200);
    const old = await objects(h);
    // The entry expires. Cron removes it with its value object, and the object of its blob passes
    // its grace period.
    await h.db.prepare('UPDATE entries SET used_at = 0').run();
    await h.cron();
    assert.equal(await state(h), 'entries=0 blobs=0 uploads=0 garbage=1 charged=0');
    await h.db.prepare('UPDATE garbage SET delete_after = 0').run();
    const original = await bindings(h);
    await cleanup({
      ...original,
      ARTIFACTS: replaced(original.ARTIFACTS, {
        delete: async (keys: string[]) => {
          // The same key gets a new entry, and the same name new bytes, under objects of their own.
          assert.equal((await h.store(bytes('A'), bytes('new'), archive)).status, 200);
          await original.ARTIFACTS.delete(keys);
        },
      }),
    });
    assert.deepEqual(await entriesOf(h, bytes('A')), [{ value: bytes('new'), blob: name }]);
    assert.deepEqual(await download(h, name), archive);
    const kept = await objects(h);
    assert.equal(kept.length, 2);
    for (const object of old) assert.ok(!kept.includes(object), object);
    assert.equal(
      await state(h),
      `entries=1 blobs=1 uploads=0 garbage=0 charged=${3 + archive.length}`,
    );
  } finally {
    await h.close();
  }
});

test('a key that gets its first entry anew while cleanup deletes the expired one keeps the new entry', async () => {
  const h = await harness();
  try {
    // The namespace takes one entry.
    await h.db.prepare("UPDATE scopes SET entry_limit = 1 WHERE scope_id = 'test'").run();
    assert.equal((await h.store(bytes('A'), bytes('old'))).status, 200);
    const old = await objectOf(h, bytes('A'));
    await h.db.prepare('UPDATE entries SET used_at = 0').run();
    const original = await bindings(h);
    // What the first R2 delete names, and the stores that ran before it.
    const raced: unknown[] = [];
    await cleanup({
      ...original,
      ARTIFACTS: replaced(original.ARTIFACTS, {
        delete: async (keys: string[]) => {
          // Cleanup selected the expired entry and has not deleted its row yet. A store of another
          // key drops that entry, and a store of the same key numbers its entry as the first again.
          if (!raced.length)
            raced.push(
              keys,
              (await h.store(bytes('B'), bytes('other'))).status,
              (await h.store(bytes('A'), bytes('new'))).status,
            );
          await original.ARTIFACTS.delete(keys);
        },
      }),
    });
    assert.deepEqual(raced, [[old], 200, 200]);
    // The row that cleanup selected is gone, and the row in its place names another object.
    assert.deepEqual(await h.db.prepare('SELECT seq FROM entries').first(), { seq: 1 });
    assert.deepEqual(await entriesOf(h, bytes('A')), [{ value: bytes('new'), blob: null }]);
    assert.ok(await h.bucket.head(await objectOf(h, bytes('A'))));
    assert.equal(await state(h), 'entries=1 blobs=0 uploads=0 garbage=2 charged=3');
    assert.equal(await objectsDeleted(h), 0);
  } finally {
    await h.close();
  }
});

test('a Cron run shares its batch among the namespaces that have entries to remove', async () => {
  const h = await harness();
  try {
    const env = { ...(await bindings(h)), GC_BATCH_SIZE: '16' };
    // Entries last used 11 days ago, past the 10 and a half days they exist: 40 in one namespace,
    // 5 in another.
    await fill(h, 'test', 'gone', 40, 1, null, 11 * 86400);
    await fill(h, 'other', 'gone', 5, 1, null, 11 * 86400);
    const left = async () => {
      const { results } = await h.db
        .prepare('SELECT scope_id, count(*) AS entries FROM entries GROUP BY scope_id')
        .all<{ scope_id: string; entries: number }>();
      return Object.fromEntries(results.map((row) => [row.scope_id, row.entries]));
    };
    // The namespaces take turns, an entry each: the 5 of one, and 11 of the other's 40. A run
    // that filled its batch from one namespace would leave the other's rows and objects for as
    // long as the first has a backlog, four days after a purge of 20,000 entries.
    await cleanup(env);
    assert.deepEqual(await left(), { test: 29 });
    // A namespace alone gets the whole batch.
    await cleanup(env);
    assert.deepEqual(await left(), { test: 13 });
    await cleanup(env);
    assert.deepEqual(await left(), {});
  } finally {
    await h.close();
  }
});

test('a failure in one cleanup step does not stop the other two', async () => {
  const h = await harness();
  try {
    const original = await bindings(h);
    const due = 'v2_/test/due/value';
    // The value object of the round's expired entry.
    let expired = '';
    const failingDelete = (fails: (keys: string[]) => boolean) =>
      replaced(original.ARTIFACTS, {
        delete: async (keys: string[]) => {
          if (fails(keys)) throw new Error('Injected deletion failure');
          await original.ARTIFACTS.delete(keys);
        },
      });
    const failingSelect = (table: string) =>
      failingStatements(original.INDEX, (sql) =>
        new RegExp(`^SELECT .* FROM ${table}`, 's').test(sql),
      );
    // The rows each step works on: expired entries, abandoned uploads, and objects past their
    // grace period.
    const remaining = () =>
      h.db
        .prepare(`SELECT (SELECT count(*) FROM entries) AS entries, (SELECT count(*) FROM uploads) AS uploads,
          (SELECT count(*) FROM garbage WHERE delete_after = 0) AS due`)
        .first();
    // Each step fails in D1 or in R2, and leaves its own rows for the next run. `value` tells
    // whether the expired entry's value object is still there.
    for (const [step, failing, left, value] of [
      [
        'expiry, in D1 before the objects',
        {
          INDEX: failingStatements(original.INDEX, (sql) => sql.startsWith('WITH RECURSIVE turns')),
        },
        { entries: 1, uploads: 0, due: 0 },
        true,
      ],
      [
        'expiry, in R2',
        { ARTIFACTS: failingDelete((keys) => keys.includes(expired)) },
        { entries: 1, uploads: 0, due: 0 },
        true,
      ],
      [
        'expiry, in D1 after the objects',
        {
          INDEX: failingStatements(original.INDEX, (sql) => sql.startsWith('DELETE FROM entries')),
        },
        { entries: 1, uploads: 0, due: 0 },
        false,
      ],
      [
        'uploads, in D1',
        { INDEX: failingSelect('uploads') },
        { entries: 0, uploads: 1, due: 0 },
        false,
      ],
      [
        'uploads, in R2',
        { ARTIFACTS: failingDelete((keys) => keys.some((key) => key.endsWith('/blob'))) },
        { entries: 0, uploads: 1, due: 0 },
        false,
      ],
      [
        'objects, in D1',
        { INDEX: failingSelect('garbage') },
        { entries: 0, uploads: 0, due: 1 },
        false,
      ],
      [
        'objects, in R2',
        { ARTIFACTS: failingDelete((keys) => keys.includes(due)) },
        { entries: 0, uploads: 0, due: 1 },
        false,
      ],
    ] as const) {
      // An expired entry, an abandoned upload, and an object past its grace period.
      await addEntry(h, 'test', 'expired', 1, 11 * 86400);
      expired = await objectOf(h, bytes('expired'));
      const upload = await reserve(h.db, await getScope(h.db, 'test'), writer(), 100);
      await h.db.prepare('UPDATE uploads SET lease_until = 0').run();
      await h.db
        .prepare('INSERT INTO garbage (delete_after, object) VALUES (0, ?)')
        .bind(due)
        .run();
      for (const object of [expired, upload.value_object, due]) await h.bucket.put(object, 'value');

      await cleanup({ ...original, ...failing });
      assert.deepEqual(await remaining(), left, step);
      assert.equal(Boolean(await h.bucket.head(expired)), value, step);
      assert.equal(await objectsDeleted(h), 0, step);
      // The next run does what the failed step left. The expired entry's value object went with
      // its row at the latest, so nothing waits in `garbage`.
      await cleanup(original);
      assert.equal(await state(h), 'entries=0 blobs=0 uploads=0 garbage=0 charged=0', step);
      assert.deepEqual(await objects(h), [], step);
      assert.equal(await objectsDeleted(h), 0, step);
    }
  } finally {
    await h.close();
  }
});

test('a failed R2 delete keeps the rows of expired entries, and the next run removes them with their value objects', async () => {
  const h = await harness();
  try {
    assert.equal((await h.store(bytes('A'), bytes('old'), bytes('blob'))).status, 200);
    assert.equal((await h.store(bytes('B'), bytes('kept'))).status, 200);
    const blob = await h.db.prepare('SELECT object FROM blobs').first<{ object: string }>();
    const kept = await objectOf(h, bytes('B'));
    await h.db.prepare("UPDATE entries SET used_at = 0 WHERE key = CAST('A' AS BLOB)").run();
    const before = 'entries=2 blobs=1 uploads=0 garbage=0 charged=11';
    assert.equal(await state(h), before);

    const original = await bindings(h);
    await cleanup({
      ...original,
      ARTIFACTS: replaced(original.ARTIFACTS, {
        delete: async () => {
          throw new Error('Injected deletion failure');
        },
      }),
    });
    // The run deleted no object, so it removed no row.
    assert.equal(await state(h), before);
    assert.equal((await objects(h)).length, 3);
    assert.equal(await objectsDeleted(h), 0);

    await cleanup(original);
    // The value object went in the run that removed the row. The blob's object waits in
    // `garbage`.
    assert.equal(await state(h), 'entries=1 blobs=0 uploads=0 garbage=1 charged=4');
    assert.deepEqual(await h.db.prepare('SELECT object FROM garbage').first(), blob);
    assert.deepEqual(await objects(h), [blob!.object, kept].sort());
    assert.equal(await objectsDeleted(h), 0);
    assert.deepEqual(await entriesOf(h, bytes('B')), [{ value: bytes('kept'), blob: null }]);
  } finally {
    await h.close();
  }
});

test('a Cron run that D1 stops after the value objects are gone leaves hidden rows and its switch off, and the next run removes the rows', async () => {
  const h = await harness();
  try {
    assert.equal((await h.store(bytes('A'), bytes('old'), bytes('blob'))).status, 200);
    const value = await objectOf(h, bytes('A'));
    const blob = await h.db.prepare('SELECT object FROM blobs').first<{ object: string }>();
    await h.db.prepare('UPDATE entries SET used_at = 0').run();
    // D1 refuses the deletion of the row, inside the run's transaction.
    await h.db
      .prepare(`CREATE TRIGGER refuse_expiry BEFORE DELETE ON entries
        BEGIN SELECT RAISE(ABORT, 'Injected D1 failure'); END`)
      .run();
    await h.cron();
    assert.equal(await state(h), 'entries=1 blobs=1 uploads=0 garbage=0 charged=7');
    assert.deepEqual(await objects(h), [blob!.object]);
    // The transaction rolled back as a whole, the switch included: an entry that a store drops
    // from now on still queues its value object.
    assert.equal(await objectsDeleted(h), 0);
    // The row is expired, so no fetch looks for the object.
    assert.equal(await entriesOf(h, bytes('A')), null);

    await h.db.prepare('DROP TRIGGER refuse_expiry').run();
    await h.cron();
    assert.equal(await state(h), 'entries=0 blobs=0 uploads=0 garbage=1 charged=0');
    assert.deepEqual(await h.db.prepare('SELECT object FROM garbage').first(), blob);
    assert.equal(await h.bucket.head(value), null);
    assert.equal(await objectsDeleted(h), 0);
  } finally {
    await h.close();
  }
});

test('a cleanup run logs what it removed and the D1 rows it read and wrote', async () => {
  const h = await harness();
  try {
    const original = await bindings(h);
    // An expired entry, an abandoned upload, and an object past its grace period.
    await addEntry(h, 'test', 'expired', 1, 11 * 86400);
    await reserve(h.db, await getScope(h.db, 'test'), writer(), 100);
    await h.db.prepare('UPDATE uploads SET lease_until = 0').run();
    await h.db.prepare("INSERT INTO garbage (delete_after, object) VALUES (0, 'due')").run();
    // The summary line of a run, and what the run counted itself.
    const run = async () => {
      const lines: unknown[] = [];
      const log = console.log;
      console.log = (line: unknown) => lines.push(line);
      const stats = new Observations();
      try {
        await cleanup(original, stats);
      } finally {
        console.log = log;
      }
      const summaries = lines
        .filter((line) => typeof line === 'string' && line.startsWith('{'))
        .map((line) => JSON.parse(line as string))
        .filter((line) => line.operation === 'cleanup');
      assert.equal(summaries.length, 1);
      return { summary: summaries[0], stats };
    };
    const first = await run();
    assert.deepEqual(first.summary, {
      operation: 'cleanup',
      expired: 1,
      uploads: 1,
      objects: 1,
      d1_rows_read: first.stats.d1_rows_read,
      d1_rows_written: first.stats.d1_rows_written,
    });
    assert.ok(first.summary.d1_rows_read > 0);
    // The entry, the upload and the object each leave with a written row at least.
    assert.ok(first.summary.d1_rows_written >= 3);
    // A run that finds nothing writes no row.
    const idle = await run();
    assert.deepEqual(idle.summary, {
      operation: 'cleanup',
      expired: 0,
      uploads: 0,
      objects: 0,
      d1_rows_read: idle.stats.d1_rows_read,
      d1_rows_written: 0,
    });
  } finally {
    await h.close();
  }
});

test('a cleanup run of the paid batch size removes 256 expired entries, and deletes their value objects first', async () => {
  const h = await harness();
  try {
    const original = await bindings(h);
    // 300 entries that expired long ago, and one in use.
    await h.db
      .prepare(`WITH RECURSIVE numbers(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM numbers WHERE i < 300)
        INSERT INTO entries (scope_id, key, seq, value_object, value_size, blob, used_at)
        SELECT 'test', CAST(printf('expired-%03d', i) AS BLOB), 1, 'v2_/test/' || i || '/value', 10, NULL, 0
        FROM numbers`)
      .run();
    await recount(h.db);
    await addEntry(h, 'test', 'used', 1);
    // The objects each R2 delete names, and the rows that were there when it ran.
    const deleted: string[][] = [];
    const rows: number[] = [];
    const env = {
      ...original,
      GC_BATCH_SIZE: '256',
      ARTIFACTS: replaced(original.ARTIFACTS, {
        delete: async (keys: string[]) => {
          rows.push((await counts(h)).entries);
          deleted.push(keys);
          await original.ARTIFACTS.delete(keys);
        },
      }),
    };
    await cleanup(env);
    assert.equal(await state(h), 'entries=45 blobs=0 uploads=0 garbage=0 charged=441');
    assert.equal(deleted.length, 1);
    assert.equal(new Set(deleted[0]).size, 256);
    await cleanup(env);
    assert.equal(await state(h), 'entries=1 blobs=0 uploads=0 garbage=0 charged=1');
    assert.equal(new Set(deleted.flat()).size, 300);
    // Each run deleted its objects while all its rows were still there.
    assert.deepEqual(rows, [301, 45]);
    assert.deepEqual(await keysOf(h), ['used']);
    assert.equal(await objectsDeleted(h), 0);
  } finally {
    await h.close();
  }
});

test('a cleanup run expires and removes at most GC_BATCH_SIZE rows, and deletes at most 1000 objects', async () => {
  const h = await harness();
  try {
    const original = await bindings(h);
    const scope = await getScope(h.db, 'test');
    // 5 expired entries and 5 abandoned uploads, and an entry in use that stays.
    for (let i = 0; i < 5; i++) await addEntry(h, 'test', `expired-${i}`, 1, 11 * 86400);
    await addEntry(h, 'test', 'used', 1);
    for (let i = 0; i < 5; i++) await reserve(h.db, scope, writer(), 100);
    await h.db.prepare('UPDATE uploads SET lease_until = 0').run();
    const left = async () => {
      const { entries, uploads } = await counts(h);
      return [entries, uploads];
    };
    const small = { ...original, GC_BATCH_SIZE: '2' };
    await cleanup(small);
    assert.deepEqual(await left(), [4, 3]);
    await cleanup(small);
    assert.deepEqual(await left(), [2, 1]);
    await cleanup(small);
    assert.deepEqual(await left(), [1, 0]);
    assert.deepEqual(await keysOf(h), ['used']);

    // The deployed size, 16 in this harness.
    for (let i = 0; i < 18; i++) await reserve(h.db, scope, writer(), 100);
    await h.db.prepare('UPDATE uploads SET lease_until = 0').run();
    await h.cron();
    assert.deepEqual(await left(), [1, 2]);
    assert.equal((await counts(h)).charged, 201);
    await h.cron();
    assert.deepEqual(await left(), [1, 0]);
    assert.equal((await counts(h)).charged, 1);

    // 1001 objects past their grace period: a run deletes the 1000 that waited longest.
    await h.db.prepare('DELETE FROM garbage').run();
    await h.db
      .prepare(`WITH RECURSIVE numbers(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM numbers WHERE i < 1001)
        INSERT INTO garbage (delete_after, object) SELECT i, 'v2_/test/' || i || '/value' FROM numbers`)
      .run();
    await h.cron();
    assert.deepEqual((await h.db.prepare('SELECT delete_after FROM garbage').all()).results, [
      { delete_after: 1001 },
    ]);
    await h.cron();
    assert.equal((await counts(h)).garbage, 0);

    for (const size of ['0', '257', '1.5', '', 'many'])
      await assert.rejects(
        cleanup({ ...original, GC_BATCH_SIZE: size }),
        /Invalid GC batch size/,
        size,
      );
  } finally {
    await h.close();
  }
});

test('a store or an upload without a stated length is refused with 411 before it reads a row or writes an object', async () => {
  const h = await harness({ log: true });
  try {
    for (const send of [
      () => h.store(bytes('A'), bytes('value'), undefined, { unsized: true }),
      () => h.upload('archive', bytes('archive'), { unsized: true }),
    ]) {
      const refused = await send();
      assert.equal(refused.status, 411);
      assert.equal(await refused.text(), 'Length required');
      // The request's headers say that it can't succeed, so it ends before its first query.
      const line = await h.logged(refused);
      assert.deepEqual(
        [line['outcome'], line['d1_queries'], line['r2_operations'], line['request_bytes']],
        ['length_required', 0, 0, 0],
      );
    }
    assert.equal(await state(h), 'entries=0 blobs=0 uploads=0 garbage=0 charged=0');
    assert.deepEqual(await objects(h), []);
  } finally {
    await h.close();
  }
});

// A connection of its own to the Worker, for a write whose body a test sends in parts, or stops
// short of the length that its head states: `fetch` sends a body whole, and refuses to send one of
// another length. `end` ends the sending side and waits for the connection to close. It returns
// the Worker's answer, or null when the connection closed without one: its status, its text, and
// its headers, which `logged` reads the request's ID from.
interface Answer {
  status: number;
  text: string;
  headers: { get(name: string): string | null };
}
async function connection(h: Harness, line: string, token: string, headers: string[]) {
  const address = await h.mf.ready;
  const socket = connect(Number(address.port), address.hostname);
  let answer = '';
  const closed = new Promise<Answer | null>((resolve) => {
    socket.on('data', (data) => (answer += data.toString('latin1')));
    // A connection that fails closes too.
    socket.on('error', () => {});
    socket.on('close', () => {
      const match = /^HTTP\/1\.1 (\d{3}) [^\r]*\r\n([\s\S]*?)\r\n\r\n([\s\S]*)$/.exec(answer);
      if (!match) return resolve(null);
      const stated = new Headers(
        match[2]!.split('\r\n').map((header): [string, string] => {
          const colon = header.indexOf(':');
          return [header.slice(0, colon), header.slice(colon + 1).trim()];
        }),
      );
      resolve({ status: Number(match[1]), text: match[3]!, headers: stated });
    });
  });
  socket.write(
    [
      `${line} HTTP/1.1`,
      'Host: cache.example.com',
      'Connection: close',
      `Authorization: Bearer ${token}`,
      'Content-Type: application/octet-stream',
      `VP-Remote-Cache-Protocol: ${protocol['VP-Remote-Cache-Protocol']}`,
      ...headers,
      '',
      '',
    ].join('\r\n'),
  );
  return {
    send: (body: Uint8Array) => void socket.write(body),
    end: () => {
      socket.end();
      return closed;
    },
  };
}

test('a write whose body ends before the length it states is a 503 that leaves no object: a store adds no entry, and a write that reserved ends its lease', async () => {
  // A deployment whose stores reserve over 64 KiB.
  const h = await harness({ limits: { unreserved: UNRESERVED } });
  try {
    const token = await h.token();
    // The answer to a write that states `length` bytes and sends `body`.
    const answer = async (
      line: string,
      length: number,
      body: Uint8Array,
      headers: string[] = [],
    ) => {
      const write = await connection(h, line, token, [`Content-Length: ${length}`, ...headers]);
      write.send(body);
      const answered = await write.end();
      return answered && { status: answered.status, text: answered.text };
    };
    const key = `${KEY_HEADER}: ${Buffer.from('A').toString('base64url')}`;
    // R2 fails the write of a body that ends early. The Worker can't tell that from a failure of
    // R2 itself, and answers both the same.
    const refused = { status: 503, text: 'Service unavailable (unavailable)' };
    for (const [what, cut] of [
      ['an upload', () => answer('PUT /projects/test/blob/archive', 100, bytes('archive'))],
      ['an upload without a byte', () => answer('PUT /projects/test/blob/archive', 100, bytes(''))],
      ['a small store', () => answer('POST /projects/test/store', 100, bytes('value'), [key])],
      [
        'a store that reserves',
        () => answer('POST /projects/test/store', STATED, bytes('value'), [key]),
      ],
    ] as const) {
      assert.deepEqual(await cut(), refused, what);
      // R2 keeps no object of a write that ends before its stated length.
      assert.deepEqual(await objects(h), [], what);
      assert.equal(await entriesOf(h, bytes('A')), null, what);
    }
    // Each write that reserved ends its lease after its response. Its row keeps the stated length
    // charged until Cron removes it, and no store takes the bytes of an upload whose lease has
    // ended. The small store left no row.
    await eventually(
      async () => (await uploadRows(h)).every((row) => row.ended === 1),
      'the leases to end',
    );
    assert.deepEqual(await uploadRows(h), [
      { published: 0, named: 1, charged_bytes: 100, ended: 1 },
      { published: 0, named: 1, charged_bytes: 100, ended: 1 },
      { published: 0, named: 0, charged_bytes: STATED, ended: 1 },
    ]);
    assert.equal(await state(h), `entries=0 blobs=0 uploads=3 garbage=0 charged=${200 + STATED}`);
    assert.equal(
      await statusOf(h.store(bytes('A'), bytes('value'), undefined, { blobName: 'archive' })),
      404,
    );
    await h.db.prepare('UPDATE uploads SET lease_until = 0').run();
    await h.cron();
    assert.equal(await state(h), 'entries=0 blobs=0 uploads=0 garbage=0 charged=0');

    // The same writes are taken once their whole bodies arrive.
    const taken = [
      await answer('PUT /projects/test/blob/archive', 7, bytes('archive')),
      await answer('POST /projects/test/store', 5, bytes('value'), [
        key,
        `${BLOB_HEADER}: archive`,
      ]),
    ];
    assert.deepEqual(
      taken.map((answered) => answered?.status),
      [200, 200],
    );
    assert.deepEqual(await entriesOf(h, bytes('A')), [{ value: bytes('value'), blob: 'archive' }]);
    assert.deepEqual(await download(h, 'archive'), bytes('archive'));
  } finally {
    await h.close();
  }
});

test('a write cancelled while its body arrives is a 503 that publishes nothing: an upload and a store that reserved keep the stated length reserved for Cron, and a small store leaves nothing', async () => {
  const h = await harness();
  try {
    const env = await bindings(h);
    // A body whose first bytes arrive, and whose client goes away before the rest: the request is
    // cancelled, and the runtime fails its body.
    const cut = (cancelled: AbortController, length: number): Arriving => {
      let pulls = 0;
      return {
        length,
        source: {
          pull(stream) {
            if (pulls++ === 0) return stream.enqueue(bytes('the first bytes'));
            cancelled.abort();
            stream.error(new Error('The client went away'));
          },
        },
      };
    };
    // The limits of a deployment whose stores reserve over 64 KiB. An upload reserves under any
    // limits.
    const limits = { ...defaults, unreserved: UNRESERVED };
    for (const [what, request, reserved] of [
      ['an upload', (body: Arriving) => uploading('archive', body), STATED],
      ['a store that reserves', (body: Arriving) => storing(bytes('A'), body), STATED],
      ['a small store', (body: Arriving) => storing(bytes('A'), body), 0],
    ] as const) {
      const cancelled = new AbortController();
      const after: Promise<unknown>[] = [];
      await assert.rejects(
        run(h, env, request(cut(cancelled, reserved || 1024)), {
          limits,
          signal: cancelled.signal,
          after,
        }),
        { status: 503, code: 'deadline' },
        what,
      );
      // One piece of work is left for after the response. A write that reserved ends its lease,
      // and keeps the stated length charged until Cron removes its row. A small store has no row:
      // it deletes its value once the write to R2 has settled.
      assert.equal(after.length, 1, what);
      await Promise.all(after);
      assert.deepEqual(
        await uploadRows(h),
        reserved
          ? [
              {
                published: 0,
                named: what === 'an upload' ? 1 : 0,
                charged_bytes: reserved,
                ended: 1,
              },
            ]
          : [],
        what,
      );
      assert.equal(
        await state(h),
        `entries=0 blobs=0 uploads=${reserved ? 1 : 0} garbage=0 charged=${reserved}`,
        what,
      );
      // The write to R2 stopped with the request, and R2 keeps nothing of it.
      assert.deepEqual(await objects(h), [], what);
      assert.equal(await entriesOf(h, bytes('A')), null, what);

      await h.db.prepare('UPDATE uploads SET lease_until = 0').run();
      await h.cron();
      assert.equal(await state(h), 'entries=0 blobs=0 uploads=0 garbage=0 charged=0', what);
    }
  } finally {
    await h.close();
  }
});

test('a disabled namespace or deployment, a policy change, or an expired token or lease stops a pending publication', async () => {
  const h = await harness();
  try {
    const entry = { key: bytes('A'), valueSize: 3, blob: null, waiting: null };
    const changes = [
      "UPDATE scopes SET enabled = 0 WHERE scope_id = 'test'",
      "UPDATE scopes SET writes_enabled = 0 WHERE scope_id = 'test'",
      'UPDATE deployment SET enabled = 0',
      'UPDATE deployment SET writes_enabled = 0',
      // Each of these changes the namespace's policy version.
      "UPDATE scopes SET pull_requests = 1 WHERE scope_id = 'test'",
      "UPDATE scopes SET retention_seconds = retention_seconds + 1 WHERE scope_id = 'test'",
      "UPDATE scopes SET byte_limit = byte_limit - 1 WHERE scope_id = 'test'",
      "UPDATE scopes SET entry_limit = entry_limit - 1 WHERE scope_id = 'test'",
      "UPDATE scopes SET policy_version = policy_version + 1 WHERE scope_id = 'test'",
      // The token expires, or the lease ends, while the store uploads.
      'UPDATE uploads SET token_exp = unixepoch()',
      'UPDATE uploads SET lease_until = unixepoch()',
    ];
    for (const sql of changes) {
      const upload = await reserve(h.db, await getScope(h.db, 'test'), writer(), 100);
      await h.db.prepare(sql).run();
      const row = () =>
        h.db.prepare('SELECT * FROM uploads WHERE upload_id = ?').bind(upload.upload_id).first();
      const before = await row();
      assert.ok(before, sql);
      await assert.rejects(
        publish(h.db, upload, entry),
        { status: 503, code: 'publication_guard' },
        sql,
      );
      // A refused publication changes nothing: the upload stays as it was.
      assert.deepEqual(await row(), before, sql);
      await h.db.prepare('UPDATE scopes SET enabled = 1, writes_enabled = 1').run();
      await h.db.prepare('UPDATE deployment SET enabled = 1, writes_enabled = 1').run();
    }
    // Every upload is still there and still charged, and none added an entry.
    assert.equal(
      await state(h),
      `entries=0 blobs=0 uploads=${changes.length} garbage=0 charged=${100 * changes.length}`,
    );

    // A change to another namespace stops nothing.
    const upload = await reserve(h.db, await getScope(h.db, 'test'), writer(), 100);
    await h.db.prepare("UPDATE scopes SET writes_enabled = 0 WHERE scope_id = 'other'").run();
    await publish(h.db, upload, entry);
    assert.deepEqual(await keysOf(h), ['A']);
    assert.equal((await counts(h)).charged, 100 * changes.length + 3);

    // A blob of 0 bytes is one the namespace holds: a store that shares it is refused for the
    // policy, and gets no `404`.
    const scope = await getScope(h.db, 'test');
    const empty = await reserve(h.db, scope, writer(), 0, undefined, 'empty');
    const named = { ...entry, blob: 'empty', waiting: empty.upload_id };
    await publish(h.db, unreserved(scope, writer()), named);
    const stale = { ...scope, policy_version: scope.policy_version - 1 };
    await assert.rejects(publish(h.db, unreserved(stale, writer()), { ...named, waiting: null }), {
      status: 503,
      code: 'publication_guard',
    });
  } finally {
    await h.close();
  }
});

test('a reservation is refused when the policy changed after the request read it, or its token expired', async () => {
  const h = await harness();
  try {
    const refused = { status: 503, code: 'unavailable' };
    // The request read the namespace's policy, which then changed.
    const stale = await getScope(h.db, 'test');
    await h.db.prepare("UPDATE scopes SET pull_requests = 1 WHERE scope_id = 'test'").run();
    await assert.rejects(reserve(h.db, stale, writer(), 100), refused);
    const scope = await getScope(h.db, 'test');
    await assert.rejects(
      reserve(h.db, scope, { exp: Math.floor(Date.now() / 1000) - 1 }, 100),
      refused,
    );
    // The deployment stops writes, which changes no namespace's policy version.
    await h.db.prepare('UPDATE deployment SET writes_enabled = 0').run();
    await assert.rejects(reserve(h.db, scope, writer(), 100), refused);
    await h.db.prepare('UPDATE deployment SET writes_enabled = 1, enabled = 0').run();
    await assert.rejects(reserve(h.db, scope, writer(), 100), refused);
    assert.equal(await state(h), 'entries=0 blobs=0 uploads=0 garbage=0 charged=0');

    await h.db.prepare('UPDATE deployment SET enabled = 1').run();
    await reserve(h.db, scope, writer(), 100);
    assert.equal(await state(h), 'entries=0 blobs=0 uploads=1 garbage=0 charged=100');
  } finally {
    await h.close();
  }
});

test('a store whose namespace stops writes while its value arrives publishes nothing, and Cron removes what it wrote and the bytes that waited for it', async () => {
  const h = await harness();
  try {
    const original = await bindings(h);
    const stopping = {
      ...original,
      ARTIFACTS: replaced(original.ARTIFACTS, {
        put: async (key: string, value: ReadableStream<Uint8Array>) => {
          await h.db.prepare("UPDATE scopes SET writes_enabled = 0 WHERE scope_id = 'test'").run();
          return original.ARTIFACTS.put(key, value);
        },
      }),
    };
    // The store reserves, in a deployment whose stores do over 64 KiB, and writes its value
    // before publication is refused.
    const reserving = { limits: { ...defaults, unreserved: UNRESERVED } };
    const value = new Uint8Array(STATED).fill(1);
    await assert.rejects(run(h, stopping, storing(bytes('A'), value), reserving), {
      status: 503,
      code: 'publication_guard',
    });
    assert.equal(await state(h), `entries=0 blobs=0 uploads=1 garbage=0 charged=${value.length}`);
    assert.equal((await h.fetch(bytes('A'))).status, 404);
    const upload = await h.db
      .prepare('SELECT value_object FROM uploads')
      .first<{ value_object: string }>();
    assert.deepEqual(await objects(h), [upload!.value_object]);

    await h.db.prepare('UPDATE uploads SET lease_until = 0').run();
    await h.cron();
    assert.equal(await state(h), 'entries=0 blobs=0 uploads=0 garbage=0 charged=0');
    assert.deepEqual(await objects(h), []);

    // The same store, of an entry whose blob waits under its name. The switch changes the
    // namespace's policy, and bytes wait only under the policy their upload reserved under. So the
    // publication finds no bytes for the name, and that is its answer.
    await h.db.prepare("UPDATE scopes SET writes_enabled = 1 WHERE scope_id = 'test'").run();
    const archive = bytes('archive');
    assert.equal(await statusOf(h.upload('archive', archive)), 200);
    await assert.rejects(run(h, stopping, storing(bytes('A'), value, 'archive'), reserving), {
      status: 404,
      code: 'blob_missing',
    });
    // The store's row and the upload's both stay, with what they reserve.
    assert.equal(
      await state(h),
      `entries=0 blobs=0 uploads=2 garbage=0 charged=${value.length + archive.length}`,
    );
    assert.equal((await h.fetch(bytes('A'))).status, 404);
    assert.equal((await h.blob('archive')).status, 404);
    const rows = await h.db
      .prepare('SELECT blob, value_object, blob_object FROM uploads ORDER BY blob IS NULL')
      .all<{ blob: string | null; value_object: string; blob_object: string }>();
    const [waited, failed] = rows.results;
    assert.deepEqual([waited!.blob, failed!.blob], ['archive', null]);
    assert.deepEqual(await objects(h), [waited!.blob_object, failed!.value_object].sort());

    await h.db.prepare('UPDATE uploads SET lease_until = 0').run();
    await h.cron();
    assert.equal(await state(h), 'entries=0 blobs=0 uploads=0 garbage=0 charged=0');
    assert.deepEqual(await objects(h), []);
  } finally {
    await h.close();
  }
});

// What the request log says of a store or an upload that the Worker answered: its status, its
// outcome, the D1 rows it wrote, its D1 queries and its R2 operations.
async function logOf(
  h: Harness,
  answer: Promise<{
    status: number;
    arrayBuffer(): Promise<unknown>;
    headers: { get(name: string): string | null };
  }>,
) {
  const response = await answer;
  await response.arrayBuffer();
  const line = await h.logged(response);
  return [
    response.status,
    line['outcome'],
    line['d1_rows_written'],
    line['d1_queries'],
    line['r2_operations'],
  ];
}
// A store of `key` that names the blob `name` and sends no bytes for it, and what the log says.
const naming = (h: Harness, key: string, name: string) =>
  logOf(h, h.store(bytes(key), bytes('value'), undefined, { blobName: name }));

test('an upload whose namespace changes its policy, stops writes or is purged while its bytes arrive answers 200, and no store takes its bytes: Cron removes them after the lease and the grace period', async () => {
  const h = await harness({ log: true });
  try {
    const original = await bindings(h);
    const archive = bytes('archive');
    const changes = [
      // The bytes take as long as the lease. The table holds this one upload then.
      'UPDATE uploads SET lease_until = unixepoch()',
      // The namespace's policy changes.
      "UPDATE scopes SET pull_requests = 1 WHERE scope_id = 'test'",
      "UPDATE scopes SET policy_version = policy_version + 1 WHERE scope_id = 'test'",
      // The namespace stops writes or is disabled, and is back when the store comes.
      "UPDATE scopes SET writes_enabled = 0 WHERE scope_id = 'test'",
      "UPDATE scopes SET enabled = 0 WHERE scope_id = 'test'",
      // A purge, by its marker alone.
      "UPDATE scopes SET purged_at = max(unixepoch(), purged_at + 1) WHERE scope_id = 'test'",
    ];
    // An upload of `content` under `name`. `sql` runs once R2 holds the bytes. The upload runs no
    // statement after that, so nothing refuses it.
    const uploaded = (name: string, content: Uint8Array, sql: string) =>
      run(
        h,
        {
          ...original,
          ARTIFACTS: replaced(original.ARTIFACTS, {
            put: async (key: string, value: ReadableStream<Uint8Array>) => {
              const object = await original.ARTIFACTS.put(key, value);
              await h.db.prepare(sql).run();
              return object;
            },
          }),
        },
        uploading(name, content),
      );
    for (const sql of changes) {
      assert.equal((await uploaded('archive', archive, sql)).status, 200, sql);
      await h.db
        .prepare("UPDATE scopes SET enabled = 1, writes_enabled = 1 WHERE scope_id = 'test'")
        .run();
      // The namespace lists none of these uploads to a store that names the blob. The store asks
      // R2 for no object, and ends after the query that read the namespace's row.
      assert.deepEqual((await getScope(h.db, 'test', undefined, 'archive')).blob_waiting, [], sql);
      assert.deepEqual(await naming(h, 'A', 'archive'), [404, 'blob_missing', 0, 1, 0], sql);
      assert.equal(await statusOf(h.blob('archive')), 404, sql);
    }
    // Each upload keeps its row, with its name and its length reserved, and the row names the
    // object that R2 holds. The leases run on, but for the one that the first change ended.
    assert.deepEqual(
      (await uploadRows(h)).sort((a, b) => b.ended - a.ended),
      changes.map((_, i) => ({
        published: 0,
        named: 1,
        charged_bytes: archive.length,
        ended: i === 0 ? 1 : 0,
      })),
    );
    assert.equal(
      await state(h),
      `entries=0 blobs=0 uploads=${changes.length} garbage=0 charged=${archive.length * changes.length}`,
    );
    const left = await h.db
      .prepare('SELECT blob_object FROM uploads ORDER BY blob_object')
      .all<{ blob_object: string }>();
    assert.deepEqual(
      await objects(h),
      left.results.map((row) => row.blob_object),
    );

    // Under a name that the namespace holds, the store shares the held bytes: one R2 operation,
    // the `put` of its value.
    const held = bytes('held bytes');
    assert.equal(
      await statusOf(h.store(bytes('H'), bytes('value'), held, { blobName: 'held' })),
      200,
    );
    assert.equal(
      (await uploaded('held', bytes('bytes that no store takes'), changes[2]!)).status,
      200,
    );
    assert.deepEqual(await naming(h, 'B', 'held'), [200, 'stored', 4, 5, 1]);
    assert.deepEqual(await download(h, 'held'), held);
    assert.deepEqual(await entriesOf(h, bytes('B')), [{ value: bytes('value'), blob: 'held' }]);
    assert.equal((await counts(h)).garbage, 0);

    // Cron leaves the uploads while their leases run and for the grace period after them, and
    // then removes each row with its object.
    const waiting = await objects(h);
    assert.equal(waiting.length, changes.length + 4);
    await h.cron();
    assert.deepEqual(await objects(h), waiting);
    assert.equal((await counts(h)).uploads, changes.length + 1);
    await h.db.prepare('UPDATE uploads SET lease_until = unixepoch() - 600').run();
    await h.cron();
    assert.equal(
      await state(h),
      `entries=2 blobs=1 uploads=0 garbage=0 charged=${5 + held.length + 5}`,
    );
    assert.equal((await objects(h)).length, 3);
    assert.deepEqual(await download(h, 'held'), held);
  } finally {
    await h.close();
  }
});

test('an upload writes one row when it reserves, with its name and its length, and its lease runs from there: it does not start over when the bytes arrive', async () => {
  const h = await harness({ log: true });
  try {
    const original = await bindings(h);
    const archive = bytes('archive');
    interface Row {
      upload_id: string;
      blob: string | null;
      blob_size: number | null;
      charged_bytes: number;
      blob_object: string;
      lease_until: number;
      lease: number;
    }
    const rows = async () =>
      (await h.db.prepare('SELECT *, lease_until - unixepoch() AS lease FROM uploads').all<Row>())
        .results;
    // The row and the namespace's list while R2 has yet to take the bytes. They take five minutes
    // to arrive.
    let during: Row[] = [];
    let listed: unknown;
    const slow = replaced(original.ARTIFACTS, {
      put: async (key: string, value: ReadableStream<Uint8Array>) => {
        during = await rows();
        listed = (await getScope(h.db, 'test', undefined, 'archive')).blob_waiting;
        await h.db.prepare('UPDATE uploads SET lease_until = lease_until - 300').run();
        return original.ARTIFACTS.put(key, value);
      },
    });
    assert.equal(
      (await run(h, { ...original, ARTIFACTS: slow }, uploading('archive', archive))).status,
      200,
    );
    // The row exists before R2 has a byte. It names the blob and reserves its length, and its
    // lease is 15 minutes long.
    assert.equal(during.length, 1);
    const { lease, ...reserved } = during[0]!;
    assert.deepEqual(
      [reserved.blob, reserved.blob_size, reserved.charged_bytes],
      ['archive', archive.length, archive.length],
    );
    assert.ok(lease > 890 && lease <= 900, `lease of ${lease} seconds`);
    // The namespace lists the upload from then on, whether or not R2 holds its object.
    assert.deepEqual(listed, [
      { upload_id: reserved.upload_id, size: archive.length, object: reserved.blob_object },
    ]);
    // The upload ran no statement once R2 held the bytes: the row is the one it reserved, and
    // the five minutes are gone from its lease.
    const now = await rows();
    assert.equal(now.length, 1);
    const { lease: left, ...after } = now[0]!;
    assert.deepEqual(after, { ...reserved, lease_until: reserved.lease_until - 300 });
    assert.ok(left > 585 && left <= 600, `lease of ${left} seconds`);

    // The same through the Worker: one written row, and one R2 operation.
    assert.deepEqual(await logOf(h, h.upload('second', archive)), [200, 'uploaded', 1, 3, 1]);
    // The list is of one name in one namespace.
    assert.deepEqual((await getScope(h.db, 'test', undefined, 'third')).blob_waiting, []);
    assert.deepEqual((await getScope(h.db, 'other', undefined, 'archive')).blob_waiting, []);
    // A read of the row that names no blob looks for none.
    const plain = await getScope(h.db, 'test');
    assert.deepEqual([plain.blob_waiting, plain.blob_held], [[], null]);

    // A store takes the bytes in what is left of the lease. It asks R2 for the upload's object,
    // and puts its value: two R2 operations.
    assert.deepEqual(await naming(h, 'A', 'archive'), [200, 'stored', 6, 8, 2]);
    assert.deepEqual(await download(h, 'archive'), archive);
    assert.deepEqual(
      await h.db.prepare("SELECT object, size FROM blobs WHERE name = 'archive'").first(),
      { object: reserved.blob_object, size: archive.length },
    );
    assert.equal(await state(h), 'entries=1 blobs=1 uploads=1 garbage=0 charged=19');
  } finally {
    await h.close();
  }
});

test('a store that names a blob whose only upload is still on its way gets 404 and writes nothing, and takes the bytes once R2 holds them at the reserved length', async () => {
  const h = await harness({ log: true });
  try {
    const archive = bytes('archive');
    const name = await blobName(archive);
    // An upload that reserved, and whose bytes R2 doesn't hold yet.
    const arriving = await reserve(
      h.db,
      await getScope(h.db, 'test'),
      writer(),
      archive.length,
      undefined,
      name,
    );
    assert.deepEqual((await getScope(h.db, 'test', undefined, name)).blob_waiting, [
      { upload_id: arriving.upload_id, size: archive.length, object: arriving.blob_object },
    ]);
    const reserving = 'entries=0 blobs=0 uploads=1 garbage=0 charged=7';
    // The store asks R2 for the upload's object, which is its one R2 operation: it writes no
    // value and no row.
    assert.deepEqual(await naming(h, 'A', name), [404, 'blob_missing', 0, 1, 1]);
    assert.deepEqual(await objects(h), []);
    assert.equal(await state(h), reserving);
    assert.equal(await entriesOf(h, bytes('A')), null);
    // An object of another length than the upload reserved is none of its bytes.
    await h.bucket.put(arriving.blob_object, archive.subarray(1));
    assert.deepEqual(await naming(h, 'A', name), [404, 'blob_missing', 0, 1, 1]);
    assert.deepEqual(await objects(h), [arriving.blob_object]);
    assert.equal(await state(h), reserving);
    // R2 holds the bytes: the same store takes them, with the `put` of its value.
    await h.bucket.put(arriving.blob_object, archive);
    assert.deepEqual(await naming(h, 'A', name), [200, 'stored', 6, 8, 2]);
    assert.deepEqual(await entriesOf(h, bytes('A')), [{ value: bytes('value'), blob: name }]);
    assert.deepEqual(await download(h, name), archive);
    assert.equal(await state(h), 'entries=1 blobs=1 uploads=0 garbage=0 charged=12');

    // A store looks at the 32 newest uploads of a name, and no further: with 33 on their way, it
    // asks R2 32 times.
    const many: Scope['blob_waiting'] = [];
    for (let size = 42; size >= 10; size--) {
      const upload = await reserve(
        h.db,
        await getScope(h.db, 'test'),
        writer(),
        size,
        undefined,
        'many',
      );
      // The one that reserved last comes first.
      many.unshift({ upload_id: upload.upload_id, size, object: upload.blob_object });
    }
    assert.deepEqual(
      (await getScope(h.db, 'test', undefined, 'many')).blob_waiting,
      many.slice(0, 32),
    );
    assert.deepEqual(await naming(h, 'B', 'many'), [404, 'blob_missing', 0, 1, 32]);
    // The bytes of the tenth have arrived: a store takes them beside nine newer uploads on their
    // way, for ten questions to R2 and the `put` of its value.
    await h.bucket.put(many[9]!.object, new Uint8Array(many[9]!.size));
    const [status, outcome, , , operations] = await naming(h, 'B', 'many');
    assert.deepEqual([status, outcome, operations], [200, 'stored', 11]);
    assert.deepEqual(await download(h, 'many'), new Uint8Array(many[9]!.size));
  } finally {
    await h.close();
  }
});

test('a store takes the newest upload whose bytes R2 holds and passes over a newer one that is still on its way, which keeps its lease: the next store takes the newer bytes once they have arrived', async () => {
  const h = await harness({ log: true });
  try {
    const [older, newer] = [bytes('older bytes'), bytes('the newer bytes')];
    const blob = () =>
      h.db.prepare("SELECT object, size FROM blobs WHERE name = 'archive'").first();
    assert.equal(await statusOf(h.upload('archive', older)), 200);
    const first = (await h.db
      .prepare('SELECT upload_id, blob_object FROM uploads')
      .first<{ upload_id: string; blob_object: string }>())!;
    // A second upload of the name has reserved, and its last byte has yet to arrive.
    const arriving = await connection(h, 'PUT /projects/test/blob/archive', await h.token(), [
      `Content-Length: ${newer.length}`,
    ]);
    arriving.send(newer.subarray(0, -1));
    await eventually(async () => (await counts(h)).uploads === 2, 'the second upload to reserve');
    const second = (await h.db
      .prepare('SELECT upload_id, blob_object FROM uploads WHERE upload_id <> ?')
      .bind(first.upload_id)
      .first<{ upload_id: string; blob_object: string }>())!;
    // The namespace lists both, the newer first.
    assert.deepEqual((await getScope(h.db, 'test', undefined, 'archive')).blob_waiting, [
      { upload_id: second.upload_id, size: newer.length, object: second.blob_object },
      { upload_id: first.upload_id, size: older.length, object: first.blob_object },
    ]);
    // The store asks R2 for each in that order, and takes the first whose object exists: three
    // R2 operations with the `put` of its value. It writes the six rows of a store that takes a
    // name's only upload, since it ends no lease.
    assert.deepEqual(await naming(h, 'A', 'archive'), [200, 'stored', 6, 8, 3]);
    assert.deepEqual(await download(h, 'archive'), older);
    assert.deepEqual(await blob(), { object: first.blob_object, size: older.length });
    // The newer upload keeps its row, its reservation and its lease.
    assert.deepEqual(await uploadRows(h), [
      { published: 0, named: 1, charged_bytes: newer.length, ended: 0 },
    ]);
    assert.equal(
      await state(h),
      `entries=1 blobs=1 uploads=1 garbage=0 charged=${5 + older.length + newer.length}`,
    );
    // Its last byte arrives, and the upload answers 200.
    arriving.send(newer.subarray(-1));
    assert.equal((await arriving.end())?.status, 200);
    // The next store that names the blob takes the newer bytes: the name moves to the newer
    // upload's object, and the older object goes to `garbage`, which is the seventh written row.
    assert.deepEqual(await naming(h, 'B', 'archive'), [200, 'stored', 7, 8, 2]);
    assert.deepEqual(await download(h, 'archive'), newer);
    assert.deepEqual(await blob(), { object: second.blob_object, size: newer.length });
    assert.deepEqual((await h.db.prepare('SELECT object FROM garbage').all()).results, [
      { object: first.blob_object },
    ]);
    // No upload is left, and the name is charged for the newer bytes alone.
    assert.equal(
      await state(h),
      `entries=2 blobs=1 uploads=0 garbage=1 charged=${10 + newer.length}`,
    );
    for (const key of ['A', 'B'])
      assert.deepEqual(await entriesOf(h, bytes(key)), [
        { value: bytes('value'), blob: 'archive' },
      ]);
    // Cron deletes the older object once its time in `garbage` is over.
    await h.db.prepare('UPDATE garbage SET delete_after = 0').run();
    await h.cron();
    assert.equal(await h.bucket.head(first.blob_object), null);
    assert.equal(
      await state(h),
      `entries=2 blobs=1 uploads=0 garbage=0 charged=${10 + newer.length}`,
    );
    assert.equal((await objects(h)).length, 3);
    assert.deepEqual(await download(h, 'archive'), newer);
  } finally {
    await h.close();
  }
});

test('a publication ends the leases of the uploads of its blob that reserved before the one it takes, and of none that reserved later, whatever the clock said', async () => {
  const h = await harness();
  try {
    const archive = bytes('archive');
    // An upload whose bytes arrive, among four whose bytes R2 doesn't hold: two of its name that
    // reserved before it, one that reserved after it, and one of another name.
    const reserved = async (name: string) =>
      reserve(h.db, await getScope(h.db, 'test'), writer(), 20, undefined, name);
    const other = await reserved('other');
    const before = await reserved('archive');
    const same = await reserved('archive');
    assert.equal(await statusOf(h.upload('archive', archive)), 200);
    const after = await reserved('archive');
    // Their leases end in another order than they reserved: one within the second of the upload
    // that the store takes, and two a minute off, as after a clock that stepped back.
    const { lease_until: taken } = (await h.db
      .prepare('SELECT lease_until FROM uploads WHERE charged_bytes = ?')
      .bind(archive.length)
      .first<{ lease_until: number }>())!;
    for (const [upload, seconds] of [
      [before, 60],
      [same, 0],
      [after, -60],
    ] as const)
      await h.db
        .prepare('UPDATE uploads SET lease_until = ?1 WHERE upload_id = ?2')
        .bind(taken + seconds, upload.upload_id)
        .run();
    // The store takes the one upload whose bytes arrived.
    assert.equal(
      await statusOf(h.store(bytes('A'), bytes('value'), undefined, { blobName: 'archive' })),
      200,
    );
    assert.deepEqual(await download(h, 'archive'), archive);
    const ended = await h.db
      .prepare('SELECT upload_id, lease_until <= unixepoch() AS ended FROM uploads')
      .all<{ upload_id: string; ended: number }>();
    assert.deepEqual(Object.fromEntries(ended.results.map((row) => [row.upload_id, row.ended])), {
      [before.upload_id]: 1,
      [same.upload_id]: 1,
      [after.upload_id]: 0,
      [other.upload_id]: 0,
    });
    // The namespace still lists the upload that reserved later, for the store that follows it.
    assert.deepEqual((await getScope(h.db, 'test', undefined, 'archive')).blob_waiting, [
      { upload_id: after.upload_id, size: 20, object: after.blob_object },
    ]);
    // Each row keeps its reservation until Cron removes it.
    assert.equal(await state(h), 'entries=1 blobs=1 uploads=4 garbage=0 charged=92');
  } finally {
    await h.close();
  }
});

test('a lease that ends while a publication runs leaves the entry, its blob, the counters and the upload in agreement', async () => {
  const h = await harness();
  try {
    // The statements of a batch each read the clock. No test can set it, so an hour passes after
    // the statement `after` of a publication by moving every recorded time an hour back.
    const hour = [
      'UPDATE uploads SET lease_until = lease_until - 3600',
      'UPDATE entries SET used_at = used_at - 3600',
      'UPDATE blobs SET stored_at = stored_at - 3600',
    ];
    const passing = (after: number) =>
      ({
        prepare: (sql: string) => h.db.prepare(sql),
        batch: async (statements: D1PreparedStatement[]) => {
          assert.ok(after < statements.length);
          const results = await h.db.batch([
            ...statements.slice(0, after),
            ...hour.map((sql) => h.db.prepare(sql)),
            ...statements.slice(after),
          ]);
          results.splice(after, hour.length);
          return results;
        },
      }) as unknown as D1Database;
    // The publication of a store that takes an upload has seven statements. The name holds nothing
    // at first, and then the blob of the store before.
    for (let after = 1; after < 7; after++)
      for (const size of [7, 9]) {
        const at = `after statement ${after}, ${size} bytes`;
        const name = `blob-${after}`;
        const scope = await getScope(h.db, 'test');
        const taken = await reserve(h.db, scope, writer(), size, undefined, name);
        await publish(passing(after), unreserved(scope, writer()), {
          key: bytes(`${name}-${size}`),
          valueSize: 5,
          blob: name,
          waiting: taken.upload_id,
        });
        assert.deepEqual(
          await h.db.prepare('SELECT object, size FROM blobs WHERE name = ?').bind(name).first(),
          { object: taken.blob_object, size },
          at,
        );
        // The entry's value and the blob are charged, and nothing else.
        const charged = await state(h);
        assert.ok(charged.includes(' uploads=0 '), `${at}: ${charged}`);
        await recount(h.db);
        assert.equal(await state(h), charged, at);
      }
  } finally {
    await h.close();
  }
});

test('a store whose upload lost its lease to newer bytes shares the blob that holds them, and moves no name back', async () => {
  const h = await harness();
  try {
    const add = async (key: string, waiting: string) =>
      publish(h.db, unreserved(await getScope(h.db, 'test'), writer()), {
        key: bytes(key),
        valueSize: 5,
        blob: 'archive',
        waiting,
      });
    const [older, newer] = [
      await reserve(h.db, await getScope(h.db, 'test'), writer(), 7, undefined, 'archive'),
      await reserve(h.db, await getScope(h.db, 'test'), writer(), 9, undefined, 'archive'),
    ];
    // Two stores chose their uploads before either published. The first takes the newer upload,
    // which ends the lease of the older one, and the second had chosen that one.
    await add('A', newer.upload_id);
    await add('B', older.upload_id);
    assert.deepEqual((await h.db.prepare('SELECT name, object, size FROM blobs').all()).results, [
      { name: 'archive', object: newer.blob_object, size: 9 },
    ]);
    assert.deepEqual(await uploadRows(h), [{ published: 0, named: 1, charged_bytes: 7, ended: 1 }]);
    assert.equal(await state(h), 'entries=2 blobs=1 uploads=1 garbage=0 charged=26');
  } finally {
    await h.close();
  }
});

test('a second publication of a store that reserved changes no counter and no row', async () => {
  const h = await harness();
  try {
    // Every row that a publication writes or deletes, and the namespace's counters.
    const everything = async () => ({
      state: await state(h),
      scope: await h.db
        .prepare("SELECT entry_count, charged_bytes FROM scopes WHERE scope_id = 'test'")
        .first(),
      entries: (await h.db.prepare('SELECT * FROM entries ORDER BY key, seq').all()).results,
      blobs: (await h.db.prepare('SELECT * FROM blobs ORDER BY name').all()).results,
      uploads: (await h.db.prepare('SELECT * FROM uploads ORDER BY upload_id').all()).results,
    });
    const reserved = async (bytes: number, blob?: string) =>
      reserve(h.db, await getScope(h.db, 'test'), writer(), bytes, undefined, blob);
    // A store of a value alone.
    const plain = await reserved(100);
    const entry = { key: bytes('A'), valueSize: 100, blob: null, waiting: null };
    await publish(h.db, plain, entry);
    const plainly = await everything();
    assert.equal(plainly.state, 'entries=1 blobs=0 uploads=0 garbage=0 charged=100');
    assert.deepEqual(plainly.scope, { entry_count: 1, charged_bytes: 100 });
    // The publication deleted the store's row, so the second one finds no right to publish.
    await assert.rejects(publish(h.db, plain, entry), { status: 503, code: 'publication_guard' });
    assert.deepEqual(await everything(), plainly);

    // A store that takes the bytes of an upload, beside an upload of the name that reserved
    // before it.
    const other = await reserved(9, 'archive');
    const taken = await reserved(7, 'archive');
    const sharing = await reserved(50);
    const named = { key: bytes('B'), valueSize: 50, blob: 'archive', waiting: taken.upload_id };
    await publish(h.db, sharing, named);
    const withBlob = await everything();
    // The entry, its value and the blob are counted once. The other upload keeps its row, and
    // its lease has ended.
    assert.equal(withBlob.state, 'entries=2 blobs=1 uploads=1 garbage=0 charged=166');
    assert.deepEqual(withBlob.scope, { entry_count: 2, charged_bytes: 157 });
    await assert.rejects(publish(h.db, sharing, named), { status: 503, code: 'publication_guard' });
    assert.deepEqual(await everything(), withBlob);
    // The counters hold what the rows add up to.
    await recount(h.db);
    assert.deepEqual(await everything(), withBlob);
    assert.deepEqual(await uploadRows(h), [{ published: 0, named: 1, charged_bytes: 9, ended: 1 }]);
    assert.equal((withBlob.uploads[0] as { upload_id: string }).upload_id, other.upload_id);
  } finally {
    await h.close();
  }
});

test('a reservation drops the least recently used entries to fit, and fails only when nothing can go', async () => {
  const h = await harness();
  try {
    const reserved = async (bytes: number) =>
      reserve(h.db, await getScope(h.db, 'test'), writer(), bytes);
    await h.db.prepare("UPDATE scopes SET byte_limit = 10 WHERE scope_id = 'test'").run();
    await addEntry(h, 'test', 'oldest', 4, 300);
    await addEntry(h, 'test', 'older', 4, 200);
    await addEntry(h, 'test', 'newest', 2, 100);
    const charged = async () => (await counts(h)).charged;
    assert.equal(await charged(), 10);

    // 3 more bytes take the entry that was used the longest ago, and no other.
    await reserved(3);
    assert.deepEqual(await keysOf(h), ['newest', 'older']);
    assert.equal(await charged(), 9);
    // The dropped entry's value waits in `garbage`.
    assert.equal((await counts(h)).garbage, 1);
    // 5 more take the next one, and what fits takes none.
    await reserved(5);
    assert.deepEqual(await keysOf(h), ['newest']);
    assert.equal(await charged(), 10);
    await h.db.prepare('DELETE FROM uploads WHERE charged_bytes = 3').run();
    await reserved(3);
    assert.deepEqual(await keysOf(h), ['newest']);
    await reserved(1);
    assert.deepEqual(await keysOf(h), []);
    assert.equal(await charged(), 9);

    // Uploads in flight hold 9 of the 10 bytes, and no entry is left to drop.
    await assert.rejects(reserved(2), { status: 503, code: 'capacity' });
    assert.equal(await state(h), 'entries=0 blobs=0 uploads=3 garbage=3 charged=9');
    await reserved(1);
    // A request larger than the namespace's limit can never fit.
    await assert.rejects(reserved(11), { status: 413, code: 'size_limit' });
    assert.equal(await state(h), 'entries=0 blobs=0 uploads=4 garbage=3 charged=10');
  } finally {
    await h.close();
  }
});

test('a reservation that needs more bytes than its first rounds free reads more entries in the next, and drops no entry more than it needs', async () => {
  const h = await harness();
  try {
    // 200 entries of 10 bytes fill the namespace. `entry-001` was used the longest ago.
    await h.db
      .prepare(`WITH RECURSIVE numbers(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM numbers WHERE i < 200)
        INSERT INTO entries (scope_id, key, seq, value_object, value_size, blob, used_at)
        SELECT 'test', CAST(printf('entry-%03d', i) AS BLOB), 1, 'v2_/test/' || i || '/value', 10, NULL,
          unixepoch() - 1000 + i FROM numbers`)
      .run();
    await recount(h.db);
    await h.db.prepare("UPDATE scopes SET byte_limit = 2000 WHERE scope_id = 'test'").run();
    assert.equal(await state(h), 'entries=200 blobs=0 uploads=0 garbage=0 charged=2000');
    // The store needs the bytes of 191 entries. A round reads few entries at first and more each
    // time: the first drops 16, the second 64, and the third reads 256 and drops the 111 that the
    // store still needs.
    await reserve(h.db, await getScope(h.db, 'test'), writer(), 1905);
    assert.deepEqual(
      await keysOf(h),
      Array.from({ length: 9 }, (_, i) => `entry-${192 + i}`),
    );
    assert.equal(await state(h), 'entries=9 blobs=0 uploads=1 garbage=191 charged=1995');
  } finally {
    await h.close();
  }
});

test('a full deployment takes the least recently used entries of the namespace that holds the most', async () => {
  const h = await harness();
  try {
    const reserved = async (bytes: number) =>
      reserve(h.db, await getScope(h.db, 'test'), writer(), bytes);
    await h.db.prepare('UPDATE deployment SET byte_limit = 10').run();
    await addEntry(h, 'other', 'theirs-old', 4, 200);
    await addEntry(h, 'other', 'theirs-new', 3, 100);
    await addEntry(h, 'test', 'mine', 2, 300);

    // `test` is far from its own limit. The deployment is full, and `other` holds the most.
    await reserved(3);
    assert.deepEqual(await keysOf(h, 'other'), ['theirs-new']);
    assert.deepEqual(await keysOf(h, 'test'), ['mine']);
    assert.equal((await counts(h)).charged, 8);

    // A request larger than the deployment's limit can never fit, and drops nothing.
    await assert.rejects(reserved(11), { status: 413, code: 'size_limit' });
    assert.deepEqual(await keysOf(h, 'other'), ['theirs-new']);
    assert.deepEqual(await keysOf(h, 'test'), ['mine']);

    // Uploads in flight fill the deployment, and no namespace holds an entry.
    await h.db.prepare('DELETE FROM entries').run();
    await reserved(7);
    assert.equal((await counts(h)).charged, 10);
    await assert.rejects(reserved(1), { status: 503, code: 'capacity' });
    assert.equal((await counts(h)).uploads, 2);
  } finally {
    await h.close();
  }
});

test('a full deployment takes entries from the namespace that holds the most in entries, whatever its uploads in flight charge', async () => {
  const h = await harness();
  try {
    const reserved = async (bytes: number) =>
      reserve(h.db, await getScope(h.db, 'test'), writer(), bytes);
    await h.db.prepare('UPDATE deployment SET byte_limit = 10').run();
    // `test` is charged the most, all of it for an upload in flight. Only `other` holds an entry.
    await addEntry(h, 'other', 'theirs', 4);
    await reserved(6);
    await reserved(1);
    assert.deepEqual(await keysOf(h, 'other'), []);
    assert.equal(await state(h), 'entries=0 blobs=0 uploads=2 garbage=1 charged=7');

    // Both hold an entry now. `test` is charged 8 bytes, 7 of them for its uploads in flight, so
    // `other` holds the most in entries and gives up its own, though it was used last.
    await addEntry(h, 'test', 'mine', 1, 300);
    await addEntry(h, 'other', 'theirs', 2, 100);
    assert.equal((await counts(h)).charged, 10);
    await reserved(1);
    assert.deepEqual(await keysOf(h, 'test'), ['mine']);
    assert.deepEqual(await keysOf(h, 'other'), []);
    assert.equal(await state(h), 'entries=1 blobs=0 uploads=3 garbage=2 charged=9');
  } finally {
    await h.close();
  }
});

test('a reservation counts the bytes of a blob for the last entry that names it, and for no other', async () => {
  const h = await harness();
  try {
    await h.db.prepare("UPDATE scopes SET byte_limit = 1000 WHERE scope_id = 'test'").run();
    // A blob of 400 bytes, named by 20 entries that were used long ago and by one in use. 40
    // entries without a blob lie between them.
    await h.db
      .prepare(`INSERT INTO blobs (scope_id, name, object, size, stored_at)
        VALUES ('test', 'shared', 'v2_/test/shared/blob', 400, unixepoch())`)
      .run();
    await fill(h, 'test', 'copy', 20, 1, 'shared', 5000);
    await fill(h, 'test', 'plain', 40, 10, null, 1000);
    await fill(h, 'test', 'recent', 1, 1, 'shared', 1);
    assert.equal(await state(h), 'entries=61 blobs=1 uploads=0 garbage=0 charged=821');
    // 300 more bytes need 121 freed. The 20 copies free a byte each, because the blob stays with
    // the entry in use, and 11 of the entries without a blob free the rest. Counting the blob's
    // 400 bytes for each copy would drop one copy a round, free a byte, and refuse the store.
    await reserve(h.db, await getScope(h.db, 'test'), writer(), 300);
    assert.equal(await state(h), 'entries=30 blobs=1 uploads=1 garbage=31 charged=991');
    assert.deepEqual(await keysOf(h), [
      ...Array.from({ length: 29 }, (_, i) => `plain-${String(i + 12).padStart(4, '0')}`),
      'recent-0001',
    ]);
  } finally {
    await h.close();
  }
});

test('a reservation that drops every entry of a blob counts its bytes, and drops no entry more', async () => {
  const h = await harness();
  try {
    await h.db.prepare("UPDATE scopes SET byte_limit = 1000 WHERE scope_id = 'test'").run();
    // A blob of 300 bytes whose 3 entries were all used long ago, and 40 entries without a blob.
    await h.db
      .prepare(`INSERT INTO blobs (scope_id, name, object, size, stored_at)
        VALUES ('test', 'old', 'v2_/test/old/blob', 300, unixepoch())`)
      .run();
    await fill(h, 'test', 'copy', 3, 1, 'old', 5000);
    await fill(h, 'test', 'plain', 40, 10, null, 1000);
    assert.equal(await state(h), 'entries=43 blobs=1 uploads=0 garbage=0 charged=703');
    // 500 more bytes need 203 freed. The three copies free 3 bytes and the blob's 300.
    await reserve(h.db, await getScope(h.db, 'test'), writer(), 500);
    assert.equal(await state(h), 'entries=40 blobs=0 uploads=1 garbage=4 charged=900');
  } finally {
    await h.close();
  }
});

test('the entries a store drops after its publication free no blob that its new entry names', async () => {
  const h = await harness();
  try {
    await h.db.prepare("UPDATE scopes SET byte_limit = 2000 WHERE scope_id = 'test'").run();
    // A blob of 400 bytes, named by 346 entries, and 100 entries without a blob that were used
    // after them. All of them carry times ahead of the clock, as after a clock that stepped back,
    // so the entry that the store adds is the least recently used by its recorded time.
    await h.db
      .prepare(`INSERT INTO blobs (scope_id, name, object, size, stored_at)
        VALUES ('test', 'shared', 'v2_/test/shared/blob', 400, unixepoch())`)
      .run();
    await fill(h, 'test', 'copy', 346, 1, 'shared', -1000);
    await fill(h, 'test', 'plain', 100, 10, null, -5000);
    assert.equal(await state(h), 'entries=446 blobs=1 uploads=0 garbage=0 charged=1746');
    // A small store adds 754 bytes under the blob's name, and takes the namespace 500 bytes past
    // its limit. Its entry stays out of the rounds and still names the blob, so no copy frees
    // the blob's 400 bytes, although none of the entries in the rounds that name it comes after
    // the last copy. Three rounds drop 336 copies. The fourth drops the last 10 and 16 of the
    // other entries: counting the blob for the last copy would end it at the copies, 154 bytes
    // over the limit with no round left.
    const scope = await getScope(h.db, 'test');
    await publish(h.db, unreserved(scope, writer()), {
      key: bytes('new'),
      valueSize: 754,
      blob: 'shared',
      waiting: null,
    });
    assert.equal(await state(h), 'entries=85 blobs=1 uploads=0 garbage=362 charged=1994');
    assert.deepEqual((await keysOf(h)).slice(0, 2), ['new', 'plain-0017']);
  } finally {
    await h.close();
  }
});

test('stores that publish together into a full namespace or a full deployment drop one entry for each of them', async () => {
  const h = await harness();
  try {
    const STORES = 16;
    // `test` holds 60 entries of 10 bytes and `other` 20. Each case fills one limit, and names the
    // namespace that the stores go to. In a full deployment `test` holds the most, so it gives up
    // the entries for the stores of `other`.
    for (const [scope, limit] of [
      ['test', "UPDATE scopes SET entry_limit = 60 WHERE scope_id = 'test'"],
      ['test', "UPDATE scopes SET byte_limit = 600 WHERE scope_id = 'test'"],
      ['other', 'UPDATE deployment SET entry_limit = 80'],
      ['other', 'UPDATE deployment SET byte_limit = 800'],
    ] as const) {
      await h.db.prepare('DELETE FROM entries').run();
      await h.db.prepare('UPDATE scopes SET entry_limit = 1000, byte_limit = 10000').run();
      await h.db.prepare('UPDATE deployment SET entry_limit = 1000, byte_limit = 10000').run();
      await fill(h, 'test', 'old', 60, 10, null, 1000);
      await fill(h, 'other', 'old', 20, 10, null, 1000);
      await h.db.prepare(limit).run();
      const policy = await getScope(h.db, scope);
      const db = together(h.db, STORES);
      const added = Array.from({ length: STORES }, (_, i) => `new-${String(i).padStart(2, '0')}`);
      await Promise.all(
        added.map((key) =>
          publish(db, unreserved(policy, writer()), {
            key: bytes(key),
            valueSize: 10,
            blob: null,
            waiting: null,
          }),
        ),
      );
      // The 16 entries that `test` used the longest ago left, and every new one stayed.
      const kept = Array.from({ length: 44 }, (_, i) => `old-${String(i + 17).padStart(4, '0')}`);
      assert.deepEqual(
        await keysOf(h, 'test'),
        scope === 'test' ? [...added, ...kept] : kept,
        limit,
      );
      assert.equal((await counts(h)).entries, 80, limit);
      assert.equal((await counts(h)).charged, 800, limit);
    }
  } finally {
    await h.close();
  }
});

test('uploads that reserve together in a namespace over a lowered byte limit drop the excess once, and the room of each upload', async () => {
  const h = await harness();
  try {
    // 40 entries of 10 bytes, 10 more than the lowered limit takes. Each of 4 uploads finds the
    // namespace 100 bytes over its limit and needs 10 more.
    await fill(h, 'test', 'old', 40, 10, null, 1000);
    await h.db.prepare("UPDATE scopes SET byte_limit = 300 WHERE scope_id = 'test'").run();
    const policy = await getScope(h.db, 'test');
    const db = together(h.db, 4);
    await Promise.all(
      ['a', 'b', 'c', 'd'].map((name) => reserve(db, policy, writer(), 10, undefined, name)),
    );
    assert.equal(await state(h), 'entries=26 blobs=0 uploads=4 garbage=14 charged=300');
    // An empty blob needs no room of its own. Beside an upload that makes the room for both, it
    // finds nothing left to drop, and reserves.
    await h.db.prepare("UPDATE scopes SET byte_limit = 250 WHERE scope_id = 'test'").run();
    const lowered = await getScope(h.db, 'test');
    const pair = together(h.db, 2);
    await Promise.all([
      reserve(pair, lowered, writer(), 0, undefined, 'e'),
      reserve(pair, lowered, writer(), 0, undefined, 'f'),
    ]);
    assert.equal(await state(h), 'entries=21 blobs=0 uploads=6 garbage=19 charged=250');
  } finally {
    await h.close();
  }
});

test('uploads that reserve together drop no more entries than the same uploads one after another', async () => {
  // Four entries of 100 bytes fill the namespace or the deployment, and four uploads of 10 bytes
  // need 40. One entry makes the room for all of them.
  for (const limit of [
    "UPDATE scopes SET byte_limit = 400 WHERE scope_id = 'test'",
    'UPDATE deployment SET byte_limit = 400',
  ])
    for (const at of ['once', 'a time'] as const) {
      const h = await harness();
      try {
        await fill(h, 'test', 'old', 4, 100, null, 1000);
        await h.db.prepare(limit).run();
        const policy = await getScope(h.db, 'test');
        const names = ['a', 'b', 'c', 'd'];
        const db = at === 'once' ? together(h.db, names.length) : h.db;
        const upload = (name: string) => reserve(db, policy, writer(), 10, undefined, name);
        if (at === 'once') await Promise.all(names.map(upload));
        else for (const name of names) await upload(name);
        assert.equal(
          await state(h),
          'entries=3 blobs=0 uploads=4 garbage=1 charged=340',
          `${limit}, ${at}`,
        );
        assert.deepEqual(await keysOf(h), ['old-0002', 'old-0003', 'old-0004']);
      } finally {
        await h.close();
      }
    }
});

test('more uploads than a write has rounds reserve together in a full namespace, each in the room of one entry', async () => {
  const h = await harness();
  try {
    // 40 entries of 10 bytes fill the namespace, and 32 uploads of 10 bytes arrive at once. An
    // upload that made room and left it for another to take would run out of rounds.
    const UPLOADS = 32;
    await fill(h, 'test', 'old', 40, 10, null, 1000);
    await h.db.prepare("UPDATE scopes SET byte_limit = 400 WHERE scope_id = 'test'").run();
    const policy = await getScope(h.db, 'test');
    const db = together(h.db, UPLOADS);
    await Promise.all(
      Array.from({ length: UPLOADS }, (_, i) =>
        reserve(db, policy, writer(), 10, undefined, `blob-${i}`),
      ),
    );
    assert.equal(await state(h), 'entries=8 blobs=0 uploads=32 garbage=32 charged=400');
  } finally {
    await h.close();
  }
});

test('uploads that reserve together in a full deployment take entries of another namespace only while their own has room', async () => {
  // The deployment is full. `test` has room for one upload of 10 bytes, so the first upload takes an
  // entry of `other`, which holds the most, and every later one takes an entry of `test`.
  for (const uploads of [2, 4, 8])
    for (const at of ['once', 'a time'] as const) {
      const h = await harness();
      try {
        await fill(h, 'test', 'old', uploads, 10, null, 1000);
        await fill(h, 'other', 'old', 40, 10, null, 1000);
        await h.db
          .prepare("UPDATE scopes SET byte_limit = charged_bytes + 10 WHERE scope_id = 'test'")
          .run();
        await h.db
          .prepare('UPDATE deployment SET byte_limit = (SELECT sum(charged_bytes) FROM scopes)')
          .run();
        const policy = await getScope(h.db, 'test');
        const db = at === 'once' ? together(h.db, uploads) : h.db;
        const upload = (_: unknown, i: number) =>
          reserve(db, policy, writer(), 10, undefined, `blob-${i}`);
        if (at === 'once') await Promise.all(Array.from({ length: uploads }, upload));
        else for (let i = 0; i < uploads; i++) await upload(null, i);
        assert.deepEqual(
          [(await keysOf(h)).length, (await keysOf(h, 'other')).length],
          [1, 39],
          `${uploads} uploads, ${at}`,
        );
      } finally {
        await h.close();
      }
    }
});

test('stores that publish together into a full deployment take entries of another namespace only while their own fits its limits', async () => {
  // As above, for stores: `test` has room for one entry of 10 bytes, so the first store takes an entry
  // of `other`, and every later one an old entry of `test`.
  for (const [limit, held, room] of [
    ['byte_limit', 'charged_bytes', 10],
    ['entry_limit', 'entry_count', 1],
  ] as const)
    for (const stores of [2, 8, 16])
      for (const at of ['once', 'a time'] as const) {
        const h = await harness();
        try {
          await fill(h, 'test', 'old', stores, 10, null, 1000);
          await fill(h, 'other', 'old', 40, 10, null, 1000);
          await h.db
            .prepare(`UPDATE scopes SET ${limit} = ${held} + ${room} WHERE scope_id = 'test'`)
            .run();
          await h.db
            .prepare(`UPDATE deployment SET ${limit} = (SELECT sum(${held}) FROM scopes)`)
            .run();
          const policy = await getScope(h.db, 'test');
          const db = at === 'once' ? together(h.db, stores) : h.db;
          const add = (_: unknown, i: number) =>
            publish(db, unreserved(policy, writer()), {
              key: bytes(`new-${i}`),
              valueSize: 10,
              blob: null,
              waiting: null,
            });
          if (at === 'once') await Promise.all(Array.from({ length: stores }, add));
          else for (let i = 0; i < stores; i++) await add(null, i);
          assert.deepEqual(
            [(await keysOf(h)).length, (await keysOf(h, 'other')).length],
            [stores + 1, 39],
            `${limit}, ${stores} stores, ${at}`,
          );
        } finally {
          await h.close();
        }
      }
});

test('an upload reserves in a round or two in a full deployment, whatever takes the room of its namespace meanwhile', async () => {
  // The deployment is full. An upload of 20 bytes comes, and an upload of 10 bytes reserves after
  // each of its tries. With room for 10 bytes in `test`, the entries that `test` drops in the first
  // round make the room of both limits. With room for 20, that round finds the room of `test`
  // taken, and the next one drops them.
  for (const [room, tries] of [
    [10, 2],
    [20, 3],
  ] as const) {
    const h = await harness();
    try {
      await fill(h, 'test', 'old', 20, 10, null, 1000);
      await fill(h, 'other', 'old', 30, 10, null, 1000);
      await h.db
        .prepare(`UPDATE scopes SET byte_limit = charged_bytes + ${room} WHERE scope_id = 'test'`)
        .run();
      await h.db
        .prepare('UPDATE deployment SET byte_limit = (SELECT sum(charged_bytes) FROM scopes)')
        .run();
      const policy = await getScope(h.db, 'test');
      let tried = 0;
      const db = {
        prepare: (sql: string) => h.db.prepare(sql),
        batch: async (statements: D1PreparedStatement[]) => {
          const results = await h.db.batch(statements);
          await reserve(h.db, policy, writer(), 10, undefined, `small-${++tried}`);
          return results;
        },
      } as unknown as D1Database;
      await reserve(db, policy, writer(), 20, undefined, 'large');
      assert.equal(tried, tries, `room for ${room} bytes`);
      const { charged } = await counts(h);
      assert.equal(charged, 500, `room for ${room} bytes`);
    } finally {
      await h.close();
    }
  }
});

test('an upload makes the room of its namespace and of the deployment in one round', async () => {
  // An upload of 20 bytes comes to a namespace with room for 10. The deployment has room for
  // `room` bytes, and an upload of 10 bytes into each namespace of `between` reserves after a try.
  const cases: [room: number, between: string[], tries: number][] = [
    // Alone: the namespace lacks 10 bytes and the deployment 20.
    [0, [], 2],
    // One of `other` takes the deployment's room, and one of `test` then takes the room that the
    // first round made in the namespace.
    [10, ['other', 'test'], 3],
  ];
  for (const [room, between, tries] of cases) {
    const h = await harness();
    try {
      await fill(h, 'test', 'old', 20, 10, null, 1000);
      await fill(h, 'other', 'old', 30, 10, null, 1000);
      await h.db
        .prepare("UPDATE scopes SET byte_limit = charged_bytes + 10 WHERE scope_id = 'test'")
        .run();
      await h.db
        .prepare('UPDATE deployment SET byte_limit = (SELECT sum(charged_bytes) FROM scopes) + ?')
        .bind(room)
        .run();
      const policy = await getScope(h.db, 'test');
      let tried = 0;
      const db = {
        prepare: (sql: string) => h.db.prepare(sql),
        batch: async (statements: D1PreparedStatement[]) => {
          const results = await h.db.batch(statements);
          const by = between[tried++];
          if (by)
            await reserve(h.db, await getScope(h.db, by), writer(), 10, undefined, `b-${tried}`);
          return results;
        },
      } as unknown as D1Database;
      await reserve(db, policy, writer(), 20, undefined, 'large');
      assert.equal(tried, tries, `deployment with room for ${room} bytes`);
    } finally {
      await h.close();
    }
  }
});

test('stores that publish between the rounds of another one leave the deployment within its limit', async () => {
  // `test` holds 40 of 50 bytes, `other` 90, and the deployment is at its limit. A second and a
  // third store of `test` publish right before the first and the third round of the first store.
  // Each time that round leaves the turn to `test`, so the first store runs out of rounds. The
  // other two run theirs after it.
  const h = await harness();
  try {
    await fill(h, 'test', 'old', 4, 10, null, 1000);
    await fill(h, 'other', 'old', 9, 10, null, 1000);
    await h.db.prepare("UPDATE scopes SET byte_limit = 50 WHERE scope_id = 'test'").run();
    await h.db.prepare('UPDATE deployment SET byte_limit = 130').run();
    const policy = await getScope(h.db, 'test');
    // Store an entry, with `before` ahead of each of its rounds.
    const add = (key: string, before: () => Promise<unknown>) => {
      let ready!: () => void;
      const published = new Promise<void>((resolve) => (ready = resolve));
      const db = {
        prepare: (sql: string) => {
          const statement = h.db.prepare(sql);
          if (!sql.startsWith('DELETE FROM entries WHERE (scope_id, key, seq) IN'))
            return statement;
          return {
            bind: (...values: unknown[]) => ({
              all: async () => {
                await before();
                return statement.bind(...values).all();
              },
            }),
          };
        },
        batch: async (statements: D1PreparedStatement[]) => {
          const results = await h.db.batch(statements);
          ready();
          return results;
        },
      } as unknown as D1Database;
      const entry = { key: bytes(key), valueSize: 10, blob: null, waiting: null };
      return { published, done: publish(db, unreserved(policy, writer()), entry) };
    };
    let open!: () => void;
    const gate = new Promise<void>((resolve) => (open = resolve));
    const others: Promise<void>[] = [];
    let rounds = 0;
    const first = add('first', async () => {
      if (++rounds !== 1 && rounds !== 3) return;
      const other = add(`during-${rounds}`, () => gate);
      others.push(other.done);
      await other.published;
    });
    await first.done;
    assert.equal(rounds, 4);
    open();
    await Promise.all(others);
    assert.equal((await counts(h)).charged, 130);
  } finally {
    await h.close();
  }
});

test('a store that finds the deployment full also brings back its own namespace when that one passed a limit meanwhile', async () => {
  // The deployment is full with 20 entries of `test` and 30 of `other`. The operator lowers a limit
  // of `test` once the store has published and read what the namespace holds.
  for (const [limit, held] of [
    ['byte_limit', 'charged_bytes'],
    ['entry_limit', 'entry_count'],
  ] as const)
    for (const full of ['byte_limit', 'entry_limit']) {
      const h = await harness();
      try {
        await fill(h, 'test', 'old', 20, 10, null, 1000);
        await fill(h, 'other', 'old', 30, 10, null, 1000);
        const most = full === 'byte_limit' ? 500 : 50;
        await h.db.prepare(`UPDATE deployment SET ${full} = ${most}`).run();
        const policy = await getScope(h.db, 'test');
        const lowered = limit === 'byte_limit' ? 150 : 15;
        const db = {
          prepare: (sql: string) => h.db.prepare(sql),
          batch: async (statements: D1PreparedStatement[]) => {
            const results = await h.db.batch(statements);
            await h.db
              .prepare(`UPDATE scopes SET ${limit} = ${lowered} WHERE scope_id = 'test'`)
              .run();
            return results;
          },
        } as unknown as D1Database;
        await publish(db, unreserved(policy, writer()), {
          key: bytes('new'),
          valueSize: 10,
          blob: null,
          waiting: null,
        });
        const row = await h.db
          .prepare(`SELECT ${held} AS held FROM scopes WHERE scope_id = 'test'`)
          .first<{ held: number }>();
        assert.equal(row!.held, lowered, `${limit} lowered, ${full} of the deployment`);
        // The entries that left `test` made the deployment's room too.
        assert.equal((await keysOf(h, 'other')).length, 30);
      } finally {
        await h.close();
      }
    }
});

test('a store whose entry alone is over a limit that was lowered meanwhile still makes room in the deployment', async () => {
  // `test` has no other entry to give up, so the turn stays with the namespace that holds the most.
  const h = await harness();
  try {
    await fill(h, 'other', 'old', 30, 10, null, 1000);
    await h.db.prepare('UPDATE deployment SET byte_limit = 300').run();
    const policy = await getScope(h.db, 'test');
    const db = {
      prepare: (sql: string) => h.db.prepare(sql),
      batch: async (statements: D1PreparedStatement[]) => {
        const results = await h.db.batch(statements);
        await h.db.prepare("UPDATE scopes SET byte_limit = 5 WHERE scope_id = 'test'").run();
        return results;
      },
    } as unknown as D1Database;
    await publish(db, unreserved(policy, writer()), {
      key: bytes('new'),
      valueSize: 10,
      blob: null,
      waiting: null,
    });
    assert.deepEqual(await keysOf(h), ['new']);
    assert.equal((await keysOf(h, 'other')).length, 29);
  } finally {
    await h.close();
  }
});

test('an upload that D1 refuses for its policy or its token drops no entry', async () => {
  // Ten entries of 100 bytes fill the deployment, and the upload needs the bytes of three. Each
  // change comes between its first try and the one that would drop them.
  const refusals: [change: string | null, seconds?: number][] = [
    ["UPDATE scopes SET writes_enabled = 0 WHERE scope_id = 'test'"],
    ["UPDATE scopes SET enabled = 0 WHERE scope_id = 'test'"],
    ["UPDATE scopes SET retention_seconds = retention_seconds + 86400 WHERE scope_id = 'test'"],
    ['UPDATE deployment SET writes_enabled = 0'],
    ['UPDATE deployment SET enabled = 0'],
    // A token that expired before the first try, and one that expires after it.
    [null, -10],
    [null, 1],
  ];
  for (const [change, seconds] of refusals)
    for (const holder of ['test', 'other']) {
      const h = await harness();
      try {
        await fill(h, holder, 'old', 10, 100, null, 1000);
        await h.db.prepare('UPDATE deployment SET byte_limit = 1000').run();
        const policy = await getScope(h.db, 'test');
        const now = await h.db.prepare('SELECT unixepoch() AS now').first<{ now: number }>();
        const by = seconds === undefined ? writer() : { exp: now!.now + seconds };
        let tries = 0;
        const db = {
          prepare: (sql: string) => h.db.prepare(sql),
          batch: async (statements: D1PreparedStatement[]) => {
            const results = await h.db.batch(statements);
            if (++tries === 1) {
              if (change) await h.db.prepare(change).run();
              const expired = h.db.prepare('SELECT unixepoch() >= ?1 AS expired').bind(by.exp);
              while (seconds && !(await expired.first<{ expired: number }>())!.expired)
                await pause(50);
            }
            return results;
          },
        } as unknown as D1Database;
        // D1's clock decides about the token. The Worker's can be behind it.
        const clock = Date.now;
        Date.now = () => clock() - 60_000;
        try {
          await assert.rejects(reserve(db, policy, by, 300, undefined, 'blob'), {
            status: 503,
            code: 'unavailable',
          });
        } finally {
          Date.now = clock;
        }
        assert.equal(
          await state(h),
          'entries=10 blobs=0 uploads=0 garbage=0 charged=1000',
          `${change ?? `a token of ${seconds} seconds`}, entries of ${holder}`,
        );
        assert.ok(tries <= 2, `${tries} tries`);
      } finally {
        await h.close();
      }
    }
});

test('a store whose entry no longer fits a byte limit when it publishes is 413 and drops no entry, whether or not it reserves', async () => {
  const archive = new Uint8Array(1000).fill(7);
  // What changes while the store's value arrives. `other` holds an entry of 100 bytes.
  const cases: {
    what: string;
    // The blob that `test` holds under `shared`, and the bytes that wait under the name.
    held?: Uint8Array;
    waits?: Uint8Array;
    value: number;
    // The namespace's byte limit from the start, and the change.
    limit?: number;
    change: string;
    status: number;
  }[] = [
    ...[
      { value: 201, status: 413 },
      { value: 200, status: 200 },
    ].flatMap(({ value, status }) => [
      {
        what: 'the deployment has a lower limit',
        waits: archive,
        value,
        change: 'UPDATE deployment SET byte_limit = 1200',
        status,
      },
      {
        what: 'the deployment has a lower limit, and the store shares a blob',
        held: archive,
        value,
        change: 'UPDATE deployment SET byte_limit = 1200',
        status,
      },
      {
        what: 'the deployment has a lower limit, and the store names no blob',
        value,
        change: 'UPDATE deployment SET byte_limit = 200',
        status,
      },
      {
        what: 'the shorter bytes that waited are gone, and the name holds longer ones',
        held: archive,
        waits: new Uint8Array(50),
        value,
        limit: 1200,
        change: "UPDATE uploads SET lease_until = unixepoch() - 1 WHERE blob = 'shared'",
        status,
      },
    ]),
    {
      // The policy has changed too. No later try fits, so the size is the answer.
      what: 'the namespace has a lower limit, and the store shares a blob',
      held: archive,
      value: 201,
      change: "UPDATE scopes SET byte_limit = 1200 WHERE scope_id = 'test'",
      status: 413,
    },
    {
      // No store takes bytes that waited under the policy before, so the name has none. That
      // answer comes first.
      what: 'the namespace has a lower limit, and nothing but bytes that waited before it',
      waits: archive,
      value: 201,
      change: "UPDATE scopes SET byte_limit = 1200 WHERE scope_id = 'test'",
      status: 404,
    },
    {
      // Longer bytes that the name holds don't count when the store takes shorter ones.
      what: 'the store takes the shorter bytes that wait',
      held: archive,
      waits: new Uint8Array(50),
      value: 201,
      change: 'UPDATE deployment SET byte_limit = 251',
      status: 200,
    },
  ];
  for (const limits of [defaults, { ...defaults, unreserved: 1 }])
    for (const { what, held, waits, value, limit, change, status } of cases) {
      const label = `${what}, a value of ${value} bytes, unreserved ${limits.unreserved}`;
      const h = await harness();
      try {
        const env = await bindings(h);
        await fill(h, 'other', 'old', 1, 100, null, 1000);
        const write = async (request: Request) =>
          assert.equal((await run(h, env, request, { limits })).status, 200, label);
        if (held) {
          await write(uploading('shared', held));
          await write(storing(bytes('old'), new Uint8Array(1), 'shared'));
        }
        if (limit)
          await h.db
            .prepare("UPDATE scopes SET byte_limit = ? WHERE scope_id = 'test'")
            .bind(limit)
            .run();
        if (waits) await write(uploading('shared', waits));
        const before = { counts: await counts(h), objects: await objects(h) };
        const stored = run(
          h,
          {
            ...env,
            ARTIFACTS: replaced(env.ARTIFACTS, {
              put: async (object: string, body: ReadableStream<Uint8Array>) => {
                const written = await env.ARTIFACTS.put(object, body);
                await h.db.prepare(change).run();
                return written;
              },
            }),
          },
          storing(bytes('new'), new Uint8Array(value), waits || held ? 'shared' : undefined),
          { limits },
        );
        if (status === 200) {
          assert.equal((await stored).status, 200, label);
          assert.ok((await keysOf(h)).includes('new'), label);
          // The entry and its blob fit the limits by themselves, and the others left.
          const row = await h.db
            .prepare(`SELECT (SELECT sum(charged_bytes) FROM scopes) <= d.byte_limit
              AND (SELECT charged_bytes <= byte_limit FROM scopes WHERE scope_id = 'test') AS fits
              FROM deployment d`)
            .first<{ fits: number }>();
          assert.equal(row!.fits, 1, label);
          continue;
        }
        const code = status === 413 ? 'size_limit' : 'blob_missing';
        await assert.rejects(stored, { status, code }, label);
        const after = await counts(h);
        assert.deepEqual(
          [after.entries, after.blobs, after.garbage],
          [before.counts.entries, before.counts.blobs, before.counts.garbage],
          label,
        );
        if (limits.unreserved > value) {
          // A store that reserved nothing deletes its value itself.
          assert.deepEqual(await objects(h), before.objects, label);
          assert.deepEqual(after, before.counts, label);
        } else {
          // One that reserved leaves its row, with its lease ended, for Cron to find the value.
          assert.equal((await objects(h)).length, before.objects.length + 1, label);
          const rows = await uploadRows(h);
          assert.equal(rows.length, before.counts.uploads + 1, label);
          assert.ok(
            rows.some((row) => row.charged_bytes === value && row.ended === 1),
            label,
          );
        }
      } finally {
        await h.close();
      }
    }
});

test('a store that chose waiting bytes keeps the blob its name holds when it can no longer take them, whether or not it reserves', async () => {
  const archive = new Uint8Array(1000).fill(7);
  for (const limits of [defaults, { ...defaults, unreserved: 1 }]) {
    const h = await harness();
    try {
      const original = await bindings(h);
      const value = () => new Uint8Array(100);
      const env = (changes: object) => ({
        ...original,
        ARTIFACTS: replaced(original.ARTIFACTS, changes),
      });
      // Two stores name one blob that waits, and the namespace has room for one of them. B finds
      // the bytes in R2, and A takes them before B goes on.
      await h.db.prepare("UPDATE scopes SET byte_limit = 1100 WHERE scope_id = 'test'").run();
      assert.equal((await run(h, original, uploading('shared', archive), { limits })).status, 200);
      const second = await run(
        h,
        env({
          head: async (object: string) => {
            const found = await original.ARTIFACTS.head(object);
            const first = await run(h, original, storing(bytes('A'), value(), 'shared'), {
              limits,
            });
            assert.equal(first.status, 200);
            return found;
          },
        }),
        storing(bytes('B'), value(), 'shared'),
        { limits },
      );
      assert.equal(second.status, 200);
      assert.deepEqual(await keysOf(h), ['B']);
      assert.deepEqual(await download(h, 'shared'), archive);

      // The name holds a blob and newer bytes wait. Their lease ends while the store's value
      // arrives, so the store shares the blob that the name holds.
      await h.db.prepare('UPDATE entries SET used_at = used_at - 100').run();
      await h.db.prepare("UPDATE scopes SET byte_limit = 1200 WHERE scope_id = 'test'").run();
      assert.equal(
        (await run(h, original, uploading('shared', new Uint8Array(50)), { limits })).status,
        200,
      );
      const late = await run(
        h,
        env({
          put: async (object: string, body: ReadableStream<Uint8Array>) => {
            await h.db
              .prepare("UPDATE uploads SET lease_until = unixepoch() - 1 WHERE blob = 'shared'")
              .run();
            return original.ARTIFACTS.put(object, body);
          },
        }),
        storing(bytes('C'), new Uint8Array(150), 'shared'),
        { limits },
      );
      assert.equal(late.status, 200);
      assert.deepEqual(await keysOf(h), ['C']);
      assert.deepEqual(await download(h, 'shared'), archive);
    } finally {
      await h.close();
    }
  }
});

test('an upload that no longer fits beside one that reserved first drops no entry', async () => {
  const h = await harness();
  try {
    // Four entries of 25 bytes fill the namespace. Each upload of 60 bytes fits alone, and the two
    // don't fit together. The one that reserves needs three entries to go, and the other gets
    // `503` whatever leaves.
    await fill(h, 'test', 'old', 4, 25, null, 1000);
    await h.db.prepare("UPDATE scopes SET byte_limit = 100 WHERE scope_id = 'test'").run();
    const policy = await getScope(h.db, 'test');
    const db = together(h.db, 2);
    const results = await Promise.allSettled(
      ['a', 'b'].map((name) => reserve(db, policy, writer(), 60, undefined, name)),
    );
    assert.deepEqual(results.map((result) => result.status).sort(), ['fulfilled', 'rejected']);
    const refused = results.find((result) => result.status === 'rejected')!;
    assert.equal((refused.reason as HttpError).code, 'capacity');
    assert.equal(await state(h), 'entries=1 blobs=0 uploads=1 garbage=3 charged=85');
    assert.deepEqual(await keysOf(h), ['old-0004']);
  } finally {
    await h.close();
  }
});

test('an upload into a full namespace drops no entry when an upload elsewhere took the room of the deployment first', async () => {
  const h = await harness();
  try {
    // `test` holds two entries of 25 bytes and is full. An upload of 45 bytes into it and one of 60
    // into `other` fit the deployment's 100 bytes one at a time. The second to arrive gets `503`
    // whatever leaves: the reservations alone pass the deployment's limit.
    await fill(h, 'test', 'old', 2, 25, null, 1000);
    await h.db.prepare("UPDATE scopes SET byte_limit = 50 WHERE scope_id = 'test'").run();
    await h.db.prepare('UPDATE deployment SET byte_limit = 100').run();
    const policies = [await getScope(h.db, 'other'), await getScope(h.db, 'test')];
    const db = together(h.db, 2);
    const [elsewhere, here] = await Promise.allSettled([
      reserve(db, policies[0]!, writer(), 60, undefined, 'a'),
      reserve(db, policies[1]!, writer(), 45, undefined, 'b'),
    ]);
    assert.deepEqual([elsewhere.status, here.status].sort(), ['fulfilled', 'rejected']);
    // The upload of 60 needs 10 bytes, one entry. The one of 45 needs both.
    assert.equal(
      await state(h),
      elsewhere.status === 'fulfilled'
        ? 'entries=1 blobs=0 uploads=1 garbage=1 charged=85'
        : 'entries=0 blobs=0 uploads=1 garbage=2 charged=45',
    );
  } finally {
    await h.close();
  }
});

test('more uploads than a write has rounds reserve together in a full deployment of many namespaces, each in the room of one entry', async () => {
  const h = await harness();
  try {
    // 40 namespaces of one entry of 10 bytes fill the deployment, and 32 uploads of 10 bytes
    // arrive at once. Each takes the entry of a namespace that the others left one.
    const UPLOADS = 32;
    await h.db
      .prepare(`WITH RECURSIVE numbers(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM numbers WHERE i < 40)
        INSERT INTO scopes (scope_id, endpoint, repository, repository_id, repository_owner_id)
        SELECT 'many-' || i, 'https://cache.example.com/projects/many-' || i, 'owner/repo', '123', '456'
        FROM numbers`)
      .run();
    await h.db
      .prepare(`INSERT INTO entries (scope_id, key, seq, value_object, value_size, used_at)
        SELECT scope_id, CAST('old' AS BLOB), 1, 'v2_/' || scope_id || '/old/value', 10, unixepoch() - 1000
        FROM scopes WHERE scope_id LIKE 'many-%'`)
      .run();
    await recount(h.db);
    await h.db.prepare('UPDATE deployment SET byte_limit = 400').run();
    const policy = await getScope(h.db, 'test');
    const db = together(h.db, UPLOADS);
    await Promise.all(
      Array.from({ length: UPLOADS }, (_, i) =>
        reserve(db, policy, writer(), 10, undefined, `blob-${i}`),
      ),
    );
    assert.equal(await state(h), 'entries=8 blobs=0 uploads=32 garbage=32 charged=400');
  } finally {
    await h.close();
  }
});

test('an upload into a namespace over a lowered entry limit drops the entries whose bytes it needs, and the next store drops the excess', async () => {
  const h = await harness();
  try {
    await fill(h, 'test', 'old', 40, 10, null, 1000);
    await h.db
      .prepare("UPDATE scopes SET entry_limit = 10, byte_limit = 400 WHERE scope_id = 'test'")
      .run();
    // The upload adds no entry, so the entry limit asks nothing of it.
    await reserve(h.db, await getScope(h.db, 'test'), writer(), 20, undefined, 'a');
    assert.equal(await state(h), 'entries=38 blobs=0 uploads=1 garbage=2 charged=400');
    // An upload whose token expired drops none.
    await assert.rejects(reserve(h.db, await getScope(h.db, 'test'), { exp: 1 }, 20), {
      status: 503,
      code: 'unavailable',
    });
    assert.equal(await state(h), 'entries=38 blobs=0 uploads=1 garbage=2 charged=400');
    await publish(h.db, unreserved(await getScope(h.db, 'test'), writer()), {
      key: bytes('new'),
      valueSize: 1,
      blob: null,
      waiting: null,
    });
    assert.equal(await state(h), 'entries=10 blobs=0 uploads=1 garbage=31 charged=111');
  } finally {
    await h.close();
  }
});

test('a store that reserves and names a blob the namespace holds has its row at once, drops no entry before it publishes, and is not refused for room', async () => {
  const h = await harness();
  try {
    const original = await bindings(h);
    const limits = { ...defaults, unreserved: 1 };
    const archive = new Uint8Array(1000).fill(7);
    // The namespace is full with an entry of 100 bytes, and one of 100 with a blob of 1,000.
    await h.store(bytes('plain'), new Uint8Array(100));
    await h.store(bytes('A'), new Uint8Array(100), archive, { blobName: 'shared' });
    await h.db.prepare('UPDATE entries SET used_at = used_at - 100').run();
    await h.db.prepare("UPDATE scopes SET byte_limit = 1200 WHERE scope_id = 'test'").run();
    const full = 'entries=2 blobs=1 uploads=0 garbage=0 charged=1200';
    assert.equal(await state(h), full);
    // The store as its value arrives, and what else happens then.
    let during = '';
    const sharing = (key: string, then?: () => Promise<unknown>) =>
      run(
        h,
        {
          ...original,
          ARTIFACTS: replaced(original.ARTIFACTS, {
            put: async (object: string, body: ReadableStream<Uint8Array>) => {
              during = await state(h);
              const written = await original.ARTIFACTS.put(object, body);
              await then?.();
              return written;
            },
          }),
        },
        storing(bytes(key), new Uint8Array(150), 'shared'),
        { limits },
      );
    // Its row reserves the value's 150 bytes past the limit, for Cron and for other writes. The
    // publication then takes the bytes of both older entries, and the blob stays.
    assert.equal((await sharing('B')).status, 200);
    assert.equal(during, 'entries=2 blobs=1 uploads=1 garbage=0 charged=1350');
    assert.deepEqual(await keysOf(h), ['B']);
    assert.equal(await state(h), 'entries=1 blobs=1 uploads=0 garbage=2 charged=1150');
    assert.deepEqual(await download(h, 'shared'), archive);

    // An upload in flight holds all the room that entries can leave, and refuses another
    // reservation. The store that shares the blob is taken beside it.
    const upload = await reserve(h.db, await getScope(h.db, 'test'), writer(), 50, undefined, 'x');
    await h.db.prepare("UPDATE uploads SET charged_bytes = 1200 WHERE blob = 'x'").run();
    await assert.rejects(reserve(h.db, await getScope(h.db, 'test'), writer(), 150), {
      status: 503,
      code: 'capacity',
    });
    assert.equal((await sharing('C')).status, 200);
    assert.deepEqual(await keysOf(h), ['C']);
    await h.db.prepare('DELETE FROM uploads WHERE upload_id = ?').bind(upload.upload_id).run();
    assert.equal(await state(h), 'entries=1 blobs=1 uploads=0 garbage=3 charged=1150');

    // The policy changes while the value arrives. The store fails, and Cron finds its object by
    // the row it left.
    const before = await objects(h);
    await assert.rejects(
      sharing('D', () =>
        h.db
          .prepare("UPDATE scopes SET policy_version = policy_version + 1 WHERE scope_id = 'test'")
          .run(),
      ),
      { status: 503, code: 'publication_guard' },
    );
    assert.equal((await objects(h)).length, before.length + 1);
    assert.deepEqual(await uploadRows(h), [
      { published: 0, named: 0, charged_bytes: 150, ended: 1 },
    ]);
    await h.db.prepare('UPDATE uploads SET lease_until = unixepoch() - 600').run();
    await h.cron();
    assert.deepEqual(await objects(h), before);

    // An entry that another writer drops meanwhile was the last to name the blob.
    await assert.rejects(
      sharing('E', () => h.db.prepare('DELETE FROM entries').run()),
      { status: 404, code: 'blob_missing' },
    );
    assert.equal((await counts(h)).entries, 0);
    // A policy that changed since the store read it refuses the reservation.
    const scope = await getScope(h.db, 'test');
    await h.db.prepare("UPDATE scopes SET writes_enabled = 0 WHERE scope_id = 'test'").run();
    const { uploads } = await counts(h);
    await assert.rejects(reserve(h.db, scope, writer(), 150, undefined, null, false), {
      status: 503,
      code: 'unavailable',
    });
    assert.equal((await counts(h)).uploads, uploads);
  } finally {
    await h.close();
  }
});

test('the number of an upload can come back, and still orders the uploads that wait together', async () => {
  const h = await harness();
  try {
    const reserved = async () =>
      (await reserve(h.db, await getScope(h.db, 'test'), writer(), 5, undefined, 'archive'))
        .upload_id;
    const numbers = async () =>
      (
        await h.db
          .prepare('SELECT upload_id, seq FROM uploads ORDER BY seq')
          .all<{ upload_id: string; seq: number }>()
      ).results.map((row) => [row.upload_id, row.seq]);
    const listed = async () =>
      (await getScope(h.db, 'test', undefined, 'archive')).blob_waiting.map((row) => row.upload_id);
    const leaves = (id: string) =>
      h.db.prepare('DELETE FROM uploads WHERE upload_id = ?').bind(id).run();
    const [first, second, third] = [await reserved(), await reserved(), await reserved()];
    assert.deepEqual(await numbers(), [
      [first, 1],
      [second, 2],
      [third, 3],
    ]);
    assert.deepEqual(await listed(), [third, second, first]);
    // The newest two leave, and the next upload gets the number that the second had.
    await leaves(second);
    await leaves(third);
    const fourth = await reserved();
    assert.deepEqual(await numbers(), [
      [first, 1],
      [fourth, 2],
    ]);
    assert.deepEqual(await listed(), [fourth, first]);
    // The oldest leaves, and no number changes.
    await leaves(first);
    const fifth = await reserved();
    assert.deepEqual(await numbers(), [
      [fourth, 2],
      [fifth, 3],
    ]);
    assert.deepEqual(await listed(), [fifth, fourth]);
  } finally {
    await h.close();
  }
});

test('a store into a full deployment drops entries of another namespace when its own holds only the new entry', async () => {
  const h = await harness();
  try {
    const add = async (scope: string, key: string, valueSize: number) =>
      publish(h.db, unreserved(await getScope(h.db, scope), writer()), {
        key: bytes(key),
        valueSize,
        blob: null,
        waiting: null,
      });
    // By bytes: `test` holds the most, in the entry that the store just added.
    await h.db.prepare('UPDATE deployment SET byte_limit = 1000000').run();
    await add('other', 'older', 400_000);
    await add('test', 'newer', 900_000);
    assert.deepEqual([await keysOf(h, 'other'), await keysOf(h, 'test')], [[], ['newer']]);
    assert.equal(await state(h), 'entries=1 blobs=0 uploads=0 garbage=1 charged=900000');
    // By count: each namespace holds one entry, and the limit takes one.
    await h.db.prepare('UPDATE deployment SET byte_limit = 10000000, entry_limit = 1').run();
    await add('other', 'newest', 10);
    assert.deepEqual([await keysOf(h, 'other'), await keysOf(h, 'test')], [['newest'], []]);
    // Beside the new entry, `test` holds an older one of a byte. It goes first, and `other`
    // gives up its entry after it.
    await h.db.prepare('UPDATE deployment SET byte_limit = 1000000, entry_limit = 100').run();
    await h.db.prepare('DELETE FROM entries').run();
    await add('other', 'older', 400_000);
    await add('test', 'small', 1);
    await add('test', 'newer', 900_000);
    assert.deepEqual([await keysOf(h, 'other'), await keysOf(h, 'test')], [[], ['newer']]);
    assert.equal((await counts(h)).charged, 900_000);
  } finally {
    await h.close();
  }
});

test('a reservation drops entries until it fits, past the first rounds', async () => {
  const h = await harness();
  try {
    // 2,000 entries of 10 bytes fill the namespace.
    await fill(h, 'test', 'entry', 2000, 10, null, 100000);
    await h.db.prepare("UPDATE scopes SET byte_limit = 20000 WHERE scope_id = 'test'").run();
    assert.equal(await state(h), 'entries=2000 blobs=0 uploads=0 garbage=0 charged=20000');
    // The store needs the bytes of 1,500 entries. It isn't refused for volume, and it drops the
    // 1,500 least recently used and no other.
    await reserve(h.db, await getScope(h.db, 'test'), writer(), 15000);
    assert.equal(await state(h), 'entries=500 blobs=0 uploads=1 garbage=1500 charged=20000');
    assert.equal((await keysOf(h))[0], 'entry-1501');
  } finally {
    await h.close();
  }
});

test('a reservation fails with 503 (capacity) and drops nothing when uploads in flight hold the room it needs', async () => {
  const h = await harness();
  try {
    const reserved = async (bytes: number) =>
      reserve(h.db, await getScope(h.db, 'test'), writer(), bytes);
    // A namespace of 10 bytes holds an entry of 4, and an upload in flight reserves the other 6.
    await h.db.prepare("UPDATE scopes SET byte_limit = 10 WHERE scope_id = 'test'").run();
    await addEntry(h, 'test', 'kept', 4);
    await reserved(6);
    const full = 'entries=1 blobs=0 uploads=1 garbage=0 charged=10';
    assert.equal(await state(h), full);
    // Dropping the entry frees 4 bytes. A store of 5 or 6 still wouldn't fit, so the entry stays.
    for (const bytes of [6, 5]) {
      await assert.rejects(reserved(bytes), { status: 503, code: 'capacity' }, `${bytes} bytes`);
      assert.equal(await state(h), full, `${bytes} bytes`);
    }
    assert.deepEqual(await keysOf(h), ['kept']);
    // A store of 4 fits once the entry goes.
    await reserved(4);
    assert.equal(await state(h), 'entries=0 blobs=0 uploads=2 garbage=1 charged=10');
  } finally {
    await h.close();
  }
});

test('a reservation in a full deployment drops no entry of any namespace when uploads in flight hold the room it needs', async () => {
  const h = await harness();
  try {
    const reserved = async (scope: string, bytes: number) =>
      reserve(h.db, await getScope(h.db, scope), writer(), bytes);
    // A deployment of 10 bytes. Each namespace holds an entry of 2 and an upload in flight of 3.
    await h.db.prepare('UPDATE deployment SET byte_limit = 10').run();
    for (const scope of ['test', 'other']) {
      await addEntry(h, scope, 'kept', 2);
      await reserved(scope, 3);
    }
    const full = 'entries=2 blobs=0 uploads=2 garbage=0 charged=10';
    assert.equal(await state(h), full);
    // The entries of both namespaces hold 4 bytes. A store of 5 wouldn't fit without them either.
    for (const scope of ['test', 'other']) {
      await assert.rejects(reserved(scope, 5), { status: 503, code: 'capacity' }, scope);
      assert.equal(await state(h), full, scope);
      assert.deepEqual(await keysOf(h, scope), ['kept']);
    }
    // A store of 4 fits once both entries go.
    await reserved('test', 4);
    assert.equal(await state(h), 'entries=0 blobs=0 uploads=3 garbage=2 charged=10');
  } finally {
    await h.close();
  }
});

test('a reservation that fits its namespace drops no entry when uploads in flight elsewhere fill the deployment', async () => {
  const h = await harness();
  try {
    const reserved = async (scope: string, bytes: number) =>
      reserve(h.db, await getScope(h.db, scope), writer(), bytes);
    // `test` may hold 10 bytes and holds an entry of 4. The deployment may hold 12, and an upload
    // in flight in `other` reserves 8 of them.
    await h.db.prepare("UPDATE scopes SET byte_limit = 10 WHERE scope_id = 'test'").run();
    await h.db.prepare('UPDATE deployment SET byte_limit = 12').run();
    await addEntry(h, 'test', 'kept', 4);
    await reserved('other', 8);
    const full = 'entries=1 blobs=0 uploads=1 garbage=0 charged=12';
    assert.equal(await state(h), full);
    // Without the entry, a store of 7 would fit `test`, and still not the deployment.
    await assert.rejects(reserved('test', 7), { status: 503, code: 'capacity' });
    assert.equal(await state(h), full);
    assert.deepEqual(await keysOf(h, 'test'), ['kept']);
    // A store of 4 fits the deployment once the entry goes.
    await reserved('test', 4);
    assert.equal(await state(h), 'entries=0 blobs=0 uploads=2 garbage=1 charged=12');
  } finally {
    await h.close();
  }
});

test('a store succeeds when dropping entries after its publication fails, and the next store drops them', async () => {
  const h = await harness();
  try {
    await h.db.prepare("UPDATE scopes SET entry_limit = 2 WHERE scope_id = 'test'").run();
    await addEntry(h, 'test', 'first', 1, 300);
    await addEntry(h, 'test', 'second', 1, 200);
    // D1 fails every statement after the publication's transaction.
    const upload = await reserve(h.db, await getScope(h.db, 'test'), writer(), 1);
    await publish(
      failingStatements(h.db, (_sql, batched) => !batched),
      upload,
      { key: bytes('third'), valueSize: 1, blob: null, waiting: null },
    );
    // The entry is stored, and the namespace holds an entry more than its limit.
    assert.deepEqual(await keysOf(h), ['first', 'second', 'third']);
    const usage = await h.db
      .prepare("SELECT entry_count FROM scopes WHERE scope_id = 'test'")
      .first();
    assert.deepEqual(usage, { entry_count: 3 });
    assert.equal((await counts(h)).uploads, 0);

    await addEntry(h, 'test', 'fourth', 1);
    assert.deepEqual(await keysOf(h), ['fourth', 'third']);
  } finally {
    await h.close();
  }
});

test('a store succeeds when recording that the deployment is near a limit fails, and the next store records it', async () => {
  const h = await harness();
  try {
    // The store makes it 4 entries of the deployment's 5: within a fifth of the limit.
    await h.db.prepare('UPDATE deployment SET entry_limit = 5').run();
    for (const key of ['a', 'b', 'c']) await addEntry(h, 'test', key, 1);
    const nearAt = async () =>
      (await h.db.prepare('SELECT near_limit_at AS at FROM deployment').first<{ at: number }>())!
        .at;
    const add = async (db: D1Database, key: string) =>
      publish(db, unreserved(await getScope(h.db, 'test'), writer()), {
        key: bytes(key),
        valueSize: 1,
        blob: null,
        waiting: null,
      });
    await add(
      failingStatements(h.db, (sql) => sql.startsWith('UPDATE deployment')),
      'd',
    );
    assert.deepEqual(await keysOf(h), ['a', 'b', 'c', 'd']);
    assert.equal(await nearAt(), 0);
    await add(h.db, 'e');
    assert.deepEqual(await keysOf(h), ['a', 'b', 'c', 'd', 'e']);
    assert.ok((await nearAt()) > 0);
  } finally {
    await h.close();
  }
});

test('a fetch succeeds when recording its use fails, logs the failure, and the next fetch records the use', async () => {
  const h = await harness();
  const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
  // The stream of a response in workerd, which Node lacks.
  vi.stubGlobal(
    'FixedLengthStream',
    class extends TransformStream {
      constructor() {
        super();
      }
    },
  );
  const deadline = new Deadline(10000);
  try {
    const original = await bindings(h);
    assert.equal(await statusOf(h.store(bytes('A'), bytes('value'))), 200);
    // The recorded use is older than half the retention of a week.
    await h.db.prepare('UPDATE entries SET used_at = unixepoch() - 4 * 86400').run();
    const fetched = async (index: D1Database) => {
      const after: Promise<unknown>[] = [];
      const response = await fetchEntries(
        fetchRequest(bytes('A')),
        { ...original, INDEX: index },
        { waitUntil: (promise) => after.push(promise) },
        'test',
        defaults,
        deadline,
        new Observations(),
      );
      const { results } = await decodeResponse(response);
      assert.deepEqual(results[0].entries, [{ value: bytes('value'), blob: null }]);
      await Promise.all(after);
      const row = await h.db
        .prepare('SELECT unixepoch() - used_at AS age FROM entries')
        .first<{ age: number }>();
      return row!.age;
    };
    const failing = failingStatements(original.INDEX, (sql) => sql.startsWith('UPDATE entries'));
    assert.ok((await fetched(failing)) >= 4 * 86400);
    assert.deepEqual(warn.mock.calls, [
      [JSON.stringify({ operation: 'fetch', error: 'record_use_failed' })],
    ]);
    assert.ok((await fetched(original.INDEX)) < 60);
    assert.equal(warn.mock.calls.length, 1);
  } finally {
    deadline.dispose();
    vi.unstubAllGlobals();
    warn.mockRestore();
    await h.close();
  }
});

test('a D1 failure is a 503, and a publication that fails adds no entry', async () => {
  const h = await harness();
  try {
    const original = await bindings(h);
    const failing = failingStatements(h.db, () => true);
    const refused = { status: 503, code: 'unavailable' };
    assert.equal((await h.store(bytes('A'), bytes('value'))).status, 200);

    const deadline = new Deadline(10000);
    try {
      await assert.rejects(
        fetchEntries(
          fetchRequest(bytes('A')),
          { ...original, INDEX: failing },
          { waitUntil: () => {} },
          'test',
          defaults,
          deadline,
          new Observations(),
        ),
        refused,
      );
    } finally {
      deadline.dispose();
    }
    await assert.rejects(getScope(failing, 'test'), refused);
    const scope = await getScope(h.db, 'test');
    await assert.rejects(reserve(failing, scope, writer(), 100), refused);
    const upload = await reserve(h.db, scope, writer(), 100);
    await assert.rejects(
      publish(failing, upload, { key: bytes('B'), valueSize: 3, blob: null, waiting: null }),
      refused,
    );
    // An upload whose reservation D1 fails has no row, so no store looks for its bytes.
    await assert.rejects(reserve(failing, scope, writer(), 100, undefined, 'archive'), refused);
    await assert.rejects(getScope(failing, 'test', undefined, 'archive'), refused);
    assert.deepEqual((await getScope(h.db, 'test', undefined, 'archive')).blob_waiting, []);
    assert.deepEqual(await uploadRows(h), [
      { published: 0, named: 0, charged_bytes: 100, ended: 0 },
    ]);
    assert.deepEqual(await keysOf(h), ['A']);
    assert.equal(await state(h), 'entries=1 blobs=0 uploads=1 garbage=0 charged=105');
  } finally {
    await h.close();
  }
});

test('a store that names a blob gets 404 when the last entry that named it was dropped before publication', async () => {
  const h = await harness();
  try {
    const original = await bindings(h);
    const archive = bytes('archive');
    const name = await blobName(archive);
    assert.equal((await h.store(bytes('A'), bytes('first'), archive)).status, 200);
    assert.equal(
      (await h.store(bytes('B'), bytes('second'), undefined, { blobName: name })).status,
      200,
    );
    // A store that names the blob the namespace holds. Entries leave while it writes its value.
    const sharing = async (key: string, drop: string) =>
      run(
        h,
        {
          ...original,
          ARTIFACTS: replaced(original.ARTIFACTS, {
            put: async (object: string, value: ReadableStream<Uint8Array>) => {
              await h.db.prepare(drop).run();
              return original.ARTIFACTS.put(object, value);
            },
          }),
        },
        storing(bytes(key), bytes('new'), name),
      );

    // Another entry still names the blob, so it stays and gains the store's entry.
    const stored = await sharing('C', "DELETE FROM entries WHERE key = CAST('A' AS BLOB)");
    assert.equal(stored.status, 200);
    assert.deepEqual(await keysOf(h), ['B', 'C']);
    assert.deepEqual(await entriesOf(h, bytes('C')), [{ value: bytes('new'), blob: name }]);
    assert.equal((await counts(h)).blobs, 1);

    // The last entries that name the blob leave, and the blob with them. The namespace held the
    // blob when the store read its row, so the store learns it at its publication, and deletes
    // the value it wrote.
    const before = await objects(h);
    await assert.rejects(sharing('D', 'DELETE FROM entries'), {
      status: 404,
      code: 'blob_missing',
    });
    assert.deepEqual(await keysOf(h), []);
    assert.equal(await entriesOf(h, bytes('D')), null);
    assert.equal((await h.blob(name)).status, 404);
    const { entries, blobs, uploads } = await counts(h);
    assert.deepEqual([entries, blobs, uploads], [0, 0, 0]);
    assert.deepEqual(await objects(h), before);
  } finally {
    await h.close();
  }
});

test('a store that names a blob gets 404 when a purge withdrew the blob after its reservation', async () => {
  const h = await harness();
  try {
    const env = await bindings(h);
    const archive = bytes('archive');
    const name = await blobName(archive);
    assert.equal((await h.store(bytes('A'), bytes('first'), archive)).status, 200);
    // The namespace holds the blob when the store reads its row and reserves: the row gives the
    // blob's length.
    const scope = await getScope(h.db, 'test', undefined, name);
    assert.deepEqual([scope.blob_held, scope.blob_waiting], [archive.length, []]);
    const upload = await reserve(h.db, scope, writer(), 100);
    // The purge's marker alone, without the policy change that the operator makes with it: the
    // check of the blob is what refuses the entry.
    await h.db.prepare("UPDATE scopes SET purged_at = unixepoch() WHERE scope_id = 'test'").run();
    await assert.rejects(
      publish(h.db, upload, { key: bytes('B'), valueSize: 3, blob: name, waiting: null }),
      { status: 404, code: 'blob_missing' },
    );
    assert.deepEqual(await keysOf(h), ['A']);
    // A store that comes after the purge is refused before it reserves, and leaves no upload.
    const before = await objects(h);
    await assert.rejects(
      run(h, env, storing(bytes('B'), new Uint8Array(100), name), {
        limits: { ...defaults, unreserved: 1 },
      }),
      { status: 404, code: 'blob_missing' },
    );
    const { entries, blobs, uploads } = await counts(h);
    assert.deepEqual([entries, blobs, uploads], [1, 1, 1]);
    assert.deepEqual(await objects(h), before);
  } finally {
    await h.close();
  }
});

test('a purge between an upload and its store withdraws the bytes that wait: the store gets 404, and bytes uploaded after the purge are taken, in the second of the purge and under a clock behind it too', async () => {
  const h = await harness({ log: true });
  try {
    const archive = bytes('archive');
    const name = await blobName(archive);
    const times = async () =>
      (await h.db
        .prepare(`SELECT purged_at, unixepoch() AS now,
          (SELECT max(lease_until) - 900 FROM uploads) AS reserved FROM scopes
          WHERE scope_id = 'test'`)
        .first<{ purged_at: number; now: number; reserved: number }>())!;
    for (const [what, sql] of [
      // The purge's marker alone, as the operator's purge sets it.
      [
        'purge',
        "UPDATE scopes SET purged_at = max(unixepoch(), purged_at + 1) WHERE scope_id = 'test'",
      ],
      // A purge that a clock a minute ahead of this one recorded.
      ['clock behind', "UPDATE scopes SET purged_at = unixepoch() + 60 WHERE scope_id = 'test'"],
      // The policy change that the operator makes with a purge.
      ['policy', "UPDATE scopes SET policy_version = policy_version + 1 WHERE scope_id = 'test'"],
    ] as const) {
      assert.equal(await statusOf(h.upload(name, archive)), 200, what);
      const waiting = await objects(h);
      assert.equal(waiting.length, 1, what);
      await h.db.prepare(sql).run();
      // The namespace no longer lists the upload, so the store asks R2 for nothing, and is
      // refused before it writes its value.
      assert.deepEqual(await naming(h, 'A', name), [404, 'blob_missing', 0, 1, 0], what);
      assert.deepEqual(await objects(h), waiting, what);
      assert.equal(await entriesOf(h, bytes('A')), null, what);
      // The upload keeps its row and its reservation. Cron removes both with the object, once the
      // lease and the grace period have passed.
      assert.equal(await state(h), 'entries=0 blobs=0 uploads=1 garbage=0 charged=7', what);
      await h.cron();
      assert.deepEqual(await objects(h), waiting, what);

      // Bytes that arrive after the purge wait for the store, which takes them. The test waits
      // for no second to pass: an upload in the second of the purge reserves a second after the
      // marker, as one does whose clock is behind the marker.
      assert.equal(await statusOf(h.upload(name, archive)), 200, what);
      const { purged_at, now, reserved } = await times();
      assert.ok(reserved > purged_at, `${what}: reserved at ${reserved}, purged at ${purged_at}`);
      if (what === 'clock behind') assert.ok(purged_at > now + 50 && reserved === purged_at + 1);
      // The publication writes 7 rows, one more than for a name's only upload: it ends the lease
      // of the withdrawn upload, as of any other upload of the name.
      assert.deepEqual(await naming(h, 'A', name), [200, 'stored', 7, 8, 2], what);
      assert.deepEqual(await download(h, name), archive, what);
      const published = await h.db.prepare('SELECT object FROM blobs').first<{ object: string }>();
      assert.ok(!waiting.includes(published!.object), what);
      assert.equal(await state(h), 'entries=1 blobs=1 uploads=1 garbage=0 charged=19', what);
      assert.deepEqual(
        await uploadRows(h),
        [{ published: 0, named: 1, charged_bytes: 7, ended: 1 }],
        what,
      );

      await h.db.prepare('UPDATE uploads SET lease_until = unixepoch() - 600').run();
      await h.cron();
      assert.equal(await state(h), 'entries=1 blobs=1 uploads=0 garbage=0 charged=12', what);
      assert.equal((await objects(h)).length, 2, what);
      // The next round starts from an empty namespace.
      await h.db.prepare('DELETE FROM entries').run();
      await h.db.prepare('UPDATE garbage SET delete_after = 0').run();
      await h.cron();
      assert.equal(await state(h), 'entries=0 blobs=0 uploads=0 garbage=0 charged=0', what);
      assert.deepEqual(await objects(h), [], what);
    }
  } finally {
    await h.close();
  }
});

test('a store that names a blob its full namespace lacks gets 404, and no entry leaves to make room for it', async () => {
  const h = await harness();
  try {
    const env = await bindings(h);
    await h.db.prepare("UPDATE scopes SET byte_limit = 20 WHERE scope_id = 'test'").run();
    await addEntry(h, 'test', 'first', 10, 200);
    await addEntry(h, 'test', 'second', 10, 100);
    // A store of 10 bytes that reserves. The namespace's row says that it has no bytes for the
    // name, so the store ends before it reserves.
    const reserving = { limits: { ...defaults, unreserved: 1 } };
    const value = new Uint8Array(10).fill(1);
    await assert.rejects(run(h, env, storing(bytes('third'), value, 'unknown'), reserving), {
      status: 404,
      code: 'blob_missing',
    });
    assert.equal(await state(h), 'entries=2 blobs=0 uploads=0 garbage=0 charged=20');
    assert.deepEqual(await objects(h), []);
    // The same store without the name is taken, and the entry used least recently leaves for it.
    assert.equal((await run(h, env, storing(bytes('third'), value), reserving)).status, 200);
    assert.deepEqual(await keysOf(h), ['second', 'third']);
    assert.equal(await state(h), 'entries=2 blobs=0 uploads=0 garbage=1 charged=20');
  } finally {
    await h.close();
  }
});

test('new bytes for a blob name leave the old blob in place when the store that names them fails its publication', async () => {
  // A small store, whose publication a policy change refuses, and a store that reserves, whose
  // token expires.
  for (const small of [true, false]) {
    const h = await harness();
    try {
      const original = await bindings(h);
      const archive = bytes('old archive'),
        replacement = bytes('a new archive');
      assert.equal(
        (await h.store(bytes('A'), bytes('old'), archive, { blobName: 'archive' })).status,
        200,
      );
      const blobs = async () =>
        (await h.db.prepare('SELECT name, object, size FROM blobs').all()).results;
      const held = await blobs();
      const before = await objects(h);
      // New bytes wait under the name, in an object of their own. Readers get the old ones.
      assert.equal(await statusOf(h.upload('archive', replacement)), 200);
      const waiting = (await objects(h)).filter((object) => !before.includes(object));
      assert.equal(waiting.length, 1);
      assert.deepEqual(await download(h, 'archive'), archive);
      // The store loses its right to publish after it wrote its value.
      const written: string[] = [];
      const bucket = replaced(original.ARTIFACTS, {
        put: async (key: string, value: ReadableStream<Uint8Array>) => {
          const result = await original.ARTIFACTS.put(key, value);
          written.push(key);
          await h.db
            .prepare(
              small
                ? "UPDATE scopes SET policy_version = policy_version + 1 WHERE scope_id = 'test'"
                : 'UPDATE uploads SET token_exp = unixepoch() WHERE blob IS NULL',
            )
            .run();
          return result;
        },
      });
      await assert.rejects(
        run(h, { ...original, ARTIFACTS: bucket }, storing(bytes('B'), bytes('new'), 'archive'), {
          limits: { ...defaults, unreserved: small ? defaults.unreserved : 1 },
        }),
        { status: 503, code: 'publication_guard' },
      );
      assert.equal(written.length, 1);
      const unchanged = async () => {
        assert.deepEqual(await blobs(), held);
        assert.deepEqual(await download(h, 'archive'), archive);
        assert.deepEqual(await entriesOf(h, bytes('A')), [
          { value: bytes('old'), blob: 'archive' },
        ]);
        assert.equal(await entriesOf(h, bytes('B')), null);
      };
      await unchanged();
      const values = 3 + archive.length;
      if (small) {
        // The store has no upload of its own, and deleted the value it wrote. The new bytes keep
        // their row and their object.
        assert.deepEqual(await objects(h), [...before, ...waiting].sort());
        assert.equal(
          await state(h),
          `entries=1 blobs=1 uploads=1 garbage=0 charged=${values + replacement.length}`,
        );
        // The policy changed under them, so they wait for no store, and Cron removes them.
        await h.db.prepare('UPDATE uploads SET lease_until = 0').run();
        await h.cron();
        assert.deepEqual(await objects(h), before);
        await unchanged();
        assert.equal(await state(h), `entries=1 blobs=1 uploads=0 garbage=0 charged=${values}`);
        // A store moves the name once the bytes arrive under the present policy.
        assert.equal(
          (await h.store(bytes('B'), bytes('new'), replacement, { blobName: 'archive' })).status,
          200,
        );
      } else {
        // The store's value sits in an object of its own, which Cron removes with the store's
        // upload. The new bytes still wait.
        assert.deepEqual(await objects(h), [...before, ...waiting, ...written].sort());
        assert.equal(
          await state(h),
          `entries=1 blobs=1 uploads=2 garbage=0 charged=${values + replacement.length + 3}`,
        );
        // The store, sent again, takes them without a second upload.
        assert.equal(
          await statusOf(h.store(bytes('B'), bytes('new'), undefined, { blobName: 'archive' })),
          200,
        );
        // The name moved to the new bytes. The old object waits in `garbage`, and the failed
        // store's row for Cron.
        assert.equal(
          await state(h),
          `entries=2 blobs=1 uploads=1 garbage=1 charged=${6 + replacement.length + 3}`,
        );
        await h.db.prepare('UPDATE uploads SET lease_until = 0').run();
        await h.cron();
        assert.equal((await counts(h)).uploads, 0);
        assert.ok(!(await objects(h)).includes(written[0]!));
      }
      assert.deepEqual(await download(h, 'archive'), replacement);
      assert.deepEqual(await entriesOf(h, bytes('A')), [{ value: bytes('old'), blob: 'archive' }]);
      assert.deepEqual(await entriesOf(h, bytes('B')), [{ value: bytes('new'), blob: 'archive' }]);
    } finally {
      await h.close();
    }
  }
});

test('bytes that wait for a store that never comes leave with their upload: Cron removes the row and the object 600 seconds after the lease', async () => {
  const h = await harness();
  try {
    const archive = bytes('archive');
    const name = await blobName(archive);
    const uploaded = await h.upload(name, archive);
    assert.equal(uploaded.status, 200);
    // An empty map: a later version can add a field.
    assert.deepEqual(await decodeResponse(uploaded), {});
    // The upload's one row holds the blob's name and length, and keeps the length reserved. Its
    // lease runs for 15 minutes from the reservation.
    const { lease, blob_object, ...row } = (await h.db
      .prepare(`SELECT blob, blob_size, charged_bytes, blob_object, lease_until - unixepoch() AS lease
        FROM uploads`)
      .first<{ blob: string; blob_size: number; blob_object: string; lease: number }>())!;
    assert.deepEqual(row, { blob: name, blob_size: 7, charged_bytes: 7 });
    assert.ok(lease > 890 && lease <= 900, `lease of ${lease} seconds`);
    assert.deepEqual(await objects(h), [blob_object]);
    const waiting = 'entries=0 blobs=0 uploads=1 garbage=0 charged=7';
    assert.equal(await state(h), waiting);
    // Nothing reads bytes that wait: the name holds no blob until a store names it.
    assert.equal(await statusOf(h.blob(name)), 404);

    // Cron leaves the upload while its lease runs, and for 600 seconds after it.
    for (const until of ['unixepoch() + 60', 'unixepoch()', 'unixepoch() - 570']) {
      await h.db.prepare(`UPDATE uploads SET lease_until = ${until}`).run();
      await h.cron();
      assert.equal(await state(h), waiting, until);
      assert.ok(await h.bucket.head(blob_object), until);
    }
    // Once the lease has ended, the bytes wait for no store: one that names them writes nothing.
    assert.equal(
      await statusOf(h.store(bytes('A'), bytes('value'), undefined, { blobName: name })),
      404,
    );
    assert.equal(await state(h), waiting);
    await h.db.prepare('UPDATE uploads SET lease_until = unixepoch() - 600').run();
    await h.cron();
    assert.equal(await state(h), 'entries=0 blobs=0 uploads=0 garbage=0 charged=0');
    assert.deepEqual(await objects(h), []);
  } finally {
    await h.close();
  }
});

test('a store takes the newest of two uploads that wait under one name, and Cron removes the other', async () => {
  const h = await harness({ log: true });
  try {
    const [older, newer] = [bytes('older bytes'), bytes('the newer bytes')];
    const names = ['one', 'two', 'three', 'four'];
    // Four names: an order that followed the uploads' random IDs would pass for one name in two.
    for (const name of names) {
      assert.equal(await statusOf(h.upload(name, older)), 200, name);
      assert.equal(await statusOf(h.upload(name, newer)), 200, name);
      const waiting = await h.db
        .prepare(`SELECT upload_id, blob_object, blob_size FROM uploads WHERE blob = ?
          ORDER BY seq`)
        .bind(name)
        .all<{ upload_id: string; blob_object: string; blob_size: number }>();
      const [left, taken] = waiting.results;
      // Both wait, and both keep their bytes reserved.
      assert.deepEqual([left!.blob_size, taken!.blob_size], [older.length, newer.length], name);
      // The store asks R2 for the newest upload's object, finds it, and looks no further: two R2
      // operations with the `put` of its value. It writes a row more than a store that takes a
      // name's only upload, the one that ends the other upload's lease.
      assert.deepEqual(await naming(h, name, name), [200, 'stored', 7, 8, 2], name);
      // The name holds the object of the upload that reserved last, and that upload's row is
      // gone.
      assert.deepEqual(await download(h, name), newer, name);
      const published = { object: taken!.blob_object, size: newer.length };
      const blob = () =>
        h.db.prepare('SELECT object, size FROM blobs WHERE name = ?').bind(name).first();
      assert.deepEqual(await blob(), published, name);
      // The older upload keeps its row and its reservation until Cron removes it, and its lease
      // ended with the publication.
      assert.deepEqual(
        (
          await h.db
            .prepare(`SELECT upload_id, charged_bytes, lease_until <= unixepoch() AS ended
              FROM uploads WHERE blob = ?`)
            .bind(name)
            .all()
        ).results,
        [{ upload_id: left!.upload_id, charged_bytes: older.length, ended: 1 }],
        name,
      );
      assert.deepEqual((await getScope(h.db, 'test', undefined, name)).blob_waiting, [], name);
      // So a second store that names the blob shares the published bytes. It asks R2 for no
      // upload's object, and the name keeps its object: nothing goes to `garbage`.
      assert.deepEqual(await naming(h, `${name}-2`, name), [200, 'stored', 4, 5, 1], name);
      assert.deepEqual(await download(h, name), newer, name);
      assert.deepEqual(await blob(), published, name);
      assert.equal((await counts(h)).garbage, 0, name);
      assert.ok(await h.bucket.head(left!.blob_object), name);
    }
    // Each name's older upload is left, with what it reserves.
    const charged = names.length * (5 + 5 + newer.length);
    assert.equal(
      await state(h),
      `entries=8 blobs=4 uploads=4 garbage=0 charged=${charged + names.length * older.length}`,
    );
    assert.equal((await objects(h)).length, 16);
    // Cron leaves them for the grace period, and then removes each row with its object.
    await h.cron();
    assert.equal((await counts(h)).uploads, 4);
    assert.equal((await objects(h)).length, 16);
    await h.db.prepare('UPDATE uploads SET lease_until = unixepoch() - 600').run();
    await h.cron();
    assert.equal(await state(h), `entries=8 blobs=4 uploads=0 garbage=0 charged=${charged}`);
    assert.equal((await objects(h)).length, 12);
    for (const name of names) assert.deepEqual(await download(h, name), newer, name);
  } finally {
    await h.close();
  }
});

test('two stores that name the same waiting upload both succeed: the first takes its bytes, and the second names the blob that the first published', async () => {
  const h = await harness();
  try {
    const env = await bindings(h);
    const archive = bytes('archive');
    // Two small stores, then two that reserve.
    for (const [name, limits] of [
      ['small', defaults],
      ['reserved', { ...defaults, unreserved: 1 }],
    ] as const) {
      assert.equal(await statusOf(h.upload(name, archive)), 200, name);
      const waiting = (await h.db
        .prepare('SELECT upload_id, blob_object FROM uploads WHERE blob = ?')
        .bind(name)
        .first<{ upload_id: string; blob_object: string }>())!;
      // Both stores read the namespace's row before either publishes: each learns of the same
      // upload, and that the namespace holds no blob of the name yet.
      const scopes = [
        await getScope(h.db, 'test', undefined, name),
        await getScope(h.db, 'test', undefined, name),
      ];
      for (const scope of scopes)
        assert.deepEqual(
          [scope.blob_waiting, scope.blob_held],
          [
            [{ upload_id: waiting.upload_id, size: archive.length, object: waiting.blob_object }],
            null,
          ],
          name,
        );
      const before = await counts(h);
      const [first, second] = [bytes(`${name}-1`), bytes(`${name}-2`)];
      assert.equal(
        (await run(h, env, storing(first, bytes('one'), name), { limits, scope: scopes[0]! }))
          .status,
        200,
        name,
      );
      // The first store took the upload: the row is gone, and the bytes that it reserved are now
      // the blob's.
      const taken = await counts(h);
      assert.deepEqual(
        [taken.uploads, taken.blobs, taken.charged],
        [before.uploads - 1, before.blobs + 1, before.charged + 3],
        name,
      );
      assert.equal(
        (await run(h, env, storing(second, bytes('two'), name), { limits, scope: scopes[1]! }))
          .status,
        200,
        name,
      );
      // The second store adds its entry and its value. The blob is charged once, and its object
      // is still the upload's.
      const shared = await counts(h);
      assert.deepEqual(
        [shared.uploads, shared.blobs, shared.charged, shared.garbage],
        [before.uploads - 1, before.blobs + 1, before.charged + 6, 0],
        name,
      );
      assert.deepEqual(
        await h.db.prepare('SELECT object, size FROM blobs WHERE name = ?').bind(name).first(),
        { object: waiting.blob_object, size: archive.length },
        name,
      );
      assert.deepEqual(await entriesOf(h, first), [{ value: bytes('one'), blob: name }], name);
      assert.deepEqual(await entriesOf(h, second), [{ value: bytes('two'), blob: name }], name);
      assert.deepEqual(await download(h, name), archive, name);
    }
    assert.equal(await state(h), 'entries=4 blobs=2 uploads=0 garbage=0 charged=26');
  } finally {
    await h.close();
  }
});

test('under the default limits no store reserves: a store of a value as long as the value limit writes no row in `uploads`, and deletes its value itself when it fails', async () => {
  const h = await harness({ log: true });
  try {
    const original = await bindings(h);
    // The length a store sends without a reservation is the value limit.
    assert.equal(defaults.unreserved, defaults.value);
    const value = new Uint8Array(defaults.value).fill(1);
    // Through the Worker, a store of 4 MiB writes the three rows of a store of 5 bytes, in the
    // same five queries. A reservation is two rows and three queries more.
    const short = await logOf(h, h.store(bytes('short'), bytes('value')));
    assert.deepEqual(short, [200, 'stored', 3, 5, 1]);
    assert.deepEqual(await logOf(h, h.store(bytes('long'), value)), short);
    const held = `entries=2 blobs=0 uploads=0 garbage=0 charged=${5 + value.length}`;
    assert.equal(await state(h), held);
    // A byte more is over the value limit, so no store is long enough to reserve. The headers
    // alone get the answer, and the request sends no body: the server closes the connection of a
    // body it doesn't read, and a client that still writes can lose the answer.
    const longer = await connection(h, 'POST /projects/test/store', await h.token(), [
      `Content-Length: ${defaults.value + 1}`,
      `${KEY_HEADER}: ${Buffer.from('longer').toString('base64url')}`,
    ]);
    assert.equal((await longer.end())?.status, 413);
    assert.equal(await state(h), held);

    // The rows of `uploads` while R2 takes a store's value. `then` runs once R2 holds it.
    let during = -1;
    const watching = (then?: string): Env => ({
      ...original,
      ARTIFACTS: replaced(original.ARTIFACTS, {
        put: async (key: string, body: ReadableStream<Uint8Array>) => {
          during = (await counts(h)).uploads;
          const object = await original.ARTIFACTS.put(key, body);
          if (then) await h.db.prepare(then).run();
          return object;
        },
      }),
    });
    assert.equal((await run(h, watching(), storing(bytes('A'), value))).status, 200);
    assert.equal(during, 0);
    // The policy changes once R2 holds the value, and D1 refuses the entry. No row names the
    // object, so no Cron run finds it: the store deletes it itself, after its response.
    const before = await objects(h);
    const after: Promise<unknown>[] = [];
    await assert.rejects(
      run(
        h,
        watching("UPDATE scopes SET policy_version = policy_version + 1 WHERE scope_id = 'test'"),
        storing(bytes('B'), value),
        { after },
      ),
      { status: 503, code: 'publication_guard' },
    );
    assert.equal(during, 0);
    assert.equal(after.length, 1);
    await Promise.all(after);
    assert.deepEqual(await objects(h), before);
    assert.equal(await entriesOf(h, bytes('B')), null);
    const stored = `entries=3 blobs=0 uploads=0 garbage=0 charged=${5 + 2 * value.length}`;
    assert.equal(await state(h), stored);

    // A deployment that lowers the length gets the reservation back. The same store then has
    // its row while R2 takes its value, and one that fails leaves the row and the object to Cron.
    const lowered = { limits: { ...defaults, unreserved: UNRESERVED } };
    await assert.rejects(
      run(
        h,
        watching("UPDATE scopes SET policy_version = policy_version + 1 WHERE scope_id = 'test'"),
        storing(bytes('B'), value),
        lowered,
      ),
      { status: 503, code: 'publication_guard' },
    );
    assert.equal(during, 1);
    assert.deepEqual(await uploadRows(h), [
      { published: 0, named: 0, charged_bytes: value.length, ended: 1 },
    ]);
    assert.equal((await objects(h)).length, before.length + 1);
    await h.db.prepare('UPDATE uploads SET lease_until = unixepoch() - 600').run();
    await h.cron();
    assert.deepEqual(await objects(h), before);
    assert.equal(await state(h), stored);
  } finally {
    await h.close();
  }
});

test('a small store that fails while its value is on its way to R2 deletes the object once it is written', async () => {
  const h = await harness();
  try {
    const original = await bindings(h);
    // The write of the value takes longer than the store's deadline, and lands after it.
    let landed: Promise<unknown> | undefined;
    const bucket = replaced(original.ARTIFACTS, {
      put: (...args: Parameters<R2Bucket['put']>) =>
        (landed = new Promise((resolve) => setTimeout(resolve, 400)).then(() =>
          original.ARTIFACTS.put(...args),
        )),
    });
    const after: Promise<unknown>[] = [];
    await assert.rejects(
      run(h, { ...original, ARTIFACTS: bucket }, storing(bytes('K'), bytes('value')), {
        deadlineMs: 100,
        after,
      }),
      { status: 503, code: 'deadline' },
    );
    // The store answers while the value is on its way, and leaves the cleanup for later.
    assert.equal(after.length, 1);
    assert.deepEqual(await objects(h), []);
    await Promise.all(after);
    assert.ok(await landed);
    // The delete waits for the write. Sent first, it would find nothing, and the write would then
    // leave an object that no row names.
    assert.deepEqual(await objects(h), []);
    assert.equal(await state(h), 'entries=0 blobs=0 uploads=0 garbage=0 charged=0');
  } finally {
    await h.close();
  }
});

test('an upload cancelled while its blob is on its way to R2 answers at once, and Cron removes the object that lands after it', async () => {
  const h = await harness();
  try {
    const original = await bindings(h);
    const archive = bytes('archive');
    // R2 takes the blob's bytes as they arrive, and the write lands 400 ms after the last of
    // them. The request is cancelled 100 ms into that, which stops the upload as its deadline
    // does.
    const cancelled = new AbortController();
    let landed: Promise<unknown> | undefined;
    let written = false;
    const bucket = replaced(original.ARTIFACTS, {
      put: (key: string, value: ReadableStream<Uint8Array>) =>
        (landed = (async () => {
          const chunks: Uint8Array[] = [];
          for await (const chunk of value) chunks.push(chunk);
          setTimeout(() => cancelled.abort(), 100);
          await pause(400);
          const object = await original.ARTIFACTS.put(key, Buffer.concat(chunks));
          written = true;
          return object;
        })()),
    });
    const after: Promise<unknown>[] = [];
    await assert.rejects(
      run(h, { ...original, ARTIFACTS: bucket }, uploading('archive', archive), {
        signal: cancelled.signal,
        after,
      }),
      { status: 503, code: 'deadline' },
    );
    // The upload answers while the blob is still on its way. It ends its lease after the
    // response, and deletes nothing itself: its row names the object, whenever the write lands.
    assert.equal(written, false);
    assert.equal(after.length, 1);
    await Promise.all(after);
    await landed;
    assert.equal(written, true);
    const row = await h.db
      .prepare('SELECT blob_object FROM uploads')
      .first<{ blob_object: string }>();
    assert.deepEqual(await objects(h), [row!.blob_object]);
    // The row keeps the blob's length reserved. Its lease has ended, so no store takes the bytes
    // that landed.
    assert.deepEqual(await uploadRows(h), [
      { published: 0, named: 1, charged_bytes: archive.length, ended: 1 },
    ]);
    assert.equal(
      await statusOf(h.store(bytes('A'), bytes('value'), undefined, { blobName: 'archive' })),
      404,
    );
    // Cron leaves the row for the grace period, for a write that lands late, and then removes it
    // with the object.
    await h.cron();
    assert.deepEqual(await objects(h), [row!.blob_object]);
    await h.db.prepare('UPDATE uploads SET lease_until = unixepoch() - 600').run();
    await h.cron();
    assert.deepEqual(await objects(h), []);
    assert.equal(await state(h), 'entries=0 blobs=0 uploads=0 garbage=0 charged=0');
  } finally {
    await h.close();
  }
});

test('a small store keeps its value when it cannot know whether it published, and when the deletion fails', async () => {
  const h = await harness();
  try {
    const original = await bindings(h);
    // The blob's bytes wait under their name for the first store.
    assert.equal(await statusOf(h.upload('archive', bytes('archive'))), 200);
    const request = (key: string) => storing(bytes(key), bytes('value'), 'archive');
    // D1 commits the publication, and its answer is lost.
    const lost = new Proxy(original.INDEX, {
      get(target, prop) {
        if (prop === 'batch')
          return async (statements: D1PreparedStatement[]) => {
            await target.batch(statements);
            throw new Error('Injected lost answer');
          };
        const value = Reflect.get(target, prop);
        return typeof value === 'function' ? value.bind(target) : value;
      },
    });
    await assert.rejects(run(h, { ...original, INDEX: lost }, request('A')), {
      status: 503,
      code: 'unavailable',
    });
    // The entry exists, and holds the value the store wrote: deleting it would break the entry.
    // The publication took the bytes that waited.
    assert.deepEqual(await entriesOf(h, bytes('A')), [{ value: bytes('value'), blob: 'archive' }]);
    assert.deepEqual(await download(h, 'archive'), bytes('archive'));
    assert.equal(await state(h), 'entries=1 blobs=1 uploads=0 garbage=0 charged=12');
    assert.equal((await objects(h)).length, 2);

    // D1 fails the publication. The store can't tell this from the lost answer, so its value
    // stays until the bucket's lifecycle rule deletes it.
    const failing = failingStatements(original.INDEX, (sql) =>
      sql.startsWith('INSERT INTO entries'),
    );
    await assert.rejects(run(h, { ...original, INDEX: failing }, request('B')), {
      status: 503,
      code: 'unavailable',
    });
    assert.equal(await entriesOf(h, bytes('B')), null);
    assert.equal(await state(h), 'entries=1 blobs=1 uploads=0 garbage=0 charged=12');
    assert.equal((await objects(h)).length, 3);

    // A store that knows it published nothing deletes its value: here the policy changes while
    // the value arrives, and D1 answers that the guard refused the entry. When R2 fails the
    // deletion, the store still answers with its own error, and the value stays.
    const deletions: unknown[] = [];
    const bucket = replaced(original.ARTIFACTS, {
      put: async (key: string, value: ReadableStream<Uint8Array>) => {
        await h.db
          .prepare("UPDATE scopes SET policy_version = policy_version + 1 WHERE scope_id = 'test'")
          .run();
        return original.ARTIFACTS.put(key, value);
      },
      delete: async (keys: unknown) => {
        deletions.push(keys);
        throw new Error('Injected deletion failure');
      },
    });
    await assert.rejects(run(h, { ...original, ARTIFACTS: bucket }, request('C')), {
      status: 503,
      code: 'publication_guard',
    });
    // It deletes the one object it wrote: a store writes no blob.
    assert.equal(deletions.length, 1);
    assert.match(String(deletions[0]), /\/value$/);
    assert.equal((await objects(h)).length, 4);
    assert.ok((await objects(h)).includes(String(deletions[0])));
    assert.equal(await state(h), 'entries=1 blobs=1 uploads=0 garbage=0 charged=12');
  } finally {
    await h.close();
  }
});

test('a store or an upload that fails to clean up after itself logs that under its own operation', async () => {
  const h = await harness();
  const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
  try {
    const original = await bindings(h);
    const env = {
      ...original,
      INDEX: failingStatements(original.INDEX, (sql) => sql.startsWith('UPDATE uploads')),
      ARTIFACTS: replaced(original.ARTIFACTS, {
        put: async () => {
          throw new Error('Injected PUT failure');
        },
        delete: async () => {
          throw new Error('Injected deletion failure');
        },
      }),
    };
    // The warning of a write that fails, without the ID of its upload.
    const warned = async (request: Request, options?: Run) => {
      await assert.rejects(run(h, env, request, options), { status: 503, code: 'unavailable' });
      const lines = warn.mock.calls.splice(0).map(([line]) => JSON.parse(String(line)));
      assert.equal(lines.length, 1);
      const { operation, error } = lines[0];
      return { operation, error };
    };
    const value = () => storing(bytes('A'), bytes('value'));
    // A small store deletes its value, and a write that reserved ends its lease. `cleanup` is the
    // operation of a Cron run.
    assert.deepEqual(await warned(value()), { operation: 'store', error: 'delete_failed' });
    assert.deepEqual(await warned(value(), { limits: { ...defaults, unreserved: 0 } }), {
      operation: 'store',
      error: 'abandon_failed',
    });
    assert.deepEqual(await warned(uploading('archive', bytes('archive'))), {
      operation: 'upload',
      error: 'abandon_failed',
    });
  } finally {
    warn.mockRestore();
    await h.close();
  }
});

test('isolate admission bounds the writes and the reads it serves at once, each by its own count', async () => {
  const admission = new Admission({ writes: 3, reads: 4, writeWaitMs: 0, readWaitMs: 0 });
  const refused = { status: 503, code: 'concurrency_limit' };
  // A store and an upload are both a write, whatever their size: no write buffers its body.
  const writes = await Promise.all(Array.from({ length: 3 }, () => admission.acquire(true)));
  await assert.rejects(admission.acquire(true), refused);
  // Reads are admitted whatever the writes hold.
  const reads = await Promise.all(Array.from({ length: 4 }, () => admission.acquire(false)));
  await assert.rejects(admission.acquire(false), refused);
  // A release counts once.
  writes[0]!();
  writes[0]!();
  const write = await admission.acquire(true);
  await assert.rejects(admission.acquire(true), refused);
  // A slot that a read frees admits a read, and no write.
  reads[0]!();
  await assert.rejects(admission.acquire(true), refused);
  const read = await admission.acquire(false);
  await assert.rejects(admission.acquire(false), refused);
  for (const release of [write, read, ...writes, ...reads]) release();
  // Every slot is free again.
  const again = await Promise.all([
    ...Array.from({ length: 3 }, () => admission.acquire(true)),
    ...Array.from({ length: 4 }, () => admission.acquire(false)),
  ]);
  await assert.rejects(admission.acquire(true), refused);
  await assert.rejects(admission.acquire(false), refused);
  for (const release of again) release();
});

test('an isolate admits 32 writes and 32 reads at once', async () => {
  const admission = new Admission({ writeWaitMs: 0, readWaitMs: 0 });
  const filled = async (write: boolean) => {
    const held: (() => void)[] = [];
    while (held.length < 100) {
      const release = await admission.acquire(write).catch(() => null);
      if (!release) break;
      held.push(release);
    }
    return held;
  };
  const writes = await filled(true);
  assert.equal(writes.length, 32);
  // The reads have their own 32, beside the writes.
  const reads = await filled(false);
  assert.equal(reads.length, 32);
  for (const release of [...writes, ...reads]) release();
});

test('isolate admission makes a burst wait for a slot in turn', async () => {
  for (const write of [true, false]) {
    const admission = new Admission({
      writes: 2,
      reads: 2,
      writeWaitMs: 5000,
      readWaitMs: 5000,
      pollMs: 1,
    });
    const held = [await admission.acquire(write), await admission.acquire(write)];
    let active = 2,
      peak = 2,
      admitted = 0;
    const waiters = Array.from({ length: 6 }, async () => {
      const release = await admission.acquire(write);
      admitted++;
      active++;
      peak = Math.max(peak, active);
      await pause(5);
      active--;
      release();
    });
    await pause(10);
    // None is admitted while both slots are held.
    assert.equal(admitted, 0);
    for (const release of held) {
      active--;
      release();
    }
    await Promise.all(waiters);
    assert.equal(admitted, 6);
    assert.equal(peak, 2);
    assert.equal(active, 0);
    const again = await admission.acquire(write);
    again();
  }
});

test('a request that waits for a slot fails with 503 (concurrency_limit) when none frees in time, and holds no slot afterwards', async () => {
  for (const write of [true, false]) {
    // A write waits for 40 ms and a read for 20.
    const admission = new Admission({
      writes: 1,
      reads: 1,
      writeWaitMs: 40,
      readWaitMs: 20,
      pollMs: 1,
    });
    const held = await admission.acquire(write);
    const started = Date.now();
    await assert.rejects(admission.acquire(write), { status: 503, code: 'concurrency_limit' });
    const waited = Date.now() - started;
    assert.ok(waited >= (write ? 40 : 20), `${write ? 'A write' : 'A read'} waited ${waited} ms`);
    // The other kind of request has its own slot, and waits for nothing.
    (await admission.acquire(!write))();
    // A request cancelled while it waits fails with the request's own cause.
    const aborted = new AbortController();
    const waiting = admission.acquire(write, aborted.signal);
    await pause(5);
    aborted.abort();
    await assert.rejects(waiting, { status: 503, code: 'deadline' });
    held();
    // Neither request that left holds a slot: the next one is admitted at once.
    const next = await Promise.race([admission.acquire(write), pause(15).then(() => null)]);
    assert.ok(next, 'A request waited behind one that had left');
    next();
  }
});

test('a Worker serves 32 writes at once and makes the next one wait for a slot, while reads go on', async () => {
  // A deployment whose stores reserve over 64 KiB, so a row says that a store was admitted.
  const h = await harness({ log: true, limits: { unreserved: UNRESERVED } });
  try {
    const token = await h.token();
    // A write that waits checks for a slot every 50 ms, so one that waited did so for at least
    // that long. One admitted at once measures the time other requests took in between, a
    // millisecond or two.
    const poll = 50;
    // 16 uploads and 16 stores, each a byte short of its body: every one holds a slot while R2
    // waits for its last byte. Each reserves, so its row says that the Worker admitted it.
    const held: { rest: Uint8Array; write: Awaited<ReturnType<typeof connection>> }[] = [];
    for (let i = 0; i < 16; i++) {
      held.push({
        rest: bytes('b'),
        write: await connection(h, `PUT /projects/test/blob/held-${i}`, token, [
          'Content-Length: 2',
        ]),
      });
      held.push({
        rest: new Uint8Array(STATED - 1),
        write: await connection(h, 'POST /projects/test/store', token, [
          `Content-Length: ${STATED}`,
          `${KEY_HEADER}: ${Buffer.from(`held-${i}`).toString('base64url')}`,
        ]),
      });
    }
    for (const { write } of held) write.send(bytes('a'));
    await eventually(async () => (await counts(h)).uploads === 32, 'the 32 writes to reserve');

    // A store that arrives now has no slot.
    let answered = false;
    const waiting = h.store(bytes('A'), bytes('value')).then((response) => {
      answered = true;
      return response;
    });
    // Reads have slots of their own: a fetch is answered meanwhile, without a wait.
    const read = await h.fetch(bytes('A'));
    assert.equal(read.status, 404);
    await read.arrayBuffer();
    assert.ok(Number((await h.logged(read))['admission_ms']) < poll);
    await pause(200);
    assert.equal(answered, false);

    // One upload ends, and the store takes its slot.
    const finish = ({ rest, write }: (typeof held)[number]) => {
      write.send(rest);
      return write.end();
    };
    const first = await finish(held[0]!);
    assert.equal(first?.status, 200);
    const stored = await waiting;
    assert.equal(stored.status, 200);
    await stored.arrayBuffer();
    const waited = Number((await h.logged(stored))['admission_ms']);
    assert.ok(waited >= 150, `The store waited ${waited} ms for a slot`);

    // The 32 writes themselves were admitted together, whatever their kind and their length.
    const answers = [first, ...(await Promise.all(held.slice(1).map(finish)))];
    for (const answer of answers) {
      assert.equal(answer?.status, 200);
      const admitted = Number((await h.logged(answer!))['admission_ms']);
      assert.ok(admitted < poll, `One of the 32 writes waited ${admitted} ms`);
    }
    assert.equal(
      await state(h),
      `entries=17 blobs=0 uploads=16 garbage=0 charged=${16 * STATED + 5 + 16 * 2}`,
    );
  } finally {
    await h.close();
  }
});

// A deployment has the flags of `wrangler.jsonc`, with which a request's signal fires when its
// client leaves. One whose configuration is older than that flag gets no signal.
const deployments = [
  { signal: true, name: 'with a request signal', options: {} },
  {
    signal: false,
    name: 'without a request signal',
    options: { flags: ['nodejs_compat', 'disable_request_signal'] },
  },
];

for (const { signal, name, options } of deployments)
  test(`requests whose clients leave give their slots back and end their leases, ${name}`, async () => {
    const h = await harness({ ...options, clients: true, log: true });
    try {
      const stream = {
        Authorization: `Bearer ${await h.token()}`,
        'Content-Type': 'application/octet-stream',
      };
      // 32 fetches and 32 uploads hold every slot, each with a body that is still on its way.
      const clients: Promise<string>[] = [];
      for (let i = 0; i < 32; i++)
        clients.push(
          h.client('POST', 'fetch', { 'Content-Type': 'application/cbor' }, Uint8Array.of(0xa1)),
          h.client('PUT', `blob/left-${i}`, stream, bytes('part')),
        );
      await eventually(async () => (await counts(h)).uploads === 32, 'the 32 uploads to reserve');
      // A store waits for a slot, and its client leaves with the others.
      clients.push(h.client('POST', 'store', { ...stream, [KEY_HEADER]: 'QQ' }, bytes('value')));
      await pause(100);
      await h.leave();
      assert.deepEqual(await Promise.all(clients), Array(65).fill('left'));

      // The isolate serves the next read and the next write at once.
      const fetched = await h.fetch(bytes('A'));
      assert.equal(fetched.status, 404, await fetched.text());
      const stored = await h.store(bytes('A'), bytes('value'));
      assert.equal(stored.status, 200, await stored.text());
      for (const answer of [fetched, stored]) {
        const waited = Number((await h.logged(answer))['admission_ms']);
        assert.ok(waited < 2000, `A request waited ${waited} ms for a slot`);
      }
      await eventually(
        async () => (await uploadRows(h)).every((row) => row.ended === 1),
        'the leases to end',
      );
      assert.equal((await counts(h)).uploads, 32);
      if (!signal) return;
      // The signal takes the store out of the queue before it runs a query.
      const [waiting] = h
        .lines()
        .filter((line) => line['operation'] === 'store' && line['status'] === 503);
      assert.deepEqual([waiting?.['outcome'], waiting?.['d1_queries']], ['deadline', 0]);
    } finally {
      await h.close();
    }
  });

test('a write whose client leaves while D1 answers its reservation ends its lease', async () => {
  const h = await harness();
  try {
    const original = await bindings(h);
    const limits = { ...defaults, unreserved: 0 };
    for (const request of [
      uploading('archive', bytes('blob')),
      storing(bytes('A'), bytes('value')),
    ]) {
      // D1 adds the row, and the client leaves before the answer arrives.
      const client = new AbortController();
      const index = {
        prepare: (sql: string) => original.INDEX.prepare(sql),
        batch: async (statements: D1PreparedStatement[]) => {
          const results = await original.INDEX.batch(statements);
          client.abort();
          return results;
        },
      } as unknown as D1Database;
      await assert.rejects(
        run(h, { ...original, INDEX: index }, request, { limits, signal: client.signal }),
        { status: 503, code: 'deadline' },
      );
    }
    assert.deepEqual(await uploadRows(h), [
      { published: 0, named: 1, charged_bytes: 4, ended: 1 },
      { published: 0, named: 0, charged_bytes: 5, ended: 1 },
    ]);
    assert.deepEqual(await objects(h), []);
  } finally {
    await h.close();
  }
});

for (const { name, options } of deployments)
  test(`a request that loads the keys of GitHub and whose client leaves loads them for the next write, ${name}`, async () => {
    const segment = (value: unknown) => Buffer.from(JSON.stringify(value)).toString('base64url');
    // A store with a valid token, and an anonymous download with a made-up one.
    for (const loading of ['store', 'download']) {
      const h = await harness({ ...options, clients: true, readLimit: 1000, jwksDelayMs: 300 });
      try {
        const left =
          loading === 'store'
            ? h.client(
                'POST',
                'store',
                {
                  Authorization: `Bearer ${await h.token()}`,
                  'Content-Type': 'application/octet-stream',
                  [KEY_HEADER]: 'QQ',
                },
                bytes('value'),
              )
            : h.client('GET', 'blob/none', {
                Authorization: `Bearer ${segment({ alg: 'RS256', kid: 'x' })}.e30.e30`,
              });
        await eventually(async () => h.jwksRequests() === 1, 'the request for the keys');
        await h.leave();
        assert.equal(await left, 'left', loading);
        // The next store finds the keys, and GitHub gets no second request for them.
        const stored = await h.store(bytes('B'), bytes('value'));
        assert.equal(stored.status, 200, `${loading}: ${await stored.text()}`);
        assert.equal(h.jwksRequests(), 1, loading);
      } finally {
        await h.close();
      }
    }
  });

test('an attempt to load the keys of GitHub that never ended has no cooldown, and the next one gets its whole five seconds', async () => {
  const { publicKey } = await generateKeyPair('RS256');
  const jwks = { keys: [{ ...(await exportJWK(publicKey)), kid: 'k', alg: 'RS256' }] };
  const started = Date.now();
  const at = (now: number) =>
    void vi.useFakeTimers({ toFake: ['Date', 'setTimeout', 'clearTimeout'], now });
  // On Workers, jose shares no attempt between requests.
  vi.stubGlobal('WebSocketPair', class {});
  let requests = 0;
  let answer = (): Promise<Response> => new Promise(() => {});
  vi.stubGlobal('fetch', () => {
    requests++;
    return answer();
  });
  try {
    at(started);
    const keys = githubKeys();
    const load = async () => keys({ alg: 'RS256', kid: 'k' }, { payload: '', signature: '' });
    // The runtime drops the request that makes the first attempt: neither its fetch nor a timer
    // of it ever ends. The next line replaces the timers it waits for.
    void load().catch(() => {});
    assert.equal(requests, 1);
    vi.useRealTimers();
    at(started + 1000);
    // A request that needs keys a second later waits until the attempt is over for sure, and
    // makes its own. GitHub answers that one after four seconds.
    answer = () => new Promise((resolve) => setTimeout(() => resolve(Response.json(jwks)), 4000));
    const loaded = load();
    await vi.advanceTimersByTimeAsync(4000);
    assert.equal(requests, 1);
    await vi.advanceTimersByTimeAsync(1000);
    assert.equal(requests, 2);
    await vi.advanceTimersByTimeAsync(4000);
    assert.equal(((await loaded) as CryptoKey).type, 'public');
  } finally {
    vi.useRealTimers();
    vi.unstubAllGlobals();
  }
});

// The Worker's handler, with a D1 that never answers: a request that got a slot holds it until its
// deadline. The tests move its clock.
function stalled() {
  const never = () => new Promise(() => {});
  const statement = { bind: () => statement, all: never, first: never, run: never };
  const env = {
    INDEX: { prepare: () => statement, batch: never },
    LIMITS: '{}',
    NAMESPACES: '["test"]',
    LOG_SAMPLE_RATE: '1',
  } as unknown as Env;
  const ctx = { waitUntil: () => {} } as unknown as ExecutionContext;
  const lines: Record<string, unknown>[] = [];
  vi.useFakeTimers({ toFake: ['Date', 'setTimeout', 'clearTimeout'] });
  const log = vi.spyOn(console, 'log').mockImplementation((line) => {
    lines.push(JSON.parse(line));
  });
  return {
    // The answer to a request, and how long it took.
    async answer(request: Request) {
      const started = Date.now();
      request.headers.set('VP-Remote-Cache-Protocol', '2');
      const response = await worker.fetch(request as Parameters<typeof worker.fetch>[0], env, ctx);
      return { text: await response.text(), ms: Date.now() - started };
    },
    lines,
    restore() {
      log.mockRestore();
      vi.useRealTimers();
    },
  };
}
const downloading = () => new Request('https://cache.example.com/projects/test/blob/archive');

test('a read ends after 15 seconds and a write after two minutes', async () => {
  const handler = stalled();
  try {
    const answers = [
      fetchRequest(bytes('A')),
      downloading(),
      storing(bytes('A'), bytes('value')),
      uploading('archive', bytes('archive')),
    ].map((request) => handler.answer(request));
    await vi.advanceTimersByTimeAsync(120_000);
    const text = 'Service unavailable (deadline)';
    assert.deepEqual(
      await Promise.all(answers),
      [15_000, 15_000, 120_000, 120_000].map((ms) => ({ text, ms })),
    );
  } finally {
    handler.restore();
  }
});

test('a read waits 10 seconds for a slot and a write 30, and the log of a request that got none states the wait', async () => {
  const handler = stalled();
  try {
    for (const { request, wait } of [
      { request: downloading, wait: 10_000 },
      { request: () => uploading('archive', bytes('archive')), wait: 30_000 },
    ]) {
      const held = Array.from({ length: 32 }, () => handler.answer(request()));
      const refused = handler.answer(request());
      await vi.advanceTimersByTimeAsync(wait);
      assert.deepEqual(await refused, {
        text: 'Service unavailable (concurrency_limit)',
        ms: wait,
      });
      const line = handler.lines.at(-1)!;
      assert.deepEqual([line['outcome'], line['admission_ms']], ['concurrency_limit', wait]);
      await vi.advanceTimersByTimeAsync(120_000);
      await Promise.all(held);
    }
  } finally {
    handler.restore();
  }
});

test("a fetch's body has five seconds to arrive, and one that fails is a 503", async () => {
  const handler = stalled();
  try {
    const fetching = (source: UnderlyingSource<Uint8Array>) =>
      new Request('https://cache.example.com/projects/test/fetch', {
        method: 'POST',
        headers: { 'Content-Type': 'application/cbor' },
        body: new ReadableStream(source),
        duplex: 'half',
      } as RequestInit);
    // The first byte of a body, and no other.
    let cancelled = false;
    const answer = handler.answer(
      fetching({
        start: (controller) => controller.enqueue(Uint8Array.of(0xa1)),
        cancel: () => {
          cancelled = true;
        },
      }),
    );
    await vi.advanceTimersByTimeAsync(15_000);
    assert.deepEqual(await answer, { text: 'Service unavailable (deadline)', ms: 5000 });
    assert.equal(cancelled, true);
    // A body fails when its client leaves.
    assert.deepEqual(
      await handler.answer(
        fetching({ start: (controller) => controller.error(new Error('The client left')) }),
      ),
      { text: 'Service unavailable (unavailable)', ms: 0 },
    );
  } finally {
    handler.restore();
  }
});

test('isolate admission stops waiting when the request is cancelled or reaches its deadline', async () => {
  for (const write of [true, false]) {
    // A waiting request checks for a slot again in ten seconds. Its signal wakes it before that.
    const admission = new Admission({
      writes: 4,
      reads: 4,
      writeWaitMs: 60_000,
      readWaitMs: 60_000,
      pollMs: 10_000,
    });
    const held = await Promise.all(Array.from({ length: 4 }, () => admission.acquire(write)));
    const deadline = new Deadline(20);
    const started = Date.now();
    try {
      await assert.rejects(admission.acquire(write, deadline.abortSignal), {
        status: 503,
        code: 'deadline',
      });
      assert.ok(Date.now() - started < 5000, 'The request waited for its next check');
      // A request that is over when it arrives takes no slot, even a free one.
      held[0]!();
      await assert.rejects(admission.acquire(write, deadline.abortSignal), {
        status: 503,
        code: 'deadline',
      });
    } finally {
      deadline.dispose();
    }
    // The slot it didn't take is free for the next request, and only that one.
    const next = await admission.acquire(write);
    const none = new AbortController();
    const waiting = admission.acquire(write, none.signal);
    none.abort();
    await assert.rejects(waiting, { status: 503, code: 'deadline' });
    for (const release of [next, ...held]) release();
  }
});

test('a 503 response names its cause', async () => {
  const unavailable = errorResponse(new HttpError(503, 'concurrency_limit'));
  assert.equal(unavailable.status, 503);
  assert.equal(unavailable.headers.get('Retry-After'), '60');
  assert.equal(await unavailable.text(), 'Service unavailable (concurrency_limit)');
  for (const cause of ['capacity', 'publication_guard', 'deadline', 'unavailable'])
    assert.equal(
      await errorResponse(new HttpError(503, cause)).text(),
      `Service unavailable (${cause})`,
    );
  // Other statuses have one cause each, and name none.
  const refused = errorResponse(new HttpError(403, 'write_policy'));
  assert.equal(refused.headers.get('Retry-After'), null);
  assert.equal(await refused.text(), 'Write not permitted');
  assert.equal(await errorResponse(new HttpError(404, 'blob_missing')).text(), 'Not found');
  assert.equal(
    await errorResponse(new HttpError(411, 'length_required')).text(),
    'Length required',
  );
  assert.equal(await errorResponse(new Error('internal')).text(), 'Operation failed');
});
