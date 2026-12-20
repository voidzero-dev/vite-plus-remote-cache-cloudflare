import assert from 'node:assert/strict';
import { test } from 'vite-plus/test';
import { encode } from 'cborg';
import { harness, bytes, blobName, decodeResponse, eventually, recount } from './helpers.ts';
import {
  binary,
  cleanup,
  dropBlob,
  getScope,
  publish,
  reserve,
  unreserved,
} from '../src/database.ts';
import { store } from '../src/store.ts';
import { fetchEntries } from '../src/fetch.ts';
import { defaults, objectAge } from '../src/limits.ts';
import { Deadline } from '../src/streams.ts';
import { Observations } from '../src/observations.ts';
import { Admission, storeBytes } from '../src/admission.ts';
import { errorResponse, HttpError } from '../src/errors.ts';

type Harness = Awaited<ReturnType<typeof harness>>;
// Limits under which every value is an R2 object, however short. By default a value of at most
// 4 KiB lives in its entry's row. The tests that use these limits fail, delay or delete value
// objects: `inObjects` is for the Worker a harness runs, and `objectLimits` for a store that a
// test runs itself.
const objectLimits = { ...defaults, inline: 0 };
const inObjects = { limits: { inline: 0 } };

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

// An R2 binding whose multipart aborts reject with the given binding error message.
function failingAbort(bucket: R2Bucket, message: string): R2Bucket {
  return replaced(bucket, {
    resumeMultipartUpload: () => ({
      abort: async () => {
        throw new Error(message);
      },
    }),
  });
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

// What a verified token gives a store: its expiry and its repository.
const writer = () => ({ exp: Math.floor(Date.now() / 1000) + 300, repository_id: '123' });

// A store request as the Worker receives it, with its length stated.
async function storeRequest(
  metadata: Record<string, unknown>,
  blob?: Uint8Array,
): Promise<Request> {
  const form = new FormData();
  form.append('metadata', new Blob([encode(metadata)], { type: 'application/cbor' }));
  if (blob) form.append('blob', new Blob([blob], { type: 'application/octet-stream' }));
  const url = 'https://cache.example.com/projects/test/store';
  const framed = new Request(url, { method: 'POST', body: form });
  const body = await framed.arrayBuffer();
  return new Request(url, {
    method: 'POST',
    headers: {
      'Content-Type': framed.headers.get('Content-Type')!,
      'Content-Length': String(body.byteLength),
    },
    body,
  });
}

// A store request whose body arrives as `source` gives it, under a stated length that the test's
// body never reaches.
function streamedStore(source: UnderlyingSource<Uint8Array>, length?: number): Request {
  const init = {
    method: 'POST',
    headers: {
      'Content-Type': 'multipart/form-data; boundary=x',
      ...(length === undefined ? {} : { 'Content-Length': String(length) }),
    },
    // Pull only when the parser reads.
    body: new ReadableStream(source, { highWaterMark: 0 }),
    duplex: 'half',
  };
  return new Request('https://cache.example.com/projects/test/store', init);
}

// A fetch request for `keys` as the Worker receives it.
const fetchRequest = (...keys: Uint8Array[]) =>
  new Request('https://cache.example.com/projects/test/fetch', {
    method: 'POST',
    headers: { 'Content-Type': 'application/cbor' },
    body: encode({ keys }),
  });

// Run a store against `env` as the Worker does once it verified the token, and wait for the work
// it left for after the response.
async function runStore(
  h: Harness,
  env: Env,
  request: Request,
  limits = defaults,
): Promise<Response> {
  const pending: Promise<unknown>[] = [];
  const deadline = new Deadline(30000);
  try {
    return await store(
      request,
      env,
      { waitUntil: (promise) => pending.push(promise) },
      await getScope(h.db, 'test'),
      writer(),
      limits,
      deadline,
      new Observations(),
    );
  } finally {
    await Promise.all(pending);
    deadline.dispose();
  }
}

// Add an entry without objects, last used `age` seconds ago.
async function addEntry(h: Harness, scope: string, key: string, size: number, age = 0) {
  const upload = await reserve(h.db, await getScope(h.db, scope), writer(), size);
  await publish(h.db, upload, { key: bytes(key), valueSize: size, blob: null, blobSize: null });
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

test('a miss reads no object, and a value that is resized or unreadable fails the whole fetch', async () => {
  const h = await harness(inObjects);
  try {
    const original = await h.mf.getBindings<Env>();
    const first = Uint8Array.of(0, 255),
      second = new Uint8Array();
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
  const h = await harness(inObjects);
  try {
    const original = await h.mf.getBindings<Env>();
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
  const h = await harness({ limits: { answer: 11, inline: 0 } });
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
  const h = await harness(inObjects);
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

test('R2 PUT, multipart creation, part, completion, and multipart-ID recording failures leave no entry and no blob: a small store deletes what it wrote, and Cron removes what a store that reserved wrote', async () => {
  const h = await harness(inObjects);
  try {
    const archive = bytes('old archive');
    assert.equal(
      (await h.store(bytes('A'), bytes('old'), archive, { blobName: 'archive' })).status,
      200,
    );
    const blobs = async () =>
      (await h.db.prepare('SELECT name, object, size FROM blobs').all()).results;
    const held = await blobs();
    const original = await h.mf.getBindings<Env>();
    const multipartUploads: { key: string; uploadId: string }[] = [];
    const uploads: Record<string, unknown>[] = [];
    let charged = 3 + archive.length;
    // A store with one PUT for its blob sends new bytes for the name the namespace holds, and a
    // store with a multipart upload sends a blob under a new name. `refused` is a PUT that R2
    // answers with null.
    for (const [failure, error] of [
      ['value', { message: 'Injected PUT failure' }],
      ['blob', { message: 'Injected PUT failure' }],
      ['refused', { status: 503, code: 'unavailable' }],
      ['create', { message: 'Injected multipart creation failure' }],
      ['part', { message: 'Injected part failure' }],
      ['complete', { message: 'Injected completion failure' }],
      ['record', { status: 503, code: 'unavailable' }],
    ] as const) {
      const bucket = replaced(original.ARTIFACTS, {
        put: async (key: string, value: ArrayBufferView) => {
          if (key.endsWith(`/${failure}`)) throw new Error('Injected PUT failure');
          if (failure === 'refused' && key.endsWith('/blob')) return null;
          return original.ARTIFACTS.put(key, value);
        },
        createMultipartUpload: async (key: string) => {
          if (failure === 'create') throw new Error('Injected multipart creation failure');
          const upload = await original.ARTIFACTS.createMultipartUpload(key);
          multipartUploads.push({ key, uploadId: upload.uploadId });
          // The store's lease ends before it records the multipart upload's ID.
          if (failure === 'record')
            await h.db
              .prepare(
                'UPDATE uploads SET lease_until = unixepoch() WHERE lease_until > unixepoch()',
              )
              .run();
          return {
            key: upload.key,
            uploadId: upload.uploadId,
            abort: () => upload.abort(),
            uploadPart: async (number: number, value: ArrayBufferView) => {
              if (failure === 'part') throw new Error('Injected part failure');
              return upload.uploadPart(number, value);
            },
            complete: async (parts: R2UploadedPart[]) => {
              if (failure === 'complete') throw new Error('Injected completion failure');
              return upload.complete(parts);
            },
          };
        },
      });
      // A blob of more than one part takes a multipart upload.
      const multipart = ['create', 'part', 'complete', 'record'].includes(failure);
      const request = await storeRequest(
        { key: bytes('A'), value: bytes('new'), blob: multipart ? 'large' : 'archive' },
        new Uint8Array(multipart ? 5 * 1024 * 1024 + 1 : 4).fill(1),
      );
      const length = Number(request.headers.get('Content-Length'));
      await assert.rejects(
        runStore(h, { ...original, ARTIFACTS: bucket }, request, objectLimits),
        error,
        failure,
      );

      // The key keeps its one entry, the held name its old bytes, and no name is added.
      assert.deepEqual(
        await entriesOf(h, bytes('A')),
        [{ value: bytes('old'), blob: 'archive' }],
        failure,
      );
      assert.deepEqual(await blobs(), held);
      assert.deepEqual(await download(h, 'archive'), archive);
      assert.equal((await h.blob('large')).status, 404);
      // A store with a multipart upload reserved its request's length, which stays charged. Its
      // upload stays until Cron removes it, and published nothing: no entry names its value
      // object. The lease has ended, and the upload keeps the ID of a multipart upload that it
      // recorded.
      // The request of a store with one PUT is a few hundred bytes. It has no upload, and deleted
      // the objects it wrote.
      if (multipart) {
        charged += length;
        uploads.push({
          published: 0,
          charged_bytes: length,
          ended: 1,
          multipart: Number(failure === 'part' || failure === 'complete'),
        });
      }
      // The old value and blob, and the value of each store that reserved.
      assert.equal((await objects(h)).length, 2 + uploads.length, failure);
      // The table keeps no order of insertion, so the rows are compared as a set.
      const rows = (list: unknown[]) => list.map((row) => JSON.stringify(row)).sort();
      assert.deepEqual(
        rows(
          (
            await h.db
              .prepare(`SELECT (SELECT count(*) FROM entries e WHERE e.value_object = uploads.value_object) AS published,
              charged_bytes, lease_until <= unixepoch() AS ended,
              multipart_id IS NOT NULL AS multipart FROM uploads`)
              .all()
          ).results,
        ),
        rows(uploads),
        failure,
      );
      assert.equal(
        await state(h),
        `entries=1 blobs=1 uploads=${uploads.length} garbage=0 charged=${charged}`,
      );
    }
    assert.equal(uploads.length, 4);
    assert.equal(multipartUploads.length, 3);

    // Inside the grace period Cron leaves the uploads. After it, Cron removes them with their
    // objects, and aborts the multipart uploads.
    await h.cron();
    assert.equal((await counts(h)).uploads, 4);
    await h.db.prepare('UPDATE uploads SET lease_until = 0').run();
    await h.cron();
    assert.equal(
      await state(h),
      `entries=1 blobs=1 uploads=0 garbage=0 charged=${3 + archive.length}`,
    );
    assert.equal((await objects(h)).length, 2);
    for (const { key, uploadId } of multipartUploads)
      await assert.rejects(
        original.ARTIFACTS.resumeMultipartUpload(key, uploadId).uploadPart(2, new Uint8Array(1)),
        /\(10024\)$/,
      );
    assert.deepEqual(await entriesOf(h, bytes('A')), [{ value: bytes('old'), blob: 'archive' }]);
    assert.deepEqual(await download(h, 'archive'), archive);
  } finally {
    await h.close();
  }
});

test('a failed R2 delete keeps the garbage rows, and the next run deletes their objects', async () => {
  const h = await harness(inObjects);
  try {
    await h.db.prepare("UPDATE scopes SET entries_per_key = 1 WHERE scope_id = 'test'").run();
    assert.equal((await h.store(bytes('A'), bytes('old'), bytes('blob'))).status, 200);
    assert.equal((await h.store(bytes('A'), bytes('new'))).status, 200);
    // The old entry left with its blob. Their two objects wait in `garbage`, no longer charged.
    const dropped = 'entries=1 blobs=0 uploads=0 garbage=2 charged=3';
    assert.equal(await state(h), dropped);
    assert.equal((await objects(h)).length, 3);
    await h.db.prepare('UPDATE garbage SET delete_after = 0').run();

    const original = await h.mf.getBindings<Env>();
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
  const h = await harness(inObjects);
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
  const h = await harness(inObjects);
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
    const original = await h.mf.getBindings<Env>();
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
  const h = await harness(inObjects);
  try {
    // The namespace takes one entry.
    await h.db.prepare("UPDATE scopes SET entry_limit = 1 WHERE scope_id = 'test'").run();
    assert.equal((await h.store(bytes('A'), bytes('old'))).status, 200);
    const old = await objectOf(h, bytes('A'));
    await h.db.prepare('UPDATE entries SET used_at = 0').run();
    const original = await h.mf.getBindings<Env>();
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

test('cleanup removes an upload whose recorded multipart upload R2 can no longer abort', async () => {
  const h = await harness();
  try {
    // The store completed its multipart upload and then stopped before publication. R2 reports
    // that the upload no longer exists.
    const upload = await reserve(h.db, await getScope(h.db, 'test'), writer(), 100);
    await h.bucket.put(upload.value_object, 'value');
    await h.bucket.put(upload.blob_object, 'blob');
    await h.db.prepare("UPDATE uploads SET multipart_id = 'completed', lease_until = 0").run();
    assert.equal(await state(h), 'entries=0 blobs=0 uploads=1 garbage=0 charged=100');
    const original = await h.mf.getBindings<Env>();
    await cleanup({
      ...original,
      ARTIFACTS: failingAbort(
        original.ARTIFACTS,
        'abortMultipartUpload: The specified multipart upload does not exist. (10024)',
      ),
    });
    assert.equal(await state(h), 'entries=0 blobs=0 uploads=0 garbage=0 charged=0');
    assert.deepEqual(await objects(h), []);
  } finally {
    await h.close();
  }
});

test('cleanup keeps an upload, its charge and its multipart ID when the abort fails transiently', async () => {
  const h = await harness();
  try {
    const original = await h.mf.getBindings<Env>();
    const part = 5 * 1024 * 1024;
    const scope = await getScope(h.db, 'test');
    const upload = await reserve(h.db, scope, writer(), part);
    const multipartUpload = await original.ARTIFACTS.createMultipartUpload(upload.blob_object);
    const uploaded = await multipartUpload.uploadPart(1, new Uint8Array(part));
    await h.db
      .prepare('UPDATE uploads SET multipart_id = ? WHERE upload_id = ?')
      .bind(multipartUpload.uploadId, upload.upload_id)
      .run();
    // Another abandoned upload, without a multipart upload.
    const other = await reserve(h.db, scope, writer(), 100);
    await h.bucket.put(other.value_object, 'value');
    await h.db.prepare('UPDATE uploads SET lease_until = 0').run();
    const remaining = async () =>
      (await h.db.prepare('SELECT upload_id, multipart_id, charged_bytes FROM uploads').all())
        .results;

    await cleanup({
      ...original,
      ARTIFACTS: failingAbort(
        original.ARTIFACTS,
        'abortMultipartUpload: We encountered an internal error. Please try again. (10001)',
      ),
    });
    assert.deepEqual(await remaining(), [
      { upload_id: upload.upload_id, multipart_id: multipartUpload.uploadId, charged_bytes: part },
    ]);
    // The failed abort of one upload doesn't keep the other.
    assert.equal(await h.bucket.head(other.value_object), null);
    assert.equal((await counts(h)).charged, part);

    // The multipart upload still exists, so a retry aborts it, removes the upload, and releases
    // the charge.
    await cleanup(original);
    assert.deepEqual(await remaining(), []);
    assert.equal((await counts(h)).charged, 0);
    await assert.rejects(
      original.ARTIFACTS.resumeMultipartUpload(
        upload.blob_object,
        multipartUpload.uploadId,
      ).complete([uploaded]),
    );
  } finally {
    await h.close();
  }
});

test('a Cron run shares its batch among the namespaces that have entries to remove', async () => {
  const h = await harness();
  try {
    const env = { ...(await h.mf.getBindings<Env>()), GC_BATCH_SIZE: '16' };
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
    const original = await h.mf.getBindings<Env>();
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
  const h = await harness(inObjects);
  try {
    assert.equal((await h.store(bytes('A'), bytes('old'), bytes('blob'))).status, 200);
    assert.equal((await h.store(bytes('B'), bytes('kept'))).status, 200);
    const blob = await h.db.prepare('SELECT object FROM blobs').first<{ object: string }>();
    const kept = await objectOf(h, bytes('B'));
    await h.db.prepare("UPDATE entries SET used_at = 0 WHERE key = CAST('A' AS BLOB)").run();
    const before = 'entries=2 blobs=1 uploads=0 garbage=0 charged=11';
    assert.equal(await state(h), before);

    const original = await h.mf.getBindings<Env>();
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
    const original = await h.mf.getBindings<Env>();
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
    const original = await h.mf.getBindings<Env>();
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
    const original = await h.mf.getBindings<Env>();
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

// Run a store whose request `signal` cancels, and wait for the work it left for after the response.
async function cancelledStore(h: Harness, request: Request, signal: AbortSignal): Promise<number> {
  const pending: Promise<unknown>[] = [];
  const deadline = new Deadline(10000, signal);
  try {
    await assert.rejects(
      store(
        request,
        await h.mf.getBindings<Env>(),
        { waitUntil: (promise) => pending.push(promise) },
        await getScope(h.db, 'test'),
        writer(),
        defaults,
        deadline,
        new Observations(),
      ),
      { status: 503, code: 'deadline' },
    );
    await Promise.all(pending);
    return pending.length;
  } finally {
    deadline.dispose();
  }
}

test('a store without a stated length is refused with 411 before it reads its body or reserves', async () => {
  const h = await harness();
  try {
    const pending: Promise<unknown>[] = [];
    const deadline = new Deadline(10000);
    let pulled = false;
    const request = streamedStore({
      pull() {
        pulled = true;
      },
    });
    assert.equal(request.headers.has('Content-Length'), false);
    try {
      await assert.rejects(
        store(
          request,
          await h.mf.getBindings<Env>(),
          { waitUntil: (promise) => pending.push(promise) },
          await getScope(h.db, 'test'),
          writer(),
          defaults,
          deadline,
          new Observations(),
        ),
        { status: 411, code: 'length_required' },
      );
      assert.equal(pulled, false);
      // No upload exists, so the store leaves no lease to end.
      assert.deepEqual(pending, []);
      assert.equal(await state(h), 'entries=0 blobs=0 uploads=0 garbage=0 charged=0');
      assert.deepEqual(await objects(h), []);
    } finally {
      deadline.dispose();
    }
  } finally {
    await h.close();
  }
});

test('a request whose body is shorter or longer than the length it states is refused, before it reserves when no blob came', async () => {
  const h = await harness();
  try {
    const env = await h.mf.getBindings<Env>();
    // A store of `A` whose stated length is `difference` more than its body.
    const misstated = async (difference: number, blob?: Uint8Array) => {
      const exact = await storeRequest(
        { key: bytes('A'), value: bytes('value'), ...(blob ? { blob: 'archive' } : {}) },
        blob,
      );
      const body = await exact.arrayBuffer();
      return new Request(exact.url, {
        method: 'POST',
        headers: {
          'Content-Type': exact.headers.get('Content-Type')!,
          'Content-Length': String(body.byteLength + difference),
        },
        body,
      });
    };
    await assert.rejects(runStore(h, env, await misstated(1)), {
      status: 400,
      code: 'invalid_request',
    });
    await assert.rejects(runStore(h, env, await misstated(-1)), {
      status: 413,
      code: 'size_limit',
    });
    assert.equal(await state(h), 'entries=0 blobs=0 uploads=0 garbage=0 charged=0');
    assert.deepEqual(await objects(h), []);

    // With a blob, the store has reserved the stated length and written its objects when the body
    // ends early. The upload waits for Cron. The limits make a request this short reserve: by
    // default it reserves nothing.
    const request = await misstated(1, bytes('bytes'));
    const stated = Number(request.headers.get('Content-Length'));
    await assert.rejects(runStore(h, env, request, { ...objectLimits, unreserved: 1 }), {
      status: 400,
      code: 'invalid_request',
    });
    assert.equal(await state(h), `entries=0 blobs=0 uploads=1 garbage=0 charged=${stated}`);
    assert.equal((await objects(h)).length, 2);
    await h.db.prepare('UPDATE uploads SET lease_until = 0').run();
    await h.cron();
    assert.equal(await state(h), 'entries=0 blobs=0 uploads=0 garbage=0 charged=0');
    assert.deepEqual(await objects(h), []);
  } finally {
    await h.close();
  }
});

// A stated length one byte over what a store sends without a reservation: a store that states it
// reserves it.
const STATED = defaults.unreserved + 1;

test('a request cancelled before its first part arrives reserves nothing', async () => {
  const h = await harness();
  try {
    const controller = new AbortController();
    let cancelled = false;
    const request = streamedStore(
      {
        pull() {
          controller.abort();
        },
        cancel() {
          cancelled = true;
        },
      },
      STATED,
    );
    assert.equal(await cancelledStore(h, request, controller.signal), 0);
    assert.equal(cancelled, true);
    assert.equal(await state(h), 'entries=0 blobs=0 uploads=0 garbage=0 charged=0');
    assert.deepEqual(await objects(h), []);
  } finally {
    await h.close();
  }
});

test('a request cancelled while its blob arrives publishes nothing, and its upload keeps the stated length reserved for Cron', async () => {
  const h = await harness();
  try {
    const controller = new AbortController();
    let cancelled = false;
    let pulls = 0;
    // The blob part comes first, so the store reserves when the part starts.
    const request = streamedStore(
      {
        pull(stream) {
          if (pulls++ > 0) return controller.abort();
          stream.enqueue(
            bytes(
              '--x\r\nContent-Disposition: form-data; name="blob"\r\nContent-Type: application/octet-stream\r\n\r\nthe first bytes of an archive',
            ),
          );
        },
        cancel() {
          cancelled = true;
        },
      },
      STATED,
    );
    assert.equal(await cancelledStore(h, request, controller.signal), 1);
    assert.equal(cancelled, true);
    // The upload keeps its charge, and its lease ended when the store stopped.
    assert.deepEqual(
      await h.db
        .prepare(
          'SELECT charged_bytes, lease_until <= unixepoch() AS ended, multipart_id FROM uploads',
        )
        .first(),
      { charged_bytes: STATED, ended: 1, multipart_id: null },
    );
    assert.equal(await state(h), `entries=0 blobs=0 uploads=1 garbage=0 charged=${STATED}`);
    assert.deepEqual(await objects(h), []);

    await h.db.prepare('UPDATE uploads SET lease_until = 0').run();
    await h.cron();
    assert.equal(await state(h), 'entries=0 blobs=0 uploads=0 garbage=0 charged=0');
  } finally {
    await h.close();
  }
});

test('a disabled namespace or deployment, a policy change, or an expired token or lease stops a pending publication', async () => {
  const h = await harness();
  try {
    const entry = { key: bytes('A'), valueSize: 3, blob: null, blobSize: null };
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

test('a store whose namespace stops writes while it uploads publishes nothing, and Cron removes what it wrote', async () => {
  const h = await harness(inObjects);
  try {
    const original = await h.mf.getBindings<Env>();
    const bucket = replaced(original.ARTIFACTS, {
      put: async (key: string, value: ArrayBufferView) => {
        await h.db.prepare("UPDATE scopes SET writes_enabled = 0 WHERE scope_id = 'test'").run();
        return original.ARTIFACTS.put(key, value);
      },
    });
    // The blob takes a multipart upload, which completes before publication is refused.
    const request = await storeRequest(
      { key: bytes('A'), value: bytes('new'), blob: 'archive' },
      new Uint8Array(5 * 1024 * 1024 + 1).fill(1),
    );
    const length = Number(request.headers.get('Content-Length'));
    await assert.rejects(runStore(h, { ...original, ARTIFACTS: bucket }, request, objectLimits), {
      status: 503,
      code: 'publication_guard',
    });

    assert.equal(await state(h), `entries=0 blobs=0 uploads=1 garbage=0 charged=${length}`);
    assert.equal((await h.fetch(bytes('A'))).status, 404);
    assert.equal((await h.blob('archive')).status, 404);
    const upload = await h.db
      .prepare('SELECT value_object, blob_object, multipart_id FROM uploads')
      .first<{ value_object: string; blob_object: string; multipart_id: string | null }>();
    assert.ok(upload!.multipart_id);
    assert.deepEqual(await objects(h), [upload!.blob_object, upload!.value_object].sort());

    await h.db.prepare('UPDATE uploads SET lease_until = 0').run();
    await h.cron();
    assert.equal(await state(h), 'entries=0 blobs=0 uploads=0 garbage=0 charged=0');
    assert.deepEqual(await objects(h), []);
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
      blobSize: null,
    });
    assert.equal(await state(h), 'entries=85 blobs=1 uploads=0 garbage=362 charged=1994');
    assert.deepEqual((await keysOf(h)).slice(0, 2), ['new', 'plain-0017']);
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
      { key: bytes('third'), valueSize: 1, blob: null, blobSize: null },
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
        blobSize: null,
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

test('a D1 failure is a 503, and a publication that fails adds no entry', async () => {
  const h = await harness();
  try {
    const original = await h.mf.getBindings<Env>();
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
      publish(failing, upload, { key: bytes('B'), valueSize: 3, blob: null, blobSize: null }),
      refused,
    );
    assert.deepEqual(await keysOf(h), ['A']);
    assert.equal(await state(h), 'entries=1 blobs=0 uploads=1 garbage=0 charged=105');
  } finally {
    await h.close();
  }
});

test('a store that names a blob gets 404 when the last entry that named it was dropped before publication', async () => {
  const h = await harness(inObjects);
  try {
    const original = await h.mf.getBindings<Env>();
    const archive = bytes('archive');
    const name = await blobName(archive);
    assert.equal((await h.store(bytes('A'), bytes('first'), archive)).status, 200);
    assert.equal(
      (await h.store(bytes('B'), bytes('second'), undefined, { blobName: name })).status,
      200,
    );
    // A store that names the blob without bytes. Entries leave while it writes its value.
    const sharing = async (key: string, drop: string) =>
      runStore(
        h,
        {
          ...original,
          ARTIFACTS: replaced(original.ARTIFACTS, {
            put: async (object: string, value: ArrayBufferView) => {
              await h.db.prepare(drop).run();
              return original.ARTIFACTS.put(object, value);
            },
          }),
        },
        await storeRequest({ key: bytes(key), value: bytes('new'), blob: name }),
        objectLimits,
      );

    // Another entry still names the blob, so it stays and gains the store's entry.
    const stored = await sharing('C', "DELETE FROM entries WHERE key = CAST('A' AS BLOB)");
    assert.equal(stored.status, 200);
    assert.deepEqual(await keysOf(h), ['B', 'C']);
    assert.deepEqual(await entriesOf(h, bytes('C')), [{ value: bytes('new'), blob: name }]);
    assert.equal((await counts(h)).blobs, 1);

    // The last entries that name the blob leave, and the blob with them. The store learns it at
    // its publication, and deletes the value it wrote.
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
    const archive = bytes('archive');
    const name = await blobName(archive);
    assert.equal((await h.store(bytes('A'), bytes('first'), archive)).status, 200);
    const scope = await getScope(h.db, 'test');
    const sharing = () => reserve(h.db, scope, writer(), 100, undefined, name);
    // The namespace holds the blob when the store reserves.
    const upload = await sharing();
    // The purge's marker alone, without the policy change that the operator makes with it: the
    // check of the blob is what refuses the entry.
    await h.db.prepare("UPDATE scopes SET purged_at = unixepoch() WHERE scope_id = 'test'").run();
    await assert.rejects(
      publish(h.db, upload, { key: bytes('B'), valueSize: 3, blob: name, blobSize: null }),
      { status: 404, code: 'blob_missing' },
    );
    assert.deepEqual(await keysOf(h), ['A']);
    // A store that comes after the purge is refused when it reserves, and leaves no upload.
    await assert.rejects(sharing(), { status: 404, code: 'blob_missing' });
    const { entries, blobs, uploads } = await counts(h);
    assert.deepEqual([entries, blobs, uploads], [1, 1, 1]);
  } finally {
    await h.close();
  }
});

test('a store that names a blob its full namespace lacks gets 404, and no entry leaves to make room for it', async () => {
  const h = await harness();
  try {
    await h.db.prepare("UPDATE scopes SET byte_limit = 20 WHERE scope_id = 'test'").run();
    await addEntry(h, 'test', 'first', 10, 200);
    await addEntry(h, 'test', 'second', 10, 100);
    const scope = await getScope(h.db, 'test');
    await assert.rejects(reserve(h.db, scope, writer(), 10, undefined, 'unknown'), {
      status: 404,
      code: 'blob_missing',
    });
    assert.equal(await state(h), 'entries=2 blobs=0 uploads=0 garbage=0 charged=20');
    // The same store without the name is taken, and the entry used least recently leaves for it.
    await reserve(h.db, scope, writer(), 10);
    assert.deepEqual(await keysOf(h), ['second']);
  } finally {
    await h.close();
  }
});

test('a store with new bytes for a blob name leaves the old blob in place when its publication fails', async () => {
  // A small store, whose publication a policy change refuses, and a store that reserves, whose
  // token expires.
  for (const small of [true, false]) {
    const h = await harness(inObjects);
    try {
      const original = await h.mf.getBindings<Env>();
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
      // The store loses its right to publish after the new bytes are written.
      const written: string[] = [];
      const bucket = replaced(original.ARTIFACTS, {
        put: async (key: string, value: ArrayBufferView) => {
          const result = await original.ARTIFACTS.put(key, value);
          written.push(key);
          if (key.endsWith('/blob'))
            await h.db
              .prepare(
                small
                  ? "UPDATE scopes SET policy_version = policy_version + 1 WHERE scope_id = 'test'"
                  : 'UPDATE uploads SET token_exp = unixepoch()',
              )
              .run();
          return result;
        },
      });
      await assert.rejects(
        runStore(
          h,
          { ...original, ARTIFACTS: bucket },
          await storeRequest(
            { key: bytes('B'), value: bytes('new'), blob: 'archive' },
            replacement,
          ),
          { ...objectLimits, unreserved: small ? defaults.unreserved : 1 },
        ),
        { status: 503, code: 'publication_guard' },
      );
      assert.equal(written.length, 2);
      const unchanged = async () => {
        assert.deepEqual(await blobs(), held);
        assert.deepEqual(await download(h, 'archive'), archive);
        assert.deepEqual(await entriesOf(h, bytes('A')), [
          { value: bytes('old'), blob: 'archive' },
        ]);
        assert.equal(await entriesOf(h, bytes('B')), null);
      };
      await unchanged();
      if (small) {
        // The store has no upload, and deleted the two objects it wrote.
        assert.equal((await counts(h)).uploads, 0);
      } else {
        // The new bytes sit in an object of their own, which Cron removes with the upload.
        assert.deepEqual(await objects(h), [...before, ...written].sort());
        await h.db.prepare('UPDATE uploads SET lease_until = 0').run();
        await h.cron();
      }
      assert.deepEqual(await objects(h), before);
      await unchanged();
      assert.equal(
        await state(h),
        `entries=1 blobs=1 uploads=0 garbage=0 charged=${3 + archive.length}`,
      );

      // The same store moves the name once its publication succeeds.
      assert.equal(
        (await h.store(bytes('B'), bytes('new'), replacement, { blobName: 'archive' })).status,
        200,
      );
      assert.deepEqual(await download(h, 'archive'), replacement);
    } finally {
      await h.close();
    }
  }
});

test('a small store that fails while its value is on its way to R2 deletes the object once it is written', async () => {
  const h = await harness();
  try {
    const original = await h.mf.getBindings<Env>();
    // The write of the value takes longer than the store's deadline, and lands after it.
    let landed: Promise<unknown> | undefined;
    const bucket = replaced(original.ARTIFACTS, {
      put: (...args: Parameters<R2Bucket['put']>) =>
        (landed = new Promise((resolve) => setTimeout(resolve, 400)).then(() =>
          original.ARTIFACTS.put(...args),
        )),
    });
    const pending: Promise<unknown>[] = [];
    const deadline = new Deadline(100);
    try {
      await assert.rejects(
        store(
          await storeRequest({ key: bytes('K'), value: bytes('value') }),
          { ...original, ARTIFACTS: bucket },
          { waitUntil: (promise) => pending.push(promise) },
          await getScope(h.db, 'test'),
          writer(),
          objectLimits,
          deadline,
          new Observations(),
        ),
        { status: 503, code: 'deadline' },
      );
      await Promise.all(pending);
      await landed;
    } finally {
      deadline.dispose();
    }
    // The delete waits for the write. Sent first, it would find nothing, and the write would then
    // leave an object that no row names.
    assert.deepEqual(await objects(h), []);
    assert.equal(await state(h), 'entries=0 blobs=0 uploads=0 garbage=0 charged=0');
  } finally {
    await h.close();
  }
});

test('a small store that fails while its blob is on its way to R2 deletes its value and its blob once the blob is written', async () => {
  const h = await harness();
  try {
    const original = await h.mf.getBindings<Env>();
    const archive = bytes('archive');
    // R2 writes the value at once. The write of the blob takes 400 ms, and the request is cancelled
    // 100 ms into it, which stops the store as its deadline does.
    const cancelled = new AbortController();
    let landed: Promise<unknown> | undefined;
    let written = false;
    const bucket = replaced(original.ARTIFACTS, {
      put: (...args: Parameters<R2Bucket['put']>) => {
        if (!args[0].endsWith('/blob')) return original.ARTIFACTS.put(...args);
        setTimeout(() => cancelled.abort(), 100);
        return (landed = new Promise((resolve) => setTimeout(resolve, 400))
          .then(() => original.ARTIFACTS.put(...args))
          .then((object) => {
            written = true;
            return object;
          }));
      },
    });
    const pending: Promise<unknown>[] = [];
    const deadline = new Deadline(30000, cancelled.signal);
    try {
      await assert.rejects(
        store(
          await storeRequest(
            { key: bytes('K'), value: bytes('value'), blob: await blobName(archive) },
            archive,
          ),
          { ...original, ARTIFACTS: bucket },
          { waitUntil: (promise) => pending.push(promise) },
          await getScope(h.db, 'test'),
          writer(),
          defaults,
          deadline,
          new Observations(),
        ),
        { status: 503, code: 'deadline' },
      );
      // The store answers while the blob is still on its way, and leaves the cleanup for later.
      assert.equal(written, false);
      assert.equal(pending.length, 1);
      await Promise.all(pending);
      await landed;
    } finally {
      deadline.dispose();
    }
    // R2 held both objects: the value before the store failed, and the blob after it. The delete
    // waited for the blob and took both, and no row names either.
    assert.equal(written, true);
    assert.deepEqual(await objects(h), []);
    assert.equal(await state(h), 'entries=0 blobs=0 uploads=0 garbage=0 charged=0');
  } finally {
    await h.close();
  }
});

test('a small store keeps its objects when it cannot know whether it published, and when their deletion fails', async () => {
  const h = await harness(inObjects);
  try {
    const original = await h.mf.getBindings<Env>();
    const request = (key: string) =>
      storeRequest({ key: bytes(key), value: bytes('value'), blob: 'archive' }, bytes('archive'));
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
    await assert.rejects(
      runStore(h, { ...original, INDEX: lost }, await request('A'), objectLimits),
      {
        status: 503,
        code: 'unavailable',
      },
    );
    // The entry exists, and names the objects the store wrote: deleting them would break it.
    assert.deepEqual(await entriesOf(h, bytes('A')), [{ value: bytes('value'), blob: 'archive' }]);
    assert.deepEqual(await download(h, 'archive'), bytes('archive'));
    assert.equal(await state(h), 'entries=1 blobs=1 uploads=0 garbage=0 charged=12');
    assert.equal((await objects(h)).length, 2);

    // D1 fails the publication. The store can't tell this from the lost answer, so the two
    // objects stay until the bucket's lifecycle rule deletes them.
    const failing = failingStatements(original.INDEX, (sql) =>
      sql.startsWith('INSERT INTO entries'),
    );
    await assert.rejects(
      runStore(h, { ...original, INDEX: failing }, await request('B'), objectLimits),
      {
        status: 503,
        code: 'unavailable',
      },
    );
    assert.equal(await entriesOf(h, bytes('B')), null);
    assert.equal(await state(h), 'entries=1 blobs=1 uploads=0 garbage=0 charged=12');
    assert.equal((await objects(h)).length, 4);

    // A store that knows it published nothing deletes its objects. When R2 fails the deletion, the
    // store still answers with its own error, and the objects stay.
    const deletions: string[][] = [];
    const bucket = replaced(original.ARTIFACTS, {
      delete: async (keys: string[]) => {
        deletions.push(keys);
        throw new Error('Injected deletion failure');
      },
    });
    const lacking = await storeRequest({ key: bytes('C'), value: bytes('value'), blob: 'unknown' });
    await assert.rejects(runStore(h, { ...original, ARTIFACTS: bucket }, lacking, objectLimits), {
      status: 404,
      code: 'blob_missing',
    });
    assert.equal(deletions.length, 1);
    assert.deepEqual(
      deletions[0]!.map((object) => object.split('/').at(-1)),
      ['value', 'blob'],
    );
    // The value it wrote stays.
    assert.equal((await objects(h)).length, 5);
    assert.ok((await objects(h)).includes(deletions[0]![0]!));
    assert.equal(await state(h), 'entries=1 blobs=1 uploads=0 garbage=0 charged=12');

    // Under the default limits the entry would hold a value this short, so the store wrote no
    // object when it is refused, and sends no delete.
    const short = await storeRequest({ key: bytes('C'), value: bytes('value'), blob: 'unknown' });
    await assert.rejects(runStore(h, { ...original, ARTIFACTS: bucket }, short), {
      status: 404,
      code: 'blob_missing',
    });
    assert.equal(deletions.length, 1);
    assert.equal((await objects(h)).length, 5);
    assert.equal(await state(h), 'entries=1 blobs=1 uploads=0 garbage=0 charged=12');
  } finally {
    await h.close();
  }
});

const MiB = 1024 * 1024;
const pause = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

test('isolate admission bounds the bytes its stores buffer, and releases them', async () => {
  const admission = new Admission({ storeBytes: 100, reads: 4, storeWaitMs: 0, readWaitMs: 0 });
  const first = await admission.acquire(true, undefined, 60),
    second = await admission.acquire(true, undefined, 40);
  await assert.rejects(admission.acquire(true, undefined, 1), {
    status: 503,
    code: 'concurrency_limit',
  });
  // A release counts once.
  first();
  first();
  const third = await admission.acquire(true, undefined, 60);
  await assert.rejects(admission.acquire(true, undefined, 1), { status: 503 });
  second();
  third();
  // Reads are admitted by count, whatever the stores hold.
  const full = await admission.acquire(true, undefined, 100);
  const readers = await Promise.all(Array.from({ length: 4 }, () => admission.acquire(false)));
  await assert.rejects(admission.acquire(false), { status: 503 });
  for (const release of readers) release();
  full();
});

test('isolate admission bounds the stores it serves at once, however small', async () => {
  const admission = new Admission({ storeBytes: 1000, stores: 3, storeWaitMs: 0 });
  const held = await Promise.all(
    Array.from({ length: 3 }, () => admission.acquire(true, undefined, 1)),
  );
  await assert.rejects(admission.acquire(true, undefined, 1), {
    status: 503,
    code: 'concurrency_limit',
  });
  held[0]!();
  const next = await admission.acquire(true, undefined, 1);
  for (const release of [next, ...held]) release();
});

test('a store alone is admitted whatever it buffers', async () => {
  const admission = new Admission({ storeBytes: 10, storeWaitMs: 0 });
  const large = await admission.acquire(true, undefined, 50);
  await assert.rejects(admission.acquire(true, undefined, 1), { status: 503 });
  large();
  const again = await admission.acquire(true, undefined, 50);
  again();
});

test('a store weighs what its request can make it buffer', () => {
  const KiB = 1024;
  const request = 128 * KiB;
  // No buffer is larger than the request: metadata, a copy of the value, and one blob part.
  assert.equal(storeBytes(0, defaults), request);
  assert.equal(storeBytes(64 * KiB, defaults), request + 3 * 64 * KiB);
  assert.equal(storeBytes(MiB, defaults), request + 3 * MiB);
  // Past the value and metadata limits, and past one part, each buffer stops at its bound.
  assert.equal(storeBytes(4.5 * MiB, defaults), request + 4.5 * MiB + 4 * MiB + 4.5 * MiB);
  assert.equal(storeBytes(5 * MiB, defaults), request + 5 * MiB + 4 * MiB + 5 * MiB);
  // A blob longer than one part has a second part buffer.
  assert.equal(storeBytes(5 * MiB + 1, defaults), request + 5 * MiB + 4 * MiB + 10 * MiB);
  assert.equal(storeBytes(defaults.store, defaults), request + 19 * MiB);
  // Lowered limits lower the weight.
  const lowered = { ...defaults, metadata: MiB, value: 512 * KiB };
  assert.equal(storeBytes(defaults.store, lowered), request + MiB + 512 * KiB + 10 * MiB);
});

test('an isolate admits two stores at every limit, 12 of 1 MiB, or 32 of 64 KiB', async () => {
  const filled = async (length: number) => {
    const admission = new Admission({ storeWaitMs: 0 });
    const held: (() => void)[] = [];
    for (;;) {
      const release = await admission
        .acquire(true, undefined, storeBytes(length, defaults))
        .catch(() => null);
      if (!release) break;
      held.push(release);
    }
    for (const release of held) release();
    return held.length;
  };
  assert.equal(await filled(defaults.store), 2);
  assert.equal(await filled(MiB), 12);
  assert.equal(await filled(64 * 1024), 32);
  assert.equal(await filled(0), 32);
});

test('isolate admission makes a burst wait for capacity in turn', async () => {
  const admission = new Admission({ stores: 2, storeWaitMs: 5000, pollMs: 1 });
  const held = [await admission.acquire(true), await admission.acquire(true)];
  let active = 2,
    peak = 2;
  const waiters = Array.from({ length: 6 }, async () => {
    const release = await admission.acquire(true);
    active++;
    peak = Math.max(peak, active);
    await pause(5);
    active--;
    release();
  });
  await pause(10);
  for (const release of held) {
    active--;
    release();
  }
  await Promise.all(waiters);
  assert.equal(peak, 2);
  assert.equal(active, 0);
  const again = await admission.acquire(true);
  again();
});

test('a store that waits is admitted before the stores that arrive after it', async () => {
  const admission = new Admission({ storeBytes: 100, storeWaitMs: 5000, pollMs: 1 });
  const order: string[] = [];
  const held = await admission.acquire(true, undefined, 60);
  // The large store has no room beside the held one.
  let releaseLarge: (() => void) | undefined;
  const large = admission.acquire(true, undefined, 80).then((release) => {
    order.push('large');
    releaseLarge = release;
  });
  await pause(10);
  // The small one would fit beside the held one. It waits, since the large one came first.
  const small = admission.acquire(true, undefined, 30).then((release) => {
    order.push('small');
    return release;
  });
  await pause(20);
  assert.deepEqual(order, []);
  held();
  await large;
  // Beside the large store the small one has no room either.
  await pause(20);
  assert.deepEqual(order, ['large']);
  releaseLarge!();
  (await small)();
  assert.deepEqual(order, ['large', 'small']);
});

test('stores that wait are admitted together once all of them fit', async () => {
  const admission = new Admission({ storeBytes: 100, storeWaitMs: 5000, pollMs: 1 });
  const held = await admission.acquire(true, undefined, 90);
  let active = 0;
  const waiters = [20, 30, 40].map(async (bytes) => {
    const release = await admission.acquire(true, undefined, bytes);
    active++;
    return release;
  });
  await pause(20);
  assert.equal(active, 0);
  held();
  // 20, 30 and 40 fit in 100 together: none waits for another to end.
  const releases = await Promise.all(waiters);
  assert.equal(active, 3);
  for (const release of releases) release();
});

test('a waiting store that stops checking does not hold the line', async () => {
  // The first waiter checks again in ten seconds, like a request that the runtime dropped.
  const admission = new Admission({
    storeBytes: 100,
    storeWaitMs: 60_000,
    pollMs: 10_000,
    staleMs: 20,
  });
  const held = await admission.acquire(true, undefined, 100);
  const gone = new AbortController();
  const dropped = admission.acquire(true, gone.signal, 100);
  await pause(5);
  held();
  // Within `staleMs` the waiter keeps its place: a store that arrives now waits behind it.
  const behind = new AbortController();
  const waiting = admission.acquire(true, behind.signal, 100);
  behind.abort();
  await assert.rejects(waiting, { status: 503, code: 'deadline' });
  await pause(40);
  // Past `staleMs` the line no longer counts it.
  const next = await admission.acquire(true, undefined, 100);
  next();
  gone.abort();
  await assert.rejects(dropped, { status: 503, code: 'deadline' });
});

test('a store that gives up waiting leaves the line', async () => {
  const admission = new Admission({ storeBytes: 100, storeWaitMs: 20, pollMs: 1 });
  const held = await admission.acquire(true, undefined, 100);
  await assert.rejects(admission.acquire(true, undefined, 100), {
    status: 503,
    code: 'concurrency_limit',
  });
  const aborted = new AbortController();
  const waiting = admission.acquire(true, aborted.signal, 100);
  await pause(5);
  aborted.abort();
  await assert.rejects(waiting, { status: 503, code: 'deadline' });
  held();
  // Neither store that left holds a place: the next one is admitted at once.
  const next = await Promise.race([
    admission.acquire(true, undefined, 100),
    pause(15).then(() => null),
  ]);
  assert.ok(next, 'The store waited behind a store that had left');
  next();
});

test('a Worker admits small stores together, and makes a third store at the limits wait', async () => {
  const h = await harness({ log: true });
  try {
    const waits = async (stores: Promise<Awaited<ReturnType<Harness['store']>>>[]) => {
      const answers = await Promise.all(
        stores.map(async (pending) => {
          const response = await pending;
          await response.arrayBuffer();
          return response;
        }),
      );
      const waited: number[] = [];
      for (const response of answers) {
        assert.equal(response.status, 200);
        waited.push(Number((await h.logged(response))['admission_ms']));
      }
      return waited.sort((a, b) => a - b);
    };
    // A store that waits checks for room every 50 ms, so one that waited did so for at least that
    // long. One admitted at once measures the time other requests took in between, a millisecond
    // or two.
    const poll = 50;
    // Eight stores of a few hundred bytes hold about 1 MiB of the isolate's 40: none waits.
    const small = await waits(
      Array.from({ length: 8 }, (_, i) => h.store(bytes(`small-${i}`), bytes('value'))),
    );
    assert.ok(small.at(-1)! < poll, `A small store waited ${small.at(-1)} ms`);
    // A store with a blob of 6 MiB can buffer 19 MiB, so two run at once and the third waits for
    // one of them to end.
    const blob = new Uint8Array(6 * MiB);
    const [first, second, third] = await waits(
      Array.from({ length: 3 }, (_, i) =>
        h.store(bytes(`large-${i}`), bytes('value'), blob, { blobName: `large-${i}` }),
      ),
    );
    assert.ok(second! < poll, `Two stores at the limits waited ${first} and ${second} ms`);
    assert.ok(third! >= poll, `The third store waited ${third} ms`);
  } finally {
    await h.close();
  }
});

test('isolate admission stops waiting at the deadline', async () => {
  const admission = new Admission({ reads: 4, readWaitMs: 60_000, pollMs: 1 });
  const readers = await Promise.all(Array.from({ length: 4 }, () => admission.acquire(false)));
  const deadline = new Deadline(20);
  try {
    await assert.rejects(admission.acquire(false, deadline.abortSignal), {
      status: 503,
      code: 'deadline',
    });
  } finally {
    deadline.dispose();
  }
  for (const release of readers) release();
  const next = await admission.acquire(false);
  next();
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
