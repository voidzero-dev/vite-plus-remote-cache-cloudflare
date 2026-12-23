import assert from 'node:assert/strict';
import { setTimeout as sleep } from 'node:timers/promises';
import { test } from 'vite-plus/test';
import { encode } from 'cborg';
import {
  blobName,
  bytes,
  decodeResponse,
  endpoint,
  eventually,
  harness,
  mergeGroup,
  protocol,
  pullRequest,
  queueRef,
  recount,
} from './helpers.ts';
import { getScope, publish, recordUse, reserve, unreserved } from '../src/database.ts';
import { CLIENT_VERSION_MESSAGE } from '../src/errors.ts';
import { defaults } from '../src/limits.ts';

type Harness = Awaited<ReturnType<typeof harness>>;
type Reply = Awaited<ReturnType<Harness['fetch']>>;
// What a fetch answers with.
interface Answer {
  results: { key: Uint8Array; entries: { value: Uint8Array; blob: string | null }[] }[];
}

const DAY = 86400;
const HOUR = 3600;
// By default no store reserves: a value of at most `unreserved` reserves nothing, and the default
// is the value limit. A deployment can lower it, and a store of a longer value then reserves its
// length before it writes. The tests of that reservation use one of two lowered limits: the room
// made before a store writes, a value larger than a limit, and the bytes a failed store holds.
// - `reserving`: a store reserves when its value is two bytes or longer.
// - `lowered`: a store reserves when its value is longer than 64 KiB. `LONG` is the shortest
//   such value.
const reserving = { limits: { unreserved: 1 } };
const lowered = { limits: { unreserved: 64 * 1024 } };
const LONG = lowered.limits.unreserved + 1;
// The headers of a write, as the harness sends them.
const written = { 'Content-Type': 'application/octet-stream', ...protocol };
const otherEndpoint = 'https://cache.example.com/projects/other';
const text = (value: Uint8Array) => Buffer.from(value).toString();

// Every answer states the protocol version, an error included.
function version(response: { headers: { get(name: string): string | null } }) {
  return response.headers.get('VP-Remote-Cache-Protocol');
}

// A request that must succeed. A failure shows the server's message.
async function ok(pending: Promise<Reply>): Promise<void> {
  const response = await pending;
  assert.equal(response.status, 200, await response.text());
}

// The status of a request whose body the test doesn't read.
async function statusOf(pending: Promise<Reply>): Promise<number> {
  const response = await pending;
  await response.arrayBuffer();
  return response.status;
}

// A fetch's answer as text, one `key=newest,older` item per key, or null for a `404`.
async function read(h: Harness, keys: string | string[], scope = 'test'): Promise<string[] | null> {
  const response = await h.fetch([keys].flat().map(bytes), scope);
  if (response.status === 404) return null;
  assert.equal(response.status, 200, await response.clone().text());
  const { results } = (await decodeResponse(response)) as Answer;
  return results.map(
    (item) => `${text(item.key)}=${item.entries.map((entry) => text(entry.value)).join(',')}`,
  );
}

async function rows<T = Record<string, unknown>>(
  h: Harness,
  sql: string,
  ...values: unknown[]
): Promise<T[]> {
  return (
    await h.db
      .prepare(sql)
      .bind(...values)
      .all<T>()
  ).results;
}

async function count(h: Harness, table: string, where = '1'): Promise<number> {
  return (await rows<{ n: number }>(h, `SELECT count(*) AS n FROM ${table} WHERE ${where}`))[0]!.n;
}

// What counts against a namespace's limits: its entries, and the bytes in its counter and in the
// reservations of its uploads in flight.
async function counters(h: Harness, scope = 'test') {
  return (
    await rows<{ charged_bytes: number; entry_count: number }>(
      h,
      `SELECT charged_bytes + (SELECT coalesce(sum(u.charged_bytes), 0) FROM uploads u
        WHERE u.scope_id = scopes.scope_id) AS charged_bytes, entry_count
      FROM scopes WHERE scope_id = ?`,
      scope,
    )
  )[0]!;
}

// Each namespace's counters equal what its rows hold: `charged_bytes` covers its entries' values
// and its blobs, and `entry_count` its entries, live or not. An upload in flight is in neither.
async function audit(h: Harness, step = ''): Promise<void> {
  const scopes = await rows<{
    scope_id: string;
    charged_bytes: number;
    entry_count: number;
    entry_values: number;
    blobs: number;
    entries: number;
  }>(
    h,
    `SELECT s.scope_id, s.charged_bytes, s.entry_count,
      (SELECT coalesce(sum(value_size), 0) FROM entries e WHERE e.scope_id = s.scope_id) AS entry_values,
      (SELECT coalesce(sum(size), 0) FROM blobs b WHERE b.scope_id = s.scope_id) AS blobs,
      (SELECT count(*) FROM entries e WHERE e.scope_id = s.scope_id) AS entries
    FROM scopes s`,
  );
  for (const scope of scopes) {
    const where = `${scope.scope_id} ${step}`;
    assert.equal(scope.charged_bytes, scope.entry_values + scope.blobs, where);
    assert.equal(scope.entry_count, scope.entries, where);
  }
}

// The keys of the bucket's objects.
async function objects(h: Harness): Promise<string[]> {
  return (await h.bucket.list()).objects.map((object) => object.key).sort();
}

// A store that reserved nothing and is refused deletes the objects it wrote, after it answered. Wait until the
// bucket holds `count` objects again.
function settled(h: Harness, count: number): Promise<void> {
  return eventually(
    async () => (await objects(h)).length === count,
    "the deletion of a refused store's objects",
  );
}

// The objects that entries and blobs name.
async function named(h: Harness): Promise<string[]> {
  const results = await rows<{ object: string }>(
    h,
    'SELECT value_object AS object FROM entries UNION SELECT object FROM blobs',
  );
  return results.map((row) => row.object).sort();
}

// Move the recorded use of a key's entries `seconds` into the past, or of the one that `seq` names.
async function used(
  h: Harness,
  key: string,
  seconds: number,
  scope = 'test',
  seq: number | null = null,
): Promise<void> {
  await h.db
    .prepare(
      `UPDATE entries SET used_at = unixepoch() - ?1
      WHERE scope_id = ?2 AND key = CAST(?3 AS BLOB) AND (?4 IS NULL OR seq = ?4)`,
    )
    .bind(seconds, scope, key, seq)
    .run();
}

// The recorded use of each entry of a key, by `seq`.
async function usedAt(h: Harness, key: string, scope = 'test'): Promise<Record<number, number>> {
  const results = await rows<{ seq: number; used_at: number }>(
    h,
    'SELECT seq, used_at FROM entries WHERE scope_id = ?1 AND key = CAST(?2 AS BLOB)',
    scope,
    key,
  );
  return Object.fromEntries(results.map((row) => [row.seq, row.used_at]));
}

// Whether a fetch records the use of an entry whose recorded use is 25 hours old: the namespace
// records uses daily, as it does near a limit. One write after the response covers every entry
// that is due, and B, used 6 days ago, is due under either rule.
async function recordsDayOld(h: Harness): Promise<boolean> {
  await used(h, 'A', 25 * HOUR);
  await used(h, 'B', 6 * DAY);
  const before = JSON.stringify(await usedAt(h, 'A'));
  assert.deepEqual(await read(h, ['A', 'B']), ['A=v', 'B=v']);
  await recorded(h, 'B');
  return JSON.stringify(await usedAt(h, 'A')) !== before;
}

// Wait until a fetch's use of every entry of `key` is recorded.
function recorded(h: Harness, key: string, scope = 'test'): Promise<void> {
  return eventually(
    async () =>
      (await count(
        h,
        'entries',
        `scope_id = '${scope}' AND key = CAST('${key}' AS BLOB) AND used_at <= unixepoch() - 60`,
      )) === 0,
    `the use of ${key}`,
  );
}

// Run Cron with every lease and grace period over: abandoned uploads go, and so do the objects that
// nothing names.
async function sweep(h: Harness): Promise<void> {
  await h.db.prepare('UPDATE uploads SET lease_until = unixepoch() - 601').run();
  await h.cron();
  await h.db.prepare('UPDATE garbage SET delete_after = 0').run();
  await h.cron();
}

// Leave `blob` waiting under `name` in `test`, as an upload does: reserve its length under the
// name, and write its object. `arrived` false leaves the object out: an upload whose bytes are
// still on their way.
async function waits(h: Harness, name: string, blob: string, arrived = true) {
  const exp = Math.floor(Date.now() / 1000) + 300;
  const scope = await getScope(h.db, 'test');
  const upload = await reserve(h.db, scope, { exp }, blob.length, undefined, name);
  if (arrived) await h.bucket.put(upload.blob_object, blob);
  return upload;
}

// The operator's purge: one statement, which withdraws what the namespace stored up to now and
// turns the namespace off.
async function purge(h: Harness, scope = 'test'): Promise<void> {
  await h.db
    .prepare(
      `UPDATE scopes SET enabled = 0, writes_enabled = 0, purged_at = unixepoch(),
        policy_version = policy_version + 1 WHERE scope_id = ?`,
    )
    .bind(scope)
    .run();
}

// The operator turns a namespace on again.
async function enable(h: Harness, scope = 'test'): Promise<void> {
  await h.db
    .prepare('UPDATE scopes SET enabled = 1, writes_enabled = 1 WHERE scope_id = ?')
    .bind(scope)
    .run();
}

// The entries a namespace's rows hold, live or not, as `key#seq`.
async function held(h: Harness, scope = 'test'): Promise<string[]> {
  const results = await rows<{ entry: string }>(
    h,
    `SELECT CAST(key AS TEXT) || '#' || seq AS entry FROM entries WHERE scope_id = ?
    ORDER BY key, seq`,
    scope,
  );
  return results.map((row) => row.entry);
}

// What a store leaves behind: uploads, garbage, the counters of `test` and the bucket's objects.
async function traces(h: Harness) {
  return {
    uploads: await count(h, 'uploads'),
    garbage: await count(h, 'garbage'),
    counters: await counters(h),
    objects: await objects(h),
  };
}

// Bytes that differ from one position to the next, so that a chunk that is lost, repeated or moved
// changes them.
function patterned(size: number): Uint8Array {
  const blob = new Uint8Array(size);
  for (let i = 0; i < size; i++) blob[i] = (i * 31 + (i >>> 12)) & 255;
  return blob;
}

// Send a write whose body stops after its first byte until `meanwhile` has run. The write is in
// flight meanwhile: the server has its headers, and waits for the rest of its body.
async function stalled(
  h: Harness,
  method: 'POST' | 'PUT',
  path: string,
  headers: Record<string, string>,
  bytes: Uint8Array,
  meanwhile: () => Promise<unknown>,
): Promise<Reply> {
  let resume!: () => void;
  const paused = new Promise<void>((resolve) => (resume = resolve));
  const body = new ReadableStream<Uint8Array>({
    start(controller) {
      controller.enqueue(bytes.subarray(0, 1));
    },
    async pull(controller) {
      await paused;
      controller.enqueue(bytes.subarray(1));
      controller.close();
    },
  });
  const response = h.mf.dispatchFetch(`${endpoint}/${path}`, {
    method,
    headers: {
      ...written,
      // A streamed body states its length here, as a client's request does.
      'Content-Length': String(bytes.length),
      ...headers,
    },
    body,
    duplex: 'half',
  });
  // Whatever `meanwhile` finds, the body goes on, and the response arrives before the next
  // request.
  const found = await meanwhile().then(
    () => null,
    (error: unknown) => ({ error }),
  );
  resume();
  const answered = await response;
  if (found) throw found.error;
  return answered;
}

// A store that fails after it wrote its value. Its token expires while the value arrives, so the
// publication's guard refuses the entry with `503`. The server has the store's headers, and with
// them the token, when the body stops after its first byte. The rest follows after the token's
// last second.
async function outlived(h: Harness, key: string, value: Uint8Array): Promise<void> {
  // The token is valid for the rest of this second and the two after it.
  const exp = Math.floor(Date.now() / 1000) + 3;
  const token = await h.token({ exp, iat: exp - 300, nbf: exp - 300 });
  const refused = await stalled(
    h,
    'POST',
    'store',
    {
      Authorization: `Bearer ${token}`,
      'VP-Remote-Cache-Key': Buffer.from(key).toString('base64url'),
    },
    value,
    () => sleep(exp * 1000 + 200 - Date.now()),
  );
  assert.equal(await refused.text(), 'Service unavailable (publication_guard)');
  assert.equal(refused.status, 503);
}

// An upload of `blob` under `name` whose body stops after its first byte until `meanwhile` has
// run. `meanwhile` starts once the upload has reserved its length.
async function slowUpload(
  h: Harness,
  name: string,
  blob: Uint8Array,
  meanwhile: () => Promise<unknown>,
  token?: string,
): Promise<Reply> {
  return stalled(
    h,
    'PUT',
    `blob/${name}`,
    { Authorization: `Bearer ${token ?? (await h.token())}` },
    blob,
    async () => {
      await eventually(
        async () => (await count(h, 'uploads', `blob = '${name}'`)) > 0,
        'the reservation of the upload',
      );
      await meanwhile();
    },
  );
}

test('a store, a fetch and a blob download return the value and the blob bytes unchanged', async () => {
  const h = await harness();
  try {
    const key = Uint8Array.of(0, 255, 13, 10);
    const value = Uint8Array.from({ length: 300 }, (_, i) => i % 256);
    const archive = Uint8Array.from({ length: 70_000 }, (_, i) => (i * 7) % 251);
    const name = await blobName(archive);
    assert.equal((await h.fetch(key)).status, 404);
    assert.equal((await h.blob(name)).status, 404);

    const stored = await h.store(key, value, archive);
    assert.equal(stored.status, 200, await stored.clone().text());
    assert.equal(stored.headers.get('Content-Type'), 'application/cbor');
    assert.deepEqual(await decodeResponse(stored), {});

    const found = await h.fetch(key);
    assert.equal(found.status, 200);
    assert.equal(found.headers.get('Content-Type'), 'application/cbor');
    assert.deepEqual(await decodeResponse(found), {
      results: [{ key, entries: [{ value, blob: name }] }],
    });
    const download = await h.blob(name);
    assert.equal(download.status, 200);
    assert.equal(download.headers.get('Content-Type'), 'application/octet-stream');
    assert.equal(download.headers.get('Content-Length'), String(archive.length));
    assert.deepEqual(new Uint8Array(await download.arrayBuffer()), archive);

    // Headers this version doesn't know are ignored, on an upload and on a store.
    const later = { 'VP-Remote-Cache-Secondary-Key': 'Uw', 'VP-Remote-Cache-Later': 'than 2' };
    await ok(h.upload(name, archive, { headers: { ...written, ...later } }));
    await ok(h.store(bytes('B'), value, undefined, { blobName: name, extra: later }));
    assert.deepEqual(await decodeResponse(await h.fetch(bytes('B'))), {
      results: [{ key: bytes('B'), entries: [{ value, blob: name }] }],
    });
    assert.deepEqual(new Uint8Array(await (await h.blob(name)).arrayBuffer()), archive);
    // The objects of this version live under its own prefix, by namespace.
    for (const object of await objects(h)) assert.match(object, /^v2_\/test\/[0-9a-f-]{36}\//);
    await audit(h);
  } finally {
    await h.close();
  }
});

test('an empty value and an empty blob are stored as they are, and a store with an empty key is 400', async () => {
  const h = await harness();
  try {
    const empty = new Uint8Array();
    const key = bytes('K');
    const name = await blobName(empty);
    for (let i = 0; i < 2; i++) await ok(h.store(key, empty, empty));
    assert.deepEqual(await decodeResponse(await h.fetch(key)), {
      results: [
        {
          key,
          entries: [
            { value: empty, blob: name },
            { value: empty, blob: name },
          ],
        },
      ],
    });
    const download = await h.blob(name);
    assert.equal(download.status, 200);
    assert.equal(download.headers.get('Content-Length'), '0');
    assert.equal((await download.arrayBuffer()).byteLength, 0);
    // The two entries of the one key count two.
    assert.deepEqual(await counters(h), { charged_bytes: 0, entry_count: 2 });
    // The header that states a store's key can't be empty. A fetch names the empty key, which
    // holds no entry.
    assert.equal(await statusOf(h.store(empty, empty)), 400);
    assert.equal(await statusOf(h.store(empty, bytes('value'), empty)), 400);
    assert.equal(await read(h, ''), null);
    assert.deepEqual(await counters(h), { charged_bytes: 0, entry_count: 2 });
  } finally {
    await h.close();
  }
});

test('an entry stored without a blob answers a null blob', async () => {
  const h = await harness();
  try {
    for (const key of ['A', 'B']) await ok(h.store(bytes(key), bytes('value')));
    assert.deepEqual(await decodeResponse(await h.fetch([bytes('A'), bytes('B')])), {
      results: [
        { key: bytes('A'), entries: [{ value: bytes('value'), blob: null }] },
        { key: bytes('B'), entries: [{ value: bytes('value'), blob: null }] },
      ],
    });
    assert.equal(await count(h, 'blobs'), 0);
    // Each store wrote its value and nothing else.
    const stored = await objects(h);
    assert.equal(stored.length, 2);
    for (const object of stored) assert.match(object, /\/value$/);
  } finally {
    await h.close();
  }
});

test("a namespace sees neither another namespace's entries nor its blobs", async () => {
  const h = await harness();
  try {
    const otherToken = await h.token({ aud: otherEndpoint });
    await ok(
      h.store(bytes('A'), bytes('test value'), bytes('test archive'), { blobName: 'named' }),
    );
    assert.equal(await read(h, 'A', 'other'), null);
    assert.equal((await h.blob('named', 'other')).status, 404);
    // A token for one namespace's endpoint stores nothing in another.
    assert.equal(
      await statusOf(h.store(bytes('A'), bytes('V'), undefined, { scope: 'other' })),
      403,
    );
    assert.equal(
      await statusOf(h.store(bytes('A'), bytes('V'), undefined, { token: otherToken })),
      403,
    );
    // The same key and the same blob name hold other bytes in the other namespace.
    await ok(
      h.store(bytes('A'), bytes('other value'), bytes('other archive'), {
        scope: 'other',
        token: otherToken,
        blobName: 'named',
      }),
    );
    assert.deepEqual(await read(h, 'A'), ['A=test value']);
    assert.deepEqual(await read(h, 'A', 'other'), ['A=other value']);
    assert.equal(await (await h.blob('named')).text(), 'test archive');
    assert.equal(await (await h.blob('named', 'other')).text(), 'other archive');
    assert.equal((await objects(h)).filter((object) => object.startsWith('v2_/test/')).length, 2);
    assert.equal((await objects(h)).filter((object) => object.startsWith('v2_/other/')).length, 2);
    // One namespace's entry leaves, and the other's stays with its blob.
    await used(h, 'A', 11 * DAY);
    await sweep(h);
    assert.equal(await read(h, 'A'), null);
    assert.equal((await h.blob('named')).status, 404);
    assert.deepEqual(await read(h, 'A', 'other'), ['A=other value']);
    assert.equal(await (await h.blob('named', 'other')).text(), 'other archive');
    await audit(h);
  } finally {
    await h.close();
  }
});

test('a fetch and a blob download need no token, and a store and an upload need one', async () => {
  const h = await harness();
  try {
    await ok(h.store(bytes('A'), bytes('value'), bytes('archive'), { blobName: 'named' }));
    const keyFetches = h.jwksRequests();
    const fetched = await h.mf.dispatchFetch(`${endpoint}/fetch`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/cbor', ...protocol },
      body: encode({ keys: [bytes('A')] }),
    });
    assert.equal(fetched.status, 200);
    assert.deepEqual(((await decodeResponse(fetched)) as Answer).results[0]!.entries, [
      { value: bytes('value'), blob: 'named' },
    ]);
    const download = await h.mf.dispatchFetch(`${endpoint}/blob/named`, { headers: protocol });
    assert.equal(await download.text(), 'archive');
    // A read doesn't look at a token it gets.
    const withToken = await h.mf.dispatchFetch(`${endpoint}/blob/named`, {
      headers: { Authorization: 'Bearer not-a-token', ...protocol },
    });
    assert.equal(withToken.status, 200);
    assert.equal(h.jwksRequests(), keyFetches);

    // A store and an upload that lack nothing but the token.
    for (const [method, path] of [
      ['POST', 'store'],
      ['PUT', 'blob/unnamed'],
    ] as const) {
      const noToken = await h.mf.dispatchFetch(`${endpoint}/${path}`, {
        method,
        headers: { ...written, 'VP-Remote-Cache-Key': 'Qg' },
        body: bytes('not read'),
      });
      assert.equal(noToken.status, 401, path);
      assert.equal(await noToken.text(), 'Invalid credentials', path);
    }
    assert.equal(
      await statusOf(h.store(bytes('B'), bytes('value'), undefined, { token: 'forged' })),
      401,
    );
    assert.equal(await statusOf(h.upload('unnamed', bytes('upload'), { token: 'forged' })), 401);
    assert.equal(await read(h, 'B'), null);
    assert.equal(await count(h, 'uploads'), 0);
    assert.equal((await objects(h)).length, 2);
  } finally {
    await h.close();
  }
});

test('a namespace with writes off still serves reads, and a disabled one answers 404', async () => {
  const h = await harness();
  try {
    const otherToken = await h.token({ aud: otherEndpoint });
    // The status of a store. An upload into the namespace gets the same one.
    const store = async (scope = 'test') => {
      const options = { scope, ...(scope === 'other' ? { token: otherToken } : {}) };
      const status = await statusOf(h.store(bytes('A'), bytes('value'), undefined, options));
      assert.equal(await statusOf(h.upload('unnamed', bytes('upload'), options)), status);
      return status;
    };
    await ok(h.store(bytes('A'), bytes('value'), bytes('archive'), { blobName: 'named' }));
    const reads = async () => [(await h.fetch(bytes('A'))).status, (await h.blob('named')).status];

    await h.db.prepare("UPDATE scopes SET writes_enabled = 0 WHERE scope_id = 'test'").run();
    assert.equal(await store(), 403);
    assert.deepEqual(await reads(), [200, 200]);
    assert.equal(await store('other'), 200);
    await h.db.prepare("UPDATE scopes SET writes_enabled = 1 WHERE scope_id = 'test'").run();
    await h.db.prepare('UPDATE deployment SET writes_enabled = 0').run();
    assert.equal(await store(), 403);
    assert.equal(await store('other'), 403);
    assert.deepEqual(await reads(), [200, 200]);
    await h.db.prepare('UPDATE deployment SET writes_enabled = 1').run();
    assert.equal(await store(), 200);

    await h.db.prepare("UPDATE scopes SET enabled = 0 WHERE scope_id = 'test'").run();
    assert.equal(await store(), 404);
    assert.deepEqual(await reads(), [404, 404]);
    assert.equal(await store('other'), 200);
    assert.deepEqual(await read(h, 'A', 'other'), ['A=value,value']);
    await h.db.prepare("UPDATE scopes SET enabled = 1 WHERE scope_id = 'test'").run();
    await h.db.prepare('UPDATE deployment SET enabled = 0').run();
    assert.equal(await store(), 404);
    assert.deepEqual(await reads(), [404, 404]);
    assert.equal(await read(h, 'A', 'other'), null);
    // The switches hide the records and drop none.
    await h.db.prepare('UPDATE deployment SET enabled = 1').run();
    assert.deepEqual(await read(h, 'A'), ['A=value,value']);
    assert.deepEqual(await reads(), [200, 200]);
  } finally {
    await h.close();
  }
});

test('a version 1 client is refused on fetch, store, upload and blob with a JSON message', async () => {
  const h = await harness();
  try {
    await ok(h.store(bytes('A'), bytes('value'), bytes('archive'), { blobName: 'named' }));
    const before = await counters(h);
    // A version 1 client sends no header. A value below 2 or one that isn't an integer is refused
    // the same way.
    for (const stated of [undefined, '1', '0', '-2', '2.0', 'two', '02', '1e1']) {
      const headers: Record<string, string> =
        stated === undefined ? {} : { 'VP-Remote-Cache-Protocol': stated };
      for (const [operation, send] of [
        ['fetch', () => h.fetch(bytes('A'), 'test', { headers })],
        ['store', () => h.store(bytes('A'), bytes('new'), undefined, { headers })],
        // The refusal precedes the token check.
        [
          'store without a token',
          () => h.store(bytes('A'), bytes('new'), undefined, { headers, token: 'none' }),
        ],
        ['upload', () => h.upload('named', bytes('new'), { headers })],
        [
          'upload without a token',
          () => h.upload('named', bytes('new'), { headers, token: 'none' }),
        ],
        ['blob', () => h.blob('named', 'test', headers)],
      ] as const) {
        const what = `${operation} ${stated}`;
        const response = await send();
        assert.equal(response.status, 400, what);
        assert.equal(response.headers.get('Content-Type'), 'application/json', what);
        assert.equal(version(response), '2', what);
        assert.deepEqual(await response.json(), { error: CLIENT_VERSION_MESSAGE }, what);
      }
    }
    assert.match(CLIENT_VERSION_MESSAGE, /protocol version 2/);
    // A refused store or upload reserves and stores nothing.
    assert.deepEqual(await counters(h), before);
    assert.equal(await count(h, 'uploads'), 0);
    assert.deepEqual(await read(h, 'A'), ['A=value']);
    assert.equal(await (await h.blob('named')).text(), 'archive');
  } finally {
    await h.close();
  }
});

test('a client that states a version above 2 is served', async () => {
  const h = await harness();
  try {
    for (const [i, stated] of ['2', '3', ' 3 ', '17', '999999'].entries()) {
      const headers = { 'VP-Remote-Cache-Protocol': stated };
      const key = bytes(`K${i}`);
      // The upload and the store both state the version.
      const stored = await h.store(key, bytes(stated), bytes(stated), {
        headers: { ...written, ...headers },
        blobName: 'named',
      });
      assert.equal(stored.status, 200, stated);
      assert.equal(version(stored), '2');
      const fetched = await h.fetch(key, 'test', { headers });
      assert.equal(fetched.status, 200, stated);
      assert.equal(version(fetched), '2');
      assert.deepEqual(await decodeResponse(fetched), {
        results: [{ key, entries: [{ value: bytes(stated), blob: 'named' }] }],
      });
      const download = await h.blob('named', 'test', headers);
      assert.equal(download.status, 200, stated);
      assert.equal(version(download), '2');
      assert.equal(await download.text(), stated);
    }
  } finally {
    await h.close();
  }
});

test('every response states protocol version 2, an error included', async () => {
  const h = await harness();
  try {
    const key = bytes('A');
    const states = async (what: string, status: number, pending: Promise<Reply>) => {
      const response = await pending;
      await response.arrayBuffer();
      assert.equal(response.status, status, what);
      assert.equal(version(response), '2', what);
    };
    await states(
      'a store',
      200,
      h.store(key, bytes('value'), bytes('archive'), { blobName: 'named' }),
    );
    await states('a hit', 200, h.fetch(key));
    await states('a miss', 404, h.fetch(bytes('missing')));
    await states('a download', 200, h.blob('named'));
    await states('an unknown blob', 404, h.blob('unknown'));
    await states('a fetch without keys', 400, h.fetch([]));
    await states(
      'a store without a token',
      401,
      h.store(key, bytes('V'), undefined, { token: 'none' }),
    );
    await states(
      'a store the write policy refuses',
      403,
      h.store(key, bytes('V'), undefined, { token: await h.token({ event_name: 'schedule' }) }),
    );
    await states(
      'a store that names a blob the namespace does not hold',
      404,
      h.store(key, bytes('V'), undefined, { blobName: 'unknown' }),
    );
    await states(
      'a store without a length',
      411,
      h.store(key, bytes('V'), undefined, { unsized: true }),
    );
    await states('an upload', 200, h.upload('waiting', bytes('archive')));
    await states(
      'an upload without a token',
      401,
      h.upload('waiting', bytes('archive'), { token: 'none' }),
    );
    await states(
      'an upload the write policy refuses',
      403,
      h.upload('waiting', bytes('archive'), { token: await h.token({ event_name: 'schedule' }) }),
    );
    await states(
      'an upload without a length',
      411,
      h.upload('waiting', bytes('archive'), { unsized: true }),
    );
    await states(
      'an upload that is no octet stream',
      400,
      h.upload('waiting', bytes('archive'), { headers: protocol }),
    );
    await states('a key over the limit', 413, h.fetch(new Uint8Array(1025)));
    await states('an unknown route', 404, h.mf.dispatchFetch('https://cache.example.com/unknown'));
    await states('a version 1 client', 400, h.fetch(key, 'test', { headers: {} }));
    // The bucket holds the value and the blob of the one store that was taken, and the bytes of
    // the one upload.
    assert.equal((await objects(h)).length, 3);
    // A value object of another size fails the fetch as a whole.
    const [value] = (await objects(h)).filter((object) => object.endsWith('/value'));
    await h.bucket.put(value!, 'another size');
    await states('a fetch whose value object changed size', 503, h.fetch(key));
    // Without its value object the key's only entry is no entry.
    await h.bucket.delete(value!);
    await states('a fetch whose value object is gone', 404, h.fetch(key));
  } finally {
    await h.close();
  }
});

test('an unknown route or a wrong method is 404, whatever version the client states', async () => {
  // `other` is registered in the database, and the Worker doesn't serve it.
  const h = await harness({ namespaces: ['test'] });
  try {
    await ok(h.store(bytes('A'), bytes('value'), bytes('archive'), { blobName: 'named' }));
    for (const headers of [{}, protocol, { 'VP-Remote-Cache-Protocol': '1' }])
      for (const [method, path] of [
        ['GET', '/'],
        ['GET', '/unknown-one'],
        ['POST', '/projects'],
        ['POST', '/projects/test'],
        ['GET', '/projects/test/fetch'],
        ['PUT', '/projects/test/fetch'],
        ['GET', '/projects/test/store'],
        ['PUT', '/projects/test/store'],
        ['POST', '/projects/test/blob/named'],
        ['DELETE', '/projects/test/blob/named'],
        ['PATCH', '/projects/test/blob/named'],
        ['POST', '/projects/test/fetch?key=A'],
        ['GET', '/projects/test/blob/named?download=1'],
        ['PUT', '/projects/test/blob/named?upload=1'],
        ['PUT', '/projects/test/blob/'],
        ['PUT', '/projects/test/blob/.hidden'],
        ['PUT', '/projects/test/blob/named/more'],
        ['PUT', `/projects/test/blob/${'x'.repeat(129)}`],
        ['PUT', '/projects/other/blob/named'],
        ['PUT', '/projects/test/blob'],
        ['POST', '/projects/test/fetch/'],
        ['POST', '/projects/test/fetch/A'],
        ['GET', '/projects/test/blob/'],
        ['GET', '/projects/test/blob/.hidden'],
        ['GET', '/projects/test/blob/named/more'],
        ['GET', `/projects/test/blob/${'x'.repeat(129)}`],
        ['POST', '/projects/TEST/fetch'],
        ['POST', '/projects/unknown/fetch'],
        ['POST', '/projects/other/fetch'],
        ['GET', '/projects/other/blob/named'],
        ['POST', '/v2/projects/test/fetch'],
      ] as const) {
        const response = await h.mf.dispatchFetch(`https://cache.example.com${path}`, {
          method,
          headers,
        });
        const what = `${method} ${path} ${JSON.stringify(headers)}`;
        assert.equal(response.status, 404, what);
        assert.equal(await response.text(), 'Not found', what);
        assert.equal(version(response), '2', what);
      }
    // A store or an upload into a namespace the Worker doesn't serve is not found before its
    // token is read.
    const other = { scope: 'other', token: await h.token({ aud: otherEndpoint }) };
    assert.equal(await statusOf(h.store(bytes('A'), bytes('value'), undefined, other)), 404);
    assert.equal(await statusOf(h.upload('named', bytes('archive'), other)), 404);
    assert.equal(await count(h, 'entries', "scope_id = 'other'"), 0);
    assert.equal(await count(h, 'uploads'), 0);
    // None of the requests changed what the name holds.
    assert.equal(await (await h.blob('named')).text(), 'archive');
  } finally {
    await h.close();
  }
});

test('a fetch answers each key that holds entries once, in the order the request names them', async () => {
  const h = await harness();
  try {
    for (const key of ['A', 'B', 'C']) await ok(h.store(bytes(key), bytes(key.toLowerCase())));
    await ok(h.store(bytes('B'), bytes('b2'), bytes('archive'), { blobName: 'named' }));
    assert.deepEqual(await decodeResponse(await h.fetch(['C', 'A', 'B'].map(bytes))), {
      results: [
        { key: bytes('C'), entries: [{ value: bytes('c'), blob: null }] },
        { key: bytes('A'), entries: [{ value: bytes('a'), blob: null }] },
        {
          key: bytes('B'),
          entries: [
            { value: bytes('b2'), blob: 'named' },
            { value: bytes('b'), blob: null },
          ],
        },
      ],
    });
    assert.deepEqual(await read(h, ['A', 'B', 'C']), ['A=a', 'B=b2,b', 'C=c']);
    assert.deepEqual(await read(h, 'C'), ['C=c']);
    // A key without entries has no item.
    assert.deepEqual(await read(h, ['missing', 'B', 'none', 'A', '']), ['B=b2,b', 'A=a']);
    // A key the request names twice is answered once, at its first place.
    assert.deepEqual(await read(h, ['C', 'A', 'C', 'B', 'A', 'C']), ['C=c', 'A=a', 'B=b2,b']);
    // No key holds an entry: `404`, however many keys the request names.
    assert.equal(await read(h, 'missing'), null);
    assert.equal(await read(h, ['missing', 'none', 'missing']), null);
    // A key is bytes: a prefix or another case is another key.
    assert.equal(await read(h, ['a', 'AA', 'A ']), null);
    // A field this version doesn't know is ignored.
    const later = await h.fetch([bytes('A')], 'test', {
      fields: { secondary_key: bytes('S'), accept: ['protected'], later: { than: [2] } },
    });
    assert.deepEqual(await decodeResponse(later), {
      results: [{ key: bytes('A'), entries: [{ value: bytes('a'), blob: null }] }],
    });
  } finally {
    await h.close();
  }
});

test('a fetch finds, renews and drops entries by the bytes of their keys', async () => {
  const h = await harness();
  try {
    // Keys that a conversion to text could lose or take for one another: NUL bytes and how many,
    // the hex of another key, two cases of one word, bytes that aren't UTF-8, every byte there is,
    // and the longest key.
    const keys = [
      Uint8Array.of(0),
      Uint8Array.of(0, 0),
      bytes('00'),
      Uint8Array.of(0xab),
      bytes('ab'),
      bytes('AB'),
      Uint8Array.of(0xc3, 0x28),
      Uint8Array.from({ length: 256 }, (_, i) => i),
      Uint8Array.from({ length: 256 }, (_, i) => 255 - i),
      new Uint8Array(defaults.key).fill(255),
    ];
    // Keys next to those, which hold nothing.
    const near = [
      new Uint8Array(),
      Uint8Array.of(0, 0, 0),
      bytes('0'),
      Uint8Array.of(0xba),
      bytes('Ab'),
      new Uint8Array(defaults.key - 1).fill(255),
    ];
    const value = (i: number) => bytes(`value ${i}`);
    for (const [i, key] of keys.entries()) await ok(h.store(key, value(i)));
    const answered = (...which: number[]) => ({
      results: which.map((i) => ({ key: keys[i]!, entries: [{ value: value(i), blob: null }] })),
    });
    // The keys of the entries that `where` holds for, in hex.
    const stored = async (where = '1') =>
      (
        await rows<{ key: string }>(
          h,
          `SELECT lower(hex(key)) AS key FROM entries WHERE ${where} ORDER BY key`,
        )
      ).map((row) => row.key);
    const inHex = (...which: number[]) =>
      which.map((i) => Buffer.from(keys[i]!).toString('hex')).sort();

    // One key a request, and all of them at once after the keys that hold nothing.
    for (const [i, key] of keys.entries())
      assert.deepEqual(await decodeResponse(await h.fetch(key)), answered(i));
    for (const key of near) assert.equal(await statusOf(h.fetch(key)), 404);
    assert.equal(await statusOf(h.fetch(near)), 404);
    const backwards = [...keys.keys()].reverse();
    const mixed = [...near, ...backwards.map((i) => keys[i]!)];
    assert.deepEqual(await decodeResponse(await h.fetch(mixed)), answered(...backwards));

    // The use is recorded for the entries that the fetch returned, and for no key like them.
    await h.db.prepare(`UPDATE entries SET used_at = unixepoch() - ${4 * DAY}`).run();
    const recent = `used_at > unixepoch() - ${HOUR}`;
    assert.deepEqual(
      await decodeResponse(await h.fetch([keys[0]!, keys[3]!, keys[7]!, keys[9]!])),
      answered(0, 3, 7, 9),
    );
    await eventually(async () => (await stored(recent)).length > 0, 'the use of the entries');
    assert.deepEqual(await stored(recent), inHex(0, 3, 7, 9));

    // R2 lost the values of two keys. The fetch leaves both out, and their rows alone go.
    for (const i of [1, 6]) {
      const [lost] = await rows<{ value_object: string }>(
        h,
        `SELECT value_object FROM entries WHERE hex(key) = upper('${inHex(i)[0]}')`,
      );
      await h.bucket.delete(lost!.value_object);
    }
    const rest = [0, 2, 3, 4, 5, 7, 8, 9];
    assert.deepEqual(await decodeResponse(await h.fetch(keys)), answered(...rest));
    await eventually(async () => (await count(h, 'entries')) < keys.length, 'the removal');
    assert.deepEqual(await stored(), inHex(...rest));
    await audit(h);
  } finally {
    await h.close();
  }
});

test('a fetch without keys or with a key that is not a byte string is 400, and a key over 1024 bytes is 413', async () => {
  const h = await harness();
  try {
    await ok(h.store(bytes('A'), bytes('a')));
    const post = (body: Uint8Array, type = 'application/cbor') =>
      h.mf.dispatchFetch(`${endpoint}/fetch`, {
        method: 'POST',
        headers: { 'Content-Type': type, ...protocol },
        body,
      });
    for (const [what, request] of [
      ['no keys', {}],
      ['an empty list', { keys: [] }],
      ["version 1's shape", { key: bytes('A'), secondary_key: new Uint8Array() }],
      ['a text key', { keys: ['A'] }],
      ['a key that is not bytes after one that is', { keys: [bytes('A'), 7] }],
      ['keys that are no list', { keys: bytes('A') }],
    ] as const) {
      const response = await post(encode(request));
      assert.equal(response.status, 400, what);
      assert.equal(version(response), '2', what);
    }
    assert.equal((await post(encode({ keys: [bytes('A')] }), 'application/json')).status, 400);
    assert.equal((await post(encode({ keys: [bytes('A')] }))).status, 200);

    const longest = new Uint8Array(1024).fill(7);
    const tooLong = new Uint8Array(1025).fill(7);
    await ok(h.store(longest, bytes('longest')));
    assert.deepEqual(await decodeResponse(await h.fetch(longest)), {
      results: [{ key: longest, entries: [{ value: bytes('longest'), blob: null }] }],
    });
    assert.equal((await h.fetch(tooLong)).status, 413);
    assert.equal((await h.fetch([bytes('A'), tooLong])).status, 413);
    assert.equal(await statusOf(h.store(tooLong, bytes('V'))), 413);
  } finally {
    await h.close();
  }
});

test('a fetch stops before a key that takes its values past the byte budget, and always answers the first key with entries', async () => {
  const h = await harness({ limits: { answer: 10 } });
  try {
    const big = 'x'.repeat(20);
    for (const [key, value] of [
      ['A', 'aaaaaa'],
      ['B', 'bbbbbb'],
      ['C', 'cc'],
      ['D', 'dd'],
      ['E', 'eee1'],
      ['E', 'eee2'],
      ['BIG', big],
    ] as const)
      await ok(h.store(bytes(key), bytes(value)));
    // Six bytes, then six more would pass ten. The server stops there and reads no later key.
    assert.deepEqual(await read(h, ['A', 'B', 'C']), ['A=aaaaaa']);
    assert.deepEqual(await read(h, ['A', 'C', 'B']), ['A=aaaaaa', 'C=cc']);
    assert.deepEqual(await read(h, ['C', 'A', 'B', 'D']), ['C=cc', 'A=aaaaaa']);
    assert.deepEqual(await read(h, ['missing', 'B', 'A', 'C']), ['B=bbbbbb']);
    // An answer of exactly the budget fits.
    assert.deepEqual(await read(h, ['A', 'C', 'D']), ['A=aaaaaa', 'C=cc', 'D=dd']);
    // A key's entries count together.
    assert.deepEqual(await read(h, ['C', 'E']), ['C=cc', 'E=eee2,eee1']);
    assert.deepEqual(await read(h, ['A', 'E', 'C']), ['A=aaaaaa']);
    assert.deepEqual(await read(h, ['E', 'A', 'C']), ['E=eee2,eee1']);
    // The first key with entries is answered even when it alone passes the budget.
    assert.deepEqual(await read(h, ['BIG', 'C']), [`BIG=${big}`]);
    assert.deepEqual(await read(h, ['missing', 'BIG', 'C']), [`BIG=${big}`]);
    assert.deepEqual(await read(h, ['C', 'BIG', 'D']), ['C=cc']);

    // A key the budget leaves out was not returned, so the fetch is no use of it.
    await used(h, 'A', 4 * DAY);
    await used(h, 'B', 4 * DAY);
    const before = await usedAt(h, 'B');
    assert.deepEqual(await read(h, ['A', 'B']), ['A=aaaaaa']);
    await recorded(h, 'A');
    assert.deepEqual(await usedAt(h, 'B'), before);
  } finally {
    await h.close();
  }
});

test('a fetch answers with at most 128 entries', async () => {
  const h = await harness();
  try {
    await h.db.prepare("UPDATE scopes SET entries_per_key = 16 WHERE scope_id = 'test'").run();
    const token = await h.token();
    const keys = Array.from({ length: 9 }, (_, i) => `k${i}`);
    for (const key of keys)
      for (let i = 0; i < 16; i++)
        await ok(h.store(bytes(key), bytes(`${key}#${i}`), undefined, { token }));
    await ok(h.store(bytes('single'), bytes('single#0'), undefined, { token }));
    const newest = (key: string) =>
      `${key}=${Array.from({ length: 16 }, (_, i) => `${key}#${15 - i}`).join(',')}`;
    // Eight keys hold 128 entries. The ninth would pass the budget.
    assert.deepEqual(await read(h, keys), keys.slice(0, 8).map(newest));
    assert.deepEqual(
      await read(h, [keys[8]!, ...keys.slice(0, 8)]),
      [keys[8]!, ...keys.slice(0, 7)].map(newest),
    );
    // The server stops at the first key that doesn't fit and reads no later one.
    assert.deepEqual(await read(h, [...keys.slice(0, 8), 'single']), keys.slice(0, 8).map(newest));
    assert.deepEqual(await read(h, [...keys.slice(0, 7), 'single', keys[7]!]), [
      ...keys.slice(0, 7).map(newest),
      'single=single#0',
    ]);
    assert.deepEqual(await read(h, [keys[8]!, 'single']), [newest(keys[8]!), 'single=single#0']);
  } finally {
    await h.close();
  }
});

test("a fetch reads its keys in the request's order and stops after 129 rows", async () => {
  const h = await harness({ log: true });
  try {
    // 64 keys of 8 entries each: `07#3` is the value of the third entry of key 7.
    const name = (i: number) => `key-${String(i).padStart(2, '0')}`;
    const tag = (i: number, j: number) => `${String(i).padStart(2, '0')}#${j}`;
    await h.db
      .prepare(`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 64),
        m(j) AS (SELECT 1 UNION ALL SELECT j + 1 FROM m WHERE j < 8)
      INSERT INTO entries (scope_id, key, seq, value_object, value_size, blob, used_at)
      SELECT 'test', CAST(printf('key-%02d', i) AS BLOB), j, 'v2_/test/fill-' || i || '-' || j || '/value', 4, NULL, unixepoch()
      FROM n, m`)
      .run();
    await recount(h.db);
    for (let i = 1; i <= 64; i++)
      for (let j = 1; j <= 8; j++) await h.bucket.put(`v2_/test/fill-${i}-${j}/value`, tag(i, j));
    // The request names the keys in another order than the index holds them.
    const keys = Array.from({ length: 64 }, (_, i) => name(64 - i));
    const whole = (i: number) =>
      `${name(i)}=${Array.from({ length: 8 }, (_, j) => tag(i, 8 - j)).join(',')}`;

    // 16 keys hold the 128 entries of an answer. The statement stops at the first row of the
    // 17th: it reads 164 rows, where every row of the 64 keys would be 642.
    const found = await h.fetch(keys.map(bytes));
    assert.equal(found.status, 200);
    const { results } = (await decodeResponse(found)) as Answer;
    assert.deepEqual(
      results.map(
        (item) => `${text(item.key)}=${item.entries.map((entry) => text(entry.value)).join(',')}`,
      ),
      Array.from({ length: 16 }, (_, i) => whole(64 - i)),
    );
    const line = await h.logged(found);
    const rowsRead = line['d1_rows_read'] as number;
    assert.ok(rowsRead <= 17 * 2 + 129 + 8, `${rowsRead} rows`);
    // One R2 read for each entry of the answer, and none for the row past it.
    assert.equal(line['r2_operations'], 128);
    // The keys it left out answer a fetch that names them first.
    assert.deepEqual(
      await read(h, keys.slice(16, 20)),
      [48, 47, 46, 45].map((i) => whole(i)),
    );

    // A namespace that lowered `entries_per_key` holds more rows of a key than a fetch answers
    // with, until a store trims the key or the rows expire. The statement counts every row it
    // reads, so the 129 rows still cover 16 keys, which now answer with one entry each.
    await h.db.prepare("UPDATE scopes SET entries_per_key = 1 WHERE scope_id = 'test'").run();
    assert.deepEqual(
      await read(h, keys),
      Array.from({ length: 16 }, (_, i) => `${name(64 - i)}=${tag(64 - i, 8)}`),
    );
    assert.deepEqual(await read(h, keys.slice(16, 18)), [
      `${name(48)}=${tag(48, 8)}`,
      `${name(47)}=${tag(47, 8)}`,
    ]);
  } finally {
    await h.close();
  }
});

test('a fetch reads the first 64 distinct keys', async () => {
  const h = await harness();
  try {
    const keys = Array.from({ length: 65 }, (_, i) => `key-${String(i).padStart(2, '0')}`);
    await ok(h.store(bytes(keys[0]!), bytes('first')));
    await ok(h.store(bytes(keys[64]!), bytes('last')));
    // The 65th key is not read.
    assert.deepEqual(await read(h, keys), ['key-00=first']);
    assert.equal(await read(h, keys.slice(1, 64)), null);
    assert.deepEqual(await read(h, keys.slice(1)), ['key-64=last']);
    // A repeated key takes no place of the 64.
    assert.deepEqual(await read(h, [keys[1]!, keys[1]!, ...keys.slice(1)]), ['key-64=last']);
    assert.deepEqual(await read(h, [keys[0]!, keys[0]!, ...keys]), ['key-00=first']);
    // A key that holds no entry takes one.
    assert.equal(await read(h, ['none', ...keys.slice(1)]), null);
  } finally {
    await h.close();
  }
});

test('a key lists its entries newest first, and each of them counts in entry_count', async () => {
  const h = await harness();
  try {
    await ok(h.store(bytes('A'), bytes('one')));
    assert.deepEqual(await counters(h), { charged_bytes: 3, entry_count: 1 });
    await ok(h.store(bytes('A'), bytes('two')));
    assert.deepEqual(await counters(h), { charged_bytes: 6, entry_count: 2 });
    await ok(h.store(bytes('A'), bytes('three')));
    assert.deepEqual(await read(h, 'A'), ['A=three,two,one']);
    assert.deepEqual(await counters(h), { charged_bytes: 11, entry_count: 3 });
    assert.equal(await count(h, 'entries'), 3);
    await ok(h.store(bytes('B'), bytes('four')));
    assert.deepEqual(await counters(h), { charged_bytes: 15, entry_count: 4 });
    // The default keeps eight entries of a key. A ninth takes the place of the oldest.
    for (let i = 4; i <= 9; i++) await ok(h.store(bytes('A'), bytes(`v${i}`)));
    assert.deepEqual(await read(h, 'A'), ['A=v9,v8,v7,v6,v5,v4,three,two']);
    assert.deepEqual(await counters(h), { charged_bytes: 2 * 6 + 5 + 3 + 4, entry_count: 9 });
    // Each entry that leaves takes its count along.
    await used(h, 'A', 11 * DAY, 'test', 2);
    await h.cron();
    assert.deepEqual(await read(h, 'A'), ['A=v9,v8,v7,v6,v5,v4,three']);
    assert.deepEqual(await counters(h), { charged_bytes: 2 * 6 + 5 + 4, entry_count: 8 });
    await used(h, 'A', 11 * DAY);
    await h.cron();
    assert.deepEqual(await counters(h), { charged_bytes: 4, entry_count: 1 });
  } finally {
    await h.close();
  }
});

test("a store past entries_per_key drops the key's least recently used entry", async () => {
  const h = await harness();
  try {
    await h.db.prepare("UPDATE scopes SET entries_per_key = 2 WHERE scope_id = 'test'").run();
    for (const value of ['one', 'two'])
      await ok(h.store(bytes('A'), bytes(value), bytes(value), { blobName: value }));
    // The older entry is the one used most recently.
    await h.db
      .prepare('UPDATE entries SET used_at = unixepoch() - ?1 WHERE seq = 2')
      .bind(DAY)
      .run();
    await ok(h.store(bytes('A'), bytes('three'), bytes('three'), { blobName: 'three' }));
    assert.deepEqual(await read(h, 'A'), ['A=three,one']);
    // The dropped entry's blob is gone at once, and its objects wait for the grace period.
    assert.equal((await h.blob('two')).status, 404);
    assert.equal(await (await h.blob('one')).text(), 'one');
    assert.equal(await count(h, 'garbage'), 2);
    assert.equal((await objects(h)).length, 6);
    // Entries used alike leave oldest first.
    await ok(h.store(bytes('A'), bytes('four'), bytes('four'), { blobName: 'four' }));
    assert.deepEqual(await read(h, 'A'), ['A=four,three']);
    assert.equal((await h.blob('one')).status, 404);
    // Another key's entries don't count.
    await ok(h.store(bytes('B'), bytes('other')));
    assert.deepEqual(await read(h, ['A', 'B']), ['A=four,three', 'B=other']);
    assert.deepEqual(await counters(h), { charged_bytes: 2 * (4 + 5) + 5, entry_count: 3 });
    await sweep(h);
    assert.deepEqual(await objects(h), await named(h));
    assert.equal((await objects(h)).length, 5);
  } finally {
    await h.close();
  }
});

test('a store keeps the entry it adds when an older entry of its key carries a later time', async () => {
  const h = await harness();
  try {
    await h.db.prepare("UPDATE scopes SET entries_per_key = 1 WHERE scope_id = 'test'").run();
    await ok(h.store(bytes('A'), bytes('old')));
    // The clock stepped back after the first store recorded its time.
    await h.db.prepare('UPDATE entries SET used_at = unixepoch() + 3600').run();
    await ok(h.store(bytes('A'), bytes('new')));
    assert.deepEqual(await read(h, 'A'), ['A=new']);
    // With room for two, the new entry and the most recently used of the others stay.
    await h.db.prepare("UPDATE scopes SET entries_per_key = 2 WHERE scope_id = 'test'").run();
    await ok(h.store(bytes('A'), bytes('newer')));
    await h.db.prepare('UPDATE entries SET used_at = unixepoch() + 3600').run();
    await ok(h.store(bytes('A'), bytes('newest')));
    assert.deepEqual(await read(h, 'A'), ['A=newest,newer']);
    assert.deepEqual(await counters(h), { charged_bytes: 6 + 5, entry_count: 2 });
  } finally {
    await h.close();
  }
});

test('a lowered entries_per_key caps what a fetch returns', async () => {
  const h = await harness();
  try {
    for (const value of ['one', 'two', 'three']) await ok(h.store(bytes('A'), bytes(value)));
    assert.deepEqual(await read(h, 'A'), ['A=three,two,one']);
    await h.db.prepare("UPDATE scopes SET entries_per_key = 2 WHERE scope_id = 'test'").run();
    // The key still holds three entries, and a fetch returns its newest two.
    assert.deepEqual(await read(h, 'A'), ['A=three,two']);
    assert.equal(await count(h, 'entries'), 3);
    await h.db.prepare("UPDATE scopes SET entries_per_key = 1 WHERE scope_id = 'test'").run();
    assert.deepEqual(await read(h, 'A'), ['A=three']);
    // The next store drops the entries past the limit.
    await ok(h.store(bytes('A'), bytes('four')));
    assert.deepEqual(await read(h, 'A'), ['A=four']);
    assert.equal(await count(h, 'entries'), 1);
    await h.db.prepare("UPDATE scopes SET entries_per_key = 3 WHERE scope_id = 'test'").run();
    for (const value of ['five', 'six', 'seven']) await ok(h.store(bytes('A'), bytes(value)));
    assert.deepEqual(await read(h, 'A'), ['A=seven,six,five']);
    await audit(h);
  } finally {
    await h.close();
  }
});

test('a push to any branch stores', async () => {
  const h = await harness();
  try {
    const refs = [
      'refs/heads/main',
      'refs/heads/feature',
      'refs/heads/release/1.x',
      'refs/heads/renovate/vite-plus',
      'refs/heads/dependabot/npm_and_yarn/vite-7.0.0',
    ];
    // Each store sends a blob, so the token admits the upload and the store.
    for (const ref of refs)
      assert.equal(
        await statusOf(
          h.store(bytes('A'), bytes(ref), bytes(ref), { token: await h.token({ ref }) }),
        ),
        200,
        ref,
      );
    // The server keeps no entry apart by branch: the key carries the branch.
    assert.deepEqual(await read(h, 'A'), [`A=${[...refs].reverse().join(',')}`]);
    assert.equal(await count(h, 'blobs'), refs.length);
    assert.equal(await count(h, 'uploads'), 0);
  } finally {
    await h.close();
  }
});

test("a push to a merge queue's branch is 403 and stores and uploads nothing, and a branch that only resembles one stores", async () => {
  const h = await harness();
  try {
    // A workflow that runs on `push` with no branch filter runs for the branch GitHub creates for
    // a merge group. Its token is a push to a branch, and no run reads that branch's keys.
    for (const ref of [
      queueRef(),
      queueRef('release/1.x'),
      // The rule goes by the name: a branch that a person pushed under the prefix is refused too.
      'refs/heads/gh-readonly-queue/main',
    ]) {
      const token = await h.token({ ref });
      for (const send of [
        () => h.store(bytes('A'), bytes('V'), undefined, { token }),
        () => h.upload('named', bytes('archive'), { token }),
      ]) {
        const response = await send();
        assert.equal(response.status, 403, ref);
        assert.equal(await response.text(), 'Write not permitted');
      }
    }
    assert.equal(await count(h, 'uploads'), 0);
    assert.equal(await count(h, 'entries'), 0);
    assert.deepEqual(await objects(h), []);
    // The prefix is the whole first segment of the branch's name, in GitHub's spelling.
    const refs = [
      'refs/heads/gh-readonly-queue',
      'refs/heads/gh-readonly-queue-notes/main',
      'refs/heads/feature/gh-readonly-queue/main',
      'refs/heads/GH-readonly-queue/main',
    ];
    for (const ref of refs)
      assert.equal(
        await statusOf(
          h.store(bytes('A'), bytes(ref), bytes(ref), { token: await h.token({ ref }) }),
        ),
        200,
        ref,
      );
    assert.deepEqual(await read(h, 'A'), [`A=${[...refs].reverse().join(',')}`]);
    assert.equal(await count(h, 'blobs'), refs.length);
  } finally {
    await h.close();
  }
});

test('a pull request stores and uploads only in a namespace that turns pull request uploads on, whatever its base', async () => {
  const h = await harness();
  const pr = pullRequest('renovate/vite-plus');
  // The status of a store with a token of `claims`. An upload with the token gets the same one.
  const status = async (claims: Record<string, unknown>, scope = 'test') => {
    const options = {
      scope,
      token: await h.token({ aud: `https://cache.example.com/projects/${scope}`, ...claims }),
    };
    const stored = await statusOf(h.store(bytes('A'), bytes('V'), undefined, options));
    assert.equal(
      await statusOf(h.upload('named', bytes('archive'), options)),
      stored,
      `an upload of ${JSON.stringify(claims)}`,
    );
    return stored;
  };
  try {
    // Pull request uploads are off until the namespace turns them on.
    assert.equal(await status(pr), 403);
    assert.equal(await status({}), 200);
    await h.db.prepare("UPDATE scopes SET pull_requests = 1 WHERE scope_id = 'test'").run();
    assert.equal(await status(pr), 200);
    // A stacked pull request targets another pull request's branch.
    for (const base of ['feature', 'release/1.x', '', undefined])
      assert.equal(await status({ ...pr, base_ref: base }), 200, String(base));
    // The server reads neither branch name.
    for (const head of ['', undefined, 7, 'x'.repeat(600)])
      assert.equal(await status({ ...pr, head_ref: head }), 200, String(head));
    assert.equal(await status(pullRequest('feature', 'main', 1)), 200);
    // The switch belongs to one namespace.
    assert.equal(await status(pr, 'other'), 403);
    assert.equal(await status({}, 'other'), 200);
    for (const claims of [
      // The `closed` run of a merged pull request carries the base branch in `ref`.
      { ref: 'refs/heads/main' },
      { ref: 'refs/pull/27/head' },
      { ref: 'refs/pull/27/merge/x' },
      { ref: 'refs/pull/0/merge' },
      { ref: 'refs/pull//merge' },
      { ref: 'refs/pull/27' },
      { ref: undefined },
      { ref_type: 'tag' },
      { event_name: 'pull_request_target' },
      { event_name: 'pull_request_target', ref: 'refs/heads/main' },
      { event_name: 'pull_request_review' },
      { event_name: 'workflow_run', ref: 'refs/heads/main' },
      // A fork's pull request carries the fork's IDs when it gets a token at all.
      { repository_id: '999' },
      { repository_owner_id: '999' },
      { repository_visibility: 'private' },
      { aud: 'https://attacker.example' },
    ])
      assert.equal(await status({ ...pr, ...claims }), 403, JSON.stringify(claims));
    // A push stores from a branch, and a pull request's ref is none.
    assert.equal(await status({ ...pr, event_name: 'push' }), 403);
    assert.equal(await status({}), 200);
    await h.db.prepare("UPDATE scopes SET pull_requests = 0 WHERE scope_id = 'test'").run();
    assert.equal(await status(pr), 403);
    assert.equal(await status({}), 200);
  } finally {
    await h.close();
  }
});

test("the log lines of an upload and a store name their operation, their outcome and the refs of a pull request's token, which the policy doesn't check", async () => {
  const h = await harness({ log: true });
  try {
    await h.db.prepare("UPDATE scopes SET pull_requests = 1 WHERE scope_id = 'test'").run();
    const token = await h.token(pullRequest('feature/cache', 'release/1.x'));
    const uploaded = await h.upload('named', bytes('archive'), { token });
    await uploaded.arrayBuffer();
    const stored = await h.store(bytes('A'), bytes('V'), undefined, { token, blobName: 'named' });
    await stored.arrayBuffer();
    // What the log counts in `r2_operations`: the upload's write of its blob, and for the store
    // its question to R2 whether the upload's bytes arrived and the write of its value.
    for (const [response, operation, outcome, length, operations] of [
      [uploaded, 'upload', 'uploaded', 7, 1],
      [stored, 'store', 'stored', 1, 2],
    ] as const) {
      const line = await h.logged(response);
      assert.equal(line['status'], 200, operation);
      assert.equal(line['scope'], 'test', operation);
      assert.equal(line['operation'], operation);
      assert.equal(line['outcome'], outcome);
      assert.ok(!('error_class' in line), operation);
      // The body's bytes, which went to R2 in one write.
      assert.equal(line['request_bytes'], length, operation);
      assert.equal(line['r2_operations'], operations, operation);
      assert.equal(line['event_name'], 'pull_request', operation);
      assert.equal(line['ref'], 'refs/pull/27/merge', operation);
      // The base tells an operator which branch a stacked pull request targets.
      assert.equal(line['head_ref'], 'feature/cache', operation);
      assert.equal(line['base_ref'], 'release/1.x', operation);
    }
    // A refused upload is logged as an upload, with its error for an outcome.
    const refused = await h.upload('named', bytes('archive'), {
      token: await h.token({ event_name: 'schedule' }),
    });
    await refused.arrayBuffer();
    const line = await h.logged(refused);
    assert.deepEqual(
      [line['status'], line['operation'], line['outcome'], line['error_class']],
      [403, 'upload', 'write_policy', 'write_policy'],
    );
    assert.equal(line['r2_operations'], 0);
    assert.equal(line['d1_rows_written'], 0);
  } finally {
    await h.close();
  }
});

test('the write policy refuses forks, other owners, private repositories, other audiences, tags and every other event', async () => {
  const h = await harness();
  try {
    // Pull request uploads are on, so the switch admits nothing but pull requests.
    await h.db.prepare("UPDATE scopes SET pull_requests = 1 WHERE scope_id = 'test'").run();
    const sha = 'c0ffee'.padEnd(40, '0');
    for (const claims of [
      { repository_id: '999' },
      { repository_id: 123 },
      { repository_id: undefined },
      { repository_owner_id: '999' },
      { repository_visibility: 'private' },
      { repository_visibility: 'internal' },
      { repository_visibility: undefined },
      { aud: 'https://attacker.example' },
      { aud: otherEndpoint },
      { aud: `${endpoint}/` },
      { aud: [endpoint] },
      { ref: 'refs/tags/v1.0.0', ref_type: 'tag' },
      { ref: 'refs/tags/main' },
      { ref_type: 'tag' },
      { ref_type: undefined },
      { ref: undefined },
      { ref: 'main' },
      { event_name: 'pull_request_target' },
      { event_name: 'workflow_run' },
      { event_name: 'merge_group' },
      mergeGroup(sha),
      mergeGroup(sha, 'release/1.x'),
      { event_name: 'schedule' },
      { event_name: 'workflow_dispatch' },
      { event_name: 'release', ref: 'refs/tags/v1.0.0', ref_type: 'tag' },
      { event_name: 'create' },
      { event_name: 'PUSH' },
      { event_name: undefined },
    ]) {
      const token = await h.token(claims);
      for (const send of [
        () => h.store(bytes('A'), bytes('V'), undefined, { token }),
        () => h.upload('named', bytes('archive'), { token }),
      ]) {
        const response = await send();
        assert.equal(response.status, 403, JSON.stringify(claims));
        assert.equal(await response.text(), 'Write not permitted');
      }
    }
    // A refused writer reserves and stores nothing.
    assert.equal(await count(h, 'uploads'), 0);
    assert.equal(await count(h, 'entries'), 0);
    assert.deepEqual(await objects(h), []);
    // A push and a pull request store, each with a blob.
    assert.equal(await statusOf(h.store(bytes('A'), bytes('V'), bytes('pushed'))), 200);
    assert.equal(
      await statusOf(
        h.store(bytes('A'), bytes('V'), bytes('requested'), {
          token: await h.token(pullRequest('feature')),
        }),
      ),
      200,
    );
    assert.equal(await count(h, 'blobs'), 2);
  } finally {
    await h.close();
  }
});

test('a token with invalid times, another issuer, a bad signature or an unknown key is 401, with one JWKS fetch', async () => {
  const h = await harness();
  try {
    // The status of a store with `token`. An upload with the token gets the same one.
    const status = async (token: string) => {
      const stored = await statusOf(h.store(bytes('A'), bytes('V'), undefined, { token }));
      assert.equal(await statusOf(h.upload('named', bytes('archive'), { token })), stored);
      return stored;
    };
    const now = Math.floor(Date.now() / 1000);
    for (const claims of [
      { exp: now - 1 },
      { nbf: now + 100 },
      { iat: now + 100 },
      { iat: now - 1000 },
      { exp: now + 2000 },
      { iat: 'bad' },
      { exp: null },
      { iss: 'https://attacker.example' },
    ])
      assert.equal(await status(await h.token(claims)), 401, JSON.stringify(claims));
    for (const [method, path] of [
      ['POST', 'store'],
      ['PUT', 'blob/named'],
    ] as const) {
      const unauthenticated = await h.mf.dispatchFetch(`${endpoint}/${path}`, {
        method,
        headers: { ...written, 'VP-Remote-Cache-Key': 'QQ' },
        body: bytes('not read'),
      });
      assert.equal(unauthenticated.status, 401, path);
      assert.equal(await unauthenticated.text(), 'Invalid credentials', path);
    }
    assert.equal(await status('forged'), 401);
    // A first part that is no JSON object.
    for (const header of ['a', '{"alg"', 'null', '[]'])
      assert.equal(
        await status(`${Buffer.from(header).toString('base64url')}.e30.e30`),
        401,
        header,
      );
    const segments = (await h.token()).split('.');
    const signature = Buffer.from(segments[2]!, 'base64url');
    signature[0] = signature[0]! ^ 1;
    segments[2] = signature.toString('base64url');
    assert.equal(await status(segments.join('.')), 401);
    for (let i = 0; i < 5; i++) assert.equal(await status(await h.token({}, `unknown-${i}`)), 401);
    assert.equal(h.jwksRequests(), 1);
    assert.equal(await count(h, 'uploads'), 0);
    assert.equal(await count(h, 'entries'), 0);
    assert.deepEqual(await objects(h), []);
    assert.equal(await statusOf(h.store(bytes('A'), bytes('V'), bytes('archive'))), 200);
  } finally {
    await h.close();
  }
});

test('turning pull request uploads off stops a store that was already admitted, and no store takes the bytes of an upload admitted before', async () => {
  const h = await harness();
  const exp = Math.floor(Date.now() / 1000) + 300;
  const entry = { key: bytes('B'), valueSize: 0, blob: null, waiting: null };
  try {
    await h.db.prepare("UPDATE scopes SET pull_requests = 1 WHERE scope_id = 'test'").run();
    const token = await h.token(pullRequest('feature'));
    assert.equal(await statusOf(h.store(bytes('A'), bytes('V'), undefined, { token })), 200);
    // The pull request uploads a blob, whose bytes wait for a store.
    await ok(h.upload('named', bytes('archive'), { token }));
    // A store captured the policy that admitted it.
    const admitted = await reserve(h.db, await getScope(h.db, 'test'), { exp }, 100);
    // A second upload was admitted too, and the policy changes while its bytes arrive. An upload
    // runs no statement at its end, so nothing refuses it there: it answers `200`.
    const late = await slowUpload(
      h,
      'late',
      bytes('late archive'),
      () => h.db.prepare("UPDATE scopes SET pull_requests = 0 WHERE scope_id = 'test'").run(),
      token,
    );
    assert.equal(late.status, 200, await late.clone().text());
    assert.deepEqual(await decodeResponse(late), {});
    await assert.rejects(publish(h.db, admitted, entry), { status: 503 });
    assert.equal(await read(h, 'B'), null);
    assert.equal(await statusOf(h.store(bytes('A'), bytes('V'), undefined, { token })), 403);
    assert.equal(await statusOf(h.upload('named', bytes('archive'), { token })), 403);
    // No store takes the bytes of either upload, which reserved under the old policy: a push
    // that names them gets the answer of a name that holds nothing.
    for (const name of ['named', 'late']) {
      assert.equal(
        await statusOf(h.store(bytes('B'), bytes('V'), undefined, { blobName: name })),
        404,
        name,
      );
      assert.equal(await statusOf(h.blob(name)), 404, name);
    }
    assert.equal(await read(h, 'B'), null);
    assert.equal(await count(h, 'uploads', 'blob IS NOT NULL'), 2);
    // An upload admitted under the new policy publishes.
    const next = await reserve(h.db, await getScope(h.db, 'test'), { exp }, 100);
    await h.bucket.put(next.value_object, '');
    await publish(h.db, next, entry);
    assert.deepEqual(await read(h, 'B'), ['B=']);
    // Turning them on is a policy change too.
    const before = await reserve(h.db, await getScope(h.db, 'test'), { exp }, 100);
    await h.db.prepare("UPDATE scopes SET pull_requests = 1 WHERE scope_id = 'test'").run();
    await assert.rejects(publish(h.db, before, entry), { status: 503 });
    await audit(h);
    // Cron removes the bytes that no store may take.
    await sweep(h);
    assert.equal(await count(h, 'uploads'), 0);
    assert.deepEqual(await objects(h), await named(h));
  } finally {
    await h.close();
  }
});

test('an upload leaves its bytes waiting under its name, and the store that names them publishes the blob', async () => {
  const h = await harness();
  try {
    const archive = Uint8Array.from({ length: 70_000 }, (_, i) => (i * 7) % 251);
    const uploaded = await h.upload('named', archive);
    assert.equal(uploaded.status, 200, await uploaded.clone().text());
    assert.equal(uploaded.headers.get('Content-Type'), 'application/cbor');
    assert.equal(version(uploaded), '2');
    assert.deepEqual(await decodeResponse(uploaded), {});
    // The bytes are in an object of the upload's own, and the upload's row names them: the one
    // row the upload wrote, when it reserved their length. Its lease runs for 15 minutes from
    // that reservation.
    const [waiting] = await rows<{ blob_object: string; left: number }>(
      h,
      `SELECT blob, blob_size, charged_bytes, blob_object, lease_until - unixepoch() AS left
      FROM uploads`,
    );
    assert.deepEqual(waiting, {
      blob: 'named',
      blob_size: 70_000,
      charged_bytes: 70_000,
      blob_object: waiting!.blob_object,
      left: waiting!.left,
    });
    assert.ok(waiting!.left > 890 && waiting!.left <= 900, `${waiting!.left} seconds`);
    assert.deepEqual(await objects(h), [waiting!.blob_object]);
    assert.match(waiting!.blob_object, /^v2_\/test\/[0-9a-f-]{36}\/blob$/);
    assert.deepEqual(await counters(h), { charged_bytes: 70_000, entry_count: 0 });
    // Nothing reads bytes that wait: the name holds no blob yet.
    assert.equal(await count(h, 'blobs'), 0);
    assert.equal(await statusOf(h.blob('named')), 404);
    // Another namespace has no bytes under the name.
    assert.equal(
      await statusOf(
        h.store(bytes('A'), bytes('value'), undefined, {
          scope: 'other',
          token: await h.token({ aud: otherEndpoint }),
          blobName: 'named',
        }),
      ),
      404,
    );
    assert.equal(await count(h, 'uploads'), 1);

    // The store that names the bytes publishes them with its entry: the name takes the upload's
    // object, and the upload's row leaves.
    const stored = await h.store(bytes('A'), bytes('value'), undefined, { blobName: 'named' });
    assert.equal(stored.status, 200, await stored.clone().text());
    assert.deepEqual(await decodeResponse(stored), {});
    assert.deepEqual(await decodeResponse(await h.fetch(bytes('A'))), {
      results: [{ key: bytes('A'), entries: [{ value: bytes('value'), blob: 'named' }] }],
    });
    const download = await h.blob('named');
    assert.equal(download.status, 200);
    assert.equal(download.headers.get('Content-Length'), '70000');
    assert.deepEqual(new Uint8Array(await download.arrayBuffer()), archive);
    assert.equal(await count(h, 'uploads'), 0);
    assert.deepEqual(await rows(h, 'SELECT name, object, size FROM blobs'), [
      { name: 'named', object: waiting!.blob_object, size: 70_000 },
    ]);
    // The reservation became the blob's charge, counted once.
    assert.deepEqual(await counters(h), { charged_bytes: 5 + 70_000, entry_count: 1 });
    assert.equal(await count(h, 'garbage'), 0);
    assert.equal((await objects(h)).length, 2);
    await audit(h);

    // The lease doesn't start over when the bytes have arrived. This upload's lease loses 100
    // seconds while its body is on its way, and the end of the upload leaves it there.
    await ok(
      slowUpload(h, 'slow', bytes('slow archive'), () =>
        h.db.prepare('UPDATE uploads SET lease_until = lease_until - 100').run(),
      ),
    );
    const [slow] = await rows<{ left: number }>(
      h,
      "SELECT lease_until - unixepoch() AS left FROM uploads WHERE blob = 'slow'",
    );
    assert.ok(slow!.left > 790 && slow!.left <= 800, `${slow!.left} seconds`);
    // Its bytes wait as any upload's do.
    await ok(h.store(bytes('B'), bytes('value'), undefined, { blobName: 'slow' }));
    assert.equal(await (await h.blob('slow')).text(), 'slow archive');
    await audit(h);
  } finally {
    await h.close();
  }
});

test('two uploads of one name wait side by side: a store takes the newer bytes, and the older upload ends its lease', async () => {
  const h = await harness();
  try {
    // The first upload reserved five seconds before the second.
    await ok(h.upload('named', bytes('first')));
    await h.db.prepare('UPDATE uploads SET lease_until = lease_until - 5').run();
    const [first] = await rows<{ upload_id: string; blob_object: string }>(
      h,
      'SELECT upload_id, blob_object FROM uploads',
    );
    await ok(h.upload('named', bytes('second!')));
    // Both wait, each with its object and its reservation.
    assert.deepEqual(await rows(h, 'SELECT blob, blob_size FROM uploads ORDER BY blob_size'), [
      { blob: 'named', blob_size: 5 },
      { blob: 'named', blob_size: 7 },
    ]);
    assert.equal((await objects(h)).length, 2);
    assert.deepEqual(await counters(h), { charged_bytes: 5 + 7, entry_count: 0 });
    assert.equal(await statusOf(h.blob('named')), 404);

    await ok(h.store(bytes('A'), bytes('value'), undefined, { blobName: 'named' }));
    assert.equal(await (await h.blob('named')).text(), 'second!');
    // The store took the newer upload, whose row left. Its publication ended the lease of the
    // older one, which keeps its row and its reservation for Cron. Nothing replaced: no object
    // is in `garbage`.
    assert.deepEqual(
      await rows(h, 'SELECT upload_id, lease_until <= unixepoch() AS ended FROM uploads'),
      [{ upload_id: first!.upload_id, ended: 1 }],
    );
    assert.equal(await count(h, 'garbage'), 0);
    assert.deepEqual(await counters(h), { charged_bytes: 5 + 7 + 5, entry_count: 1 });
    const [published] = await rows(h, 'SELECT name, object, size FROM blobs');

    // A second store that names the blob shares the published bytes. The older bytes take the
    // name from them no more.
    await ok(h.store(bytes('B'), bytes('value'), undefined, { blobName: 'named' }));
    assert.equal(await (await h.blob('named')).text(), 'second!');
    assert.deepEqual(await rows(h, 'SELECT name, object, size FROM blobs'), [published]);
    assert.equal(await count(h, 'garbage'), 0);
    assert.equal(await count(h, 'uploads'), 1);
    assert.deepEqual(await counters(h), { charged_bytes: 5 + 7 + 5 + 5, entry_count: 2 });
    // Cron removes the bytes that no store took, with their row.
    await sweep(h);
    assert.equal(await count(h, 'uploads'), 0);
    assert.ok(!(await objects(h)).includes(first!.blob_object));
    assert.deepEqual(await objects(h), await named(h));
    assert.equal(await (await h.blob('named')).text(), 'second!');
    assert.deepEqual(await counters(h), { charged_bytes: 5 + 5 + 7, entry_count: 2 });
    await audit(h);
  } finally {
    await h.close();
  }
});

test('of two uploads of one name, a store takes the one that reserved last, within one second and under a clock that stepped back too', async () => {
  const h = await harness();
  try {
    // Seconds by which the first upload's lease ends later than the second's.
    for (const later of [0, 5])
      for (let i = 0; i < 6; i++) {
        const name = `named-${later}-${i}`;
        await ok(h.upload(name, bytes('first')));
        const [first] = await rows<{ upload_id: string }>(
          h,
          'SELECT upload_id FROM uploads WHERE blob = ?',
          name,
        );
        await ok(h.upload(name, bytes('second')));
        await h.db
          .prepare(
            `UPDATE uploads SET lease_until = (SELECT max(lease_until) FROM uploads)
              + CASE WHEN upload_id = ?2 THEN ?3 ELSE 0 END WHERE blob = ?1`,
          )
          .bind(name, first!.upload_id, later)
          .run();
        // The first store takes the second upload's bytes, and the next one keeps them: the first
        // upload's lease ended with that publication.
        for (const key of ['A', 'B']) {
          await ok(h.store(bytes(key), bytes('value'), undefined, { blobName: name }));
          assert.equal(await (await h.blob(name)).text(), 'second', `${name} ${key}`);
        }
        assert.deepEqual(
          await rows(
            h,
            'SELECT upload_id, lease_until <= unixepoch() AS ended FROM uploads WHERE blob = ?',
            name,
          ),
          [{ upload_id: first!.upload_id, ended: 1 }],
          name,
        );
      }
    await audit(h);
  } finally {
    await h.close();
  }
});

test('a store that names a blob of the last entry in a full namespace keeps the blob, whether or not it reserves', async () => {
  for (const options of [{}, lowered]) {
    const h = await harness(options);
    try {
      // A value of 100,000 bytes and its blob of 1,000,000 fill the namespace.
      const value = (fill: number) => new Uint8Array(100_000).fill(fill);
      await h.db.prepare("UPDATE scopes SET byte_limit = 1100000 WHERE scope_id = 'test'").run();
      const archive = new Uint8Array(1_000_000).fill(7);
      await ok(h.store(bytes('A'), value(1), archive, { blobName: 'shared' }));
      // B has a value as long and names the blob without an upload. A makes the room, and the blob
      // stays: B names it before A leaves.
      await ok(h.store(bytes('B'), value(2), undefined, { blobName: 'shared' }));
      assert.equal(await statusOf(h.fetch(bytes('A'))), 404);
      assert.equal(await statusOf(h.fetch(bytes('B'))), 200);
      const download = await h.blob('shared');
      assert.equal(download.status, 200);
      assert.deepEqual(new Uint8Array(await download.arrayBuffer()), archive);
      assert.equal(await count(h, 'blobs'), 1);
      assert.equal(await count(h, 'uploads'), 0);
      assert.deepEqual(await counters(h), { charged_bytes: 1_100_000, entry_count: 1 });
      await audit(h);
    } finally {
      await h.close();
    }
  }
});

test('a blob is stored under the name its upload and its store give, whatever its bytes', async () => {
  const h = await harness();
  try {
    // The server neither computes nor checks a name: these are no digests of their bytes.
    const names = [
      'a',
      '0',
      'A.b_c-9',
      'archive.tar.zst',
      'x'.repeat(128),
      await blobName(bytes('x')),
    ];
    for (const [i, name] of names.entries())
      await ok(
        h.store(bytes(`K${i}`), bytes('value'), bytes(`bytes of ${name}`), {
          blobName: name,
        }),
      );
    for (const [i, name] of names.entries()) {
      assert.deepEqual(((await decodeResponse(await h.fetch(bytes(`K${i}`)))) as Answer).results, [
        { key: bytes(`K${i}`), entries: [{ value: bytes('value'), blob: name }] },
      ]);
      assert.equal(await (await h.blob(name)).text(), `bytes of ${name}`);
    }
    // A name is exact.
    for (const name of ['A', 'a.b_c-9', 'archive.tar', 'x'.repeat(127)])
      assert.equal((await h.blob(name)).status, 404, name);
    assert.equal(await count(h, 'blobs'), names.length);
    await audit(h);
  } finally {
    await h.close();
  }
});

test('new bytes for a name replace what it held, and the old object waits in garbage', async () => {
  const h = await harness();
  try {
    await ok(h.store(bytes('A'), bytes('first'), bytes('old bytes'), { blobName: 'named' }));
    const [old] = await rows<{ object: string; size: number }>(h, 'SELECT object, size FROM blobs');
    assert.equal(old!.size, 9);
    assert.equal(await (await h.blob('named')).text(), 'old bytes');

    // An upload for the name leaves the new bytes waiting. The name keeps what it held, for a
    // download and in the counters, and the waiting bytes are reserved beside it.
    await ok(h.upload('named', bytes('new')));
    assert.equal(await (await h.blob('named')).text(), 'old bytes');
    assert.deepEqual(await rows(h, 'SELECT object, size FROM blobs'), [old]);
    assert.deepEqual(await counters(h), { charged_bytes: 5 + 9 + 3, entry_count: 1 });
    assert.equal(await count(h, 'garbage'), 0);
    // The store that names the blob takes the waiting bytes.
    await ok(h.store(bytes('B'), bytes('second'), undefined, { blobName: 'named' }));
    assert.equal(await count(h, 'uploads'), 0);
    const download = await h.blob('named');
    assert.equal(download.headers.get('Content-Length'), '3');
    assert.equal(await download.text(), 'new');
    // The name moved to the upload's object. Both entries name it, and its new size is charged
    // once: the namespace's counter took the difference in size.
    const [current] = await rows<{ object: string; size: number }>(
      h,
      'SELECT object, size FROM blobs',
    );
    assert.equal(await count(h, 'blobs'), 1);
    assert.equal(current!.size, 3);
    assert.notEqual(current!.object, old!.object);
    assert.deepEqual(
      ((await decodeResponse(await h.fetch([bytes('A'), bytes('B')]))) as Answer).results,
      [
        { key: bytes('A'), entries: [{ value: bytes('first'), blob: 'named' }] },
        { key: bytes('B'), entries: [{ value: bytes('second'), blob: 'named' }] },
      ],
    );
    assert.deepEqual(await counters(h), { charged_bytes: 5 + 6 + 3, entry_count: 2 });
    // The old object stays for the grace period, for a download that selected it.
    assert.deepEqual(await rows(h, 'SELECT object FROM garbage'), [{ object: old!.object }]);
    await h.cron();
    assert.ok((await objects(h)).includes(old!.object));
    await h.db.prepare('UPDATE garbage SET delete_after = 0').run();
    await h.cron();
    assert.ok(!(await objects(h)).includes(old!.object));
    assert.equal(await count(h, 'garbage'), 0);
    assert.equal(await (await h.blob('named')).text(), 'new');
    assert.deepEqual(await objects(h), await named(h));

    // The same bytes again are a replacement too, and an empty blob replaces as any other.
    await ok(h.store(bytes('B'), bytes('third'), bytes('new'), { blobName: 'named' }));
    assert.deepEqual(await rows(h, 'SELECT object FROM garbage'), [{ object: current!.object }]);
    await ok(h.store(bytes('C'), bytes('fourth'), new Uint8Array(), { blobName: 'named' }));
    assert.equal((await h.blob('named')).headers.get('Content-Length'), '0');
    assert.equal(await count(h, 'blobs'), 1);
    assert.deepEqual(await counters(h), { charged_bytes: 5 + 6 + 5 + 6, entry_count: 4 });
  } finally {
    await h.close();
  }
});

test('a store that names a blob the namespace holds shares it without another upload, as one object charged once', async () => {
  const h = await harness();
  try {
    const archive = bytes('archive');
    const name = await blobName(archive);
    await ok(h.store(bytes('A'), bytes('one'), archive));
    const shared = await h.store(bytes('B'), bytes('two'), undefined, { blobName: name });
    assert.equal(shared.status, 200, await shared.clone().text());
    assert.deepEqual(await decodeResponse(shared), {});
    // A key's next entry shares it too.
    await ok(h.store(bytes('A'), bytes('three'), undefined, { blobName: name }));
    assert.deepEqual(
      ((await decodeResponse(await h.fetch([bytes('A'), bytes('B')]))) as Answer).results,
      [
        {
          key: bytes('A'),
          entries: [
            { value: bytes('three'), blob: name },
            { value: bytes('one'), blob: name },
          ],
        },
        { key: bytes('B'), entries: [{ value: bytes('two'), blob: name }] },
      ],
    );
    assert.equal(await count(h, 'blobs'), 1);
    assert.equal((await objects(h)).filter((object) => object.endsWith('/blob')).length, 1);
    assert.equal(await count(h, 'garbage'), 0);
    assert.deepEqual(await counters(h), { charged_bytes: 3 + 3 + 5 + 7, entry_count: 3 });
    assert.deepEqual(new Uint8Array(await (await h.blob(name)).arrayBuffer()), archive);
  } finally {
    await h.close();
  }
});

test('a store that names a blob with neither waiting bytes nor a held blob is 404, and writes no object and no row', async () => {
  const h = await harness({ log: true, ...lowered });
  try {
    const archive = bytes('archive');
    const name = await blobName(archive);
    const otherToken = await h.token({ aud: otherEndpoint });
    const share = (blob: string, scope = 'test', value = bytes('value')) =>
      h.store(bytes('K'), value, undefined, {
        blobName: blob,
        scope,
        ...(scope === 'other' ? { token: otherToken } : {}),
      });
    await ok(h.store(bytes('held'), bytes('kept'), bytes('held archive'), { blobName: 'named' }));
    const before = await traces(h);
    // A value that reserves nothing, and one long enough to reserve its length under the
    // lowered `unreserved`.
    for (const value of [bytes('value'), new Uint8Array(LONG)]) {
      const unknown = await share(name, 'test', value);
      assert.equal(unknown.status, 404);
      assert.equal(version(unknown), '2');
      assert.equal(await unknown.text(), 'Not found');
      // The store ended at the statement that read its namespace, before it wrote anything.
      const line = await h.logged(unknown);
      assert.deepEqual(
        {
          outcome: line['outcome'],
          d1_queries: line['d1_queries'],
          d1_rows_read: line['d1_rows_read'],
          d1_rows_written: line['d1_rows_written'],
          r2_operations: line['r2_operations'],
        },
        {
          outcome: 'blob_missing',
          d1_queries: 1,
          d1_rows_read: 4,
          d1_rows_written: 0,
          r2_operations: 0,
        },
      );
      assert.deepEqual(await traces(h), before);
    }
    assert.equal(await read(h, 'K'), null);

    await ok(h.store(bytes('A'), bytes('one'), archive));
    assert.equal(await statusOf(share(name)), 200);
    // Only another namespace holds it.
    assert.equal(await statusOf(share(name, 'other')), 404);
    assert.equal((await h.blob(name, 'other')).status, 404);
    // A name is exact.
    for (const blob of [name.slice(0, -1), name.toUpperCase(), `${name}0`, 'sha256-'])
      assert.equal(await statusOf(share(blob)), 404, blob);
    assert.equal((await h.blob(name.slice(0, -1))).status, 404);
    // The refused stores added no entry.
    assert.deepEqual(await read(h, 'K'), ['K=value']);
    assert.equal(await count(h, 'entries', "scope_id = 'other'"), 0);
    // The blob left with its last entry.
    await used(h, 'A', 11 * DAY);
    await used(h, 'K', 11 * DAY);
    await h.cron();
    assert.equal(await statusOf(share(name)), 404);
    assert.equal((await h.blob(name)).status, 404);
    await audit(h);
  } finally {
    await h.close();
  }
});

test('a store whose blob header is no blob name is 400, and no upload has a path for such a name', async () => {
  const h = await harness();
  try {
    await ok(h.store(bytes('held'), bytes('value'), bytes('archive'), { blobName: 'named' }));
    const before = await traces(h);
    for (const name of [
      '',
      '.hidden',
      '-dash',
      '_under',
      'a/b',
      '../named',
      'a b',
      'a%2Fb',
      'né',
      'x'.repeat(129),
      'x'.repeat(257),
      'x'.repeat(5000),
    ]) {
      assert.equal(
        await statusOf(h.store(bytes('K'), bytes('value'), undefined, { blobName: name })),
        400,
        name,
      );
      // The path of an upload takes a blob name and nothing else.
      assert.equal(await statusOf(h.upload(name, bytes('upload'))), 404, name);
    }
    assert.equal(await read(h, 'K'), null);
    assert.deepEqual(await traces(h), before);
    assert.equal(await (await h.blob('named')).text(), 'archive');
    await audit(h);
  } finally {
    await h.close();
  }
});

test("a store takes no upload whose bytes R2 doesn't hold: it is 404, shares the blob the namespace holds, or takes older bytes that wait", async () => {
  const h = await harness({ log: true });
  // What the log counts for a store: the rows it read and wrote, and its R2 operations, which
  // are one question to R2 for each upload it looked at and the write of its value.
  const cost = async (response: Reply) => {
    const { status, outcome, d1_queries, d1_rows_read, d1_rows_written, r2_operations } =
      await h.logged(response);
    return { status, outcome, d1_queries, d1_rows_read, d1_rows_written, r2_operations };
  };
  const share = (key: string, name: string) =>
    h.store(bytes(key), bytes('value'), undefined, { blobName: name });
  try {
    // An upload reserved its length under a name that holds nothing, and its bytes are still on
    // their way. A store that names it asks R2 for the object, finds none, and ends before it
    // writes its value.
    await waits(h, 'coming', 'on the way', false);
    const before = await traces(h);
    const early = await share('A', 'coming');
    assert.equal(await early.text(), 'Not found');
    assert.deepEqual(await cost(early), {
      status: 404,
      outcome: 'blob_missing',
      d1_queries: 1,
      d1_rows_read: 4,
      d1_rows_written: 0,
      r2_operations: 1,
    });
    assert.deepEqual(await traces(h), before);
    assert.equal(await read(h, 'A'), null);

    // The same for a name the namespace holds: the store shares the blob it finds there.
    await ok(h.store(bytes('held'), bytes('kept'), bytes('held archive'), { blobName: 'named' }));
    const [held] = await rows(h, 'SELECT name, object, size FROM blobs');
    const coming = await waits(h, 'named', 'on the way', false);
    const shared = await share('B', 'named');
    assert.equal(shared.status, 200, await shared.clone().text());
    assert.equal((await cost(shared))['r2_operations'], 2);
    assert.equal(await (await h.blob('named')).text(), 'held archive');
    assert.deepEqual(await rows(h, 'SELECT name, object, size FROM blobs'), [held]);
    assert.equal(await count(h, 'garbage'), 0);
    // The upload still has its lease, and a store takes its bytes once they have arrived.
    await h.bucket.put(coming.blob_object, 'on the way');
    const taken = await share('C', 'named');
    assert.equal(taken.status, 200, await taken.clone().text());
    assert.equal((await cost(taken))['r2_operations'], 2);
    assert.equal(await (await h.blob('named')).text(), 'on the way');
    assert.equal(await count(h, 'uploads', "blob = 'named'"), 0);
    assert.equal(await count(h, 'garbage'), 1);

    // Two uploads of one name, and the bytes of the newer one have not arrived. The store looks
    // at the newer first and takes the older, whose bytes R2 holds: two questions to R2 and one
    // write. The upload on its way reserved later, so it keeps its lease.
    await ok(h.upload('twice', bytes('older')));
    await h.db
      .prepare("UPDATE uploads SET lease_until = lease_until - 5 WHERE blob = 'twice'")
      .run();
    const newer = await waits(h, 'twice', 'newer!', false);
    const older = await share('D', 'twice');
    assert.equal(older.status, 200, await older.clone().text());
    assert.equal((await cost(older))['r2_operations'], 3);
    assert.equal(await (await h.blob('twice')).text(), 'older');
    assert.deepEqual(
      await rows(
        h,
        "SELECT upload_id, lease_until <= unixepoch() AS ended FROM uploads WHERE blob = 'twice'",
      ),
      [{ upload_id: newer.upload_id, ended: 0 }],
    );
    // Its bytes arrive after that, and the next store that names the blob takes them: the name
    // moves to the newer bytes.
    await h.bucket.put(newer.blob_object, 'newer!');
    const late = await share('E', 'twice');
    assert.equal(late.status, 200, await late.clone().text());
    assert.equal((await cost(late))['r2_operations'], 2);
    assert.equal(await (await h.blob('twice')).text(), 'newer!');
    assert.equal(await count(h, 'uploads', "blob = 'twice'"), 0);
    await audit(h);
    // Cron removes the uploads that no store took, with the objects that arrived.
    await sweep(h);
    assert.equal(await count(h, 'uploads'), 0);
    assert.deepEqual(await objects(h), await named(h));
  } finally {
    await h.close();
  }
});

test('a blob stays while an entry names it and goes with the last one', async () => {
  const h = await harness();
  try {
    const archive = bytes('archive');
    const name = await blobName(archive);
    await ok(h.store(bytes('A'), bytes('one'), archive));
    await ok(h.store(bytes('B'), bytes('two'), undefined, { blobName: name }));
    const [blob] = await rows<{ object: string }>(h, 'SELECT object FROM blobs');

    // The entry that uploaded the bytes expires first. The blob stays for the entry that shares it.
    await used(h, 'A', 11 * DAY);
    await h.cron();
    assert.equal(await read(h, 'A'), null);
    assert.equal(await count(h, 'entries'), 1);
    assert.equal(await (await h.blob(name)).text(), 'archive');
    assert.deepEqual(await counters(h), { charged_bytes: 3 + 7, entry_count: 1 });
    assert.equal(await count(h, 'garbage', `object = '${blob!.object}'`), 0);
    // An expired entry still holds its blob until Cron removes it, so a store can name the blob.
    await used(h, 'B', 11 * DAY);
    assert.equal(await read(h, 'B'), null);
    await ok(h.store(bytes('C'), bytes('three'), undefined, { blobName: name }));
    await sweep(h);
    assert.equal(await count(h, 'entries'), 1);
    assert.equal(await (await h.blob(name)).text(), 'archive');
    assert.ok((await objects(h)).includes(blob!.object));

    // The last entry that names the blob takes it along.
    await used(h, 'C', 11 * DAY);
    await h.cron();
    assert.equal((await h.blob(name)).status, 404);
    assert.equal(await count(h, 'blobs'), 0);
    assert.equal(await count(h, 'garbage', `object = '${blob!.object}'`), 1);
    assert.deepEqual(await counters(h), { charged_bytes: 0, entry_count: 0 });
    await sweep(h);
    assert.deepEqual(await objects(h), []);
  } finally {
    await h.close();
  }
});

test('a fetch records a use only when the recorded use is half a retention old, in a namespace with room', async () => {
  const h = await harness();
  try {
    for (const key of ['A', 'B', 'C']) await ok(h.store(bytes(key), bytes(key)));
    // Half of the 7 days is 84 hours. A fetch of an entry stored just now writes nothing.
    await used(h, 'A', 83 * HOUR);
    await used(h, 'B', 85 * HOUR);
    await used(h, 'C', 5 * DAY);
    const before = { A: await usedAt(h, 'A'), C: await usedAt(h, 'C') };
    assert.deepEqual(await read(h, ['A', 'B']), ['A=A', 'B=B']);
    // The write comes after the response. It covers the entry used 85 hours ago and leaves the one
    // used 83 hours ago and the one the fetch didn't name.
    await recorded(h, 'B');
    assert.deepEqual(await usedAt(h, 'A'), before.A);
    assert.deepEqual(await usedAt(h, 'C'), before.C);

    // The recorded use is fresh now, so the next fetches write nothing for half a retention.
    await used(h, 'B', 3 * DAY);
    const fresh = await usedAt(h, 'B');
    assert.deepEqual(await read(h, ['B', 'C']), ['B=B', 'C=C']);
    await recorded(h, 'C');
    assert.deepEqual(await usedAt(h, 'B'), fresh);
    assert.deepEqual(await usedAt(h, 'A'), before.A);
    // A fetch that misses records nothing.
    await used(h, 'C', 5 * DAY);
    const unused = await usedAt(h, 'C');
    assert.equal(await read(h, 'missing'), null);
    await used(h, 'A', 4 * DAY);
    assert.deepEqual(await read(h, 'A'), ['A=A']);
    await recorded(h, 'A');
    assert.deepEqual(await usedAt(h, 'C'), unused);
  } finally {
    await h.close();
  }
});

test('a namespace within a fifth of a limit records a use when the recorded use is a day old', async () => {
  const h = await harness();
  try {
    // 5 entries of 1 byte. Each case sets one limit and says whether the namespace is near it.
    for (const key of ['A', 'B', 'C', 'D', 'E']) await ok(h.store(bytes(key), bytes('v')));
    for (const [limit, near] of [
      // 5 of 6 entries are more than four fifths, and 5 of 7 are less.
      ['entry_limit = 6', true],
      ['entry_limit = 7', false],
      ['byte_limit = 6', true],
      ['byte_limit = 7', false],
    ] as const) {
      await h.db
        .prepare(
          `UPDATE scopes SET entry_limit = 20000, byte_limit = 8000000000 WHERE scope_id = 'test'`,
        )
        .run();
      await h.db.prepare(`UPDATE scopes SET ${limit} WHERE scope_id = 'test'`).run();
      assert.equal(await recordsDayOld(h), near, limit);
    }
  } finally {
    await h.close();
  }
});

test('a store that finds the deployment within a fifth of a limit records the time once an hour, and fetches record a use that is a day old for a retention after it', async () => {
  const h = await harness();
  try {
    const token = await h.token({ aud: otherEndpoint });
    const store = (key: string) =>
      ok(h.store(bytes(key), bytes('v'), undefined, { scope: 'other', token }));
    const nearAt = async () =>
      (await rows<{ at: number }>(h, 'SELECT near_limit_at AS at FROM deployment'))[0]!.at;
    // 5 entries of 1 byte in one namespace, far from its own limits. The deployment's limits count
    // what every namespace holds, which a fetch doesn't read: a store does, and records the time.
    for (const key of ['A', 'B', 'C', 'D', 'E']) await ok(h.store(bytes(key), bytes('v')));
    assert.equal(await nearAt(), 0);
    assert.equal(await recordsDayOld(h), false);
    // The other namespace's store makes it 6 entries, under four fifths of 8. A lower limit alone
    // changes nothing for fetches until a store reads the usage.
    await h.db.prepare('UPDATE deployment SET entry_limit = 8').run();
    await store('O1');
    assert.equal(await nearAt(), 0);
    await h.db.prepare('UPDATE deployment SET entry_limit = 7').run();
    assert.equal(await recordsDayOld(h), false);
    // 7 entries of 7: the store records the time, and the fetches of every namespace follow.
    await store('O2');
    const first = await nearAt();
    assert.ok(first > 0);
    assert.equal(await recordsDayOld(h), true);

    // A store rewrites the time when it is an hour old, and not before.
    await h.db
      .prepare('UPDATE deployment SET entry_limit = 20000, near_limit_at = unixepoch() - 3540')
      .run();
    const recent = await nearAt();
    await h.db.prepare('UPDATE deployment SET entry_limit = 9').run();
    await store('O3');
    assert.equal(await nearAt(), recent);
    await h.db.prepare('UPDATE deployment SET near_limit_at = unixepoch() - 3600').run();
    await store('O4');
    assert.ok((await nearAt()) > recent + 3000);
    // With room again, no store records the time, and fetches go back to half a retention once the
    // recorded time is a retention old.
    await h.db.prepare('UPDATE deployment SET entry_limit = 20000').run();
    const kept = await nearAt();
    await store('O5');
    assert.equal(await nearAt(), kept);
    await h.db
      .prepare('UPDATE deployment SET near_limit_at = unixepoch() - ?1')
      .bind(7 * DAY - 60)
      .run();
    assert.equal(await recordsDayOld(h), true);
    await h.db
      .prepare('UPDATE deployment SET near_limit_at = unixepoch() - ?1')
      .bind(7 * DAY)
      .run();
    assert.equal(await recordsDayOld(h), false);

    // Bytes count as entries do: 11 bytes of 14 are less than four fifths, and 11 of 13 are more.
    await h.db.prepare('UPDATE deployment SET byte_limit = 14').run();
    await store('O6');
    assert.equal(await recordsDayOld(h), false);
    await h.db.prepare('UPDATE deployment SET byte_limit = 13').run();
    await h.db
      .prepare("DELETE FROM entries WHERE scope_id = 'other' AND key = CAST('O6' AS BLOB)")
      .run();
    await store('O7');
    assert.equal(await recordsDayOld(h), true);
    await audit(h);
  } finally {
    await h.close();
  }
});

test('a fetch records a use only for the entries it returned', async () => {
  const h = await harness();
  try {
    for (const key of ['K', 'L'])
      for (const value of ['one', 'two', 'three']) await ok(h.store(bytes(key), bytes(value)));
    await used(h, 'K', 4 * DAY);
    await used(h, 'L', 4 * DAY);
    // K's oldest entry expired, and Cron has not removed its row yet.
    await h.db
      .prepare(
        "UPDATE entries SET used_at = unixepoch() - ?1 WHERE key = CAST('K' AS BLOB) AND seq = 1",
      )
      .bind(11 * DAY)
      .run();
    const expired = (await usedAt(h, 'K'))[1];
    assert.deepEqual(await read(h, 'K'), ['K=three,two']);
    await eventually(async () => {
      const times = await usedAt(h, 'K');
      return times[2]! > expired! + 10 * DAY && times[3]! > expired! + 10 * DAY;
    }, 'the use of the entries of K');
    // The fetch didn't return the expired entry, so it stays expired.
    assert.equal((await usedAt(h, 'K'))[1], expired);
    assert.deepEqual(await read(h, 'K'), ['K=three,two']);
    await h.cron();
    assert.deepEqual(Object.keys(await usedAt(h, 'K')), ['2', '3']);

    // L holds one entry more than the namespace's limit now lets a fetch return.
    await h.db.prepare("UPDATE scopes SET entries_per_key = 2 WHERE scope_id = 'test'").run();
    const beyond = (await usedAt(h, 'L'))[1];
    assert.deepEqual(await read(h, 'L'), ['L=three,two']);
    await eventually(async () => {
      const times = await usedAt(h, 'L');
      return times[2]! > beyond! + DAY && times[3]! > beyond! + DAY;
    }, 'the use of the entries of L');
    assert.equal((await usedAt(h, 'L'))[1], beyond);
  } finally {
    await h.close();
  }
});

test('a namespace with a retention of a day records a use after half a day, or after a seventh of a day near a limit', async () => {
  const h = await harness();
  try {
    await h.db
      .prepare("UPDATE scopes SET retention_seconds = ?1 WHERE scope_id = 'test'")
      .bind(DAY)
      .run();
    for (const key of ['A', 'B']) await ok(h.store(bytes(key), bytes(key)));
    await used(h, 'A', 11 * HOUR);
    await used(h, 'B', 13 * HOUR);
    let before = await usedAt(h, 'A');
    assert.deepEqual(await read(h, ['A', 'B']), ['A=A', 'B=B']);
    await recorded(h, 'B');
    assert.deepEqual(await usedAt(h, 'A'), before);
    // Near a limit, a seventh of a day: 12342 seconds, about 3.4 hours. A whole day would let the
    // order of this namespace's entries lag by its retention.
    await h.db.prepare("UPDATE scopes SET entry_limit = 2 WHERE scope_id = 'test'").run();
    await used(h, 'A', 3 * HOUR);
    await used(h, 'B', 4 * HOUR);
    before = await usedAt(h, 'A');
    assert.deepEqual(await read(h, ['A', 'B']), ['A=A', 'B=B']);
    await recorded(h, 'B');
    assert.deepEqual(await usedAt(h, 'A'), before);
    // An entry exists for a day and a half after its recorded use, so a use that half a day left
    // unrecorded still has its whole day.
    await used(h, 'A', 36 * HOUR - HOUR);
    await used(h, 'B', 36 * HOUR);
    assert.deepEqual(await read(h, ['A', 'B']), ['A=A']);
    await recorded(h, 'A');
    // Cron removes the ended entry once the grace period has passed too.
    await h.cron();
    assert.equal(await count(h, 'entries'), 2);
    await used(h, 'B', 36 * HOUR + 600);
    await h.cron();
    assert.deepEqual(await read(h, ['A', 'B']), ['A=A']);
    assert.equal(await count(h, 'entries'), 1);
  } finally {
    await h.close();
  }
});

test('a namespace with a retention of 30 days records a use after a day near a limit', async () => {
  const h = await harness();
  try {
    // A seventh of the retention is more than four days. Near a limit the day is the bound.
    await h.db
      .prepare("UPDATE scopes SET retention_seconds = ?1, entry_limit = 2 WHERE scope_id = 'test'")
      .bind(30 * DAY)
      .run();
    for (const key of ['A', 'B']) await ok(h.store(bytes(key), bytes(key)));
    await used(h, 'A', 23 * HOUR);
    await used(h, 'B', 25 * HOUR);
    const before = await usedAt(h, 'A');
    assert.deepEqual(await read(h, ['A', 'B']), ['A=A', 'B=B']);
    await recorded(h, 'B');
    assert.deepEqual(await usedAt(h, 'A'), before);
  } finally {
    await h.close();
  }
});

test('a late record of a use revives no entry that expired, was purged or was disabled since the fetch', async () => {
  const h = await harness();
  try {
    for (const value of ['one', 'two']) await ok(h.store(bytes('A'), bytes(value)));
    await ok(
      h.store(bytes('A'), bytes('other'), undefined, {
        scope: 'other',
        token: await h.token({ aud: otherEndpoint }),
      }),
    );
    await used(h, 'A', 4 * DAY, 'other');
    const other = await usedAt(h, 'A', 'other');
    // What a fetch does after its response: `41` is the key in hex, then the entry's `seq`.
    const record = (...entries: string[]) => recordUse(h.db, 'test', ['41'], entries);
    const unchanged = async (...entries: string[]) => {
      const before = await usedAt(h, 'A');
      await record(...entries);
      assert.deepEqual(await usedAt(h, 'A'), before);
    };

    // The fetch returned the first entry alone. The second keeps its time.
    await used(h, 'A', 4 * DAY);
    const before = await usedAt(h, 'A');
    await record('41:1');
    const after = await usedAt(h, 'A');
    assert.ok(after[1]! > before[1]! + DAY);
    assert.equal(after[2], before[2]);
    // A use recorded an hour ago is fresh.
    await used(h, 'A', HOUR);
    await unchanged('41:1', '41:2');
    // The entries expired between the fetch's read and its write.
    await used(h, 'A', 11 * DAY);
    await unchanged('41:1', '41:2');
    assert.equal(await read(h, 'A'), null);
    // The namespace or the deployment was disabled.
    await used(h, 'A', 4 * DAY);
    for (const [off, on] of [
      ["UPDATE scopes SET enabled = 0 WHERE scope_id = 'test'", 'UPDATE scopes SET enabled = 1'],
      ['UPDATE deployment SET enabled = 0', 'UPDATE deployment SET enabled = 1'],
    ] as const) {
      await h.db.prepare(off).run();
      await unchanged('41:1', '41:2');
      await h.db.prepare(on).run();
    }
    // A name of no entry changes nothing.
    await unchanged('41:3', '42:1', '41', ':1', '');
    // Enabled again, the same write records the use of both, in this namespace only.
    await record('41:1', '41:2');
    const renewed = await usedAt(h, 'A');
    assert.ok(renewed[1]! > before[1]! + DAY && renewed[2]! > before[2]! + DAY);
    assert.deepEqual(await usedAt(h, 'A', 'other'), other);
    assert.deepEqual(await read(h, 'A'), ['A=two,one']);
    // A purge withdrew the entries, and the operator turned the namespace on again.
    await used(h, 'A', 4 * DAY);
    await purge(h);
    await enable(h);
    await unchanged('41:1', '41:2');
    assert.equal(await read(h, 'A'), null);
  } finally {
    await h.close();
  }
});

test('an entry is hidden from fetch one and a half retentions after its recorded use, and Cron deletes it with its value object 600 seconds later', async () => {
  const h = await harness();
  try {
    const otherToken = await h.token({ aud: otherEndpoint });
    await ok(h.store(bytes('A'), bytes('a'), bytes('archive'), { blobName: 'named' }));
    await ok(h.store(bytes('B'), bytes('b')));
    await ok(h.store(bytes('A'), bytes('o'), undefined, { scope: 'other', token: otherToken }));
    const [expiring] = await rows<{ value_object: string; object: string }>(
      h,
      `SELECT e.value_object, b.object FROM entries e JOIN blobs b ON b.scope_id = e.scope_id AND b.name = e.blob`,
    );
    // An entry ends 10 and a half days after its recorded use: the 7 days of the retention, and
    // the half retention that a use can go unrecorded. An hour less, and a fetch returns it and
    // uses it.
    const KEPT = 10 * DAY + 12 * HOUR;
    await used(h, 'A', KEPT);
    await used(h, 'B', KEPT - HOUR);
    assert.equal(await read(h, 'A'), null);
    assert.deepEqual(await read(h, ['A', 'B']), ['B=b']);
    await recorded(h, 'B');
    // A fetch that selected the entry just before it ended can still read its value: Cron leaves
    // the row and the objects for the grace period.
    for (const age of [KEPT, KEPT + 590]) {
      await used(h, 'A', age);
      await h.cron();
      assert.equal(await read(h, 'A'), null);
      assert.equal(await count(h, 'entries', "scope_id = 'test'"), 2, `${age} seconds`);
      assert.equal(await count(h, 'garbage'), 0);
      assert.equal((await objects(h)).length, 4);
    }

    await used(h, 'A', KEPT + 600);
    await h.cron();
    assert.equal(await count(h, 'entries', "scope_id = 'test'"), 1);
    assert.equal(await read(h, 'A'), null);
    assert.equal((await h.blob('named')).status, 404);
    assert.deepEqual(await read(h, 'B'), ['B=b']);
    assert.deepEqual(await counters(h), { charged_bytes: 1, entry_count: 1 });
    // The run deleted the value object before the row, so no `garbage` row follows it. The blob
    // waits there for its own grace period: a download selects it without its entry.
    assert.deepEqual(await rows(h, 'SELECT object FROM garbage'), [{ object: expiring!.object }]);
    assert.ok(!(await objects(h)).includes(expiring!.value_object));
    assert.ok((await objects(h)).includes(expiring!.object));
    await h.cron();
    assert.equal((await objects(h)).length, 3);
    await h.db.prepare('UPDATE garbage SET delete_after = 0').run();
    await h.cron();
    assert.deepEqual(await objects(h), await named(h));
    assert.equal((await objects(h)).length, 2);

    // Each namespace has a retention of its own.
    await h.db
      .prepare("UPDATE scopes SET retention_seconds = ?1 WHERE scope_id = 'other'")
      .bind(HOUR)
      .run();
    await used(h, 'A', 2 * HOUR, 'other');
    await used(h, 'B', 2 * HOUR);
    assert.equal(await read(h, 'A', 'other'), null);
    assert.deepEqual(await read(h, 'B'), ['B=b']);
    await h.cron();
    assert.equal(await count(h, 'entries', "scope_id = 'other'"), 0);
    assert.equal(await count(h, 'entries', "scope_id = 'test'"), 1);
    await audit(h);
  } finally {
    await h.close();
  }
});

test('Cron expires at most GC_BATCH_SIZE entries a run', async () => {
  const h = await harness();
  try {
    const token = await h.token();
    const keys = Array.from({ length: 20 }, (_, i) => `key-${i}`);
    for (const key of keys) await ok(h.store(bytes(key), bytes('value'), undefined, { token }));
    await h.db
      .prepare('UPDATE entries SET used_at = unixepoch() - ?1')
      .bind(11 * DAY)
      .run();
    // No fetch returns them, whether or not Cron reached them.
    assert.equal(await read(h, keys), null);
    await h.cron();
    assert.equal(await count(h, 'entries'), 4);
    assert.deepEqual(await counters(h), { charged_bytes: 20, entry_count: 4 });
    // The run deleted the value objects of the entries it removed, and no other.
    assert.deepEqual(await objects(h), await named(h));
    assert.equal(await read(h, keys), null);
    await h.cron();
    assert.equal(await count(h, 'entries'), 0);
    assert.deepEqual(await counters(h), { charged_bytes: 0, entry_count: 0 });
    assert.deepEqual(await objects(h), []);
    assert.equal(await count(h, 'garbage'), 0);
  } finally {
    await h.close();
  }
});

test('an entry that a store drops leaves its value object to garbage, also when it expired long before', async () => {
  const h = await harness();
  try {
    await h.db
      .prepare("UPDATE scopes SET entries_per_key = 1, entry_limit = 2 WHERE scope_id = 'test'")
      .run();
    await ok(h.store(bytes('A'), bytes('a1')));
    await ok(h.store(bytes('B'), bytes('b')));
    const old = await named(h);
    // Both entries expired long ago, and no Cron run has removed them.
    await h.db.prepare('UPDATE entries SET used_at = 0').run();
    // The key's limit drops the first, and the namespace's limit the second. No store deletes an
    // object, so each one needs its `garbage` row.
    await ok(h.store(bytes('A'), bytes('a2')));
    assert.equal(await count(h, 'garbage'), 1);
    await ok(h.store(bytes('C'), bytes('c')));
    assert.deepEqual(await held(h), ['A#2', 'C#1']);
    assert.deepEqual(
      (await rows<{ object: string }>(h, 'SELECT object FROM garbage ORDER BY object')).map(
        (row) => row.object,
      ),
      old,
    );
    await h.cron();
    assert.equal((await objects(h)).length, 4);
    await h.db.prepare('UPDATE garbage SET delete_after = 0').run();
    await h.cron();
    assert.deepEqual(await objects(h), await named(h));
    assert.equal((await objects(h)).length, 2);
    await audit(h);
  } finally {
    await h.close();
  }
});

test('a purge withdraws entries, blobs and waiting bytes from fetch, download and stores, and they stay gone when the namespace is on again', async () => {
  const h = await harness();
  try {
    const otherToken = await h.token({ aud: otherEndpoint });
    await ok(h.store(bytes('A'), bytes('a'), bytes('archive'), { blobName: 'named' }));
    await ok(h.store(bytes('B'), bytes('b')));
    await ok(
      h.store(bytes('A'), bytes('o'), bytes('theirs'), {
        scope: 'other',
        token: otherToken,
        blobName: 'named',
      }),
    );
    const share = (name = 'named') =>
      statusOf(h.store(bytes('C'), bytes('c'), undefined, { blobName: name }));
    assert.equal(await share(), 200);
    // Bytes that no store has named yet.
    await ok(h.upload('waiting', bytes('uploaded before the purge')));
    const before = await traces(h);

    await purge(h);
    await enable(h);
    assert.equal(await read(h, ['A', 'B', 'C']), null);
    assert.equal(await statusOf(h.blob('named')), 404);
    // No store shares the withdrawn blob or takes the bytes that waited. A refused store writes
    // nothing.
    assert.equal(await share(), 404);
    assert.equal(await share('waiting'), 404);
    // The purge wrote the namespace's row alone. The entries, the blob, the upload and the objects
    // wait for Cron, still counted.
    assert.deepEqual(await traces(h), before);
    assert.deepEqual(await held(h), ['A#1', 'B#1', 'C#1']);
    assert.equal(await count(h, 'blobs', "scope_id = 'test'"), 1);
    assert.equal(await count(h, 'uploads'), 1);
    // The other namespace keeps what it holds.
    assert.deepEqual(await read(h, 'A', 'other'), ['A=o']);
    assert.equal(await (await h.blob('named', 'other')).text(), 'theirs');
    await audit(h);
  } finally {
    await h.close();
  }
});

test('a store after a purge is visible, also under a key and a blob name that the purge withdrew', async () => {
  const h = await harness();
  try {
    await ok(h.store(bytes('A'), bytes('old'), bytes('old archive'), { blobName: 'named' }));
    const [withdrawn] = await rows<{ object: string }>(h, 'SELECT object FROM blobs');
    await purge(h);
    await enable(h);
    await ok(h.store(bytes('A'), bytes('new'), bytes('new archive'), { blobName: 'named' }));
    assert.deepEqual(await decodeResponse(await h.fetch(bytes('A'))), {
      results: [{ key: bytes('A'), entries: [{ value: bytes('new'), blob: 'named' }] }],
    });
    assert.equal(await (await h.blob('named')).text(), 'new archive');
    // The name holds bytes again, so a store can share it.
    await ok(h.store(bytes('B'), bytes('b'), undefined, { blobName: 'named' }));
    assert.deepEqual(await read(h, ['A', 'B']), ['A=new', 'B=b']);
    // The new bytes took the name from the withdrawn ones, whose object waits in `garbage`.
    assert.deepEqual(await rows(h, 'SELECT object FROM garbage'), [{ object: withdrawn!.object }]);
    assert.deepEqual(await held(h), ['A#1', 'A#2', 'B#1']);
    await audit(h);

    // Cron removes the withdrawn entry 600 seconds after the purge. The blob stays with the
    // entries that name it now.
    await used(h, 'A', HOUR, 'test', 1);
    await h.db
      .prepare("UPDATE scopes SET purged_at = unixepoch() - 600 WHERE scope_id = 'test'")
      .run();
    await h.cron();
    assert.deepEqual(await held(h), ['A#2', 'B#1']);
    assert.deepEqual(await read(h, ['A', 'B']), ['A=new', 'B=b']);
    assert.equal(await (await h.blob('named')).text(), 'new archive');
    await audit(h);
  } finally {
    await h.close();
  }
});

test('a store that the clock puts in the second of a purge, or before it, is visible', async () => {
  const h = await harness();
  try {
    await ok(h.store(bytes('A'), bytes('old')));
    // The purge's second, as a clock that runs a few seconds behind reads it.
    await h.db
      .prepare("UPDATE scopes SET purged_at = unixepoch() + 5 WHERE scope_id = 'test'")
      .run();
    assert.equal(await read(h, 'A'), null);
    await ok(h.store(bytes('A'), bytes('new'), bytes('archive'), { blobName: 'named' }));
    await ok(h.store(bytes('B'), bytes('b'), undefined, { blobName: 'named' }));
    assert.deepEqual(await read(h, ['A', 'B']), ['A=new', 'B=b']);
    assert.equal(await (await h.blob('named')).text(), 'archive');
  } finally {
    await h.close();
  }
});

test('Cron removes what a purge withdrew once the purge is 600 seconds old', async () => {
  const h = await harness();
  try {
    await ok(h.store(bytes('A'), bytes('a'), bytes('archive'), { blobName: 'named' }));
    await ok(h.store(bytes('B'), bytes('b')));
    await ok(
      h.store(bytes('A'), bytes('o'), undefined, {
        scope: 'other',
        token: await h.token({ aud: otherEndpoint }),
      }),
    );
    const [blob] = await rows<{ object: string }>(h, 'SELECT object FROM blobs');
    const kept = await rows<{ value_object: string }>(
      h,
      "SELECT value_object FROM entries WHERE scope_id = 'other'",
    );
    await used(h, 'A', HOUR);
    await used(h, 'B', HOUR);
    const purgedFor = (seconds: number) =>
      h.db
        .prepare("UPDATE scopes SET purged_at = unixepoch() - ?1 WHERE scope_id = 'test'")
        .bind(seconds)
        .run();
    // A fetch that selected an entry just before the purge can still read its value: Cron leaves
    // the rows and the objects for the grace period.
    for (const seconds of [0, 590]) {
      await purgedFor(seconds);
      await h.cron();
      assert.equal(await read(h, ['A', 'B']), null, `${seconds} seconds`);
      assert.deepEqual(await held(h), ['A#1', 'B#1'], `${seconds} seconds`);
      assert.equal((await objects(h)).length, 4);
      assert.equal(await count(h, 'garbage'), 0);
    }
    await purgedFor(600);
    await h.cron();
    assert.deepEqual(await held(h), []);
    assert.deepEqual(await counters(h), { charged_bytes: 0, entry_count: 0 });
    // The run deleted the value objects before the rows. The blob waits in `garbage` for its own
    // grace period.
    assert.deepEqual(await rows(h, 'SELECT object FROM garbage'), [{ object: blob!.object }]);
    assert.deepEqual(await objects(h), [blob!.object, kept[0]!.value_object].sort());
    await h.db.prepare('UPDATE garbage SET delete_after = 0').run();
    await h.cron();
    assert.deepEqual(await objects(h), [kept[0]!.value_object]);
    // The other namespace keeps its entry.
    assert.deepEqual(await read(h, 'A', 'other'), ['A=o']);
    await audit(h);
  } finally {
    await h.close();
  }
});

test('a full namespace drops the entries that a purge withdrew before any live one', async () => {
  const h = await harness();
  try {
    await h.db.prepare("UPDATE scopes SET entry_limit = 3 WHERE scope_id = 'test'").run();
    await ok(h.store(bytes('A'), bytes('a')));
    await ok(h.store(bytes('B'), bytes('b')));
    await purge(h);
    await enable(h);
    // The withdrawn rows count against the limit until they leave.
    await ok(h.store(bytes('C'), bytes('c')));
    assert.deepEqual(await held(h), ['A#1', 'B#1', 'C#1']);
    assert.deepEqual(await counters(h), { charged_bytes: 3, entry_count: 3 });
    // Each store over the limit takes one of them.
    await ok(h.store(bytes('D'), bytes('d')));
    assert.deepEqual(await held(h), ['B#1', 'C#1', 'D#1']);
    await ok(h.store(bytes('E'), bytes('e')));
    assert.deepEqual(await held(h), ['C#1', 'D#1', 'E#1']);
    assert.deepEqual(await read(h, ['A', 'B', 'C', 'D', 'E']), ['C=c', 'D=d', 'E=e']);
    // Only then does a live entry leave.
    await ok(h.store(bytes('F'), bytes('f')));
    assert.deepEqual(await read(h, ['C', 'D', 'E', 'F']), ['D=d', 'E=e', 'F=f']);
    await audit(h);
  } finally {
    await h.close();
  }
});

test('a namespace at its entry limit drops exactly its least recently used entry for a new one, and a fetched entry survives', async () => {
  const h = await harness();
  try {
    await h.db.prepare("UPDATE scopes SET entry_limit = 3 WHERE scope_id = 'test'").run();
    await ok(h.store(bytes('A'), bytes('a1')));
    await ok(h.store(bytes('A'), bytes('a2')));
    await ok(h.store(bytes('B'), bytes('b')));
    assert.deepEqual(await counters(h), { charged_bytes: 5, entry_count: 3 });
    // The entry used least recently is one of the two that A holds.
    await used(h, 'A', 3 * HOUR, 'test', 1);
    await used(h, 'B', 2 * HOUR);
    await used(h, 'A', HOUR, 'test', 2);
    // The store of a fourth entry is not refused. That one entry leaves, and its key keeps the
    // other.
    await ok(h.store(bytes('C'), bytes('c')));
    assert.deepEqual(await held(h), ['A#2', 'B#1', 'C#1']);
    assert.deepEqual(await read(h, ['A', 'B', 'C']), ['A=a2', 'B=b', 'C=c']);
    assert.deepEqual(await counters(h), { charged_bytes: 4, entry_count: 3 });
    // Another entry for a key the namespace holds is one entry more as well.
    await ok(h.store(bytes('C'), bytes('c2')));
    assert.deepEqual(await held(h), ['A#2', 'C#1', 'C#2']);
    assert.deepEqual(await read(h, ['A', 'B', 'C']), ['A=a2', 'C=c2,c']);

    // A holds the entry used longest ago, and a fetch has just returned it.
    await used(h, 'A', 3 * DAY);
    await used(h, 'C', 2 * DAY);
    assert.deepEqual(await read(h, 'A'), ['A=a2']);
    await recorded(h, 'A');
    await ok(h.store(bytes('D'), bytes('d')));
    assert.deepEqual(await held(h), ['A#2', 'C#2', 'D#1']);
    assert.deepEqual(await read(h, ['A', 'C', 'D']), ['A=a2', 'C=c2', 'D=d']);
    assert.deepEqual(await counters(h), { charged_bytes: 5, entry_count: 3 });
    await audit(h);
  } finally {
    await h.close();
  }
});

test('a store into a namespace over a lowered entry limit drops exactly the excess, least recently used first', async () => {
  const h = await harness();
  try {
    const keys = ['A', 'B', 'C', 'D', 'E'];
    for (const key of keys) await ok(h.store(bytes(key), bytes(key.toLowerCase())));
    for (const [i, key] of keys.entries()) await used(h, key, (keys.length - i) * HOUR);
    // Lowering the limit drops nothing by itself.
    await h.db.prepare("UPDATE scopes SET entry_limit = 3 WHERE scope_id = 'test'").run();
    assert.deepEqual(await read(h, keys), ['A=a', 'B=b', 'C=c', 'D=d', 'E=e']);
    // A sixth entry makes the namespace three over, and the three used least recently leave.
    await ok(h.store(bytes('F'), bytes('f')));
    assert.deepEqual(await held(h), ['D#1', 'E#1', 'F#1']);
    assert.deepEqual(await read(h, [...keys, 'F']), ['D=d', 'E=e', 'F=f']);
    assert.deepEqual(await counters(h), { charged_bytes: 3, entry_count: 3 });
    assert.equal(await count(h, 'garbage'), 3);
    await audit(h);
  } finally {
    await h.close();
  }
});

test('a store at the entry limit never drops the entry it just added, whatever its key', async () => {
  const h = await harness();
  try {
    await h.db.prepare("UPDATE scopes SET entry_limit = 1 WHERE scope_id = 'test'").run();
    // Stores within one second record the same time, so the time alone can't tell which entry is
    // the new one. The older entry's time is set a few seconds ahead, which stands for a tie that
    // goes against the new entry, whose key sorts before or after the key that must go, or is the
    // same key.
    for (const [older, newer] of [
      ['B', 'A'],
      ['C', 'D'],
      ['E', 'E'],
    ] as const) {
      await ok(h.store(bytes(older), bytes('old')));
      await h.db.prepare('UPDATE entries SET used_at = unixepoch() + 5').run();
      await ok(h.store(bytes(newer), bytes('new')));
      assert.deepEqual(await read(h, [older, newer]), [`${newer}=new`], `${older} then ${newer}`);
      assert.deepEqual(await counters(h), { charged_bytes: 3, entry_count: 1 });
    }
    await audit(h);
  } finally {
    await h.close();
  }
});

test('a namespace at its byte limit drops its least recently used entries to fit a store that reserves', async () => {
  const h = await harness(reserving);
  const fill = (byte: number) => new Uint8Array(3000).fill(byte);
  // The namespace has room for one byte more.
  const tighten = () =>
    h.db.prepare("UPDATE scopes SET byte_limit = charged_bytes + 1 WHERE scope_id = 'test'").run();
  try {
    await ok(h.store(bytes('A'), bytes('a'), fill(1), { blobName: 'first' }));
    await ok(h.store(bytes('B'), bytes('b')));
    await used(h, 'A', 2 * HOUR);
    await used(h, 'B', HOUR);
    // A store's value is one byte longer than the room left. The entry used least recently leaves
    // with its blob, which frees enough, and the next one stays.
    await tighten();
    await ok(h.store(bytes('C'), bytes('cc')));
    assert.deepEqual(await read(h, ['A', 'B', 'C']), ['B=b', 'C=cc']);
    assert.equal((await h.blob('first')).status, 404);
    assert.deepEqual(await counters(h), { charged_bytes: 3, entry_count: 2 });

    // Two entries share a blob. Dropping the first frees its value alone, one byte of the two that
    // the store needs, so the second goes too.
    await h.db.prepare("UPDATE scopes SET byte_limit = 1000000 WHERE scope_id = 'test'").run();
    await ok(h.store(bytes('D'), bytes('d'), fill(2), { blobName: 'second' }));
    await ok(h.store(bytes('E'), bytes('e'), undefined, { blobName: 'second' }));
    await used(h, 'D', 4 * HOUR);
    await used(h, 'E', 3 * HOUR);
    await used(h, 'B', 2 * HOUR);
    await used(h, 'C', HOUR);
    await tighten();
    await ok(h.store(bytes('F'), bytes('fff')));
    assert.deepEqual(await read(h, ['B', 'C', 'D', 'E', 'F']), ['B=b', 'C=cc', 'F=fff']);
    assert.equal((await h.blob('second')).status, 404);
    assert.deepEqual(await counters(h), { charged_bytes: 6, entry_count: 3 });
    assert.equal(await count(h, 'uploads'), 0);
    await audit(h);

    // An upload reserves its length as a store does: the entry used least recently leaves for
    // the one byte that the upload lacks, before the upload writes. That entry holds two bytes.
    await used(h, 'C', 3 * HOUR);
    await tighten();
    await ok(h.upload('third', bytes('xx')));
    assert.deepEqual(await read(h, ['B', 'C', 'F']), ['B=b', 'F=fff']);
    assert.deepEqual(await counters(h), { charged_bytes: 4 + 2, entry_count: 2 });
    // The store that names the bytes charges them once, in place of the reservation. Its value
    // fits the byte that is left, so it drops nothing.
    await ok(h.store(bytes('G'), bytes('g'), undefined, { blobName: 'third' }));
    assert.deepEqual(await read(h, ['B', 'F', 'G']), ['B=b', 'F=fff', 'G=g']);
    assert.deepEqual(await counters(h), { charged_bytes: 4 + 2 + 1, entry_count: 3 });
    await audit(h);
  } finally {
    await h.close();
  }
});

test('a store that reserves more than a byte limit is 413 and drops nothing', async () => {
  const h = await harness(reserving);
  try {
    const otherToken = await h.token({ aud: otherEndpoint });
    // A value of 65 bytes, one more than the limits below.
    const value = 'b'.repeat(65);
    const options = (scope: string) => ({
      scope,
      ...(scope === 'other' ? { token: otherToken } : {}),
    });
    const store = (scope = 'test') => h.store(bytes('B'), bytes(value), undefined, options(scope));
    // An upload reserves its length too.
    const upload = (scope = 'test') => h.upload('named', bytes(value), options(scope));
    await ok(h.store(bytes('A'), bytes('a')));
    // No entry that leaves makes room for a value or a blob longer than the namespace's limit.
    await h.db.prepare("UPDATE scopes SET byte_limit = 64 WHERE scope_id = 'test'").run();
    for (const refused of [await store(), await upload()]) {
      assert.equal(refused.status, 413);
      assert.equal(version(refused), '2');
      assert.equal(await refused.text(), 'Request too large');
    }
    assert.deepEqual(await read(h, ['A', 'B']), ['A=a']);
    assert.equal(await count(h, 'uploads'), 0);
    assert.deepEqual(await objects(h), await named(h));
    assert.equal(await statusOf(store('other')), 200);
    // The deployment's limit bounds a store and an upload in every namespace.
    await h.db.prepare("UPDATE scopes SET byte_limit = 1000000 WHERE scope_id = 'test'").run();
    await h.db.prepare('UPDATE deployment SET byte_limit = 64').run();
    for (const scope of ['test', 'other']) {
      assert.equal(await statusOf(store(scope)), 413, scope);
      assert.equal(await statusOf(upload(scope)), 413, scope);
    }
    assert.deepEqual(await read(h, ['A', 'B']), ['A=a']);
    assert.deepEqual(await read(h, 'B', 'other'), [`B=${value}`]);
    assert.equal(await count(h, 'uploads'), 0);
    await h.db.prepare('UPDATE deployment SET byte_limit = 1000000').run();
    assert.equal(await statusOf(store()), 200);
    assert.equal(await statusOf(upload()), 200);
    await audit(h);
  } finally {
    await h.close();
  }
});

test('a store that reserves nothing is 413 too when its value is longer than a byte limit, and drops nothing', async () => {
  const h = await harness({ log: true });
  try {
    const otherToken = await h.token({ aud: otherEndpoint });
    const store = (scope = 'test') =>
      h.store(bytes('B'), new Uint8Array(2000), undefined, {
        scope,
        ...(scope === 'other' ? { token: otherToken } : {}),
      });
    for (const key of ['A1', 'A2', 'A3']) await ok(h.store(bytes(key), new Uint8Array(100)));
    // The value alone is longer than the namespace's limit: no entry that leaves makes it fit.
    // The store ends on the row it read for its policy, before it writes its value.
    await h.db.prepare("UPDATE scopes SET byte_limit = 1000 WHERE scope_id = 'test'").run();
    const before = await traces(h);
    const refused = await store();
    assert.equal(refused.status, 413);
    assert.equal(await refused.text(), 'Request too large');
    const line = await h.logged(refused);
    assert.deepEqual(
      [line['d1_queries'], line['d1_rows_written'], line['r2_operations']],
      [1, 0, 0],
    );
    assert.deepEqual(await traces(h), before);
    assert.deepEqual(await held(h), ['A1#1', 'A2#1', 'A3#1']);
    assert.equal(await statusOf(store('other')), 200);

    // The same for a value and the blob it names, which are longer than the limit together. The
    // blob's 600 bytes wait for a store, beside the 300 that the namespace holds.
    const named = (key: string, value: Uint8Array) =>
      h.store(bytes(key), value, undefined, { blobName: 'big' });
    await ok(h.upload('big', new Uint8Array(600)));
    const waiting = await traces(h);
    assert.equal(await statusOf(named('B', new Uint8Array(500))), 413);
    assert.deepEqual(await traces(h), waiting);
    // And for the blob that the namespace holds, once a store has taken the bytes.
    await ok(named('C', bytes('c')));
    const holds = await traces(h);
    assert.equal(await statusOf(named('B', new Uint8Array(500))), 413);
    assert.deepEqual(await traces(h), holds);
    assert.deepEqual(await held(h), ['A1#1', 'A2#1', 'A3#1', 'C#1']);
    await ok(named('B', new Uint8Array(99)));

    // The deployment's limit bounds a value in every namespace.
    await h.db.prepare("UPDATE scopes SET byte_limit = 1000000 WHERE scope_id = 'test'").run();
    await h.db.prepare('UPDATE deployment SET byte_limit = 1999').run();
    for (const scope of ['test', 'other']) assert.equal(await statusOf(store(scope)), 413, scope);
    await h.db.prepare('UPDATE deployment SET byte_limit = 1000000').run();
    assert.equal(await statusOf(store()), 200);
    await audit(h);
  } finally {
    await h.close();
  }
});

test("the deployment's limits make the namespace that holds the most give up its least recently used entries", async () => {
  const h = await harness(reserving);
  try {
    const otherToken = await h.token({ aud: otherEndpoint });
    const other = (key: string, blob?: Uint8Array, value = key.toLowerCase()) =>
      ok(
        h.store(bytes(key), bytes(value), blob, {
          scope: 'other',
          token: otherToken,
          ...(blob ? { blobName: key } : {}),
        }),
      );
    await other('O1', new Uint8Array(3000));
    await other('O2', new Uint8Array(3000));
    await ok(h.store(bytes('T1'), bytes('t1')));
    await used(h, 'O1', 2 * HOUR, 'other');
    await used(h, 'O2', HOUR, 'other');
    // The storing namespace holds the entry used least recently of all, and far fewer bytes in
    // entries and blobs. The bytes that wait in it for a store are more than all of them, and
    // their reservation doesn't count: dropping entries frees none of it.
    await used(h, 'T1', 3 * HOUR);
    await ok(h.upload('waiting', new Uint8Array(9000)));
    assert.ok((await counters(h)).charged_bytes > (await counters(h, 'other')).charged_bytes);
    // The deployment has room for one byte more, and the next store's value is two bytes long.
    await h.db
      .prepare(`UPDATE deployment SET byte_limit = (SELECT sum(charged_bytes) FROM scopes)
        + (SELECT sum(charged_bytes) FROM uploads) + 1`)
      .run();
    await ok(h.store(bytes('T2'), bytes('t2')));
    assert.deepEqual(await read(h, ['O1', 'O2'], 'other'), ['O2=o2']);
    assert.equal((await h.blob('O1', 'other')).status, 404);
    assert.deepEqual(await read(h, ['T1', 'T2']), ['T1=t1', 'T2=t2']);
    await audit(h, 'after the byte limit');
    await sweep(h);

    // The entry limit: `other` holds four entries of two keys and `test` two, of the six the
    // deployment takes.
    await h.db.prepare('UPDATE deployment SET byte_limit = 1000000, entry_limit = 6').run();
    await other('O2', undefined, 'o2b');
    for (const value of ['o3', 'o3b']) await other('O3', undefined, value);
    await used(h, 'O3', 4 * HOUR, 'other');
    await used(h, 'O2', 4 * HOUR, 'other');
    await used(h, 'O2', 5 * HOUR, 'other', 1);
    // Again the storing namespace holds the entry used least recently of all. With its new entry
    // it holds more keys than `other`, and still fewer entries.
    await used(h, 'T1', 9 * HOUR);
    await ok(h.store(bytes('T3'), bytes('t3')));
    assert.deepEqual(await read(h, ['O2', 'O3'], 'other'), ['O2=o2b', 'O3=o3b,o3']);
    assert.deepEqual(await read(h, ['T1', 'T2', 'T3']), ['T1=t1', 'T2=t2', 'T3=t3']);
    assert.deepEqual(await rows(h, 'SELECT scope_id, entry_count FROM scopes ORDER BY scope_id'), [
      { scope_id: 'other', entry_count: 3 },
      { scope_id: 'test', entry_count: 3 },
    ]);
    await audit(h, 'after the entry limit');
  } finally {
    await h.close();
  }
});

test('the counters equal what the rows hold after stores, replacements, evictions, a purge and Cron runs, and the bucket holds the objects they name', async () => {
  const h = await harness(lowered);
  try {
    const otherToken = await h.token({ aud: otherEndpoint });
    await h.db
      .prepare("UPDATE scopes SET entries_per_key = 2, entry_limit = 4 WHERE scope_id = 'test'")
      .run();
    const steps: [string, () => Promise<unknown>][] = [
      ['a store with a blob', () => ok(h.store(bytes('K1'), bytes('v1'), bytes('archive-1')))],
      ['a second entry', () => ok(h.store(bytes('K1'), bytes('v2'), bytes('archive-2')))],
      [
        'a third entry, which drops the first and its blob',
        () => ok(h.store(bytes('K1'), bytes('v3'), bytes('archive-3'), { blobName: 'named' })),
      ],
      [
        'an entry that shares a blob',
        () => ok(h.store(bytes('K2'), bytes('w1'), undefined, { blobName: 'named' })),
      ],
      [
        'new bytes for the shared name',
        () => ok(h.store(bytes('K2'), bytes('w2'), bytes('replacement'), { blobName: 'named' })),
      ],
      [
        // Its value is longer than the lowered `unreserved`, so its upload holds a reservation.
        'a store that fails after it reserved and wrote its value',
        () => outlived(h, 'K3', new Uint8Array(LONG)),
      ],
      [
        'an upload of bytes that no store names',
        () => ok(h.upload('unnamed', bytes('never stored'))),
      ],
      [
        'a store that names a blob nobody holds',
        async () => {
          const before = await objects(h);
          assert.equal(
            await statusOf(h.store(bytes('K3'), bytes('x'), undefined, { blobName: 'unknown' })),
            404,
          );
          assert.deepEqual(await objects(h), before);
        },
      ],
      [
        'a store in another namespace',
        () =>
          ok(
            h.store(bytes('K1'), bytes('other'), bytes('archive-1'), {
              scope: 'other',
              token: otherToken,
            }),
          ),
      ],
      [
        'a fifth entry, which drops the entry used least recently and its blob',
        async () => {
          await used(h, 'K1', 2 * HOUR);
          await used(h, 'K2', HOUR);
          await ok(h.store(bytes('K3'), bytes('x')));
          assert.deepEqual(await read(h, ['K1', 'K2', 'K3']), ['K1=v3', 'K2=w2,w1', 'K3=x']);
        },
      ],
      [
        'another, which drops the last entry of a key',
        async () => {
          await ok(h.store(bytes('K4'), bytes('y')));
          assert.deepEqual(await read(h, ['K1', 'K2', 'K3', 'K4']), ['K2=w2,w1', 'K3=x', 'K4=y']);
        },
      ],
      [
        'an expiry',
        async () => {
          await used(h, 'K2', 11 * DAY);
          await h.cron();
          assert.deepEqual(await read(h, ['K1', 'K2', 'K3', 'K4']), ['K3=x', 'K4=y']);
        },
      ],
      ['a store after the expiry', () => ok(h.store(bytes('K3'), bytes('x2'), bytes('archive-4')))],
      [
        'a fetch that finds no value object',
        async () => {
          const [lost] = await rows<{ value_object: string }>(
            h,
            "SELECT value_object FROM entries WHERE key = CAST('K4' AS BLOB)",
          );
          await h.bucket.delete(lost!.value_object);
          assert.deepEqual(await read(h, ['K3', 'K4']), ['K3=x2,x']);
          await eventually(
            async () => (await count(h, 'entries', "scope_id = 'test'")) === 2,
            'the removal of the entry without a value object',
          );
        },
      ],
      [
        'a purge of the other namespace',
        async () => {
          await purge(h, 'other');
          await enable(h, 'other');
          assert.equal(await read(h, 'K1', 'other'), null);
        },
      ],
      [
        'a store after the purge, with new bytes for the name it withdrew',
        async () => {
          await ok(
            h.store(bytes('K1'), bytes('again'), bytes('archive-1'), {
              scope: 'other',
              token: otherToken,
            }),
          );
          assert.deepEqual(await held(h, 'other'), ['K1#1', 'K1#2']);
        },
      ],
      [
        'a Cron run 600 seconds after the purge',
        async () => {
          await used(h, 'K1', HOUR, 'other', 1);
          await h.db
            .prepare("UPDATE scopes SET purged_at = unixepoch() - 600 WHERE scope_id = 'other'")
            .run();
          await h.cron();
          assert.deepEqual(await held(h, 'other'), ['K1#2']);
        },
      ],
    ];
    for (const [step, run] of steps) {
      await run();
      await audit(h, `after ${step}`);
    }
    // The failed store and the upload that no store named still hold their reservations, and
    // dropped objects wait in `garbage`.
    assert.deepEqual(
      await rows(h, 'SELECT charged_bytes, blob FROM uploads ORDER BY charged_bytes'),
      [
        { charged_bytes: 12, blob: 'unnamed' },
        { charged_bytes: LONG, blob: null },
      ],
    );
    assert.ok((await count(h, 'garbage')) > 0);
    assert.ok((await objects(h)).length > (await named(h)).length);

    await sweep(h);
    await audit(h, 'after cleanup');
    assert.equal(await count(h, 'uploads'), 0);
    assert.equal(await count(h, 'garbage'), 0);
    // Every object in the bucket is one that a row names, and every row's object is there.
    assert.deepEqual(await objects(h), await named(h));
    assert.equal((await objects(h)).length, 5);
    assert.deepEqual(
      await rows(h, 'SELECT scope_id, charged_bytes, entry_count FROM scopes ORDER BY scope_id'),
      [
        { scope_id: 'other', charged_bytes: 5 + 9, entry_count: 1 },
        { scope_id: 'test', charged_bytes: 1 + 2 + 9, entry_count: 2 },
      ],
    );
    // What stayed is served.
    assert.deepEqual(await read(h, ['K3', 'K4']), ['K3=x2,x']);
    assert.deepEqual(await read(h, 'K1', 'other'), ['K1=again']);
    assert.equal(await (await h.blob(await blobName(bytes('archive-4')))).text(), 'archive-4');
    assert.equal(
      await (await h.blob(await blobName(bytes('archive-1')), 'other')).text(),
      'archive-1',
    );
  } finally {
    await h.close();
  }
});

test('a failed store keeps its reservation and its value until Cron removes them after the lease and the grace period', async () => {
  const h = await harness(reserving);
  const exp = Math.floor(Date.now() / 1000) + 300;
  try {
    await ok(h.store(bytes('K'), bytes('kept')));
    const [kept] = await objects(h);
    // The store reserved and wrote its value before its publication was refused.
    await outlived(h, 'A', bytes('value'));
    const [upload] = await rows<{
      upload_id: string;
      charged_bytes: number;
      value_object: string;
      blob: string | null;
    }>(h, 'SELECT * FROM uploads');
    assert.equal(await count(h, 'uploads'), 1);
    // The upload published nothing: no entry names its value object.
    assert.equal(await count(h, 'entries', `value_object = '${upload!.value_object}'`), 0);
    assert.deepEqual(await objects(h), [kept!, upload!.value_object].sort());
    // The reservation is the value's length, and the upload names no blob for a store to take.
    assert.equal(upload!.charged_bytes, 5);
    assert.equal(upload!.blob, null);
    assert.deepEqual(await counters(h), { charged_bytes: 4 + 5, entry_count: 1 });
    assert.equal(await read(h, 'A'), null);

    // The failed store ends its lease. Cron waits for the grace period after it.
    await eventually(
      async () => (await count(h, 'uploads', 'lease_until <= unixepoch()')) === 1,
      'the end of the lease',
    );
    await h.cron();
    await h.db.prepare('UPDATE uploads SET lease_until = unixepoch() - 300').run();
    await h.cron();
    assert.equal(await count(h, 'uploads'), 1);
    assert.equal((await objects(h)).length, 2);
    // Until then the reservation counts. The namespace's limit is 13 bytes: the 4 of its entry,
    // the 5 reserved, and 4 more. A value of 10 bytes fits the limit and doesn't fit beside the
    // reservation. Its store is refused, and it drops no entry: that would free none of the
    // reservation's bytes.
    await h.db
      .prepare(`UPDATE scopes SET byte_limit = charged_bytes + (SELECT sum(charged_bytes) FROM uploads) + 4
        WHERE scope_id = 'test'`)
      .run();
    const full = await h.store(bytes('A'), bytes('ten bytes!'));
    assert.equal(full.status, 503);
    assert.equal(full.headers.get('Retry-After'), '60');
    assert.equal(await full.text(), 'Service unavailable (capacity)');
    assert.deepEqual(await read(h, ['K', 'A']), ['K=kept']);
    assert.equal(await count(h, 'uploads'), 1);

    await h.db.prepare('UPDATE uploads SET lease_until = unixepoch() - 601').run();
    await h.cron();
    assert.equal(await count(h, 'uploads'), 0);
    assert.deepEqual(await objects(h), [kept]);
    assert.deepEqual(await counters(h), { charged_bytes: 4, entry_count: 1 });
    await ok(h.store(bytes('A'), bytes('value')));
    assert.deepEqual(await read(h, ['K', 'A']), ['K=kept', 'A=value']);

    // An upload whose lease has not ended is a store in flight, and Cron leaves it alone.
    await h.db.prepare("UPDATE scopes SET byte_limit = 1000000 WHERE scope_id = 'test'").run();
    const inFlight = await reserve(h.db, await getScope(h.db, 'test'), { exp }, 100);
    await h.bucket.put(inFlight.value_object, 'value');
    await h.db.prepare('UPDATE garbage SET delete_after = 0').run();
    await h.cron();
    assert.equal(await count(h, 'uploads'), 1);
    assert.ok((await objects(h)).includes(inFlight.value_object));
    assert.deepEqual(await counters(h), { charged_bytes: 4 + 5 + 100, entry_count: 2 });
    await sweep(h);
    assert.deepEqual(await objects(h), await named(h));
    assert.deepEqual(await counters(h), { charged_bytes: 4 + 5, entry_count: 2 });
  } finally {
    await h.close();
  }
});

test('bytes that no store names keep their reservation and their object until Cron removes them after the lease and the grace period', async () => {
  const h = await harness();
  try {
    await ok(h.store(bytes('K'), bytes('kept'), bytes('held'), { blobName: 'named' }));
    const kept = await objects(h);
    await ok(h.upload('named', bytes('never stored')));
    await ok(h.upload('other', bytes('nor these')));
    assert.equal((await objects(h)).length, kept.length + 2);
    assert.deepEqual(await counters(h), { charged_bytes: 4 + 4 + 12 + 9, entry_count: 1 });
    // Cron leaves the bytes alone while their lease runs, and for the grace period after it.
    await h.cron();
    await h.db.prepare('UPDATE uploads SET lease_until = unixepoch() - 300').run();
    await h.cron();
    assert.equal(await count(h, 'uploads'), 2);
    assert.equal((await objects(h)).length, kept.length + 2);
    // No store takes bytes whose lease has ended. A store that names them gets what the name
    // holds: the blob it held before, or `404`.
    await ok(h.store(bytes('A'), bytes('a'), undefined, { blobName: 'named' }));
    assert.equal(await (await h.blob('named')).text(), 'held');
    assert.equal(
      await statusOf(h.store(bytes('B'), bytes('b'), undefined, { blobName: 'other' })),
      404,
    );
    assert.equal(await count(h, 'uploads'), 2);
    assert.equal(await count(h, 'garbage'), 0);
    // The reservations count until Cron removes the rows.
    assert.deepEqual(await counters(h), { charged_bytes: 4 + 4 + 1 + 12 + 9, entry_count: 2 });

    await h.db.prepare('UPDATE uploads SET lease_until = unixepoch() - 601').run();
    await h.cron();
    assert.equal(await count(h, 'uploads'), 0);
    assert.deepEqual(await objects(h), await named(h));
    assert.equal((await objects(h)).length, kept.length + 1);
    assert.deepEqual(await counters(h), { charged_bytes: 4 + 4 + 1, entry_count: 2 });
    assert.equal(await (await h.blob('named')).text(), 'held');
    await audit(h);
  } finally {
    await h.close();
  }
});

test('by default a store has no upload, whatever the length of its value: one that fails changes no row, and deletes the value it wrote', async () => {
  const h = await harness();
  try {
    await ok(h.store(bytes('K'), bytes('kept')));
    const [kept] = await objects(h);
    const before = await traces(h);
    // A short value, one of 669 KB, and one as long as a value can be.
    const values = [bytes('value'), patterned(669_000), patterned(defaults.value)];
    assert.equal(defaults.unreserved, defaults.value);
    // Each store wrote its value before its publication was refused.
    await Promise.all(values.map((value, i) => outlived(h, `A${i}`, value)));
    // Under a lowered `unreserved`, a store that reserved leaves its upload for Cron. These
    // have none, and delete their values themselves.
    assert.equal(await count(h, 'uploads'), 0);
    await settled(h, 1);
    assert.deepEqual(await objects(h), [kept]);
    assert.deepEqual(await traces(h), before);
    assert.deepEqual(await read(h, ['K', 'A0', 'A1', 'A2']), ['K=kept']);
    // Cron has nothing to remove.
    await sweep(h);
    assert.deepEqual(await traces(h), before);
    await audit(h);

    // The same stores, published, write no row of `uploads` either.
    for (const [i, value] of values.entries()) {
      await ok(h.store(bytes(`A${i}`), value));
      assert.equal(await count(h, 'uploads'), 0, String(value.length));
    }
    assert.deepEqual(await counters(h), {
      charged_bytes: 4 + 5 + 669_000 + defaults.value,
      entry_count: 4,
    });
    assert.equal(await count(h, 'garbage'), 0);
    await audit(h);
  } finally {
    await h.close();
  }
});

test('under a lowered `unreserved`, a store whose value is as long as it has no upload, and a value one byte longer reserves its length', async () => {
  // Two lengths that a deployment lowered it to.
  for (const unreserved of [64 * 1024, 512]) {
    const h = await harness({ limits: { unreserved } });
    try {
      // Both stores fail after they wrote their values. The shorter one has no upload, and
      // deletes its object. The longer one reserved, and its upload stays with its value to show
      // what it reserved.
      await Promise.all([
        outlived(h, 'A', new Uint8Array(unreserved)),
        outlived(h, 'B', new Uint8Array(unreserved + 1)),
      ]);
      assert.deepEqual(await rows(h, 'SELECT charged_bytes FROM uploads'), [
        { charged_bytes: unreserved + 1 },
      ]);
      assert.deepEqual(await counters(h), { charged_bytes: unreserved + 1, entry_count: 0 });
      await settled(h, 1);
      await sweep(h);
      assert.deepEqual(await counters(h), { charged_bytes: 0, entry_count: 0 });
      assert.deepEqual(await objects(h), []);
      // A store of either length that publishes leaves no upload.
      await ok(h.store(bytes('A'), new Uint8Array(unreserved)));
      await ok(h.store(bytes('B'), new Uint8Array(unreserved + 1)));
      assert.equal(await count(h, 'uploads'), 0);
      assert.deepEqual(await counters(h), { charged_bytes: 2 * unreserved + 1, entry_count: 2 });
      // An upload reserves its length, however short: its bytes wait in a row of `uploads`.
      await ok(h.upload('short', new Uint8Array(1)));
      assert.deepEqual(await rows(h, 'SELECT charged_bytes, blob FROM uploads'), [
        { charged_bytes: 1, blob: 'short' },
      ]);
      // The store that names them is as short as before, and takes the row with it.
      await ok(h.store(bytes('C'), new Uint8Array(unreserved), undefined, { blobName: 'short' }));
      assert.equal(await count(h, 'uploads'), 0);
      assert.deepEqual(await counters(h), { charged_bytes: 3 * unreserved + 2, entry_count: 3 });
      await audit(h, `unreserved ${unreserved}`);
    } finally {
      await h.close();
    }
  }
});

test('a store that reserves nothing, as every store by default, is taken into a namespace at its byte limit, and the namespace then drops its least recently used entries until it fits, never the new entry', async () => {
  const h = await harness();
  // The namespace holds exactly what its limit allows.
  const fill = () =>
    h.db.prepare("UPDATE scopes SET byte_limit = charged_bytes WHERE scope_id = 'test'").run();
  const fits = async () =>
    assert.deepEqual(
      await rows(
        h,
        "SELECT charged_bytes <= byte_limit AS fits FROM scopes WHERE scope_id = 'test'",
      ),
      [{ fits: 1 }],
    );
  try {
    // Five entries of one byte each. A was used the longest ago.
    const keys = ['A', 'B', 'C', 'D', 'E'];
    for (const key of keys) await ok(h.store(bytes(key), bytes(key.toLowerCase())));
    for (const [i, key] of keys.entries()) await used(h, key, (keys.length - i) * HOUR);
    await fill();
    // The store reserves nothing, so the full namespace takes it. Its value is three bytes over
    // the limit once it is published, and the three entries used least recently leave: as many as
    // the namespace needs, and no more.
    await ok(h.store(bytes('F'), bytes('fff')));
    assert.deepEqual(await read(h, [...keys, 'F']), ['D=d', 'E=e', 'F=fff']);
    assert.deepEqual(await counters(h), { charged_bytes: 5, entry_count: 3 });
    assert.equal(await count(h, 'uploads'), 0);
    assert.equal(await count(h, 'garbage'), 3);
    await fits();

    // A new blob is charged with its entry. The entry used least recently leaves with its own
    // blob, which frees enough.
    await h.db.prepare("UPDATE scopes SET byte_limit = 1000000 WHERE scope_id = 'test'").run();
    await ok(h.store(bytes('G'), bytes('g'), new Uint8Array(3000), { blobName: 'old' }));
    await used(h, 'G', 9 * HOUR);
    await fill();
    await ok(h.store(bytes('H'), bytes('h'), new Uint8Array(100), { blobName: 'new' }));
    assert.deepEqual(await read(h, ['D', 'E', 'F', 'G', 'H']), ['D=d', 'E=e', 'F=fff', 'H=h']);
    assert.equal(await statusOf(h.blob('old')), 404);
    assert.equal(await statusOf(h.blob('new')), 200);
    assert.deepEqual(await counters(h), { charged_bytes: 5 + 1 + 100, entry_count: 4 });
    await fits();

    // Every other entry carries a later time than the new one, which stands for a tie that goes
    // against the new entry. The new entry stays, and another leaves.
    await h.db.prepare('UPDATE entries SET used_at = unixepoch() + 5').run();
    await fill();
    await ok(h.store(bytes('I'), bytes('i')));
    assert.deepEqual(await read(h, ['D', 'E', 'F', 'H', 'I']), ['E=e', 'F=fff', 'H=h', 'I=i']);
    await fits();
    assert.equal(await count(h, 'uploads'), 0);
    await audit(h);
  } finally {
    await h.close();
  }
});

test('a store that reserves nothing is taken into a deployment at its byte limit, and the namespace that holds the most then gives up its least recently used entries, never the new one', async () => {
  const h = await harness();
  const fill = () =>
    h.db
      .prepare('UPDATE deployment SET byte_limit = (SELECT sum(charged_bytes) FROM scopes)')
      .run();
  try {
    const otherToken = await h.token({ aud: otherEndpoint });
    const other = (key: string, value: string) =>
      ok(h.store(bytes(key), bytes(value), undefined, { scope: 'other', token: otherToken }));
    await other('O1', 'eight by');
    await other('O2', 'te value');
    await ok(h.store(bytes('T1'), bytes('t1')));
    // The storing namespace holds the entry used least recently of all, and fewer bytes.
    await used(h, 'T1', 3 * HOUR);
    await used(h, 'O1', 2 * HOUR, 'other');
    await used(h, 'O2', HOUR, 'other');
    await fill();
    await ok(h.store(bytes('T2'), bytes('t2')));
    assert.deepEqual(await read(h, ['O1', 'O2'], 'other'), ['O2=te value']);
    assert.deepEqual(await read(h, ['T1', 'T2']), ['T1=t1', 'T2=t2']);

    // Now the storing namespace holds the most, and every other entry carries a later time than
    // its new one. The new entry stays, and another of its entries leaves.
    await h.db.prepare('UPDATE deployment SET byte_limit = 1000000').run();
    await ok(h.store(bytes('T3'), bytes('a value of 19 bytes')));
    await h.db.prepare('UPDATE entries SET used_at = unixepoch() + 5').run();
    await fill();
    await ok(h.store(bytes('T4'), bytes('t4')));
    assert.deepEqual(await read(h, ['T1', 'T2', 'T3', 'T4']), [
      'T2=t2',
      'T3=a value of 19 bytes',
      'T4=t4',
    ]);
    assert.deepEqual(await read(h, 'O2', 'other'), ['O2=te value']);
    assert.deepEqual(
      await rows(
        h,
        'SELECT (SELECT sum(charged_bytes) FROM scopes) <= byte_limit AS fits FROM deployment',
      ),
      [{ fits: 1 }],
    );
    await audit(h);
  } finally {
    await h.close();
  }
});

test('a store that reserves nothing into a namespace over a lowered byte limit drops entries after its publication, and a value larger than the limit is 413', async () => {
  const h = await harness();
  try {
    for (const key of ['A', 'B', 'C']) await ok(h.store(bytes(key), bytes(key.toLowerCase())));
    await used(h, 'A', 3 * HOUR);
    await used(h, 'B', 2 * HOUR);
    await used(h, 'C', HOUR);
    // The limit goes below what the namespace holds. Lowering it drops nothing by itself.
    await h.db.prepare("UPDATE scopes SET byte_limit = 2 WHERE scope_id = 'test'").run();
    assert.deepEqual(await read(h, ['A', 'B', 'C']), ['A=a', 'B=b', 'C=c']);
    // A store that fails after it wrote its value publishes nothing, so no entry leaves for it.
    await outlived(h, 'D', bytes('dd'));
    assert.deepEqual(await read(h, ['A', 'B', 'C', 'D']), ['A=a', 'B=b', 'C=c']);
    assert.deepEqual(await counters(h), { charged_bytes: 3, entry_count: 3 });
    assert.equal(await count(h, 'uploads'), 0);
    // A store that succeeds puts the namespace two bytes over, and the two entries used least
    // recently leave after its publication.
    await ok(h.store(bytes('D'), bytes('d')));
    assert.deepEqual(await read(h, ['B', 'C', 'D']), ['C=c', 'D=d']);
    assert.deepEqual(await counters(h), { charged_bytes: 2, entry_count: 2 });

    // A value larger than the whole limit is 413 before the store writes it, and no entry
    // leaves for it: none that leaves makes it fit.
    assert.equal(await statusOf(h.store(bytes('E'), bytes('large'))), 413);
    assert.deepEqual(await read(h, ['C', 'D', 'E']), ['C=c', 'D=d']);
    assert.deepEqual(await counters(h), { charged_bytes: 2, entry_count: 2 });
    // A value as long as the limit is taken, and both other entries leave after its
    // publication.
    await ok(h.store(bytes('F'), bytes('ff')));
    assert.deepEqual(await read(h, ['C', 'D', 'F']), ['F=ff']);
    assert.deepEqual(await counters(h), { charged_bytes: 2, entry_count: 1 });
    await audit(h);
  } finally {
    await h.close();
  }
});

test('bytes that wait for a store hold their room: a store that reserves and another upload are 503 (capacity), and a store that reserves nothing is taken', async () => {
  const h = await harness(lowered);
  try {
    const otherToken = await h.token({ aud: otherEndpoint });
    const into = (scope: string) => ({
      scope,
      ...(scope === 'other' ? { token: otherToken } : {}),
    });
    // A store whose value is longer than the lowered `unreserved`, so it reserves its length,
    // and an upload, which reserves its length whatever it is.
    const long = (key: string, scope = 'test') =>
      h.store(bytes(key), new Uint8Array(LONG), undefined, into(scope));
    const upload = (scope = 'test') => h.upload('second', new Uint8Array(1000), into(scope));
    const full = async (response: Reply) => {
      assert.equal(response.status, 503);
      assert.equal(response.headers.get('Retry-After'), '60');
      assert.equal(await response.text(), 'Service unavailable (capacity)');
    };
    await ok(h.store(bytes('K'), bytes('kept')));
    // The namespace's limit leaves 10 bytes beside its entry and the 200,000 bytes that an upload
    // then leaves waiting for a store. The waiting bytes stay reserved, as the bytes of a store
    // in flight are.
    await h.db
      .prepare("UPDATE scopes SET byte_limit = charged_bytes + 200010 WHERE scope_id = 'test'")
      .run();
    await ok(h.upload('waiting', new Uint8Array(200_000)));
    // No entry that leaves makes room beside the reservation, so the store is refused and drops
    // none. An upload is refused as the store is.
    await full(await long('A'));
    await full(await upload());
    assert.deepEqual(await read(h, ['K', 'A']), ['K=kept']);
    assert.equal(await count(h, 'uploads'), 1);
    assert.equal((await objects(h)).length, 2);

    // A store of a shorter value reserves nothing, so the waiting bytes refuse it nothing.
    await ok(h.store(bytes('B'), bytes('value')));
    assert.deepEqual(await read(h, ['K', 'B']), ['K=kept', 'B=value']);
    assert.deepEqual(await counters(h), { charged_bytes: 4 + 5 + 200_000, entry_count: 2 });
    // Such a store that is larger than the 10 bytes left beside the reservation is taken too,
    // and drops no entry. The eviction after a publication counts the entries and blobs that
    // the namespace holds, 17 bytes here, and they fit the limit: an entry that leaves frees no
    // reserved byte. The namespace's entries and its reservation together are then 3 bytes past
    // the limit, until a store publishes the waiting bytes.
    await used(h, 'K', HOUR);
    await ok(h.store(bytes('C'), bytes('8 bytes.')));
    assert.deepEqual(await read(h, ['K', 'B', 'C']), ['K=kept', 'B=value', 'C=8 bytes.']);
    assert.deepEqual(await counters(h), { charged_bytes: 4 + 5 + 8 + 200_000, entry_count: 3 });

    // The same for the deployment's limit, which the waiting bytes fill but for 10 bytes: they
    // refuse a store and an upload in another namespace, which has room of its own.
    await h.db
      .prepare(`UPDATE deployment SET byte_limit = (SELECT sum(charged_bytes) FROM scopes)
        + (SELECT sum(charged_bytes) FROM uploads) + 10`)
      .run();
    await full(await long('A', 'other'));
    await full(await upload('other'));
    await ok(h.store(bytes('D'), bytes('d'), undefined, into('other')));
    assert.deepEqual(await read(h, ['A', 'D'], 'other'), ['D=d']);
    assert.deepEqual(await read(h, ['K', 'B', 'C']), ['K=kept', 'B=value', 'C=8 bytes.']);
    assert.equal(await count(h, 'uploads'), 1);
    await audit(h);

    // The store that names the waiting bytes takes them. They are a blob's bytes from then on,
    // charged in the namespace's counter in place of the reservation. The namespace now holds
    // 200,018 bytes against a limit of 200,014, so the publication makes the room: the entry
    // used least recently leaves.
    await ok(h.store(bytes('E'), bytes('e'), undefined, { blobName: 'waiting' }));
    assert.equal(await count(h, 'uploads'), 0);
    assert.deepEqual(await read(h, ['K', 'B', 'C', 'E']), ['B=value', 'C=8 bytes.', 'E=e']);
    assert.deepEqual(await counters(h), { charged_bytes: 5 + 8 + 1 + 200_000, entry_count: 3 });
    await audit(h);
    // A blob leaves with its entry, so the store that reserves now finds room: the namespace's
    // older entries go, and then the entry that names the blob.
    await ok(long('A'));
    assert.deepEqual(await held(h), ['A#1']);
    assert.equal(await statusOf(h.blob('waiting')), 404);
    assert.deepEqual(await counters(h), {
      charged_bytes: LONG,
      entry_count: 1,
    });
    assert.deepEqual(await read(h, 'D', 'other'), ['D=d']);
    await audit(h);
  } finally {
    await h.close();
  }
});

test('a store published while an upload holds most of the room drops no entry, and the store that takes the bytes makes the room', async () => {
  const h = await harness({ log: true });
  try {
    // 40 entries of 100 bytes, used an hour ago, in a namespace whose limit is 100,000 bytes.
    for (let i = 0; i < 40; i++) await ok(h.store(bytes(`old-${i}`), new Uint8Array(100)));
    await h.db.prepare("UPDATE entries SET used_at = used_at - 3600 WHERE scope_id = 'test'").run();
    await h.db.prepare("UPDATE scopes SET byte_limit = 100000 WHERE scope_id = 'test'").run();
    // An upload reserves 95,000 of them, and its bytes wait.
    await ok(h.upload('waiting', new Uint8Array(95_000)));
    // A store of 3,000 bytes. The namespace has published 7,000 bytes, which fit its limit, so
    // no entry leaves: the store writes its three rows. Counted with the reservation the
    // namespace is 2,000 bytes past the limit, and dropping entries for that would free no
    // reserved byte. With the reservation at 99,000 bytes it would drop every entry and still
    // not fit.
    const stored = await h.store(bytes('new'), new Uint8Array(3000));
    assert.equal(stored.status, 200, await stored.clone().text());
    assert.equal((await h.logged(stored))['d1_rows_written'], 3);
    assert.deepEqual(await counters(h), { charged_bytes: 4000 + 3000 + 95_000, entry_count: 41 });
    // The store that names the waiting bytes publishes them: 102,001 bytes in entries and blobs.
    // Its publication drops the least recently used entries until they fit, 21 of 100 bytes.
    await ok(h.store(bytes('named'), bytes('n'), undefined, { blobName: 'waiting' }));
    assert.equal(await count(h, 'uploads'), 0);
    assert.deepEqual(await counters(h), {
      charged_bytes: 1900 + 3000 + 1 + 95_000,
      entry_count: 21,
    });
    // The two stores stay, with the 19 other entries used most recently.
    const kept = await held(h);
    assert.equal(kept.filter((entry) => entry.startsWith('old-')).length, 19);
    assert.ok(kept.includes('new#1') && kept.includes('named#1'));
    await audit(h);
  } finally {
    await h.close();
  }
});

test('JWKS outages fail closed and have a refresh cooldown', async () => {
  const h = await harness({ jwksStatus: 503 });
  try {
    for (let i = 0; i < 3; i++) assert.equal((await h.store(bytes('A'), bytes('V'))).status, 503);
    assert.equal(h.jwksRequests(), 1);
    assert.equal(await count(h, 'uploads'), 0);
    // Reads need no key.
    assert.equal((await h.fetch(bytes('A'))).status, 404);
  } finally {
    await h.close();
  }
});

test('concurrent stores on a cold isolate share one JWKS fetch', async () => {
  const h = await harness({ jwksDelayMs: 300 });
  try {
    const responses = await Promise.all(
      ['A', 'B', 'C'].map((key) => h.store(bytes(key), bytes('V'))),
    );
    assert.deepEqual(
      responses.map((response) => response.status),
      [200, 200, 200],
    );
    assert.equal(h.jwksRequests(), 1);
    assert.deepEqual(await read(h, ['A', 'B', 'C']), ['A=V', 'B=V', 'C=V']);
  } finally {
    await h.close();
  }
});

test('concurrent stores during a JWKS outage fail closed with one fetch', async () => {
  const h = await harness({ jwksStatus: 503, jwksDelayMs: 300 });
  try {
    const responses = await Promise.all(
      ['A', 'B', 'C'].map((key) => h.store(bytes(key), bytes('V'))),
    );
    assert.deepEqual(
      responses.map((response) => response.status),
      [503, 503, 503],
    );
    assert.equal(h.jwksRequests(), 1);
  } finally {
    await h.close();
  }
});

test('the publication guard refuses a store whose lease, token or policy ended, takes no bytes that waited under the old policy, and keeps the entries', async () => {
  const h = await harness();
  const exp = Math.floor(Date.now() / 1000) + 300;
  const entry = { key: bytes('A'), valueSize: 3, blob: null, waiting: null };
  try {
    await ok(h.store(bytes('A'), bytes('old')));
    const run = (sql: string, ...values: unknown[]) =>
      h.db
        .prepare(sql)
        .bind(...values)
        .run();
    // What ends an upload's right to publish, and what puts the namespace back for the next case.
    // `listed` says whether a store still finds bytes that waited under a name before the change.
    const mutations: [
      string,
      (upload: string) => Promise<unknown>,
      { restore?: string; listed?: true },
    ][] = [
      [
        'an ended lease',
        (upload) => run('UPDATE uploads SET lease_until = 0 WHERE upload_id = ?', upload),
        {},
      ],
      [
        // A store publishes under its own token, so the token of the upload whose bytes it takes
        // doesn't count once the bytes wait.
        'an expired token',
        (upload) => run('UPDATE uploads SET token_exp = 0 WHERE upload_id = ?', upload),
        { listed: true },
      ],
      [
        'a changed policy',
        () => run("UPDATE scopes SET policy_version = policy_version + 1 WHERE scope_id = 'test'"),
        {},
      ],
      [
        'a changed limit',
        () => run("UPDATE scopes SET entry_limit = entry_limit - 1 WHERE scope_id = 'test'"),
        {},
      ],
      [
        'writes turned off',
        () => run("UPDATE scopes SET writes_enabled = 0 WHERE scope_id = 'test'"),
        { restore: "UPDATE scopes SET writes_enabled = 1 WHERE scope_id = 'test'" },
      ],
      [
        "the deployment's writes turned off",
        () => run('UPDATE deployment SET writes_enabled = 0'),
        { restore: 'UPDATE deployment SET writes_enabled = 1', listed: true },
      ],
      [
        'a disabled namespace',
        () => run("UPDATE scopes SET enabled = 0 WHERE scope_id = 'test'"),
        { restore: "UPDATE scopes SET enabled = 1 WHERE scope_id = 'test'" },
      ],
    ];
    for (const [i, [what, mutate, { restore, listed }]] of mutations.entries()) {
      // A store that wrote its value, and an upload of a blob whose bytes wait under a name.
      const upload = await reserve(h.db, await getScope(h.db, 'test'), { exp }, 100);
      await h.bucket.put(upload.value_object, 'new');
      const blob = await waits(h, `named-${i}`, 'archive');
      for (const id of [upload.upload_id, blob.upload_id]) await mutate(id);
      const both = () =>
        rows(
          h,
          'SELECT * FROM uploads WHERE upload_id IN (?, ?) ORDER BY upload_id',
          upload.upload_id,
          blob.upload_id,
        );
      const before = await both();
      assert.equal(before.length, 2, what);
      await assert.rejects(
        publish(h.db, upload, entry),
        { status: 503, code: 'publication_guard' },
        what,
      );
      if (restore) await run(restore);
      // The refused upload stays as it was, for Cron, and the key keeps its entry.
      assert.deepEqual(await both(), before, what);
      assert.deepEqual(await held(h), ['A#1'], what);
      assert.deepEqual(await read(h, 'A'), ['A=old'], what);
      // An upload runs no statement at its end, so no guard refuses it. What ended the store's
      // right to publish keeps its bytes from every later store: the namespace lists them no
      // more for a store that names them.
      const { blob_waiting } = await getScope(h.db, 'test', undefined, `named-${i}`);
      assert.deepEqual(
        blob_waiting.map((waiting) => waiting.upload_id),
        listed ? [blob.upload_id] : [],
        what,
      );
    }
    // A store's own reservation names no blob, and an upload's row names its blob from the start.
    assert.equal(await count(h, 'uploads', 'blob IS NULL'), mutations.length);
    assert.equal(await count(h, 'uploads', 'blob IS NOT NULL'), mutations.length);
    // Every reservation is still charged.
    assert.deepEqual(await counters(h), {
      charged_bytes: 3 + (100 + 7) * mutations.length,
      entry_count: 1,
    });
    // A token that has expired reserves nothing.
    await assert.rejects(reserve(h.db, await getScope(h.db, 'test'), { exp: 1 }, 100), {
      status: 503,
    });
    assert.equal(await count(h, 'uploads'), 2 * mutations.length);

    // An upload publishes once: its row leaves with the publication.
    const upload = await reserve(h.db, await getScope(h.db, 'test'), { exp }, 100);
    await h.bucket.put(upload.value_object, 'new');
    await publish(h.db, upload, entry);
    assert.equal(await count(h, 'uploads', `upload_id = '${upload.upload_id}'`), 0);
    await assert.rejects(publish(h.db, upload, entry), { status: 503 });
    assert.deepEqual(await read(h, 'A'), ['A=new,old']);
    await audit(h);
    await sweep(h);
    assert.deepEqual(await counters(h), { charged_bytes: 6, entry_count: 2 });
    assert.deepEqual(await objects(h), await named(h));
  } finally {
    await h.close();
  }
});

test('a publication that its guard refuses adds no entry, moves no blob name, drops no entry of its key and keeps its upload', async () => {
  const h = await harness();
  const exp = Math.floor(Date.now() / 1000) + 300;
  try {
    // The key holds two entries, and the first of them names a blob. Its namespace then keeps one
    // entry of a key, so the key's next publication drops both.
    await ok(h.store(bytes('A'), bytes('first'), bytes('archive'), { blobName: 'named' }));
    await ok(h.store(bytes('A'), bytes('second')));
    await h.db.prepare("UPDATE scopes SET entries_per_key = 1 WHERE scope_id = 'test'").run();
    const run = (sql: string, ...values: unknown[]) =>
      h.db
        .prepare(sql)
        .bind(...values)
        .run();
    // Every row a publication can change.
    const snapshot = async () => ({
      entries: await rows(h, 'SELECT * FROM entries ORDER BY scope_id, key, seq'),
      blobs: await rows(h, 'SELECT * FROM blobs ORDER BY scope_id, name'),
      uploads: await rows(h, 'SELECT * FROM uploads ORDER BY upload_id'),
      garbage: await rows(h, 'SELECT * FROM garbage ORDER BY object'),
      counters: await counters(h),
    });
    // A store of a third entry for the key, which names new bytes that wait for the name.
    // Published, it adds the entry, moves the name to the waiting bytes and drops the key's other
    // entries. The store's upload wrote its value. It reserved no bytes, so the counters show
    // only what a publication changes.
    const uploaded = async () => {
      const blob = await waits(h, 'named', 'new archive');
      const upload = await reserve(h.db, await getScope(h.db, 'test'), { exp }, 0);
      await h.bucket.put(upload.value_object, 'third');
      const entry = { key: bytes('A'), valueSize: 5, blob: 'named', waiting: blob.upload_id };
      return { upload, blob, entry };
    };
    // What ends an upload's right to publish, and what puts the namespace back for the next case.
    const refusals: [string, (upload: string) => Promise<unknown>, string?][] = [
      [
        'an ended lease',
        (upload) => run('UPDATE uploads SET lease_until = unixepoch() WHERE upload_id = ?', upload),
      ],
      [
        'an expired token',
        (upload) => run('UPDATE uploads SET token_exp = unixepoch() WHERE upload_id = ?', upload),
      ],
      [
        'a changed policy',
        () => run("UPDATE scopes SET policy_version = policy_version + 1 WHERE scope_id = 'test'"),
      ],
      [
        'a disabled namespace',
        () => run("UPDATE scopes SET enabled = 0 WHERE scope_id = 'test'"),
        "UPDATE scopes SET enabled = 1 WHERE scope_id = 'test'",
      ],
    ];
    for (const [what, refuse, restore] of refusals) {
      const { upload, blob, entry } = await uploaded();
      await refuse(upload.upload_id);
      const before = await snapshot();
      for (const id of [upload.upload_id, blob.upload_id])
        assert.equal(before.uploads.filter((row) => row.upload_id === id).length, 1);
      await assert.rejects(
        publish(h.db, upload, entry),
        { status: 503, code: 'publication_guard' },
        what,
      );
      assert.deepEqual(await snapshot(), before, what);
      if (restore) await run(restore);
    }
    assert.deepEqual(await held(h), ['A#1', 'A#2']);
    assert.equal(await (await h.blob('named')).text(), 'archive');

    // The same publication, when nothing refuses it. The store's upload leaves with it, and so
    // does the upload whose bytes the name took.
    const [old] = await rows<{ object: string }>(h, 'SELECT object FROM blobs');
    const { upload, blob, entry } = await uploaded();
    await publish(h.db, upload, entry);
    assert.equal(
      await count(h, 'uploads', `upload_id IN ('${upload.upload_id}', '${blob.upload_id}')`),
      0,
    );
    assert.deepEqual(await held(h), ['A#3']);
    assert.deepEqual(await read(h, 'A'), ['A=third']);
    assert.deepEqual(await rows(h, 'SELECT name, object, size FROM blobs'), [
      { name: 'named', object: blob.blob_object, size: 11 },
    ]);
    assert.equal(await (await h.blob('named')).text(), 'new archive');
    // The bytes that waited for the refused publications are still reserved.
    assert.deepEqual(await counters(h), {
      charged_bytes: 5 + 11 + 11 * refusals.length,
      entry_count: 1,
    });
    // The values of the two entries and the name's old bytes wait in `garbage`.
    assert.equal(await count(h, 'garbage'), 3);
    assert.equal(await count(h, 'garbage', `object = '${old!.object}'`), 1);
    // The refused uploads and the bytes that waited for them wait for Cron, which removes them
    // with their objects.
    assert.equal(await count(h, 'uploads'), 2 * refusals.length);
    await audit(h);
    await sweep(h);
    assert.equal(await count(h, 'uploads'), 0);
    assert.deepEqual(await objects(h), await named(h));
  } finally {
    await h.close();
  }
});

test('the publication of a store that reserved nothing is refused by an expired token, a changed policy or a closed switch, and changes no row', async () => {
  const h = await harness();
  const now = Math.floor(Date.now() / 1000);
  try {
    // The key holds two entries, and the first of them names a blob. Its namespace then keeps one
    // entry of a key, so the key's next publication drops both.
    await ok(h.store(bytes('A'), bytes('first'), bytes('archive'), { blobName: 'named' }));
    await ok(h.store(bytes('A'), bytes('second')));
    await h.db.prepare("UPDATE scopes SET entries_per_key = 1 WHERE scope_id = 'test'").run();
    const run = (sql: string) => h.db.prepare(sql).run();
    // Every row a publication can change.
    const snapshot = async () => ({
      entries: await rows(h, 'SELECT * FROM entries ORDER BY scope_id, key, seq'),
      blobs: await rows(h, 'SELECT * FROM blobs ORDER BY scope_id, name'),
      uploads: await rows(h, 'SELECT * FROM uploads ORDER BY upload_id'),
      garbage: await rows(h, 'SELECT * FROM garbage ORDER BY object'),
      counters: await counters(h),
    });
    // A store of a third entry for the key, which names new bytes that wait for the name.
    const entry = { key: bytes('A'), valueSize: 5, blob: 'named' };
    const policy = async () =>
      (await rows<{ policy_version: number }>(h, 'SELECT policy_version FROM scopes'))[0]!
        .policy_version;
    // What refuses the publication, and what puts the namespace back for the next case. A switch
    // of the namespace changes its policy too, so those stores carry the new policy: the switch
    // alone refuses them.
    const refusals: [string, { exp?: number; change?: string; restore?: string; stale?: true }][] =
      [
        ['an expired token', { exp: now - 1 }],
        ['a token that expires now', { exp: now }],
        [
          'a changed policy',
          {
            change: "UPDATE scopes SET policy_version = policy_version + 1 WHERE scope_id = 'test'",
            stale: true,
          },
        ],
        [
          'a changed limit',
          {
            change: "UPDATE scopes SET entry_limit = entry_limit + 1 WHERE scope_id = 'test'",
            stale: true,
          },
        ],
        [
          "the namespace's writes turned off",
          {
            change: "UPDATE scopes SET writes_enabled = 0 WHERE scope_id = 'test'",
            restore: "UPDATE scopes SET writes_enabled = 1 WHERE scope_id = 'test'",
          },
        ],
        [
          "the deployment's writes turned off",
          {
            change: 'UPDATE deployment SET writes_enabled = 0',
            restore: 'UPDATE deployment SET writes_enabled = 1',
          },
        ],
        [
          'a disabled namespace',
          {
            change: "UPDATE scopes SET enabled = 0 WHERE scope_id = 'test'",
            restore: "UPDATE scopes SET enabled = 1 WHERE scope_id = 'test'",
          },
        ],
        [
          'a disabled deployment',
          {
            change: 'UPDATE deployment SET enabled = 0',
            restore: 'UPDATE deployment SET enabled = 1',
          },
        ],
      ];
    for (const [what, { exp = now + 300, change, restore, stale }] of refusals) {
      const scope = await getScope(h.db, 'test');
      const waiting = (await waits(h, 'named', 'new archive')).upload_id;
      if (change) await run(change);
      const upload = unreserved(
        { ...scope, policy_version: stale ? scope.policy_version : await policy() },
        { exp },
      );
      const before = await snapshot();
      await assert.rejects(
        publish(h.db, upload, { ...entry, waiting }),
        { status: 503, code: 'publication_guard' },
        what,
      );
      assert.deepEqual(await snapshot(), before, what);
      if (restore) await run(restore);
    }
    assert.deepEqual(await held(h), ['A#1', 'A#2']);
    assert.equal(await (await h.blob('named')).text(), 'archive');

    // The same publication, when nothing refuses it: it adds the entry, moves the name to the
    // waiting bytes and drops the key's other entries. It writes no upload of its own, and the
    // upload whose bytes it took leaves. The bytes that waited for the refused publications stay.
    const [old] = await rows<{ object: string }>(h, 'SELECT object FROM blobs');
    const blob = await waits(h, 'named', 'new archive');
    const upload = unreserved(await getScope(h.db, 'test'), { exp: now + 300 });
    await h.bucket.put(upload.value_object, 'third');
    await publish(h.db, upload, { ...entry, waiting: blob.upload_id });
    assert.equal(await count(h, 'uploads'), refusals.length);
    assert.equal(await count(h, 'uploads', `upload_id = '${blob.upload_id}'`), 0);
    assert.deepEqual(await held(h), ['A#3']);
    assert.deepEqual(await read(h, 'A'), ['A=third']);
    assert.deepEqual(await rows(h, 'SELECT name, object, size FROM blobs'), [
      { name: 'named', object: blob.blob_object, size: 11 },
    ]);
    assert.equal(await (await h.blob('named')).text(), 'new archive');
    assert.deepEqual(await counters(h), {
      charged_bytes: 5 + 11 + 11 * refusals.length,
      entry_count: 1,
    });
    // The values of the two entries and the name's old bytes wait in `garbage`.
    assert.equal(await count(h, 'garbage'), 3);
    assert.equal(await count(h, 'garbage', `object = '${old!.object}'`), 1);
    await audit(h);
    await sweep(h);
    assert.deepEqual(await objects(h), await named(h));
  } finally {
    await h.close();
  }
});

test('a blob or a value of any size is one R2 write, and concurrent stores keep every entry', async () => {
  const h = await harness({ log: true, ...lowered });
  try {
    const MiB = 1024 * 1024;
    const cost = async (response: Reply) => {
      const { r2_operations, d1_rows_written, d1_queries } = await h.logged(response);
      return { r2_operations, d1_rows_written, d1_queries };
    };
    // Blobs from none of a byte to both sides of 5 MiB, the least that R2 takes as a part of a
    // multipart upload.
    const uploads = new Map<number, Record<string, unknown>>();
    const stores = new Map<number, Record<string, unknown>>();
    for (const size of [0, 1, 70_000, 5 * MiB - 1, 5 * MiB + 123, 11 * MiB + 7]) {
      const blob = patterned(size);
      const key = `blob-${size}`;
      const name = await blobName(blob);
      const uploaded = await h.upload(name, blob);
      assert.equal(uploaded.status, 200, key);
      uploads.set(size, await cost(uploaded));
      const stored = await h.store(bytes(key), bytes(`${key}-value`), undefined, {
        blobName: name,
      });
      assert.equal(stored.status, 200, key);
      stores.set(size, await cost(stored));
      const download = await h.blob(name);
      assert.equal(download.headers.get('Content-Length'), String(size), key);
      assert.ok(Buffer.from(await download.arrayBuffer()).equals(blob), key);
    }
    // The upload writes the blob in one R2 write. The store that takes it writes its value in
    // one, after it asked R2 whether the upload's bytes arrived: the log's `r2_operations`
    // counts that read with the write, 2 in all. Each request costs the same rows and statements
    // whatever the blob's size.
    for (const [costs, operations] of [
      [uploads, 1],
      [stores, 2],
    ] as const)
      for (const [size, counted] of costs) {
        assert.equal(counted['r2_operations'], operations, String(size));
        assert.deepEqual(counted, costs.get(0), String(size));
      }
    // Values on both sides of the lowered `unreserved`, where a store starts to reserve, up to
    // the longest value a store takes. Each is one R2 write, with a reservation or without.
    for (const size of [1, LONG - 1, LONG, defaults.value]) {
      const value = patterned(size);
      const key = bytes(`value-${size}`);
      const stored = await h.store(key, value);
      assert.equal(stored.status, 200, String(size));
      assert.equal((await cost(stored))['r2_operations'], 1, String(size));
      const { results } = (await decodeResponse(await h.fetch(key))) as Answer;
      assert.ok(Buffer.from(results[0]!.entries[0]!.value).equals(value), String(size));
    }
    const large = patterned(5 * MiB + 123);
    const name = await blobName(large);
    await audit(h);

    // Concurrent stores to one key are all kept, each with its own blob.
    const stored = await Promise.all(
      Array.from({ length: 2 }, (_, i) =>
        h.store(bytes('race'), bytes(String(i)), bytes(String(i))),
      ),
    );
    for (const result of stored) assert.equal(result.status, 200);
    const { results } = (await decodeResponse(await h.fetch(bytes('race')))) as Answer;
    assert.equal(results[0]!.entries.length, 2);
    assert.deepEqual(results[0]!.entries.map((entry) => text(entry.value)).sort(), ['0', '1']);
    for (const entry of results[0]!.entries)
      assert.deepEqual(
        new Uint8Array(await (await h.blob(entry.blob!)).arrayBuffer()),
        entry.value,
      );
    // Concurrent uploads and stores of one archive leave one blob, which both entries name.
    // The bytes of the other upload are in one of two places. They stay in `uploads` for Cron
    // when one publication took an upload and left the other store the blob it published. They
    // are in `garbage` when each store took an upload, and the second replaced the first's
    // object.
    const same = await Promise.all(
      ['first', 'second'].map((key) => h.store(bytes(key), bytes(key), bytes('same archive'))),
    );
    for (const result of same) assert.equal(result.status, 200);
    assert.equal(await count(h, 'blobs', `name = '${await blobName(bytes('same archive'))}'`), 1);
    assert.equal((await count(h, 'uploads')) + (await count(h, 'garbage')), 1);
    assert.equal(
      await (await h.blob(await blobName(bytes('same archive')))).text(),
      'same archive',
    );
    assert.deepEqual(
      (
        await rows<{ blob: string }>(
          h,
          "SELECT blob FROM entries WHERE key IN (CAST('first' AS BLOB), CAST('second' AS BLOB))",
        )
      ).map((entry) => entry.blob),
      Array(2).fill(await blobName(bytes('same archive'))),
    );
    await audit(h);
    await sweep(h);
    assert.deepEqual(await objects(h), await named(h));

    // A store of a large value that fails after it reserved leaves its upload, and the value it
    // wrote, to Cron.
    const before = await objects(h);
    await outlived(h, 'failed', patterned(defaults.value));
    assert.equal(await count(h, 'uploads'), 1);
    const left = (await objects(h)).filter((object) => !before.includes(object));
    assert.equal(left.length, 1);
    assert.match(left[0]!, /\/value$/);
    await sweep(h);
    assert.equal(await count(h, 'uploads'), 0);
    assert.deepEqual(await objects(h), await named(h));
    // The large blob leaves with its entry.
    await used(h, `blob-${large.length}`, 11 * DAY);
    await sweep(h);
    assert.equal((await h.blob(name)).status, 404);
    assert.deepEqual(await objects(h), await named(h));
    await audit(h);
  } finally {
    await h.close();
  }
});

test('unknown routes, version 1 clients and unauthenticated stores and uploads precede storage', async () => {
  const h = await harness();
  try {
    const unknown = await h.mf.dispatchFetch('https://cache.example.com/unknown-one', {
      headers: protocol,
    });
    assert.equal(unknown.status, 404);
    assert.equal(version(unknown), '2');
    for (const [method, path] of [
      ['POST', 'store'],
      ['PUT', 'blob/named'],
    ] as const) {
      // A store or an upload that lacks nothing but what `headers` leaves out.
      const send = async (headers: Record<string, string>) =>
        (
          await h.mf.dispatchFetch(`${endpoint}/${path}`, {
            method,
            headers: {
              'Content-Type': 'application/octet-stream',
              'VP-Remote-Cache-Key': 'QQ',
              ...headers,
            },
            body: bytes('V'),
          })
        ).status;
      assert.equal(await send({}), 400, path);
      assert.equal(await send(protocol), 401, path);
      assert.equal(await send({ Authorization: 'Basic dXNlcjpwYXNz', ...protocol }), 401, path);
    }
    // None of them reserved bytes, wrote an object or fetched a key.
    assert.equal(await count(h, 'uploads'), 0);
    assert.deepEqual(await objects(h), []);
    assert.equal(h.jwksRequests(), 0);
  } finally {
    await h.close();
  }
});

test('a store or an upload without Content-Length is 411, before the server reads its token, and reserves and writes nothing', async () => {
  const h = await harness();
  try {
    await ok(h.store(bytes('K'), bytes('kept'), bytes('archive'), { blobName: 'named' }));
    const before = await traces(h);
    const fetched = h.jwksRequests();
    const requests: [string, (token?: string) => Promise<Reply>][] = [
      [
        'a store',
        (token) =>
          h.store(bytes('A'), bytes('value'), undefined, {
            unsized: true,
            ...(token === undefined ? {} : { token }),
          }),
      ],
      [
        'a store that names a blob the namespace holds',
        (token) =>
          h.store(bytes('A'), bytes('value'), undefined, {
            blobName: 'named',
            unsized: true,
            ...(token === undefined ? {} : { token }),
          }),
      ],
      [
        'an upload',
        (token) =>
          h.upload('fresh', bytes('upload'), {
            unsized: true,
            ...(token === undefined ? {} : { token }),
          }),
      ],
      [
        'an upload for a name the namespace holds',
        (token) =>
          h.upload('named', bytes('upload'), {
            unsized: true,
            ...(token === undefined ? {} : { token }),
          }),
      ],
    ];
    for (const [what, request] of requests) {
      const response = await request();
      assert.equal(response.status, 411, what);
      assert.equal(response.headers.get('Content-Type'), 'text/plain; charset=utf-8', what);
      assert.equal(version(response), '2', what);
      assert.equal(await response.text(), 'Length required', what);
      // The answer is the same for a writer the server would refuse: a request whose headers
      // are wrong ends before the server reads its namespace or its token.
      for (const token of ['forged', await h.token({ event_name: 'schedule' })])
        assert.equal(await statusOf(request(token)), 411, what);
      assert.deepEqual(await traces(h), before, what);
    }
    assert.equal(h.jwksRequests(), fetched);
    assert.equal(await read(h, 'A'), null);
    assert.equal(await (await h.blob('named')).text(), 'archive');
    // With their lengths stated, the same upload and store are taken.
    await ok(h.upload('fresh', bytes('upload')));
    await ok(h.store(bytes('A'), bytes('value'), undefined, { blobName: 'fresh' }));
    assert.deepEqual(await read(h, 'A'), ['A=value']);
    assert.equal(await (await h.blob('fresh')).text(), 'upload');
  } finally {
    await h.close();
  }
});

test('a store or an upload whose headers are wrong is 400 before the server reads its token, and reserves and publishes nothing', async () => {
  const h = await harness();
  try {
    const token = await h.token();
    const send = (method: string, path: string, headers: Record<string, string>) =>
      h.mf.dispatchFetch(`${endpoint}/${path}`, {
        method,
        headers: { Authorization: `Bearer ${token}`, ...protocol, ...headers },
        body: bytes('V'),
      });
    const type = { 'Content-Type': 'application/octet-stream' };
    const key = { 'VP-Remote-Cache-Key': 'QQ' };
    const stores: [string, Record<string, string>][] = [
      ['no content type', key],
      ['a multipart body', { ...key, 'Content-Type': 'multipart/form-data; boundary=x' }],
      ['a CBOR body', { ...key, 'Content-Type': 'application/cbor' }],
      [
        'a content type with a broken parameter',
        { ...key, 'Content-Type': `${type['Content-Type']}; x` },
      ],
      ['no key', type],
      ['an empty key', { ...type, 'VP-Remote-Cache-Key': '' }],
      ['a padded key', { ...type, 'VP-Remote-Cache-Key': 'QQ==' }],
      ['a key in the standard alphabet', { ...type, 'VP-Remote-Cache-Key': 'a+b/' }],
      ['a key with a space', { ...type, 'VP-Remote-Cache-Key': 'Q Q' }],
      // `QQ` is the one spelling of the byte `A`. `QR` has bits after it, and `Q` is no byte.
      ['a key with bits after its last byte', { ...type, 'VP-Remote-Cache-Key': 'QR' }],
      ['a key of one character', { ...type, 'VP-Remote-Cache-Key': 'Q' }],
      ['a blob header that is no name', { ...type, ...key, 'VP-Remote-Cache-Blob': 'a/b' }],
    ];
    for (const [what, headers] of stores) {
      const response = await send('POST', 'store', headers);
      assert.equal(response.status, 400, what);
      assert.equal(version(response), '2', what);
      assert.equal(await response.text(), 'Invalid request', what);
    }
    for (const [what, headers] of [
      ['no content type', {}],
      ['a multipart body', { 'Content-Type': 'multipart/form-data; boundary=x' }],
      ['a CBOR body', { 'Content-Type': 'application/cbor' }],
    ] as const) {
      const response = await send('PUT', 'blob/named', headers);
      assert.equal(response.status, 400, what);
      assert.equal(version(response), '2', what);
      assert.equal(await response.text(), 'Invalid request', what);
    }
    assert.equal(await read(h, 'A'), null);
    assert.equal(await count(h, 'entries'), 0);
    // Each was refused before it read a key, reserved room or wrote an object.
    assert.equal(h.jwksRequests(), 0);
    assert.deepEqual(await traces(h), {
      uploads: 0,
      garbage: 0,
      counters: { charged_bytes: 0, entry_count: 0 },
      objects: [],
    });
    // The media type is read without its case and its parameters, and the key in its one
    // spelling is taken.
    const taken = await send('POST', 'store', {
      ...key,
      'Content-Type': 'Application/Octet-Stream; charset=binary',
    });
    assert.equal(taken.status, 200, await taken.clone().text());
    assert.deepEqual(await read(h, 'A'), ['A=V']);
  } finally {
    await h.close();
  }
});

test('a fetch leaves out an entry whose value object is gone, and deletes its row after the response', async () => {
  const h = await harness();
  try {
    await ok(h.store(bytes('A'), bytes('one')));
    await ok(h.store(bytes('A'), bytes('two'), bytes('archive'), { blobName: 'named' }));
    await ok(h.store(bytes('A'), bytes('three')));
    await ok(h.store(bytes('B'), bytes('b')));
    const [lost] = await rows<{ value_object: string }>(
      h,
      "SELECT value_object FROM entries WHERE key = CAST('A' AS BLOB) AND seq = 2",
    );
    await h.bucket.delete(lost!.value_object);
    // The key's other entries and the other key are answered.
    const found = await h.fetch([bytes('A'), bytes('B')]);
    assert.equal(found.status, 200);
    assert.deepEqual(await decodeResponse(found), {
      results: [
        {
          key: bytes('A'),
          entries: [
            { value: bytes('three'), blob: null },
            { value: bytes('one'), blob: null },
          ],
        },
        { key: bytes('B'), entries: [{ value: bytes('b'), blob: null }] },
      ],
    });
    // The row goes after the response, with its count, its bytes and the blob that it alone named.
    await eventually(async () => (await count(h, 'entries')) === 3, 'the removal of the entry');
    assert.deepEqual(await held(h), ['A#1', 'A#3', 'B#1']);
    assert.deepEqual(await counters(h), { charged_bytes: 3 + 5 + 1, entry_count: 3 });
    assert.equal(await statusOf(h.blob('named')), 404);
    // A later fetch finds rows with objects only.
    assert.deepEqual(await read(h, ['A', 'B']), ['A=three,one', 'B=b']);
    await audit(h);
    await sweep(h);
    assert.deepEqual(await objects(h), await named(h));
    assert.equal((await objects(h)).length, 3);
  } finally {
    await h.close();
  }
});

test('a fetch is 404 when no entry it finds has a value object', async () => {
  const h = await harness();
  try {
    for (const key of ['A', 'B', 'C']) await ok(h.store(bytes(key), bytes(key.toLowerCase())));
    for (const { value_object } of await rows<{ value_object: string }>(
      h,
      "SELECT value_object FROM entries WHERE key != CAST('C' AS BLOB)",
    ))
      await h.bucket.delete(value_object);
    const missed = await h.fetch([bytes('A'), bytes('B')]);
    assert.equal(missed.status, 404);
    assert.equal(version(missed), '2');
    assert.equal(await missed.text(), 'Not found');
    // The rows go all the same.
    await eventually(async () => (await count(h, 'entries')) === 1, 'the removal of the entries');
    assert.deepEqual(await held(h), ['C#1']);
    assert.deepEqual(await counters(h), { charged_bytes: 1, entry_count: 1 });
    // The key takes a new entry, as any key that holds none.
    await ok(h.store(bytes('A'), bytes('again')));
    assert.deepEqual(await read(h, ['A', 'B', 'C']), ['A=again', 'C=c']);
    await audit(h);
  } finally {
    await h.close();
  }
});

test('a key, a value, a blob or a fetch over its configured limit is 413, before the server reads a row', async () => {
  const h = await harness({ limits: { key: 8, value: 8, fetch: 256, blob: 16 } });
  try {
    for (const [what, request] of [
      ['a key over its limit', () => h.store(new Uint8Array(9), bytes('V'))],
      ['a value over its limit', () => h.store(bytes('A'), new Uint8Array(9))],
      ['a blob over its limit', () => h.upload('named', new Uint8Array(17))],
      // The upload of the blob is refused, and the store is never sent.
      [
        'a store with a blob over its limit',
        () => h.store(bytes('A'), bytes('V'), new Uint8Array(17)),
      ],
      // A key in more characters than a key of the limit takes, whatever they decode to.
      [
        'a key header over its limit',
        () =>
          h.store(bytes('A'), bytes('V'), undefined, {
            extra: { 'VP-Remote-Cache-Key': 'Q'.repeat(12) },
          }),
      ],
    ] as const) {
      const response = await request();
      assert.equal(response.status, 413, what);
      assert.equal(await response.text(), 'Request too large', what);
      assert.equal(version(response), '2', what);
    }
    assert.equal((await h.fetch(new Uint8Array(9))).status, 413);
    assert.equal((await h.fetch([bytes('A'), new Uint8Array(9)])).status, 413);
    // A fetch body over the limit is refused, however short its keys are.
    assert.equal(
      (await h.fetch(Array.from({ length: 40 }, (_, i) => bytes(`key-${i}`)))).status,
      413,
    );
    // The headers of a store and of an upload state what is over a limit, so each was refused
    // before it read its token, reserved a byte or wrote an object.
    assert.equal(h.jwksRequests(), 0);
    assert.equal(await count(h, 'entries'), 0);
    assert.equal(await count(h, 'uploads'), 0);
    assert.deepEqual(await objects(h), []);
    // The limits themselves are accepted.
    await ok(h.store(new Uint8Array(8), new Uint8Array(8), new Uint8Array(16)));
    assert.equal(await statusOf(h.fetch(new Uint8Array(8))), 200);
    await audit(h);
  } finally {
    await h.close();
  }
});

test('migration 0004 upgrades a populated version 1 database, keeps its policy and drops its cache data', async () => {
  const h = await harness({ initializeDatabase: false });
  try {
    await h.migrate((name) => name < '0004');
    // Two namespaces with a policy of their own. One takes pull request uploads.
    for (const [scope, pullRequests] of [
      ['test', 1],
      ['other', 0],
    ] as const)
      await h.db
        .prepare(`INSERT INTO scopes (scope_id, endpoint, repository, repository_id, repository_owner_id, branch,
          pull_requests, retention_seconds, byte_limit, entry_limit, association_limit, entries_per_key)
        VALUES (?1, ?2, 'owner/repo', '123', '456', 'refs/heads/main', ?3, 259200, 5000000, 5000, 7000, 4)`)
        .bind(scope, `https://cache.example.com/projects/${scope}`, pullRequests)
        .run();
    await h.db.prepare('UPDATE deployment SET byte_limit = 6000000, entry_limit = 6000').run();
    // An entry and an association in each, published through the version 1 trigger, with their
    // objects.
    for (const [scope, generation] of [
      ['test', 'g1'],
      ['other', 'g2'],
    ] as const) {
      await h.db
        .prepare(`INSERT INTO generations (generation_id, scope_id, state, policy_version, token_exp, lease_until,
          gc_after, value_object, blob_object, charged_bytes)
        VALUES (?1, ?2, 'uploading', 1, unixepoch() + 900, unixepoch() + 900, unixepoch() + 1500,
          ?2 || '/' || ?1 || '/value', ?2 || '/' || ?1 || '/blob', 10)`)
        .bind(generation, scope)
        .run();
      await h.db
        .prepare(`UPDATE generations SET state = 'ready', key = X'41', secondary_key = X'53', blob_id = ?1,
          value_size = 3, blob_size = 4, charged_bytes = 7, expires_at = unixepoch() + 86400,
          gc_after = unixepoch() + 86400 WHERE generation_id = ?1`)
        .bind(generation)
        .run();
      await h.bucket.put(`${scope}/${generation}/value`, 'old');
      await h.bucket.put(`${scope}/${generation}/blob`, 'blob');
    }
    const before = await rows(h, 'SELECT * FROM scopes ORDER BY scope_id');
    for (const scope of before)
      assert.deepEqual(
        [scope.charged_bytes, scope.entry_count, scope.association_count],
        [7, 1, 1],
      );
    const deployment = (await rows(h, 'SELECT * FROM deployment'))[0]!;
    assert.deepEqual(
      [deployment.charged_bytes, deployment.entry_count, deployment.association_count],
      [14, 2, 2],
    );

    await h.migrate((name) => name >= '0004');
    // Each namespace keeps its registration, its switches and its limits, and its counters start
    // from zero. Pull request uploads stay as the operator set them.
    const after = await rows(h, 'SELECT * FROM scopes ORDER BY scope_id');
    assert.deepEqual(
      after.map((scope) => [scope.scope_id, scope.pull_requests, scope.policy_version]),
      [
        ['other', 0, 1],
        ['test', 1, 1],
      ],
    );
    assert.deepEqual(
      after,
      before.map((scope) => {
        const {
          branch: _branch,
          association_limit: _limit,
          association_count: _count,
          ...kept
        } = scope;
        // No purge has withdrawn anything from an upgraded namespace.
        return { ...kept, charged_bytes: 0, entry_count: 0, purged_at: 0 };
      }),
    );
    assert.deepEqual(await rows(h, 'SELECT * FROM deployment'), [
      {
        id: 1,
        enabled: 1,
        writes_enabled: 1,
        byte_limit: 6000000,
        entry_limit: 6000,
        near_limit_at: 0,
      },
    ]);
    // The cache tables are new and empty.
    const tables = (
      await rows<{ name: string }>(h, "SELECT name FROM sqlite_master WHERE type = 'table'")
    ).map((row) => row.name);
    for (const name of [
      'deployment',
      'scopes',
      'uploads',
      'entries',
      'blobs',
      'garbage',
      'cleanup',
    ])
      assert.ok(tables.includes(name), name);
    for (const name of ['generations', 'associations', 'maintenance'])
      assert.ok(!tables.includes(name), name);
    for (const table of ['uploads', 'entries', 'blobs', 'garbage'])
      assert.equal(await count(h, table), 0, table);
    // An upload's row is a store or a blob's upload in flight, a failed one that waits for Cron,
    // or the bytes of a blob that wait for a store: `blob` is their name and `blob_size` their
    // length.
    assert.deepEqual(
      (await rows<{ name: string }>(h, 'PRAGMA table_info(uploads)')).map((column) => column.name),
      [
        'upload_id',
        'scope_id',
        'seq',
        'policy_version',
        'token_exp',
        'lease_until',
        'value_object',
        'blob_object',
        'charged_bytes',
        'blob',
        'blob_size',
      ],
    );
    // Cleanup's switch starts off: an entry that leaves queues its value object.
    assert.deepEqual(await rows(h, 'SELECT * FROM cleanup'), [{ id: 1, objects_deleted: 0 }]);
    // An entry names its blob without a foreign key, which would make every blob deletion search
    // the namespace's entries.
    assert.deepEqual(
      (await rows<{ table: string }>(h, 'PRAGMA foreign_key_list(entries)')).map(
        (row) => row.table,
      ),
      ['scopes'],
    );

    // The upgraded namespaces take version 2 stores and fetches, by the policy they had.
    const otherToken = (claims: Record<string, unknown> = {}) =>
      h.token({ aud: otherEndpoint, ...claims });
    assert.equal(await read(h, 'A'), null);
    await ok(h.store(bytes('A'), bytes('push'), bytes('archive'), { blobName: 'named' }));
    await ok(
      h.store(bytes('A'), bytes('pr'), undefined, {
        token: await h.token(pullRequest('feature')),
        blobName: 'named',
      }),
    );
    assert.deepEqual(await read(h, 'A'), ['A=pr,push']);
    assert.equal(await (await h.blob('named')).text(), 'archive');
    assert.equal(
      await statusOf(
        h.store(bytes('A'), bytes('pr'), undefined, {
          scope: 'other',
          token: await otherToken(pullRequest('feature')),
        }),
      ),
      403,
    );
    await ok(
      h.store(bytes('A'), bytes('push'), undefined, { scope: 'other', token: await otherToken() }),
    );
    assert.deepEqual(await read(h, 'A', 'other'), ['A=push']);
    // The namespace still keeps four entries of a key.
    for (const value of ['three', 'four', 'five']) await ok(h.store(bytes('A'), bytes(value)));
    assert.deepEqual(await read(h, 'A'), ['A=five,four,three,pr']);
    await audit(h);
    // A direct policy edit still raises the policy version.
    await h.db.prepare("UPDATE scopes SET pull_requests = 0 WHERE scope_id = 'test'").run();
    assert.deepEqual(await rows(h, "SELECT policy_version FROM scopes WHERE scope_id = 'test'"), [
      { policy_version: 2 },
    ]);
    // The purge's marker is no policy field. The operator raises the version in the statement that
    // sets it.
    await h.db.prepare("UPDATE scopes SET purged_at = 1 WHERE scope_id = 'test'").run();
    assert.deepEqual(await rows(h, "SELECT policy_version FROM scopes WHERE scope_id = 'test'"), [
      { policy_version: 2 },
    ]);
    // Cleanup never touches version 1's objects: the bucket's lifecycle rules delete them.
    await h.db.prepare('UPDATE entries SET used_at = 0').run();
    await sweep(h);
    assert.deepEqual(await objects(h), [
      'other/g2/blob',
      'other/g2/value',
      'test/g1/blob',
      'test/g1/value',
    ]);
  } finally {
    await h.close();
  }
});
