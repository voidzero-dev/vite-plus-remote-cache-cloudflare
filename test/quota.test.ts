import assert from 'node:assert/strict';
import { test } from 'vite-plus/test';
import { bytes, harness, recount } from './helpers.ts';
import {
  cleanup,
  dropEntries,
  getScope,
  publish,
  recordUse,
  reserve,
  selectEntries,
  unreserved,
} from '../src/database.ts';
import { measured, Observations } from '../src/observations.ts';

// D1 bills the rows a statement reads and writes, and its Free plan allows 5 million rows read and
// 100,000 rows written a day. These tests fill a namespace and hold each operation to a number of
// rows that doesn't grow with what the namespace holds. SQLite plans a statement without
// statistics here, as on a deployment that never ran `ANALYZE`.

type Harness = Awaited<ReturnType<typeof harness>>;
const ENTRIES = 5000;
// The length of a long value. One deployment averaged it on Vite+ 1.5.0, which sent values
// uncompressed: since 1.6.0 they are compressed, and RFC 0003 measured 191 KB at most.
const VALUE = 669_000;
const exp = Math.floor(Date.now() / 1000) + 300;

// Fill `test` with `count` keys of one entry each. Entry `i` was last used `i` seconds ago, and
// `blobs` gives each a blob of its own.
async function fill(h: Harness, count = ENTRIES, blobs = false): Promise<void> {
  const numbers = `WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ${count})`;
  if (blobs)
    await h.db
      .prepare(`${numbers} INSERT INTO blobs (scope_id, name, object, size, stored_at)
      SELECT 'test', 'blob-' || i, 'v2_/test/fill-' || i || '/blob', 100, unixepoch() FROM n`)
      .run();
  await h.db
    .prepare(`${numbers} INSERT INTO entries (scope_id, key, seq, value_object, value_size, blob, used_at)
    SELECT 'test', CAST(printf('key-%06d', i) AS BLOB), 1, 'v2_/test/fill-' || i || '/value', 10,
      ${blobs ? `'blob-' || i` : 'NULL'}, unixepoch() - i FROM n`)
    .run();
  await recount(h.db);
}

// A key as a fetch names it to D1: its bytes in hex.
const inHex = (key: string) => Buffer.from(key).toString('hex');

async function count(h: Harness, table: string): Promise<number> {
  return (await h.db.prepare(`SELECT count(*) AS n FROM ${table}`).first<{ n: number }>())!.n;
}

// One upload of a blob, as the Worker runs it in D1: read the namespace, and reserve the blob's
// length under `name`. The reservation is the one row an upload writes. The bytes themselves go
// to R2, which these tests leave out.
async function upload(h: Harness, name: string, size: number): Promise<Observations> {
  const stats = new Observations();
  const scope = await getScope(h.db, 'test', stats);
  await reserve(h.db, scope, { exp }, size, stats, name);
  return stats;
}

// One store of a key, as the Worker runs it in D1: read the namespace, reserve, publish.
// - `reserved` is what the Worker reserves for the store. With 0 the store reserves nothing and
//   has no upload: every store by default, where `unreserved` is the value limit. A deployment
//   that lowered `unreserved` reserves the length of a longer value, which `reserved` then is.
// - `blob` names the store's blob: the namespace holds it, or an upload left its bytes waiting.
//   The store takes the newest upload of the name, the one whose object the Worker finds in R2
//   first. Without an upload, a store that reserves makes no room before it publishes.
// - `valueSize` is the length of the value, which the entry records.
async function store(
  h: Harness,
  key: string,
  reserved: number,
  blob: string | null = null,
  valueSize = 10,
): Promise<Observations> {
  const stats = new Observations();
  const scope = await getScope(h.db, 'test', stats, blob);
  const waiting = scope.blob_waiting[0]?.upload_id ?? null;
  const target = reserved
    ? await reserve(h.db, scope, { exp }, reserved, stats, null, blob === null || waiting !== null)
    : unreserved(scope, { exp });
  await publish(h.db, target, { key: bytes(key), valueSize, blob, waiting }, stats);
  return stats;
}

const cron = async (h: Harness) => {
  const stats = new Observations();
  // Miniflare's bucket is the binding the Worker gets, under Node's types.
  const bucket = h.bucket as unknown as R2Bucket;
  await cleanup({ INDEX: h.db, ARTIFACTS: bucket, GC_BATCH_SIZE: '16' }, stats);
  return stats;
};

// What the counters of `test` hold.
async function usage(h: Harness): Promise<{ entries: number; bytes: number }> {
  return (await h.db
    .prepare(`SELECT entry_count AS entries, charged_bytes AS bytes FROM scopes
      WHERE scope_id = 'test'`)
    .first<{ entries: number; bytes: number }>())!;
}

function within(stats: Observations, read: number, written: number, what: string): void {
  const cost = `${what}: ${stats.d1_rows_read} rows read, ${stats.d1_rows_written} written`;
  assert.ok(stats.d1_rows_read <= read, `${cost}, over ${read} read`);
  assert.ok(stats.d1_rows_written <= written, `${cost}, over ${written} written`);
}

// `h` with a binding that counts its queries as D1 does for an invocation: a batch is one.
function counting(h: Harness): { h: Harness; queries: () => number } {
  let queries = 0;
  const statements = new Map<unknown, D1PreparedStatement>();
  const wrap = (statement: D1PreparedStatement): D1PreparedStatement => {
    const wrapped = {
      bind: (...values: unknown[]) => wrap(statement.bind(...values)),
      all: () => (queries++, statement.all()),
      run: () => (queries++, statement.run()),
    } as unknown as D1PreparedStatement;
    statements.set(wrapped, statement);
    return wrapped;
  };
  const db = {
    prepare: (sql: string) => wrap(h.db.prepare(sql)),
    batch: (batch: D1PreparedStatement[]) => (
      queries++,
      h.db.batch(batch.map((statement) => statements.get(statement)!))
    ),
  };
  return { h: { ...h, db } as unknown as Harness, queries: () => queries };
}

// `db` for a statement that returns nothing: `stats` counts the rows it reads and writes.
const metered = (db: D1Database, stats: Observations) =>
  ({
    prepare: (sql: string) => ({
      bind: (...values: unknown[]) => {
        const statement = db.prepare(sql).bind(...values);
        return { run: () => measured(statement.run(), stats) };
      },
    }),
  }) as unknown as D1Database;

test('a store reads and writes a fixed number of rows in a namespace of thousands of entries', async () => {
  const h = await harness();
  try {
    await fill(h);
    // A store that reserves nothing has no upload. It writes three rows: the entry, the entry's
    // row in the index by use, and the namespace's counters.
    const small = await store(h, 'small', 0);
    within(small, 30, 3, 'a small store with room');
    // By default no store reserves, so a value of 669 KB costs what a short one does: 19 rows
    // read, 3 written, 5 queries.
    const large = await store(h, 'large', 0, null, VALUE);
    within(large, 19, 3, 'a store of a 669 KB value, by default');
    assert.equal(large.d1_queries, 5);
    assert.deepEqual(
      [large.d1_rows_read, large.d1_rows_written, large.d1_queries],
      [small.d1_rows_read, small.d1_rows_written, small.d1_queries],
    );
    // Under a lowered `unreserved`, a store of a longer value reserves its length, and writes
    // two rows more: its upload, when it reserves and when it publishes. The reservation is
    // charged to no counter.
    const reserving = await store(h, 'reserving', 100);
    within(reserving, 60, 5, 'a store that reserves, with room');
    assert.equal(reserving.d1_rows_written - small.d1_rows_written, 2);
    // A second entry for a key, which the per-key limit looks at.
    within(await store(h, 'small', 0), 30, 3, 'a small store for a key that holds an entry');
    within(await store(h, 'reserving', 100), 60, 5, 'a store that reserves, for such a key');
    assert.equal(await count(h, 'entries'), ENTRIES + 5);
    assert.equal(await count(h, 'uploads'), 0);
  } finally {
    await h.close();
  }
});

test('an upload writes one row, and the store that takes its bytes charges its entry and its blob in one written row', async () => {
  const h = await harness();
  try {
    await fill(h);
    const small = await store(h, 'small', 0);
    // An upload writes one row: its reservation, which holds the blob's name and length from the
    // start. No statement runs when its bytes have arrived.
    const waiting = await upload(h, 'archive', 400);
    within(waiting, 30, 1, 'an upload');
    assert.equal(waiting.d1_queries, 3);
    // The store that names the waiting bytes writes three rows more than a store without a blob:
    // the entry's row in the index by blob, the blob, and the upload, which leaves. The
    // namespace's counters take the entry and the blob in the one row that a store without a blob
    // writes.
    const fresh = await store(h, 'fresh', 0, 'archive');
    assert.equal(fresh.d1_rows_written, small.d1_rows_written + 3);
    within(fresh, 40, 6, 'a small store that takes a waiting blob');
    assert.equal(await count(h, 'uploads'), 0);
    // By default no store reserves, so a value of 669 KB costs the same again: 33 rows read, 6
    // written, 8 queries.
    await upload(h, 'large', 400);
    const large = await store(h, 'large', 0, 'large', VALUE);
    within(large, 33, 6, 'a store of a 669 KB value that takes a waiting blob, by default');
    assert.equal(large.d1_queries, 8);
    assert.deepEqual(
      [large.d1_rows_read, large.d1_rows_written, large.d1_queries],
      [fresh.d1_rows_read, fresh.d1_rows_written, fresh.d1_queries],
    );
    assert.equal(await count(h, 'uploads'), 0);
    // Under a lowered `unreserved`, a store of a longer value reserves its length before it
    // takes the waiting bytes: the two written rows of its own upload more.
    await upload(h, 'other', 400);
    within(
      await store(h, 'reserved', 1000, 'other'),
      70,
      8,
      'a store that reserves and takes a waiting blob',
    );
    // A store that names a blob the namespace holds, with no upload before it: the row in the
    // index by blob.
    within(await store(h, 'shares', 0, 'archive'), 40, 4, 'a small store that shares a blob');
    // Under a lowered `unreserved` such a store writes the two rows of its reservation more. The
    // reservation checks no limit, so it reads no usage and no other namespace.
    within(await store(h, 'keeps', 10, 'archive'), 34, 6, 'a store that reserves and shares one');
    // New bytes for a name the namespace holds: the blob's row moves to the upload's object, and
    // the old object waits in `garbage`. The counters take the difference in size in the same row.
    await upload(h, 'archive', 300);
    within(await store(h, 'again', 0, 'archive'), 40, 7, 'a small store that replaces a blob');
    assert.equal(await count(h, 'uploads'), 0);
    assert.equal(await count(h, 'garbage'), 1);
    assert.deepEqual(
      await h.db
        .prepare(
          `SELECT charged_bytes - ?1 AS bytes, entry_count - ?2 AS entries FROM scopes WHERE scope_id = 'test'`,
        )
        .bind(ENTRIES * 10, ENTRIES)
        .first(),
      { bytes: 6 * 10 + VALUE + 300 + 400 + 400, entries: 7 },
    );
    // Two uploads of one name overlap. The store that takes the newer one ends the lease of the
    // other, for Cron to remove: one written row more.
    for (let i = 0; i < 2; i++) await upload(h, 'twice', 200);
    const twice = await store(h, 'twice', 0, 'twice');
    assert.equal(twice.d1_rows_written, fresh.d1_rows_written + 1);
    within(twice, 45, 7, 'a small store that takes the newer of two uploads');
    assert.deepEqual(
      (await h.db.prepare('SELECT blob, lease_until <= unixepoch() AS ended FROM uploads').all())
        .results,
      [{ blob: 'twice', ended: 1 }],
    );
    // A store that names a blob with neither held nor waiting bytes ends at the query that reads
    // its namespace.
    const lacking = new Observations();
    const scope = await getScope(h.db, 'test', lacking, 'unknown');
    assert.deepEqual([scope.blob_held, scope.blob_waiting], [null, []]);
    within(lacking, 4, 0, 'the namespace of a store that names a blob nobody holds');
    assert.equal(lacking.d1_queries, 1);
  } finally {
    await h.close();
  }
});

test('each upload that waits adds two rows to what a write reads that reserves or names a blob, and none to another store', async () => {
  const h = await harness();
  try {
    await fill(h);
    // What each request reads with no upload waiting. `reserving` is a store under a lowered
    // `unreserved`, which reserves the length of its value.
    const alone = {
      small: await store(h, 'small', 0),
      reserving: await store(h, 'reserving', 100),
      upload: await upload(h, 'taken', 100),
      takes: await store(h, 'takes', 0, 'taken'),
    };
    // 16 uploads whose bytes no store has named yet. Each is a row of `uploads`, which has no
    // index by namespace or name: the statements that sum the reservations, the one that looks for
    // waiting bytes and the one that ends the leases of a name's older uploads read every row.
    const WAITING = 16;
    for (let i = 0; i < WAITING; i++) await upload(h, `waiting-${i}`, 100);
    assert.equal(await count(h, 'uploads'), WAITING);
    const more = (stats: Observations, base: Observations, each: number, what: string) =>
      within(stats, base.d1_rows_read + each * WAITING, base.d1_rows_written, what);
    // Each request is the first of its key and of its blob's name, as the ones above were.
    more(await store(h, 'small-2', 0), alone.small, 0, 'a small store beside waiting uploads');
    more(
      await store(h, 'reserving-2', 100),
      alone.reserving,
      2,
      'a store that reserves beside waiting uploads',
    );
    more(await upload(h, 'taken-2', 100), alone.upload, 2, 'an upload beside waiting uploads');
    more(
      await store(h, 'takes-2', 0, 'taken-2'),
      alone.takes,
      2,
      'a small store that takes one of the waiting blobs',
    );
    // None of them wrote a row more, and the uploads still wait.
    assert.equal(await count(h, 'uploads'), WAITING);
  } finally {
    await h.close();
  }
});

test('a store that finds the deployment near a limit writes one row more, once an hour', async () => {
  const h = await harness();
  try {
    await fill(h);
    const plain = await store(h, 'plain', 0);
    // Within a fifth of the deployment's entry limit, and far from the namespace's own.
    await h.db
      .prepare('UPDATE deployment SET entry_limit = (SELECT sum(entry_count) FROM scopes) + 100')
      .run();
    // The store records the time for fetches: one query and one written row more.
    const first = await store(h, 'first', 0);
    assert.equal(first.d1_queries, plain.d1_queries + 1);
    within(first, plain.d1_rows_read + 1, plain.d1_rows_written + 1, 'the store that records it');
    assert.equal(first.d1_rows_written, plain.d1_rows_written + 1);
    // For the next hour a store runs what a store with room runs.
    const second = await store(h, 'second', 0);
    assert.equal(second.d1_queries, plain.d1_queries);
    within(second, plain.d1_rows_read, plain.d1_rows_written, 'a store within the hour');
  } finally {
    await h.close();
  }
});

test('a store in a full namespace drops what it must for a fixed number of rows', async () => {
  const h = await harness();
  try {
    await fill(h, ENTRIES, true);
    // At the entry limit: the store adds an entry, and the least recently used one leaves with its
    // blob.
    await h.db.prepare(`UPDATE scopes SET entry_limit = entry_count WHERE scope_id = 'test'`).run();
    // The entry that leaves takes six written rows with it, its blob's among them. The first
    // store reserves, as under a lowered `unreserved`. The second reserves nothing, as every
    // store does by default.
    within(await store(h, 'at-entry-limit', 100), 150, 11, 'a store at the entry limit');
    assert.equal(await count(h, 'entries'), ENTRIES);
    assert.equal(await count(h, 'blobs'), ENTRIES - 1);
    within(await store(h, 'small-at-entry-limit', 0), 150, 9, 'a small store at the entry limit');
    assert.equal(await count(h, 'entries'), ENTRIES);
    assert.equal(await count(h, 'blobs'), ENTRIES - 2);
    // At the byte limit, for a store that reserves: the reservation needs 50 bytes more than the
    // namespace has left, and an entry leaves before the store writes.
    const tighten = (room: number) =>
      h.db
        .prepare(
          `UPDATE scopes SET entry_limit = 1000000, byte_limit = charged_bytes + ?1 WHERE scope_id = 'test'`,
        )
        .bind(room)
        .run();
    await tighten(50);
    within(await store(h, 'at-byte-limit', 100), 400, 11, 'a store at the byte limit');
    assert.equal(await count(h, 'entries'), ENTRIES);
    // A store that reserves nothing: its value is 5 bytes more than the namespace has left, and
    // an entry leaves after its publication.
    await tighten(5);
    within(await store(h, 'small-at-byte-limit', 0), 400, 9, 'a small store at the byte limit');
    assert.equal(await count(h, 'entries'), ENTRIES);
    assert.equal(await count(h, 'uploads'), 0);
  } finally {
    await h.close();
  }
});

test('a write that needs every round of eviction stays under the 50 queries of an invocation', async () => {
  const h = await harness();
  try {
    // `held` entries of 10 bytes fill the deployment. A round costs the same queries there as in a
    // full namespace: its statement finds the namespace that holds the most.
    const full = async (held: number, entries: number) => {
      await h.db.prepare(`DELETE FROM entries`).run();
      await h.db.prepare(`UPDATE scopes SET entry_limit = 100000 WHERE scope_id = 'test'`).run();
      await h.db
        .prepare('UPDATE deployment SET near_limit_at = 0, entry_limit = ?1, byte_limit = ?2')
        .bind(entries, held * 10)
        .run();
      await fill(h, held);
    };
    // An upload that needs the bytes of more entries than ten rounds look at: 1 query reads the
    // namespace, and 11 try to reserve. The last ten have a round of eviction in their batch.
    await full(26_000, 100_000);
    const refused = counting(h);
    await assert.rejects(upload(refused.h, 'archive', 260_000), { status: 503, code: 'capacity' });
    assert.equal(await count(h, 'entries'), 26_000 - 25_936);
    assert.equal(refused.queries(), 12);
    // A store of a value that needs as many: its four rounds look at 1,360 entries, for 2 queries
    // each. Before them 1 reads the namespace, 1 publishes, and 1 records that the deployment is
    // near a limit.
    await full(1500, 100_000);
    const plain = counting(h);
    await store(plain.h, 'plain', 0, null, 15_000);
    assert.equal(await count(h, 'entries'), 1500 - 1360 + 1);
    assert.equal(plain.queries(), 11);
    // A store that reserves, under a lowered `unreserved`. Ten rounds free the bytes that it
    // needs, and the entries left are so far over the entry limit that four more rounds drop
    // 4,096 each at most.
    await full(35_000, 100);
    const reserving = counting(h);
    await store(reserving.h, 'reserving', 218_500, null, 218_500);
    assert.equal(await count(h, 'entries'), 100);
    assert.equal(reserving.queries(), 22);
  } finally {
    await h.close();
  }
});

test('a Cron run with nothing to remove reads a few rows and writes none', async () => {
  const h = await harness();
  try {
    await fill(h);
    within(await cron(h), 30, 0, 'an idle Cron run');
    assert.equal(await count(h, 'entries'), ENTRIES);
  } finally {
    await h.close();
  }
});

test('a Cron run removes expired entries for two written rows each, and their value objects at once', async () => {
  const h = await harness();
  try {
    await fill(h);
    // The 16 least recently used entries expired long ago.
    const expired = await h.db
      .prepare(
        `UPDATE entries SET used_at = 0 WHERE scope_id = 'test' AND key > CAST(?1 AS BLOB)
        RETURNING value_object`,
      )
      .bind(`key-${String(ENTRIES - 16).padStart(6, '0')}`)
      .all<{ value_object: string }>();
    assert.equal(expired.results.length, 16);
    for (const { value_object } of expired.results) await h.bucket.put(value_object, 'value');
    // Two rows per entry, the entry and its namespace's count, and two for the run.
    within(await cron(h), 400, 16 * 2 + 2, 'a Cron run that removes 16 entries');
    assert.equal(await count(h, 'entries'), ENTRIES - 16);
    assert.equal((await h.bucket.list()).objects.length, 0);
    assert.equal(await count(h, 'garbage'), 0);
  } finally {
    await h.close();
  }
});

test('an entry that leaves with its blob writes its namespace once', async () => {
  const h = await harness();
  try {
    await fill(h, ENTRIES, true);
    const before = await usage(h);
    const dropped = await h.db
      .prepare(`DELETE FROM entries WHERE scope_id = 'test' AND key = CAST('key-000042' AS BLOB)`)
      .run();
    assert.ok(dropped.meta.rows_read <= 20, `${dropped.meta.rows_read} rows read`);
    // The entry, the blob, an object each in `garbage`, and the namespace's counters once.
    assert.equal(dropped.meta.rows_written, 5);
    assert.equal(await count(h, 'blobs'), ENTRIES - 1);
    assert.deepEqual(await usage(h), { entries: before.entries - 1, bytes: before.bytes - 110 });

    // A blob that another entry names stays, and so do its bytes in the counters.
    await h.db
      .prepare(`INSERT INTO entries (scope_id, key, seq, value_object, value_size, blob, used_at)
        VALUES ('test', CAST('shares' AS BLOB), 1, 'v2_/test/shares/value', 10, 'blob-7', 1)`)
      .run();
    await recount(h.db);
    const shared = await usage(h);
    const held = () =>
      h.db.prepare(`SELECT count(*) AS n FROM blobs WHERE name = 'blob-7'`).first<{ n: number }>();
    const first = await h.db
      .prepare(`DELETE FROM entries WHERE scope_id = 'test' AND key = CAST('key-000007' AS BLOB)`)
      .run();
    // The entry, its value object in `garbage`, and the counters.
    assert.equal(first.meta.rows_written, 3);
    assert.deepEqual(await usage(h), { entries: shared.entries - 1, bytes: shared.bytes - 10 });
    assert.equal((await held())!.n, 1);
    const last = await h.db
      .prepare(`DELETE FROM entries WHERE scope_id = 'test' AND key = CAST('shares' AS BLOB)`)
      .run();
    assert.equal(last.meta.rows_written, 5);
    assert.deepEqual(await usage(h), { entries: shared.entries - 2, bytes: shared.bytes - 120 });
    assert.equal((await held())!.n, 0);
  } finally {
    await h.close();
  }
});

test('a Cron run removes expired entries with a blob of their own for four written rows each', async () => {
  const h = await harness();
  try {
    await fill(h, ENTRIES, true);
    const before = await usage(h);
    const expired = await h.db
      .prepare(
        `UPDATE entries SET used_at = 0 WHERE scope_id = 'test' AND key > CAST(?1 AS BLOB)
        RETURNING value_object`,
      )
      .bind(`key-${String(ENTRIES - 16).padStart(6, '0')}`)
      .all<{ value_object: string }>();
    assert.equal(expired.results.length, 16);
    // Four rows per entry: the entry, its blob, the blob's object in `garbage`, and its
    // namespace's counters once. Two for the run.
    within(await cron(h), 600, 16 * 4 + 2, 'a Cron run that removes 16 entries with blobs');
    assert.equal(await count(h, 'entries'), ENTRIES - 16);
    assert.equal(await count(h, 'blobs'), ENTRIES - 16);
    assert.equal(await count(h, 'garbage'), 16);
    assert.deepEqual(await usage(h), {
      entries: before.entries - 16,
      bytes: before.bytes - 16 * 110,
    });
  } finally {
    await h.close();
  }
});

test('a fetch reads rows for the entries it returns, and recording their use writes two rows each', async () => {
  const h = await harness();
  try {
    await fill(h);
    const keys = Array.from({ length: 64 }, (_, i) =>
      inHex(`key-${String(i + 1).padStart(6, '0')}`),
    );
    const stats = new Observations();
    const { entries, read } = await selectEntries(h.db, 'test', keys, 129, stats);
    assert.equal(entries.length, 64);
    assert.equal(read, 64);
    // Two rows for the deployment and the namespace, two to find each key, one per entry.
    within(stats, 64 * 3 + 8, 0, 'a fetch of 64 keys');
    // A fetch of one key reads four rows: the deployment, the namespace, the key and its entry.
    // A list of one key costs a row more.
    const one = new Observations();
    assert.equal((await selectEntries(h.db, 'test', keys.slice(0, 1), 129, one)).entries.length, 1);
    within(one, 4, 0, 'a fetch of one key');
    await h.db.prepare(`UPDATE entries SET used_at = unixepoch() - 4 * 86400`).run();
    const use = new Observations();
    await recordUse(
      metered(h.db, use),
      'test',
      keys,
      entries.map((entry) => `${entry.key}:${entry.seq}`),
    );
    within(use, 64 * 7, 64 * 2, 'recording the use of 64 entries');
    const fresh = await h.db
      .prepare(`SELECT count(*) AS n FROM entries WHERE used_at > unixepoch() - 60`)
      .first<{ n: number }>();
    assert.equal(fresh!.n, 64);
    // A fetch that finds no value object for its entries drops them.
    const drop = new Observations();
    await dropEntries(
      metered(h.db, drop),
      'test',
      keys,
      entries.map((entry) => entry.value_object),
    );
    within(drop, 64 * 7, 64 * 3, 'dropping 64 entries');
    assert.equal(await count(h, 'entries'), ENTRIES - 64);
  } finally {
    await h.close();
  }
});

test("a fetch reads its keys in the request's order, stops after its limit of rows, and returns a key's newest entry first", async () => {
  const h = await harness();
  try {
    await fill(h);
    // Seven more entries for each of the first 64 keys: 512 entries in all.
    await h.db
      .prepare(`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 64),
        m(j) AS (SELECT 2 UNION ALL SELECT j + 1 FROM m WHERE j < 8)
      INSERT INTO entries (scope_id, key, seq, value_object, value_size, blob, used_at)
      SELECT 'test', CAST(printf('key-%06d', i) AS BLOB), j, 'v2_/test/more-' || i || '-' || j || '/value', 10, NULL, unixepoch() - i
      FROM n, m`)
      .run();
    await recount(h.db);
    // The request names the keys in another order than the index holds them.
    const keys = Array.from({ length: 64 }, (_, i) =>
      inHex(`key-${String(64 - i).padStart(6, '0')}`),
    );
    // The entries of the first `count` keys of the request, a key's newest first.
    const named = (count: number) =>
      keys.slice(0, count).flatMap((key) => Array.from({ length: 8 }, (_, j) => `${key}:${8 - j}`));

    // Under a limit that doesn't bind, the statement reads one row for each entry its keys hold.
    const whole = new Observations();
    const all = await selectEntries(h.db, 'test', keys, 1000, whole);
    assert.equal(all.entries.length, 512);
    assert.equal(all.read, 64);
    // A statement that sorts in SQLite, or that joins the deployment last, reads a row more per
    // entry for each: 1,665 rows where this reads 642.
    within(whole, 64 * 2 + 512 + 8, 0, 'a statement that reads 64 keys of 8 entries each');
    assert.deepEqual(
      all.entries.map((entry) => `${entry.key}:${entry.seq}`),
      named(64),
    );

    // A fetch asks for 129 rows, one more than its answer holds. The statement reads the keys in
    // the request's order and stops there: 16 keys, and one row of the 17th, which it didn't
    // finish. It reads 164 rows where it read 642.
    const stats = new Observations();
    const { entries, read } = await selectEntries(h.db, 'test', keys, 129, stats);
    assert.equal(entries.length, 129);
    assert.equal(read, 16);
    within(stats, 17 * 2 + 129 + 8, 0, 'a fetch of 64 keys that hold 8 entries each');
    assert.deepEqual(
      entries.slice(0, 128).map((entry) => `${entry.key}:${entry.seq}`),
      named(16),
    );
    // A limit that falls on the last row of a key leaves that key out too: the statement can't
    // tell that it read the whole key.
    assert.equal((await selectEntries(h.db, 'test', keys, 128)).read, 15);
    // One key that fills the limit by itself is read as far as the limit goes.
    const first = await selectEntries(h.db, 'test', keys, 8);
    assert.equal(first.read, 1);
    assert.equal(first.entries.length, 8);
  } finally {
    await h.close();
  }
});
