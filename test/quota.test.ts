import assert from 'node:assert/strict';
import { test } from 'vite-plus/test';
import { bytes, harness, recount } from './helpers.ts';
import {
  cleanup,
  getScope,
  publish,
  recordUse,
  reserve,
  selectEntries,
  unreserved,
} from '../src/database.ts';
import { Observations } from '../src/observations.ts';

// D1 bills the rows a statement reads and writes, and its Free plan allows 5 million rows read and
// 100,000 rows written a day. These tests fill a namespace and hold each operation to a number of
// rows that doesn't grow with what the namespace holds. SQLite plans a statement without
// statistics here, as on a deployment that never ran `ANALYZE`.

type Harness = Awaited<ReturnType<typeof harness>>;
const ENTRIES = 5000;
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

async function count(h: Harness, table: string): Promise<number> {
  return (await h.db.prepare(`SELECT count(*) AS n FROM ${table}`).first<{ n: number }>())!.n;
}

// One store of a key, as the Worker runs it: read the namespace, reserve, publish. `reserved` is
// what the Worker reserves for the store: the length of a request longer than `unreserved`. With
// 0 it is a shorter request, which has no upload. `blob` names the store's blob, and `blobSize` is
// the size of the bytes it sends for it.
// `value` is a value that the entry's row holds. Without it the value is an R2 object of 10 bytes,
// which the Worker wrote before.
async function store(
  h: Harness,
  key: string,
  reserved: number,
  blob: string | null = null,
  blobSize: number | null = null,
  value?: Uint8Array,
): Promise<Observations> {
  const stats = new Observations();
  const scope = await getScope(h.db, 'test', stats);
  const upload = reserved
    ? await reserve(h.db, scope, { exp }, reserved, stats)
    : unreserved(scope, { exp });
  await publish(
    h.db,
    upload,
    { key: bytes(key), valueSize: value?.length ?? 10, value, blob, blobSize },
    stats,
  );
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

test('a store reads and writes a fixed number of rows in a namespace of thousands of entries', async () => {
  const h = await harness();
  try {
    await fill(h);
    // A small store has no upload. It writes three rows: the entry, the entry's row in the index
    // by use, and the namespace's counters.
    const small = await store(h, 'small', 0);
    within(small, 30, 3, 'a small store with room');
    // A store that reserves its length writes two more: its upload, when it reserves and when it
    // publishes. The reservation is charged to no counter.
    const reserving = await store(h, 'reserving', 100);
    within(reserving, 60, 5, 'a store that reserves, with room');
    assert.equal(reserving.d1_rows_written - small.d1_rows_written, 2);
    // A second entry for a key, which the per-key limit looks at.
    within(await store(h, 'small', 0), 30, 3, 'a small store for a key that holds an entry');
    within(await store(h, 'reserving', 100), 60, 5, 'a store that reserves, for such a key');
    assert.equal(await count(h, 'entries'), ENTRIES + 4);
    assert.equal(await count(h, 'uploads'), 0);
  } finally {
    await h.close();
  }
});

test('a store charges its entry and its blob in one written row', async () => {
  const h = await harness();
  try {
    await fill(h);
    const small = await store(h, 'small', 0);
    // New bytes for a new name: the entry's row in the index by blob, and the blob. The namespace's
    // counters take the entry and the blob in the one row that a store without a blob writes.
    const fresh = await store(h, 'fresh', 0, 'archive', 400);
    assert.equal(fresh.d1_rows_written, small.d1_rows_written + 2);
    within(fresh, 40, 5, 'a small store with a new blob');
    within(
      await store(h, 'reserved', 1000, 'other', 400),
      70,
      7,
      'a store that reserves, with a new blob',
    );
    // A store that names a blob the namespace holds, without bytes: the row in the index by blob.
    within(await store(h, 'shares', 0, 'archive'), 40, 4, 'a small store that shares a blob');
    // New bytes for a name the namespace holds: the blob's row moves to the new object, and the
    // old object waits in `garbage`. The counters take the difference in size in the same row.
    within(await store(h, 'again', 0, 'archive', 300), 40, 6, 'a small store that replaces a blob');
    assert.deepEqual(
      await h.db
        .prepare(
          `SELECT charged_bytes - ?1 AS bytes, entry_count - ?2 AS entries FROM scopes WHERE scope_id = 'test'`,
        )
        .bind(ENTRIES * 10, ENTRIES)
        .first(),
      { bytes: 5 * 10 + 300 + 400, entries: 5 },
    );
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
    // The entry that leaves takes six written rows with it, its blob's among them.
    within(await store(h, 'at-entry-limit', 100), 150, 11, 'a store at the entry limit');
    assert.equal(await count(h, 'entries'), ENTRIES);
    assert.equal(await count(h, 'blobs'), ENTRIES - 1);
    within(await store(h, 'small-at-entry-limit', 0), 150, 9, 'a small store at the entry limit');
    assert.equal(await count(h, 'entries'), ENTRIES);
    assert.equal(await count(h, 'blobs'), ENTRIES - 2);
    // At the byte limit: the reservation needs 50 bytes more than the namespace has left, and an
    // entry leaves before the store writes.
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
    // A small store's value is 5 bytes more than the namespace has left: an entry leaves after its
    // publication.
    await tighten(5);
    within(await store(h, 'small-at-byte-limit', 0), 400, 9, 'a small store at the byte limit');
    assert.equal(await count(h, 'entries'), ENTRIES);
    assert.equal(await count(h, 'uploads'), 0);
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

test('a value in its entry costs a store no row more, and the entry leaves for two written rows', async () => {
  const h = await harness();
  try {
    await fill(h);
    const value = new Uint8Array(4096).fill(7);
    const object = await store(h, 'object', 0);
    const row = await store(h, 'row', 0, null, null, value);
    assert.equal(row.d1_rows_written, object.d1_rows_written);
    within(row, 30, 3, 'a small store whose entry holds its value');
    within(
      await store(h, 'reserving-row', 100, null, null, value),
      60,
      5,
      'a store that reserves, whose entry holds its value',
    );
    assert.equal(await count(h, 'entries WHERE length(value) = 4096'), 2);

    // The entry and its namespace's counters. No object waits in `garbage`.
    const before = await usage(h);
    const dropped = await h.db
      .prepare(`DELETE FROM entries WHERE scope_id = 'test' AND key = CAST('row' AS BLOB)`)
      .run();
    assert.equal(dropped.meta.rows_written, 2);
    assert.ok(dropped.meta.rows_read <= 5, `${dropped.meta.rows_read} rows read`);
    assert.equal(await count(h, 'garbage'), 0);
    assert.deepEqual(await usage(h), { entries: before.entries - 1, bytes: before.bytes - 4096 });
    // An entry whose value is an object takes one row more, the object's in `garbage`.
    const other = await h.db
      .prepare(`DELETE FROM entries WHERE scope_id = 'test' AND key = CAST('object' AS BLOB)`)
      .run();
    assert.equal(other.meta.rows_written, 3);
    assert.equal(await count(h, 'garbage'), 1);

    // A store past its key's limit: three rows for the store and two for the entry it drops.
    await h.db.prepare(`UPDATE scopes SET entries_per_key = 1 WHERE scope_id = 'test'`).run();
    await store(h, 'k', 0, null, null, value);
    within(await store(h, 'k', 0, null, null, value), 40, 5, 'a store that drops such an entry');
    assert.equal(await count(h, 'garbage'), 1);

    // A fetch reads the value with the entry's row, as hex: no row more.
    const stats = new Observations();
    const { entries } = await selectEntries(
      h.db,
      'test',
      [bytes('k'), bytes('key-000001')],
      129,
      stats,
    );
    assert.deepEqual(
      entries.map((entry) => entry.value),
      ['07'.repeat(4096), null],
    );
    within(
      stats,
      2 + 2 * 2 + 2,
      0,
      'a fetch of an entry that holds its value and one that does not',
    );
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
      bytes(`key-${String(i + 1).padStart(6, '0')}`),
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
    await recordUse(
      h.db,
      'test',
      keys,
      entries.map((entry) => `${entry.key}:${entry.seq}`),
    );
    const fresh = await h.db
      .prepare(`SELECT count(*) AS n FROM entries WHERE used_at > unixepoch() - 60`)
      .first<{ n: number }>();
    assert.equal(fresh!.n, 64);
  } finally {
    await h.close();
  }
});

test("a fetch reads its keys in the request's order, stops after its limit of rows, and returns a key's newest entry first", async () => {
  const h = await harness();
  try {
    await fill(h);
    // Seven more entries for each of the first 64 keys, each with a value of 4 KiB in its row: 512
    // entries in all.
    await h.db
      .prepare(`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 64),
        m(j) AS (SELECT 2 UNION ALL SELECT j + 1 FROM m WHERE j < 8)
      INSERT INTO entries (scope_id, key, seq, value_object, value_size, blob, used_at, value)
      SELECT 'test', CAST(printf('key-%06d', i) AS BLOB), j, 'v2_/test/more-' || i || '-' || j || '/value', 4096, NULL, unixepoch() - i,
        randomblob(4096)
      FROM n, m`)
      .run();
    await recount(h.db);
    // The request names the keys in another order than the index holds them.
    const keys = Array.from({ length: 64 }, (_, i) =>
      bytes(`key-${String(64 - i).padStart(6, '0')}`),
    );
    // The entries of the first `count` keys of the request, a key's newest first.
    const named = (count: number) =>
      Array.from({ length: count }, (_, i) =>
        Array.from(
          { length: 8 },
          (_, j) =>
            `${Buffer.from(`key-${String(64 - i).padStart(6, '0')}`).toString('hex')}:${8 - j}`,
        ),
      ).flat();

    // Under a limit that doesn't bind, the statement reads one row for each entry its keys hold.
    const whole = new Observations();
    const all = await selectEntries(h.db, 'test', keys, 1000, whole);
    assert.equal(all.entries.length, 512);
    assert.equal(all.read, 64);
    // A statement that sorts in SQLite, or that joins the deployment last, reads a row more per
    // entry for each: 1,665 rows where this reads 642.
    within(whole, 64 * 2 + 512 + 8, 0, 'a statement that reads 64 keys of 8 entries each');
    // The 448 newer entries hold values of 4 KiB in their rows, which the statement returns as
    // hex.
    assert.equal(all.entries.filter((entry) => entry.value?.length === 2 * 4096).length, 448);
    assert.equal(all.entries.filter((entry) => entry.value === null).length, 64);
    assert.deepEqual(
      all.entries.map((entry) => `${entry.key}:${entry.seq}`),
      named(64),
    );

    // A fetch asks for 129 rows, one more than its answer holds. The statement reads the keys in
    // the request's order and stops there: 16 keys, and one row of the 17th, which it didn't
    // finish. It reads 164 rows where it read 642, and returns 1 MiB of hex text at most where
    // it returned 3.5 MiB.
    const stats = new Observations();
    const { entries, read } = await selectEntries(h.db, 'test', keys, 129, stats);
    assert.equal(entries.length, 129);
    assert.equal(read, 16);
    within(stats, 17 * 2 + 129 + 8, 0, 'a fetch of 64 keys that hold 8 entries each');
    assert.ok(
      entries.reduce((sum, entry) => sum + (entry.value?.length ?? 0), 0) <= 129 * 2 * 4096,
    );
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
