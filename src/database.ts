import { hex } from './cbor.ts';
import { HttpError, tooLarge, unavailable } from './errors.ts';
import {
  GARBAGE_BATCH,
  GRACE_SECONDS,
  LEASE_SECONDS,
  NEAR_LIMIT_SECONDS,
  OBJECT_AGE_MARGIN_SECONDS,
  OBJECT_AGE_SECONDS,
  USE_SECONDS,
} from './limits.ts';
import { measured, Observations } from './observations.ts';

export interface Scope {
  scope_id: string;
  endpoint: string;
  repository_id: string;
  repository_owner_id: string;
  policy_version: number;
  writes_enabled: number;
  // 1 when `pull_request` runs may also store.
  pull_requests: number;
}
// A store in flight, with the R2 objects it may write.
export interface Upload {
  upload_id: string;
  scope_id: string;
  value_object: string;
  blob_object: string;
  // Set for a store that reserves nothing. It has no row in `uploads`, and publishes under the
  // policy it read and the token it carries.
  unreserved?: { policy_version: number; token_exp: number };
}
// An entry of a fetch response.
export interface Entry {
  // The entry's key, in lowercase hex.
  key: string;
  seq: number;
  value_object: string;
  value_size: number;
  // The value in hex, when the entry's row holds it. Null when the R2 object `value_object` does.
  value: string | null;
  blob: string | null;
  // 1 when the entry's recorded use is old enough to record this one: see `recordUse`.
  stale: number;
  entries_per_key: number;
}
// What a namespace and its deployment hold, against their limits. The bytes are what the counters
// hold, entries' values and blobs, and what uploads in flight reserve.
interface Usage {
  policy_version: number;
  writes: number;
  entry_count: number;
  entry_limit: number;
  charged_bytes: number;
  byte_limit: number;
  deployment_entries: number;
  deployment_entry_limit: number;
  deployment_bytes: number;
  deployment_byte_limit: number;
  // The bytes that uploads in flight reserve, which no dropped entry frees.
  upload_bytes: number;
  deployment_upload_bytes: number;
  // 1 when the namespace holds the blob the statement names.
  blob_held: number;
  // 1 when the deployment is within a fifth of a limit and its recorded time is an hour old.
  near_limit_due: number;
}

// Objects of this version live under a prefix that no namespace's name can equal, apart from the
// objects of earlier versions, which the bucket's lifecycle rules delete by namespace prefix.
const OBJECT_PREFIX = 'v2_/';
// The least recently used entries a round looks at when a store needs bytes: the first round reads
// a few, each of the next four reads four times as many, and every later round reads the last
// size. A round that drops entries by count reads as many as it drops. Each entry a round looks at
// costs 7 rows read, and up to 11 when it is the last of the round to name its blob.
const EVICTION_SCAN = [16, 64, 256, 1024, 4096];
// How many rounds drop entries for a store: before it reserves, and after it published.
// - Ten rounds before a reservation look at 25,936 entries in all, more than the 20,000 that a
//   namespace or the deployment holds by default. A store that needs more gets `503 (capacity)`.
// - The rounds after a publication are best effort: the next store continues where they stopped.
// D1 Free allows 50 queries an invocation, and a batch counts as one query. A store runs 47 at
// most: 1 reads the namespace, 11 try to reserve, 10 rounds between them take 2 each (the fullest
// namespace and the drop), 1 records a multipart upload, 1 publishes, 1 records that the
// deployment is near a limit, and 4 rounds after it take 3 each (the fullest namespace, the drop
// and the usage).
const RESERVE_ROUNDS = 10;
const PUBLISH_ROUNDS = 4;
// How long an entry of namespace `s` exists after its recorded use: `keptSeconds` in SQL. The
// half retention on top covers the uses that `USE_AFTER` leaves unrecorded.
const KEPT = `(s.retention_seconds + s.retention_seconds / 2)`;
// What `e` must be to exist for readers: its recorded use is younger than `KEPT`, and the
// namespace wasn't purged since. A row that fails this is gone, whether or not cleanup removed it.
const LIVE = `e.used_at > max(unixepoch() - ${KEPT}, s.purged_at)`;
// How old the recorded use of an entry of namespace `s` is when a fetch records a new one. `?2` is
// `USE_SECONDS`, and `d` is the deployment.
// - A namespace with room records a use after half its retention. Nothing drops its entries by
//   their order, so the recorded time only has to keep an entry from expiring: 0.57 written rows
//   per entry and day at a retention of 7 days, where a use a day costs 2.
// - Within a fifth of an entry or byte limit, a day, or a seventh of a shorter retention. A full
//   namespace drops its least recently used entries by these times, and the fifth gives it the
//   time to bring them up to date before it is full.
// - A fetch reads the namespace's row, which says how full the namespace is. How full the
//   deployment is takes a row per namespace, so a fetch reads `near_limit_at` instead: the time
//   that `publish` records when the deployment is within a fifth of a limit. A full deployment
//   drops the entries of the namespace that holds the most, so every namespace keeps its times up
//   to date for a retention after that time, and for a day at least.
const USE_AFTER = `CASE WHEN s.entry_count * 5 >= s.entry_limit * 4
    OR s.charged_bytes * 5 >= s.byte_limit * 4
    OR d.near_limit_at > unixepoch() - max(s.retention_seconds, ?2)
  THEN min(?2, s.retention_seconds / 7) ELSE s.retention_seconds / 2 END`;
// The time a store records for what it adds. A store in the second of a purge, or under a clock
// that stepped back, still adds something that readers can see.
const NOW = `max(unixepoch(), s.purged_at + 1)`;
// A cleanup statement names at most this many entries, at three bound parameters each. D1 takes
// 100 parameters a statement.
const CLEANUP_ROWS = 32;

// Preserve empty and non-UTF-8 keys as BLOBs, without text or hash conversions.
export function binary(bytes: Uint8Array): ArrayBuffer {
  return bytes.slice().buffer;
}

const placeholders = (count: number, first: number) =>
  Array.from({ length: count }, (_, i) => `?${first + i}`).join(', ');

export async function getScope(db: D1Database, id: string, stats?: Observations): Promise<Scope> {
  let scope: Scope | null;
  try {
    const { results } = await measured(
      db
        .prepare(`SELECT s.*, (s.writes_enabled AND d.writes_enabled) AS writes_enabled
      FROM scopes s, deployment d WHERE s.scope_id = ? AND s.enabled = 1 AND d.enabled = 1`)
        .bind(id)
        .all<Scope>(),
      stats,
    );
    scope = results[0] ?? null;
  } catch {
    unavailable();
  }
  if (!scope) throw new HttpError(404, 'unknown_scope');
  return scope;
}

// The live entries of `keys`: the keys in the request's order, newest first within a key. One
// statement reads them in one SQLite snapshot. An entry past its retention or stored before a
// purge is gone, whether or not cleanup removed its row.
// The statement returns at most `limit` rows, and `read` says how many of `keys` it read in full.
// A fetch passes one row more than its answer holds, so the statement stops where the answer
// would: without the limit a fetch of 64 keys of 8 entries reads 642 rows and returns the values
// of 512 entries, 4 MiB of hex text when rows hold them, to answer 128.
// - When the statement stopped at its limit, the key of its last row may hold more rows. `read`
//   leaves that key out, unless it is the only key with rows: a fetch answers its first key with
//   entries whatever that key holds.
// - The rows come in the request's order because `CROSS JOIN` keeps the list of keys as the outer
//   loop. A plan that returned them in another order would stop on the wrong key, so a limited
//   result whose rows are out of order is a fault.
// The statement reads one row per entry it returns, two per key that holds any, and one per key
// that holds none:
// - `deployment` comes first in the join. Joined last, SQLite scans it once for every entry.
// - `+used_at` keeps SQLite on the primary key. With the bare column it walks the namespace's whole
//   index by use.
// - A key's entries are sorted here. `ORDER BY` costs a temporary index, one more row read per
//   entry, and reads every row before the limit applies.
// - One key is compared directly. A list of one key costs a row more.
// - A value that its row holds comes back as hex text. D1 answers a BLOB as an array of numbers,
//   which takes eleven times as long to parse: 14 ms against 1.3 ms for 512 values of 4 KiB.
//   `hex` of null is an empty string, like `hex` of an empty value, so the statement tells them
//   apart.
export async function selectEntries(
  db: D1Database,
  scope: string,
  keys: Uint8Array[],
  limit: number,
  stats?: Observations,
): Promise<{ entries: Entry[]; read: number }> {
  const one = keys.length === 1;
  const list = keys.map((_, i) => `(${i}, ?${i + 4})`).join(', ');
  let rows: (Omit<Entry, 'key'> & { position: number })[];
  try {
    const { results } = await measured(
      db
        .prepare(`${one ? '' : `WITH k(position, key) AS (VALUES ${list})`}
      SELECT ${one ? '0' : 'k.position'} AS position, e.seq, e.value_object, e.value_size, e.blob,
        CASE WHEN e.value IS NOT NULL THEN hex(e.value) END AS value,
        (e.used_at <= unixepoch() - ${USE_AFTER}) AS stale, s.entries_per_key
      FROM deployment d CROSS JOIN scopes s ${one ? '' : 'CROSS JOIN k'} CROSS JOIN entries e
      WHERE s.scope_id = ?1 AND e.scope_id = s.scope_id AND e.key = ${one ? '?4' : 'k.key'}
        AND s.enabled = 1 AND d.enabled = 1
        AND +e.used_at > max(unixepoch() - ${KEPT}, s.purged_at)
      LIMIT ?3`)
        .bind(scope, USE_SECONDS, limit, ...keys.map(binary))
        .all<(typeof rows)[number]>(),
      stats,
    );
    rows = results;
  } catch {
    unavailable();
  }
  let read = keys.length;
  if (rows.length >= limit && rows.length) {
    if (rows.some((row, i) => i > 0 && row.position < rows[i - 1]!.position)) unavailable();
    const last = rows[rows.length - 1]!.position;
    read = rows[0]!.position === last ? last + 1 : last;
  }
  const names = keys.map(hex);
  return {
    entries: rows
      .sort((a, b) => a.position - b.position || b.seq - a.seq)
      .map(({ position, ...entry }) => ({ ...entry, key: names[position]! })),
    read,
  };
}

// Record that a fetch returned `entries`, which name each entry as its `Entry.key`, a colon and
// its `seq`. `keys` are their keys.
// - Only an entry whose recorded use is `USE_AFTER` old is written: half a retention in a
//   namespace with room, a day near a limit. Two fetches that return one entry write it once.
// - An entry of the same key that the fetch didn't return keeps its time. So does an entry that
//   expired or was purged since the fetch read it, and every entry of a namespace that was disabled
//   since: a late write must not bring them back.
export async function recordUse(
  db: D1Database,
  scope: string,
  keys: Uint8Array[],
  entries: string[],
): Promise<void> {
  await db
    .prepare(`UPDATE entries AS e SET used_at = unixepoch()
    WHERE scope_id = ?1 AND key IN (${placeholders(keys.length, 4)})
      AND lower(hex(key)) || ':' || seq IN (SELECT value FROM json_each(?3))
      AND EXISTS (SELECT 1 FROM scopes s, deployment d
        WHERE s.scope_id = ?1 AND s.enabled = 1 AND d.enabled = 1 AND ${LIVE}
          AND e.used_at <= unixepoch() - ${USE_AFTER})`)
    .bind(scope, USE_SECONDS, JSON.stringify(entries), ...keys.map(binary))
    .run();
}

// Remove the row of a blob whose object R2 no longer holds: R2 deletes objects by age. No store
// can share the blob then, and the next store that carries its bytes writes it again. The row may
// name newer bytes by now, which stay.
// - No trigger uncharges a blob whose row a statement deletes: the first statement does, and
//   writes no row when the name holds other bytes. Entries still name the blob, so no
//   `release_entry` runs for it.
export async function dropBlob(
  db: D1Database,
  scope: string,
  name: string,
  object: string,
): Promise<void> {
  const blob = `b.scope_id = ?1 AND b.name = ?2 AND b.object = ?3`;
  await db.batch([
    db
      .prepare(`UPDATE scopes SET charged_bytes = charged_bytes - b.size FROM blobs b
        WHERE scopes.scope_id = ?1 AND ${blob}`)
      .bind(scope, name, object),
    db.prepare(`DELETE FROM blobs AS b WHERE ${blob}`).bind(scope, name, object),
  ]);
}

// Drop the entries of `keys` whose value objects are `objects`: the ones a fetch found no object
// for. The `release_entry` trigger settles the namespace's count and the entries' blobs.
export async function dropEntries(
  db: D1Database,
  scope: string,
  keys: Uint8Array[],
  objects: string[],
): Promise<void> {
  await db
    .prepare(`DELETE FROM entries WHERE scope_id = ?1 AND key IN (${placeholders(keys.length, 3)})
      AND value_object IN (SELECT value FROM json_each(?2))`)
    .bind(scope, JSON.stringify(objects), ...keys.map(binary))
    .run();
}

export async function selectBlob(
  db: D1Database,
  scope: string,
  name: string,
  stats?: Observations,
): Promise<{ object: string; size: number } | null> {
  try {
    const { results } = await measured(
      db
        .prepare(`SELECT b.object, b.size FROM blobs b JOIN scopes s ON s.scope_id = b.scope_id CROSS JOIN deployment d
      WHERE b.scope_id = ? AND b.name = ? AND s.enabled = 1 AND d.enabled = 1
        AND b.stored_at > s.purged_at`)
        .bind(scope, name)
        .all<{ object: string; size: number }>(),
      stats,
    );
    return results[0] ?? null;
  } catch {
    unavailable();
  }
}

// A blob `b` of namespace `s` that a store may name without sending its bytes: one that readers
// can see, and that R2 keeps for two more days at least. R2 deletes an object at `objectAge`, and
// an older blob gets its bytes again from the next store that carries them.
const SHAREABLE = `b.stored_at > max(s.purged_at,
  unixepoch() - max(${OBJECT_AGE_SECONDS - OBJECT_AGE_MARGIN_SECONDS}, ${KEPT}))`;
// 1 when namespace `s` holds a blob named `?2` that a store may share.
const HELD = `EXISTS (SELECT 1 FROM blobs b
  WHERE b.scope_id = s.scope_id AND b.name = ?2 AND ${SHAREABLE})`;
const USAGE = `SELECT s.policy_version,
    (s.enabled AND s.writes_enabled AND d.enabled AND d.writes_enabled) AS writes,
    s.entry_count, s.entry_limit, s.charged_bytes + u.own AS charged_bytes, s.byte_limit,
    t.entries AS deployment_entries, d.entry_limit AS deployment_entry_limit,
    t.bytes + u.every AS deployment_bytes, d.byte_limit AS deployment_byte_limit,
    u.own AS upload_bytes, u.every AS deployment_upload_bytes,
    ${HELD} AS blob_held,
    (d.near_limit_at <= unixepoch() - ${NEAR_LIMIT_SECONDS}
      AND (t.entries * 5 >= d.entry_limit * 4 OR t.bytes * 5 >= d.byte_limit * 4)) AS near_limit_due
  FROM scopes s, deployment d,
    (SELECT sum(entry_count) AS entries, sum(charged_bytes) AS bytes FROM scopes) t,
    (SELECT coalesce(sum(CASE WHEN scope_id = ?1 THEN charged_bytes END), 0) AS own,
      coalesce(sum(charged_bytes), 0) AS every FROM uploads) u
  WHERE s.scope_id = ?1`;

// What must leave for `scope` to hold `bytes` more: how many bytes, how many entries, and whose.
// Null when everything fits. A namespace past its own limits drops its own entries. When the
// deployment as a whole is full, `scope` is null: the namespace that holds the most gives up its
// least recently used entries.
interface Room {
  scope: string | null;
  bytes: number;
  entries: number;
}
// An entry that eviction leaves alone.
interface Kept {
  scope: string;
  key: Uint8Array;
  seq: number;
}
function overflow(scope: string, usage: Usage, bytes: number): Room | null {
  const count = usage.entry_count - usage.entry_limit;
  const size = usage.charged_bytes + bytes - usage.byte_limit;
  if (count > 0 || size > 0)
    return { scope, bytes: Math.max(size, 0), entries: Math.max(count, 0) };
  const allSize = usage.deployment_bytes + bytes - usage.deployment_byte_limit;
  if (allSize > 0) return { scope: null, bytes: allSize, entries: 0 };
  const allCount = usage.deployment_entries - usage.deployment_entry_limit;
  if (allCount > 0) return { scope: null, bytes: 0, entries: allCount };
  return null;
}

// The namespace that holds the most: bytes in entries and blobs, or entries. Uploads in flight
// are in no counter, and dropping entries frees none of their bytes. Null when no namespace holds
// an entry.
async function fullest(
  db: D1Database,
  bytes: boolean,
  stats?: Observations,
): Promise<string | null> {
  const order = bytes ? `s.charged_bytes` : `s.entry_count`;
  const { results } = await measured(
    db
      .prepare(
        `SELECT s.scope_id FROM scopes s WHERE s.entry_count > 0 ORDER BY ${order} DESC LIMIT 1`,
      )
      .all<{ scope_id: string }>(),
    stats,
  );
  return results[0]?.scope_id ?? null;
}

// Make the room that `room` asks for, in round `round` of a store's attempts. Returns how many
// entries it dropped.
async function makeRoom(
  db: D1Database,
  room: Room,
  round: number,
  stats?: Observations,
  keep?: Kept,
): Promise<number> {
  const scope = room.scope ?? (await fullest(db, room.bytes > 0, stats));
  return scope ? evict(db, scope, room.bytes, room.entries, round, stats, keep) : 0;
}

// Drop the least recently used entries of `scope`: enough to free `bytes`, and `entries` of them at
// least. Returns how many it dropped. The `release_entry` trigger queues each value object for
// deletion and drops a blob with the last entry that names it.
// - The statement reads the first rows of the namespace's index by use, as many as `entries` and
//   as `round` allows for bytes, so its cost follows what it reads and never what the namespace
//   holds. `+used_at` keeps the outer ordering from picking another plan.
// - An entry frees its value. It frees its blob too when no entry of the namespace that names the
//   blob comes after it by use: the `release_entry` trigger deletes the blob's row with that
//   entry, so the blob's bytes count once, and only for a drop that reaches it. Results copied
//   across branches share a blob. A blob counted for each of them would end every round after one
//   entry that frees its value alone, and the last round would refuse the store.
// - `back` is 1 for the last entry of the round to name its blob, and only that entry looks for a
//   later one. The search walks the blob's entries in `entries_blob` up to the first one that
//   comes later: at most the blob's entries in the round and one more, whatever the namespace
//   holds. Run for every entry, the searches would read the square of the round's size when its
//   entries name one blob and their keys sort by age: 8.4 million rows for 4,096 entries.
// - `keep` is the entry a store just added. Stores within one second record the same time, so the
//   order alone could pick the new entry before an older one. It stays out of the round and still
//   names its blob, so the search takes it for a later entry.
// - `count` and `sum` share one frame, so SQLite computes both in one pass over the round. Beside
//   `row_number()`, whose frame differs, the sum takes a pass of its own: 2 rows read per entry.
// - The rows read may free too little, so a round can free less than `bytes`: the caller checks
//   and runs another, which reads more.
async function evict(
  db: D1Database,
  scope: string,
  bytes: number,
  entries: number,
  round: number,
  stats?: Observations,
  keep?: Kept,
): Promise<number> {
  const scan = Math.max(
    Math.min(entries, EVICTION_SCAN.at(-1)!),
    bytes > 0 ? EVICTION_SCAN[Math.min(round, EVICTION_SCAN.length - 1)]! : 0,
  );
  const { results } = await measured(
    db
      .prepare(`DELETE FROM entries WHERE scope_id = ?1 AND (key, seq) IN (
      SELECT key, seq FROM (
        SELECT key, seq, count(*) OVER lru AS earlier, coalesce(sum(frees) OVER lru, 0) AS freed
        FROM (
          SELECT key, seq, used_at, value_size + CASE WHEN blob IS NOT NULL AND back = 1
            THEN coalesce((
              SELECT b.size FROM blobs b
              WHERE b.scope_id = ?1 AND b.name = w.blob AND NOT EXISTS (
                SELECT 1 FROM entries x INDEXED BY entries_blob
                WHERE x.scope_id = ?1 AND x.blob = w.blob
                  AND ((x.used_at, x.key, x.seq) > (w.used_at, w.key, w.seq)
                    OR (x.scope_id IS ?5 AND x.key IS ?6 AND x.seq IS ?7)))), 0)
            ELSE 0 END AS frees
          FROM (
            SELECT key, seq, used_at, value_size, blob,
              row_number() OVER (PARTITION BY blob ORDER BY used_at DESC, key DESC, seq DESC) AS back
            FROM (
              SELECT e.key, e.seq, e.used_at, e.value_size, e.blob FROM entries e
              WHERE e.scope_id = ?1 AND NOT (e.scope_id IS ?5 AND e.key IS ?6 AND e.seq IS ?7)
              ORDER BY e.used_at, e.key, e.seq LIMIT ?4)) w)
        WINDOW lru AS (ORDER BY +used_at, key, seq ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING))
      WHERE freed < ?2 OR earlier < ?3) RETURNING seq`)
      .bind(
        scope,
        bytes,
        entries,
        scan,
        keep?.scope ?? null,
        keep ? binary(keep.key) : null,
        keep?.seq ?? null,
      )
      .all(),
    stats,
  );
  return results.length;
}

// The objects of a new store, under an ID of its own.
function objects(scope: string): Upload {
  const id = crypto.randomUUID();
  return {
    upload_id: id,
    scope_id: scope,
    value_object: `${OBJECT_PREFIX}${scope}/${id}/value`,
    blob_object: `${OBJECT_PREFIX}${scope}/${id}/blob`,
  };
}

// A store that reserves nothing: one whose request is at most `unreserved` bytes long. It writes no
// row before it publishes, which saves the two rows that an `uploads` row costs and one round trip.
// - Nothing records its objects until its entry exists. The store deletes them itself when it
//   knows that it didn't publish, once its writes to R2 have settled. When it can't know, when
//   the delete fails, or when the Worker stops between the object and the delete, they stay until
//   the bucket's lifecycle rule deletes them by age: at most `unreserved` bytes, which no limit
//   counts meanwhile.
// - Its bytes count once it has published, and the eviction after publication makes the namespace
//   fit again.
export function unreserved(scope: Scope, writer: { exp: number }): Upload {
  return {
    ...objects(scope.scope_id),
    unreserved: { policy_version: scope.policy_version, token_exp: writer.exp },
  };
}

// Reserve `bytes` for a store, the length of its request. No store is refused for volume: when the
// namespace or the deployment is full, the least recently used entries go to make room. A store
// can still fail here when it alone is larger than a limit, or when uploads in flight hold the
// room it needs: dropping entries wouldn't help then, so none is dropped.
// - No counter holds a reservation. The statement sums the rows of `uploads`, a store in flight
//   each, and adds them to the namespace's counter and to the deployment's. A charge in the
//   counter would be two written rows per store, one to add it and one to take it back.
// - `shares` is the blob a store names without sending bytes, when the caller knows it. A
//   namespace that holds no such blob answers `404` here, before the store reserves or writes
//   anything.
export async function reserve(
  db: D1Database,
  scope: Scope,
  writer: { exp: number },
  bytes: number,
  stats?: Observations,
  shares: string | null = null,
): Promise<Upload> {
  const upload = objects(scope.scope_id);
  const id = upload.upload_id;
  for (let round = 0; ; round++) {
    let room: Room | null;
    try {
      const [inserted, read] = await measured(
        db.batch([
          db
            .prepare(`INSERT INTO uploads (upload_id, scope_id, policy_version, token_exp, lease_until, value_object, blob_object, charged_bytes)
          SELECT ?1, s.scope_id, s.policy_version, ?3, unixepoch() + ?4, ?5, ?6, ?7 FROM scopes s, deployment d,
            (SELECT coalesce(sum(CASE WHEN scope_id = ?2 THEN charged_bytes END), 0) AS own,
              coalesce(sum(charged_bytes), 0) AS every FROM uploads) u
          WHERE s.scope_id = ?2 AND s.policy_version = ?8 AND ?3 > unixepoch()
            AND s.enabled = 1 AND s.writes_enabled = 1 AND d.enabled = 1 AND d.writes_enabled = 1
            AND s.charged_bytes + u.own + ?7 <= s.byte_limit
            AND (SELECT sum(charged_bytes) FROM scopes) + u.every + ?7 <= d.byte_limit
            AND (?9 IS NULL OR EXISTS (SELECT 1 FROM blobs b
              WHERE b.scope_id = s.scope_id AND b.name = ?9 AND ${SHAREABLE}))
          RETURNING upload_id`)
            .bind(
              id,
              scope.scope_id,
              writer.exp,
              LEASE_SECONDS,
              upload.value_object,
              upload.blob_object,
              bytes,
              scope.policy_version,
              shares,
            ),
          db.prepare(USAGE).bind(scope.scope_id, shares),
        ]),
        stats,
      );
      if (inserted!.results.length === 1) return upload;
      const usage = read!.results[0] as Usage | undefined;
      // The policy changed after the request read it, or the token expired meanwhile.
      if (!usage || !usage.writes || usage.policy_version !== scope.policy_version) unavailable();
      if (shares !== null && !usage.blob_held) throw new HttpError(404, 'blob_missing');
      if (bytes > usage.byte_limit || bytes > usage.deployment_byte_limit) tooLarge();
      // Uploads in flight keep their bytes whatever is dropped. When they leave too little room in
      // the namespace or in the deployment, no entry is dropped for a store that fails anyway.
      if (
        usage.upload_bytes + bytes > usage.byte_limit ||
        usage.deployment_upload_bytes + bytes > usage.deployment_byte_limit
      )
        throw new HttpError(503, 'capacity');
      room = overflow(scope.scope_id, usage, bytes);
      if (!room) unavailable();
      if (round === RESERVE_ROUNDS || !(await makeRoom(db, room, round, stats)))
        throw new HttpError(503, 'capacity');
    } catch (error) {
      if (error instanceof HttpError) throw error;
      unavailable();
    }
  }
}

export async function recordMultipart(
  db: D1Database,
  upload: Upload,
  multipartId: string,
  stats?: Observations,
): Promise<void> {
  const result = await measured(
    db
      .prepare(
        `UPDATE uploads SET multipart_id = ? WHERE upload_id = ? AND lease_until > unixepoch()`,
      )
      .bind(multipartId, upload.upload_id)
      .run(),
    stats,
  );
  if (result.meta.changes !== 1) unavailable();
}

// Add the upload's entry to its key, in one transaction. The first statement inserts the entry if
// the upload may still publish: its lease and token are valid, and the policy is the one it
// reserved under. Every later statement acts only if that entry exists, so a guard that fails
// changes nothing. No statement marks the upload first: that would be a written row per store.
// - The second statement charges the namespace's counters for what the store adds: the entry, its
//   value, and the bytes it sent for its blob, less the bytes that the name held before. One
//   written row for all of it: a trigger on each insert would write the counters once for the
//   entry and once for the blob. It runs before the blob's row changes, so it still reads the old
//   size.
// - `blobSize` is the size of the bytes the store sent for `blob`. They take the name, and the
//   `replace_blob` trigger queues the object the name held before.
// - Without bytes, the entry names a blob the namespace holds. The check and the entry share the
//   transaction, so a blob that is leaving gains no entry.
// - The key keeps the new entry, which holds its highest `seq`, and the most recently used of its
//   others, `entries_per_key` in all. The new entry stays whatever the others' recorded times are:
//   a clock that stepped back would otherwise rank it last.
//   `+used_at` makes SQLite find the key's rows by the primary key: ordered by the bare column, it
//   walks the namespace's whole index by use to find one key.
// - An upload that reserved nothing has no row. Its guard is the policy version and the token's
//   expiry that it carries, and the batch has no row to delete.
// - `value` is the value itself when the entry's row holds it: the store wrote no object for it
//   then, and `value_object` only names the entry.
// Afterwards the namespace's least recently used entries go until it fits its limits again.
export async function publish(
  db: D1Database,
  upload: Upload,
  entry: {
    key: Uint8Array;
    valueSize: number;
    value?: Uint8Array | null;
    blob: string | null;
    blobSize: number | null;
  },
  stats?: Observations,
): Promise<void> {
  const key = binary(entry.key);
  const value = entry.value ? binary(entry.value) : null;
  const direct = upload.unreserved;
  // 1 when this publication added its entry: the key's newest entry holds the upload's value
  // object. The first statement gave the entry the key's highest `seq`, so the test reads one
  // entry however many the key holds.
  const published = direct
    ? `(SELECT e.value_object FROM entries e WHERE e.scope_id = ?1 AND e.key = ?2
      ORDER BY e.seq DESC LIMIT 1) = ?3`
    : `EXISTS (SELECT 1 FROM uploads own WHERE own.upload_id = ?1 AND own.value_object = (
      SELECT e.value_object FROM entries e WHERE e.scope_id = own.scope_id AND e.key = ?2
      ORDER BY e.seq DESC LIMIT 1))`;
  // Charge the namespace `scope`, a parameter, for the entry and for the blob's bytes. Parameters
  // 4 to 6 are the value's size, the blob's name and the size of the bytes sent for it.
  const charge = (scope: string) => `UPDATE scopes SET entry_count = entry_count + 1,
        charged_bytes = charged_bytes + ?4 + CASE WHEN ?6 IS NULL THEN 0 ELSE ?6 - coalesce((
          SELECT b.size FROM blobs b WHERE b.scope_id = scopes.scope_id AND b.name = ?5), 0) END
      WHERE scope_id = ${scope} AND ${published}`;
  // The entries of the key past its limit, with the namespace as parameter `scope`.
  const extra = (scope: string) => `seq IN (
        SELECT seq FROM entries WHERE scope_id = ${scope} AND key = ?2
          AND seq < (SELECT max(seq) FROM entries WHERE scope_id = ${scope} AND key = ?2)
        ORDER BY +used_at DESC, seq DESC
        LIMIT -1 OFFSET (SELECT entries_per_key - 1 FROM scopes WHERE scope_id = ${scope}))`;
  const statements = direct
    ? [
        db
          .prepare(`INSERT INTO entries (scope_id, key, seq, value_object, value_size, blob, used_at, value)
      SELECT s.scope_id, ?2,
        (SELECT coalesce(max(seq), 0) + 1 FROM entries e WHERE e.scope_id = s.scope_id AND e.key = ?2),
        ?6, ?3, ?4, ${NOW}, ?9
      FROM deployment d CROSS JOIN scopes s
      WHERE s.scope_id = ?1 AND s.policy_version = ?7 AND ?8 > unixepoch()
        AND s.enabled = 1 AND s.writes_enabled = 1 AND d.enabled = 1 AND d.writes_enabled = 1
        AND (?4 IS NULL OR ?5 IS NOT NULL OR EXISTS (
          SELECT 1 FROM blobs b
          WHERE b.scope_id = s.scope_id AND b.name = ?4 AND ${SHAREABLE}))
      RETURNING seq`)
          .bind(
            upload.scope_id,
            key,
            entry.valueSize,
            entry.blob,
            entry.blobSize,
            upload.value_object,
            direct.policy_version,
            direct.token_exp,
            value,
          ),
        db
          .prepare(charge('?1'))
          .bind(
            upload.scope_id,
            key,
            upload.value_object,
            entry.valueSize,
            entry.blob,
            entry.blobSize,
          ),
        ...(entry.blobSize === null
          ? []
          : [
              db
                .prepare(`INSERT INTO blobs (scope_id, name, object, size, stored_at)
        SELECT s.scope_id, ?4, ?5, ?6, ${NOW}
        FROM scopes s WHERE s.scope_id = ?1 AND ${published}
        ON CONFLICT (scope_id, name) DO UPDATE
          SET object = excluded.object, size = excluded.size, stored_at = excluded.stored_at`)
                .bind(
                  upload.scope_id,
                  key,
                  upload.value_object,
                  entry.blob,
                  upload.blob_object,
                  entry.blobSize,
                ),
            ]),
        db
          .prepare(
            `DELETE FROM entries WHERE scope_id = ?1 AND key = ?2 AND ${published} AND ${extra('?1')}`,
          )
          .bind(upload.scope_id, key, upload.value_object),
        db.prepare(USAGE).bind(upload.scope_id, entry.blob),
      ]
    : [
        db
          .prepare(`INSERT INTO entries (scope_id, key, seq, value_object, value_size, blob, used_at, value)
      SELECT u.scope_id, ?2,
        (SELECT coalesce(max(seq), 0) + 1 FROM entries e WHERE e.scope_id = u.scope_id AND e.key = ?2),
        u.value_object, ?3, ?4, ${NOW}, ?6
      FROM uploads u JOIN scopes s ON s.scope_id = u.scope_id CROSS JOIN deployment d
      WHERE u.upload_id = ?1 AND u.lease_until > unixepoch() AND u.token_exp > unixepoch()
        AND s.policy_version = u.policy_version AND s.enabled = 1 AND s.writes_enabled = 1
        AND d.enabled = 1 AND d.writes_enabled = 1
        AND (?4 IS NULL OR ?5 IS NOT NULL OR EXISTS (
          SELECT 1 FROM blobs b
          WHERE b.scope_id = u.scope_id AND b.name = ?4 AND ${SHAREABLE}))
      RETURNING seq`)
          .bind(upload.upload_id, key, entry.valueSize, entry.blob, entry.blobSize, value),
        db
          .prepare(charge('?3'))
          .bind(
            upload.upload_id,
            key,
            upload.scope_id,
            entry.valueSize,
            entry.blob,
            entry.blobSize,
          ),
        ...(entry.blobSize === null
          ? []
          : [
              db
                .prepare(`INSERT INTO blobs (scope_id, name, object, size, stored_at)
        SELECT u.scope_id, ?3, u.blob_object, ?4, ${NOW}
        FROM uploads u JOIN scopes s ON s.scope_id = u.scope_id
        WHERE u.upload_id = ?1 AND ${published}
        ON CONFLICT (scope_id, name) DO UPDATE
          SET object = excluded.object, size = excluded.size, stored_at = excluded.stored_at`)
                .bind(upload.upload_id, key, entry.blob, entry.blobSize),
            ]),
        db
          .prepare(
            `DELETE FROM entries WHERE scope_id = ?3 AND key = ?2 AND ${published} AND ${extra('?3')}`,
          )
          .bind(upload.upload_id, key, upload.scope_id),
        db
          .prepare(`DELETE FROM uploads WHERE upload_id = ?1 AND EXISTS (SELECT 1 FROM entries e
        WHERE e.scope_id = uploads.scope_id AND e.key = ?2 AND e.value_object = uploads.value_object)`)
          .bind(upload.upload_id, key),
        db.prepare(USAGE).bind(upload.scope_id, entry.blob),
      ];
  let results: D1Result[];
  try {
    results = await measured(db.batch(statements), stats);
  } catch {
    unavailable();
  }
  let usage = results.at(-1)!.results[0] as Usage | undefined;
  if (results[0]!.results.length !== 1) {
    if (entry.blob !== null && entry.blobSize === null && usage && !usage.blob_held)
      throw new HttpError(404, 'blob_missing');
    throw new HttpError(503, 'publication_guard');
  }
  // The entry is stored. What follows is best effort: the next store tries again.
  // - The deployment is within a fifth of a limit, and the time it records is an hour old: fetches
  //   read the time to know how often to record a use (`USE_AFTER`). The batch read the
  //   deployment's usage, so only this store in an hour runs the statement. Two stores that read
  //   it together both run it, and the statement's own condition lets one write.
  // - Making room for the entry. The new entry stays whatever the others' recorded times are.
  const added = results[0]!.results[0] as { seq: number };
  const keep = { scope: upload.scope_id, key: entry.key, seq: added.seq };
  try {
    if (usage?.near_limit_due)
      await measured(
        db
          .prepare(
            `UPDATE deployment SET near_limit_at = unixepoch() WHERE near_limit_at <= unixepoch() - ?1`,
          )
          .bind(NEAR_LIMIT_SECONDS)
          .run(),
        stats,
      );
  } catch {
    console.warn(JSON.stringify({ operation: 'store', error: 'near_limit_failed' }));
  }
  try {
    for (let round = 0; usage && round < PUBLISH_ROUNDS; round++) {
      const room = overflow(upload.scope_id, usage, 0);
      if (!room || !(await makeRoom(db, room, round, stats, keep))) break;
      const read = await measured(
        db.prepare(USAGE).bind(upload.scope_id, null).all<Usage>(),
        stats,
      );
      usage = read.results[0];
    }
  } catch {
    console.warn(JSON.stringify({ operation: 'store', error: 'eviction_failed' }));
  }
}

export async function abandon(db: D1Database, id: string): Promise<void> {
  // The upload keeps its reservation during the grace period, for R2 operations that finish late.
  await db
    .prepare(`UPDATE uploads SET lease_until = min(lease_until, unixepoch()) WHERE upload_id = ?`)
    .bind(id)
    .run();
}

// R2 binding errors read "<operation>: <message> (<code>)". Code 10024 (NoSuchUpload) means the
// multipart upload no longer exists.
function uploadGone(error: unknown): boolean {
  return error instanceof Error && error.message.endsWith('(10024)');
}

// Cron's three jobs. Each is safe to repeat and to run twice at once: an R2 delete of an object
// that is gone succeeds, and every row is removed after its objects.
export async function cleanup(
  env: Pick<Env, 'INDEX' | 'ARTIFACTS' | 'GC_BATCH_SIZE'>,
  stats = new Observations(),
): Promise<void> {
  const limit = Number(env.GC_BATCH_SIZE);
  if (!Number.isInteger(limit) || limit < 1 || limit > 256)
    throw new Error('Invalid GC batch size');
  const summary = { operation: 'cleanup', expired: 0, uploads: 0, objects: 0 };
  const failed = (step: string) =>
    console.warn(JSON.stringify({ operation: 'cleanup', error: `${step}_failed` }));

  // Entries that have been gone for the grace period: no fetch returned them for their namespace's
  // retention, or a purge withdrew them. No fetch that selected one still reads its value, so the
  // run deletes the value objects first and the rows after, and no row passes through `garbage`:
  // an entry leaves for two written rows, its own and its namespace's count. An entry whose row
  // holds its value has no object to delete.
  // - A run that stops between the two steps leaves rows whose objects are gone. Readers don't see
  //   those rows, and the next run finds them again.
  // - The rows are deleted by their value objects too. A key's `seq` can come back after its
  //   newest entry left, and a row that took the place of a selected one keeps its object.
  // - The batch bounds the rows one run writes.
  // - The namespaces that have such entries share the batch in turns of one entry each, the least
  //   recently used of each first, and a namespace alone gets the whole batch. A batch filled
  //   from one namespace would leave the rows and objects of every other one in place for as long
  //   as the first has a backlog: four days after a purge of 20,000 entries, at 16 a run.
  // - Within a turn, the namespace whose entry was used the longest ago goes first. When more
  //   namespaces have a backlog than the batch holds, the ones a run serves move on to entries
  //   used later, so a namespace that waits comes first in a later run.
  // - Each turn finds a namespace's next entry by one seek in `entries_used`, past the entry of
  //   the turn before. The statement reads 4 rows for each entry it returns and 2 or 3 for each
  //   namespace, however long the backlogs are.
  try {
    const gone = await measured(
      env.INDEX.prepare(`WITH RECURSIVE turns(turn, scope_id, gone, used_at, key, seq, value_object, stored) AS (
        SELECT 1, s.scope_id, s.gone, e.used_at, e.key, e.seq, e.value_object, e.value IS NULL
        FROM (SELECT scope_id, max(unixepoch() - ?1 - (retention_seconds + retention_seconds / 2),
            CASE WHEN purged_at <= unixepoch() - ?1 THEN purged_at ELSE -1 END) AS gone
          FROM scopes) s
        CROSS JOIN entries e ON e.scope_id = s.scope_id AND (e.used_at, e.key, e.seq) = (
          SELECT c.used_at, c.key, c.seq FROM entries c INDEXED BY entries_used
          WHERE c.scope_id = s.scope_id AND c.used_at <= s.gone
          ORDER BY c.used_at, c.key, c.seq LIMIT 1)
        UNION ALL
        SELECT t.turn + 1, t.scope_id, t.gone, e.used_at, e.key, e.seq, e.value_object, e.value IS NULL
        FROM turns t
        CROSS JOIN entries e ON e.scope_id = t.scope_id AND (e.used_at, e.key, e.seq) = (
          SELECT c.used_at, c.key, c.seq FROM entries c INDEXED BY entries_used
          WHERE c.scope_id = t.scope_id AND c.used_at <= t.gone
            AND (c.used_at, c.key, c.seq) > (t.used_at, t.key, t.seq)
          ORDER BY c.used_at, c.key, c.seq LIMIT 1)
        ORDER BY 1, 4, 2 LIMIT ?2)
      SELECT scope_id, lower(hex(key)) AS key, seq, value_object, stored FROM turns`)
        .bind(GRACE_SECONDS, limit)
        .all<{
          scope_id: string;
          key: string;
          seq: number;
          value_object: string;
          // 1 when an R2 object holds the entry's value.
          stored: number;
        }>(),
      stats,
    );
    if (gone.results.length) {
      const stored = gone.results.filter((entry) => entry.stored);
      if (stored.length) await env.ARTIFACTS.delete(stored.map((entry) => entry.value_object));
      const statements = [env.INDEX.prepare(`UPDATE cleanup SET objects_deleted = 1`)];
      for (let first = 0; first < gone.results.length; first += CLEANUP_ROWS) {
        const rows = gone.results.slice(first, first + CLEANUP_ROWS);
        statements.push(
          env.INDEX.prepare(`DELETE FROM entries
          WHERE (scope_id, key, seq) IN (VALUES ${rows.map((_, i) => `(?${3 * i + 2}, ?${3 * i + 3}, ?${3 * i + 4})`).join(', ')})
            AND value_object IN (SELECT value FROM json_each(?1)) RETURNING seq`).bind(
            JSON.stringify(rows.map((entry) => entry.value_object)),
            ...rows.flatMap((entry) => [
              entry.scope_id,
              binary(Uint8Array.from(entry.key.match(/../g) ?? [], (byte) => parseInt(byte, 16))),
              entry.seq,
            ]),
          ),
        );
      }
      statements.push(env.INDEX.prepare(`UPDATE cleanup SET objects_deleted = 0`));
      const removed = await measured(env.INDEX.batch(statements), stats);
      summary.expired = removed.reduce((sum, result) => sum + result.results.length, 0);
    }
  } catch {
    failed('expiry');
  }

  // Stores that failed or stopped before publication. Each left up to two objects and a multipart
  // upload. A recorded multipart upload may already be complete, aborted, or gone: only an error
  // that confirms this lets deletion go on. Any other failure keeps the upload, its reservation and
  // its multipart ID for the next run.
  try {
    const abandoned = await measured(
      env.INDEX.prepare(`SELECT upload_id, value_object, blob_object, multipart_id FROM uploads
      WHERE lease_until <= unixepoch() - ?1 LIMIT ?2`)
        .bind(GRACE_SECONDS, limit)
        .all<Upload & { multipart_id: string | null }>(),
      stats,
    );
    const removable: Upload[] = [];
    for (const upload of abandoned.results) {
      try {
        if (upload.multipart_id)
          await env.ARTIFACTS.resumeMultipartUpload(upload.blob_object, upload.multipart_id)
            .abort()
            .catch((error: unknown) => {
              if (!uploadGone(error)) throw error;
            });
        removable.push(upload);
      } catch {
        failed('abort');
      }
    }
    if (removable.length) {
      await env.ARTIFACTS.delete(
        removable.flatMap((upload) => [upload.value_object, upload.blob_object]),
      );
      await measured(
        env.INDEX.prepare(`DELETE FROM uploads WHERE lease_until <= unixepoch() - ?1
        AND upload_id IN (SELECT value FROM json_each(?2))`)
          .bind(GRACE_SECONDS, JSON.stringify(removable.map((upload) => upload.upload_id)))
          .run(),
        stats,
      );
      summary.uploads = removable.length;
    }
  } catch {
    failed('uploads');
  }

  // Objects whose records are gone, past their grace period.
  try {
    const due = await measured(
      env.INDEX.prepare(
        `SELECT object FROM garbage WHERE delete_after <= unixepoch() ORDER BY delete_after LIMIT ?`,
      )
        .bind(GARBAGE_BATCH)
        .all<{ object: string }>(),
      stats,
    );
    if (due.results.length) {
      const objects = due.results.map((row) => row.object);
      await env.ARTIFACTS.delete(objects);
      await measured(
        env.INDEX.prepare(
          `DELETE FROM garbage WHERE delete_after <= unixepoch() AND object IN (SELECT value FROM json_each(?))`,
        )
          .bind(JSON.stringify(objects))
          .run(),
        stats,
      );
      summary.objects = objects.length;
    }
  } catch {
    failed('objects');
  }
  // The rows a run costs show in the logs, next to the requests' own.
  console.log(
    JSON.stringify({
      ...summary,
      d1_rows_read: stats.d1_rows_read,
      d1_rows_written: stats.d1_rows_written,
    }),
  );
}
