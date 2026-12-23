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
  // What the namespace's entries and blobs may hold in bytes, and the deployment's.
  byte_limit: number;
  deployment_byte_limit: number;
  // For the blob name that `getScope` was asked about.
  // - `blob_waiting` lists the uploads of that name whose bytes a store may take, newest first.
  //   An upload's row carries the name from its reservation on, so the list doesn't say whether
  //   R2 holds an upload's bytes yet: the store asks R2.
  // - `blob_held` is the length of the blob that the namespace holds under the name and that a
  //   store may name, or null when it holds none.
  blob_waiting: WaitingUpload[];
  blob_held: number | null;
}
// An upload of a blob that a store may take: its row, the length it reserved, and its object.
export interface WaitingUpload {
  upload_id: string;
  size: number;
  object: string;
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
  blob: string | null;
  // 1 when the entry's recorded use is old enough to record this one: see `recordUse`.
  stale: number;
  entries_per_key: number;
}
// What a namespace and its deployment hold, against their limits. The bytes are what the counters
// hold, entries' values and blobs. For a reservation they include what the rows of `uploads`
// reserve: see `usageOf`.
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
  // The bytes that the rows of `uploads` reserve, which no dropped entry frees. 0 after a
  // publication, which reads none of those rows.
  upload_bytes: number;
  deployment_upload_bytes: number;
  // The length of the blob that the statement names, waiting or held: see `SELECTED`. 0 when the
  // statement names none, and null when the namespace has no bytes for the name.
  blob_held: number | null;
  // 1 when the deployment is within a fifth of a limit and its recorded time is an hour old.
  near_limit_due: number;
}

// Objects of this version live under a prefix that no namespace's name can equal, apart from the
// objects of earlier versions, which the bucket's lifecycle rules delete by namespace prefix.
const OBJECT_PREFIX = 'v2_/';
// The least recently used entries a round looks at when a write needs bytes: the first round reads
// a few, each of the next four reads four times as many, and every later round reads the last
// size. A round that drops entries by count reads as many as it drops, and the last size at most.
// Each entry a round looks at costs 7 rows read, and up to 11 when it is the last of the round to
// name its blob. Each entry it drops costs 3 rows written, and 5 with its blob.
const EVICTION_SCAN = [16, 64, 256, 1024, 4096];
// How many rounds drop entries for a write: before it reserves, and after it published. A round is
// one statement that drops 4,096 entries at most. For a reservation that lacks room in its
// namespace and in the deployment it is two, one for each.
// - Ten rounds for a reservation look at 25,936 entries for its bytes, more than the 20,000 that a
//   namespace or the deployment holds by default. A write that still doesn't fit gets
//   `503 (capacity)`, and the next one goes on from there.
// - Each round drops from the write's own namespace, and in a full deployment from the one that
//   holds the most. After the deployment's byte limit was lowered far below what many namespaces
//   hold, a round can empty one of them and free too little, and a write gets `503 (capacity)`
//   after far fewer than 25,936 drops.
// - The rounds after a publication are best effort: the next store continues where they stopped.
//   They look at 1,360 entries for bytes, and at the ones over an entry limit: one for a store into
//   a full namespace. The first store after an entry limit was lowered drops 16,384 at most, which
//   writes 49,152 rows, or 81,920 with a blob each. D1 Free allows 100,000 a day. In a full
//   deployment they empty four namespaces at most, so a store of more bytes than those hold leaves
//   the deployment over its limit for the next one.
// D1 Free allows 50 queries an invocation, and a batch counts as one query. A store runs 22 at
// most: 1 reads the namespace, 11 try to reserve, ten of them with a round of eviction in their
// batch, 1 publishes, 1 records that the deployment is near a limit, and 4 rounds after it take 2
// each (the drop and the usage).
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

// SQL for the keys of a fetch, which it binds in hex from the parameter `first` on. SQLite compares
// their bytes, as it compares a key that `binary` bound. A fetch binds up to 64 keys, and as BLOBs
// they cost the Worker more CPU: D1's API copies a buffer into an array of numbers.
const placeholders = (count: number, first: number) =>
  Array.from({ length: count }, (_, i) => `unhex(?${first + i})`).join(', ');

// A namespace's row, for a write. `blob` is the name a store gives its entry's blob: the row then
// says whether the namespace has bytes for it, so a store that names a blob it lacks ends before
// it writes its value.
// - The uploads of the name come as one text, `id:size:seq` for each, so the query stays one
//   row. At most `WAITING_UPLOADS` of them: more than one upload of a name at a time takes two
//   clients that build the same output together.
export async function getScope(
  db: D1Database,
  id: string,
  stats?: Observations,
  blob: string | null = null,
): Promise<Scope> {
  let scope: Scope | null;
  try {
    const { results } = await measured(
      db
        .prepare(`SELECT s.*, (s.writes_enabled AND d.writes_enabled) AS writes_enabled,
        d.byte_limit AS deployment_byte_limit,
        ${
          // A request that names no blob reads no row of `uploads` or `blobs`.
          blob === null
            ? `NULL AS blob_waiting, NULL AS blob_held`
            : `(SELECT group_concat(w.upload_id || ':' || w.blob_size || ':' || w.seq)
          FROM (SELECT p.upload_id, p.blob_size, p.seq FROM uploads p
            WHERE ${waiting('p', 's', '?2')}
            ORDER BY p.seq DESC LIMIT ${WAITING_UPLOADS}) w) AS blob_waiting,
        (SELECT b.size FROM blobs b WHERE ${SHAREABLE_BLOB('?2')}) AS blob_held`
        }
      FROM scopes s, deployment d WHERE s.scope_id = ?1 AND s.enabled = 1 AND d.enabled = 1`)
        .bind(...(blob === null ? [id] : [id, blob]))
        .all<Omit<Scope, 'blob_waiting'> & { blob_waiting: string | null }>(),
      stats,
    );
    const row = results[0];
    scope = row ? { ...row, blob_waiting: waitingUploads(row.scope_id, row.blob_waiting) } : null;
  } catch {
    unavailable();
  }
  if (!scope) throw new HttpError(404, 'unknown_scope');
  return scope;
}

// The uploads that `getScope` read for a blob's name, newest first. SQLite doesn't promise the
// order in which `group_concat` joins its rows, so each row's `seq` comes with it and orders them
// here.
function waitingUploads(scope: string, listed: string | null): WaitingUpload[] {
  if (!listed) return [];
  return listed
    .split(',')
    .map((item) => {
      const [id, size, seq] = item.split(':') as [string, string, string];
      return { id, size: Number(size), seq: Number(seq) };
    })
    .sort((a, b) => b.seq - a.seq)
    .map(({ id, size }) => ({
      upload_id: id,
      size,
      object: uploadObjects(scope, id).blob_object,
    }));
}

// The live entries of `keys`: the keys in the request's order, newest first within a key. One
// statement reads them in one SQLite snapshot. An entry past its retention or stored before a
// purge is gone, whether or not cleanup removed its row. A key is in lowercase hex, as in `Entry`.
// The statement returns at most `limit` rows, and `read` says how many of `keys` it read in full.
// A fetch passes one row more than its answer holds, so the statement stops where the answer
// would: without the limit a fetch of 64 keys of 8 entries reads 642 rows to answer 128.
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
export async function selectEntries(
  db: D1Database,
  scope: string,
  keys: string[],
  limit: number,
  stats?: Observations,
): Promise<{ entries: Entry[]; read: number }> {
  const one = keys.length === 1;
  const list = keys.map((_, i) => `(${i}, unhex(?${i + 4}))`).join(', ');
  let rows: (Omit<Entry, 'key'> & { position: number })[];
  try {
    const { results } = await measured(
      db
        .prepare(`${one ? '' : `WITH k(position, key) AS (VALUES ${list})`}
      SELECT ${one ? '0' : 'k.position'} AS position, e.seq, e.value_object, e.value_size, e.blob,
        (e.used_at <= unixepoch() - ${USE_AFTER}) AS stale, s.entries_per_key
      FROM deployment d CROSS JOIN scopes s ${one ? '' : 'CROSS JOIN k'} CROSS JOIN entries e
      WHERE s.scope_id = ?1 AND e.scope_id = s.scope_id AND e.key = ${one ? 'unhex(?4)' : 'k.key'}
        AND s.enabled = 1 AND d.enabled = 1
        AND +e.used_at > max(unixepoch() - ${KEPT}, s.purged_at)
      LIMIT ?3`)
        .bind(scope, USE_SECONDS, limit, ...keys)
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
  return {
    entries: rows
      .sort((a, b) => a.position - b.position || b.seq - a.seq)
      .map(({ position, ...entry }) => ({ ...entry, key: keys[position]! })),
    read,
  };
}

// Record that a fetch returned `entries`, which name each entry as its `Entry.key`, a colon and
// its `seq`. `keys` are their keys, in lowercase hex.
// - Only an entry whose recorded use is `USE_AFTER` old is written: half a retention in a
//   namespace with room, a day near a limit. Two fetches that return one entry write it once.
// - An entry of the same key that the fetch didn't return keeps its time. So does an entry that
//   expired or was purged since the fetch read it, and every entry of a namespace that was disabled
//   since: a late write must not bring them back.
export async function recordUse(
  db: D1Database,
  scope: string,
  keys: string[],
  entries: string[],
): Promise<void> {
  await db
    .prepare(`UPDATE entries AS e SET used_at = unixepoch()
    WHERE scope_id = ?1 AND key IN (${placeholders(keys.length, 4)})
      AND lower(hex(key)) || ':' || seq IN (SELECT value FROM json_each(?3))
      AND EXISTS (SELECT 1 FROM scopes s, deployment d
        WHERE s.scope_id = ?1 AND s.enabled = 1 AND d.enabled = 1 AND ${LIVE}
          AND e.used_at <= unixepoch() - ${USE_AFTER})`)
    .bind(scope, USE_SECONDS, JSON.stringify(entries), ...keys)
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
// for. The `release_entry` trigger settles the namespace's count and the entries' blobs. `keys`
// are in lowercase hex.
export async function dropEntries(
  db: D1Database,
  scope: string,
  keys: string[],
  objects: string[],
): Promise<void> {
  await db
    .prepare(`DELETE FROM entries WHERE scope_id = ?1 AND key IN (${placeholders(keys.length, 3)})
      AND value_object IN (SELECT value FROM json_each(?2))`)
    .bind(scope, JSON.stringify(objects), ...keys)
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
// The blob `b` that namespace `s` holds under `name`, when a store may name it.
const SHAREABLE_BLOB = (name: string) =>
  `b.scope_id = s.scope_id AND b.name = ${name} AND ${SHAREABLE}`;
// How many uploads of one name a store looks at for bytes to take: as many as an isolate admits
// writes at once. Jobs that build one output together upload it under one name, and a store finds
// its own upload behind every one that started later. Past this number it answers `404` although
// its bytes have arrived.
// - The number changes no row read: the statement reads and sorts every upload of the name.
// - The list is 57 characters an upload with a `seq` of ten digits, 1.8 KB in all.
const WAITING_UPLOADS = 32;
// The upload `upload` is one of a blob named `name`, whose bytes a store of namespace `scope` may
// take once R2 holds them: it reserved under the namespace's present policy and after its last
// purge, and its lease runs at the time `at`. The time it reserved is the lease's end less its
// length.
// - The row carries the name from its reservation, and no statement marks the row when the bytes
//   have arrived: that mark was a written row per upload. The store asks R2 for the object.
function waiting(upload: string, scope: string, name: string, at = 'unixepoch()'): string {
  return `${upload}.scope_id = ${scope}.scope_id AND ${upload}.blob = ${name}
    AND ${upload}.lease_until > ${at} AND ${upload}.policy_version = ${scope}.policy_version
    AND ${upload}.lease_until - ${LEASE_SECONDS} > ${scope}.purged_at`;
}
// The length of the blob that a store of namespace `s` publishes when it names `?2`: the waiting
// upload `?3` while the store can take it, or else the blob that the namespace holds and a store may
// share. 0 for a store that names no blob, and null when the namespace has no bytes for the name.
// - A publication prefers the upload, so the upload comes first here. `coalesce` stops at it: SQLite
//   reads the row of the held blob only when the store can't take the upload.
const SELECTED = `(CASE WHEN ?2 IS NULL THEN 0 ELSE coalesce(
    (SELECT p.blob_size FROM uploads p WHERE p.upload_id = ?3 AND ${waiting('p', 's', '?2')}),
    (SELECT b.size FROM blobs b WHERE ${SHAREABLE_BLOB('?2')})) END)`;
// What the rows of `uploads` hold, in one pass over them: the bytes that the writes of namespace
// `?1` reserve and that all of them do, and the highest `seq`.
const RESERVED = `(SELECT coalesce(sum(CASE WHEN scope_id = ?1 THEN charged_bytes END), 0) AS own,
    coalesce(sum(charged_bytes), 0) AS every, coalesce(max(seq), 0) AS last FROM uploads)`;
// The statement that reads the `Usage` of namespace `?1`. `?2` and `?3` are those of `SELECTED`, and
// `?4` is the expiry of the token that a reservation runs under.
// - For a reservation it counts what the rows of `uploads` reserve with what the namespace and the
//   deployment hold: a reservation must fit beside every other one.
// - After a publication it leaves the reservations out, and reads none of their rows. Entries and
//   blobs must fit the limits, and a reservation takes no entry's place before a store publishes
//   its bytes. Counted there, an upload that holds most of a namespace's room would make each
//   store drop the least recently used entries until none is left, and the namespace would still
//   be over its limit: no entry that leaves frees a reserved byte.
const usageOf = (reserving: boolean) => `SELECT s.policy_version,
    (s.enabled AND s.writes_enabled AND d.enabled AND d.writes_enabled
      ${reserving ? 'AND ?4 > unixepoch()' : ''}) AS writes,
    s.entry_count, s.entry_limit, s.charged_bytes + u.own AS charged_bytes, s.byte_limit,
    t.entries AS deployment_entries, d.entry_limit AS deployment_entry_limit,
    t.bytes + u.every AS deployment_bytes, d.byte_limit AS deployment_byte_limit,
    u.own AS upload_bytes, u.every AS deployment_upload_bytes,
    ${SELECTED} AS blob_held,
    (d.near_limit_at <= unixepoch() - ${NEAR_LIMIT_SECONDS}
      AND (t.entries * 5 >= d.entry_limit * 4 OR t.bytes * 5 >= d.byte_limit * 4)) AS near_limit_due
  FROM scopes s, deployment d,
    (SELECT sum(entry_count) AS entries, sum(charged_bytes) AS bytes FROM scopes) t,
    ${reserving ? RESERVED : '(SELECT 0 AS own, 0 AS every)'} u
  WHERE s.scope_id = ?1`;

// An entry that eviction leaves alone, in the namespace of the write that drops entries.
interface Kept {
  key: Uint8Array;
  seq: number;
}
// SQL for the namespace that gives up entries in a full deployment: the one that holds the most,
// bytes in entries and blobs or entries, and that holds an entry other than the kept one of
// `evict`. Uploads in flight are in no counter, and dropping entries frees none of their bytes.
// - The statement that drops the entries picks the namespace, so it sees what every write before
//   it dropped. Picked by a query of its own, writes that arrive together would name one namespace,
//   and the ones that find it empty would lose a round: of 32 uploads at once into a deployment
//   full of 40 namespaces with one entry each, 22 would run out of rounds.
const fullest = (counter: 'charged_bytes' | 'entry_count') =>
  `(SELECT s.scope_id FROM scopes s WHERE s.entry_count > (s.scope_id = ?1 AND ?3 IS NOT NULL)
    ORDER BY s.${counter} DESC LIMIT 1)`;

// The statement that drops the least recently used entries of a namespace, for a write of `scope`:
// it looks at the first `scan` of them and drops the ones that `drops` picks. `from` is SQL for the
// namespace: `?1`, which is `scope`, or `fullest`. The `release_entry` trigger queues each value
// object for deletion and drops a blob with the last entry that names it.
// - `drops` is SQL over an entry's `earlier` and `freed`: how many entries of the round come before
//   it by use, and the bytes that they free. It compares them with what is over a limit when the
//   statement runs, and never with what the write read before it. Writes that arrive together each
//   read what all of them added, and another one can have dropped it since: by those numbers, 16
//   stores into a namespace at its entry limit would drop 1 + 2 + ... + 16 entries.
// - The statement reads the first rows of the namespace's index by use, so its cost follows `scan`
//   and never what the namespace holds. `+used_at` keeps the outer ordering from picking another
//   plan.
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
// - The rows read may free too little, so a round can free less than `drops` asks for: the caller
//   checks and runs another, which reads more.
function evict(
  db: D1Database,
  scope: string,
  from: string,
  drops: string,
  scan: number,
  keep: Kept | null,
  ...values: number[]
): D1PreparedStatement {
  return db
    .prepare(`DELETE FROM entries WHERE (scope_id, key, seq) IN (
      SELECT scope_id, key, seq FROM (
        SELECT scope_id, key, seq, count(*) OVER lru AS earlier,
          coalesce(sum(frees) OVER lru, 0) AS freed
        FROM (
          SELECT scope_id, key, seq, used_at, value_size + CASE WHEN blob IS NOT NULL AND back = 1
            THEN coalesce((
              SELECT b.size FROM blobs b
              WHERE b.scope_id = w.scope_id AND b.name = w.blob AND NOT EXISTS (
                SELECT 1 FROM entries x INDEXED BY entries_blob
                WHERE x.scope_id = w.scope_id AND x.blob = w.blob
                  AND ((x.used_at, x.key, x.seq) > (w.used_at, w.key, w.seq)
                    OR (x.scope_id = ?1 AND x.key IS ?3 AND x.seq IS ?4)))), 0)
            ELSE 0 END AS frees
          FROM (
            SELECT scope_id, key, seq, used_at, value_size, blob,
              row_number() OVER (PARTITION BY blob ORDER BY used_at DESC, key DESC, seq DESC) AS back
            FROM (
              SELECT e.scope_id, e.key, e.seq, e.used_at, e.value_size, e.blob FROM entries e
              WHERE e.scope_id = ${from}
                AND NOT (e.scope_id = ?1 AND e.key IS ?3 AND e.seq IS ?4)
              ORDER BY e.used_at, e.key, e.seq LIMIT ?2)) w)
        WINDOW lru AS (ORDER BY +used_at, key, seq ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING))
      WHERE ${drops}) RETURNING seq`)
    .bind(scope, scan, keep ? binary(keep.key) : null, keep?.seq ?? null, ...values);
}
// How many entries round `round` looks at when a write needs bytes.
const scanOf = (round: number) => EVICTION_SCAN[Math.min(round, EVICTION_SCAN.length - 1)]!;

// True while namespace `s` and deployment `d` take a write that read the policy `version` and whose
// token expires at `exp`.
const admitted = (version: string, exp: string) =>
  `s.policy_version = ${version} AND ${exp} > unixepoch()
        AND s.enabled = 1 AND s.writes_enabled = 1 AND d.enabled = 1 AND d.writes_enabled = 1`;

// Round `round` of the eviction for a reservation, by the `usage` that its last try read: the
// statements that free the bytes which `bytes` more lack beside what the namespace holds, or the
// deployment, and beside every reservation. They run in the batch of the next try.
// - The namespace gives up its own entries first, and they count for the deployment too. When the
//   deployment lacks more than the namespace does, a second statement takes the rest from the
//   namespace that holds the most.
// - Each statement computes what is missing when it runs. The second one drops nothing while the
//   namespace lacks room: the entries of another one wouldn't admit the write.
// - Other writes can take the namespace's room after the usage was read. Past the first round, the
//   first statement therefore runs also when the usage left room, so that no write can take the
//   room of the namespace and of the deployment in turns until the rounds are over. It reads no
//   entry when the namespace still has room. The first round goes without it: it reads 9
//   rows all the same, and one more per row of `uploads`.
// - They drop nothing when the reservations and these bytes pass either limit by themselves, or
//   when the policy or the token no longer admits the write. The write fails then whatever leaves.
// - A reservation adds no entry, so they drop none for an entry limit.
function makeRoom(
  db: D1Database,
  scope: Scope,
  writer: { exp: number },
  bytes: number,
  usage: Usage,
  round: number,
): D1PreparedStatement[] {
  // What namespace `s` lacks for the bytes, and what the deployment `d` lacks. 0 or less with room.
  const lacks = `s.charged_bytes + u.own + ?5 - s.byte_limit`;
  const deploymentLacks = `(SELECT sum(charged_bytes) FROM scopes) + u.every + ?5 - d.byte_limit`;
  const statement = (from: string, missing: string, unless = '0') =>
    evict(
      db,
      scope.scope_id,
      from,
      `freed < (SELECT ${missing} FROM scopes s, deployment d, ${RESERVED} u
        WHERE s.scope_id = ?1 AND ${admitted('?6', '?7')}
          AND u.own + ?5 <= s.byte_limit AND u.every + ?5 <= d.byte_limit AND NOT ${unless})`,
      scanOf(round),
      null,
      bytes,
      scope.policy_version,
      writer.exp,
    );
  const own = usage.charged_bytes + bytes - usage.byte_limit;
  const deployment = usage.deployment_bytes + bytes - usage.deployment_byte_limit;
  const full = `(SELECT s.scope_id FROM scopes s, ${RESERVED} u WHERE s.scope_id = ?1 AND ${lacks} > 0)`;
  return [
    ...(own > 0 ? [statement('?1', lacks)] : round > 0 ? [statement(full, lacks)] : []),
    ...(deployment > Math.max(own, 0)
      ? [statement(fullest('charged_bytes'), deploymentLacks, `(${lacks} > 0)`)]
      : []),
  ];
}

// Round `round` of the eviction after a publication, by the `usage` read after it: the namespace
// drops its least recently used entries until what it has published fits its limits. When it fits
// them and the deployment doesn't fit its own, the namespace that holds the most drops entries.
// `keep` is the entry that was published. Null when everything fits.
// - A round for the deployment drops nothing once the store's own namespace is over a limit and has
//   another entry to give up. Stores that published since the usage was read put it there, or an
//   operator lowered a limit. The namespace's own entries go first then, and they count for the
//   deployment too: `publish` reads the usage again and runs the round for them. Without this
//   condition the round would make room for all of those stores from another namespace: at the
//   deployment's byte limit, 8 stores at once into a namespace with room for one could take 8
//   entries there, where one is due.
// - The condition is about the store's own namespace. Stores of several namespaces that publish at
//   once can still take more from the fullest one together than one after another: a store whose
//   namespace has room also drops what the namespaces of the others are about to give up.
function fit(
  db: D1Database,
  scope: string,
  usage: Usage,
  round: number,
  keep: Kept,
): D1PreparedStatement | null {
  let bytes = usage.charged_bytes - usage.byte_limit;
  let entries = usage.entry_count - usage.entry_limit;
  const deployment = bytes <= 0 && entries <= 0;
  if (deployment) {
    bytes = usage.deployment_bytes - usage.deployment_byte_limit;
    // One limit a round: the namespace that holds the most bytes can be another one than the one
    // that holds the most entries.
    entries = bytes > 0 ? 0 : usage.deployment_entries - usage.deployment_entry_limit;
    if (bytes <= 0 && entries <= 0) return null;
  }
  const over = (held: string, limit: string) =>
    deployment
      ? `(SELECT CASE WHEN NOT max(scope_id = ?1 AND entry_count > 1
          AND (charged_bytes > byte_limit OR entry_count > entry_limit)) THEN sum(${held}) END
          FROM scopes) - (SELECT ${limit} FROM deployment)`
      : `(SELECT ${held} - ${limit} FROM scopes WHERE scope_id = ?1)`;
  const drops: string[] = [];
  if (bytes > 0) drops.push(`freed < ${over('charged_bytes', 'byte_limit')}`);
  if (entries > 0) drops.push(`earlier < ${over('entry_count', 'entry_limit')}`);
  return evict(
    db,
    scope,
    deployment ? fullest(bytes > 0 ? 'charged_bytes' : 'entry_count') : '?1',
    drops.join(' OR '),
    Math.max(Math.min(entries, EVICTION_SCAN.at(-1)!), bytes > 0 ? scanOf(round) : 0),
    keep,
  );
}

// The objects of the write `id` of namespace `scope`.
export function uploadObjects(scope: string, id: string): Upload {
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
    ...uploadObjects(scope.scope_id, crypto.randomUUID()),
    unreserved: { policy_version: scope.policy_version, token_exp: writer.exp },
  };
}

// Reserve `bytes` for a write, the length of its request: a store's value, or the blob of an
// upload, which gives `blob`, the blob's name. No write is refused for volume: when the namespace
// or the deployment is full, the least recently used entries go to make room. A write can still
// fail here when it alone is larger than a limit, or when uploads in flight hold the room it
// needs: dropping entries wouldn't help then, so none is dropped.
// - The first try drops nothing. Each later one drops entries and inserts the row in one batch,
//   which is a transaction. When the round frees enough, no other write takes that room, and
//   writes that arrive together drop what they would drop one after another. A round that frees too
//   little keeps its drops without a row, and another write can take what it freed.
// - No counter holds a reservation. The statement sums the rows of `uploads`, a write in flight
//   or a blob that waits each, and adds them to the namespace's counter and to the deployment's.
//   A charge in the counter would be two written rows per store, one to add it and one to take
//   it back.
// - The same pass over `uploads` gives the row its `seq`, one more than the highest there. The row
//   then has a higher number than every row it was inserted beside, and no row changes its number:
//   of two rows that are in the table together, the one that reserved later has the higher one. A
//   number can come back once the newest rows have left, and no row that held it, or a higher one,
//   is there to compare with. A lease's end is no such order: it is in seconds, and a clock can
//   step back.
// - An upload's row holds the blob's name and length from here on. This is the one row an upload
//   writes: a store that names the blob finds the row, and asks R2 whether the bytes arrived.
// - The lease starts at `NOW`, which is later than the namespace's last purge whatever the clock
//   says: `waiting` tells an upload that reserved after a purge from one the purge withdrew by
//   the time its lease started.
// - `fits` is false for a store that names a blob. Its row is written whatever the limits leave, and
//   no entry goes for it here: one that goes could be the last to name the blob, and the blob would
//   go with it. That holds for a store that found waiting bytes too: another store can take them
//   first, or their lease can end, and this one then shares the blob the name holds. The store's
//   publication names the blob before it drops entries, as the one of a store that reserves nothing
//   does. Until then what is stored and reserved can pass the byte limits by the values of such
//   stores. Cron finds a store's object by its row, and other reservations count its bytes.
export async function reserve(
  db: D1Database,
  scope: Scope,
  writer: { exp: number },
  bytes: number,
  stats?: Observations,
  blob: string | null = null,
  fits = true,
): Promise<Upload> {
  const upload = uploadObjects(scope.scope_id, crypto.randomUUID());
  const insert = db
    .prepare(`INSERT INTO uploads (upload_id, scope_id, seq, policy_version, token_exp, lease_until, value_object, blob_object, charged_bytes, blob, blob_size)
      SELECT ?2, s.scope_id, u.last + 1, s.policy_version, ?3, ${NOW} + ?4, ?5, ?6, ?7, ?9, CASE WHEN ?9 IS NOT NULL THEN ?7 END
      FROM scopes s, deployment d, ${RESERVED} u
      WHERE s.scope_id = ?1 AND ${admitted('?8', '?3')}
        ${
          fits
            ? `AND s.charged_bytes + u.own + ?7 <= s.byte_limit
        AND (SELECT sum(charged_bytes) FROM scopes) + u.every + ?7 <= d.byte_limit`
            : ''
        }
      RETURNING upload_id`)
    .bind(
      scope.scope_id,
      upload.upload_id,
      writer.exp,
      LEASE_SECONDS,
      upload.value_object,
      upload.blob_object,
      bytes,
      scope.policy_version,
      blob,
    );
  // A row that needn't fit is refused for the policy or the token alone, so it reads no usage.
  const read = fits ? [db.prepare(usageOf(true)).bind(scope.scope_id, null, null, writer.exp)] : [];
  let eviction: D1PreparedStatement[] = [];
  for (let round = 0; ; round++) {
    let results: D1Result[];
    try {
      results = await measured(db.batch([...eviction, insert, ...read]), stats);
    } catch {
      unavailable();
    }
    if (results[eviction.length]!.results.length === 1) return upload;
    const usage = results[eviction.length + 1]?.results[0] as Usage | undefined;
    // The policy changed after the request read it, or the token expired meanwhile.
    if (!usage || !usage.writes || usage.policy_version !== scope.policy_version) unavailable();
    if (bytes > usage.byte_limit || bytes > usage.deployment_byte_limit) tooLarge();
    // Uploads in flight keep their bytes whatever is dropped. When they leave too little room in
    // the namespace or in the deployment, no entry is dropped for a store that fails anyway.
    if (
      usage.upload_bytes + bytes > usage.byte_limit ||
      usage.deployment_upload_bytes + bytes > usage.deployment_byte_limit
    )
      throw new HttpError(503, 'capacity');
    if (
      usage.charged_bytes + bytes <= usage.byte_limit &&
      usage.deployment_bytes + bytes <= usage.deployment_byte_limit
    )
      unavailable();
    if (round === RESERVE_ROUNDS) throw new HttpError(503, 'capacity');
    eviction = makeRoom(db, scope, writer, bytes, usage, round);
  }
}

// Add the store's entry to its key, in one transaction. The first statement inserts the entry if
// the store may still publish: its token is valid and the policy is the one it read, and a store
// that reserved still has its lease. Every later statement acts only if that entry exists, so a
// guard that fails changes nothing. No statement marks the upload first: that would be a written
// row per store.
// - The first statement also requires that the entry fits the byte limits of the namespace and the
//   deployment by itself: its value, and the blob that this publication selects. `store` compared
//   them before it wrote the value. While the value arrives, an operator can lower a limit, or the
//   waiting upload's lease can end and leave the store a longer blob that the name holds. The
//   eviction after the publication keeps the new entry, so for an entry over a limit it would drop
//   others, up to 1,360 of them, and still not fit.
// - When the first statement adds no entry, the usage that the batch reads last says why: `404`
//   when the namespace has no bytes for the blob, `413` when the entry is longer than a byte limit,
//   and `503 (publication_guard)` otherwise.
// - The second statement charges the namespace's counters for what the store adds: the entry, its
//   value, and the bytes that its blob's name gains. One written row for all of it: a trigger on
//   each insert would write the counters once for the entry and once for the blob. It runs before
//   the blob's row changes, so it still reads the size that the name held.
// - `waiting` is the upload whose bytes wait under `blob`: one that `getScope` listed, and whose
//   object the store found in R2. The entry's blob takes them: the name moves to the upload's
//   object, the `replace_blob` trigger queues the object the name held before, and the upload's
//   row goes. Another store that took the upload first leaves this one the blob it published.
// - The clock moves between the statements of a batch. Only the first one compares the upload's
//   lease with it, and the entry it adds holds the time it read. The statements that charge the
//   blob and move its name compare the lease with that time, so they take the upload when the
//   first one accepted it. A lease that ended between two of them would leave an entry whose blob
//   has no row, or bytes that stay charged for no blob.
// - They can't leave the lease out. The first statement also accepts a store whose upload has ended
//   when the name holds a blob, and a publication of newer bytes ends the leases of the older
//   uploads: taken without its lease, such an upload would move the name back to older bytes.
// - The name's uploads that reserved before the one taken end their leases then, and Cron removes
//   them. Left to wait, one of them would take the name from the bytes just published at the next
//   store, and its bytes are older. An upload that reserved later keeps its lease: its bytes are
//   newer, and the next store that names the blob takes them once R2 holds them. This writes a
//   row only when two uploads of a name overlap.
// - Without a waiting upload, the entry names a blob the namespace holds. The check and the entry
//   share the transaction, so a blob that is leaving gains no entry.
// - The key keeps the new entry, which holds its highest `seq`, and the most recently used of its
//   others, `entries_per_key` in all. The new entry stays whatever the others' recorded times are:
//   a clock that stepped back would otherwise rank it last.
//   `+used_at` makes SQLite find the key's rows by the primary key: ordered by the bare column, it
//   walks the namespace's whole index by use to find one key.
// - A store that reserved nothing has no row. Its guard is the policy version and the token's
//   expiry that it carries, and the batch has no row of its own to delete.
// Afterwards the namespace's least recently used entries go until what it has published fits its
// limits again. What uploads reserve isn't counted there: their bytes are counted when a store
// publishes them, and that store makes the room.
export async function publish(
  db: D1Database,
  upload: Upload,
  entry: { key: Uint8Array; valueSize: number; blob: string | null; waiting: string | null },
  stats?: Observations,
): Promise<void> {
  const direct = upload.unreserved;
  const takes = entry.blob !== null && entry.waiting !== null;
  // The parameters of every statement, by their numbers: the namespace, the blob's name, the
  // waiting upload, the key, the store's own upload, its value object, the value's size, and an
  // unreserved store's policy version and token expiry.
  const parameters = [
    upload.scope_id,
    entry.blob,
    entry.waiting,
    binary(entry.key),
    upload.upload_id,
    upload.value_object,
    entry.valueSize,
    direct?.policy_version ?? null,
    direct?.token_exp ?? null,
  ];
  // A statement takes the parameters up to the highest number it names.
  const statement = (sql: string) =>
    db
      .prepare(sql)
      .bind(
        ...parameters.slice(
          0,
          Math.max(...Array.from(sql.matchAll(/\?(\d+)/g), (match) => Number(match[1]))),
        ),
      );
  // 1 when this publication added its entry: the key's newest entry holds the store's value
  // object. The first statement gave the entry the key's highest `seq`, so the test reads one
  // entry however many the key holds.
  // - A store that reserved also still has its row, which the batch's last statement deletes. A
  //   publication that ran before left no row, so a second run of it charges and deletes nothing.
  const published = `(SELECT e.value_object FROM entries e WHERE e.scope_id = ?1 AND e.key = ?4
      ORDER BY e.seq DESC LIMIT 1) = ?6${
        direct ? '' : ` AND EXISTS (SELECT 1 FROM uploads own WHERE own.upload_id = ?5)`
      }`;
  // The time at which the first statement accepted the store: the recorded use of the entry it
  // added. It is null when that statement added none, and no lease compares with null. `NOW` puts
  // the time a second past the last purge when the clock is behind that, and the lease of an upload
  // that reserved after the purge ends later still.
  const accepted = `(SELECT CASE WHEN e.value_object = ?6 THEN e.used_at END FROM entries e
      WHERE e.scope_id = ?1 AND e.key = ?4 ORDER BY e.seq DESC LIMIT 1)`;
  // The waiting upload `p`, when namespace `scope` could take its bytes at that time.
  const taken = (scope: string) => `p.upload_id = ?3 AND ${waiting('p', scope, '?2', accepted)}`;
  const statements = [
    statement(`INSERT INTO entries (scope_id, key, seq, value_object, value_size, blob, used_at)
      SELECT s.scope_id, ?4,
        (SELECT coalesce(max(seq), 0) + 1 FROM entries e WHERE e.scope_id = s.scope_id AND e.key = ?4),
        ?6, ?7, ?2, ${NOW}
      FROM deployment d CROSS JOIN scopes s
      WHERE s.scope_id = ?1 AND s.enabled = 1 AND s.writes_enabled = 1
        AND d.enabled = 1 AND d.writes_enabled = 1
        AND ${
          direct
            ? `s.policy_version = ?8 AND ?9 > unixepoch()`
            : `EXISTS (SELECT 1 FROM uploads u WHERE u.upload_id = ?5 AND u.scope_id = s.scope_id
          AND u.lease_until > unixepoch() AND u.token_exp > unixepoch()
          AND u.policy_version = s.policy_version)`
        }
        AND ?7 + ${SELECTED} <= min(s.byte_limit, d.byte_limit)
      RETURNING seq`),
    statement(`UPDATE scopes SET entry_count = entry_count + 1,
        charged_bytes = charged_bytes + ?7 + coalesce((
          SELECT p.blob_size - coalesce((SELECT b.size FROM blobs b
            WHERE b.scope_id = p.scope_id AND b.name = p.blob), 0)
          FROM uploads p WHERE ${taken('scopes')}), 0)
      WHERE scope_id = ?1 AND ${published}`),
    ...(takes
      ? [
          statement(`INSERT INTO blobs (scope_id, name, object, size, stored_at)
        SELECT s.scope_id, p.blob, p.blob_object, p.blob_size, ${NOW}
        FROM uploads p JOIN scopes s ON s.scope_id = p.scope_id
        WHERE s.scope_id = ?1 AND ${taken('s')}
        ON CONFLICT (scope_id, name) DO UPDATE
          SET object = excluded.object, size = excluded.size, stored_at = excluded.stored_at`),
        ]
      : []),
    statement(`DELETE FROM entries WHERE scope_id = ?1 AND key = ?4 AND ${published} AND seq IN (
        SELECT seq FROM entries WHERE scope_id = ?1 AND key = ?4
          AND seq < (SELECT max(seq) FROM entries WHERE scope_id = ?1 AND key = ?4)
        ORDER BY +used_at DESC, seq DESC
        LIMIT -1 OFFSET (SELECT entries_per_key - 1 FROM scopes WHERE scope_id = ?1))`),
    // Once the name holds the waiting upload's object, the name's older uploads end their leases
    // and the waiting upload goes. A publication that found the upload taken does
    // neither: the comparison with a row that is gone is null.
    ...(takes
      ? [
          statement(`UPDATE uploads SET lease_until = min(lease_until, unixepoch())
        WHERE scope_id = ?1 AND blob = ?2 AND upload_id <> ?3 AND lease_until > unixepoch()
          AND ${published}
          AND seq < (SELECT p.seq FROM uploads p JOIN blobs b
            ON b.scope_id = p.scope_id AND b.name = p.blob AND b.object = p.blob_object
            WHERE p.upload_id = ?3)`),
          statement(`DELETE FROM uploads WHERE upload_id = ?3 AND scope_id = ?1 AND ${published}
        AND EXISTS (SELECT 1 FROM blobs b WHERE b.scope_id = ?1 AND b.name = ?2
          AND b.object = uploads.blob_object)`),
        ]
      : []),
    ...(direct ? [] : [statement(`DELETE FROM uploads WHERE upload_id = ?5 AND ${published}`)]),
    statement(usageOf(false)),
  ];
  let results: D1Result[];
  try {
    results = await measured(db.batch(statements), stats);
  } catch {
    unavailable();
  }
  let usage = results.at(-1)!.results[0] as Usage | undefined;
  if (results[0]!.results.length !== 1) {
    if (usage) {
      if (usage.blob_held === null) throw new HttpError(404, 'blob_missing');
      // This holds for a store whose policy changed too: a try with the same blob meets the
      // same limit.
      const bytes = entry.valueSize + usage.blob_held;
      if (bytes > usage.byte_limit || bytes > usage.deployment_byte_limit) tooLarge();
    }
    throw new HttpError(503, 'publication_guard');
  }
  // The entry is stored. What follows is best effort: the next store tries again.
  // - The deployment is within a fifth of a limit, and the time it records is an hour old: fetches
  //   read the time to know how often to record a use (`USE_AFTER`). The batch read the
  //   deployment's usage, so only this store in an hour runs the statement. Two stores that read
  //   it together both run it, and the statement's own condition lets one write.
  // - Making room for the entry. The new entry stays whatever the others' recorded times are.
  const added = results[0]!.results[0] as { seq: number };
  const keep = { key: entry.key, seq: added.seq };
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
      const eviction = fit(db, upload.scope_id, usage, round, keep);
      if (!eviction) break;
      const { results: dropped } = await measured(eviction.all(), stats);
      // A round that drops nothing ends the loop when only the namespace was over a limit: another
      // store dropped the excess. When the deployment was over one, the store reads the usage again.
      // The round can have left the turn to the store's namespace, or the store that dropped the
      // namespace's excess can have run out of rounds before the deployment's.
      const full =
        usage.deployment_bytes > usage.deployment_byte_limit ||
        usage.deployment_entries > usage.deployment_entry_limit;
      if (!dropped.length && !full) break;
      const read = await measured(
        db.prepare(usageOf(false)).bind(upload.scope_id, null, null).all<Usage>(),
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
  // an entry leaves for two written rows, its own and its namespace's count.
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
      env.INDEX.prepare(`WITH RECURSIVE turns(turn, scope_id, gone, used_at, key, seq, value_object) AS (
        SELECT 1, s.scope_id, s.gone, e.used_at, e.key, e.seq, e.value_object
        FROM (SELECT scope_id, max(unixepoch() - ?1 - (retention_seconds + retention_seconds / 2),
            CASE WHEN purged_at <= unixepoch() - ?1 THEN purged_at ELSE -1 END) AS gone
          FROM scopes) s
        CROSS JOIN entries e ON e.scope_id = s.scope_id AND (e.used_at, e.key, e.seq) = (
          SELECT c.used_at, c.key, c.seq FROM entries c INDEXED BY entries_used
          WHERE c.scope_id = s.scope_id AND c.used_at <= s.gone
          ORDER BY c.used_at, c.key, c.seq LIMIT 1)
        UNION ALL
        SELECT t.turn + 1, t.scope_id, t.gone, e.used_at, e.key, e.seq, e.value_object
        FROM turns t
        CROSS JOIN entries e ON e.scope_id = t.scope_id AND (e.used_at, e.key, e.seq) = (
          SELECT c.used_at, c.key, c.seq FROM entries c INDEXED BY entries_used
          WHERE c.scope_id = t.scope_id AND c.used_at <= t.gone
            AND (c.used_at, c.key, c.seq) > (t.used_at, t.key, t.seq)
          ORDER BY c.used_at, c.key, c.seq LIMIT 1)
        ORDER BY 1, 4, 2 LIMIT ?2)
      SELECT scope_id, lower(hex(key)) AS key, seq, value_object FROM turns`)
        .bind(GRACE_SECONDS, limit)
        .all<{ scope_id: string; key: string; seq: number; value_object: string }>(),
      stats,
    );
    if (gone.results.length) {
      await env.ARTIFACTS.delete(gone.results.map((entry) => entry.value_object));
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

  // Stores and uploads that failed or stopped, and uploaded blobs that no store took. Each wrote
  // one object at most, the value or the blob, under one of the two names in its row. A failed
  // delete keeps the rows and their reservations for the next run.
  try {
    const abandoned = await measured(
      env.INDEX.prepare(`SELECT upload_id, value_object, blob_object FROM uploads
      WHERE lease_until <= unixepoch() - ?1 LIMIT ?2`)
        .bind(GRACE_SECONDS, limit)
        .all<Upload>(),
      stats,
    );
    const removable = abandoned.results;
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
