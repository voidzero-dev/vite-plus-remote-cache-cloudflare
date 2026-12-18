import { HttpError, tooLarge, unavailable } from './errors.ts';
import { GARBAGE_BATCH, GRACE_SECONDS, LEASE_SECONDS, USE_SECONDS } from './limits.ts';
import { measured, type Observations } from './observations.ts';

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
// What a namespace and its deployment hold, against their limits.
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
}

// Objects of this version live under a prefix that no namespace's name can equal, apart from the
// objects of earlier versions, which the bucket's lifecycle rules delete by namespace prefix.
const OBJECT_PREFIX = 'v2_/';
// How many times a store drops entries to make room before it gives up.
const ROOM_ROUNDS = 8;
// The least recently used entries one round looks at.
const EVICTION_SCAN = 512;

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

// The live entries of `keys`, newest first within a key. One statement reads every key in one
// SQLite snapshot. An entry past its retention is gone, whether or not cleanup removed its row.
export async function selectEntries(
  db: D1Database,
  scope: string,
  keys: Uint8Array[],
  stats?: Observations,
): Promise<Entry[]> {
  try {
    const { results } = await measured(
      db
        .prepare(`SELECT lower(hex(e.key)) AS key, e.seq, e.value_object, e.value_size, e.blob,
        (e.used_at <= unixepoch() - min(?2, s.retention_seconds / 7)) AS stale, s.entries_per_key
      FROM entries e JOIN scopes s ON s.scope_id = e.scope_id CROSS JOIN deployment d
      WHERE e.scope_id = ?1 AND e.key IN (${placeholders(keys.length, 3)})
        AND s.enabled = 1 AND d.enabled = 1 AND e.used_at > unixepoch() - s.retention_seconds
      ORDER BY e.key, e.seq DESC`)
        .bind(scope, USE_SECONDS, ...keys.map(binary))
        .all<Entry>(),
      stats,
    );
    return results;
  } catch {
    unavailable();
  }
}

// Record that a fetch returned `entries`, which name each entry as its `Entry.key`, a colon and
// its `seq`. `keys` are their keys.
// - Only an entry whose recorded use is a day old is written, so reads cost at most one write per
//   entry and day. A namespace that keeps entries for less than a week records a use after a
//   seventh of its retention, or no fetch could renew an entry before it expires.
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
    .prepare(`UPDATE entries SET used_at = unixepoch()
    WHERE scope_id = ?1 AND key IN (${placeholders(keys.length, 4)})
      AND lower(hex(key)) || ':' || seq IN (SELECT value FROM json_each(?3))
      AND EXISTS (SELECT 1 FROM scopes s, deployment d
        WHERE s.scope_id = ?1 AND s.enabled = 1 AND d.enabled = 1
          AND entries.used_at > unixepoch() - s.retention_seconds
          AND entries.used_at <= unixepoch() - min(?2, s.retention_seconds / 7))`)
    .bind(scope, USE_SECONDS, JSON.stringify(entries), ...keys.map(binary))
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
      WHERE b.scope_id = ? AND b.name = ? AND s.enabled = 1 AND d.enabled = 1`)
        .bind(scope, name)
        .all<{ object: string; size: number }>(),
      stats,
    );
    return results[0] ?? null;
  } catch {
    unavailable();
  }
}

const USAGE = `SELECT s.policy_version,
    (s.enabled AND s.writes_enabled AND d.enabled AND d.writes_enabled) AS writes,
    s.entry_count, s.entry_limit, s.charged_bytes, s.byte_limit,
    (SELECT sum(entry_count) FROM scopes) AS deployment_entries, d.entry_limit AS deployment_entry_limit,
    (SELECT sum(charged_bytes) FROM scopes) AS deployment_bytes, d.byte_limit AS deployment_byte_limit,
    (SELECT coalesce(sum(charged_bytes), 0) FROM uploads WHERE scope_id = s.scope_id) AS upload_bytes,
    (SELECT coalesce(sum(charged_bytes), 0) FROM uploads) AS deployment_upload_bytes,
    EXISTS (SELECT 1 FROM blobs b WHERE b.scope_id = s.scope_id AND b.name = ?2) AS blob_held
  FROM scopes s, deployment d WHERE s.scope_id = ?1`;

// What must leave for `scope` to hold `bytes` more: how many bytes and how many entries at least,
// and whose. Null when everything fits. A namespace past its own limits drops its own entries.
// When the deployment as a whole is full, `scope` is null: the namespace that holds the most gives
// up its least recently used entries.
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
  const keys = usage.entry_count - usage.entry_limit;
  const size = usage.charged_bytes + bytes - usage.byte_limit;
  if (keys > 0 || size > 0) return { scope, bytes: Math.max(size, 0), entries: Math.max(keys, 0) };
  const allSize = usage.deployment_bytes + bytes - usage.deployment_byte_limit;
  if (allSize > 0) return { scope: null, bytes: allSize, entries: 0 };
  const allKeys = usage.deployment_entries - usage.deployment_entry_limit;
  if (allKeys > 0) return { scope: null, bytes: 0, entries: allKeys };
  return null;
}

// The namespace that holds the most: bytes in entries and blobs, or keys. Uploads in flight don't
// count, since dropping entries frees none of their bytes. Null when no namespace holds an entry.
async function fullest(
  db: D1Database,
  bytes: boolean,
  stats?: Observations,
): Promise<string | null> {
  const order = bytes
    ? `s.charged_bytes - (SELECT coalesce(sum(u.charged_bytes), 0) FROM uploads u WHERE u.scope_id = s.scope_id)`
    : `s.entry_count`;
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

// Make the room that `room` asks for. Returns how many entries it dropped.
async function makeRoom(
  db: D1Database,
  room: Room,
  stats?: Observations,
  keep?: Kept,
): Promise<number> {
  const scope = room.scope ?? (await fullest(db, room.bytes > 0, stats));
  return scope ? evict(db, scope, room.bytes, room.entries, stats, keep) : 0;
}

// Drop the least recently used entries of `scope`: enough to free `bytes`, and `entries` of them at
// least. Returns how many it dropped. The `release_entry` trigger queues each value object for
// deletion and drops a blob with the last entry that names it. A blob's size counts for every entry
// that names it, so a round can free less than `bytes`: the caller checks and runs another.
// `keep` is the entry a store just added. Stores within one second record the same time, so the
// order alone could pick the new entry before an older one.
async function evict(
  db: D1Database,
  scope: string,
  bytes: number,
  entries: number,
  stats?: Observations,
  keep?: Kept,
): Promise<number> {
  const { results } = await measured(
    db
      .prepare(`DELETE FROM entries WHERE scope_id = ?1 AND (key, seq) IN (
      SELECT key, seq FROM (
        SELECT key, seq, row_number() OVER (ORDER BY used_at, key, seq) AS position,
          coalesce(sum(frees) OVER (ORDER BY used_at, key, seq ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING), 0) AS freed
        FROM (
          SELECT e.key, e.seq, e.used_at, e.value_size + coalesce(b.size, 0) AS frees
          FROM entries e LEFT JOIN blobs b ON b.scope_id = e.scope_id AND b.name = e.blob
          WHERE e.scope_id = ?1 AND NOT (e.scope_id IS ?5 AND e.key IS ?6 AND e.seq IS ?7)
          ORDER BY e.used_at LIMIT ?4))
      WHERE freed < ?2 OR position <= ?3) RETURNING seq`)
      .bind(
        scope,
        bytes,
        entries,
        EVICTION_SCAN,
        keep?.scope ?? null,
        keep ? binary(keep.key) : null,
        keep?.seq ?? null,
      )
      .all(),
    stats,
  );
  return results.length;
}

// Reserve `bytes` for a store, the length of its request. No store is refused for volume: when the
// namespace or the deployment is full, the least recently used entries go to make room. A store
// can still fail here when it alone is larger than a limit, or when uploads in flight hold the
// room it needs: dropping entries wouldn't help then, so none is dropped.
export async function reserve(
  db: D1Database,
  scope: Scope,
  writer: { exp: number },
  bytes: number,
  stats?: Observations,
): Promise<Upload> {
  const id = crypto.randomUUID();
  const upload = {
    upload_id: id,
    scope_id: scope.scope_id,
    value_object: `${OBJECT_PREFIX}${scope.scope_id}/${id}/value`,
    blob_object: `${OBJECT_PREFIX}${scope.scope_id}/${id}/blob`,
  };
  for (let round = 0; ; round++) {
    let room: Room | null;
    try {
      const [inserted, read] = await measured(
        db.batch([
          db
            .prepare(`INSERT INTO uploads (upload_id, scope_id, policy_version, token_exp, lease_until, value_object, blob_object, charged_bytes)
          SELECT ?1, s.scope_id, s.policy_version, ?3, unixepoch() + ?4, ?5, ?6, ?7 FROM scopes s, deployment d
          WHERE s.scope_id = ?2 AND s.policy_version = ?8 AND ?3 > unixepoch()
            AND s.enabled = 1 AND s.writes_enabled = 1 AND d.enabled = 1 AND d.writes_enabled = 1
            AND s.charged_bytes + ?7 <= s.byte_limit
            AND (SELECT sum(charged_bytes) FROM scopes) + ?7 <= d.byte_limit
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
            ),
          db.prepare(USAGE).bind(scope.scope_id, null),
        ]),
        stats,
      );
      if (inserted!.results.length === 1) return upload;
      const usage = read!.results[0] as Usage | undefined;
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
      room = overflow(scope.scope_id, usage, bytes);
      if (!room) unavailable();
      if (round === ROOM_ROUNDS || !(await makeRoom(db, room, stats)))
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
        `UPDATE uploads SET multipart_id = ? WHERE upload_id = ? AND state = 'uploading' AND lease_until > unixepoch()`,
      )
      .bind(multipartId, upload.upload_id)
      .run(),
    stats,
  );
  if (result.meta.changes !== 1) unavailable();
}

// Add the upload's entry to its key, in one transaction: a zero-row guard changes nothing.
// - `blobSize` is the size of the bytes the store sent for `blob`. They take the name, and the
//   `replace_blob` trigger queues the object the name held before.
// - Without bytes, the entry names a blob the namespace holds. The check and the entry share the
//   transaction, so a blob that is leaving gains no entry.
// - The key keeps its `entries_per_key` most recently used entries. The new one is among them.
// Afterwards the namespace's least recently used entries go until it fits its limits again.
export async function publish(
  db: D1Database,
  upload: Upload,
  entry: { key: Uint8Array; valueSize: number; blob: string | null; blobSize: number | null },
  stats?: Observations,
): Promise<void> {
  const key = binary(entry.key);
  const published = `EXISTS (SELECT 1 FROM uploads WHERE upload_id = ?1 AND state = 'published')`;
  const statements = [
    db
      .prepare(`UPDATE uploads SET state = 'published'
      WHERE upload_id = ?1 AND state = 'uploading' AND lease_until > unixepoch() AND token_exp > unixepoch()
        AND EXISTS (
          SELECT 1 FROM scopes s, deployment d WHERE s.scope_id = uploads.scope_id
            AND s.policy_version = uploads.policy_version AND s.enabled = 1 AND s.writes_enabled = 1
            AND d.enabled = 1 AND d.writes_enabled = 1)
        AND (?2 IS NULL OR ?3 IS NOT NULL OR EXISTS (
          SELECT 1 FROM blobs b WHERE b.scope_id = uploads.scope_id AND b.name = ?2))
      RETURNING upload_id`)
      .bind(upload.upload_id, entry.blob, entry.blobSize),
    ...(entry.blobSize === null
      ? []
      : [
          db
            .prepare(`INSERT INTO blobs (scope_id, name, object, size)
        SELECT scope_id, ?2, blob_object, ?3 FROM uploads WHERE upload_id = ?1 AND state = 'published'
        ON CONFLICT (scope_id, name) DO UPDATE SET object = excluded.object, size = excluded.size`)
            .bind(upload.upload_id, entry.blob, entry.blobSize),
        ]),
    db
      .prepare(`INSERT INTO entries (scope_id, key, seq, value_object, value_size, blob, used_at)
      SELECT u.scope_id, ?2,
        (SELECT coalesce(max(seq), 0) + 1 FROM entries e WHERE e.scope_id = u.scope_id AND e.key = ?2),
        u.value_object, ?3, ?4, unixepoch()
      FROM uploads u WHERE u.upload_id = ?1 AND u.state = 'published' RETURNING seq`)
      .bind(upload.upload_id, key, entry.valueSize, entry.blob),
    db
      .prepare(`DELETE FROM entries WHERE scope_id = ?2 AND key = ?3 AND ${published} AND seq IN (
        SELECT seq FROM entries WHERE scope_id = ?2 AND key = ?3 ORDER BY used_at DESC, seq DESC
        LIMIT -1 OFFSET (SELECT entries_per_key FROM scopes WHERE scope_id = ?2))`)
      .bind(upload.upload_id, upload.scope_id, key),
    db
      .prepare(`DELETE FROM uploads WHERE upload_id = ?1 AND state = 'published'`)
      .bind(upload.upload_id),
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
  // The entry is stored. Making room for it is best effort: the next store tries again. The new
  // entry stays whatever the others' recorded times are.
  const added = results[entry.blobSize === null ? 1 : 2]!.results[0] as { seq: number };
  const keep = { scope: upload.scope_id, key: entry.key, seq: added.seq };
  try {
    for (let round = 0; usage && round < ROOM_ROUNDS; round++) {
      const room = overflow(upload.scope_id, usage, 0);
      if (!room || !(await makeRoom(db, room, stats, keep))) break;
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
  // The upload keeps its charge during the grace period, for R2 operations that finish late.
  await db
    .prepare(
      `UPDATE uploads SET lease_until = min(lease_until, unixepoch()) WHERE upload_id = ? AND state = 'uploading'`,
    )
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
): Promise<void> {
  const limit = Number(env.GC_BATCH_SIZE);
  if (!Number.isInteger(limit) || limit < 1 || limit > 256)
    throw new Error('Invalid GC batch size');
  const summary = { operation: 'cleanup', expired: 0, uploads: 0, objects: 0 };
  const failed = (step: string) =>
    console.warn(JSON.stringify({ operation: 'cleanup', error: `${step}_failed` }));

  // Entries that no fetch returned for the namespace's retention. The batch bounds the rows one run
  // writes.
  try {
    const expired = await env.INDEX.prepare(`DELETE FROM entries WHERE (scope_id, key, seq) IN (
      SELECT e.scope_id, e.key, e.seq FROM scopes s JOIN entries e ON e.scope_id = s.scope_id
      WHERE e.used_at <= unixepoch() - s.retention_seconds LIMIT ?) RETURNING seq`)
      .bind(limit)
      .all();
    summary.expired = expired.results.length;
  } catch {
    failed('expiry');
  }

  // Stores that failed or stopped before publication. Each left up to two objects and a multipart
  // upload. A recorded multipart upload may already be complete, aborted, or gone: only an error
  // that confirms this lets deletion go on. Any other failure keeps the upload, its charge and its
  // multipart ID for the next run.
  try {
    const abandoned =
      await env.INDEX.prepare(`SELECT upload_id, value_object, blob_object, multipart_id FROM uploads
      WHERE state = 'uploading' AND lease_until <= unixepoch() - ?1 LIMIT ?2`)
        .bind(GRACE_SECONDS, limit)
        .all<Upload & { multipart_id: string | null }>();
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
      await env.INDEX.prepare(`DELETE FROM uploads WHERE state = 'uploading' AND lease_until <= unixepoch() - ?1
        AND upload_id IN (SELECT value FROM json_each(?2))`)
        .bind(GRACE_SECONDS, JSON.stringify(removable.map((upload) => upload.upload_id)))
        .run();
      summary.uploads = removable.length;
    }
  } catch {
    failed('uploads');
  }

  // Objects whose records are gone, past their grace period.
  try {
    const due = await env.INDEX.prepare(
      `SELECT object FROM garbage WHERE delete_after <= unixepoch() ORDER BY delete_after LIMIT ?`,
    )
      .bind(GARBAGE_BATCH)
      .all<{ object: string }>();
    if (due.results.length) {
      const objects = due.results.map((row) => row.object);
      await env.ARTIFACTS.delete(objects);
      await env.INDEX.prepare(
        `DELETE FROM garbage WHERE delete_after <= unixepoch() AND object IN (SELECT value FROM json_each(?))`,
      )
        .bind(JSON.stringify(objects))
        .run();
      summary.objects = objects.length;
    }
  } catch {
    failed('objects');
  }
  console.log(JSON.stringify(summary));
}
