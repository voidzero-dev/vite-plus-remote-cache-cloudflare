import { HttpError, unavailable } from './errors.ts';
import { GRACE_SECONDS, LEASE_SECONDS, SHARE_SECONDS } from './limits.ts';
import { measured, type Observations } from './observations.ts';

export interface Scope {
  scope_id: string;
  endpoint: string;
  repository_id: string;
  repository_owner_id: string;
  // The default branch's ref. Pushes to it store `protected` entries.
  branch: string;
  // A JSON array of the refs of the other branches whose pushes do.
  protected_branches: string;
  policy_version: number;
  writes_enabled: number;
  // 1 when `pull_request` runs may also publish, each under its head branch's partition.
  pull_requests: number;
}
export interface Generation {
  generation_id: string;
  scope_id: string;
  value_object: string;
  blob_object: string;
  blob_id: string | null;
  value_size: number;
  blob_size: number;
  // The bytes the reservation charged.
  charged_bytes: number;
  // Set when `blob_object` is another generation's object, with the time its upload began.
  shared_blob?: { uploaded_at: number };
}
// An entry of a fetch response, with the partition that holds it.
export interface Entry {
  value_object: string;
  value_size: number;
  blob_id: string | null;
  partition: string;
  seq: number;
}
// A blob that a store can share, with whether its object is young enough to share as it is.
export interface SharedBlob {
  blob_object: string;
  blob_size: number;
  blob_uploaded_at: number;
  shareable: number;
}

// Preserve empty and non-UTF-8 keys as BLOBs, without text or hash conversions.
export function binary(bytes: Uint8Array): ArrayBuffer {
  return bytes.slice().buffer;
}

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

export async function selectEntries(
  db: D1Database,
  scope: string,
  key: Uint8Array,
  partitions: string[],
  stats?: Observations,
): Promise<Entry[]> {
  // One statement reads the key's newest live entries of each named partition in one SQLite
  // snapshot. The caller puts the partitions in order.
  try {
    const { results } = await measured(
      db
        .prepare(`
      SELECT value_object, value_size, blob_id, partition, seq FROM (
        SELECT g.value_object, g.value_size, g.blob_id, e.partition, e.seq,
          row_number() OVER (PARTITION BY e.partition ORDER BY e.seq DESC) AS position
        FROM entries e JOIN generations g ON g.generation_id = e.generation_id
        JOIN scopes s ON s.scope_id = e.scope_id CROSS JOIN deployment d
        WHERE e.scope_id = ?1 AND e.key = ?2 AND e.partition IN (SELECT value FROM json_each(?3))
          AND g.state = 'ready' AND g.expires_at > unixepoch() AND s.enabled = 1 AND d.enabled = 1)
      WHERE position <= (SELECT entries_per_key FROM scopes WHERE scope_id = ?1)
      ORDER BY partition, seq DESC`)
        .bind(scope, binary(key), JSON.stringify(partitions))
        .all<Entry>(),
      stats,
    );
    return results;
  } catch {
    unavailable();
  }
}

// Several generations can carry one blob ID: an entry stored with the ID of a blob shares it. They
// name one object, or copies of it, so any of them serves a download.
export async function selectBlob(
  db: D1Database,
  scope: string,
  blob: string,
  stats?: Observations,
): Promise<Pick<Generation, 'blob_object' | 'blob_size'> | null> {
  try {
    const { results } = await measured(
      db
        .prepare(`SELECT g.blob_object, g.blob_size FROM generations g JOIN scopes s ON s.scope_id = g.scope_id CROSS JOIN deployment d
      WHERE g.scope_id = ? AND g.blob_id = ? AND s.enabled = 1 AND d.enabled = 1
        AND ((g.state = 'ready' AND g.expires_at > unixepoch()) OR (g.state = 'retired' AND g.gc_after > unixepoch()))
      ORDER BY g.gc_after DESC LIMIT 1`)
        .bind(scope, blob)
        .all<Pick<Generation, 'blob_object' | 'blob_size'>>(),
      stats,
    );
    return results[0] ?? null;
  } catch {
    unavailable();
  }
}

// The blob of a live entry, for a store that names its ID in place of an upload. Of the objects
// that carry the ID, the youngest is the likeliest to be shareable as it is.
export async function selectSharedBlob(
  db: D1Database,
  scope: string,
  blob: string,
  stats?: Observations,
): Promise<SharedBlob | null> {
  try {
    const { results } = await measured(
      db
        .prepare(`SELECT g.blob_object, g.blob_size, g.blob_uploaded_at,
        (g.blob_uploaded_at + ?3 > unixepoch()) AS shareable
      FROM generations g JOIN scopes s ON s.scope_id = g.scope_id CROSS JOIN deployment d
      WHERE g.scope_id = ?1 AND g.blob_id = ?2 AND s.enabled = 1 AND d.enabled = 1
        AND g.state = 'ready' AND g.expires_at > unixepoch()
      ORDER BY g.blob_uploaded_at DESC LIMIT 1`)
        .bind(scope, blob, SHARE_SECONDS)
        .all<SharedBlob>(),
      stats,
    );
    return results[0] ?? null;
  } catch {
    unavailable();
  }
}

export async function reserve(
  db: D1Database,
  scope: Scope,
  writer: { exp: number; partition: string },
  bytes: number,
  stats?: Observations,
): Promise<Generation> {
  const id = crypto.randomUUID();
  const prefix = `${scope.scope_id}/${id}`;
  try {
    await measured(
      db
        .prepare(`INSERT INTO generations
      (generation_id, scope_id, partition, state, policy_version, token_exp, lease_until, gc_after, value_object, blob_object, charged_bytes)
      VALUES (?, ?, ?, 'uploading', ?, ?, unixepoch() + ?, unixepoch() + ?, ?, ?, ?)`)
        .bind(
          id,
          scope.scope_id,
          writer.partition,
          scope.policy_version,
          writer.exp,
          LEASE_SECONDS,
          LEASE_SECONDS + GRACE_SECONDS,
          `${prefix}/value`,
          `${prefix}/blob`,
          bytes,
        )
        .run(),
      stats,
    );
  } catch {
    unavailable();
  }
  return {
    generation_id: id,
    scope_id: scope.scope_id,
    value_object: `${prefix}/value`,
    blob_object: `${prefix}/blob`,
    blob_id: null,
    value_size: 0,
    blob_size: 0,
    charged_bytes: bytes,
  };
}

// Raise an upload's reservation to `bytes`, within the namespace's and the deployment's budgets. A
// store that copies a blob needs room the request's own length didn't reserve.
export async function extend(
  db: D1Database,
  generation: Generation,
  bytes: number,
  stats?: Observations,
): Promise<void> {
  if (bytes <= generation.charged_bytes) return;
  let result: D1Result;
  try {
    result = await measured(
      db
        .prepare(`UPDATE generations SET charged_bytes = ?1
      WHERE generation_id = ?2 AND state = 'uploading' AND lease_until > unixepoch() AND EXISTS (
        SELECT 1 FROM scopes s, deployment d WHERE s.scope_id = generations.scope_id
          AND s.charged_bytes + ?1 - generations.charged_bytes <= s.byte_limit
          AND d.charged_bytes + ?1 - generations.charged_bytes <= d.byte_limit
      ) RETURNING generation_id`)
        .bind(bytes, generation.generation_id)
        .run(),
      stats,
    );
  } catch {
    unavailable();
  }
  if (result.results.length !== 1) unavailable();
  generation.charged_bytes = bytes;
}

export async function recordMultipart(
  db: D1Database,
  generation: Generation,
  uploadId: string,
  stats?: Observations,
): Promise<void> {
  const result = await measured(
    db
      .prepare(
        `UPDATE generations SET upload_id = ? WHERE generation_id = ? AND state = 'uploading' AND lease_until > unixepoch()`,
      )
      .bind(uploadId, generation.generation_id)
      .run(),
    stats,
  );
  if (result.meta.changes !== 1) unavailable();
}

export async function publish(
  db: D1Database,
  generation: Generation,
  key: Uint8Array,
  stats?: Observations,
): Promise<void> {
  // A generation that shares another's object doesn't pay for it. The object's upload time comes
  // from the generation it shares with, and one of those must still be live: once none is, cleanup
  // deletes the object.
  const shared = generation.shared_blob;
  const actual = generation.value_size + (shared ? 0 : generation.blob_size);
  let results: D1Result[];
  try {
    results = await measured(
      db.batch([
        db
          .prepare(`UPDATE generations SET state = 'ready', key = ?1, blob_id = ?2, blob_object = ?3,
      blob_uploaded_at = (CASE WHEN ?2 IS NULL THEN NULL ELSE coalesce(?4, created_at) END),
      value_size = ?5, blob_size = ?6, charged_bytes = ?7, upload_id = NULL,
      expires_at = unixepoch() + (SELECT retention_seconds FROM scopes WHERE scope_id = generations.scope_id),
      gc_after = unixepoch() + (SELECT retention_seconds FROM scopes WHERE scope_id = generations.scope_id)
      WHERE generation_id = ?8 AND state = 'uploading' AND lease_until > unixepoch() AND token_exp > unixepoch()
        AND charged_bytes >= ?7 AND EXISTS (
          SELECT 1 FROM scopes s, deployment d WHERE s.scope_id = generations.scope_id
            AND s.policy_version = generations.policy_version AND s.enabled = 1 AND s.writes_enabled = 1
            AND d.enabled = 1 AND d.writes_enabled = 1 AND s.charged_bytes <= s.byte_limit AND d.charged_bytes <= d.byte_limit
        ) AND (?4 IS NULL OR EXISTS (
          SELECT 1 FROM generations source WHERE source.scope_id = generations.scope_id
            AND source.blob_object = ?3 AND source.state = 'ready' AND source.expires_at > unixepoch()
        )) RETURNING generation_id`)
          .bind(
            binary(key),
            generation.blob_id,
            generation.blob_object,
            shared?.uploaded_at ?? null,
            generation.value_size,
            generation.blob_size,
            actual,
            generation.generation_id,
          ),
      ]),
      stats,
    );
  } catch {
    unavailable();
  }
  if (results[0]?.results.length !== 1) throw new HttpError(503, 'publication_guard');
}

export async function abandon(db: D1Database, id: string): Promise<void> {
  // Keep charges during the grace period for R2 operations that finish late.
  await db
    .prepare(`UPDATE generations SET lease_until = min(lease_until, unixepoch()), gc_after = min(gc_after, unixepoch() + ?)
    WHERE generation_id = ? AND state = 'uploading'`)
    .bind(GRACE_SECONDS, id)
    .run();
}

// R2 binding errors read "<operation>: <message> (<code>)". Code 10024 (NoSuchUpload) means the
// multipart upload no longer exists.
function uploadGone(error: unknown): boolean {
  return error instanceof Error && error.message.endsWith('(10024)');
}

export async function cleanup(env: Env): Promise<void> {
  const limit = Number(env.GC_BATCH_SIZE);
  if (!Number.isInteger(limit) || limit < 1 || limit > 256)
    throw new Error('Invalid GC batch size');
  const claim = crypto.randomUUID();
  const claimed =
    await env.INDEX.prepare(`UPDATE generations SET state = 'deleting', gc_claim = ?, gc_after = unixepoch() + 600
    WHERE generation_id IN (SELECT generation_id FROM generations WHERE gc_after <= unixepoch() ORDER BY gc_after LIMIT ?)
    RETURNING generation_id, value_object, blob_object, blob_id, upload_id`)
      .bind(claim, limit)
      .all<{
        generation_id: string;
        value_object: string;
        blob_object: string;
        blob_id: string | null;
        upload_id: string | null;
      }>();
  let deleted = 0;
  for (const generation of claimed.results) {
    try {
      // A recorded upload may already be complete, aborted, or gone: R2 doesn't check that a
      // resumed upload still exists. Only an error that confirms this lets deletion go on. Any
      // other failure keeps the generation, its charge, and its upload ID for the next retry.
      if (generation.upload_id)
        await env.ARTIFACTS.resumeMultipartUpload(generation.blob_object, generation.upload_id)
          .abort()
          .catch((error: unknown) => {
            if (!uploadGone(error)) throw error;
          });
      // A generation costs at most three subrequests: the abort or the hand-over, the object
      // delete, and the row delete. With the claim, a batch of 16 makes 49 of the 50 that Workers
      // Free allows. D1 counts a batch as one query.
      const objects = [generation.value_object];
      if (!(await handOver(env.INDEX, generation))) objects.push(generation.blob_object);
      await env.ARTIFACTS.delete(objects);
      // FK deletion only removes entries still selecting this generation.
      await env.INDEX.prepare(
        `DELETE FROM generations WHERE generation_id = ? AND state = 'deleting' AND gc_claim = ?`,
      )
        .bind(generation.generation_id, claim)
        .run();
      deleted++;
    } catch {
      console.warn(
        JSON.stringify({
          operation: 'cleanup',
          error: 'deletion_failed',
          generation: generation.generation_id,
        }),
      );
    }
  }
  console.log(JSON.stringify({ operation: 'cleanup', claimed: claimed.results.length, deleted }));
}

// Whether another published generation still names the claimed generation's blob object. That one
// then takes over the object's charge, and the object stays. A store can add a generation to an
// object only while a live one names it, and a claimed generation is no longer live, so an object
// that no published generation names stays that way and can be deleted.
async function handOver(
  db: D1Database,
  generation: { generation_id: string; blob_object: string; blob_id: string | null },
): Promise<boolean> {
  // Only a published blob has an ID, and only a blob with an ID can be shared.
  if (generation.blob_id === null) return false;
  const others = `SELECT generation_id FROM generations
    WHERE blob_object = ?2 AND generation_id != ?1 AND state IN ('ready', 'retired')`;
  const [heir] = await db.batch([
    db
      .prepare(`UPDATE generations SET charged_bytes = charged_bytes +
        (SELECT charged_bytes - value_size FROM generations WHERE generation_id = ?1)
      WHERE generation_id = (${others} ORDER BY gc_after DESC LIMIT 1) RETURNING generation_id`)
      .bind(generation.generation_id, generation.blob_object),
    db
      .prepare(
        `UPDATE generations SET charged_bytes = value_size WHERE generation_id = ?1 AND EXISTS (${others})`,
      )
      .bind(generation.generation_id, generation.blob_object),
  ]);
  return heir!.results.length > 0;
}
