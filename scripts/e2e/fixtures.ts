import { createHash, randomUUID } from 'node:crypto';
import { objectName } from '../../src/database.ts';

export type Row = Record<string, unknown>;
export interface Admin {
  sql(sql: string, params?: (string | number | null)[]): Promise<Row[]>;
  put(key: string, value: Uint8Array): Promise<void>;
  delete(key: string): Promise<void>;
  exists(key: string): Promise<boolean>;
  // Every object of the bucket.
  list(): Promise<string[]>;
}

export function bytes(value: string): Uint8Array {
  return new TextEncoder().encode(value);
}
// The REST fixture loader uses generated hexadecimal SQL literals for binary fields.
// This conversion accepts bytes only, never SQL or HTTP input.
export function sqlBytes(value: Uint8Array): string {
  return `X'${Buffer.from(value).toString('hex')}'`;
}
export function digest(value: Uint8Array): string {
  return createHash('sha256').update(value).digest('hex');
}
// The name the client gives an archive: `sha256-` and the hex SHA-256 of its bytes.
export function blobName(value: Uint8Array): string {
  return `sha256-${digest(value)}`;
}

export interface Fixture {
  key: Uint8Array;
  value: Uint8Array;
  blob: Uint8Array | undefined;
  blobName: string | null;
  valueObject: string;
  blobObject: string;
}

// Add an entry to the key `label`, as a store does: no test endpoint or signing-key bypass exists.
// The objects are written before the rows that name them, so a fetch never finds an entry whose
// value is missing.
export async function seed(
  admin: Admin,
  scope: string,
  label: string,
  value: Uint8Array,
  blob?: Uint8Array,
): Promise<Fixture> {
  const id = randomUUID();
  const key = bytes(label);
  const valueObject = objectName(scope, id, 'value');
  const blobObject = objectName(scope, id, 'blob');
  const name = blob === undefined ? null : blobName(blob);
  await admin.put(valueObject, value);
  // No trigger charges an inserted row. Charge the namespace as a publication does: for the entry,
  // its value, and the blob's bytes less the bytes that the name held before.
  await admin.sql(
    `UPDATE scopes SET entry_count = entry_count + 1,
      charged_bytes = charged_bytes + ?2 + CASE WHEN ?4 IS NULL THEN 0 ELSE ?4 - coalesce((
        SELECT b.size FROM blobs b WHERE b.scope_id = ?1 AND b.name = ?3), 0) END
    WHERE scope_id = ?1`,
    [scope, value.length, name, blob === undefined ? null : blob.length],
  );
  if (blob !== undefined) {
    await admin.put(blobObject, blob);
    // New bytes for a name the namespace holds move the name to the new object.
    await admin.sql(
      `INSERT INTO blobs (scope_id, name, object, size, stored_at) VALUES (?, ?, ?, ?, unixepoch())
    ON CONFLICT (scope_id, name) DO UPDATE
      SET object = excluded.object, size = excluded.size, stored_at = excluded.stored_at`,
      [scope, name, blobObject, blob.length],
    );
  }
  await admin.sql(
    `INSERT INTO entries (scope_id, key, seq, value_object, value_size, blob, used_at)
    SELECT ?1, ${sqlBytes(key)},
      (SELECT coalesce(max(seq), 0) + 1 FROM entries WHERE scope_id = ?1 AND key = ${sqlBytes(key)}),
      ?2, ?3, ?4, unixepoch()`,
    [scope, valueObject, value.length, name],
  );
  return { key, value, blob, blobName: name, valueObject, blobObject };
}

// An entry whose recorded use is a retention and a half old is gone for a fetch. Cron
// deletes it once it has been gone for the grace period, which a last use of 0 has: the next runs
// delete its row with its value object, and its blob with the last entry that names it. An upload
// loses its lease, whether its bytes are on their way or wait for a store to name them, and so
// does a store that reserved, on a deployment that lowered `unreserved`: Cron removes each after
// the grace period.
// Rows that an earlier run retired are left alone, so a run writes only its own: an entry whose
// last use is 0, and an upload whose lease has ended.
export async function retireTestData(admin: Admin): Promise<void> {
  await admin.sql(
    `UPDATE entries SET used_at = 0 WHERE scope_id IN ('e2e', 'other') AND used_at > 0`,
  );
  await admin.sql(`UPDATE uploads SET lease_until = unixepoch()
    WHERE scope_id IN ('e2e', 'other') AND lease_until > unixepoch()`);
}

export function seedManual(admin: Admin, deployment: string): Promise<Fixture> {
  return seed(
    admin,
    'manual',
    'manual-verification',
    bytes(`deployment:${deployment}`),
    bytes('Public remote cache verification blob\n'),
  );
}
