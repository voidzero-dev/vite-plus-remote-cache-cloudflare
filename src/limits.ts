export const MiB = 1024 * 1024;
export const PART_SIZE = 5 * MiB;
export const LEASE_SECONDS = 15 * 60;
export const GRACE_SECONDS = 10 * 60;
// The version of the HTTP API in docs/README.md, stated in `VP-Remote-Cache-Protocol`.
export const PROTOCOL_VERSION = 2;
export const PROTOCOL_HEADER = 'VP-Remote-Cache-Protocol';
// A fetch answers from at most this many partitions.
export const ACCEPT_LIMIT = 8;
// The entries a fetch returns at most, from the `FETCH_ENTRY_LIMIT` variable. Each entry costs an R2
// read. The `free` profile sets 40, which fits the 50 subrequests Workers Free allows a request, and
// a deployment without the variable gets that. The `paid` profile sets 128, every entry of 8
// partitions at the largest `entries_per_key`. The runtime starts six reads at a time and queues
// the rest until a read's response headers arrive.
export function fetchEntryLimit(raw: string | undefined): number {
  const limit = raw === undefined ? 40 : Number(raw);
  if (!Number.isInteger(limit) || limit < 1 || limit > 128)
    throw new Error('Invalid fetch entry limit');
  return limit;
}
// An entry stored with the ID of a blob shares the blob's object while the object is younger than
// this. The bucket's lifecycle rule deletes an object two days after the longest retention, counted
// from its upload, so a younger object outlives the new entry. An older one is copied.
export const SHARE_SECONDS = 24 * 60 * 60;

export const defaults = {
  key: 16 * 1024,
  value: 4 * MiB,
  metadata: 5 * MiB,
  fetch: 40 * 1024,
  blob: 64 * MiB,
  store: 72 * MiB,
  headers: 8 * 1024,
  deadlineMs: 120_000,
};
export type Limits = typeof defaults;

export function limitsFrom(raw: string): Limits {
  const input: unknown = JSON.parse(raw);
  if (!input || typeof input !== 'object' || Array.isArray(input))
    throw new Error('Invalid limits');
  const result = { ...defaults };
  for (const [name, value] of Object.entries(input)) {
    if (
      !(name in defaults) ||
      !Number.isSafeInteger(value) ||
      value <= 0 ||
      value > defaults[name as keyof Limits]
    ) {
      throw new Error('Limits must be positive integers no larger than the tested defaults');
    }
    result[name as keyof Limits] = value;
  }
  if (
    result.metadata < 2 * result.key + result.value + 128 ||
    result.fetch < 2 * result.key + 128 ||
    result.store < result.metadata + result.blob + 1024
  ) {
    throw new Error('Envelope limits must accommodate field limits and framing');
  }
  return result;
}
