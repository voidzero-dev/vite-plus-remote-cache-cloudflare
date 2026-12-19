export const MiB = 1024 * 1024;
export const PART_SIZE = 5 * MiB;
export const LEASE_SECONDS = 15 * 60;
// How long an object outlives the record that named it, and an upload its lease. A fetch or a
// download that selected the object can still read it. The triggers in the migration use the same
// number.
export const GRACE_SECONDS = 10 * 60;
// R2 deletes an object this long after its creation, whatever names it: the bucket's lifecycle
// rule for the object's namespace. The rule is the backstop for an object that no row names, which
// Cron never finds. A namespace with a longer retention keeps its objects two days past it, so an
// entry that nothing uses expires before R2 takes its objects.
export const OBJECT_AGE_SECONDS = 30 * 24 * 60 * 60;
export const OBJECT_AGE_MARGIN_SECONDS = 2 * 24 * 60 * 60;
export function objectAge(retentionSeconds: number): number {
  return Math.max(OBJECT_AGE_SECONDS, retentionSeconds + OBJECT_AGE_MARGIN_SECONDS);
}
// The version of the HTTP API in docs/README.md, stated in `VP-Remote-Cache-Protocol`.
export const PROTOCOL_VERSION = 2;
export const PROTOCOL_HEADER = 'VP-Remote-Cache-Protocol';
// A fetch reads at most this many keys, the first ones it names. Each is a bound parameter of one
// D1 statement, which takes 100.
export const FETCH_KEYS = 64;
// A fetch answers with at most this many entries, unless its first key with entries holds more.
// Each entry costs an R2 read.
export const FETCH_ENTRIES = 128;
// A fetch that returns an entry counts as a use of it. The use is recorded when the recorded time
// is this old, so an entry costs at most one write a day however many fetches return it. A
// namespace whose retention is under a week records a use after a seventh of the retention.
export const USE_SECONDS = 24 * 60 * 60;
// A cleanup run deletes at most this many R2 objects, which is what one R2 delete call takes.
export const GARBAGE_BATCH = 1000;
// A blob's name is the client's choice, within what a URL path segment carries unescaped.
export const BLOB_NAME = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/;

export const defaults = {
  key: 1024,
  value: 4 * MiB,
  metadata: 5 * MiB,
  fetch: 128 * 1024,
  // The bytes of values in a fetch's answer. The first key with entries is answered whatever its
  // size, and a later key is left out when its entries would take the answer past this.
  answer: 8 * MiB,
  blob: 64 * MiB,
  store: 72 * MiB,
  // A store whose request is at most this long reserves no bytes before it writes: its upload
  // charges the namespace nothing, which saves two written rows. Until it publishes, or until Cron
  // removes what a failed one left, these bytes are outside the namespace's byte limit.
  unreserved: 64 * 1024,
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
      !Object.hasOwn(defaults, name) ||
      !Number.isSafeInteger(value) ||
      value <= 0 ||
      value > defaults[name as keyof Limits]
    ) {
      throw new Error('Limits must be positive integers no larger than the tested defaults');
    }
    result[name as keyof Limits] = value;
  }
  if (
    result.metadata < result.key + result.value + 128 ||
    result.fetch < result.key + 128 ||
    result.store < result.metadata + result.blob + 1024
  ) {
    throw new Error('Envelope limits must accommodate field limits and framing');
  }
  return result;
}
