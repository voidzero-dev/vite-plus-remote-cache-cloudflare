export const MiB = 1024 * 1024;
export const PART_SIZE = 5 * MiB;
export const LEASE_SECONDS = 15 * 60;
// How long an object outlives the record that named it, and an upload its lease. A fetch or a
// download that selected the object can still read it. The triggers in the migration use the same
// number.
export const GRACE_SECONDS = 10 * 60;
// How long an entry exists after its recorded use: its namespace's retention, and half of it
// again. A fetch leaves a use unrecorded while the recorded one is less than half a retention old,
// so the half keeps every entry for a whole retention after its last use. The SQL in
// `database.ts` computes the same number.
export function keptSeconds(retentionSeconds: number): number {
  return retentionSeconds + Math.floor(retentionSeconds / 2);
}
// R2 deletes an object this long after its creation, whatever names it: the bucket's lifecycle
// rule for the object's namespace. The rule is the backstop for an object that no row names, which
// Cron never finds. A namespace whose entries exist for longer keeps its objects two days past
// that, so an entry that nothing uses expires before R2 takes its objects.
// - The rule also takes the objects of entries in use, and each such entry costs a store and a
//   run of its task. 90 days make that once a quarter for an entry in constant use.
// - An object that no row names stays for the 90 days, outside the byte limits.
export const OBJECT_AGE_SECONDS = 90 * 24 * 60 * 60;
export const OBJECT_AGE_MARGIN_SECONDS = 2 * 24 * 60 * 60;
export function objectAge(retentionSeconds: number): number {
  return Math.max(OBJECT_AGE_SECONDS, keptSeconds(retentionSeconds) + OBJECT_AGE_MARGIN_SECONDS);
}
// The version of the HTTP API in docs/README.md, stated in `VP-Remote-Cache-Protocol`.
export const PROTOCOL_VERSION = 2;
export const PROTOCOL_HEADER = 'VP-Remote-Cache-Protocol';
// A fetch reads at most this many keys, the first ones it names. Each is a bound parameter of one
// D1 statement, which takes 100.
export const FETCH_KEYS = 64;
// A fetch answers with at most this many entries, unless its first key with entries holds more.
// Each entry whose value is an R2 object costs an R2 read. The statement that reads a fetch's keys
// returns one row more and stops, so it holds 129 values of `inline` bytes at most.
export const FETCH_ENTRIES = 128;
// A fetch that returns an entry counts as a use of it. In a namespace within a fifth of a limit,
// the use is recorded when the recorded time is this old, or a seventh of a retention under a
// week: the namespace is about to drop its least recently used entries, and their order follows
// the recorded times. A namespace with room records a use after half its retention, which is all
// that expiry needs.
export const USE_SECONDS = 24 * 60 * 60;
// A store that finds the deployment within a fifth of a limit records the time, unless the
// recorded time is younger than this: one written row an hour at most.
export const NEAR_LIMIT_SECONDS = 60 * 60;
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
  // A store whose request is at most this long reserves no bytes and writes no row before its
  // entry, which saves two written rows and a round trip to D1. Until it publishes, its bytes are
  // outside the namespace's byte limit.
  unreserved: 64 * 1024,
  // A value of at most this many bytes lives in its entry's row in D1, and a longer one in an R2
  // object. A store of such a value writes no object for it, a fetch reads it with the row, and
  // the entry leaves without an object to delete.
  // - 4 KiB holds an index entry, whose selector is 2 KiB at most, and D1 bills a row the same
  //   whatever its size.
  // - The database holds the bytes: up to 4.7 KiB an entry, 95 MB for 20,000 entries. A deployment
  //   whose database nears its size limit lowers this, and 0 puts every value that has bytes in
  //   R2. An entry keeps its value where its store put it.
  inline: 4 * 1024,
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
      // `inline` alone takes 0, which keeps the bytes of every value out of the database.
      value < (name === 'inline' ? 0 : 1) ||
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
