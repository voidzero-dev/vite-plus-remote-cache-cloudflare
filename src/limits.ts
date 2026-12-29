export const MiB = 1024 * 1024;
export const LEASE_SECONDS = 15 * 60;
// How long an object outlives the record that named it, and an upload its lease. A fetch or a
// download that selected the object can still read it. The triggers in the migration use the same
// number.
export const GRACE_SECONDS = 10 * 60;
// How long an entry exists after its recorded use: its namespace's retention, and half of it
// again. A fetch leaves a use unrecorded while the recorded one is less than half a retention old,
// so the half keeps every entry for a whole retention after its last use.
function keptSeconds(retentionSeconds: number): number {
  return retentionSeconds + Math.floor(retentionSeconds / 2);
}
// The same in SQL, for a row `s` of `scopes`.
export const KEPT = `(s.retention_seconds + s.retention_seconds / 2)`;
// Objects of this version live under a prefix that no namespace's name can equal, apart from the
// objects of earlier versions, which the bucket's lifecycle rules delete by namespace prefix.
export const OBJECT_PREFIX = 'v2_/';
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
// A store states its key and its blob's name in these headers, and its body is its value.
export const KEY_HEADER = 'VP-Remote-Cache-Key';
export const BLOB_HEADER = 'VP-Remote-Cache-Blob';
// A fetch reads at most this many keys, the first ones it names. Each is a bound parameter of one
// D1 statement, which takes 100.
export const FETCH_KEYS = 64;
// A fetch answers with at most this many entries, unless its first key with entries holds more.
// Each entry costs an R2 read. The statement that reads a fetch's keys returns one row more and
// stops.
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
  // A store's body is its value.
  value: 4 * MiB,
  fetch: 128 * 1024,
  // The bytes of values in a fetch's answer. The first key with entries is answered whatever its
  // size, and a later key is left out when its entries would take the answer past this.
  answer: 8 * MiB,
  // An upload's body is its blob.
  blob: 64 * MiB,
  // A store whose value is at most this long reserves no bytes and writes no row before its
  // entry, which saves two written rows and a round trip to D1. Until it publishes, its bytes are
  // outside the namespace's byte limit.
  // - The default is the value limit: no store reserves, and only an upload does. `vp run`
  //   compresses its values since Vite+ 1.6.0: RFC 0003 measured 9.1 KB at the median, 123 KB at
  //   the 90th percentile and 191 KB at most. A length of 64 KiB would leave the two rows and the
  //   round trip to the longer ones.
  // - A deployment that lowers it makes a store of a longer value reserve its length first: the
  //   byte limits then hold while the store is in flight, and Cron finds the object of a store
  //   that failed.
  // - Such a store reserves its length and makes no room when it names a blob: the entries that
  //   leave could be the last to name the blob. Its publication makes the room, as by default.
  //   Until then the byte limits can be exceeded by the values of such stores.
  unreserved: 4 * MiB,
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
  if (result.fetch < result.key + 128)
    throw new Error('The fetch limit must hold a key of the key limit and its framing');
  return result;
}
