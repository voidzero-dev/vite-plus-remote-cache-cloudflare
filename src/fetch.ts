import { cborString, decodeFetch, header } from './cbor.ts';
import { dropEntries, recordUse, selectEntries, type Entry } from './database.ts';
import { badRequest, HttpError, unavailable } from './errors.ts';
import { FETCH_ENTRIES, type Limits } from './limits.ts';
import { mediaType } from './media.ts';
import type { Observations } from './observations.ts';
import { contentLength, Deadline, readBody } from './streams.ts';

// The keys a fetch answers, with their entries. The server reads the keys in the request's order
// and stops before a key whose entries would take the answer past its budget, in bytes of values
// or in entries. A key it leaves out gets no item, like a key that holds no entry. The first key
// with entries is always answered, so a fetch whose keys hold entries never comes back empty.
// A key is in lowercase hex, as in `Entry`.
export function answered(
  keys: string[],
  rows: Entry[],
  byteBudget: number,
): { key: string; entries: Entry[] }[] {
  const byKey = new Map<string, Entry[]>();
  for (const row of rows) {
    const entries = byKey.get(row.key) ?? [];
    // A namespace that lowered `entries_per_key` can still hold more of a key.
    if (entries.length < row.entries_per_key) entries.push(row);
    byKey.set(row.key, entries);
  }
  const results: { key: string; entries: Entry[] }[] = [];
  let bytes = 0;
  let count = 0;
  for (const key of keys) {
    const entries = byKey.get(key);
    if (!entries) continue;
    const size = entries.reduce((sum, entry) => sum + entry.value_size, 0);
    if (count && (bytes + size > byteBudget || count + entries.length > FETCH_ENTRIES)) break;
    results.push({ key, entries });
    bytes += size;
    count += entries.length;
  }
  return results;
}

// A value up to this size is read whole into the answer. A longer one is piped from R2.
const SMALL_VALUE = 64 * 1024;

// How long a fetch's body may take to arrive. The fetch holds a slot meanwhile, and the read limit
// counts it only afterwards. Another read waits 10 seconds for a slot, so 32 bodies that never end
// delay it, where a fetch's whole deadline of 15 seconds would refuse it. In 5 seconds the longest
// body, 128 KiB, arrives over a link of 210 kbit/s.
const BODY_MS = 5000;

export async function fetchEntries(
  request: Request,
  env: Pick<Env, 'INDEX' | 'ARTIFACTS'>,
  ctx: Pick<ExecutionContext, 'waitUntil'>,
  scope: string,
  limits: Limits,
  deadline: Deadline,
  stats: Observations,
  // Admits the fetch as a read of this many keys, or throws. It runs before any row is read.
  admit: (keys: number) => Promise<void> = async () => {},
): Promise<Response> {
  if (mediaType(request.headers.get('Content-Type') ?? '') !== 'application/cbor') badRequest();
  contentLength(request, limits.fetch);
  const arrival = new Deadline(BODY_MS, deadline.abortSignal);
  const body = await readBody(request.body, limits.fetch, arrival)
    .catch((error: unknown) => {
      // The body failed: its client left.
      if (error instanceof HttpError) throw error;
      unavailable();
    })
    .finally(() => arrival.dispose());
  stats.request_bytes = body.length;
  const { keys: bytes } = decodeFetch(body, limits);
  const keys = [...bytes.keys()];
  await admit(keys.length);
  // One row more than an answer holds: the statement stops at the key that the answer would stop
  // before, and that key's rows show `answered` that it doesn't fit.
  const { entries: rows, read } = await deadline.run(
    selectEntries(env.INDEX, scope, keys, FETCH_ENTRIES + 1, stats),
  );
  let results = answered(keys.slice(0, read), rows, limits.answer);
  let entries = results.flatMap((result) => result.entries);
  if (!entries.length) throw new HttpError(404, 'miss');

  stats.r2_operations += entries.length;
  const settled = await deadline
    .run(Promise.allSettled(entries.map((entry) => env.ARTIFACTS.get(entry.value_object))))
    .catch(() => unavailable());
  // Check every value before responding. A read that failed or an object of another size is a
  // fault, and the fetch fails as a whole: `503`.
  // The check compares an object with its recorded size alone. `limits.value` bounds the value a
  // store sends, and an operator can lower it while the namespace holds larger values. A fetch
  // returns such a value whole: a `503` for it would fail every fetch that names its key until the
  // entry expires. `answered` already held the answer to its budget by the recorded sizes.
  if (
    settled.some(
      (result, i) =>
        result.status === 'rejected' ||
        (result.value !== null && result.value.size !== entries[i]!.value_size),
    )
  ) {
    for (const result of settled)
      if (result.status === 'fulfilled') result.value?.body.cancel().catch(() => {});
    unavailable();
  }
  // An object that R2 says doesn't exist is a record that was dropped: a restored database, or an
  // object removed by hand. The entry is left out, like one that expired, and its row goes after
  // the response. Left in place, it would fail every fetch that names its key.
  const objects = new Map<Entry, R2ObjectBody>();
  settled.forEach((result, i) => {
    if (result.status === 'fulfilled' && result.value) objects.set(entries[i]!, result.value);
  });
  const missing = entries.filter((entry) => !objects.has(entry));
  if (missing.length) {
    ctx.waitUntil(
      dropEntries(
        env.INDEX,
        scope,
        results.map((result) => result.key),
        missing.map((entry) => entry.value_object),
      ).catch(() => {
        console.warn(JSON.stringify({ operation: 'fetch', error: 'drop_missing_failed' }));
      }),
    );
    for (const result of results)
      result.entries = result.entries.filter((entry) => objects.has(entry));
    results = results.filter((result) => result.entries.length);
    entries = results.flatMap((result) => result.entries);
    if (!entries.length) throw new HttpError(404, 'miss');
  }

  // A fetch that returns an entry is a use of it. The write comes after the response, and only for
  // the entries whose recorded use is `USE_AFTER` old.
  const stale = results.filter((result) => result.entries.some((entry) => entry.stale));
  if (stale.length)
    ctx.waitUntil(
      recordUse(
        env.INDEX,
        scope,
        stale.map((result) => result.key),
        entries.filter((entry) => entry.stale).map((entry) => `${entry.key}:${entry.seq}`),
      ).catch(() => {
        console.warn(JSON.stringify({ operation: 'fetch', error: 'record_use_failed' }));
      }),
    );

  // A small value is read whole and written with the bytes around it. Piped on its own, each
  // object costs a turn of the runtime's pipe, which outweighs the copy of a few KiB: 128 values
  // of 2 KiB took 13 to 24 ms of CPU piped in local workerd. `answered` bounds what an answer
  // holds, so these values are at most `limits.answer` bytes together, or one key's entries.
  const small = entries.filter((entry) => entry.value_size <= SMALL_VALUE);
  const buffers = await deadline
    .run(Promise.all(small.map((entry) => objects.get(entry)!.arrayBuffer())))
    .catch(() => {
      for (const object of objects.values()) object.body.cancel().catch(() => {});
      unavailable();
    });
  const whole = new Map(small.map((entry, i) => [entry, new Uint8Array(buffers[i]!)]));

  // { results: [{ key, entries: [{ value, blob }] }] }. A larger value streams from R2, so a
  // response with many large values isn't held in memory.
  const parts: (Uint8Array | ReadableStream<Uint8Array>)[] = [
    header(5, 1),
    ...cborString('results'),
    header(4, results.length),
  ];
  for (const result of results) {
    parts.push(header(5, 2), ...cborString('key'), ...cborString(bytes.get(result.key)!));
    parts.push(...cborString('entries'), header(4, result.entries.length));
    for (const entry of result.entries) {
      parts.push(header(5, 2), ...cborString('value'), header(2, entry.value_size));
      parts.push(whole.get(entry) ?? objects.get(entry)!.body);
      parts.push(...cborString('blob'));
      if (entry.blob === null) parts.push(Uint8Array.of(246));
      else parts.push(...cborString(entry.blob));
    }
  }
  const length =
    parts.reduce((sum, part) => sum + (part instanceof Uint8Array ? part.length : 0), 0) +
    entries.reduce((sum, entry) => sum + (whole.has(entry) ? 0 : entry.value_size), 0);
  const stream = new FixedLengthStream(length);
  ctx.waitUntil(pump(parts, stream.writable));
  return new Response(stream.readable, {
    headers: {
      'Content-Type': 'application/cbor',
      'Content-Length': String(length),
      'Cache-Control': 'no-store',
    },
  });
}

// Write `parts` in order. A stream is piped, so the runtime copies an object's bytes from R2 to the
// response and no chunk of a value passes through JS: a value read and written chunk by chunk
// cost 6 to 7 ms of CPU per MiB in local workerd. The bytes between two streams are one write.
// If the client cancels the response, the writable errors: the pipe in progress cancels its
// stream, and the streams not reached yet are cancelled here.
export async function pump(
  parts: (Uint8Array | ReadableStream<Uint8Array>)[],
  writable: WritableStream<Uint8Array>,
): Promise<void> {
  const steps: (Uint8Array | ReadableStream<Uint8Array>)[] = [];
  let run: Uint8Array[] = [];
  const flush = () => {
    if (!run.length) return;
    const joined = new Uint8Array(run.reduce((sum, bytes) => sum + bytes.length, 0));
    let at = 0;
    for (const bytes of run) {
      joined.set(bytes, at);
      at += bytes.length;
    }
    steps.push(joined);
    run = [];
  };
  for (const part of parts) {
    if (part instanceof Uint8Array) run.push(part);
    else {
      flush();
      steps.push(part);
    }
  }
  flush();
  // The joined copies replace the bytes. A client that doesn't read its answer would make the
  // isolate hold both.
  parts.length = 0;
  let next = 0;
  try {
    for (; next < steps.length; next++) {
      const step = steps[next]!;
      if (step instanceof Uint8Array) {
        const writer = writable.getWriter();
        try {
          await writer.write(step);
        } finally {
          writer.releaseLock();
        }
      } else await step.pipeTo(writable, { preventClose: true });
    }
    await writable.getWriter().close();
  } catch (error) {
    // A truncated body fails the client's CBOR decoding, which it treats as a failed read.
    await writable.abort(error).catch(() => {});
    for (const step of steps.slice(next))
      if (!(step instanceof Uint8Array)) await step.cancel().catch(() => {});
  }
}
