import { cborString, decodeFetch, header, hex, unhex } from './cbor.ts';
import { dropEntries, recordUse, selectEntries, type Entry } from './database.ts';
import { badRequest, HttpError, unavailable } from './errors.ts';
import { FETCH_ENTRIES, type Limits } from './limits.ts';
import { parameters } from './multipart.ts';
import type { Observations } from './observations.ts';
import { contentLength, Deadline, readBody } from './streams.ts';

// The keys a fetch answers, with their entries. The server reads the keys in the request's order
// and stops before a key whose entries would take the answer past its budget, in bytes of values
// or in entries. A key it leaves out gets no item, like a key that holds no entry. The first key
// with entries is always answered, so a fetch whose keys hold entries never comes back empty.
export function answered(
  keys: Uint8Array[],
  rows: Entry[],
  byteBudget: number,
): { key: Uint8Array; entries: Entry[] }[] {
  const byKey = new Map<string, Entry[]>();
  for (const row of rows) {
    const entries = byKey.get(row.key) ?? [];
    // A namespace that lowered `entries_per_key` can still hold more of a key.
    if (entries.length < row.entries_per_key) entries.push(row);
    byKey.set(row.key, entries);
  }
  const results: { key: Uint8Array; entries: Entry[] }[] = [];
  let bytes = 0;
  let count = 0;
  for (const key of keys) {
    const entries = byKey.get(hex(key));
    if (!entries) continue;
    const size = entries.reduce((sum, entry) => sum + entry.value_size, 0);
    if (count && (bytes + size > byteBudget || count + entries.length > FETCH_ENTRIES)) break;
    results.push({ key, entries });
    bytes += size;
    count += entries.length;
  }
  return results;
}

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
  if (parameters(request.headers.get('Content-Type') ?? '').type !== 'application/cbor')
    badRequest();
  contentLength(request, limits.fetch);
  const body = await readBody(request.body, limits.fetch, deadline);
  stats.request_bytes = body.length;
  const { keys } = decodeFetch(body, limits);
  await admit(keys.length);
  // One row more than an answer holds: the statement stops at the key that the answer would stop
  // before, and that key's rows show `answered` that it doesn't fit.
  const { entries: rows, read } = await deadline.run(
    selectEntries(env.INDEX, scope, keys, FETCH_ENTRIES + 1, stats),
  );
  let results = answered(keys.slice(0, read), rows, limits.answer);
  let entries = results.flatMap((result) => result.entries);
  if (!entries.length) throw new HttpError(404, 'miss');

  // An entry whose row holds its value came with it. The others each cost a read of R2.
  const stored = entries.filter((entry) => entry.value === null);
  stats.r2_operations += stored.length;
  const settled = await deadline
    .run(Promise.allSettled(stored.map((entry) => env.ARTIFACTS.get(entry.value_object))))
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
        (result.value !== null && result.value.size !== stored[i]!.value_size),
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
    if (result.status === 'fulfilled' && result.value) objects.set(stored[i]!, result.value);
  });
  const missing = stored.filter((entry) => !objects.has(entry));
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
      result.entries = result.entries.filter((entry) => entry.value !== null || objects.has(entry));
    results = results.filter((result) => result.entries.length);
    entries = results.flatMap((result) => result.entries);
    if (!entries.length) throw new HttpError(404, 'miss');
  }

  // A fetch that returns an entry is a use of it. The write comes after the response, and only for
  // the entries whose recorded use is a day old.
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

  // { results: [{ key, entries: [{ value, blob }] }] }. A value that is an object streams from R2,
  // so a response with many large values isn't held in memory. The values that rows hold are 4 KiB
  // each at most.
  const parts: (Uint8Array | ReadableStream<Uint8Array>)[] = [
    header(5, 1),
    ...cborString('results'),
    header(4, results.length),
  ];
  for (const result of results) {
    parts.push(header(5, 2), ...cborString('key'), ...cborString(result.key));
    parts.push(...cborString('entries'), header(4, result.entries.length));
    for (const entry of result.entries) {
      parts.push(header(5, 2), ...cborString('value'), header(2, entry.value_size));
      parts.push(entry.value === null ? objects.get(entry)!.body : unhex(entry.value));
      parts.push(...cborString('blob'));
      if (entry.blob === null) parts.push(Uint8Array.of(246));
      else parts.push(...cborString(entry.blob));
    }
  }
  // The parts held in memory, and the objects still to stream.
  const length =
    parts.reduce((sum, part) => sum + (part instanceof Uint8Array ? part.length : 0), 0) +
    entries.reduce((sum, entry) => sum + (entry.value === null ? entry.value_size : 0), 0);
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

// Write `parts` in order, copying each stream's chunks. If the client cancels the response, the
// writable errors: the stream being copied is cancelled, so a pending read can't keep it open, and
// so are the streams not reached yet.
export async function pump(
  parts: (Uint8Array | ReadableStream<Uint8Array>)[],
  writable: WritableStream<Uint8Array>,
): Promise<void> {
  const writer = writable.getWriter();
  let active: ReadableStreamDefaultReader<Uint8Array> | undefined;
  writer.closed.catch(() => active?.cancel().catch(() => {}));
  let next = 0;
  try {
    for (; next < parts.length; next++) {
      const part = parts[next]!;
      if (part instanceof Uint8Array) {
        await writer.write(part);
        continue;
      }
      active = part.getReader();
      for (;;) {
        const { done, value } = await active.read();
        if (done) break;
        await writer.write(value);
      }
      active = undefined;
    }
    await writer.close();
  } catch (error) {
    // A truncated body fails the client's CBOR decoding, which it treats as a failed read.
    await writer.abort(error).catch(() => {});
    await active?.cancel().catch(() => {});
    for (const part of parts.slice(next + 1))
      if (!(part instanceof Uint8Array)) await part.cancel().catch(() => {});
  }
}
