import { cborString, decodeFetch, header } from './cbor.ts';
import { selectEntries } from './database.ts';
import { badRequest, HttpError, unavailable } from './errors.ts';
import { ACCEPT_LIMIT, fetchEntryLimit, type Limits } from './limits.ts';
import { parameters } from './multipart.ts';
import type { Observations } from './observations.ts';
import { contentLength, Deadline, readBody } from './streams.ts';

// The partitions a fetch answers from: the ones `accept` names, each once, in its order. A request
// without the field reads `protected` alone, so a client that names no partition never reads a pull
// request's entry. A name that isn't a partition's is skipped, as are the names past the limit.
export function acceptedPartitions(accept: string[] | null): string[] {
  if (accept === null) return ['protected'];
  const partitions: string[] = [];
  for (const name of accept) {
    if (partitions.length === ACCEPT_LIMIT) break;
    if (/^(?:protected|(?:shared|queue):.+)$/s.test(name) && !partitions.includes(name))
      partitions.push(name);
  }
  return partitions;
}

export async function fetchMetadata(
  request: Request,
  env: Pick<Env, 'INDEX' | 'ARTIFACTS'> & Partial<Pick<Env, 'FETCH_ENTRY_LIMIT'>>,
  ctx: Pick<ExecutionContext, 'waitUntil'>,
  scope: string,
  limits: Limits,
  deadline: Deadline,
  stats: Observations,
): Promise<Response> {
  const entryLimit = fetchEntryLimit(env.FETCH_ENTRY_LIMIT);
  if (parameters(request.headers.get('Content-Type') ?? '').type !== 'application/cbor')
    badRequest();
  contentLength(request, limits.fetch);
  const body = await readBody(request.body, limits.fetch, deadline);
  stats.request_bytes = body.length;
  const data = decodeFetch(body, limits);
  const partitions = acceptedPartitions(data.accept);
  const selected = partitions.length
    ? await deadline.run(selectEntries(env.INDEX, scope, data.key, partitions, stats))
    : [];
  // Partitions in the order the request names them, newest first within one.
  const entries = selected
    .sort(
      (a, b) => partitions.indexOf(a.partition) - partitions.indexOf(b.partition) || b.seq - a.seq,
    )
    .slice(0, entryLimit);
  if (!entries.length) throw new HttpError(404, 'miss');

  stats.r2_operations += entries.length;
  const settled = await deadline
    .run(Promise.allSettled(entries.map((entry) => env.ARTIFACTS.get(entry.value_object))))
    .catch(() => unavailable());
  const objects = settled.map((result) => (result.status === 'fulfilled' ? result.value : null));
  // Check every value before responding, so a missing, failed, or resized object is still a 503.
  if (
    objects.some(
      (object, i) =>
        !object || object.size !== entries[i]!.value_size || object.size > limits.value,
    )
  ) {
    for (const object of objects) object?.body.cancel().catch(() => {});
    unavailable();
  }

  // { kind: "exact", entries: [{ value, blob_id, class }] }. A version 1 client requires `kind` and
  // ignores `class`. Values stream from R2, so a response with many large values isn't held in
  // memory.
  const parts: (Uint8Array | ReadableStream<Uint8Array>)[] = [
    header(5, 2),
    ...cborString('kind'),
    ...cborString('exact'),
    ...cborString('entries'),
    header(4, entries.length),
  ];
  for (const [i, entry] of entries.entries()) {
    parts.push(header(5, 3), ...cborString('value'), header(2, entry.value_size));
    parts.push(objects[i]!.body);
    parts.push(...cborString('blob_id'));
    if (entry.blob_id === null) parts.push(Uint8Array.of(246));
    else parts.push(...cborString(entry.blob_id));
    parts.push(...cborString('class'), ...cborString(entry.partition));
  }
  const length =
    parts.reduce((sum, part) => sum + (part instanceof Uint8Array ? part.length : 0), 0) +
    entries.reduce((sum, entry) => sum + entry.value_size, 0);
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
