import { cborResponse, decodeStore, type StoreMetadata } from './cbor.ts';
import { abandon, publish, reserve, unreserved, type Scope, type Upload } from './database.ts';
import { badRequest, HttpError, tooLarge, unavailable } from './errors.ts';
import type { Limits } from './limits.ts';
import { boundaryFrom, multipart } from './multipart.ts';
import { collect, contentLength, Deadline, Input } from './streams.ts';
import type { WriteIdentity } from './auth.ts';
import type { Observations } from './observations.ts';

// Write the blob part to the upload's object in one `put`, as its bytes arrive: no part of the blob
// waits in a buffer. R2 takes a stream only with its length, so `size` is stated before the first
// byte: see `store`.
// - A part that holds more or fewer bytes than `size` is `400`.
// - R2 keeps no object of a write that ends before its stated length, so a store that fails or
//   stops while its blob arrives leaves no blob.
// - A part that runs past `size` can leave an object, when R2 had the stated bytes before the
//   extra ones came. It belongs to a failed store, which removes it as it removes its value.
// `writes` receives the `put`, as R2 settles it: see `store`.
async function uploadBlob(
  env: Env,
  target: Upload,
  source: AsyncIterable<Uint8Array>,
  size: number,
  deadline: Deadline,
  stats: Observations,
  writes: Promise<unknown>[],
): Promise<void> {
  const stream = new FixedLengthStream(size);
  const writer = stream.writable.getWriter();
  stats.r2_operations++;
  const put = env.ARTIFACTS.put(target.blob_object, stream.readable);
  writes.push(put);
  // A `put` that R2 fails stops the copy: the write in progress is rejected.
  const stop = (error: unknown) => void writer.abort(error).catch(() => {});
  put.catch(stop);
  try {
    let sent = 0;
    for await (const chunk of source) {
      sent += chunk.length;
      await deadline.run(writer.write(chunk));
    }
    // A longer part is longer by two bytes at most, those of the CRLF that the body lacks at its
    // end. The stream takes them, and fails when it is closed.
    if (sent !== size) badRequest();
    await deadline.run(writer.close());
  } catch (error) {
    stop(error);
    throw error;
  }
  if (!(await deadline.run(put))) unavailable();
}

// A store's metadata is `{ key, value, blob? }`, and its optional blob part holds bytes.
// - With bytes, they are written under the name in `blob`, and replace what the name held.
// - `blob` without bytes names a blob the namespace holds: the entry shares it, and the store gets
//   `404` when the namespace holds none.
// - Without `blob`, the entry has no blob. Bytes without a name are refused.
// The metadata part comes first, and a blob part before it is `400`. So a store knows what it is
// before it reserves, and one that can't succeed ends before it costs a row or an object: `404`
// for a blob the namespace lacks, `400` for bytes without a name, `413` for a blob over its limit.
// The blob part is the body's last, and the body ends with the closing delimiter and one CRLF
// right after the blob's bytes. That gives the blob's length before its first byte: the request's
// length, less what came before the bytes and the `boundary.length + 8` bytes after them. A body
// that ends another way holds a blob of another length, and the store is `400`.
// A request longer than `unreserved` reserves room before it writes its first object.
// A shorter request reserves nothing and writes no row before its entry. Its publication is what
// finds that the namespace lacks the blob, after the store wrote its value, which it then deletes.
export async function store(
  request: Request,
  env: Env,
  ctx: Pick<ExecutionContext, 'waitUntil'>,
  scope: Scope,
  identity: WriteIdentity,
  limits: Limits,
  deadline: Deadline,
  stats: Observations,
): Promise<Response> {
  const boundary = boundaryFrom(request.headers.get('Content-Type'));
  // The request's length decides what the store reserves, so a request must state one.
  const length = contentLength(request, limits.store);
  if (length === null) throw new HttpError(411, 'length_required');
  let upload: Upload | undefined;
  // A small store reserves nothing and has no row in `uploads`: its first write to D1 is its
  // entry. A longer one reserves its length before it writes an object.
  const small = length <= limits.unreserved;
  const reserved = async (shares: string | null) =>
    (upload ??= small
      ? unreserved(scope, identity)
      : await deadline.run(reserve(env.INDEX, scope, identity, length, stats, shares)));
  // False once a small store has asked D1 to publish and doesn't know the outcome. Its objects
  // may belong to an entry then, so they stay.
  let unpublished = true;
  // The `put` of the value and the `put` of the blob, as R2 settles them. `deadline.run` stops
  // waiting for a write at the deadline or when the request is cancelled, and the write goes on:
  // it can land after the store failed. A small store's cleanup waits for these.
  const writes: Promise<unknown>[] = [];
  let input: Input | undefined;
  try {
    input = new Input(request.body, length, deadline);
    let metadata: StoreMetadata | undefined;
    let blobSize: number | null = null;
    const writeValue = async (target: Upload, value: Uint8Array) => {
      stats.r2_operations++;
      const put = env.ARTIFACTS.put(target.value_object, value);
      writes.push(put);
      const result = await deadline.run(put);
      if (!result) unavailable();
    };
    for await (const part of multipart(input, boundary, limits.headers)) {
      if (part.name === 'metadata') {
        metadata = decodeStore(await collect(part.body, limits.metadata, length), limits);
      } else {
        if (!metadata || metadata.blob === null) badRequest();
        // The bytes from here to the closing delimiter that ends the body.
        const size = length - input.position - (boundary.length + 8);
        if (size < 0) badRequest();
        if (size > limits.blob) tooLarge();
        const target = await reserved(null);
        await writeValue(target, metadata.value);
        await uploadBlob(env, target, part.body, size, deadline, stats, writes);
        blobSize = size;
      }
    }
    if (!metadata || input.bytes !== length) badRequest();
    const target = await reserved(blobSize === null ? metadata.blob : null);
    if (blobSize === null) await writeValue(target, metadata.value);
    deadline.check();
    unpublished = false;
    try {
      await deadline.run(
        publish(
          env.INDEX,
          target,
          { key: metadata.key, valueSize: metadata.value.length, blob: metadata.blob, blobSize },
          stats,
        ),
      );
    } catch (error) {
      // A guard that failed is an answer from D1: nothing was published.
      unpublished =
        error instanceof HttpError &&
        (error.code === 'publication_guard' || error.code === 'blob_missing');
      throw error;
    }
    // An empty map: a later version can add a field, which this version's clients ignore.
    return cborResponse({});
  } catch (error) {
    // Publication is never deferred. Only cleanup can continue after the response. A store that
    // failed before it reserved left nothing behind.
    const failed = upload;
    if (failed?.unreserved) {
      // No row names a small store's objects, so no Cron run finds them. The store deletes them
      // here when it knows that no entry holds them.
      // The delete goes out once every write of the store has settled, whether R2 took it or
      // failed it. R2 keeps the last write to complete: a delete sent while a `put` is on its way
      // finds nothing, and the `put` then leaves its object. The wait runs after the response.
      // A delete that fails, or a Worker that stops first, leaves the objects to the bucket's
      // lifecycle rule. A write that never settles does the same: the delete is never sent.
      if (unpublished)
        ctx.waitUntil(
          Promise.allSettled(writes)
            .then(() => env.ARTIFACTS.delete([failed.value_object, failed.blob_object]))
            .catch(() => {
              console.warn(JSON.stringify({ operation: 'cleanup', error: 'delete_failed' }));
            }),
        );
    } else if (failed)
      ctx.waitUntil(
        abandon(env.INDEX, failed.upload_id).catch(() => {
          console.warn(
            JSON.stringify({
              operation: 'cleanup',
              error: 'abandon_failed',
              upload: failed.upload_id,
            }),
          );
        }),
      );
    throw error;
  } finally {
    stats.request_bytes = input?.bytes ?? 0;
    input?.close();
  }
}
