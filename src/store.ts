import { cborResponse, decodeStore, type StoreMetadata } from './cbor.ts';
import {
  abandon,
  publish,
  recordMultipart,
  reserve,
  unreserved,
  type Scope,
  type Upload,
} from './database.ts';
import { badRequest, HttpError, tooLarge, unavailable } from './errors.ts';
import { PART_SIZE, type Limits } from './limits.ts';
import { boundaryFrom, multipart } from './multipart.ts';
import { collect, contentLength, Deadline, Input } from './streams.ts';
import type { WriteIdentity } from './auth.ts';
import type { Observations } from './observations.ts';

// Write the blob part to the upload's object, and return its size. `most` is the request's length,
// which the part can't pass: a blob smaller than one part gets a buffer of that size.
// `writes` receives the `put` of a blob that takes no multipart upload, as R2 settles it: see
// `store`. A small store's blob is always that `put`, since a multipart upload starts at
// `PART_SIZE`.
async function uploadBlob(
  env: Env,
  target: Upload,
  source: AsyncIterable<Uint8Array>,
  limit: number,
  most: number,
  deadline: Deadline,
  stats: Observations,
  writes: Promise<unknown>[],
): Promise<number> {
  let size = 0;
  let buffer = new Uint8Array(Math.min(PART_SIZE, most));
  let used = 0;
  let upload: R2MultipartUpload | undefined;
  const parts: R2UploadedPart[] = [];
  for await (const chunk of source) {
    size += chunk.length;
    if (size > limit) tooLarge();
    let offset = 0;
    while (offset < chunk.length) {
      if (used === buffer.length) {
        if (buffer.length < PART_SIZE) badRequest();
        if (!upload) {
          stats.r2_operations++;
          upload = await deadline.run(env.ARTIFACTS.createMultipartUpload(target.blob_object));
          try {
            await deadline.run(recordMultipart(env.INDEX, target, upload.uploadId, stats));
          } catch (error) {
            // Also cover creation succeeding but D1 failing to record its ID.
            try {
              await deadline.run(upload.abort());
            } catch {
              /* Lifecycle is the final backstop. */
            }
            throw error;
          }
        }
        stats.r2_operations++;
        parts.push(await deadline.run(upload.uploadPart(parts.length + 1, buffer)));
        buffer = new Uint8Array(PART_SIZE);
        used = 0;
      }
      const taken = Math.min(buffer.length - used, chunk.length - offset);
      buffer.set(chunk.subarray(offset, offset + taken), used);
      used += taken;
      offset += taken;
    }
  }
  if (upload) {
    stats.r2_operations += Number(used > 0) + 1;
    if (used)
      parts.push(await deadline.run(upload.uploadPart(parts.length + 1, buffer.subarray(0, used))));
    await deadline.run(upload.complete(parts));
  } else {
    stats.r2_operations++;
    const put = env.ARTIFACTS.put(target.blob_object, buffer.subarray(0, used));
    writes.push(put);
    const result = await deadline.run(put);
    if (!result) unavailable();
  }
  return size;
}

// A store's metadata is `{ key, value, blob? }`, and its optional blob part holds bytes.
// - With bytes, they are written under the name in `blob`, and replace what the name held.
// - `blob` without bytes names a blob the namespace holds: the entry shares it, and the store gets
//   `404` when the namespace holds none.
// - Without `blob`, the entry has no blob. Bytes without a name are refused.
// A request longer than `unreserved` reserves room before it writes its first object, once it
// knows which of these it is. A client sends the metadata first, so such a store that can't
// succeed ends before it costs a row or an object: `404` for a blob the namespace lacks, `400` for
// bytes without a name. When the bytes come first, the store reserves before it reads them, and
// those refusals come after the upload.
// A shorter request reserves nothing and writes no row before its entry. Its publication is what
// finds that the namespace lacks the blob. A value that is an object was written by then, and the
// store deletes it.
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
    let valueWritten = false;
    let blobSize: number | null = null;
    // A value of at most `limits.inline` bytes goes into its entry's row with the publication,
    // and the store writes no object for it.
    const inRow = (value: Uint8Array) => value.length <= limits.inline;
    const writeValue = async (target: Upload, value: Uint8Array) => {
      if (!inRow(value)) {
        stats.r2_operations++;
        const put = env.ARTIFACTS.put(target.value_object, value);
        writes.push(put);
        const result = await deadline.run(put);
        if (!result) unavailable();
      }
      valueWritten = true;
    };
    for await (const part of multipart(input, boundary, limits.headers)) {
      if (part.name === 'metadata') {
        metadata = decodeStore(await collect(part.body, limits.metadata, length), limits);
        if (upload) await writeValue(upload, metadata.value);
      } else {
        if (metadata && metadata.blob === null) badRequest();
        const target = await reserved(null);
        if (metadata && !valueWritten) await writeValue(target, metadata.value);
        blobSize = await uploadBlob(
          env,
          target,
          part.body,
          limits.blob,
          length,
          deadline,
          stats,
          writes,
        );
      }
    }
    if (!metadata || input.bytes !== length) badRequest();
    if (blobSize !== null && metadata.blob === null) badRequest();
    const target = await reserved(blobSize === null ? metadata.blob : null);
    if (!valueWritten) await writeValue(target, metadata.value);
    deadline.check();
    unpublished = false;
    try {
      await deadline.run(
        publish(
          env.INDEX,
          target,
          {
            key: metadata.key,
            valueSize: metadata.value.length,
            value: inRow(metadata.value) ? metadata.value : null,
            blob: metadata.blob,
            blobSize,
          },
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
      // A store that wrote no object, a short value without blob bytes, has none to delete.
      if (unpublished && writes.length)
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
