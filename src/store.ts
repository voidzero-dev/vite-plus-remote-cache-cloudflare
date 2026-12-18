import { cborResponse, decodeStore, type StoreMetadata } from './cbor.ts';
import { abandon, publish, recordMultipart, reserve, type Scope, type Upload } from './database.ts';
import { badRequest, tooLarge, unavailable } from './errors.ts';
import { PART_SIZE, type Limits } from './limits.ts';
import { boundaryFrom, multipart } from './multipart.ts';
import { collect, contentLength, Deadline, Input } from './streams.ts';
import type { WriteIdentity } from './auth.ts';
import type { Observations } from './observations.ts';

// Write the blob part to the upload's object, and return its size.
async function uploadBlob(
  env: Env,
  target: Upload,
  source: AsyncIterable<Uint8Array>,
  limit: number,
  deadline: Deadline,
  stats: Observations,
): Promise<number> {
  let size = 0;
  let buffer = new Uint8Array(PART_SIZE);
  let used = 0;
  let upload: R2MultipartUpload | undefined;
  const parts: R2UploadedPart[] = [];
  for await (const chunk of source) {
    size += chunk.length;
    if (size > limit) tooLarge();
    let offset = 0;
    while (offset < chunk.length) {
      if (used === PART_SIZE) {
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
      const taken = Math.min(PART_SIZE - used, chunk.length - offset);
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
    const result = await deadline.run(
      env.ARTIFACTS.put(target.blob_object, buffer.subarray(0, used)),
    );
    if (!result) unavailable();
  }
  return size;
}

// A store's metadata is `{ key, value, blob? }`, and its optional blob part holds bytes.
// - With bytes, they are written under the name in `blob`, and replace what the name held.
// - `blob` without bytes names a blob the namespace holds: the entry shares it, and the store gets
//   `404` when the namespace holds none.
// - Without `blob`, the entry has no blob. Bytes without a name are refused.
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
  const length = contentLength(request, limits.store);
  const upload = await deadline.run(
    reserve(env.INDEX, scope, identity, length ?? limits.store, stats),
  );
  let input: Input | undefined;
  try {
    input = new Input(request.body, Math.min(length ?? limits.store, limits.store), deadline);
    let metadata: StoreMetadata | undefined;
    let blobSize: number | null = null;
    for await (const part of multipart(input, boundary, limits.headers)) {
      if (part.name === 'metadata') {
        metadata = decodeStore(await collect(part.body, limits.metadata), limits);
        stats.r2_operations++;
        const result = await deadline.run(env.ARTIFACTS.put(upload.value_object, metadata.value));
        if (!result) unavailable();
      } else {
        blobSize = await uploadBlob(env, upload, part.body, limits.blob, deadline, stats);
      }
    }
    if (!metadata || (length !== null && input.bytes !== length)) badRequest();
    if (blobSize !== null && metadata.blob === null) badRequest();
    deadline.check();
    await deadline.run(
      publish(
        env.INDEX,
        upload,
        { key: metadata.key, valueSize: metadata.value.length, blob: metadata.blob, blobSize },
        stats,
      ),
    );
    // An empty map: a later version can add a field, which this version's clients ignore.
    return cborResponse({});
  } catch (error) {
    // Publication is never deferred. Only cleanup can continue after the response.
    ctx.waitUntil(
      abandon(env.INDEX, upload.upload_id).catch(() => {
        console.warn(
          JSON.stringify({
            operation: 'cleanup',
            error: 'abandon_failed',
            upload: upload.upload_id,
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
