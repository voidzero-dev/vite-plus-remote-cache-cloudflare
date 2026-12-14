import { cborResponse, decodeStore, type StoreMetadata } from './cbor.ts';
import {
  abandon,
  extend,
  publish,
  recordMultipart,
  reserve,
  selectSharedBlob,
  type Generation,
  type Scope,
} from './database.ts';
import { badRequest, HttpError, tooLarge, unavailable } from './errors.ts';
import { PART_SIZE, type Limits } from './limits.ts';
import { boundaryFrom, multipart } from './multipart.ts';
import { collect, contentLength, Deadline, Input } from './streams.ts';
import type { WriteIdentity } from './auth.ts';
import type { Observations } from './observations.ts';

async function uploadBlob(
  env: Env,
  generation: Generation,
  source: AsyncIterable<Uint8Array>,
  limit: number,
  deadline: Deadline,
  stats: Observations,
): Promise<void> {
  let buffer = new Uint8Array(PART_SIZE);
  let used = 0;
  let upload: R2MultipartUpload | undefined;
  const parts: R2UploadedPart[] = [];
  for await (const chunk of source) {
    generation.blob_size += chunk.length;
    if (generation.blob_size > limit) tooLarge();
    let offset = 0;
    while (offset < chunk.length) {
      if (used === PART_SIZE) {
        if (!upload) {
          stats.r2_operations++;
          upload = await deadline.run(env.ARTIFACTS.createMultipartUpload(generation.blob_object));
          try {
            await deadline.run(recordMultipart(env.INDEX, generation, upload.uploadId, stats));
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
      const size = Math.min(PART_SIZE - used, chunk.length - offset);
      buffer.set(chunk.subarray(offset, offset + size), used);
      used += size;
      offset += size;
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
      env.ARTIFACTS.put(generation.blob_object, buffer.subarray(0, used)),
    );
    if (!result) unavailable();
  }
  generation.blob_id = crypto.randomUUID();
}

// Give the generation the blob that `blobId` names, which a fetch returned, in place of an upload.
// The server must keep the blob for as long as the new entry. A young object outlives the entry, so
// the generation names that object. An older one would reach the bucket's lifecycle rule first, so
// the generation gets a copy. Either way the entry keeps the blob's ID.
async function shareBlob(
  env: Env,
  generation: Generation,
  blobId: string,
  deadline: Deadline,
  stats: Observations,
): Promise<void> {
  if (!/^[0-9a-f-]{36}$/.test(blobId)) throw new HttpError(404, 'blob_missing');
  const source = await deadline.run(
    selectSharedBlob(env.INDEX, generation.scope_id, blobId, stats),
  );
  if (!source) throw new HttpError(404, 'blob_missing');
  generation.blob_id = blobId;
  generation.blob_size = source.blob_size;
  if (source.shareable) {
    generation.blob_object = source.blob_object;
    generation.shared_blob = { uploaded_at: source.blob_uploaded_at };
    return;
  }
  await deadline.run(
    extend(env.INDEX, generation, generation.value_size + source.blob_size, stats),
  );
  stats.r2_operations += 2;
  const object = await deadline.run(env.ARTIFACTS.get(source.blob_object));
  if (!object) throw new HttpError(404, 'blob_missing');
  if (object.size !== source.blob_size) {
    void object.body.cancel().catch(() => {});
    unavailable();
  }
  // R2 takes a stream of known length.
  const copy = await deadline.run(
    env.ARTIFACTS.put(
      generation.blob_object,
      object.body.pipeThrough(new FixedLengthStream(object.size)),
    ),
  );
  if (!copy) unavailable();
}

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
  const generation = await deadline.run(
    reserve(env.INDEX, scope, identity, length ?? limits.store, stats),
  );
  let input: Input | undefined;
  try {
    input = new Input(request.body, Math.min(length ?? limits.store, limits.store), deadline);
    let metadata: StoreMetadata | undefined;
    for await (const part of multipart(input, boundary, limits.headers)) {
      if (part.name === 'metadata') {
        metadata = decodeStore(await collect(part.body, limits.metadata), limits);
        generation.value_size = metadata.value.length;
        stats.r2_operations++;
        const result = await deadline.run(
          env.ARTIFACTS.put(generation.value_object, metadata.value),
        );
        if (!result) unavailable();
      } else {
        await uploadBlob(env, generation, part.body, limits.blob, deadline, stats);
      }
    }
    if (!metadata || (length !== null && input.bytes !== length)) badRequest();
    if (metadata.blob_id !== null) {
      // A store names a blob in place of uploading one.
      if (generation.blob_id !== null) badRequest();
      await shareBlob(env, generation, metadata.blob_id, deadline, stats);
    }
    deadline.check();
    await deadline.run(publish(env.INDEX, generation, metadata.key, stats));
    return cborResponse({ blob_id: generation.blob_id });
  } catch (error) {
    // Publication is never deferred. Only cleanup can continue after the response.
    ctx.waitUntil(
      abandon(env.INDEX, generation.generation_id).catch(() => {
        console.warn(
          JSON.stringify({
            operation: 'cleanup',
            error: 'abandon_failed',
            generation: generation.generation_id,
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
