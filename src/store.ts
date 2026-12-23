import { Buffer } from 'node:buffer';
import { cborResponse } from './cbor.ts';
import {
  abandon,
  publish,
  reserve,
  unreserved,
  type Scope,
  type Upload,
  type WaitingUpload,
} from './database.ts';
import { badRequest, HttpError, tooLarge, unavailable } from './errors.ts';
import { BLOB_NAME, type Limits } from './limits.ts';
import { mediaType } from './media.ts';
import { contentLength } from './streams.ts';
import type { Deadline } from './streams.ts';
import type { WriteIdentity } from './auth.ts';
import type { Observations } from './observations.ts';

// A store states its key and its blob's name in these headers, and its body is its value.
export const KEY_HEADER = 'VP-Remote-Cache-Key';
export const BLOB_HEADER = 'VP-Remote-Cache-Blob';

// What a store's headers state.
export interface StoreRequest {
  key: Uint8Array;
  // The name of the entry's blob, which the namespace holds or which an upload left waiting.
  blob: string | null;
  // The value's length.
  length: number;
}

// The body of a write is bytes that the Worker never reads, and R2 takes a stream only with its
// length. A write therefore states `application/octet-stream` and a `Content-Length`.
function bodyLength(request: Request, maximum: number): number {
  if (mediaType(request.headers.get('Content-Type') ?? '') !== 'application/octet-stream')
    badRequest();
  const length = contentLength(request, maximum);
  if (length === null) throw new HttpError(411, 'length_required');
  return length;
}

// Read a store's headers. The key is base64url without padding, in its one canonical spelling.
export function storeRequest(request: Request, limits: Limits): StoreRequest {
  const length = bodyLength(request, limits.value);
  const raw = request.headers.get(KEY_HEADER);
  if (raw === null || !/^[A-Za-z0-9_-]+$/.test(raw)) badRequest();
  if (raw.length > Math.ceil((limits.key * 4) / 3)) tooLarge();
  const key = Buffer.from(raw, 'base64url');
  if (key.toString('base64url') !== raw) badRequest();
  if (key.length > limits.key) tooLarge();
  const blob = request.headers.get(BLOB_HEADER);
  if (blob !== null && !BLOB_NAME.test(blob)) badRequest();
  return { key: new Uint8Array(key), blob, length };
}

// The length of the blob that an upload's body holds.
export function uploadRequest(request: Request, limits: Limits): number {
  return bodyLength(request, limits.blob);
}

// Write the request's body to `object` in one `put`. R2 takes the body from the runtime, so no
// byte of it passes through JS: the copy costs the same CPU for 64 MiB as for 64 KiB.
// - R2 keeps no object of a write that ends before its stated length, so a request that fails
//   or stops while its body arrives leaves no object.
// - A `put` that fails is `503`, whether R2 failed or the body ended early: the Worker can't
//   tell them apart, and the client sends the request again in both cases.
// `writes` receives the `put`, as R2 settles it. `deadline.run` stops waiting for a write at the
// deadline or when the request is cancelled, and the write goes on: it can land after the request
// failed.
async function write(
  env: Env,
  object: string,
  request: Request,
  length: number,
  deadline: Deadline,
  stats: Observations,
  writes: Promise<unknown>[],
): Promise<void> {
  stats.r2_operations++;
  // An empty body has no stream.
  const put = env.ARTIFACTS.put(object, length && request.body ? request.body : new Uint8Array(0));
  writes.push(put.catch(() => {}));
  let written: R2Object | null;
  try {
    written = await deadline.run(put);
  } catch (error) {
    if (error instanceof HttpError) throw error;
    unavailable();
  }
  if (!written || written.size !== length) unavailable();
  stats.request_bytes = length;
}

// End the lease of a write that failed after it asked D1 for its reservation. The request can end
// while D1 answers, and the row is there all the same: the wait for it runs after the response. A
// reservation that failed left no row.
function abandoned(
  env: Env,
  ctx: Pick<ExecutionContext, 'waitUntil'>,
  reserved: Promise<Upload>,
  operation: string,
): void {
  ctx.waitUntil(
    reserved.then(
      ({ upload_id: upload }) =>
        abandon(env.INDEX, upload).catch(() => {
          console.warn(JSON.stringify({ operation, error: 'abandon_failed', upload }));
        }),
      () => {},
    ),
  );
}

// Upload a blob: `PUT /blob/{name}`, whose body is the blob's bytes. The upload reserves its
// length under `name`, and writes the bytes to an object of its own. They then wait: the next
// store that names the blob publishes them with its entry. Bytes that no store names within the
// lease leave with the upload's row, as a failed store's objects do.
// - The reservation is the one row an upload writes. Nothing marks the row once R2 holds the
//   bytes: a store that names the blob asks R2 for the object.
// - Nothing reads or lists a waiting blob: a download of `name` answers with the bytes the name
//   held before, or `404`.
// - A second upload for a name waits beside the first. A store takes the newest whose bytes R2
//   holds. An older one leaves, and a newer one still on its way stays for a later store.
export async function upload(
  request: Request,
  env: Env,
  ctx: Pick<ExecutionContext, 'waitUntil'>,
  scope: Scope,
  identity: WriteIdentity,
  name: string,
  length: number,
  deadline: Deadline,
  stats: Observations,
): Promise<Response> {
  const reserved = reserve(env.INDEX, scope, identity, length, stats, name);
  try {
    const target = await deadline.run(reserved);
    await write(env, target.blob_object, request, length, deadline, stats, []);
    // An empty map: a later version can add a field, which this version's clients ignore.
    return cborResponse({});
  } catch (error) {
    abandoned(env, ctx, reserved, 'upload');
    throw error;
  }
}

// The upload whose bytes a store takes for the blob it names: the newest of the name's uploads
// whose object R2 holds, at the length the upload reserved. Null when no upload's bytes wait.
// - An upload has its row before its bytes arrive, so a row alone doesn't say that they did. R2
//   keeps an object only of a `put` that completed, so the object does: one `head` for each
//   upload looked at. A store that follows its own upload needs one, and one more for each upload
//   of the name that started later and is still on its way.
async function waitingBytes(
  env: Env,
  uploads: WaitingUpload[],
  deadline: Deadline,
  stats: Observations,
): Promise<WaitingUpload | null> {
  for (const upload of uploads) {
    stats.r2_operations++;
    let object: R2Object | null;
    try {
      object = await deadline.run(env.ARTIFACTS.head(upload.object));
    } catch (error) {
      if (error instanceof HttpError) throw error;
      unavailable();
    }
    if (object?.size === upload.size) return upload;
  }
  return null;
}

// Store an entry: `POST /store`, whose body is the entry's value. The headers state the key and,
// for an entry with a blob, the blob's name.
// - A named blob is one the namespace holds, or one whose bytes an upload left waiting. `scope`
//   says whether the namespace holds it and lists the name's uploads, as `getScope` read them,
//   and R2 says which upload's bytes arrived. A store that names neither gets `404` before it
//   writes its value.
// - A value that is longer than a byte limit of the namespace or the deployment, alone or with
//   the blob it names, is `413` before the store writes it. The publication compares the lengths
//   again: a limit can be lowered and the blob can change while the value arrives.
// - A value longer than `unreserved` reserves room before the store writes it. A shorter one
//   reserves nothing and writes no row before its entry. `unreserved` is the value limit unless
//   the deployment lowered it, so by default no store reserves.
// - A store that reserves and names a blob drops no entry before it publishes. Its value can exceed
//   the byte limits until then. Another writer can still drop the blob's last entry meanwhile. The
//   store then gets `404`, unless it can take waiting bytes.
export async function store(
  request: Request,
  env: Env,
  ctx: Pick<ExecutionContext, 'waitUntil'>,
  scope: Scope,
  identity: WriteIdentity,
  input: StoreRequest,
  limits: Limits,
  deadline: Deadline,
  stats: Observations,
): Promise<Response> {
  const { key, blob, length } = input;
  const waiting =
    blob === null ? null : await waitingBytes(env, scope.blob_waiting, deadline, stats);
  if (blob !== null && scope.blob_held === null && waiting === null)
    throw new HttpError(404, 'blob_missing');
  // No entry that leaves makes room for an entry longer than a byte limit: its value, and the
  // blob it names, which stays while the entry does. `publish` refuses such an entry too, after
  // the store has written its value.
  const bytes = length + (waiting?.size ?? scope.blob_held ?? 0);
  if (bytes > scope.byte_limit || bytes > scope.deployment_byte_limit) tooLarge();
  let target: Upload | undefined;
  let reserved: Promise<Upload> | undefined;
  // False once a store that reserved nothing has asked D1 to publish and doesn't know the
  // outcome. Its value may belong to an entry then, so it stays.
  let unpublished = true;
  // The `put` of the value, as R2 settles it. The cleanup of a store that reserved nothing waits
  // for it.
  const writes: Promise<unknown>[] = [];
  try {
    if (length <= limits.unreserved) target = unreserved(scope, identity);
    else {
      // The entries that leave to make room could be the last to name the store's blob. Its
      // publication names the blob first, and then drops entries.
      reserved = reserve(env.INDEX, scope, identity, length, stats, null, blob === null);
      target = await deadline.run(reserved);
    }
    await write(env, target.value_object, request, length, deadline, stats, writes);
    deadline.check();
    unpublished = false;
    try {
      await deadline.run(
        publish(
          env.INDEX,
          target,
          { key, valueSize: length, blob, waiting: waiting?.upload_id ?? null },
          stats,
        ),
      );
    } catch (error) {
      // An entry over a byte limit, a missing blob and a guard that failed are answers from D1:
      // nothing was published.
      unpublished =
        error instanceof HttpError &&
        ['size_limit', 'blob_missing', 'publication_guard'].includes(error.code);
      throw error;
    }
    // An empty map: a later version can add a field, which this version's clients ignore.
    return cborResponse({});
  } catch (error) {
    // Publication is never deferred. Only cleanup can continue after the response. A store that
    // failed before it reserved left nothing behind.
    const failed = target;
    if (failed?.unreserved) {
      // No row names the value of a store that reserved nothing, so no Cron run finds it. The
      // store deletes it here when it knows that no entry holds it.
      // - The delete goes out once the write has settled, whether R2 took it or failed it. R2
      //   keeps the last write to complete: a delete sent while the `put` is on its way finds
      //   nothing, and the `put` then leaves its object. The wait runs after the response.
      // - A delete that fails, or a Worker that stops first, leaves the object to the bucket's
      //   lifecycle rule. A write that never settles does the same: the delete is never sent.
      if (unpublished)
        ctx.waitUntil(
          Promise.allSettled(writes)
            .then(() => env.ARTIFACTS.delete(failed.value_object))
            .catch(() => {
              console.warn(JSON.stringify({ operation: 'store', error: 'delete_failed' }));
            }),
        );
    } else if (reserved) abandoned(env, ctx, reserved, 'store');
    throw error;
  }
}
