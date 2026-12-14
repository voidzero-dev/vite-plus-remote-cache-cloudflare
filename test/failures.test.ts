import assert from 'node:assert/strict';
import { test } from 'vite-plus/test';
import { encode } from 'cborg';
import { harness, bytes, decodeResponse, endpoint, mergeGroup } from './helpers.ts';
import { cleanup, getScope, reserve, publish } from '../src/database.ts';
import { store } from '../src/store.ts';
import { fetchMetadata } from '../src/fetch.ts';
import { defaults } from '../src/limits.ts';
import { Deadline } from '../src/streams.ts';
import { Observations } from '../src/observations.ts';
import { Admission } from '../src/admission.ts';
import { errorResponse, HttpError } from '../src/errors.ts';

test('a miss reads no object, in any partition, while a failed value read is a 503', async () => {
  const h = await harness();
  try {
    const original = await h.mf.getBindings<Env>();
    let reads = 0;
    const bucket = new Proxy(original.ARTIFACTS, {
      get(target, prop) {
        if (prop === 'get')
          return async () => {
            reads++;
            throw new Error('Injected R2 read failure');
          };
        const value = Reflect.get(target, prop);
        return typeof value === 'function' ? value.bind(target) : value;
      },
    });
    const request = (key: Uint8Array, accept?: string[]) =>
      new Request('https://cache.example.com/projects/test/fetch', {
        method: 'POST',
        headers: { 'Content-Type': 'application/cbor' },
        body: encode({ key, ...(accept ? { accept } : {}) }),
      });
    const deadline = new Deadline(10000);
    const stats = new Observations();
    const env = { ...original, ARTIFACTS: bucket };
    const ctx = { waitUntil: () => {} };
    const fetched = (key: Uint8Array, accept?: string[]) =>
      fetchMetadata(request(key, accept), env, ctx, 'test', defaults, deadline, stats);
    try {
      for (const key of [
        Uint8Array.of(0, 255),
        new Uint8Array(),
        new Uint8Array(defaults.key).fill(165),
      ]) {
        const stored = await h.store(key, bytes('value'), bytes('blob'));
        assert.equal(stored.status, 200);
        await stored.arrayBuffer();
      }
      await assert.rejects(fetched(bytes('missing')), { status: 404 });
      // The key has an entry, in a partition the request doesn't accept.
      await assert.rejects(fetched(Uint8Array.of(0, 255), ['shared:feature', 'local']), {
        status: 404,
      });
      await assert.rejects(fetched(Uint8Array.of(0, 255), []), { status: 404 });
      assert.equal(reads, 0);
      assert.equal(stats.r2_operations, 0);
      await assert.rejects(fetched(Uint8Array.of(0, 255)), { status: 503 });
      assert.equal(reads, 1);
      assert.equal(stats.r2_operations, 1);
      await h.db.prepare("UPDATE generations SET expires_at = 0 WHERE state = 'ready'").run();
      await assert.rejects(fetched(Uint8Array.of(0, 255)), { status: 404 });
      assert.equal(reads, 1);
    } finally {
      deadline.dispose();
    }
  } finally {
    await h.close();
  }
});

// The writer a reservation records: a token's expiry and the partition it earned.
const writer = () => ({ exp: Math.floor(Date.now() / 1000) + 300, partition: 'protected' });

function multipartRequest(blob?: Uint8Array, fields: Record<string, unknown> = {}): Request {
  const form = new FormData();
  form.append(
    'metadata',
    new Blob([encode({ key: bytes('A'), value: bytes('new'), ...fields })], {
      type: 'application/cbor',
    }),
  );
  if (blob) form.append('blob', new Blob([blob], { type: 'application/octet-stream' }));
  return new Request('https://cache.example.com/projects/test/store', {
    method: 'POST',
    body: form,
  });
}

test('R2 PUT, multipart creation, part, completion, and upload-ID recording failures leave entries unchanged', async () => {
  const h = await harness();
  try {
    await h.store(bytes('A'), bytes('old'));
    const original = await h.mf.getBindings<Env>();
    for (const failure of ['value', 'blob', 'create', 'part', 'complete', 'record']) {
      const pending: Promise<unknown>[] = [];
      const deadline = new Deadline(5000);
      const bucket = new Proxy(original.ARTIFACTS, {
        get(target, prop) {
          if (prop === 'put')
            return async (key: string, value: ArrayBuffer | ArrayBufferView) => {
              if (key.endsWith(`/${failure}`)) throw new Error('Injected PUT failure');
              return target.put(key, value);
            };
          if (prop === 'createMultipartUpload')
            return async (key: string) => {
              if (failure === 'create') throw new Error('Injected multipart creation failure');
              const upload = await target.createMultipartUpload(key);
              if (failure === 'record')
                await h.db
                  .prepare("UPDATE generations SET lease_until = 0 WHERE state = 'uploading'")
                  .run();
              return {
                key: upload.key,
                uploadId: upload.uploadId,
                abort: () => upload.abort(),
                uploadPart: async (number: number, value: ArrayBufferView) => {
                  if (failure === 'part') throw new Error('Injected part failure');
                  return upload.uploadPart(number, value);
                },
                complete: async (parts: R2UploadedPart[]) => {
                  if (failure === 'complete') throw new Error('Injected completion failure');
                  return upload.complete(parts);
                },
              };
            };
          const value = Reflect.get(target, prop);
          return typeof value === 'function' ? value.bind(target) : value;
        },
      });
      try {
        const blob = new Uint8Array(['value', 'blob'].includes(failure) ? 4 : 5 * 1024 * 1024 + 1);
        await assert.rejects(
          store(
            multipartRequest(blob),
            { ...original, ARTIFACTS: bucket },
            { waitUntil: (promise) => pending.push(promise) },
            await getScope(h.db, 'test'),
            {
              exp: Math.floor(Date.now() / 1000) + 300,
              repository_id: '123',
              partition: 'protected',
            },
            defaults,
            deadline,
            new Observations(),
          ),
        );
        await Promise.all(pending);
        assert.deepEqual((await decodeResponse(await h.fetch(bytes('A')))).entries, [
          { value: bytes('old'), blob_id: null, class: 'protected' },
        ]);
      } finally {
        deadline.dispose();
      }
    }
    await h.db.prepare("UPDATE generations SET gc_after = 0 WHERE state = 'uploading'").run();
    await cleanup(original);
    assert.equal((await h.db.prepare('SELECT count(*) AS n FROM generations').first())!.n, 1);
    assert.equal((await h.bucket.list()).objects.length, 1);
  } finally {
    await h.close();
  }
});

test('failed deletion remains charged and a retry removes only the claimed generation', async () => {
  const h = await harness();
  try {
    await h.db.prepare("UPDATE scopes SET entries_per_key = 1 WHERE scope_id = 'test'").run();
    await h.store(bytes('A'), bytes('old'), bytes('blob'));
    await h.store(bytes('A'), bytes('new'));
    await h.db.prepare("UPDATE generations SET gc_after = 0 WHERE state = 'retired'").run();
    const original = await h.mf.getBindings<Env>();
    const bucket = new Proxy(original.ARTIFACTS, {
      get(target, prop) {
        if (prop === 'delete')
          return async () => {
            throw new Error('Injected deletion failure');
          };
        const value = Reflect.get(target, prop);
        return typeof value === 'function' ? value.bind(target) : value;
      },
    });
    await cleanup({ ...original, ARTIFACTS: bucket });
    assert.equal(
      (await h.db.prepare('SELECT charged_bytes FROM deployment').first())!.charged_bytes,
      10,
    );
    await h.db.prepare("UPDATE generations SET gc_after = 0 WHERE state = 'deleting'").run();
    await cleanup(original);
    assert.equal(
      (await h.db.prepare('SELECT charged_bytes FROM deployment').first())!.charged_bytes,
      3,
    );
    assert.deepEqual((await decodeResponse(await h.fetch(bytes('A')))).entries, [
      { value: bytes('new'), blob_id: null, class: 'protected' },
    ]);
  } finally {
    await h.close();
  }
});

test('cleanup deletes a generation whose recorded multipart upload R2 can no longer abort', async () => {
  const h = await harness();
  try {
    // Publication clears the ID of the upload it completed.
    assert.equal(
      (await h.store(bytes('A'), bytes('v'), new Uint8Array(5 * 1024 * 1024 + 1))).status,
      200,
    );
    assert.equal(
      (await h.db
        .prepare('SELECT count(*) AS n FROM generations WHERE upload_id IS NOT NULL')
        .first())!.n,
      0,
    );
    // Generations published before that change still carry the ID. R2 reports that the upload no
    // longer exists.
    await h.db
      .prepare("UPDATE generations SET upload_id = 'completed', expires_at = 0, gc_after = 0")
      .run();
    const original = await h.mf.getBindings<Env>();
    await cleanup({
      ...original,
      ARTIFACTS: failingAbort(
        original.ARTIFACTS,
        'abortMultipartUpload: The specified multipart upload does not exist. (10024)',
      ),
    });
    assert.equal((await h.db.prepare('SELECT count(*) AS n FROM generations').first())!.n, 0);
    assert.equal(
      (await h.db.prepare('SELECT charged_bytes FROM deployment').first())!.charged_bytes,
      0,
    );
    assert.equal((await h.bucket.list()).objects.length, 0);
  } finally {
    await h.close();
  }
});

test('cleanup keeps an unfinished upload and its charge when the abort fails transiently', async () => {
  const h = await harness();
  try {
    const original = await h.mf.getBindings<Env>();
    const part = 5 * 1024 * 1024;
    const scope = await getScope(h.db, 'test');
    const generation = await reserve(h.db, scope, writer(), part);
    const upload = await original.ARTIFACTS.createMultipartUpload(generation.blob_object);
    const uploaded = await upload.uploadPart(1, new Uint8Array(part));
    await h.db
      .prepare('UPDATE generations SET upload_id = ?, gc_after = 0 WHERE generation_id = ?')
      .bind(upload.uploadId, generation.generation_id)
      .run();
    const remaining = async () =>
      h.db
        .prepare(
          'SELECT (SELECT count(*) FROM generations WHERE upload_id IS NOT NULL) AS n, charged_bytes FROM deployment',
        )
        .first();
    await cleanup({
      ...original,
      ARTIFACTS: failingAbort(
        original.ARTIFACTS,
        'abortMultipartUpload: We encountered an internal error. Please try again. (10001)',
      ),
    });
    assert.deepEqual(await remaining(), { n: 1, charged_bytes: part });
    // The upload still exists, so a retry can abort it, delete the generation, and release the charge.
    await h.db.prepare('UPDATE generations SET gc_after = 0').run();
    await cleanup(original);
    assert.deepEqual(await remaining(), { n: 0, charged_bytes: 0 });
    await assert.rejects(
      original.ARTIFACTS.resumeMultipartUpload(generation.blob_object, upload.uploadId).complete([
        uploaded,
      ]),
    );
  } finally {
    await h.close();
  }
});

// An R2 binding whose multipart aborts reject with the given binding error message.
function failingAbort(bucket: R2Bucket, message: string): R2Bucket {
  return new Proxy(bucket, {
    get(target, prop) {
      if (prop === 'resumeMultipartUpload')
        return () => ({
          abort: async () => {
            throw new Error(message);
          },
        });
      const value = Reflect.get(target, prop);
      return typeof value === 'function' ? value.bind(target) : value;
    },
  });
}

test('unknown-length requests reserve the full limit and cancellation prevents publication', async () => {
  const h = await harness();
  try {
    const env = await h.mf.getBindings<Env>();
    const pending: Promise<unknown>[] = [];
    const controller = new AbortController();
    const deadline = new Deadline(10000, controller.signal);
    let cancelled = false;
    const requestInit = {
      method: 'POST',
      headers: { 'Content-Type': 'multipart/form-data; boundary=x' },
      body: new ReadableStream(
        {
          pull() {
            controller.abort();
          },
          cancel() {
            cancelled = true;
          },
        },
        // Pull only after the reservation completes and the parser starts reading.
        { highWaterMark: 0 },
      ),
      duplex: 'half',
    };
    const request = new Request('https://cache.example.com/projects/test/store', requestInit);
    try {
      await assert.rejects(
        store(
          request,
          env,
          { waitUntil: (promise) => pending.push(promise) },
          await getScope(h.db, 'test'),
          {
            exp: Math.floor(Date.now() / 1000) + 300,
            repository_id: '123',
            partition: 'protected',
          },
          defaults,
          deadline,
          new Observations(),
        ),
        { status: 503 },
      );
      await Promise.all(pending);
      assert.equal(controller.signal.aborted, true);
      assert.equal(cancelled, true);
      const row = await h.db.prepare('SELECT charged_bytes, state FROM generations').first();
      assert.equal(row!.charged_bytes, defaults.store);
      assert.equal(row!.state, 'uploading');
      assert.equal((await h.fetch(bytes('A'))).status, 404);
    } finally {
      deadline.dispose();
    }
  } finally {
    await h.close();
  }
});

test('scope/deployment disable and capacity changes revoke pending publications', async () => {
  const h = await harness();
  try {
    for (const sql of [
      'UPDATE scopes SET enabled = 0',
      'UPDATE scopes SET writes_enabled = 0',
      'UPDATE scopes SET retention_seconds = retention_seconds + 1',
      'UPDATE deployment SET enabled = 0',
      'UPDATE deployment SET writes_enabled = 0',
      'UPDATE deployment SET byte_limit = 1',
    ]) {
      const g = await reserve(h.db, await getScope(h.db, 'test'), writer(), 100);
      await h.db.prepare(sql).run();
      await assert.rejects(publish(h.db, g, bytes('A')), { status: 503 });
      await h.db.prepare('UPDATE scopes SET enabled = 1, writes_enabled = 1').run();
      await h.db
        .prepare('UPDATE deployment SET enabled = 1, writes_enabled = 1, byte_limit = 8000000000')
        .run();
    }
    assert.equal((await h.db.prepare('SELECT count(*) AS n FROM entries').first())!.n, 0);
  } finally {
    await h.close();
  }
});

test('scope and deployment entry limits refuse a new key, while more entries for a key use no new slot', async () => {
  const h = await harness();
  try {
    assert.equal((await h.store(bytes('A'), bytes('old'))).status, 200);
    for (const table of ['scopes', 'deployment']) {
      await h.db.prepare(`UPDATE ${table} SET entry_limit = 1`).run();
      assert.equal((await h.store(bytes('B'), bytes('rejected'))).status, 503);
      assert.equal((await h.fetch(bytes('B'))).status, 404);
      assert.equal((await h.store(bytes('A'), bytes(`replacement-${table}`))).status, 200);
      assert.deepEqual(
        (await decodeResponse(await h.fetch(bytes('A')))).entries[0].value,
        bytes(`replacement-${table}`),
      );
      // The same key in another partition is another slot.
      assert.equal(
        (
          await h.store(bytes('A'), bytes('queued'), undefined, {
            token: await h.token(mergeGroup('a'.repeat(40))),
          })
        ).status,
        503,
      );
      await h.db.prepare(`UPDATE ${table} SET entry_limit = 20000`).run();
    }
    assert.deepEqual(await h.db.prepare('SELECT entry_count FROM deployment').first(), {
      entry_count: 1,
    });
  } finally {
    await h.close();
  }
});

test('a blob copy that fails publishes nothing and leaves the source', async () => {
  const h = await harness();
  try {
    const blob = new Uint8Array(1024).fill(9);
    const blobId: string = (await decodeResponse(await h.store(bytes('A'), bytes('old'), blob)))
      .blob_id;
    await h.db.prepare('UPDATE generations SET blob_uploaded_at = unixepoch() - 2 * 86400').run();
    const original = await h.mf.getBindings<Env>();
    for (const failure of ['get', 'missing', 'resized', 'put', 'rejected']) {
      const pending: Promise<unknown>[] = [];
      const deadline = new Deadline(5000);
      const bucket = new Proxy(original.ARTIFACTS, {
        get(target, prop) {
          if (prop === 'get')
            return async (key: string) => {
              if (failure === 'get') throw new Error('Injected GET failure');
              if (failure === 'missing') return null;
              const object = await target.get(key);
              if (failure !== 'resized' || !object) return object;
              return { size: object.size + 1, body: object.body };
            };
          if (prop === 'put')
            return async (key: string, value: ReadableStream | ArrayBufferView) => {
              if (key.endsWith('/blob')) {
                if (failure === 'put') throw new Error('Injected PUT failure');
                if (failure === 'rejected') return null;
              }
              return target.put(key, value);
            };
          const value = Reflect.get(target, prop);
          return typeof value === 'function' ? value.bind(target) : value;
        },
      });
      try {
        await assert.rejects(
          store(
            multipartRequest(undefined, { blob_id: blobId }),
            { ...original, ARTIFACTS: bucket },
            { waitUntil: (promise) => pending.push(promise) },
            await getScope(h.db, 'test'),
            {
              exp: Math.floor(Date.now() / 1000) + 300,
              repository_id: '123',
              partition: 'protected',
            },
            defaults,
            deadline,
            new Observations(),
          ),
          failure,
        );
        await Promise.all(pending);
        assert.deepEqual((await decodeResponse(await h.fetch(bytes('A')))).entries, [
          { value: bytes('old'), blob_id: blobId, class: 'protected' },
        ]);
      } finally {
        deadline.dispose();
      }
    }
    await h.db.prepare("UPDATE generations SET gc_after = 0 WHERE state = 'uploading'").run();
    await cleanup(original);
    assert.equal((await h.db.prepare('SELECT count(*) AS n FROM generations').first())!.n, 1);
    assert.equal((await h.bucket.list()).objects.length, 2);
    assert.deepEqual(await h.db.prepare('SELECT charged_bytes FROM deployment').first(), {
      charged_bytes: 3 + 1024,
    });
    assert.deepEqual(
      new Uint8Array(await (await h.mf.dispatchFetch(`${endpoint}/blob/${blobId}`)).arrayBuffer()),
      blob,
    );
  } finally {
    await h.close();
  }
});

test('a store that shares a blob fails when its source is claimed before publication', async () => {
  const h = await harness();
  try {
    const blobId: string = (
      await decodeResponse(await h.store(bytes('A'), bytes('old'), bytes('blob')))
    ).blob_id;
    const source = await h.db
      .prepare('SELECT blob_object, blob_uploaded_at FROM generations')
      .first<{ blob_object: string; blob_uploaded_at: number }>();
    const share = async () => {
      const g = await reserve(h.db, await getScope(h.db, 'test'), writer(), 100);
      g.value_size = 3;
      g.blob_id = blobId;
      g.blob_size = 4;
      g.blob_object = source!.blob_object;
      g.shared_blob = { uploaded_at: source!.blob_uploaded_at };
      return g;
    };
    // The source expires, or cleanup claims it, after the store selected it. Cleanup then finds no
    // other entry that names the object and deletes it, so the store must not publish.
    for (const sql of [
      'UPDATE generations SET expires_at = 0 WHERE blob_id IS NOT NULL',
      "UPDATE generations SET expires_at = unixepoch() + 600, state = 'retired' WHERE blob_id IS NOT NULL",
      "UPDATE generations SET state = 'deleting' WHERE blob_id IS NOT NULL",
    ]) {
      const g = await share();
      await h.db.prepare(sql).run();
      await assert.rejects(publish(h.db, g, bytes('B')), { status: 503 });
    }
    await h.db.prepare("UPDATE generations SET state = 'ready' WHERE blob_id IS NOT NULL").run();
    const g = await share();
    await h.bucket.put(g.value_object, 'new');
    await publish(h.db, g, bytes('B'));
    assert.deepEqual((await decodeResponse(await h.fetch(bytes('B')))).entries, [
      { value: bytes('new'), blob_id: blobId, class: 'protected' },
    ]);
  } finally {
    await h.close();
  }
});

test('cleanup preserves a recreated target and claims at most 16 generations', async () => {
  const h = await harness();
  try {
    await h.store(bytes('A'), bytes('old'), bytes('old'));
    await h.db.prepare('UPDATE generations SET expires_at = 0, gc_after = 0').run();
    const original = await h.mf.getBindings<Env>();
    const bucket = new Proxy(original.ARTIFACTS, {
      get(target, prop) {
        if (prop === 'delete')
          return async (keys: string[]) => {
            assert.equal((await h.store(bytes('A'), bytes('new'))).status, 200);
            const claimed = await h.db
              .prepare("SELECT count(*) AS n FROM generations WHERE state = 'deleting'")
              .first();
            assert.equal(claimed!.n, 1);
            await target.delete(keys);
          };
        const value = Reflect.get(target, prop);
        return typeof value === 'function' ? value.bind(target) : value;
      },
    });
    await cleanup({ ...original, ARTIFACTS: bucket });
    assert.deepEqual((await decodeResponse(await h.fetch(bytes('A')))).entries, [
      { value: bytes('new'), blob_id: null, class: 'protected' },
    ]);
    const scope = await getScope(h.db, 'test');
    for (let i = 0; i < 18; i++) await reserve(h.db, scope, writer(), 100);
    await h.db.prepare("UPDATE generations SET gc_after = 0 WHERE state = 'uploading'").run();
    await cleanup(original);
    assert.equal((await h.db.prepare('SELECT count(*) AS n FROM generations').first())!.n, 3);
    assert.equal(
      (await h.db.prepare('SELECT charged_bytes FROM deployment').first())!.charged_bytes,
      203,
    );
    await cleanup(original);
    assert.equal((await h.db.prepare('SELECT count(*) AS n FROM generations').first())!.n, 1);
    assert.equal(
      (await h.db.prepare('SELECT charged_bytes FROM deployment').first())!.charged_bytes,
      3,
    );
  } finally {
    await h.close();
  }
});

test('isolate admission bounds memory and releases capacity', async () => {
  const admission = new Admission({ reads: 4, storeWaitMs: 0, readWaitMs: 0 });
  const first = await admission.acquire(true),
    second = await admission.acquire(true);
  await assert.rejects(admission.acquire(true), { status: 503, code: 'concurrency_limit' });
  first();
  first();
  const third = await admission.acquire(true);
  await assert.rejects(admission.acquire(true), { status: 503 });
  second();
  third();
  const readers = await Promise.all(Array.from({ length: 4 }, () => admission.acquire(false)));
  await assert.rejects(admission.acquire(false), { status: 503 });
  for (const release of readers) release();
});

test('isolate admission makes a burst wait for capacity in turn', async () => {
  const admission = new Admission({ storeWaitMs: 5000, pollMs: 1 });
  const held = [await admission.acquire(true), await admission.acquire(true)];
  let active = 2,
    peak = 2;
  const waiters = Array.from({ length: 6 }, async () => {
    const release = await admission.acquire(true);
    active++;
    peak = Math.max(peak, active);
    await new Promise((resolve) => setTimeout(resolve, 5));
    active--;
    release();
  });
  await new Promise((resolve) => setTimeout(resolve, 10));
  for (const release of held) {
    active--;
    release();
  }
  await Promise.all(waiters);
  assert.equal(peak, 2);
  assert.equal(active, 0);
  const again = await admission.acquire(true);
  again();
});

test('isolate admission stops waiting at the deadline', async () => {
  const admission = new Admission({ reads: 4, readWaitMs: 60_000, pollMs: 1 });
  const readers = await Promise.all(Array.from({ length: 4 }, () => admission.acquire(false)));
  const deadline = new Deadline(20);
  try {
    await assert.rejects(admission.acquire(false, deadline.abortSignal), {
      status: 503,
      code: 'deadline',
    });
  } finally {
    deadline.dispose();
  }
  for (const release of readers) release();
  const next = await admission.acquire(false);
  next();
});

test('a 503 response names its cause', async () => {
  const unavailable = errorResponse(new HttpError(503, 'concurrency_limit'));
  assert.equal(unavailable.status, 503);
  assert.equal(await unavailable.text(), 'Service unavailable (concurrency_limit)');
  assert.equal(
    await errorResponse(new HttpError(403, 'write_policy')).text(),
    'Write not permitted',
  );
  assert.equal(await errorResponse(new Error('internal')).text(), 'Operation failed');
});
