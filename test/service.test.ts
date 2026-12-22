import assert from 'node:assert/strict';
import { test, vi } from 'vite-plus/test';
import { encode } from 'cborg';
import { exportJWK, generateKeyPair } from 'jose';
import { bytes, decodeResponse, endpoint, harness } from './helpers.ts';
import { githubKeys } from '../src/auth.ts';
import { getScope, publish, reserve } from '../src/database.ts';
import { GRACE_SECONDS } from '../src/limits.ts';

test('Workers D1/R2: exact/fallback, appended entries, empty blobs, namespace isolation, and read-only access', async () => {
  const h = await harness();
  try {
    const a = Uint8Array.of(0, 255),
      b = bytes('B'),
      c = bytes('C'),
      s = bytes('S'),
      t = new Uint8Array();
    assert.equal((await h.fetch(a, s)).status, 404);
    const first = await h.store(a, s, bytes('VA'), bytes('old'));
    assert.equal(first.status, 200, await first.clone().text());
    const firstBlob = (await decodeResponse(first)).blob_id;
    assert.equal((await h.store(b, s, bytes('VB'))).status, 200);
    assert.deepEqual(await decodeResponse(await h.fetch(a, s)), {
      kind: 'exact',
      entries: [{ value: bytes('VA'), blob_id: firstBlob }],
    });
    assert.deepEqual(await decodeResponse(await h.fetch(c, s)), {
      kind: 'fallback',
      key: b,
    });
    // A second store adds an entry. Fetch returns both, newest first.
    const second = await h.store(a, t, bytes('VA2'), new Uint8Array(), { blobFirst: true });
    assert.equal(second.status, 200);
    const emptyBlob = (await decodeResponse(second)).blob_id;
    assert.deepEqual(await decodeResponse(await h.fetch(a, s)), {
      kind: 'exact',
      entries: [
        { value: bytes('VA2'), blob_id: emptyBlob },
        { value: bytes('VA'), blob_id: firstBlob },
      ],
    });
    assert.equal(typeof emptyBlob, 'string');
    assert.equal(await (await h.mf.dispatchFetch(`${endpoint}/blob/${firstBlob}`)).text(), 'old');
    assert.equal((await h.mf.dispatchFetch(`${endpoint}/blob/${emptyBlob}`)).status, 200);
    assert.equal(
      (await h.mf.dispatchFetch(`${endpoint}/blob/${emptyBlob}`)).headers.get('Content-Length'),
      '0',
    );
    assert.equal((await h.fetch(a, s, 'other')).status, 404);
    assert.equal(
      (await h.mf.dispatchFetch(`https://cache.example.com/projects/other/blob/${firstBlob}`))
        .status,
      404,
    );
    assert.equal((await h.store(a, s, bytes('other'), undefined, { scope: 'other' })).status, 403);
    assert.equal(
      (
        await h.store(a, s, bytes('other'), undefined, {
          scope: 'other',
          token: await h.token({ aud: endpoint.replace('/test', '/other') }),
        })
      ).status,
      200,
    );
    assert.deepEqual(
      (await decodeResponse(await h.fetch(a, s, 'other'))).entries[0].value,
      bytes('other'),
    );
    assert.deepEqual((await decodeResponse(await h.fetch(a, s))).entries[0].value, bytes('VA2'));
    assert.deepEqual(await decodeResponse(await h.fetch(c, t)), { kind: 'fallback', key: a });
    assert.equal((await h.fetch(c, t, 'other')).status, 404);
    const before = await h.db.prepare('SELECT * FROM deployment').first();
    await h.fetch(a, t);
    await h.fetch(c, t);
    assert.deepEqual(await h.db.prepare('SELECT * FROM deployment').first(), before);
    await h.db.prepare("UPDATE scopes SET enabled = 0 WHERE scope_id = 'test'").run();
    assert.equal((await h.fetch(a, t)).status, 404);
    assert.equal((await h.fetch(c, t)).status, 404);
    assert.equal((await h.mf.dispatchFetch(`${endpoint}/blob/${firstBlob}`)).status, 404);
  } finally {
    await h.close();
  }
});

test('a key keeps its newest entries_per_key entries and counts as one entry', async () => {
  const h = await harness();
  try {
    await h.db.prepare("UPDATE scopes SET entries_per_key = 2 WHERE scope_id = 'test'").run();
    const blobs: string[] = [];
    for (const value of ['one', 'two', 'three']) {
      const response = await h.store(bytes('A'), bytes('S'), bytes(value), bytes(value));
      assert.equal(response.status, 200, await response.clone().text());
      blobs.push((await decodeResponse(response)).blob_id);
    }
    assert.deepEqual(await decodeResponse(await h.fetch(bytes('A'), bytes('S'))), {
      kind: 'exact',
      entries: [
        { value: bytes('three'), blob_id: blobs[2] },
        { value: bytes('two'), blob_id: blobs[1] },
      ],
    });
    // The oldest entry is retired, and its blob stays downloadable for the grace period.
    const states = await h.db
      .prepare('SELECT blob_id, state FROM generations ORDER BY state, blob_id')
      .all<{ blob_id: string; state: string }>();
    assert.deepEqual(
      states.results.filter((row) => row.state === 'retired').map((row) => row.blob_id),
      [blobs[0]],
    );
    assert.equal(await (await h.mf.dispatchFetch(`${endpoint}/blob/${blobs[0]}`)).text(), 'one');
    assert.deepEqual(
      await h.db.prepare("SELECT entry_count FROM scopes WHERE scope_id = 'test'").first(),
      { entry_count: 1 },
    );
    assert.equal((await h.db.prepare('SELECT count(*) AS n FROM entries').first())!.n, 2);
    // Expired entries are left out, and cleanup removes them and uncounts the key.
    await h.db
      .prepare('UPDATE generations SET expires_at = 0, gc_after = 0 WHERE blob_id = ?')
      .bind(blobs[2])
      .run();
    assert.deepEqual((await decodeResponse(await h.fetch(bytes('A'), bytes('S')))).entries, [
      { value: bytes('two'), blob_id: blobs[1] },
    ]);
    await h.db.prepare('UPDATE generations SET expires_at = 0, gc_after = 0').run();
    await (await h.mf.getWorker()).scheduled();
    assert.equal((await h.fetch(bytes('A'), bytes('S'))).status, 404);
    const accounting = await h.db.prepare('SELECT * FROM deployment').first();
    assert.equal(accounting!.entry_count, 0);
    assert.equal(accounting!.charged_bytes, 0);
  } finally {
    await h.close();
  }
});

test("expired entries take no slot when a store retires a key's oldest entries", async () => {
  const h = await harness();
  try {
    await h.db.prepare("UPDATE scopes SET entries_per_key = 2 WHERE scope_id = 'test'").run();
    const store = async (value: string) =>
      (await decodeResponse(await h.store(bytes('A'), bytes('S'), bytes(value), bytes(value))))
        .blob_id;
    const a = await store('a');
    const b = await store('b');
    // After a retention cut, a newer entry can expire before an older one. Until Cron removes it,
    // its row must not push the older live entry out.
    await h.db.prepare('UPDATE generations SET expires_at = 0 WHERE blob_id = ?').bind(b).run();
    const c = await store('c');
    assert.deepEqual((await decodeResponse(await h.fetch(bytes('A'), bytes('S')))).entries, [
      { value: bytes('c'), blob_id: c },
      { value: bytes('a'), blob_id: a },
    ]);
  } finally {
    await h.close();
  }
});

test('signed GitHub policy denies forks, wrong owners, private repos, non-push events, branches, audiences, and invalid times', async () => {
  const h = await harness();
  try {
    for (const claims of [
      { repository_id: '999' },
      { repository_id: 123 },
      { repository_owner_id: '999' },
      { repository_visibility: 'private' },
      { event_name: 'pull_request' },
      { event_name: 'pull_request_target' },
      { event_name: 'workflow_run' },
      { ref: 'refs/heads/feature' },
      { ref_type: 'tag' },
      { aud: 'https://attacker.example' },
      { aud: [endpoint] },
    ])
      assert.equal(
        (
          await h.store(bytes('A'), bytes('S'), bytes('V'), undefined, {
            token: await h.token(claims),
          })
        ).status,
        403,
      );
    const now = Math.floor(Date.now() / 1000);
    for (const claims of [
      { exp: now - 1 },
      { nbf: now + 100 },
      { iat: now + 100 },
      { iat: 'bad' },
      { exp: null },
      { iss: 'https://attacker.example' },
    ]) {
      assert.equal(
        (
          await h.store(bytes('A'), bytes('S'), bytes('V'), undefined, {
            token: await h.token(claims),
          })
        ).status,
        401,
      );
    }
    assert.equal(
      (await h.mf.dispatchFetch(`${endpoint}/store`, { method: 'POST', body: 'not read' })).status,
      401,
    );
    assert.equal(
      (await h.store(bytes('A'), bytes('S'), bytes('V'), undefined, { token: 'forged' })).status,
      401,
    );
    const valid = await h.token();
    const segments = valid.split('.');
    const signature = Buffer.from(segments[2]!, 'base64url');
    signature[0] = signature[0]! ^ 1;
    segments[2] = signature.toString('base64url');
    assert.equal(
      (await h.store(bytes('A'), bytes('S'), bytes('V'), undefined, { token: segments.join('.') }))
        .status,
      401,
    );
    for (let i = 0; i < 5; i++)
      assert.equal(
        (
          await h.store(bytes('A'), bytes('S'), bytes('V'), undefined, {
            token: await h.token({}, `unknown-${i}`),
          })
        ).status,
        401,
      );
    assert.equal(h.jwksRequests(), 1);
    assert.equal((await h.db.prepare('SELECT count(*) AS n FROM generations').first())!.n, 0);
    assert.equal((await h.store(bytes('A'), bytes('S'), bytes('V'))).status, 200);
  } finally {
    await h.close();
  }
});

test('pull request tokens publish only to opted-in namespaces from PRs that target the default branch', async () => {
  const h = await harness();
  // Claims GitHub signs for a same-repository `pull_request` run.
  const pr = {
    event_name: 'pull_request',
    ref: 'refs/pull/27/merge',
    ref_type: 'branch',
    base_ref: 'main',
    head_ref: 'renovate/vite-plus',
  };
  const status = async (claims: Record<string, unknown>, scope = 'test') =>
    (
      await h.store(bytes('A'), bytes('S'), bytes('V'), undefined, {
        scope,
        token: await h.token({ aud: `https://cache.example.com/projects/${scope}`, ...claims }),
      })
    ).status;
  try {
    assert.equal(await status(pr), 403);
    await h.db.prepare("UPDATE scopes SET pull_requests = 1 WHERE scope_id = 'test'").run();
    assert.equal(await status(pr), 200);
    // Namespaces without the opt-in keep the default-branch push policy.
    assert.equal(await status(pr, 'other'), 403);
    assert.equal(await status({}, 'other'), 200);
    for (const claims of [
      { base_ref: 'feature' },
      { base_ref: 'refs/heads/main' },
      { base_ref: '' },
      { base_ref: undefined },
      // The `closed` run of a merged PR carries the base branch in `ref`.
      { ref: 'refs/heads/main' },
      { ref: 'refs/pull/27/head' },
      { ref: 'refs/pull/27/merge/x' },
      { ref_type: 'tag' },
      { event_name: 'push' },
      { event_name: 'pull_request_target', ref: 'refs/heads/main' },
      { event_name: 'workflow_run', ref: 'refs/heads/main' },
      { repository_id: '999' },
      { repository_owner_id: '999' },
      { repository_visibility: 'private' },
      { aud: 'https://attacker.example' },
    ])
      assert.equal(await status({ ...pr, ...claims }), 403, JSON.stringify(claims));
    // Push tokens are unaffected by the opt-in.
    assert.equal(await status({}), 200);
    assert.equal(await status({ ref: 'refs/heads/feature' }), 403);
    // Turning the opt-in off also stops PR uploads that were already admitted.
    const admitted = await reserve(
      h.db,
      await getScope(h.db, 'test'),
      Math.floor(Date.now() / 1000) + 300,
      100,
    );
    await h.db.prepare("UPDATE scopes SET pull_requests = 0 WHERE scope_id = 'test'").run();
    await assert.rejects(publish(h.db, admitted, bytes('B'), bytes('T')), { status: 503 });
    assert.equal(await status(pr), 403);
  } finally {
    await h.close();
  }
});

test('JWKS outages fail closed and have a refresh cooldown', async () => {
  const h = await harness({ jwksStatus: 503 });
  try {
    for (let i = 0; i < 3; i++)
      assert.equal((await h.store(bytes('A'), bytes('S'), bytes('V'))).status, 503);
    assert.equal(h.jwksRequests(), 1);
  } finally {
    await h.close();
  }
});

test('concurrent stores on a cold isolate share one JWKS fetch', async () => {
  const h = await harness({ jwksDelayMs: 300 });
  try {
    const responses = await Promise.all(
      ['A', 'B', 'C'].map((key) => h.store(bytes(key), bytes(`S${key}`), bytes('V'))),
    );
    assert.deepEqual(
      responses.map((response) => response.status),
      [200, 200, 200],
    );
    assert.equal(h.jwksRequests(), 1);
  } finally {
    await h.close();
  }
});

test('concurrent stores during a JWKS outage fail closed with one fetch', async () => {
  const h = await harness({ jwksStatus: 503, jwksDelayMs: 300 });
  try {
    const responses = await Promise.all(
      ['A', 'B', 'C'].map((key) => h.store(bytes(key), bytes(`S${key}`), bytes('V'))),
    );
    assert.deepEqual(
      responses.map((response) => response.status),
      [503, 503, 503],
    );
    assert.equal(h.jwksRequests(), 1);
  } finally {
    await h.close();
  }
});

test('a JWKS load that the runtime cancelled does not start the refresh cooldown', async () => {
  const { publicKey } = await generateKeyPair('RS256', { extractable: true });
  const jwk = { ...(await exportJWK(publicKey)), kid: 'test-key', alg: 'RS256', use: 'sig' };
  const header = { alg: 'RS256', kid: 'test-key' };
  const token = { payload: '', signature: '' };
  // A cancelled invocation runs no more code: its fetch never settles and its timers never fire.
  const pending = vi.fn(() => new Promise<never>(() => {}));
  vi.useFakeTimers({ toFake: ['Date', 'setTimeout', 'clearTimeout'] });
  vi.stubGlobal('fetch', pending);
  // jose detects Workers by this global. Elsewhere it shares a pending load between calls.
  vi.stubGlobal('WebSocketPair', class {});
  try {
    const keys = githubKeys();
    void Promise.resolve(keys(header, token)).catch(() => {});
    assert.equal(pending.mock.calls.length, 1);
    // This moves the clock without firing timers.
    vi.setSystemTime(Date.now() + 5000);
    vi.stubGlobal('fetch', async () => Response.json({ keys: [jwk] }));
    assert.ok(await keys(header, token));
  } finally {
    vi.unstubAllGlobals();
    vi.useRealTimers();
  }
});

// The deployed Worker has the flag. A disconnect must not leak a slot or the keys without it either.
for (const requestSignal of [true, false]) {
  const setting = `${requestSignal ? 'with' : 'without'} enable_request_signal`;

  test(`a client that disconnects while its store loads the JWKS leaves the keys to later stores, ${setting}`, async () => {
    const h = await harness({ jwksDelayMs: 1000, requestSignal });
    try {
      await h.disconnect('store');
      assert.equal((await h.store(bytes('A'), bytes('S'), bytes('V'))).status, 200);
      assert.equal(h.jwksRequests(), 1);
    } finally {
      await h.close();
    }
  });

  test(`clients that disconnect during a store give their slots back, ${setting}`, async () => {
    const h = await harness({ requestSignal });
    try {
      // The first store loads the keys, so the next ones reach their bodies.
      assert.equal((await h.store(bytes('A'), bytes('S'), bytes('V'))).status, 200);
      await Promise.all([h.disconnect('store'), h.disconnect('store')]);
      const started = Date.now();
      assert.equal((await h.store(bytes('B'), bytes('S'), bytes('V'))).status, 200);
      assert.ok(Date.now() - started < 5000);
      // Both cancelled stores were abandoned: cleanup takes them after the grace period instead of
      // after their lease.
      await vi.waitFor(async () =>
        assert.equal(
          await h.db
            .prepare(
              "SELECT COUNT(*) AS n FROM generations WHERE state = 'uploading' AND gc_after <= unixepoch() + ?",
            )
            .bind(GRACE_SECONDS)
            .first('n'),
          2,
        ),
      );
    } finally {
      await h.close();
    }
  });

  test(`clients that disconnect during a read give their slots back, ${setting}`, async () => {
    const h = await harness({ requestSignal });
    try {
      await Promise.all(Array.from({ length: 32 }, () => h.disconnect('fetch')));
      const started = Date.now();
      assert.equal((await h.fetch(bytes('A'), bytes('S'))).status, 404);
      assert.ok(Date.now() - started < 5000);
    } finally {
      await h.close();
    }
  });
}

test('publication guard and quotas preserve BOTH mappings and charged bytes', async () => {
  const h = await harness();
  try {
    assert.equal((await h.store(bytes('A'), bytes('S'), bytes('old'))).status, 200);
    const scope = await getScope(h.db, 'test');
    for (const mutate of [
      (id: string) =>
        h.db
          .prepare('UPDATE generations SET lease_until = 0 WHERE generation_id = ?')
          .bind(id)
          .run(),
      (id: string) =>
        h.db.prepare('UPDATE generations SET token_exp = 0 WHERE generation_id = ?').bind(id).run(),
      () =>
        h.db
          .prepare("UPDATE scopes SET policy_version = policy_version + 1 WHERE scope_id = 'test'")
          .run(),
    ]) {
      const current = await getScope(h.db, 'test');
      const g = await reserve(h.db, current, Math.floor(Date.now() / 1000) + 300, 100);
      g.value_size = 3;
      await h.bucket.put(g.value_object, 'new');
      await mutate(g.generation_id);
      await assert.rejects(publish(h.db, g, bytes('A'), bytes('T')), { status: 503 });
      assert.equal(
        (await h.db
          .prepare('SELECT state FROM generations WHERE generation_id = ?')
          .bind(g.generation_id)
          .first())!.state,
        'uploading',
      );
      assert.deepEqual(
        (await decodeResponse(await h.fetch(bytes('A'), bytes('S')))).entries[0].value,
        bytes('old'),
      );
      assert.equal((await h.fetch(bytes('missing'), bytes('T'))).status, 404);
    }
    assert.equal(scope.repository_id, '123');
    await h.db.prepare('UPDATE deployment SET association_limit = 1').run();
    assert.equal((await h.store(bytes('A'), bytes('new-S'), bytes('new'))).status, 503);
    assert.deepEqual(
      (await decodeResponse(await h.fetch(bytes('A'), bytes('S')))).entries[0].value,
      bytes('old'),
    );
    assert.equal((await h.store(bytes('A'), bytes('S'), bytes('update'))).status, 200);
    await h.db.prepare('UPDATE deployment SET byte_limit = charged_bytes').run();
    assert.equal((await h.store(bytes('A'), bytes('S'), bytes('new'))).status, 503);
  } finally {
    await h.close();
  }
});

test('large sequential R2 multipart stores and concurrent stores return coherent generations', async () => {
  const h = await harness();
  try {
    const blob = new Uint8Array(5 * 1024 * 1024 + 123).fill(37);
    const response = await h.store(bytes('large'), bytes('S'), bytes('large-value'), blob, {
      blobFirst: true,
    });
    assert.equal(response.status, 200, await response.clone().text());
    const blobId = (await decodeResponse(response)).blob_id;
    const download = await h.mf.dispatchFetch(`${endpoint}/blob/${blobId}`);
    assert.deepEqual(new Uint8Array(await download.arrayBuffer()), blob);
    const stored = await Promise.all(
      Array.from({ length: 2 }, (_, i) =>
        h.store(bytes('race'), bytes('race'), bytes(String(i)), bytes(String(i))),
      ),
    );
    for (const result of stored) assert.equal(result.status, 200);
    // Concurrent stores to one key are all kept, each with its own blob.
    const final = await decodeResponse(await h.fetch(bytes('race'), bytes('race')));
    assert.equal(final.entries.length, 2);
    for (const entry of final.entries)
      assert.deepEqual(
        new Uint8Array(
          await (await h.mf.dispatchFetch(`${endpoint}/blob/${entry.blob_id}`)).arrayBuffer(),
        ),
        entry.value,
      );
    const accounting = await h.db
      .prepare(
        'SELECT charged_bytes, (SELECT sum(charged_bytes) FROM generations) AS expected FROM deployment',
      )
      .first();
    assert.ok(accounting);
    assert.equal(accounting.charged_bytes, accounting.expected);
    // Cleanup also accepts a recorded upload ID whose multipart upload completed.
    await h.db
      .prepare('UPDATE generations SET expires_at = 0, gc_after = 0 WHERE blob_id = ?')
      .bind(blobId)
      .run();
    await (await h.mf.getWorker()).scheduled();
    assert.equal((await h.mf.dispatchFetch(`${endpoint}/blob/${blobId}`)).status, 404);
    assert.equal(
      (await h.db
        .prepare('SELECT count(*) AS n FROM generations WHERE blob_id = ?')
        .bind(blobId)
        .first())!.n,
      0,
    );
  } finally {
    await h.close();
  }
});

test('retention, retirement, abandoned uploads, and bounded cleanup protect replacements', async () => {
  const h = await harness();
  try {
    await h.db.prepare("UPDATE scopes SET entries_per_key = 1 WHERE scope_id = 'test'").run();
    const oldBlob = (
      await decodeResponse(await h.store(bytes('A'), bytes('S'), bytes('old'), bytes('old')))
    ).blob_id;
    await h.store(bytes('A'), bytes('S'), bytes('new'), bytes('new'));
    await h.db.prepare("UPDATE generations SET gc_after = 0 WHERE state = 'retired'").run();
    assert.equal((await h.mf.dispatchFetch(`${endpoint}/blob/${oldBlob}`)).status, 404);
    await (await h.mf.getWorker()).scheduled();
    assert.deepEqual(
      (await decodeResponse(await h.fetch(bytes('A'), bytes('S')))).entries[0].value,
      bytes('new'),
    );
    const expiredBlob = (await decodeResponse(await h.fetch(bytes('A'), bytes('S')))).entries[0]
      .blob_id;
    await h.db
      .prepare("UPDATE generations SET expires_at = 0, gc_after = 0 WHERE state = 'ready'")
      .run();
    assert.equal((await h.fetch(bytes('A'), bytes('S'))).status, 404);
    assert.equal((await h.store(bytes('A'), bytes('S'), bytes('newest'))).status, 200);
    assert.equal((await h.mf.dispatchFetch(`${endpoint}/blob/${expiredBlob}`)).status, 404);
    await h.db
      .prepare("UPDATE generations SET expires_at = 0, gc_after = 0 WHERE state = 'ready'")
      .run();
    await (await h.mf.getWorker()).scheduled();
    await (await h.mf.getWorker()).scheduled();
    const accounting = await h.db.prepare('SELECT * FROM deployment').first();
    assert.ok(accounting);
    assert.equal(accounting.charged_bytes, 0);
    assert.equal(accounting.entry_count, 0);
    assert.equal(accounting.association_count, 0);
    assert.equal((await h.bucket.list()).objects.length, 0);
  } finally {
    await h.close();
  }
});

test('unknown routes and unauthenticated stores precede storage', async () => {
  const h = await harness();
  try {
    assert.equal((await h.mf.dispatchFetch('https://cache.example.com/unknown-one')).status, 404);
    assert.equal((await h.mf.dispatchFetch(`${endpoint}/store`, { method: 'POST' })).status, 401);
    assert.equal((await h.db.prepare('SELECT count(*) AS n FROM generations').first())!.n, 0);
  } finally {
    await h.close();
  }
});

test('malformed stores cannot publish and missing live value is a storage failure', async () => {
  const h = await harness();
  try {
    const metadata = encode({ key: bytes('A'), secondary_key: bytes('S'), value: bytes('V') });
    for (const ending of ['', '\r\n--bad--', '\r\n--x\r\n']) {
      const body = Buffer.concat([
        Buffer.from(
          '--x\r\nContent-Disposition: form-data; name="metadata"\r\nContent-Type: application/cbor\r\n\r\n',
        ),
        metadata,
        Buffer.from(ending),
      ]);
      const response = await h.mf.dispatchFetch(`${endpoint}/store`, {
        method: 'POST',
        headers: {
          'Content-Type': 'multipart/form-data; boundary=x',
          Authorization: `Bearer ${await h.token()}`,
        },
        body,
      });
      assert.equal(response.status, 400);
    }
    assert.equal((await h.fetch(bytes('A'), bytes('S'))).status, 404);
    await h.store(bytes('A'), bytes('S'), bytes('V'));
    const g = await h.db
      .prepare("SELECT value_object FROM generations WHERE state = 'ready'")
      .first();
    assert.ok(g);
    assert.equal(typeof g.value_object, 'string');
    await h.bucket.delete(String(g.value_object));
    assert.equal((await h.fetch(bytes('A'), bytes('S'))).status, 503);
    assert.deepEqual(await decodeResponse(await h.fetch(bytes('missing'), bytes('S'))), {
      kind: 'fallback',
      key: bytes('A'),
    });
  } finally {
    await h.close();
  }
});

test('configured field and streamed request limits return 413 without publication', async () => {
  const h = await harness({
    limits: {
      key: 8,
      value: 8,
      metadata: 256,
      fetch: 256,
      blob: 16,
      store: 2048,
      headers: 512,
    },
  });
  try {
    for (const [key, secondary, value, blob] of [
      [new Uint8Array(9), bytes('S'), bytes('V')],
      [bytes('A'), new Uint8Array(9), bytes('V')],
      [bytes('A'), bytes('S'), new Uint8Array(9)],
      [bytes('A'), bytes('S'), bytes('V'), new Uint8Array(17)],
    ])
      assert.equal((await h.store(key!, secondary!, value!, blob)).status, 413);
    assert.equal((await h.fetch(new Uint8Array(9), bytes('S'))).status, 413);
    const token = await h.token();
    for (const body of [
      `--x\r\nContent-Disposition: form-data; name="metadata"\r\nContent-Type: application/cbor\r\n\r\n${'a'.repeat(257)}\r\n--x--`,
      'a'.repeat(2049),
    ]) {
      const response = await h.mf.dispatchFetch(`${endpoint}/store`, {
        method: 'POST',
        headers: {
          Authorization: `Bearer ${token}`,
          'Content-Type': 'multipart/form-data; boundary=x',
        },
        body: new Blob([body]).stream(),
        duplex: 'half',
      });
      assert.equal(response.status, 413);
    }
    assert.equal((await h.db.prepare('SELECT count(*) AS n FROM entries').first())!.n, 0);
    const form = new FormData();
    form.append(
      'metadata',
      new Blob([encode({ key: bytes('A'), secondary_key: bytes('S'), value: bytes('V') })], {
        type: 'application/cbor',
      }),
    );
    const request = new Request(`${endpoint}/store`, { method: 'POST', body: form });
    assert.equal(request.headers.has('Content-Length'), false);
    const response = await h.mf.dispatchFetch(request.url, {
      method: 'POST',
      headers: { ...Object.fromEntries(request.headers), Authorization: `Bearer ${token}` },
      body: request.body,
      duplex: 'half',
    });
    assert.equal(response.status, 200, await response.clone().text());
    assert.deepEqual(
      (await decodeResponse(await h.fetch(bytes('A'), bytes('S')))).entries[0].value,
      bytes('V'),
    );
  } finally {
    await h.close();
  }
});
