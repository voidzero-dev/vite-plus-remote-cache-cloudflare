import assert from 'node:assert/strict';
import { test } from 'vite-plus/test';
import { encode } from 'cborg';
import { bytes, decodeResponse, endpoint, harness, mergeGroup, pullRequest } from './helpers.ts';
import { getScope, publish, reserve } from '../src/database.ts';

// Every answer states the protocol version, an error included.
function version(response: { headers: { get(name: string): string | null } }) {
  return response.headers.get('VP-Remote-Cache-Protocol');
}

test('Workers D1/R2: stored and appended entries, empty blobs, namespace isolation, and read-only access', async () => {
  const h = await harness();
  try {
    const a = Uint8Array.of(0, 255),
      b = bytes('B'),
      c = bytes('C');
    const miss = await h.fetch(a);
    assert.equal(miss.status, 404);
    assert.equal(version(miss), '2');
    const first = await h.store(a, bytes('VA'), bytes('old'));
    assert.equal(first.status, 200, await first.clone().text());
    assert.equal(version(first), '2');
    const firstBlob = (await decodeResponse(first)).blob_id;
    assert.equal((await h.store(b, bytes('VB'))).status, 200);
    const found = await h.fetch(a);
    assert.equal(version(found), '2');
    assert.deepEqual(await decodeResponse(found), {
      kind: 'exact',
      entries: [{ value: bytes('VA'), blob_id: firstBlob, class: 'protected' }],
    });
    // A second store adds an entry. Fetch returns both, newest first.
    const second = await h.store(a, bytes('VA2'), new Uint8Array(), { blobFirst: true });
    assert.equal(second.status, 200);
    const emptyBlob = (await decodeResponse(second)).blob_id;
    assert.deepEqual(await decodeResponse(await h.fetch(a)), {
      kind: 'exact',
      entries: [
        { value: bytes('VA2'), blob_id: emptyBlob, class: 'protected' },
        { value: bytes('VA'), blob_id: firstBlob, class: 'protected' },
      ],
    });
    assert.equal(typeof emptyBlob, 'string');
    const blob = await h.mf.dispatchFetch(`${endpoint}/blob/${firstBlob}`);
    assert.equal(version(blob), '2');
    assert.equal(await blob.text(), 'old');
    assert.equal((await h.mf.dispatchFetch(`${endpoint}/blob/${emptyBlob}`)).status, 200);
    assert.equal(
      (await h.mf.dispatchFetch(`${endpoint}/blob/${emptyBlob}`)).headers.get('Content-Length'),
      '0',
    );
    assert.equal((await h.fetch(a, undefined, 'other')).status, 404);
    assert.equal(
      (await h.mf.dispatchFetch(`https://cache.example.com/projects/other/blob/${firstBlob}`))
        .status,
      404,
    );
    assert.equal((await h.store(a, bytes('other'), undefined, { scope: 'other' })).status, 403);
    assert.equal(
      (
        await h.store(a, bytes('other'), undefined, {
          scope: 'other',
          token: await h.token({ aud: endpoint.replace('/test', '/other') }),
        })
      ).status,
      200,
    );
    assert.deepEqual(
      (await decodeResponse(await h.fetch(a, undefined, 'other'))).entries[0].value,
      bytes('other'),
    );
    assert.deepEqual((await decodeResponse(await h.fetch(a))).entries[0].value, bytes('VA2'));
    // A key without an entry is a miss. No other key stands in for it.
    assert.equal((await h.fetch(c)).status, 404);
    const before = await h.db.prepare('SELECT * FROM deployment').first();
    await h.fetch(a);
    await h.fetch(c);
    assert.deepEqual(await h.db.prepare('SELECT * FROM deployment').first(), before);
    await h.db.prepare("UPDATE scopes SET enabled = 0 WHERE scope_id = 'test'").run();
    assert.equal((await h.fetch(a)).status, 404);
    assert.equal((await h.mf.dispatchFetch(`${endpoint}/blob/${firstBlob}`)).status, 404);
  } finally {
    await h.close();
  }
});

test('a version 1 client reads protected entries, and its secondary key is ignored', async () => {
  const h = await harness();
  try {
    await h.db.prepare("UPDATE scopes SET pull_requests = 1 WHERE scope_id = 'test'").run();
    const key = bytes('A'),
      secondary = bytes('S');
    // A version 1 client's store and fetch carry `secondary_key` and no partition.
    assert.equal(
      (await h.store(key, bytes('push'), undefined, { fields: { secondary_key: secondary } }))
        .status,
      200,
    );
    assert.equal(
      (
        await h.store(key, bytes('pr'), undefined, {
          fields: { secondary_key: secondary },
          token: await h.token(pullRequest('feature')),
        })
      ).status,
      200,
    );
    const response = await h.fetch(key, undefined, 'test', { secondary_key: secondary });
    assert.equal(version(response), '2');
    assert.deepEqual(await decodeResponse(response), {
      kind: 'exact',
      entries: [{ value: bytes('push'), blob_id: null, class: 'protected' }],
    });
    // The secondary key finds no entry: a miss has no fallback.
    const fallback = await h.fetch(bytes('missing'), undefined, 'test', {
      secondary_key: secondary,
    });
    assert.equal(fallback.status, 404);
    assert.equal(version(fallback), '2');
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
      const response = await h.store(bytes('A'), bytes(value), bytes(value));
      assert.equal(response.status, 200, await response.clone().text());
      blobs.push((await decodeResponse(response)).blob_id);
    }
    assert.deepEqual(await decodeResponse(await h.fetch(bytes('A'))), {
      kind: 'exact',
      entries: [
        { value: bytes('three'), blob_id: blobs[2], class: 'protected' },
        { value: bytes('two'), blob_id: blobs[1], class: 'protected' },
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
    assert.deepEqual((await decodeResponse(await h.fetch(bytes('A')))).entries, [
      { value: bytes('two'), blob_id: blobs[1], class: 'protected' },
    ]);
    await h.db.prepare('UPDATE generations SET expires_at = 0, gc_after = 0').run();
    await (await h.mf.getWorker()).scheduled();
    assert.equal((await h.fetch(bytes('A'))).status, 404);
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
      (await decodeResponse(await h.store(bytes('A'), bytes(value), bytes(value)))).blob_id;
    const a = await store('a');
    const b = await store('b');
    // After a retention cut, a newer entry can expire before an older one. Until Cron removes it,
    // its row must not push the older live entry out.
    await h.db.prepare('UPDATE generations SET expires_at = 0 WHERE blob_id = ?').bind(b).run();
    const c = await store('c');
    assert.deepEqual((await decodeResponse(await h.fetch(bytes('A')))).entries, [
      { value: bytes('c'), blob_id: c, class: 'protected' },
      { value: bytes('a'), blob_id: a, class: 'protected' },
    ]);
  } finally {
    await h.close();
  }
});

test('signed GitHub policy denies forks, wrong owners, private repos, other events, branches, audiences, and invalid times', async () => {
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
      { event_name: 'schedule' },
      { event_name: 'workflow_dispatch' },
      { ref: 'refs/heads/feature' },
      { ref: 'refs/tags/main' },
      { ref: undefined },
      { ref_type: 'tag' },
      { aud: 'https://attacker.example' },
      { aud: [endpoint] },
    ])
      assert.equal(
        (await h.store(bytes('A'), bytes('V'), undefined, { token: await h.token(claims) })).status,
        403,
        JSON.stringify(claims),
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
        (await h.store(bytes('A'), bytes('V'), undefined, { token: await h.token(claims) })).status,
        401,
      );
    }
    const unauthenticated = await h.mf.dispatchFetch(`${endpoint}/store`, {
      method: 'POST',
      body: 'not read',
    });
    assert.equal(unauthenticated.status, 401);
    assert.equal(version(unauthenticated), '2');
    assert.equal(
      (await h.store(bytes('A'), bytes('V'), undefined, { token: 'forged' })).status,
      401,
    );
    const valid = await h.token();
    const segments = valid.split('.');
    const signature = Buffer.from(segments[2]!, 'base64url');
    signature[0] = signature[0]! ^ 1;
    segments[2] = signature.toString('base64url');
    assert.equal(
      (await h.store(bytes('A'), bytes('V'), undefined, { token: segments.join('.') })).status,
      401,
    );
    for (let i = 0; i < 5; i++)
      assert.equal(
        (
          await h.store(bytes('A'), bytes('V'), undefined, {
            token: await h.token({}, `unknown-${i}`),
          })
        ).status,
        401,
      );
    assert.equal(h.jwksRequests(), 1);
    assert.equal((await h.db.prepare('SELECT count(*) AS n FROM generations').first())!.n, 0);
    assert.equal((await h.store(bytes('A'), bytes('V'))).status, 200);
  } finally {
    await h.close();
  }
});

test('pull request tokens publish only to opted-in namespaces, whatever the base, under the head branch', async () => {
  const h = await harness();
  const pr = pullRequest('renovate/vite-plus');
  const status = async (claims: Record<string, unknown>, scope = 'test') =>
    (
      await h.store(bytes('A'), bytes('V'), undefined, {
        scope,
        token: await h.token({ aud: `https://cache.example.com/projects/${scope}`, ...claims }),
      })
    ).status;
  try {
    assert.equal(await status(pr), 403);
    await h.db.prepare("UPDATE scopes SET pull_requests = 1 WHERE scope_id = 'test'").run();
    assert.equal(await status(pr), 200);
    // A stacked pull request targets another pull request's branch.
    for (const base of ['feature', 'release/1.x', '', undefined])
      assert.equal(await status({ ...pr, base_ref: base }), 200, String(base));
    // Namespaces without the opt-in keep the push policy.
    assert.equal(await status(pr, 'other'), 403);
    assert.equal(await status({}, 'other'), 200);
    for (const claims of [
      { head_ref: '' },
      { head_ref: undefined },
      { head_ref: 7 },
      { head_ref: 'x'.repeat(256) },
      // The `closed` run of a merged PR carries the base branch in `ref`.
      { ref: 'refs/heads/main' },
      { ref: 'refs/pull/27/head' },
      { ref: 'refs/pull/27/merge/x' },
      { ref: 'refs/pull/0/merge' },
      { ref_type: 'tag' },
      { event_name: 'pull_request_target', ref: 'refs/heads/main' },
      { event_name: 'workflow_run', ref: 'refs/heads/main' },
      { repository_id: '999' },
      { repository_owner_id: '999' },
      { repository_visibility: 'private' },
      { aud: 'https://attacker.example' },
    ])
      assert.equal(await status({ ...pr, ...claims }), 403, JSON.stringify(claims));
    // A pull request can't claim a push: its ref isn't a protected branch.
    assert.equal(await status({ ...pr, event_name: 'push' }), 403);
    // Push tokens are unaffected by the opt-in.
    assert.equal(await status({}), 200);
    assert.equal(await status({ ref: 'refs/heads/feature' }), 403);
    // Every pull request store went to its head branch's partition.
    const partitions = await h.db
      .prepare("SELECT DISTINCT partition FROM generations WHERE scope_id = 'test' ORDER BY 1")
      .all<{ partition: string }>();
    assert.deepEqual(
      partitions.results.map((row) => row.partition),
      ['protected', 'shared:renovate/vite-plus'],
    );
    // Turning the opt-in off also stops PR uploads that were already admitted.
    const admitted = await reserve(
      h.db,
      await getScope(h.db, 'test'),
      { exp: Math.floor(Date.now() / 1000) + 300, partition: 'shared:renovate/vite-plus' },
      100,
    );
    await h.db.prepare("UPDATE scopes SET pull_requests = 0 WHERE scope_id = 'test'").run();
    await assert.rejects(publish(h.db, admitted, bytes('B')), { status: 503 });
    assert.equal(await status(pr), 403);
  } finally {
    await h.close();
  }
});

test('merge queue tokens publish under the commit they build, for a protected branch only', async () => {
  const h = await harness();
  const sha = 'c0ffee'.padEnd(40, '0');
  const queue = mergeGroup(sha);
  const status = async (claims: Record<string, unknown>) =>
    (await h.store(bytes('A'), bytes('V'), undefined, { token: await h.token(claims) })).status;
  try {
    // No opt-in: the queue builds what a protected branch is about to get.
    assert.equal(await status(queue), 200);
    assert.equal(await status({ ...queue, sha: 'f'.repeat(64) }), 200);
    for (const claims of [
      { sha: undefined },
      { sha: '' },
      { sha: 'c0ffee' },
      { sha: sha.toUpperCase() },
      { sha: 'g'.repeat(40) },
      { ref: 'refs/heads/main' },
      { ref: 'refs/heads/gh-readonly-queue/main' },
      { ref: 'refs/heads/gh-readonly-queue/main/' },
      { ref: 'refs/heads/gh-readonly-queue/main/pr-27/x' },
      { ref: 'refs/heads/gh-readonly-queue/feature/pr-27-abc' },
      { ref: 'refs/heads/gh-readonly-queue/main-2/pr-27-abc' },
      { ref: 'refs/tags/gh-readonly-queue/main/pr-27-abc' },
      { ref_type: 'tag' },
      { repository_id: '999' },
      { repository_visibility: 'private' },
      { aud: 'https://attacker.example' },
    ])
      assert.equal(await status({ ...queue, ...claims }), 403, JSON.stringify(claims));
    // Other events on a queue branch earn nothing.
    assert.equal(await status({ ...queue, event_name: 'push' }), 403);
    assert.equal(await status({ ...queue, event_name: 'pull_request' }), 403);
    const partitions = await h.db
      .prepare('SELECT DISTINCT partition FROM generations ORDER BY 1')
      .all<{ partition: string }>();
    assert.deepEqual(
      partitions.results.map((row) => row.partition),
      [`queue:${sha}`, `queue:${'f'.repeat(64)}`],
    );
    // The queue's entries wait in their partition for the push to their commit.
    assert.equal((await h.fetch(bytes('A'))).status, 404);
    assert.deepEqual((await decodeResponse(await h.fetch(bytes('A'), [`queue:${sha}`]))).entries, [
      { value: bytes('V'), blob_id: null, class: `queue:${sha}` },
    ]);
  } finally {
    await h.close();
  }
});

test('a namespace registers more protected branches, for pushes and merge queues', async () => {
  const h = await harness();
  const status = async (claims: Record<string, unknown>) =>
    (await h.store(bytes('A'), bytes('V'), undefined, { token: await h.token(claims) })).status;
  const release = { ref: 'refs/heads/release/1.x' };
  try {
    assert.equal(await status(release), 403);
    assert.equal(await status(mergeGroup('a'.repeat(40), 'release/1.x')), 403);
    const admitted = await reserve(
      h.db,
      await getScope(h.db, 'test'),
      { exp: Math.floor(Date.now() / 1000) + 300, partition: 'protected' },
      100,
    );
    await h.db
      .prepare(
        `UPDATE scopes SET protected_branches = '["refs/heads/release/1.x", "refs/heads/next", "release/2.x", 7]' WHERE scope_id = 'test'`,
      )
      .run();
    // Registering a branch changes the policy, so uploads admitted before it fail to publish.
    await assert.rejects(publish(h.db, admitted, bytes('B')), { status: 503 });
    assert.equal(await status(release), 200);
    assert.equal(await status({ ref: 'refs/heads/next' }), 200);
    assert.equal(await status({}), 200);
    assert.equal(await status(mergeGroup('a'.repeat(40), 'release/1.x')), 200);
    assert.equal(await status(mergeGroup('a'.repeat(40), 'next')), 200);
    // Only full refs register a branch, and a branch registers neither its prefix nor its children.
    for (const ref of ['refs/heads/release/2.x', 'refs/heads/release', 'refs/heads/release/1.x/y'])
      assert.equal(await status({ ref }), 403, ref);
    assert.equal(await status(mergeGroup('a'.repeat(40), 'release')), 403);
    assert.equal(await status(mergeGroup('a'.repeat(40), 'release/2.x')), 403);
    const entries = (await decodeResponse(await h.fetch(bytes('A')))).entries;
    assert.equal(entries.length, 3);
    for (const entry of entries) assert.equal(entry.class, 'protected');
  } finally {
    await h.close();
  }
});

test('a fetch answers from the partitions it names, in their order, and each keeps its own entries', async () => {
  const h = await harness();
  const sha = 'a'.repeat(40);
  const key = bytes('K');
  const store = async (value: string, claims: Record<string, unknown> = {}) => {
    const response = await h.store(key, bytes(value), undefined, { token: await h.token(claims) });
    assert.equal(response.status, 200, value);
  };
  const values = async (accept?: string[], fields?: Record<string, unknown>) => {
    const response = await h.fetch(key, accept, 'test', fields);
    if (response.status === 404) return null;
    assert.equal(response.status, 200);
    return (await decodeResponse(response)).entries.map(
      (entry: { value: Uint8Array; class: string }) =>
        `${entry.class}=${Buffer.from(entry.value).toString()}`,
    );
  };
  try {
    await h.db
      .prepare("UPDATE scopes SET pull_requests = 1, entries_per_key = 2 WHERE scope_id = 'test'")
      .run();
    await store('main-1');
    await store('feature-1', pullRequest('feature'));
    await store('feature-2', pullRequest('feature', 'main', 28));
    await store('other-1', pullRequest('other'));
    await store('queue-1', mergeGroup(sha));
    // Without `accept` a fetch reads `protected` alone.
    assert.deepEqual(await values(), ['protected=main-1']);
    assert.deepEqual(await values(['protected']), ['protected=main-1']);
    assert.deepEqual(await values(['shared:other']), ['shared:other=other-1']);
    // Partitions come in the order the request names them, newest first within one. A name of no
    // partition, of an empty one, and a repeated name are skipped.
    assert.deepEqual(
      await values([
        'shared:feature',
        'local',
        'protected',
        'shared:none',
        `queue:${sha}`,
        'shared:feature',
      ]),
      [
        'shared:feature=feature-2',
        'shared:feature=feature-1',
        'protected=main-1',
        `queue:${sha}=queue-1`,
      ],
    );
    assert.deepEqual(await values([`queue:${sha}`, 'protected']), [
      `queue:${sha}=queue-1`,
      'protected=main-1',
    ]);
    assert.equal(await values([]), null);
    assert.equal(await values(['local', 'shared:']), null);
    assert.equal(await values(['shared:none']), null);
    assert.equal(await values([`queue:${'b'.repeat(40)}`]), null);
    // A field this version doesn't know is ignored.
    assert.deepEqual(await values(['protected'], { depth: 3, later: { than: [2] } }), [
      'protected=main-1',
    ]);
    // A pull request's stores push out its own oldest entries and nobody else's.
    await store('feature-3', pullRequest('feature'));
    await store('feature-4', pullRequest('feature'));
    assert.deepEqual(await values(['protected', 'shared:feature', 'shared:other']), [
      'protected=main-1',
      'shared:feature=feature-4',
      'shared:feature=feature-3',
      'shared:other=other-1',
    ]);
    // The entry limit counts a key once for each partition that holds it.
    assert.deepEqual(
      await h.db.prepare("SELECT entry_count FROM scopes WHERE scope_id = 'test'").first(),
      { entry_count: 4 },
    );
  } finally {
    await h.close();
  }
});

test('a fetch reads at most 8 partitions and returns as many entries as its profile allows', async () => {
  const key = bytes('K');
  const branches = Array.from({ length: 9 }, (_, i) => `shared:b${i}`);
  const newest = (partition: string) =>
    Array.from({ length: 6 }, (_, i) => `${partition}#${5 - i}`);
  // `free` returns 40 entries and `paid` 128.
  for (const [fetchEntryLimit, returned] of [
    ['40', 40],
    ['128', 128],
  ] as const) {
    const h = await harness({ fetchEntryLimit });
    try {
      await h.db.prepare("UPDATE scopes SET entries_per_key = 16 WHERE scope_id = 'test'").run();
      const scope = await getScope(h.db, 'test');
      const exp = Math.floor(Date.now() / 1000) + 300;
      // Six entries in each of nine partitions, published as a store publishes them.
      for (const partition of branches)
        for (let i = 0; i < 6; i++) {
          const generation = await reserve(h.db, scope, { exp, partition }, 100);
          const value = bytes(`${partition}#${i}`);
          generation.value_size = value.length;
          await h.bucket.put(generation.value_object, value);
          await publish(h.db, generation, key);
        }
      const values = async (accept: string[]) =>
        (await decodeResponse(await h.fetch(key, accept))).entries.map(
          (entry: { value: Uint8Array; class: string }) => {
            assert.ok(Buffer.from(entry.value).toString().startsWith(`${entry.class}#`));
            return Buffer.from(entry.value).toString();
          },
        );
      // The ninth name is not read. The first eight hold 48 entries.
      assert.deepEqual(
        await values(branches),
        branches.slice(0, 8).flatMap(newest).slice(0, returned),
      );
      // A name of no partition takes none of the eight places. These seven hold 42 entries.
      assert.deepEqual(
        await values(['local', ...branches.slice(2), 'protected']),
        branches.slice(2).flatMap(newest).slice(0, returned),
      );
      assert.deepEqual(await values([branches[8]!, branches[7]!]), [
        ...newest(branches[8]!),
        ...newest(branches[7]!),
      ]);
    } finally {
      await h.close();
    }
  }
});

test('a store that names a blob shares it instead of uploading, and the blob lasts as long as an entry names it', async () => {
  const h = await harness();
  const sha = 'a'.repeat(40);
  const key = bytes('K');
  const blob = bytes('archive');
  const objects = async () =>
    (await h.bucket.list()).objects.map((object) => object.key).filter((k) => k.endsWith('/blob'));
  const charged = async () =>
    (await h.db.prepare('SELECT charged_bytes FROM deployment').first())!.charged_bytes;
  try {
    // The merge queue builds a result. The push to its commit stores it again in `protected`.
    const built = await h.store(key, bytes('result'), blob, {
      token: await h.token(mergeGroup(sha)),
    });
    assert.equal(built.status, 200);
    const blobId: string = (await decodeResponse(built)).blob_id;
    const endorsed = await h.store(key, bytes('result'), undefined, { blobId });
    assert.equal(endorsed.status, 200, await endorsed.clone().text());
    assert.deepEqual(await decodeResponse(endorsed), { blob_id: blobId });
    assert.deepEqual(await decodeResponse(await h.fetch(key, ['protected', `queue:${sha}`])), {
      kind: 'exact',
      entries: [
        { value: bytes('result'), blob_id: blobId, class: 'protected' },
        { value: bytes('result'), blob_id: blobId, class: `queue:${sha}` },
      ],
    });
    // Both entries name one object, charged once.
    assert.equal((await objects()).length, 1);
    assert.equal(await charged(), 6 + 7 + 6);
    // The queue's entry expires first. The blob stays for the entry that shares it, which takes
    // over its charge.
    await h.db
      .prepare("UPDATE generations SET expires_at = 0, gc_after = 0 WHERE partition != 'protected'")
      .run();
    await (await h.mf.getWorker()).scheduled();
    assert.equal((await h.db.prepare('SELECT count(*) AS n FROM generations').first())!.n, 1);
    assert.equal((await objects()).length, 1);
    assert.equal(await charged(), 6 + 7);
    assert.equal(await (await h.mf.dispatchFetch(`${endpoint}/blob/${blobId}`)).text(), 'archive');
    assert.deepEqual(
      (await decodeResponse(await h.fetch(key, ['protected', `queue:${sha}`]))).entries,
      [{ value: bytes('result'), blob_id: blobId, class: 'protected' }],
    );
    // Once no entry names the blob, cleanup deletes the object.
    await h.db.prepare('UPDATE generations SET expires_at = 0, gc_after = 0').run();
    await (await h.mf.getWorker()).scheduled();
    assert.equal((await h.bucket.list()).objects.length, 0);
    assert.equal(await charged(), 0);
    assert.equal((await h.mf.dispatchFetch(`${endpoint}/blob/${blobId}`)).status, 404);
  } finally {
    await h.close();
  }
});

test('a store that names an older blob gets a copy, within the byte budget', async () => {
  const h = await harness();
  const key = bytes('K');
  const blob = new Uint8Array(8192).fill(7);
  const share = async (blobId: string, value = 'pr') =>
    h.store(key, bytes(value), undefined, { blobId, token: await h.token(pullRequest('stacked')) });
  try {
    await h.db.prepare("UPDATE scopes SET pull_requests = 1 WHERE scope_id = 'test'").run();
    const base = await h.store(key, bytes('base'), blob, {
      token: await h.token(pullRequest('feature')),
    });
    const blobId: string = (await decodeResponse(base)).blob_id;
    const empty: string = (
      await decodeResponse(await h.store(bytes('E'), bytes('empty'), new Uint8Array()))
    ).blob_id;
    // The bucket's lifecycle rule would delete these objects before a new entry expires.
    await h.db.prepare('UPDATE generations SET blob_uploaded_at = unixepoch() - 2 * 86400').run();
    const copied = await share(blobId);
    assert.equal(copied.status, 200, await copied.clone().text());
    assert.deepEqual(await decodeResponse(copied), { blob_id: blobId });
    const rows = await h.db
      .prepare(
        'SELECT partition, blob_object, charged_bytes, blob_uploaded_at > unixepoch() - 60 AS fresh FROM generations WHERE blob_id = ? ORDER BY partition',
      )
      .bind(blobId)
      .all<{ partition: string; blob_object: string; charged_bytes: number; fresh: number }>();
    assert.deepEqual(
      rows.results.map(({ partition, charged_bytes, fresh }) => ({
        partition,
        charged_bytes,
        fresh,
      })),
      [
        { partition: 'shared:feature', charged_bytes: 4 + 8192, fresh: 0 },
        { partition: 'shared:stacked', charged_bytes: 2 + 8192, fresh: 1 },
      ],
    );
    assert.notEqual(rows.results[0]!.blob_object, rows.results[1]!.blob_object);
    for (const row of rows.results)
      assert.deepEqual(
        new Uint8Array(await (await h.bucket.get(row.blob_object))!.arrayBuffer()),
        blob,
      );
    // The copy is young, so the next entry shares it as it is.
    assert.equal((await share(blobId, 'again')).status, 200);
    assert.equal(
      (await h.db
        .prepare('SELECT count(DISTINCT blob_object) AS n FROM generations WHERE blob_id = ?')
        .bind(blobId)
        .first())!.n,
      2,
    );
    // Either object serves the download, and each goes with the last entry that names it.
    await h.db
      .prepare(
        "UPDATE generations SET expires_at = 0, gc_after = 0 WHERE partition = 'shared:feature'",
      )
      .run();
    await (await h.mf.getWorker()).scheduled();
    assert.deepEqual(
      new Uint8Array(await (await h.mf.dispatchFetch(`${endpoint}/blob/${blobId}`)).arrayBuffer()),
      blob,
    );
    assert.equal(
      (await h.bucket.list()).objects.filter((object) => object.key.endsWith('/blob')).length,
      2,
    );
    // An empty blob copies too.
    const emptyCopy = await share(empty, 'empty');
    assert.equal(emptyCopy.status, 200, await emptyCopy.clone().text());
    // A copy needs room in the byte budget. Sharing an object as it is needs none.
    await h.db
      .prepare(
        'UPDATE generations SET blob_uploaded_at = unixepoch() - 2 * 86400 WHERE blob_id = ?',
      )
      .bind(blobId)
      .run();
    await h.db
      .prepare("UPDATE scopes SET byte_limit = charged_bytes + 4096 WHERE scope_id = 'test'")
      .run();
    assert.equal((await share(blobId, 'full')).status, 503);
    await h.db.prepare('UPDATE generations SET blob_uploaded_at = unixepoch()').run();
    assert.equal((await share(blobId, 'fits')).status, 200);
    // Cleanup removes what the refused store left behind.
    await h.db.prepare("UPDATE generations SET gc_after = 0 WHERE state = 'uploading'").run();
    await (await h.mf.getWorker()).scheduled();
    const accounting = await h.db
      .prepare(
        "SELECT charged_bytes, (SELECT sum(charged_bytes) FROM generations WHERE state != 'uploading') AS published FROM deployment",
      )
      .first();
    // Each object is charged once, to one of the entries that name it.
    const stored = (await h.bucket.list()).objects.reduce((sum, object) => sum + object.size, 0);
    assert.equal(accounting!.published, stored);
    assert.equal(accounting!.charged_bytes, stored);
  } finally {
    await h.close();
  }
});

test('a store names only a live blob of its own namespace, and never with a blob part', async () => {
  const h = await harness();
  const key = bytes('K');
  try {
    const stored = await h.store(key, bytes('value'), bytes('blob'));
    const blobId: string = (await decodeResponse(stored)).blob_id;
    for (const [name, blobId_] of [
      ['unknown', crypto.randomUUID()],
      ['not an ID', 'b1'],
      ['empty', ''],
    ] as const) {
      const response = await h.store(key, bytes('v'), undefined, { blobId: blobId_ });
      assert.equal(response.status, 404, name);
      assert.equal(response.headers.get('VP-Remote-Cache-Protocol'), '2');
    }
    // Another namespace's blob.
    assert.equal(
      (
        await h.store(key, bytes('v'), undefined, {
          blobId,
          scope: 'other',
          token: await h.token({ aud: endpoint.replace('/test', '/other') }),
        })
      ).status,
      404,
    );
    // A blob ID takes the place of a blob part, in either order of the parts.
    for (const blobFirst of [false, true])
      assert.equal(
        (await h.store(key, bytes('v'), bytes('upload'), { blobId, blobFirst })).status,
        400,
      );
    // A null ID is no ID.
    assert.equal(
      (await h.store(key, bytes('v'), undefined, { fields: { blob_id: null } })).status,
      200,
    );
    // An expired entry's blob can't be shared, and neither can a retired one's.
    await h.db
      .prepare('UPDATE generations SET expires_at = 0 WHERE blob_id = ?')
      .bind(blobId)
      .run();
    assert.equal((await h.store(key, bytes('v'), undefined, { blobId })).status, 404);
    await h.db
      .prepare(
        "UPDATE generations SET expires_at = unixepoch() + 600, state = 'retired' WHERE blob_id = ?",
      )
      .bind(blobId)
      .run();
    assert.equal((await h.store(key, bytes('v'), undefined, { blobId })).status, 404);
    // Nothing a rejected store reserved is published.
    assert.equal(
      (await h.db
        .prepare(
          "SELECT count(*) AS n FROM generations WHERE state = 'ready' AND blob_id IS NOT NULL",
        )
        .first())!.n,
      0,
    );
  } finally {
    await h.close();
  }
});

test('JWKS outages fail closed and have a refresh cooldown', async () => {
  const h = await harness({ jwksStatus: 503 });
  try {
    for (let i = 0; i < 3; i++) assert.equal((await h.store(bytes('A'), bytes('V'))).status, 503);
    assert.equal(h.jwksRequests(), 1);
  } finally {
    await h.close();
  }
});

test('concurrent stores on a cold isolate share one JWKS fetch', async () => {
  const h = await harness({ jwksDelayMs: 300 });
  try {
    const responses = await Promise.all(
      ['A', 'B', 'C'].map((key) => h.store(bytes(key), bytes('V'))),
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
      ['A', 'B', 'C'].map((key) => h.store(bytes(key), bytes('V'))),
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

test('publication guard and quotas preserve entries and charged bytes', async () => {
  const h = await harness();
  try {
    assert.equal((await h.store(bytes('A'), bytes('old'))).status, 200);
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
      const g = await reserve(
        h.db,
        current,
        { exp: Math.floor(Date.now() / 1000) + 300, partition: 'protected' },
        100,
      );
      g.value_size = 3;
      await h.bucket.put(g.value_object, 'new');
      await mutate(g.generation_id);
      await assert.rejects(publish(h.db, g, bytes('A')), { status: 503 });
      assert.equal(
        (await h.db
          .prepare('SELECT state FROM generations WHERE generation_id = ?')
          .bind(g.generation_id)
          .first())!.state,
        'uploading',
      );
      assert.deepEqual((await decodeResponse(await h.fetch(bytes('A')))).entries, [
        { value: bytes('old'), blob_id: null, class: 'protected' },
      ]);
    }
    assert.equal(scope.repository_id, '123');
    // The entry limit counts keys: a new key is refused, a new entry for a counted key is not.
    await h.db.prepare('UPDATE deployment SET entry_limit = 1').run();
    assert.equal((await h.store(bytes('B'), bytes('new'))).status, 503);
    assert.equal((await h.fetch(bytes('B'))).status, 404);
    assert.equal((await h.store(bytes('A'), bytes('update'))).status, 200);
    // A key counts once for each partition that holds it.
    await h.db.prepare("UPDATE scopes SET pull_requests = 1 WHERE scope_id = 'test'").run();
    assert.equal(
      (
        await h.store(bytes('A'), bytes('pr'), undefined, {
          token: await h.token(pullRequest('feature')),
        })
      ).status,
      503,
    );
    await h.db.prepare('UPDATE deployment SET byte_limit = charged_bytes').run();
    assert.equal((await h.store(bytes('A'), bytes('new'))).status, 503);
    assert.deepEqual(
      (await decodeResponse(await h.fetch(bytes('A')))).entries.map(
        (entry: { value: Uint8Array }) => Buffer.from(entry.value).toString(),
      ),
      ['update', 'old'],
    );
    const accounting = await h.db
      .prepare(
        "SELECT charged_bytes, (SELECT sum(charged_bytes) FROM generations WHERE state = 'ready') AS expected FROM deployment",
      )
      .first();
    // Failed reservations and their leases are released by cleanup, published bytes stay charged.
    assert.ok(Number(accounting!.charged_bytes) >= Number(accounting!.expected));
  } finally {
    await h.close();
  }
});

test('large sequential R2 multipart stores and concurrent stores return coherent generations', async () => {
  const h = await harness();
  try {
    const blob = new Uint8Array(5 * 1024 * 1024 + 123).fill(37);
    const response = await h.store(bytes('large'), bytes('large-value'), blob, {
      blobFirst: true,
    });
    assert.equal(response.status, 200, await response.clone().text());
    const blobId = (await decodeResponse(response)).blob_id;
    const download = await h.mf.dispatchFetch(`${endpoint}/blob/${blobId}`);
    assert.deepEqual(new Uint8Array(await download.arrayBuffer()), blob);
    const stored = await Promise.all(
      Array.from({ length: 2 }, (_, i) =>
        h.store(bytes('race'), bytes(String(i)), bytes(String(i))),
      ),
    );
    for (const result of stored) assert.equal(result.status, 200);
    // Concurrent stores to one key are all kept, each with its own blob.
    const final = await decodeResponse(await h.fetch(bytes('race')));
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
    const oldBlob = (await decodeResponse(await h.store(bytes('A'), bytes('old'), bytes('old'))))
      .blob_id;
    await h.store(bytes('A'), bytes('new'), bytes('new'));
    await h.db.prepare("UPDATE generations SET gc_after = 0 WHERE state = 'retired'").run();
    assert.equal((await h.mf.dispatchFetch(`${endpoint}/blob/${oldBlob}`)).status, 404);
    await (await h.mf.getWorker()).scheduled();
    assert.deepEqual(
      (await decodeResponse(await h.fetch(bytes('A')))).entries[0].value,
      bytes('new'),
    );
    const expiredBlob = (await decodeResponse(await h.fetch(bytes('A')))).entries[0].blob_id;
    await h.db
      .prepare("UPDATE generations SET expires_at = 0, gc_after = 0 WHERE state = 'ready'")
      .run();
    assert.equal((await h.fetch(bytes('A'))).status, 404);
    assert.equal((await h.store(bytes('A'), bytes('newest'))).status, 200);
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
    assert.equal((await h.bucket.list()).objects.length, 0);
  } finally {
    await h.close();
  }
});

test('unknown routes and unauthenticated stores precede storage', async () => {
  const h = await harness();
  try {
    const unknown = await h.mf.dispatchFetch('https://cache.example.com/unknown-one');
    assert.equal(unknown.status, 404);
    assert.equal(version(unknown), '2');
    assert.equal((await h.mf.dispatchFetch(`${endpoint}/store`, { method: 'POST' })).status, 401);
    assert.equal((await h.db.prepare('SELECT count(*) AS n FROM generations').first())!.n, 0);
  } finally {
    await h.close();
  }
});

test('malformed stores cannot publish and missing live value is a storage failure', async () => {
  const h = await harness();
  try {
    const metadata = encode({ key: bytes('A'), value: bytes('V') });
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
      // A 400 without the version would send a version 2 client back to version 1.
      assert.equal(version(response), '2');
    }
    assert.equal((await h.fetch(bytes('A'))).status, 404);
    await h.store(bytes('A'), bytes('V'));
    const g = await h.db
      .prepare("SELECT value_object FROM generations WHERE state = 'ready'")
      .first();
    assert.ok(g);
    assert.equal(typeof g.value_object, 'string');
    await h.bucket.delete(String(g.value_object));
    const failed = await h.fetch(bytes('A'));
    assert.equal(failed.status, 503);
    assert.equal(version(failed), '2');
    assert.equal((await h.fetch(bytes('missing'))).status, 404);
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
    for (const [key, value, blob] of [
      [new Uint8Array(9), bytes('V')],
      [bytes('A'), new Uint8Array(9)],
      [bytes('A'), bytes('V'), new Uint8Array(17)],
    ])
      assert.equal((await h.store(key!, value!, blob)).status, 413);
    assert.equal((await h.fetch(new Uint8Array(9))).status, 413);
    // A fetch body over the limit is refused, however many partitions it names.
    assert.equal(
      (
        await h.fetch(
          bytes('A'),
          Array.from({ length: 40 }, (_, i) => `shared:branch-${i}`),
        )
      ).status,
      413,
    );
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
      new Blob([encode({ key: bytes('A'), value: bytes('V') })], {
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
      (await decodeResponse(await h.fetch(bytes('A')))).entries[0].value,
      bytes('V'),
    );
  } finally {
    await h.close();
  }
});

test('migration 0004 upgrades a populated version 1 database and keeps its policy', async () => {
  const h = await harness({ initializeDatabase: false });
  try {
    await h.migrate((name) => name < '0004');
    await h.db
      .prepare(`INSERT INTO scopes (scope_id, endpoint, repository, repository_id, repository_owner_id, branch,
        pull_requests, entry_limit, association_limit, entries_per_key)
      VALUES ('test', ?, 'owner/repo', '123', '456', 'refs/heads/main', 1, 5000, 7000, 4)`)
      .bind(endpoint)
      .run();
    // An entry and an association, published through the version 1 trigger.
    await h.db
      .prepare(`INSERT INTO generations (generation_id, scope_id, state, policy_version, token_exp, lease_until,
        gc_after, value_object, blob_object, charged_bytes)
      VALUES ('g1', 'test', 'uploading', 1, unixepoch() + 900, unixepoch() + 900, unixepoch() + 1500,
        'test/g1/value', 'test/g1/blob', 10)`)
      .run();
    await h.db
      .prepare(`UPDATE generations SET state = 'ready', key = X'41', secondary_key = X'53', blob_id = 'b1',
        value_size = 3, blob_size = 4, charged_bytes = 7, expires_at = unixepoch() + 86400,
        gc_after = unixepoch() + 86400 WHERE generation_id = 'g1'`)
      .run();
    const before = await h.db.prepare("SELECT * FROM scopes WHERE scope_id = 'test'").first();
    assert.deepEqual(
      [before!.charged_bytes, before!.entry_count, before!.association_count],
      [7, 1, 1],
    );

    await h.migrate((name) => name >= '0004');
    const after = await h.db.prepare("SELECT * FROM scopes WHERE scope_id = 'test'").first();
    const {
      charged_bytes: _bytes,
      entry_count: _entries,
      association_limit: _limit,
      association_count: _count,
      ...policy
    } = before!;
    assert.deepEqual(after, {
      ...policy,
      charged_bytes: 0,
      entry_count: 0,
      protected_branches: '[]',
    });
    const deployment = await h.db.prepare('SELECT * FROM deployment').first();
    assert.deepEqual(
      [deployment!.charged_bytes, deployment!.entry_count, 'association_limit' in deployment!],
      [0, 0, false],
    );
    const tables = await h.db
      .prepare("SELECT name FROM sqlite_master WHERE type = 'table'")
      .all<{ name: string }>();
    const names = tables.results.map((row) => row.name);
    for (const name of ['deployment', 'scopes', 'generations', 'entries'])
      assert.ok(names.includes(name), name);
    for (const name of ['associations', 'maintenance']) assert.ok(!names.includes(name), name);
    assert.equal((await h.db.prepare('SELECT count(*) AS n FROM generations').first())!.n, 0);

    // The upgraded namespace takes version 2 stores under the policy it had.
    assert.equal((await h.fetch(bytes('A'))).status, 404);
    assert.equal((await h.store(bytes('A'), bytes('push'))).status, 200);
    assert.equal(
      (
        await h.store(bytes('A'), bytes('pr'), undefined, {
          token: await h.token(pullRequest('feature')),
        })
      ).status,
      200,
    );
    assert.deepEqual(
      (await decodeResponse(await h.fetch(bytes('A'), ['shared:feature', 'protected']))).entries,
      [
        { value: bytes('pr'), blob_id: null, class: 'shared:feature' },
        { value: bytes('push'), blob_id: null, class: 'protected' },
      ],
    );
  } finally {
    await h.close();
  }
});
