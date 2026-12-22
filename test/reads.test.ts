import assert from 'node:assert/strict';
import { createLocalJWKSet, type JWTVerifyGetKey } from 'jose';
import { test, vi } from 'vite-plus/test';
import { encode } from 'cborg';
import { bytes, endpoint, from, harness, mergeGroup, pullRequest, sameMinute } from './helpers.ts';
import { HttpError } from '../src/errors.ts';
import { Observations } from '../src/observations.ts';
import { address, readGate } from '../src/reads.ts';

// The limit on reads without a token of the repository. Reads need no token, so the `READS` rate
// limit bounds the D1 rows one address spends on one namespace, and a read that carries a GitHub
// token of the namespace's repository is not counted. Each test states the addresses its requests
// come from, and no two tests share one.

type Harness = Awaited<ReturnType<typeof harness>>;
type Reply = Awaited<ReturnType<Harness['fetch']>>;

const otherEndpoint = 'https://cache.example.com/projects/other';

// A harness whose Worker admits `readLimit` keys a minute from an address, ready early enough in a
// minute for the counts of a test to hold.
async function limited(readLimit: number, options: Parameters<typeof harness>[0] = {}) {
  const h = await harness({ ...options, readLimit });
  await sameMinute();
  return h;
}

// Keys that hold no entry. A fetch of them is a miss, `404`, when the server reads them.
const absent = (count: number) => Array.from({ length: count }, (_, i) => bytes(`absent-${i}`));

// The status of a request, with its body read.
async function statusOf(pending: Promise<Reply>): Promise<number> {
  const response = await pending;
  await response.arrayBuffer();
  return response.status;
}

// The status of a fetch of `count` absent keys from `address`.
const miss = (h: Harness, address: string, count: number, scope = 'test', token?: string) =>
  statusOf(h.fetch(absent(count), scope, { headers: from(address, token) }));

// A read past the limit: `429`, with the text and the headers a client acts on.
async function refused(pending: Promise<Reply>, what = ''): Promise<Reply> {
  const response = await pending;
  const text = await response.text();
  assert.equal(response.status, 429, what);
  assert.equal(text, 'Too many requests', what);
  assert.equal(response.headers.get('Retry-After'), '60');
  assert.equal(response.headers.get('Cache-Control'), 'no-store');
  assert.equal(response.headers.get('Content-Type'), 'text/plain; charset=utf-8');
  assert.equal(response.headers.get('VP-Remote-Cache-Protocol'), '2');
  return response;
}

// An entry under the key `held` with the value `value`, and its blob `named` with the bytes
// `archive`.
async function hold(h: Harness, scope = 'test'): Promise<void> {
  const token = await h.token({ aud: `https://cache.example.com/projects/${scope}` });
  const stored = await h.store(bytes('held'), bytes('value'), bytes('archive'), {
    blobName: 'named',
    scope,
    token,
  });
  assert.equal(stored.status, 200, await stored.text());
}

// A token whose signature is another's.
async function forged(h: Harness): Promise<string> {
  const segments = (await h.token()).split('.');
  const signature = Buffer.from(segments[2]!, 'base64url');
  signature[0] = signature[0]! ^ 1;
  segments[2] = signature.toString('base64url');
  return segments.join('.');
}

test('anonymous fetches count the keys they name, the fetch that takes the count past the limit is served, and the next one is 429', async () => {
  const h = await limited(100);
  try {
    await hold(h);
    // 64, 35 and 1 keys reach the limit of 100, and a fetch that finds an entry counts like a miss.
    const exact = '203.0.113.1';
    assert.equal(await miss(h, exact, 64), 404);
    assert.equal(await miss(h, exact, 35), 404);
    assert.equal(await statusOf(h.fetch(bytes('held'), 'test', { headers: from(exact) })), 200);
    await refused(h.fetch(absent(1), 'test', { headers: from(exact) }));
    // A fetch is served while the count is below the limit, also when its keys take the count past
    // it: the second 64 keys make 128.
    const past = '203.0.113.2';
    assert.equal(await miss(h, past, 64), 404);
    assert.equal(await miss(h, past, 64), 404);
    await refused(h.fetch(absent(1), 'test', { headers: from(past) }));
    // A refused address stays refused, whatever a read names.
    await refused(h.fetch(absent(64), 'test', { headers: from(past) }));
    await refused(h.fetch(bytes('held'), 'test', { headers: from(past) }));
  } finally {
    await h.close();
  }
});

test('a fetch counts the keys the server reads: at most 64, and a repeated key once', async () => {
  const h = await limited(100);
  try {
    // A fetch of 100 keys counts 64, so 35 keys and then one more are served after it.
    const many = '203.0.113.3';
    assert.equal(await miss(h, many, 100), 404);
    assert.equal(await miss(h, many, 35), 404);
    assert.equal(await miss(h, many, 1), 404);
    await refused(h.fetch(absent(1), 'test', { headers: from(many) }));
    // A key named 50 times counts once: 64, 1 and 34 make 99.
    const repeated = '203.0.113.4';
    const fifty = Array.from({ length: 50 }, () => bytes('absent-0'));
    assert.equal(await miss(h, repeated, 64), 404);
    assert.equal(await statusOf(h.fetch(fifty, 'test', { headers: from(repeated) })), 404);
    assert.equal(await miss(h, repeated, 34), 404);
    assert.equal(await miss(h, repeated, 1), 404);
    await refused(h.fetch(absent(1), 'test', { headers: from(repeated) }));
  } finally {
    await h.close();
  }
});

test('a read past the limit is refused before it reads a D1 row', async () => {
  const h = await limited(2, { log: true });
  try {
    await hold(h);
    const sender = '203.0.113.5';
    const fetch = () =>
      h.fetch([bytes('held'), bytes('absent')], 'test', { headers: from(sender) });
    const blob = () => h.blob('named', 'test', from(sender));
    // A read that the limit admits reads rows.
    const served = await fetch();
    await served.arrayBuffer();
    const cost = await h.logged(served);
    assert.equal(cost['status'], 200);
    assert.equal(cost['d1_queries'], 1);
    assert.ok(Number(cost['d1_rows_read']) > 0);
    // The request log of a refused read counts no query, no row and no R2 operation.
    for (const read of [fetch, blob]) {
      const line = await h.logged(await refused(read()));
      assert.deepEqual(
        {
          status: line['status'],
          outcome: line['outcome'],
          error_class: line['error_class'],
          d1_queries: line['d1_queries'],
          d1_rows_read: line['d1_rows_read'],
          d1_rows_written: line['d1_rows_written'],
          r2_operations: line['r2_operations'],
        },
        {
          status: 429,
          outcome: 'read_limit',
          error_class: 'read_limit',
          d1_queries: 0,
          d1_rows_read: 0,
          d1_rows_written: 0,
          r2_operations: 0,
        },
      );
    }
    // A database that fails every read: a read that reaches it is `503`, and a refused one is
    // still `429`.
    await h.db.prepare('ALTER TABLE deployment RENAME TO deployment_gone').run();
    const reaches = '203.0.113.6';
    assert.equal(await miss(h, reaches, 1), 503);
    assert.equal(await statusOf(h.blob('named', 'test', from(reaches))), 503);
    await refused(fetch());
    await refused(blob());
  } finally {
    await h.close();
  }
});

test('a blob download counts as one read, and shares the count with fetches', async () => {
  const h = await limited(66);
  try {
    await hold(h);
    // 64 keys and two downloads reach the limit of 66, whether a download finds its blob or not.
    const sender = '203.0.113.7';
    assert.equal(await miss(h, sender, 64), 404);
    const download = await h.blob('named', 'test', from(sender));
    assert.equal(await download.text(), 'archive');
    assert.equal(download.status, 200);
    assert.equal(await statusOf(h.blob('no-such-blob', 'test', from(sender))), 404);
    await refused(h.blob('named', 'test', from(sender)));
    await refused(h.fetch(absent(1), 'test', { headers: from(sender) }));
    // Downloads alone reach the limit too, one each.
    const downloads = '203.0.113.8';
    for (let i = 0; i < 66; i++)
      assert.equal(await statusOf(h.blob('named', 'test', from(downloads))), 200, `download ${i}`);
    await refused(h.blob('named', 'test', from(downloads)));
    await refused(h.fetch(absent(1), 'test', { headers: from(downloads) }));
  } finally {
    await h.close();
  }
});

test('a store and an upload are not counted, and are served when the reads of their address are refused', async () => {
  const h = await limited(2);
  try {
    const sender = '203.0.113.9';
    // The headers of a write from the address: `headers` replaces the ones the harness sends.
    const headers = { 'Content-Type': 'application/octet-stream', ...from(sender) };
    // A store with a blob is two requests from the address: the upload, then the store.
    const store = (key: string, blob?: Uint8Array) =>
      statusOf(h.store(bytes(key), bytes('value'), blob, { headers }));
    // Five stores and an upload use nothing of the two keys the address may read.
    for (let i = 0; i < 4; i++) assert.equal(await store(`key-${i}`), 200);
    assert.equal(await store('key-4', bytes('archive')), 200);
    assert.equal(await statusOf(h.fetch(bytes('key-0'), 'test', { headers: from(sender) })), 200);
    assert.equal(await statusOf(h.fetch(bytes('key-4'), 'test', { headers: from(sender) })), 200);
    await refused(h.fetch(bytes('key-2'), 'test', { headers: from(sender) }));
    // The address still stores and uploads, and a write without a token is `401` as before.
    assert.equal(await store('late'), 200);
    assert.equal(await statusOf(h.upload('late', bytes('archive'), { headers })), 200);
    for (const [method, path] of [
      ['POST', 'store'],
      ['PUT', 'blob/late'],
    ] as const) {
      const anonymous = await h.mf.dispatchFetch(`${endpoint}/${path}`, {
        method,
        headers: { ...headers, 'VP-Remote-Cache-Key': 'QQ' },
        body: bytes('not read'),
      });
      assert.equal(await anonymous.text(), 'Invalid credentials', path);
      assert.equal(anonymous.status, 401, path);
    }
    await refused(h.fetch(bytes('late'), 'test', { headers: from(sender) }));
  } finally {
    await h.close();
  }
});

test('each address has a count of its own, and so has each namespace', async () => {
  const h = await limited(2);
  try {
    const first = '203.0.113.10';
    const second = '203.0.113.11';
    assert.equal(await miss(h, first, 2), 404);
    await refused(h.fetch(absent(1), 'test', { headers: from(first) }));
    // Another address reads the namespace, and the refused address reads another namespace.
    assert.equal(await miss(h, second, 2), 404);
    assert.equal(await miss(h, first, 2, 'other'), 404);
    await refused(h.fetch(absent(1), 'test', { headers: from(second) }));
    await refused(h.fetch(absent(1), 'other', { headers: from(first) }));
    await refused(h.blob('named', 'other', from(first)));
    // The second address has used nothing of the other namespace.
    assert.equal(await miss(h, second, 1, 'other'), 404);
  } finally {
    await h.close();
  }
});

test('two IPv6 addresses of one /64 share a count, addresses of two /64s do not, and an IPv4 address inside an IPv6 one shares the count of the IPv4 address', async () => {
  const h = await limited(2);
  try {
    // One network, in three spellings: compressed, in capitals, and in full.
    assert.equal(await miss(h, '2001:db8:1:2::1', 1), 404);
    assert.equal(await miss(h, '2001:DB8:1:2:FFFF:FFFF:FFFF:FFFF', 1), 404);
    await refused(
      h.fetch(absent(1), 'test', {
        headers: from('2001:0db8:0001:0002:0000:0000:0000:0003'),
      }),
    );
    await refused(h.blob('named', 'test', from('2001:db8:1:2:3:4:5:6')));
    // The next network, and one that differs in its first group.
    assert.equal(await miss(h, '2001:db8:1:3::1', 2), 404);
    await refused(h.fetch(absent(1), 'test', { headers: from('2001:db8:1:3::2') }));
    assert.equal(await miss(h, '2001:db9:1:2::1', 1), 404);
    // An IPv4 address counts as it is, also when an IPv6 address holds it. Its neighbor has a
    // count of its own.
    assert.equal(await miss(h, '198.51.100.1', 1), 404);
    assert.equal(await miss(h, '::ffff:198.51.100.1', 1), 404);
    await refused(h.fetch(absent(1), 'test', { headers: from('198.51.100.1') }));
    await refused(h.fetch(absent(1), 'test', { headers: from('::FFFF:198.51.100.1') }));
    assert.equal(await miss(h, '198.51.100.2', 1), 404);
  } finally {
    await h.close();
  }
});

test('an IPv4 address is counted as it is, also inside an IPv6 one, an IPv6 address as the first four groups of its full form, and a request without an address as unknown', () => {
  const counted = (value?: string) =>
    address(
      new Request(`${endpoint}/fetch`, {
        headers: value === undefined ? {} : { 'CF-Connecting-IP': value },
      }),
    );
  for (const [stated, expected] of [
    ['203.0.113.7', '203.0.113.7'],
    [' 203.0.113.7 ', '203.0.113.7'],
    ['2001:db8:1:2:3:4:5:6', '2001:db8:1:2'],
    ['2001:0db8:0001:0002:0003:0004:0005:0006', '2001:db8:1:2'],
    ['2001:DB8:A:B:C:D:E:F', '2001:db8:a:b'],
    ['2001:db8:1:2::', '2001:db8:1:2'],
    ['2001:db8:1:2::9', '2001:db8:1:2'],
    // `::` stands for the groups that are zero.
    ['2001:db8::1', '2001:db8:0:0'],
    ['2001:db8:0000:0000:0000:0000:0000:0001', '2001:db8:0:0'],
    ['2001:db8:1::2:3', '2001:db8:1:0'],
    ['2001::1:2:3:4:5', '2001:0:0:1'],
    ['1::', '1:0:0:0'],
    ['::1', '0:0:0:0'],
    ['::', '0:0:0:0'],
    ['::1:2:3:4:5:6', '0:0:1:2'],
    ['0000:0000:0000:0000:0000:0000:0000:0001', '0:0:0:0'],
    // An IPv4 address inside an IPv6 one counts as the IPv4 address.
    ['::ffff:203.0.113.7', '203.0.113.7'],
    ['::FFFF:203.0.113.7', '203.0.113.7'],
    ['0:0:0:0:0:ffff:203.0.113.7', '203.0.113.7'],
    ['64:ff9b::203.0.113.7', '203.0.113.7'],
  ] as const)
    assert.equal(counted(stated), expected, stated);
  assert.equal(counted(), 'unknown');
  assert.equal(counted(''), 'unknown');
  assert.equal(counted('  '), 'unknown');
});

test('a read with a token of the repository is not counted and is served past the limit, whatever the write policy says of the token', async () => {
  const h = await limited(1);
  try {
    await hold(h);
    // The namespace takes no pull request uploads, and neither it nor the deployment takes a
    // store.
    await h.db.batch([
      h.db.prepare("UPDATE scopes SET writes_enabled = 0 WHERE scope_id = 'test'"),
      h.db.prepare('UPDATE deployment SET writes_enabled = 0'),
    ]);
    const sender = '203.0.113.20';
    assert.equal(await statusOf(h.fetch(bytes('held'), 'test', { headers: from(sender) })), 200);
    await refused(h.fetch(bytes('held'), 'test', { headers: from(sender) }));
    await refused(h.blob('named', 'test', from(sender)));
    const sha = 'c0ffee'.padEnd(40, '0');
    for (const claims of [
      {},
      { event_name: 'workflow_dispatch' },
      pullRequest('feature'),
      { event_name: 'pull_request_target' },
      { event_name: 'schedule' },
      mergeGroup(sha),
      { ref: 'refs/tags/v1.0.0', ref_type: 'tag' },
      { repository_visibility: 'private' },
      { repository_visibility: 'internal' },
      {
        event_name: undefined,
        ref: undefined,
        ref_type: undefined,
        repository_visibility: undefined,
      },
    ]) {
      const what = JSON.stringify(claims);
      const token = await h.token(claims);
      const fetched = await h.fetch([bytes('held'), ...absent(63)], 'test', {
        headers: from(sender, token),
      });
      assert.equal(fetched.status, 200, await fetched.clone().text());
      assert.equal(fetched.headers.get('Content-Type'), 'application/cbor', what);
      await fetched.arrayBuffer();
      const download = await h.blob('named', 'test', from(sender, token));
      assert.equal(await download.text(), 'archive', what);
      assert.equal(download.status, 200, what);
      // The same token stores nothing.
      assert.equal(await statusOf(h.store(bytes('A'), bytes('V'), undefined, { token })), 403);
    }
    // The address is still refused without a token.
    await refused(h.fetch(bytes('held'), 'test', { headers: from(sender) }));
    // Reads with a token leave the count of their address alone: after three of them, the one key
    // the address may read without a token is still there.
    const fresh = '203.0.113.21';
    const token = await h.token({ event_name: 'workflow_dispatch' });
    for (let i = 0; i < 3; i++) assert.equal(await miss(h, fresh, 64, 'test', token), 404);
    assert.equal(await miss(h, fresh, 1), 404);
    await refused(h.fetch(absent(1), 'test', { headers: from(fresh) }));
  } finally {
    await h.close();
  }
});

test('a token that fails a check makes the read anonymous: served below the limit, never 401 or 403, and 429 past it', async () => {
  const h = await limited(2);
  try {
    await hold(h);
    const now = Math.floor(Date.now() / 1000);
    const valid = await h.token();
    const cases: [what: string, authorization: string][] = [
      ['text that is no token', 'Bearer not-a-token'],
      ['two segments', 'Bearer e30.e30'],
      ['a first segment that is no JSON', 'Bearer a.b.c'],
      ['another scheme', `Basic ${valid}`],
      ['a token and more', `Bearer ${valid} more`],
      ['a header over 16 KiB', `Bearer ${valid}${'A'.repeat(16 * 1024)}`],
      ['a forged signature', `Bearer ${await forged(h)}`],
      ['an unknown key', `Bearer ${await h.token({}, 'unknown-key')}`],
      [
        'an expired token',
        `Bearer ${await h.token({ iat: now - 600, nbf: now - 600, exp: now - 300 })}`,
      ],
      ['a token that is not valid yet', `Bearer ${await h.token({ nbf: now + 100 })}`],
      ['a token that lives too long', `Bearer ${await h.token({ exp: now + 2000 })}`],
      ['another issuer', `Bearer ${await h.token({ iss: 'https://attacker.example' })}`],
      // A workflow chooses its token's audience, so a run in any repository gets this one.
      ['another repository', `Bearer ${await h.token({ repository_id: '999' })}`],
      ['no repository', `Bearer ${await h.token({ repository_id: undefined })}`],
      ['a repository ID that is a number', `Bearer ${await h.token({ repository_id: 123 })}`],
      ['another owner', `Bearer ${await h.token({ repository_owner_id: '999' })}`],
      ["another namespace's audience", `Bearer ${await h.token({ aud: otherEndpoint })}`],
      ['another audience', `Bearer ${await h.token({ aud: 'https://attacker.example' })}`],
      ['the audience with a slash', `Bearer ${await h.token({ aud: `${endpoint}/` })}`],
      ['a list of audiences', `Bearer ${await h.token({ aud: [endpoint] })}`],
      ['no audience', `Bearer ${await h.token({ aud: undefined })}`],
    ];
    for (const [index, [what, authorization]] of cases.entries()) {
      const headers = { ...from(`198.51.100.${index + 1}`), Authorization: authorization };
      const fetched = await h.fetch(bytes('held'), 'test', { headers });
      assert.equal(fetched.status, 200, `${what}: ${await fetched.clone().text()}`);
      await fetched.arrayBuffer();
      const download = await h.blob('named', 'test', headers);
      assert.equal(await download.text(), 'archive', what);
      assert.equal(download.status, 200, what);
      await refused(h.fetch(bytes('held'), 'test', { headers }), what);
      await refused(h.blob('named', 'test', headers), what);
    }
    // A token that the Worker remembers for its namespace is no reader of another one.
    const sender = '198.51.100.200';
    assert.equal(await miss(h, sender, 64, 'test', valid), 404);
    assert.equal(await miss(h, sender, 64, 'test', valid), 404);
    assert.equal(await miss(h, sender, 2, 'other', valid), 404);
    await refused(h.fetch(absent(1), 'other', { headers: from(sender, valid) }));
    assert.equal(await miss(h, sender, 64, 'test', valid), 404);
  } finally {
    await h.close();
  }
});

test('a read with a token is anonymous while the keys of GitHub cannot be fetched, and asks for them once', async () => {
  const h = await limited(2, { jwksStatus: 503 });
  try {
    const token = await h.token();
    const sender = '203.0.113.30';
    assert.equal(await miss(h, sender, 1, 'test', token), 404);
    assert.equal(await statusOf(h.blob('named', 'test', from(sender, token))), 404);
    await refused(h.fetch(absent(1), 'test', { headers: from(sender, token) }));
    await refused(h.blob('named', 'test', from(sender, token)));
    // The failed request for the keys has a cooldown, which reads share with stores.
    assert.equal(h.jwksRequests(), 1);
    assert.equal(await statusOf(h.store(bytes('A'), bytes('V'), undefined, { token })), 503);
    assert.equal(h.jwksRequests(), 1);
  } finally {
    await h.close();
  }
});

test('a namespace that is disabled or has no row has no reader: a read with the token of its repository is counted', async () => {
  const h = await limited(2, { namespaces: ['test', 'other', 'unbound'] });
  try {
    await h.db.prepare("UPDATE scopes SET enabled = 0 WHERE scope_id = 'other'").run();
    for (const [index, scope] of ['other', 'unbound'].entries()) {
      const token = await h.token({ aud: `https://cache.example.com/projects/${scope}` });
      const sender = `203.0.113.${40 + index}`;
      assert.equal(await miss(h, sender, 2, scope, token), 404, scope);
      await refused(h.fetch(absent(1), scope, { headers: from(sender, token) }), scope);
      await refused(h.blob('named', scope, from(sender, token)), scope);
    }
    // A namespace that is enabled has its reader.
    const token = await h.token();
    for (let i = 0; i < 3; i++) assert.equal(await miss(h, '203.0.113.42', 64, 'test', token), 404);
  } finally {
    await h.close();
  }
});

test('the first read with a token runs one D1 query more, for the row of its namespace, and later reads with a token run none', async () => {
  const h = await limited(1, { log: true });
  try {
    await hold(h);
    await hold(h, 'other');
    const sender = '203.0.113.50';
    // What the request log says of a read: its status, how the limit admitted it, its D1 queries
    // and the rows they read.
    const cost = async (pending: Promise<Reply>) => {
      const response = await pending;
      await response.arrayBuffer();
      const line = await h.logged(response);
      return {
        status: line['status'],
        reader: line['reader'],
        queries: line['d1_queries'],
        rows: line['d1_rows_read'],
      };
    };
    const fetch = (token?: string, scope = 'test') =>
      cost(h.fetch(bytes('held'), scope, { headers: from(sender, token) }));
    const blob = (token?: string) => cost(h.blob('named', 'test', from(sender, token)));
    // A read without a token is counted and runs one query. The address is past the limit after
    // it, and the log of a refused read names no reader.
    const counted = await fetch();
    assert.equal(counted.status, 200);
    assert.equal(counted.reader, 'anonymous');
    assert.equal(counted.queries, 1);
    const past = { status: 429, reader: undefined, queries: 0, rows: 0 };
    assert.deepEqual(await fetch(), past);
    // The first read with a token reads the namespace's row and the deployment's: two rows.
    const token = await h.token();
    const served = { ...counted, reader: 'token' };
    assert.deepEqual(await fetch(token), {
      ...served,
      queries: 2,
      rows: Number(counted.rows) + 2,
    });
    for (let i = 0; i < 3; i++) assert.deepEqual(await fetch(token), served);
    const download = await blob(token);
    assert.equal(download.status, 200);
    assert.equal(download.reader, 'token');
    assert.equal(download.queries, 1);
    // The Worker checks another token against the row it remembers: a token of the repository,
    // and a token of another repository, which is refused with no query.
    assert.deepEqual(await fetch(await h.token({ event_name: 'workflow_dispatch' })), served);
    assert.deepEqual(await fetch(await h.token({ repository_id: '999' })), past);
    assert.deepEqual(await blob(await h.token({ event_name: 'schedule' })), download);
    assert.deepEqual(await blob(), past);
    // Another namespace has a row of its own to read, once.
    const other = await h.token({ aud: otherEndpoint });
    const elsewhere = await fetch(undefined, 'other');
    assert.equal(elsewhere.reader, 'anonymous');
    assert.equal(elsewhere.queries, 1);
    assert.deepEqual(await fetch(other, 'other'), {
      ...elsewhere,
      reader: 'token',
      queries: 2,
      rows: Number(elsewhere.rows) + 2,
    });
    assert.deepEqual(await fetch(other, 'other'), { ...elsewhere, reader: 'token' });
    // A store and an upload are no reads: their logs name no reader.
    const headers = { 'Content-Type': 'application/octet-stream', ...from(sender) };
    for (const write of [
      () => h.store(bytes('A'), bytes('V'), undefined, { headers }),
      () => h.upload('uploaded', bytes('archive'), { headers }),
    ]) {
      const written = await write();
      await written.arrayBuffer();
      const line = await h.logged(written);
      assert.equal(line['status'], 200);
      assert.ok(!('reader' in line));
    }
  } finally {
    await h.close();
  }
});

test('a Worker that verified more tokens than the 256 it remembers serves each of them past the limit, and reads the row of the namespace once', async () => {
  const h = await limited(1, { log: true });
  try {
    const sender = '203.0.113.60';
    // 257 tokens of the repository, each of a run of its own.
    const tokens: string[] = [];
    for (let run = 0; run < 257; run++) tokens.push(await h.token({ run_id: String(run) }));
    // With a limit of one key, one counted fetch of 64 keys refuses every later read of its
    // address. Every read here names 64 keys, so each of them is served only as a reader's.
    const answers: Reply[] = [];
    for (const token of tokens) {
      const response = await h.fetch(absent(64), 'test', { headers: from(sender, token) });
      await response.arrayBuffer();
      answers.push(response);
    }
    // The first token left what the Worker remembers. The Worker verifies it again.
    for (const token of [tokens[0]!, tokens[1]!, tokens[256]!, tokens[0]!]) {
      const response = await h.fetch(absent(64), 'test', { headers: from(sender, token) });
      await response.arrayBuffer();
      answers.push(response);
    }
    let queries = 0;
    for (const [index, response] of answers.entries()) {
      assert.equal(response.status, 404, `read ${index}`);
      queries += Number((await h.logged(response))['d1_queries']);
    }
    // Each fetch runs its own query, and the first one the query for the namespace's row.
    assert.equal(queries, answers.length + 1);
    assert.equal(h.jwksRequests(), 1);
  } finally {
    await h.close();
  }
});

test('a deployment without the binding limits no read, and looks at no token a read carries', async () => {
  const h = await harness({ log: true });
  try {
    await hold(h);
    const keyFetches = h.jwksRequests();
    const sender = '203.0.113.70';
    for (let i = 0; i < 5; i++) assert.equal(await miss(h, sender, 64), 404);
    for (const authorization of [
      'Bearer not-a-token',
      'Basic credentials',
      `Bearer ${await forged(h)}`,
      `Bearer ${await h.token({}, 'unknown-key')}`,
      `Bearer ${await h.token({ repository_id: '999' })}`,
      `Bearer ${await h.token()}`,
    ]) {
      const headers = { ...from(sender), Authorization: authorization };
      const fetched = await h.fetch(bytes('held'), 'test', { headers });
      await fetched.arrayBuffer();
      assert.equal(fetched.status, 200, authorization);
      // The fetch runs its own query alone: none reads the namespace's row for the token. Its
      // log names no reader, as nothing is counted.
      const line = await h.logged(fetched);
      assert.equal(line['d1_queries'], 1, authorization);
      assert.ok(!('reader' in line), authorization);
      const download = await h.blob('named', 'test', headers);
      assert.equal(await download.text(), 'archive', authorization);
    }
    // No token was verified, so nothing asked GitHub for its keys.
    assert.equal(h.jwksRequests(), keyFetches);
  } finally {
    await h.close();
  }
});

test('a malformed fetch is 400 and an unknown route 404, below the limit and past it, and neither is counted', async () => {
  const h = await limited(1);
  try {
    const sender = '203.0.113.80';
    const send = async (path: string, init: { method?: string; body?: Uint8Array } = {}) => {
      const response = await h.mf.dispatchFetch(`https://cache.example.com/projects/${path}`, {
        method: init.method ?? 'POST',
        headers: { 'Content-Type': 'application/cbor', ...from(sender) },
        ...(init.body === undefined ? {} : { body: init.body }),
      });
      await response.arrayBuffer();
      return response.status;
    };
    const requests = async () => {
      // Bytes that are no CBOR, a field whose name is not UTF-8, no key, the one `key` of a version
      // 1 request, a key that is no byte string, and a key over 1024 bytes.
      assert.equal(await send('test/fetch', { body: Uint8Array.of(255) }), 400);
      assert.equal(await send('test/fetch', { body: Uint8Array.of(0xa1, 0x61, 255, 0) }), 400);
      assert.equal(await send('test/fetch', { body: encode({ keys: [] }) }), 400);
      assert.equal(await send('test/fetch', { body: encode({ key: bytes('A') }) }), 400);
      assert.equal(await send('test/fetch', { body: encode({ keys: [bytes('A'), 'B'] }) }), 400);
      assert.equal(
        await send('test/fetch', { body: encode({ keys: [new Uint8Array(1025)] }) }),
        413,
      );
      assert.equal(await send('test/fetch'), 400);
      // A namespace the deployment doesn't have, a wrong method, and a query.
      assert.equal(await send('unknown/fetch', { body: encode({ keys: [bytes('A')] }) }), 404);
      assert.equal(await send('test/fetch', { method: 'GET' }), 404);
      assert.equal(await send('test/blob/named', { body: Uint8Array.of(1) }), 404);
      assert.equal(await send('test/fetch?key=A', { body: encode({ keys: [bytes('A')] }) }), 404);
      // A fetch whose media type is no CBOR, and a client of version 1.
      const text = await h.mf.dispatchFetch(`${endpoint}/fetch`, {
        method: 'POST',
        headers: { 'Content-Type': 'text/plain', ...from(sender) },
        body: encode({ keys: [bytes('A')] }),
      });
      await text.arrayBuffer();
      assert.equal(text.status, 400);
      const earlier = await h.mf.dispatchFetch(`${endpoint}/blob/named`, {
        headers: { 'CF-Connecting-IP': sender },
      });
      await earlier.arrayBuffer();
      assert.equal(earlier.status, 400);
      assert.equal(earlier.headers.get('Content-Type'), 'application/json');
    };
    // None of these requests uses the one key the address may read.
    await requests();
    assert.equal(await miss(h, sender, 1), 404);
    await refused(h.fetch(absent(1), 'test', { headers: from(sender) }));
    await requests();
  } finally {
    await h.close();
  }
});

// A request as the gate sees it.
function reading(sender: string | undefined, token?: string): Request {
  return new Request(`${endpoint}/fetch`, {
    headers: {
      ...(sender === undefined ? {} : { 'CF-Connecting-IP': sender }),
      ...(token === undefined ? {} : { Authorization: `Bearer ${token}` }),
    },
  });
}

// A rate limit binding that records what the gate asks of it. It answers `success`, or fails with
// the error it is given.
function limiter(success: boolean | Error = true) {
  const asked: RateLimitOptions[] = [];
  const binding: RateLimit = {
    async limit(options) {
      asked.push(options);
      if (success instanceof Error) throw success;
      return { success };
    },
  };
  return { asked, binding };
}

// Bindings that a read without a token never uses: any use fails the test.
const unused = new Proxy(
  {},
  {
    get() {
      throw new Error('Unexpected use of a binding');
    },
  },
) as D1Database;
const noKeys: JWTVerifyGetKey = async () => {
  throw new Error('Unexpected request for the keys of GitHub');
};

test('the gate counts an anonymous read under its namespace and its address, with its keys as the weight, at least 1', async () => {
  const admit = readGate(noKeys);
  const { asked, binding } = limiter();
  const env = { INDEX: unused, READS: binding };
  const stats = new Observations();
  assert.equal(await admit(reading('203.0.113.7'), env, 'test', 64, stats), 'anonymous');
  await admit(reading('2001:DB8:1:2:3:4:5:6'), env, 'other', 1, stats);
  await admit(reading(undefined), env, 'test', 0, stats);
  // A header that has no shape of a token is no reason to ask for keys or rows.
  await admit(reading('203.0.113.7', 'not-a-token'), env, 'test', 7, stats);
  assert.deepEqual(asked, [
    { key: 'test/203.0.113.7', delta: 64 },
    { key: 'other/2001:db8:1:2', delta: 1 },
    { key: 'test/unknown', delta: 1 },
    { key: 'test/203.0.113.7', delta: 7 },
  ]);
  assert.equal(stats.d1_queries, 0);
});

test('the gate answers a read that the limiter refuses with 429 after one call, and admits a read when the limiter fails', async () => {
  const counted = (binding: RateLimit) =>
    readGate(noKeys)(
      reading('203.0.113.7'),
      { INDEX: unused, READS: binding },
      'test',
      3,
      new Observations(),
    );
  const refusing = limiter(false);
  await assert.rejects(
    counted(refusing.binding),
    (error: unknown) =>
      error instanceof HttpError && error.status === 429 && error.code === 'read_limit',
  );
  assert.deepEqual(refusing.asked, [{ key: 'test/203.0.113.7', delta: 3 }]);
  const failing = limiter(new Error('The limiter is unavailable'));
  assert.equal(await counted(failing.binding), 'anonymous');
  assert.equal(failing.asked.length, 1);
});

test('the gate without the binding asks for no key and no row, whatever a read carries', async () => {
  let requests = 0;
  const admit = readGate(async () => {
    requests++;
    throw new Error('The keys of GitHub are unavailable');
  });
  const stats = new Observations();
  // A token with the header of one that GitHub signed.
  const header = Buffer.from(JSON.stringify({ alg: 'RS256', kid: 'test-key' }));
  const token = `${header.toString('base64url')}.e30.e30`;
  const sender = '203.0.113.7';
  assert.equal(
    await admit(reading(sender, token), { INDEX: unused }, 'test', 64, stats),
    undefined,
  );
  assert.equal(await admit(reading(sender), { INDEX: unused }, 'test', 64, stats), undefined);
  assert.equal(requests, 0);
  // With the binding, the gate asks for the key of the same token, and counts the read.
  const { asked, binding } = limiter();
  const env = { INDEX: unused, READS: binding };
  assert.equal(await admit(reading(sender, token), env, 'test', 64, stats), 'anonymous');
  assert.equal(requests, 1);
  assert.equal(asked.length, 1);
  assert.equal(stats.d1_queries, 0);
});

test('the gate remembers a verified token until it expires, 256 of them at most, the row of a namespace for 10 minutes, and that a namespace has no reader for one', async () => {
  const h = await harness();
  const started = Date.now();
  // Only the clock is faked: the harness's database still answers in real time.
  vi.useFakeTimers({ toFake: ['Date'], now: started });
  try {
    const local = createLocalJWKSet(h.jwks);
    let verifications = 0;
    const admit = readGate((header, token) => {
      verifications++;
      return local(header, token);
    });
    const { asked, binding } = limiter();
    const env = { INDEX: h.db, READS: binding };
    const rows: number[] = [];
    // How the gate admits a read with `token`, the tokens it verified and the reads it counted up
    // to now, and the D1 queries of this read.
    const read = async (token: string, scope = 'test') => {
      const stats = new Observations();
      const admitted = await admit(reading('203.0.113.7', token), env, scope, 64, stats);
      rows.push(stats.d1_rows_read);
      return [admitted, verifications, asked.length, stats.d1_queries];
    };
    const tokens: string[] = [];
    for (let run = 0; run < 257; run++) tokens.push(await h.token({ run_id: String(run) }));
    // The first read verifies its token and reads the namespace's row: one query, two rows.
    assert.deepEqual(await read(tokens[0]!), ['token', 1, 0, 1]);
    assert.deepEqual(rows, [2]);
    assert.deepEqual(await read(tokens[0]!), ['token', 1, 0, 0]);
    // Each further token is verified once, against the row the gate remembers.
    for (const [index, token] of tokens.slice(1, 256).entries())
      assert.deepEqual(await read(token), ['token', index + 2, 0, 0]);
    for (const token of tokens.slice(0, 256))
      assert.deepEqual(await read(token), ['token', 256, 0, 0]);
    // The 257th token takes the place of the first, the oldest. The gate verifies the first
    // again, and still remembers the last ones.
    assert.deepEqual(await read(tokens[256]!), ['token', 257, 0, 0]);
    assert.deepEqual(await read(tokens[255]!), ['token', 257, 0, 0]);
    assert.deepEqual(await read(tokens[0]!), ['token', 258, 0, 0]);
    assert.deepEqual(await read(tokens[256]!), ['token', 258, 0, 0]);
    // A remembered token is a reader of its namespace alone.
    assert.deepEqual(await read(tokens[256]!, 'other'), ['anonymous', 259, 1, 1]);
    assert.deepEqual(asked, [{ key: 'other/203.0.113.7', delta: 64 }]);

    // One second before the tokens expire the gate still takes one, and at their expiry it counts
    // the read: the tokens live 300 seconds.
    vi.setSystemTime(started + 299_000);
    assert.deepEqual(await read(tokens[256]!), ['token', 259, 1, 0]);
    vi.setSystemTime(started + 300_000);
    assert.deepEqual(await read(tokens[256]!), ['anonymous', 260, 2, 0]);
    assert.deepEqual(asked.at(-1), { key: 'test/203.0.113.7', delta: 64 });
    // The gate reads the namespace's row again once it is 10 minutes old.
    vi.setSystemTime(started + 599_000);
    assert.deepEqual(await read(await h.token({ run_id: 'late' })), ['token', 261, 2, 0]);
    vi.setSystemTime(started + 600_000);
    assert.deepEqual(await read(await h.token({ run_id: 'later' })), ['token', 262, 2, 1]);

    // A disabled namespace has no reader. The gate remembers that for a minute, without a query
    // for each read, and then finds the namespace enabled again.
    const other = await h.token({ aud: otherEndpoint });
    await h.db.prepare("UPDATE scopes SET enabled = 0 WHERE scope_id = 'other'").run();
    assert.deepEqual(await read(other, 'other'), ['anonymous', 263, 3, 1]);
    assert.deepEqual(await read(other, 'other'), ['anonymous', 264, 4, 0]);
    await h.db.prepare("UPDATE scopes SET enabled = 1 WHERE scope_id = 'other'").run();
    vi.setSystemTime(started + 659_000);
    assert.deepEqual(await read(other, 'other'), ['anonymous', 265, 5, 0]);
    vi.setSystemTime(started + 660_000);
    assert.deepEqual(await read(other, 'other'), ['token', 266, 5, 1]);
    assert.deepEqual(await read(other, 'other'), ['token', 266, 5, 0]);
  } finally {
    vi.useRealTimers();
    await h.close();
  }
});
