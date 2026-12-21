import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { decode, encode } from 'cborg';
import { CLIENT_VERSION_MESSAGE } from '../../src/errors.ts';
import { defaults, MiB } from '../../src/limits.ts';
import { blobName, bytes, seed, sqlBytes, type Admin } from './fixtures.ts';

export interface Result {
  name: string;
  status: 'passed' | 'failed';
  duration_ms: number;
  error?: string;
}
export interface Report {
  deployment: string;
  endpoint: string;
  // `pull-request`: the run's pull request token stores, on a deployment of the pull request's own.
  mode: 'push' | 'pull-request' | 'read-only';
  started_at: string;
  results: Result[];
}
export interface Options {
  origin: string;
  deployment: string;
  admin: Admin;
  request: (url: string, init?: RequestInit) => Promise<Response>;
  token: (audience: string) => Promise<string>;
  writes: boolean;
  // The head branch of the pull request this run verifies, when it is one. Its token stores
  // while the namespace takes pull request uploads.
  pullRequest?: string;
  full: boolean;
  cron: boolean;
  // The deployment's limit on reads without a token of the repository, in keys a minute. A
  // deployment without the limit has no check of it.
  readLimit?: number;
  cronTimeoutMs?: number;
  pollMs?: number;
  record?: (report: Report) => Promise<void>;
}

type Init = Omit<RequestInit, 'headers'> & { headers?: Record<string, string> };
interface Entry {
  value: Uint8Array;
  blob: string | null;
}

function digest(value: Uint8Array): string {
  return createHash('sha256').update(value).digest('hex');
}
// What a fetch answers for a key that holds entries: the entries newest first, each a value and
// the name of its blob.
function item(key: Uint8Array, ...entries: [value: Uint8Array, blob?: string | null][]) {
  return { key, entries: entries.map(([value, blob = null]) => ({ value, blob })) };
}
// The entries of the first key a fetch answers, newest first.
function entries(result: Record<string, unknown>): Entry[] {
  assert.ok(Array.isArray(result['results']) && result['results'].length > 0);
  const first = (result['results'] as { entries: Entry[] }[])[0]!;
  assert.ok(Array.isArray(first.entries) && first.entries.length > 0);
  return first.entries;
}
function newest(result: Record<string, unknown>): Entry {
  return entries(result)[0]!;
}

const FAILED = 'Cloudflare e2e failed: ';

// Who sent an answer with an unexpected status, for the job log.
// - The Worker states its protocol version on every answer, and its errors are fixed texts: the
//   log gets that text, which names the cause of a `503`.
// - An answer without the header came from Cloudflare, before or in place of the Worker. Its
//   error pages name a code, and its `CF-Ray` header names the request.
// The log gets nothing else of a body or a header, and at most 4 KiB of the body is read.
async function answerer(response: Response): Promise<string> {
  let text = '';
  try {
    const reader = response.body?.getReader();
    const decoder = new TextDecoder();
    while (reader && text.length < 4096) {
      const part = await reader.read();
      if (part.done) break;
      text += decoder.decode(part.value, { stream: true });
    }
    await reader?.cancel();
  } catch {}
  if (response.headers.get('VP-Remote-Cache-Protocol') !== null)
    return /^[A-Za-z ]{1,40}( \([a-z_]{1,40}\))?$/.test(text)
      ? `the Worker's answer "${text}"`
      : "the Worker's answer";
  const code = /\berror(?: code:)? (\d{3,5})\b/i.exec(text)?.[1];
  const ray = /^[0-9a-f]{16}-[A-Z]{3}$/.exec(response.headers.get('CF-Ray') ?? '')?.[0];
  return `not the Worker's answer${code ? `, Cloudflare error ${code}` : ''}${ray ? `, ray ${ray}` : ''}`;
}

// What a failed check tells the job log beyond its name. A log carries no request header, token
// or stored byte, as a report carries none, so the detail is:
// - the message of an assertion, when the suite wrote it: an unexpected status and who answered
//   with it, for example,
// - the name of the comparison otherwise, since Node writes that message from the two values,
// - the name of another error and the code of its cause, such as a request that failed,
// each with the lines of this file that the failure passed through.
export function failureDetail(error: unknown): string {
  if (!(error instanceof Error) || !error.message.startsWith(FAILED)) return '';
  const cause = error.cause;
  if (!(cause instanceof Error)) return '';
  const lines = new Set(
    [...(cause.stack ?? '').matchAll(/suite\.ts:(\d+)/g)].map((match) => `suite.ts:${match[1]}`),
  );
  const at = lines.size ? ` at ${[...lines].slice(0, 3).join(' < ')}` : '';
  if (cause instanceof assert.AssertionError)
    return (cause.generatedMessage ? `assertion ${cause.operator}` : cause.message) + at;
  const code = (cause.cause as { code?: unknown } | undefined)?.code;
  return `${cause.name}${typeof code === 'string' ? ` ${code}` : ''}${at}`;
}

export async function runSuite(options: Options): Promise<Report> {
  const { origin, admin, deployment } = options;
  const report: Report = {
    deployment,
    endpoint: `${origin}/projects/e2e`,
    mode: options.writes
      ? options.pullRequest === undefined
        ? 'push'
        : 'pull-request'
      : 'read-only',
    started_at: new Date().toISOString(),
    results: [],
  };
  const prefix = randomUUID();
  async function check<T>(name: string, action: () => Promise<T>): Promise<T> {
    const start = Date.now();
    let result: T;
    try {
      result = await action();
      report.results.push({ name, status: 'passed', duration_ms: Date.now() - start });
    } catch (error) {
      // Reports contain test names, never request headers, tokens, or server bodies.
      report.results.push({
        name,
        status: 'failed',
        duration_ms: Date.now() - start,
        error:
          error instanceof assert.AssertionError
            ? 'Assertion failed'
            : 'Request or administration failed',
      });
      await options.record?.(report);
      throw new Error(`${FAILED}${name}`, { cause: error });
    }
    await options.record?.(report);
    return result;
  }
  // Every request states protocol version 2, as the client does. `version` replaces the value,
  // and null sends no header, as a version 1 client.
  async function call(
    scope: string,
    path: string,
    // One status, or the statuses a check accepts.
    expected: number | number[],
    init: Init = {},
    version: string | null = '2',
  ) {
    const response = await options.request(`${origin}/projects/${scope}/${path}`, {
      ...init,
      headers: {
        ...init.headers,
        ...(version === null ? {} : { 'VP-Remote-Cache-Protocol': version }),
      },
      redirect: 'error',
      signal: AbortSignal.timeout(path === 'store' ? 130000 : 30000),
    });
    const status = response.status;
    if (![expected].flat().includes(status))
      assert.fail(
        `${scope}/${path}: unexpected HTTP status ${status}, expected ${String(expected)} (${await answerer(response)})`,
      );
    assert.equal(
      response.headers.get('X-Remote-Cache-Deployment'),
      deployment,
      'Deployment changed during verification',
    );
    assert.equal(response.headers.get('Cache-Control'), 'no-store');
    assert.equal(response.headers.get('VP-Remote-Cache-Protocol'), '2');
    assert.ok(response.headers.get('X-Request-Id'));
    if (status === 200 && path.startsWith('blob/'))
      assert.equal(response.headers.get('Content-Type'), 'application/octet-stream');
    if (status >= 400)
      assert.equal(
        response.headers.get('Content-Type'),
        // The message for a client of an earlier version is JSON.
        status === 400 && version !== '2' ? 'application/json' : 'text/plain; charset=utf-8',
      );
    return response;
  }
  async function body(response: Response): Promise<Uint8Array> {
    const reader = response.body?.getReader();
    if (!reader) return new Uint8Array();
    const chunks: Uint8Array[] = [];
    let size = 0;
    try {
      while (true) {
        const part = await reader.read();
        if (part.done) break;
        size += part.value.length;
        assert.ok(size <= defaults.blob + MiB, 'Response exceeds the test limit');
        chunks.push(part.value);
      }
      const combined = Buffer.concat(chunks);
      return new Uint8Array(combined.buffer, combined.byteOffset, combined.byteLength);
    } finally {
      await reader.cancel();
    }
  }
  async function envelope(response: Response): Promise<Record<string, unknown>> {
    assert.equal(response.headers.get('Content-Type'), 'application/cbor');
    const value: unknown = decode(await body(response));
    assert.ok(value && typeof value === 'object' && !Array.isArray(value));
    return value as Record<string, unknown>;
  }
  // A fetch names its keys, the ones it wants most first.
  async function lookup(keys: Uint8Array[], status = 200, scope = 'e2e') {
    return call(scope, 'fetch', status, {
      method: 'POST',
      headers: { 'Content-Type': 'application/cbor' },
      body: encode({ keys }),
    });
  }
  // A blob part gets the name the client gives its bytes, unless `blobName` says otherwise: a
  // name of its own, or null for none. `blobName` without a blob part names a blob the namespace
  // holds. `stream` sends the body as a stream, which states no `Content-Length`. `blobFirst`
  // sends the blob part before the metadata, which the server refuses.
  async function store(
    key: Uint8Array,
    value: Uint8Array,
    blob?: Uint8Array,
    options: {
      blobFirst?: boolean;
      status?: number | number[];
      token?: string;
      stream?: boolean;
      blobName?: string | null;
    } = {},
  ) {
    const form = new FormData();
    function addBlob(): void {
      if (blob !== undefined)
        form.append('blob', new Blob([blob], { type: 'application/octet-stream' }));
    }
    if (options.blobFirst) addBlob();
    const name =
      options.blobName !== undefined
        ? options.blobName
        : blob === undefined
          ? null
          : blobName(blob);
    form.append(
      'metadata',
      new Blob([encode({ key, value, ...(name === null ? {} : { blob: name }) })], {
        type: 'application/cbor',
      }),
    );
    if (!options.blobFirst) addBlob();
    const authorization = `Bearer ${options.token ?? (await storeToken())}`;
    if (!options.stream)
      return call('e2e', 'store', options.status ?? 200, {
        method: 'POST',
        headers: { Authorization: authorization },
        body: form,
      });
    const request = new Request(`${origin}/projects/e2e/store`, { method: 'POST', body: form });
    return call('e2e', 'store', options.status ?? 200, {
      method: 'POST',
      headers: { ...Object.fromEntries(request.headers), Authorization: authorization },
      body: request.body,
      duplex: 'half',
    } as Init);
  }
  function storeToken(): Promise<string> {
    return options.token(`${origin}/projects/e2e`);
  }
  // A namespace is charged for its entries' values and its blobs, and counts its entries. An
  // upload in flight is charged to no counter. Real Cron can delete older runs during a check, so
  // the checks compare these invariants rather than totals.
  const accounting = `SELECT
    (SELECT coalesce(sum(charged_bytes), 0) FROM scopes)
      - (SELECT coalesce(sum(value_size), 0) FROM entries)
      - (SELECT coalesce(sum(size), 0) FROM blobs) AS bytes_delta,
    (SELECT coalesce(sum(entry_count), 0) FROM scopes)
      - (SELECT count(*) FROM entries) AS entries_delta`;
  // The stores in flight, and the failed ones that wait for Cron. A store that the server refuses
  // before it reserves adds none.
  const uploads = async () =>
    (await admin.sql('SELECT upload_id FROM uploads')).map((row) => row['upload_id']);
  const fixture = await check('deployed revision and D1/R2 readiness', async () => {
    const seeded = await seed(
      admin,
      'e2e',
      `${prefix}-fixture`,
      bytes(`value:${deployment}`),
      bytes(`blob:${deployment}`),
    );
    const until = Date.now() + 120000;
    while (true) {
      const response = await options.request(`${origin}/projects/e2e/fetch`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/cbor', 'VP-Remote-Cache-Protocol': '2' },
        body: encode({ keys: [seeded.key] }),
        redirect: 'error',
        signal: AbortSignal.timeout(15000),
      });
      if (
        response.status === 200 &&
        response.headers.get('X-Remote-Cache-Deployment') === deployment
      ) {
        assert.deepEqual(newest(await envelope(response)).value, seeded.value);
        return seeded;
      }
      await response.body?.cancel();
      assert.ok(Date.now() < until, 'Deployment did not become ready');
      await delay(options.pollMs ?? 3000);
    }
  });
  await check('manual verification fixture is available at the advertised endpoint', async () => {
    const manual = newest(
      await envelope(await lookup([bytes('manual-verification')], 200, 'manual')),
    );
    assert.deepEqual(manual.value, bytes(`deployment:${deployment}`));
    assert.equal(typeof manual.blob, 'string');
    assert.deepEqual(
      await body(await call('manual', `blob/${manual.blob}`, 200)),
      bytes('Public remote cache verification blob\n'),
    );
  });
  await check('a client of an earlier protocol version gets a message to upgrade', async () => {
    const refused = async (response: Response) =>
      assert.deepEqual(JSON.parse(Buffer.from(await body(response)).toString()), {
        error: CLIENT_VERSION_MESSAGE,
      });
    const read = {
      method: 'POST',
      headers: { 'Content-Type': 'application/cbor' },
      body: encode({ keys: [fixture.key] }),
    };
    // A request without the header comes from a version 1 client, whatever it asks for. A store
    // gets the message before the server looks at its token.
    await refused(await call('e2e', 'fetch', 400, read, null));
    await refused(await call('e2e', 'store', 400, { method: 'POST' }, null));
    await refused(await call('e2e', `blob/${fixture.blobName}`, 400, {}, null));
    // A version below 2, and a value that is no version.
    for (const version of ['1', 'two'])
      await refused(await call('e2e', 'fetch', 400, read, version));
    // A route the server doesn't know is `404` first.
    await body(await call('unknown', 'fetch', 404, { method: 'POST' }, null));
  });
  await check('anonymous reads preserve data and counters', async () => {
    // A fetch records a use only when the recorded one is half a retention old, or a seventh of
    // this namespace's day near a limit, so these reads write nothing.
    const row = `SELECT seq, value_object, value_size, blob, used_at FROM entries
      WHERE scope_id = 'e2e' AND key = ${sqlBytes(fixture.key)}`;
    const before = await admin.sql(row);
    assert.equal(before.length, 1);
    assert.deepEqual(await admin.sql(accounting), [{ bytes_delta: 0, entries_delta: 0 }]);
    assert.deepEqual(await envelope(await lookup([fixture.key])), {
      results: [item(fixture.key, [fixture.value, fixture.blobName])],
    });
    assert.deepEqual(await body(await call('e2e', `blob/${fixture.blobName}`, 200)), fixture.blob);
    assert.deepEqual(await admin.sql(row), before);
    assert.deepEqual(await admin.sql(accounting), [{ bytes_delta: 0, entries_delta: 0 }]);
  });
  const listed = await check(
    'a fetch answers several keys in their order, newest entry first',
    async () => {
      const versions = `${prefix}-versions`;
      const older = await seed(admin, 'e2e', versions, bytes('older'));
      const newer = await seed(admin, 'e2e', versions, bytes('newer'));
      const held = await Promise.all(
        [35, 30, 24, 19, 13, 7, 2].map((i) =>
          seed(admin, 'e2e', `${prefix}-many-${i}`, bytes(`many-${i}`)),
        ),
      );
      // 40 keys, of which nine hold the ten values the fetch reads: more than the six R2 reads a
      // Worker starts at a time. The request's order isn't the order of the keys' bytes.
      const keys = [
        newer.key,
        ...Array.from({ length: 38 }, (_, i) => bytes(`${prefix}-many-${37 - i}`)),
        fixture.key,
      ];
      assert.deepEqual(await envelope(await lookup(keys)), {
        results: [
          item(newer.key, [newer.value], [older.value]),
          ...held.map((entry) => item(entry.key, [entry.value])),
          item(fixture.key, [fixture.value, fixture.blobName]),
        ],
      });
      // A key without entries has no item, and a key named twice counts once.
      assert.deepEqual(
        await envelope(await lookup([bytes(`${prefix}-missing`), fixture.key, fixture.key])),
        { results: [item(fixture.key, [fixture.value, fixture.blobName])] },
      );
      await body(await lookup([bytes(`${prefix}-missing`), bytes(`${prefix}-absent`)], 404));
      // The server ignores a request field it doesn't know.
      assert.deepEqual(
        await envelope(
          await call('e2e', 'fetch', 200, {
            method: 'POST',
            headers: { 'Content-Type': 'application/cbor' },
            body: encode({ keys: [newer.key], later: [1, { field: true }] }),
          }),
        ),
        { results: [item(newer.key, [newer.value], [older.value])] },
      );
      return newer;
    },
  );
  await check('missing data, namespace isolation, and malformed reads', async () => {
    await body(await lookup([bytes(`${prefix}-missing`)], 404));
    await body(await lookup([fixture.key], 404, 'other'));
    await body(await call('other', `blob/${fixture.blobName}`, 404));
    await body(await call('e2e', `blob/${blobName(bytes(`${prefix}-missing`))}`, 404));
    await body(await call('unknown', 'fetch', 404, { method: 'POST' }));
    // Bytes that aren't CBOR, no key, a version 1 request's one `key`, and a key that isn't bytes.
    for (const malformed of [
      Uint8Array.of(255),
      encode({ keys: [] }),
      encode({ key: fixture.key }),
      encode({ keys: [fixture.key, 'text'] }),
    ])
      await body(
        await call('e2e', 'fetch', 400, {
          method: 'POST',
          headers: { 'Content-Type': 'application/cbor' },
          body: malformed,
        }),
      );
    await body(await lookup([fixture.key, new Uint8Array(defaults.key + 1)], 413));
  });
  if (options.readLimit !== undefined) {
    const limit = options.readLimit;
    await check(
      'anonymous reads past the limit get 429, and a read with a token of the repository is served',
      async () => {
        // The namespace `limited` holds nothing and takes the flood alone, so no other check's
        // reads are counted with it. A fetch counts as its keys, 64 at most: the fewest requests
        // reach the limit with fetches of 64 keys, and a key without an entry costs no R2 read.
        const keys = Array.from({ length: 64 }, (_, i) => bytes(`${prefix}-limited-${i}`));
        const absent = blobName(bytes(`${prefix}-limited`));
        const authorized = async () => ({
          Authorization: `Bearer ${await options.token(`${origin}/projects/limited`)}`,
        });
        const fetch = (expected: number | number[], headers: Record<string, string> = {}) =>
          call('limited', 'fetch', expected, {
            method: 'POST',
            headers: { 'Content-Type': 'application/cbor', ...headers },
            body: encode({ keys }),
          });
        // A refused read says when the client may go on.
        const refused = async (response: Response) => {
          assert.equal(Buffer.from(await body(response)).toString(), 'Too many requests');
          assert.equal(response.headers.get('Retry-After'), '60');
        };
        // Fetches without a token, 16 at a time, until one is refused. Cloudflare counts in each of
        // its locations and approximately, so the first refusal can come late: the flood gives up
        // at seven times the limit. An address that an earlier run took past the limit within the
        // minute is refused at once.
        const flood = async () => {
          for (let sent = 0; sent * 64 < 7 * limit; sent += 16) {
            const answers = await Promise.all(Array.from({ length: 16 }, () => fetch([404, 429])));
            let found = false;
            for (const answer of answers)
              if (answer.status === 429) {
                await refused(answer);
                found = true;
              } else await body(answer);
            if (found) return;
          }
          assert.fail('No anonymous read was refused');
        };
        for (let attempt = 0; ; attempt++) {
          await flood();
          // A read with a token of the namespace's repository is not counted: the fetch is a
          // miss, and so is the download.
          const token = await authorized();
          await body(await fetch(404, token));
          await body(await call('limited', `blob/${absent}`, 404, { headers: token }));
          // A download without a token counts against the same limit, so the reads with the token
          // were served between two refused ones. A count belongs to its minute and is
          // approximate: after a download that is served, the check starts again.
          const download = await call('limited', `blob/${absent}`, [404, 429]);
          if (download.status === 429) {
            await refused(download);
            break;
          }
          await body(download);
          assert.ok(attempt < 3, 'No anonymous blob download was refused');
        }
        // The count is the namespace's: this address still reads the others without a token.
        assert.deepEqual(newest(await envelope(await lookup([fixture.key]))).value, fixture.value);
        assert.deepEqual(
          await body(await call('e2e', `blob/${fixture.blobName}`, 200)),
          fixture.blob,
        );
        await body(await lookup([fixture.key], 404, 'other'));
      },
    );
  }
  await check('missing, forged, and wrong-audience credentials cannot write', async () => {
    const before = new Set(await uploads());
    await body(await call('e2e', 'store', 401, { method: 'POST' }));
    await body(
      await call('e2e', 'store', 401, {
        method: 'POST',
        headers: { Authorization: 'Bearer forged' },
      }),
    );
    await body(
      await store(fixture.key, bytes('rejected'), undefined, {
        token: await options.token(`${origin}/projects/other`),
        status: 403,
      }),
    );
    // A pull request's token stores while the namespace takes them, which a later check covers.
    if (!options.writes && options.pullRequest === undefined)
      await body(await store(fixture.key, bytes('rejected'), undefined, { status: 403 }));
    // A refused store reserves nothing and adds no entry.
    assert.ok((await uploads()).every((id) => before.has(id)));
    assert.deepEqual(
      await admin.sql(
        `SELECT count(*) AS count FROM entries WHERE scope_id = 'e2e' AND key = ${sqlBytes(fixture.key)}`,
      ),
      [{ count: 1 }],
    );
  });
  await check('policy withdrawal takes effect without redeployment', async () => {
    try {
      await admin.sql("UPDATE scopes SET enabled = 0 WHERE scope_id = 'e2e'");
      await body(await lookup([fixture.key], 404));
      await body(await call('e2e', `blob/${fixture.blobName}`, 404));
    } finally {
      await admin.sql("UPDATE scopes SET enabled = 1 WHERE scope_id = 'e2e'");
    }
    assert.deepEqual(newest(await envelope(await lookup([fixture.key]))).value, fixture.value);
  });
  await check('missing and resized live R2 objects have the correct answers', async () => {
    // R2 lost two values: a key's only entry, and the newer of another key's two entries. The
    // server drops the row of such an entry, so these fixtures are this check's own.
    const only = await seed(admin, 'e2e', `${prefix}-lost-only`, bytes('only'));
    const kept = await seed(admin, 'e2e', `${prefix}-lost`, bytes('kept'));
    const lost = await seed(admin, 'e2e', `${prefix}-lost`, bytes('lost'));
    await admin.delete(only.valueObject);
    await admin.delete(lost.valueObject);
    // A fetch whose only entry has no value object is a miss.
    await body(await lookup([only.key], 404));
    // A fetch leaves such an entry out, and answers the key's other entry and the other keys.
    assert.deepEqual(await envelope(await lookup([only.key, lost.key, fixture.key])), {
      results: [item(kept.key, [kept.value]), item(fixture.key, [fixture.value, fixture.blobName])],
    });
    // The rows go after the response, so the check waits for them.
    const rows = `SELECT value_object FROM entries
      WHERE scope_id = 'e2e' AND key IN (${sqlBytes(only.key)}, ${sqlBytes(lost.key)})`;
    const until = Date.now() + 30000;
    while ((await admin.sql(rows)).length > 1) {
      assert.ok(Date.now() < until, 'The server did not drop the entries');
      await delay(options.pollMs ?? 1000);
    }
    assert.deepEqual(await admin.sql(rows), [{ value_object: kept.valueObject }]);
    assert.deepEqual(await admin.sql(accounting), [{ bytes_delta: 0, entries_delta: 0 }]);
    // An object of another size is a fault: a fetch that reads it fails as a whole, and keeps the
    // entry.
    try {
      await admin.put(fixture.valueObject, new Uint8Array(fixture.value.length + 1));
      await body(await lookup([fixture.key], 503));
      await body(await lookup([listed.key, fixture.key], 503));
      assert.deepEqual(newest(await envelope(await lookup([listed.key]))).value, listed.value);
    } finally {
      await admin.put(fixture.valueObject, fixture.value);
    }
    assert.deepEqual(newest(await envelope(await lookup([fixture.key]))).value, fixture.value);
    try {
      await admin.delete(fixture.blobObject);
      await body(await call('e2e', `blob/${fixture.blobName}`, 404));
    } finally {
      await admin.put(fixture.blobObject, fixture.blob!);
    }
  });

  if (options.pullRequest !== undefined)
    await check('a pull request token stores until the namespace turns that off', async () => {
      const key = bytes(`${prefix}-pull-request`);
      assert.deepEqual(await envelope(await store(key, bytes('pull request'))), {});
      try {
        await admin.sql("UPDATE scopes SET pull_requests = 0 WHERE scope_id = 'e2e'");
        await body(await store(key, bytes('rejected'), undefined, { status: 403 }));
      } finally {
        await admin.sql("UPDATE scopes SET pull_requests = 1 WHERE scope_id = 'e2e'");
      }
      assert.deepEqual(await envelope(await lookup([key])), {
        results: [item(key, [bytes('pull request')])],
      });
    });

  // The server asks for the length after it authorized the token, so this check needs a token
  // that may store: a push's, or a pull request's while the namespace takes those.
  if (options.writes || options.pullRequest !== undefined)
    await check(
      'a store without Content-Length gets 411, unless the edge states its length',
      async () => {
        const key = bytes(`${prefix}-no-length`);
        const value = bytes('unsized');
        const before = new Set(await uploads());
        // A streamed body states no length, and workerd passes the request on as it is. Cloudflare's
        // edge is reported to buffer such a body and to add the header before the Worker runs, which
        // its documentation doesn't say. There the Worker sees a store that states its length and
        // takes it.
        const response = await store(key, value, undefined, { stream: true, status: [411, 200] });
        if (response.status === 411) {
          assert.equal(Buffer.from(await body(response)).toString(), 'Length required');
          await body(await lookup([key], 404));
        } else {
          assert.deepEqual(await envelope(response), {});
          assert.deepEqual(entries(await envelope(await lookup([key]))), [{ value, blob: null }]);
        }
        // Refused or stored, no upload is left.
        assert.ok((await uploads()).every((id) => before.has(id)));
      },
    );

  if (options.writes) {
    await check('real GitHub OIDC permits opaque and empty HTTP stores', async () => {
      const key = new Uint8Array();
      const value = Uint8Array.of(0, 255, 159, 255);
      const empty = new Uint8Array();
      assert.deepEqual(await envelope(await store(key, value)), {});
      assert.deepEqual(await envelope(await store(key, value, empty)), {});
      assert.equal((await body(await call('e2e', `blob/${blobName(empty)}`, 200))).length, 0);
      // An entry without a blob has `null`, and an empty blob has a name.
      assert.deepEqual(entries(await envelope(await lookup([key]))).slice(0, 2), [
        { value, blob: blobName(empty) },
        { value, blob: null },
      ]);
    });
    await check('added entries keep a key coherent, newest first', async () => {
      const a = bytes(`${prefix}-A`),
        b = bytes(`${prefix}-B`);
      const old = blobName(bytes('old-blob'));
      await body(await store(a, bytes('old'), bytes('old-blob')));
      await body(await store(b, bytes('B')));
      assert.deepEqual(await envelope(await lookup([a])), {
        results: [item(a, [bytes('old'), old])],
      });
      await body(await store(a, bytes('added')));
      assert.deepEqual(await envelope(await lookup([b, bytes(`${prefix}-missing`), a])), {
        results: [item(b, [bytes('B')]), item(a, [bytes('added')], [bytes('old'), old])],
      });
      assert.deepEqual(await body(await call('e2e', `blob/${old}`, 200)), bytes('old-blob'));
    });
    await check('a store that names a blob shares it instead of uploading', async () => {
      const source = bytes(`${prefix}-source`),
        sharer = bytes(`${prefix}-sharer`),
        blob = bytes(`shared-blob:${prefix}`);
      const name = blobName(blob);
      assert.deepEqual(await envelope(await store(source, bytes('source'), blob)), {});
      assert.deepEqual(await body(await call('e2e', `blob/${name}`, 200)), blob);
      assert.deepEqual(
        await envelope(await store(sharer, bytes('sharer'), undefined, { blobName: name })),
        {},
      );
      assert.deepEqual(await envelope(await lookup([sharer, source])), {
        results: [item(sharer, [bytes('sharer'), name]), item(source, [bytes('source'), name])],
      });
      // Both entries name one blob, which the namespace holds and pays for once.
      const held = `SELECT (SELECT count(*) FROM entries WHERE scope_id = 'e2e' AND blob = ?1) AS entries,
        count(*) AS blobs, sum(size) AS bytes FROM blobs WHERE scope_id = 'e2e' AND name = ?1`;
      assert.deepEqual(await admin.sql(held, [name]), [
        { entries: 2, blobs: 1, bytes: blob.length },
      ]);
      // A name the namespace doesn't hold is a miss, and bytes need a name. Neither store leaves
      // an upload.
      const before = new Set(await uploads());
      await body(
        await store(sharer, bytes('rejected'), undefined, {
          blobName: blobName(bytes(`absent-blob:${prefix}`)),
          status: 404,
        }),
      );
      await body(await store(sharer, bytes('rejected'), blob, { blobName: null, status: 400 }));
      assert.ok((await uploads()).every((id) => before.has(id)));
      assert.equal(entries(await envelope(await lookup([sharer]))).length, 1);
      // New bytes under the name replace it for every entry that names it.
      const replaced = bytes(`replaced-blob:${prefix}`);
      await body(await store(source, bytes('replaced'), replaced, { blobName: name }));
      assert.deepEqual(await body(await call('e2e', `blob/${name}`, 200)), replaced);
      assert.deepEqual(await admin.sql(held, [name]), [
        { entries: 3, blobs: 1, bytes: replaced.length },
      ]);
    });
    await check('an upload over 5 MiB and its download preserve bytes', async () => {
      const value = new Uint8Array(250000).fill(149),
        blob = new Uint8Array(5 * MiB + 17).fill(61);
      const key = bytes(`${prefix}-large`);
      // The metadata comes first: a store learns from it what its blob is before it reserves. The
      // refused store is short, so the client has sent it whole when the answer comes: the write
      // of a long body can fail once the server has answered and closed the connection.
      await body(
        await store(key, bytes('value'), bytes('first'), { blobFirst: true, status: 400 }),
      );
      await body(await lookup([key], 404));
      await body(await store(key, value, blob));
      const stored = newest(await envelope(await lookup([key])));
      assert.deepEqual(stored.value, value);
      assert.equal(stored.blob, `sha256-${digest(blob)}`);
      assert.equal(digest(await body(await call('e2e', `blob/${stored.blob}`, 200))), digest(blob));
    });
    await check('concurrent HTTP stores keep both complete entries', async () => {
      const key = bytes(`${prefix}-concurrent`);
      await Promise.all(
        [0, 1].map(async (i) => body(await store(key, bytes(String(i)), bytes(String(i))))),
      );
      const kept = entries(await envelope(await lookup([key])));
      assert.equal(kept.length, 2);
      for (const entry of kept)
        assert.deepEqual(await body(await call('e2e', `blob/${entry.blob}`, 200)), entry.value);
    });
    await check('malformed uploads and a full namespace preserve recently used data', async () => {
      const token = await storeToken();
      await body(
        await call('e2e', 'store', 400, {
          method: 'POST',
          headers: {
            Authorization: `Bearer ${token}`,
            'Content-Type': 'multipart/form-data; boundary=x',
          },
          body: '--x\r\nContent-Disposition: form-data; name="metadata"\r\nContent-Type: application/cbor\r\n\r\ntruncated',
        }),
      );
      const limit = (await admin.sql("SELECT byte_limit FROM scopes WHERE scope_id = 'e2e'"))[0]![
        'byte_limit'
      ];
      assert.equal(typeof limit, 'number');
      // A store whose request is longer than `unreserved` reserves its length before it writes. A
      // shorter one reserves nothing, and its bytes count once it has published.
      const reserving = new Uint8Array(defaults.unreserved + 1).fill(83);
      // Two entries used less recently than this run's others, each larger than the store that
      // takes its room: making room never reaches the entries used since.
      const idle = await Promise.all(
        [2 * defaults.unreserved, 8192].map((size, i) =>
          seed(admin, 'e2e', `${prefix}-idle-${i}`, new Uint8Array(size)),
        ),
      );
      await admin.sql(
        `UPDATE entries SET used_at = unixepoch() - 3600 WHERE scope_id = 'e2e'
          AND key IN (${idle.map((entry) => sqlBytes(entry.key)).join(', ')})`,
      );
      const fits = async () =>
        assert.deepEqual(
          await admin.sql(
            "SELECT charged_bytes <= byte_limit AS fits FROM scopes WHERE scope_id = 'e2e'",
          ),
          [{ fits: 1 }],
        );
      try {
        // A store that reserves more than the namespace's limit is refused, and drops nothing.
        await admin.sql("UPDATE scopes SET byte_limit = 1 WHERE scope_id = 'e2e'");
        await body(await store(fixture.key, reserving, undefined, { status: 413 }));
        assert.deepEqual(await envelope(await lookup(idle.map((entry) => entry.key))), {
          results: idle.map((entry) => item(entry.key, [entry.value])),
        });
        // A full namespace refuses no store: its least recently used entries go to make room.
        // They go before the upload of a store that reserves.
        await admin.sql("UPDATE scopes SET byte_limit = charged_bytes WHERE scope_id = 'e2e'");
        assert.deepEqual(await envelope(await store(bytes(`${prefix}-reserved`), reserving)), {});
        await fits();
        // They go after the publication of a store that reserves nothing.
        await admin.sql("UPDATE scopes SET byte_limit = charged_bytes WHERE scope_id = 'e2e'");
        assert.deepEqual(await envelope(await store(bytes(`${prefix}-room`), bytes('room'))), {});
        await fits();
      } finally {
        await admin.sql("UPDATE scopes SET byte_limit = ? WHERE scope_id = 'e2e'", [Number(limit)]);
      }
      assert.deepEqual(
        await envelope(
          await lookup([bytes(`${prefix}-reserved`), bytes(`${prefix}-room`), fixture.key]),
        ),
        {
          results: [
            item(bytes(`${prefix}-reserved`), [reserving]),
            item(bytes(`${prefix}-room`), [bytes('room')]),
            item(fixture.key, [fixture.value, fixture.blobName]),
          ],
        },
      );
      assert.deepEqual(await admin.sql(accounting), [{ bytes_delta: 0, entries_delta: 0 }]);
    });
    if (options.full)
      await check('maximum values and four concurrent 64 MiB HTTP uploads', async () => {
        // An isolate admits four stores at every limit at once. Their blobs go to R2 as they
        // arrive, so the four hold 36 MiB of metadata and values, and no blob.
        await Promise.all(
          [0, 1, 2, 3].map(async (i) => {
            const key = bytes(`${prefix}-maximum-${i}`),
              value = new Uint8Array(defaults.value).fill(17 + i);
            const blob = new Uint8Array(defaults.blob).fill(29 + i);
            await body(await store(key, value, blob));
            const stored = newest(await envelope(await lookup([key])));
            assert.equal(digest(stored.value), digest(value));
            assert.equal(
              digest(await body(await call('e2e', `blob/${stored.blob}`, 200))),
              digest(blob),
            );
          }),
        );
      });
  }

  await check(
    options.cron
      ? 'real Cron deletes expired entries and their objects, and releases accounting'
      : 'expired entries are immediately unavailable',
    async () => {
      const expired = await seed(
        admin,
        'e2e',
        `${prefix}-expired`,
        bytes('expired'),
        bytes(`expired-blob:${prefix}`),
      );
      const entry = `scope_id = 'e2e' AND key = ${sqlBytes(expired.key)}`;
      // An entry whose recorded use is a retention and a half old is gone for a fetch. Its blob stays until
      // Cron deletes the entry. Cron deletes an entry that has been gone for the grace period,
      // which a last use of 0 has.
      await admin.sql(`UPDATE entries SET used_at = 0 WHERE ${entry}`);
      await body(await lookup([expired.key], 404));
      if (options.cron) {
        const until = Date.now() + (options.cronTimeoutMs ?? 25 * 60000);
        while ((await admin.sql(`SELECT seq FROM entries WHERE ${entry}`)).length) {
          assert.ok(Date.now() < until, 'Cron did not remove the entry');
          await delay(options.pollMs ?? 30000);
        }
        // The run that deleted the row deleted the value object first, and queued nothing for it.
        assert.equal(await admin.exists(expired.valueObject), false);
        assert.deepEqual(
          await admin.sql('SELECT count(*) AS queued FROM garbage WHERE object = ?', [
            expired.valueObject,
          ]),
          [{ queued: 0 }],
        );
        // The blob went with the last entry that named it.
        await body(await call('e2e', `blob/${expired.blobName}`, 404));
        // The blob's object waits out a grace period, which ends here for it.
        assert.deepEqual(
          await admin.sql('UPDATE garbage SET delete_after = 0 WHERE object = ? RETURNING object', [
            expired.blobObject,
          ]),
          [{ object: expired.blobObject }],
        );
        while (
          (await admin.sql('SELECT object FROM garbage WHERE object = ?', [expired.blobObject]))
            .length
        ) {
          assert.ok(Date.now() < until, 'Cron did not delete the blob object');
          await delay(options.pollMs ?? 30000);
        }
        assert.equal(await admin.exists(expired.blobObject), false);
        assert.deepEqual(await admin.sql(accounting), [{ bytes_delta: 0, entries_delta: 0 }]);
      }
    },
  );
  return report;
}
