import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { decode, encode } from 'cborg';
import { CLIENT_VERSION_MESSAGE } from '../../src/errors.ts';
import { defaults, FETCH_KEYS, MiB } from '../../src/limits.ts';
import { blobName, bytes, digest, seed, sqlBytes, type Admin } from './fixtures.ts';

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
  // How many requests went again because Cloudflare's edge answered `404` in the Worker's place.
  resent: number;
  // The upload whose client left: the bytes sent when the Worker had its row, of the length that
  // the upload stated. The two are equal when the edge read the body whole first.
  left?: { sent: number; length: number };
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
  // Set on a deployment that only this run uses. The run sends the maximum payloads there, purges
  // `e2e`, and waits for Cloudflare's Cron to remove what expired and what the purge withdrew.
  // `operate` runs a command of the operator on the deployment.
  own?: { operate: (args: string[]) => Promise<void> };
  // The deployment's limit on reads without a token of the repository, in keys a minute. A
  // deployment without the limit has no check of it.
  readLimit?: number;
  // How long the run waits for Cron: 20 minutes unless given. A new Cron trigger can take 15 minutes
  // to reach Cloudflare's servers.
  cronTimeoutMs?: number;
  pollMs?: number;
  // How long the deployment has to answer every request before the checks start. Unset, its first
  // answer starts them. For about half a minute after a deployment, an edge server now and then
  // gives another answer: its own in place of a Worker that was just created, or the previous
  // deployment's on shared staging.
  settleMs?: number;
  // How long a write whose body is incomplete waits for the Worker before it sends the rest: 5
  // seconds unless given. An edge can read the body whole before the Worker runs.
  answerMs?: number;
  record?: (report: Report) => Promise<void>;
}

type Init = Omit<RequestInit, 'headers'> & { headers?: Record<string, string> };
// What a write, a store or an upload, sends beside its bytes.
interface Write {
  // One status, or the statuses a check accepts.
  status?: number | number[];
  // The token of the write: the run's own unless given, and null for a write without credentials.
  token?: string | null;
  // Send the body as a stream, which states no `Content-Length`.
  stream?: boolean;
  // Headers that replace the write's own. A header whose value is undefined is not sent.
  headers?: Record<string, string | undefined>;
}
interface Entry {
  value: Uint8Array;
  blob: string | null;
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
// The request of a fetch, whose body holds `fields`.
function fetchRequest(fields: unknown, headers: Record<string, string> = {}) {
  return {
    method: 'POST',
    headers: { 'Content-Type': 'application/cbor', ...headers },
    body: encode(fields),
  };
}

const FAILED = 'Cloudflare e2e failed: ';
// How many times a request is sent before a `404` of Cloudflare's edge fails its check.
const EDGE_ATTEMPTS = 10;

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
  if (response.headers.has('VP-Remote-Cache-Protocol'))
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
// - the name of another error, and the HTTP status of Cloudflare's API or the code of its cause,
//   such as a request that failed,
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
  const status = (cause as { status?: unknown }).status;
  return `${cause.name}${typeof status === 'number' ? ` HTTP ${status}` : ''}${typeof code === 'string' ? ` ${code}` : ''}${at}`;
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
    resent: 0,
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
    let response: Response;
    for (let attempt = 1; ; attempt++) {
      response = await options.request(`${origin}/projects/${scope}/${path}`, {
        ...init,
        headers: {
          ...init.headers,
          ...(version === null ? {} : { 'VP-Remote-Cache-Protocol': version }),
        },
        redirect: 'error',
        // A write lasts as long as its body takes to arrive.
        signal: AbortSignal.timeout(path === 'store' || init.method === 'PUT' ? 130000 : 30000),
      });
      // The Worker states its protocol version on every answer, a `404` included. A `404`
      // without it is Cloudflare's own: an edge server that doesn't have a new route yet, while
      // other servers already pass requests to the Worker. A deployment made minutes ago gets
      // such answers after its first ones succeeded. The request never reached the Worker, so
      // it goes again.
      // - Another status without the header fails the check: an error page of Cloudflare's can
      //   say that the Worker passed a limit.
      // - A body that is a stream can't be sent twice.
      if (
        response.status !== 404 ||
        response.headers.has('VP-Remote-Cache-Protocol') ||
        init.body instanceof ReadableStream ||
        attempt === EDGE_ATTEMPTS
      )
        break;
      await response.body?.cancel();
      report.resent++;
      await delay(options.pollMs ?? 3000);
    }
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
    // A blob's path answers a download with the bytes, and an upload with CBOR.
    if (status === 200 && path.startsWith('blob/') && init.method !== 'PUT')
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
    } catch (error) {
      if (error instanceof assert.AssertionError) throw error;
      // A read that fails says how far the body got: a timeout after no byte is a stall, and one
      // after most of the body is a slow transfer. A count is safe in a public log.
      const failure = new Error('The response body ended early', { cause: error });
      failure.name = `${error instanceof Error ? error.name : 'Error'} after ${size} bytes`;
      throw failure;
    } finally {
      await reader.cancel().catch(() => {});
    }
  }
  async function envelope(response: Response): Promise<Record<string, unknown>> {
    assert.equal(response.headers.get('Content-Type'), 'application/cbor');
    const value: unknown = decode(await body(response));
    assert.ok(value && typeof value === 'object' && !Array.isArray(value));
    return value as Record<string, unknown>;
  }
  const text = async (response: Response) => Buffer.from(await body(response)).toString();
  // A fetch names its keys, the ones it wants most first.
  async function lookup(keys: Uint8Array[], status: number | number[] = 200, scope = 'e2e') {
    return call(scope, 'fetch', status, fetchRequest({ keys }));
  }
  // Ask `done` until it holds, with a pause of `ms` unless the options give another, and fail with
  // `message` once `until` has passed.
  async function eventually(
    done: () => Promise<boolean>,
    message: string | (() => string),
    until = Date.now() + 30000,
    ms = 1000,
  ): Promise<void> {
    while (!(await done())) {
      assert.ok(Date.now() < until, typeof message === 'string' ? message : message());
      await delay(options.pollMs ?? ms);
    }
  }
  function storeToken(): Promise<string> {
    return options.token(`${origin}/projects/e2e`);
  }
  // A write is a store or an upload. Its body is bytes, which it states as
  // `application/octet-stream`, and Node states their length.
  async function write(
    method: 'POST' | 'PUT',
    path: string,
    content: Uint8Array,
    headers: Record<string, string | undefined>,
    sent: Write,
  ) {
    const token = sent.token === undefined ? await storeToken() : sent.token;
    const stated = {
      'Content-Type': 'application/octet-stream',
      ...(token === null ? {} : { Authorization: `Bearer ${token}` }),
      ...headers,
      ...sent.headers,
    };
    return call('e2e', path, sent.status ?? 200, {
      method,
      headers: Object.fromEntries(
        Object.entries(stated).filter(
          (header): header is [string, string] => header[1] !== undefined,
        ),
      ),
      ...(sent.stream ? { body: new Blob([content]).stream(), duplex: 'half' } : { body: content }),
    } as Init);
  }
  // Upload a blob's bytes under `name`: the body of a `PUT` on the blob's path. The bytes then
  // wait for a store to name them.
  function upload(name: string, blob: Uint8Array, sent: Write = {}) {
    return write('PUT', `blob/${name}`, blob, {}, sent);
  }
  // Store an entry: the body of the `POST` is the entry's value, and headers state its key and
  // the name of its blob.
  // - With `blob`, the bytes go up first, under the name the client gives them unless `blobName`
  //   gives another.
  // - `blobName` without `blob` names bytes that the namespace holds, or that wait for a store.
  async function store(
    key: Uint8Array,
    value: Uint8Array,
    blob?: Uint8Array,
    sent: Write & { blobName?: string } = {},
  ) {
    const name = sent.blobName ?? (blob === undefined ? undefined : blobName(blob));
    if (blob !== undefined)
      assert.deepEqual(
        await envelope(
          await upload(name!, blob, sent.token === undefined ? {} : { token: sent.token }),
        ),
        {},
      );
    return write(
      'POST',
      'store',
      value,
      {
        'VP-Remote-Cache-Key': Buffer.from(key).toString('base64url'),
        'VP-Remote-Cache-Blob': name,
      },
      sent,
    );
  }
  // A write that states `length` bytes, more than a limit allows. The server refuses it by its
  // headers, before it reads a byte.
  // - Node states the length of a body of bytes itself. For a stream it sends the
  //   `Content-Length` that the request states, so the body is a stream.
  // - The body sends one byte and then waits for the answer. A client that still writes a long
  //   body when the server has answered and closed the connection gets a failed request in place
  //   of the answer: local workerd closes after 64 KiB more.
  // - An edge that reads a body whole before the Worker runs never answers a body that waits. The
  //   rest of the body follows after `answerMs`, and the answer comes once the edge has it.
  async function oversized(
    method: 'POST' | 'PUT',
    path: string,
    length: number,
    headers: Record<string, string> = {},
  ): Promise<void> {
    const answered = new AbortController();
    const chunk = new Uint8Array(64 * 1024);
    let left = length;
    const stream = new ReadableStream<Uint8Array>({
      async pull(controller) {
        if (left === length - 1)
          await delay(options.answerMs ?? 5000, undefined, { signal: answered.signal }).catch(
            () => {},
          );
        if (answered.signal.aborted) return;
        const size = left === length ? 1 : Math.min(left, chunk.length);
        left -= size;
        controller.enqueue(chunk.subarray(0, size));
        if (left === 0) controller.close();
      },
      cancel: () => answered.abort(),
    });
    try {
      const response = await call('e2e', path, 413, {
        method,
        headers: {
          'Content-Type': 'application/octet-stream',
          'Content-Length': String(length),
          Authorization: `Bearer ${await storeToken()}`,
          ...headers,
        },
        body: stream,
        duplex: 'half',
      } as Init);
      answered.abort();
      assert.equal(await text(response), 'Request too large');
    } finally {
      answered.abort();
    }
  }
  // A namespace's counters hold what it has published: `charged_bytes` is the bytes of its
  // entries' values and of its blobs, and `entry_count` its entries.
  // - A store in flight is in no counter and in no row: its value counts once its entry exists.
  // - What an upload reserves is in its row of `uploads` and in no counter, whether its bytes are
  //   on their way, wait for a store to name them, or wait for Cron after their lease ended.
  // Real Cron can delete older runs during a check, so the checks compare these invariants rather
  // than totals.
  async function assertAccounting(): Promise<void> {
    const deltas = await admin.sql(`SELECT
      (SELECT coalesce(sum(charged_bytes), 0) FROM scopes)
        - (SELECT coalesce(sum(value_size), 0) FROM entries)
        - (SELECT coalesce(sum(size), 0) FROM blobs) AS bytes_delta,
      (SELECT coalesce(sum(entry_count), 0) FROM scopes)
        - (SELECT count(*) FROM entries) AS entries_delta`);
    assert.deepEqual(deltas, [{ bytes_delta: 0, entries_delta: 0 }]);
  }
  // Returns a function that lists the uploads whose rows were added since. An upload has a row
  // from its reservation on: while its bytes are on their way, while they wait for a store to name
  // them, and after its lease ended, until Cron removes it.
  // - A store has no row, unless the deployment lowered `unreserved` below the value's length.
  // - A write that the server refuses adds none, and a store that takes a waiting blob removes
  //   that blob's row.
  async function watchUploads(): Promise<() => Promise<unknown[]>> {
    const uploads = async () =>
      (await admin.sql('SELECT upload_id FROM uploads')).map((row) => row['upload_id']);
    const before = new Set(await uploads());
    return async () => (await uploads()).filter((id) => !before.has(id));
  }
  const fixture = await check('deployed revision and D1/R2 readiness', async () => {
    const seeded = await seed(
      admin,
      'e2e',
      `${prefix}-fixture`,
      bytes(`value:${deployment}`),
      bytes(`blob:${deployment}`),
    );
    const settle = options.settleMs ?? 0;
    const until = Date.now() + 120000 + 4 * settle;
    // When the deployment began to answer every request. An answer from another revision, or
    // from Cloudflare in the Worker's place, starts the wait again.
    let since: number | undefined;
    while (true) {
      const response = await options.request(`${origin}/projects/e2e/fetch`, {
        ...fetchRequest({ keys: [seeded.key] }, { 'VP-Remote-Cache-Protocol': '2' }),
        redirect: 'error',
        signal: AbortSignal.timeout(15000),
      });
      if (
        response.status === 200 &&
        response.headers.get('X-Remote-Cache-Deployment') === deployment
      ) {
        assert.deepEqual(newest(await envelope(response)).value, seeded.value);
        since ??= Date.now();
        if (Date.now() - since >= settle) return seeded;
        assert.ok(Date.now() < until, 'Deployment did not settle');
        await delay(Math.min(options.pollMs ?? 3000, 500));
        continue;
      }
      since = undefined;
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
      assert.deepEqual(JSON.parse(await text(response)), { error: CLIENT_VERSION_MESSAGE });
    const read = fetchRequest({ keys: [fixture.key] });
    // A request without the header comes from a version 1 client, whatever it asks for. A store
    // and an upload get the message before the server looks at their other headers or a token.
    await refused(await call('e2e', 'fetch', 400, read, null));
    await refused(await call('e2e', 'store', 400, { method: 'POST' }, null));
    await refused(await call('e2e', `blob/${fixture.blobName}`, 400, {}, null));
    await refused(await call('e2e', `blob/${fixture.blobName}`, 400, { method: 'PUT' }, null));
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
    await assertAccounting();
    assert.deepEqual(await envelope(await lookup([fixture.key])), {
      results: [item(fixture.key, [fixture.value, fixture.blobName])],
    });
    assert.deepEqual(await body(await call('e2e', `blob/${fixture.blobName}`, 200)), fixture.blob);
    assert.deepEqual(await admin.sql(row), before);
    await assertAccounting();
    // Half a retention later a fetch does record one, after its response, so the check waits for it.
    const entry = `scope_id = 'e2e' AND key = ${sqlBytes(fixture.key)}`;
    await admin.sql(`UPDATE entries SET used_at = unixepoch() -
      (SELECT retention_seconds / 2 FROM scopes WHERE scope_id = 'e2e') WHERE ${entry}`);
    await envelope(await lookup([fixture.key]));
    const recorded = `SELECT used_at FROM entries WHERE ${entry} AND used_at > unixepoch() - 60`;
    await eventually(
      async () => (await admin.sql(recorded)).length > 0,
      'The server did not record the use',
    );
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
          await call(
            'e2e',
            'fetch',
            200,
            fetchRequest({ keys: [newer.key], later: [1, { field: true }] }),
          ),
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
        // reads are counted with it. A fetch counts as its keys, `FETCH_KEYS` at most: the fewest
        // requests reach the limit with fetches of that many, and a key without an entry costs no
        // R2 read.
        const keys = Array.from({ length: FETCH_KEYS }, (_, i) => bytes(`${prefix}-limited-${i}`));
        const absent = blobName(bytes(`${prefix}-limited`));
        const authorized = async () => ({
          Authorization: `Bearer ${await options.token(`${origin}/projects/limited`)}`,
        });
        const fetch = (expected: number | number[], headers: Record<string, string> = {}) =>
          call('limited', 'fetch', expected, fetchRequest({ keys }, headers));
        // A refused read says when the client may go on.
        const refused = async (response: Response) => {
          assert.equal(await text(response), 'Too many requests');
          assert.equal(response.headers.get('Retry-After'), '60');
        };
        // Fetches without a token, 16 at a time, until one is refused. Cloudflare counts in each of
        // its locations and approximately, so the first refusal can come late: the flood gives up
        // at seven times the limit. An address that an earlier run took past the limit within the
        // minute is refused at once.
        const flood = async () => {
          for (let sent = 0; sent * FETCH_KEYS < 7 * limit; sent += 16) {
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
    const added = await watchUploads();
    const blob = bytes(`rejected-blob:${prefix}`);
    // A store and an upload that are well formed but for their credentials: the server refuses a
    // write whose other headers are wrong before it looks at a token.
    const refused = async (status: number, token: string | null) => {
      await body(await store(fixture.key, bytes('rejected'), undefined, { token, status }));
      await body(await upload(blobName(blob), blob, { token, status }));
    };
    await refused(401, null);
    await refused(401, 'forged');
    await refused(403, await options.token(`${origin}/projects/other`));
    // A pull request's token stores while the namespace takes them, which a later check covers.
    if (!options.writes && options.pullRequest === undefined)
      await refused(403, await storeToken());
    // A refused write reserves nothing, adds no entry and leaves no bytes under the blob's name.
    assert.deepEqual(await added(), []);
    assert.deepEqual(
      await admin.sql(
        `SELECT count(*) AS count FROM entries WHERE scope_id = 'e2e' AND key = ${sqlBytes(fixture.key)}`,
      ),
      [{ count: 1 }],
    );
    await body(await call('e2e', `blob/${blobName(blob)}`, 404));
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
    await eventually(
      async () => (await admin.sql(rows)).length <= 1,
      'The server did not drop the entries',
    );
    assert.deepEqual(await admin.sql(rows), [{ value_object: kept.valueObject }]);
    await assertAccounting();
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
      const blob = bytes(`pull-request-blob:${prefix}`);
      assert.deepEqual(await envelope(await store(key, bytes('pull request'), blob)), {});
      const added = await watchUploads();
      try {
        await admin.sql("UPDATE scopes SET pull_requests = 0 WHERE scope_id = 'e2e'");
        await body(await store(key, bytes('rejected'), undefined, { status: 403 }));
        await body(await upload(blobName(blob), bytes('rejected'), { status: 403 }));
      } finally {
        await admin.sql("UPDATE scopes SET pull_requests = 1 WHERE scope_id = 'e2e'");
      }
      assert.deepEqual(await added(), []);
      assert.deepEqual(await envelope(await lookup([key])), {
        results: [item(key, [bytes('pull request'), blobName(blob)])],
      });
      assert.deepEqual(await body(await call('e2e', `blob/${blobName(blob)}`, 200)), blob);
    });

  // These two checks need a token that may store: a push's, or a pull request's while the namespace
  // takes those. Where the edge states a missing length, the server takes the writes of the first.
  if (options.writes || options.pullRequest !== undefined) {
    await check(
      'a store or an upload without Content-Length gets 411, unless the edge states its length',
      async () => {
        const key = bytes(`${prefix}-no-length`);
        const named = bytes(`${prefix}-no-length-blob`);
        const value = bytes('unsized');
        const blob = bytes(`unsized-blob:${prefix}`);
        const added = await watchUploads();
        // A streamed body states no length, and workerd passes the request on as it is. On
        // Cloudflare this store and this upload, bodies of 7 and 49 bytes, reached the Worker with a
        // length and got `200` in every run so far. Nobody has tried longer bodies.
        const stored = await store(key, value, undefined, { stream: true, status: [411, 200] });
        if (stored.status === 411) {
          assert.equal(await text(stored), 'Length required');
          await body(await lookup([key], 404));
        } else {
          assert.deepEqual(await envelope(stored), {});
          assert.deepEqual(entries(await envelope(await lookup([key]))), [{ value, blob: null }]);
        }
        const uploaded = await upload(blobName(blob), blob, { stream: true, status: [411, 200] });
        if (uploaded.status === 411) {
          assert.equal(await text(uploaded), 'Length required');
          // No bytes wait under the name, so a store that names it is a miss.
          await body(
            await store(named, value, undefined, { blobName: blobName(blob), status: 404 }),
          );
          await body(await lookup([named], 404));
        } else {
          assert.deepEqual(await envelope(uploaded), {});
          // The bytes wait under the name. A store takes them, and so leaves no upload.
          await body(await store(named, value, undefined, { blobName: blobName(blob) }));
          assert.deepEqual(entries(await envelope(await lookup([named]))), [
            { value, blob: blobName(blob) },
          ]);
          assert.deepEqual(await body(await call('e2e', `blob/${blobName(blob)}`, 200)), blob);
        }
        // Refused or taken, no upload is left.
        assert.deepEqual(await added(), []);
      },
    );
    await check(
      'an upload whose client leaves before its answer ends its lease and leaves no bytes to take',
      async () => {
        // The upload states the longest length, and sends zeros a part at a time until its row
        // shows that the Worker runs. Its client leaves then.
        // - Cloudflare's edge held 4 MiB less one byte of an upload and started no Worker. It reset
        //   the connection 15 seconds after the last byte that came. So the body is long, and no
        //   pause in it is.
        // - The last byte waits, so that an edge that passes a part of the body on has a client
        //   that leaves in the middle. Behind an edge that reads the body whole, the last byte
        //   goes too, and the client leaves while the Worker writes to R2.
        // - The Worker compares no bytes with a name, so the upload goes under the name of a short
        //   blob, which the last part of this check stores.
        // - The requests don't go through `call`: they have no answer to check, and a stream can't
        //   be sent twice.
        // - Cloudflare's tail can report the invocation as `canceled`. The CPU report counts that
        //   outcome, and it fails no run.
        const length = defaults.blob;
        const zeros = new Uint8Array(2 * MiB);
        const leave = async (name: string) => {
          const row = async () =>
            (
              await admin.sql(
                `SELECT upload_id, object, lease_until <= unixepoch() AS ended FROM uploads
                WHERE scope_id = 'e2e' AND blob = ?`,
                [name],
              )
            )[0];
          const client = new AbortController();
          let arriving!: ReadableStreamDefaultController<Uint8Array>;
          const stream = new ReadableStream<Uint8Array>({
            start: (controller) => {
              arriving = controller;
            },
          });
          let sent = 0;
          const send = (size: number) => {
            arriving.enqueue(zeros.subarray(0, size));
            sent += size;
            if (sent === length) arriving.close();
          };
          let end: { answer: Response } | { error: unknown } | undefined;
          const request = options
            .request(`${origin}/projects/e2e/blob/${name}`, {
              method: 'PUT',
              headers: {
                'Content-Type': 'application/octet-stream',
                'Content-Length': String(length),
                Authorization: `Bearer ${await storeToken()}`,
                'VP-Remote-Cache-Protocol': '2',
              },
              body: stream,
              duplex: 'half',
              redirect: 'error',
              signal: client.signal,
            } as RequestInit)
            .then(
              (answer) => void (end = { answer }),
              (error: unknown) => void (end = { error }),
            );
          // An upload that ended before its client left proves nothing. One that failed says how
          // far it got: a count is safe in a public log.
          const onItsWay = async () => {
            if (end && 'error' in end) {
              const { error } = end;
              const failure = new Error('The upload failed before its client left', {
                cause: error instanceof Error ? (error.cause ?? error) : undefined,
              });
              failure.name = `${error instanceof Error ? error.name : 'Error'} after ${sent} of ${length} bytes`;
              throw failure;
            }
            // Another upload takes the place of one that was stored, and of one that Cloudflare's
            // edge answered with a `404` of its own.
            const status = end?.answer.status;
            if (
              end &&
              status !== 200 &&
              (status !== 404 || end.answer.headers.has('VP-Remote-Cache-Protocol'))
            )
              assert.fail(
                `HTTP status ${end.answer.status} before the client left (${await answerer(end.answer)})`,
              );
            return end === undefined;
          };
          let reserved: Awaited<ReturnType<typeof row>>;
          try {
            const until = Date.now() + 90000;
            let waited: number | undefined;
            while (!(reserved = await row())) {
              if (!(await onItsWay())) return null;
              assert.ok(
                Date.now() < until,
                `The upload has no row after ${sent} of its ${length} bytes`,
              );
              if (sent < length - 1) {
                send(Math.min(zeros.length, length - 1 - sent));
                await delay(options.pollMs ?? 250);
              } else if (sent < length) {
                waited ??= Date.now();
                if (Date.now() - waited < (options.answerMs ?? 5000))
                  await delay(options.pollMs ?? 250);
                else send(1);
              }
            }
            if (!(await onItsWay())) return null;
            assert.equal(reserved['ended'], 0);
          } finally {
            client.abort();
          }
          await request;
          if (!end || 'answer' in end) return null;
          // The Worker has 30 seconds to end the lease: Cloudflare stops the work given to
          // `waitUntil` that long after a client left. The request's signal ends the upload at
          // once. An upload that hears nothing of its client keeps its lease of 15 minutes, once
          // its bytes are in R2 or the runtime drops it. A dropped one also keeps its slot in the
          // isolate for good.
          const until = Date.now() + 30000;
          const object = String(reserved['object']);
          let stored: number | undefined;
          while ((await row())?.['ended'] !== 1) {
            assert.ok(Date.now() < until, 'The lease still ran 30 seconds after the client left');
            // The Worker can store a body that arrived whole before it hears that the client left.
            // R2 holds the object then, and the lease runs on for the store that names the blob.
            if (sent === length && (stored !== undefined || (await admin.exists(object)))) {
              stored ??= Date.now();
              if (Date.now() - stored >= (options.answerMs ?? 5000)) return null;
            }
            await delay(options.pollMs ?? 250);
          }
          report.left = { sent, length };
          // R2 keeps nothing of a body that never ended. It can keep one that arrived whole, until
          // Cron removes the upload.
          if (sent < length) assert.equal(await admin.exists(object), false);
          return reserved['upload_id'];
        };

        // An upload that was stored before its client left proves nothing, so another one follows.
        for (let attempt = 1; ; attempt++) {
          const key = bytes(`${prefix}-left-${attempt}`);
          const blob = bytes(`left-blob:${prefix}:${attempt}`);
          const name = blobName(blob);
          const added = await watchUploads();
          const left = await leave(name);
          if (left === null) {
            assert.ok(
              attempt < 3,
              'Three uploads ended before their clients left, or kept their leases',
            );
            continue;
          }
          // No bytes wait under the name: it is a miss for a store and for a download.
          await body(
            await store(key, bytes('rejected'), undefined, { blobName: name, status: 404 }),
          );
          await body(await lookup([key], 404));
          await body(await call('e2e', `blob/${name}`, 404));
          // The next upload of the blob is a normal one.
          assert.deepEqual(await envelope(await store(key, bytes('stored'), blob)), {});
          assert.deepEqual(entries(await envelope(await lookup([key]))), [
            { value: bytes('stored'), blob: name },
          ]);
          assert.deepEqual(await body(await call('e2e', `blob/${name}`, 200)), blob);
          // The row of the upload whose client left stays, and Cron removes it after the grace
          // period.
          assert.deepEqual(await added(), [left]);
          break;
        }
      },
    );
  }

  if (options.writes) {
    await check('real GitHub OIDC permits opaque and empty HTTP stores', async () => {
      // A key of bytes that are no text. The key's header carries them as base64url.
      const key = Uint8Array.of(0, 255, 159, 255, ...bytes(prefix));
      const value = Uint8Array.of(0, 255, 159, 255);
      const empty = new Uint8Array();
      assert.deepEqual(await envelope(await store(key, value)), {});
      // An empty value, with an empty blob. The server ignores a header it doesn't know.
      assert.deepEqual(
        await envelope(
          await store(key, empty, empty, { headers: { 'VP-Remote-Cache-Later': 'field' } }),
        ),
        {},
      );
      assert.equal((await body(await call('e2e', `blob/${blobName(empty)}`, 200))).length, 0);
      // An entry without a blob has `null`, and an empty blob has a name.
      assert.deepEqual(entries(await envelope(await lookup([key]))), [
        { value: empty, blob: blobName(empty) },
        { value, blob: null },
      ]);
      // A key has a byte at least: the header of an empty key would have no value.
      await body(await store(empty, value, undefined, { status: 400 }));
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
    await check(
      'an uploaded blob is not downloadable before a store names it, and is afterwards',
      async () => {
        const key = bytes(`${prefix}-waiting`);
        const first = bytes(`waiting-blob:${prefix}`),
          older = bytes(`waiting-blob-older:${prefix}`),
          newer = bytes(`waiting-blob-newer:${prefix}`);
        const name = blobName(first);
        const added = await watchUploads();
        // The upload leaves its bytes waiting in a row of its own, and no download reads them.
        assert.deepEqual(await envelope(await upload(name, first)), {});
        assert.equal((await added()).length, 1);
        await body(await call('e2e', `blob/${name}`, 404));
        // The store that names the blob publishes the bytes with its entry, and takes the
        // upload's row.
        assert.deepEqual(
          await envelope(await store(key, bytes('first'), undefined, { blobName: name })),
          {},
        );
        assert.deepEqual(await body(await call('e2e', `blob/${name}`, 200)), first);
        assert.deepEqual(await added(), []);
        // Two uploads of the name, sent one right after the other, both wait. A store takes the
        // one that reserved last, also when both reserved within one second.
        assert.deepEqual(await envelope(await upload(name, older)), {});
        const waiting = await added();
        assert.equal(waiting.length, 1);
        const left = String(waiting[0]);
        assert.deepEqual(await envelope(await upload(name, newer)), {});
        assert.equal((await added()).length, 2);
        // Bytes that wait replace nothing: a download answers the bytes the name holds.
        assert.deepEqual(await body(await call('e2e', `blob/${name}`, 200)), first);
        // A store that names the blob takes the newer bytes.
        assert.deepEqual(
          await envelope(await store(key, bytes('second'), undefined, { blobName: name })),
          {},
        );
        assert.deepEqual(await body(await call('e2e', `blob/${name}`, 200)), newer);
        // The older upload's lease ended with that publication, so its bytes take the name from
        // no later store: the next one shares the blob the name holds.
        assert.deepEqual(
          await envelope(await store(key, bytes('third'), undefined, { blobName: name })),
          {},
        );
        assert.deepEqual(await body(await call('e2e', `blob/${name}`, 200)), newer);
        assert.deepEqual(await envelope(await lookup([key])), {
          results: [
            item(key, [bytes('third'), name], [bytes('second'), name], [bytes('first'), name]),
          ],
        });
        // The older upload's row is the one left, and Cron removes it after the grace period.
        assert.deepEqual(await added(), [left]);
        assert.deepEqual(
          await admin.sql(
            'SELECT lease_until <= unixepoch() AS ended FROM uploads WHERE upload_id = ?',
            [left],
          ),
          [{ ended: 1 }],
        );
        // The namespace pays for the bytes the name holds, once.
        await assertAccounting();
      },
    );
    await check('a store that names a blob shares it instead of uploading', async () => {
      const source = bytes(`${prefix}-source`),
        sharer = bytes(`${prefix}-sharer`),
        blob = bytes(`shared-blob:${prefix}`);
      const name = blobName(blob);
      assert.deepEqual(await envelope(await store(source, bytes('source'), blob)), {});
      assert.deepEqual(await body(await call('e2e', `blob/${name}`, 200)), blob);
      // No bytes go up for the second entry, and no upload is in flight for it.
      const added = await watchUploads();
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
      // A name that the namespace doesn't hold, and that no upload left waiting, is a miss. The
      // store leaves no upload.
      await body(
        await store(sharer, bytes('rejected'), undefined, {
          blobName: blobName(bytes(`absent-blob:${prefix}`)),
          status: 404,
        }),
      );
      assert.deepEqual(await added(), []);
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
      await body(await store(key, value, blob));
      const stored = newest(await envelope(await lookup([key])));
      assert.deepEqual(stored.value, value);
      assert.equal(stored.blob, blobName(blob));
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
    await check(
      'malformed stores and uploads and a full namespace preserve recently used data',
      async () => {
        const key = bytes(`${prefix}-malformed`);
        const blob = bytes(`malformed-blob:${prefix}`);
        const name = blobName(blob);
        const added = await watchUploads();
        // Each refused write is short, so the client has sent it whole when the answer comes.
        const refused = async (status: number, sent: Write & { blobName?: string }) =>
          body(await store(key, bytes('rejected'), undefined, { ...sent, status }));
        // A store states its key in a header, as base64url without padding and in its one
        // spelling: no header, other characters, padding, and bits past the last byte are refused.
        for (const stated of [undefined, 'a+b/', 'YQ==', 'YR', 'A'])
          await refused(400, { headers: { 'VP-Remote-Cache-Key': stated } });
        await refused(413, {
          headers: { 'VP-Remote-Cache-Key': Buffer.alloc(defaults.key + 1).toString('base64url') },
        });
        // A blob's name starts with a letter or a digit, and has 128 characters at most of those a
        // URL path segment carries unescaped.
        for (const unnamed of ['.hidden', 'a'.repeat(129), 'sha256 name'])
          await refused(400, { blobName: unnamed });
        // An upload's path names its blob, so another path is no route.
        await body(await upload('.hidden', blob, { status: 404 }));
        // The body of a write is `application/octet-stream`. The form that a store had before, CBOR
        // and no type are refused.
        for (const type of ['multipart/form-data; boundary=x', 'application/cbor', undefined]) {
          await refused(400, { headers: { 'Content-Type': type } });
          await body(await upload(name, blob, { headers: { 'Content-Type': type }, status: 400 }));
        }
        // A value over 4 MiB and a blob over 64 MiB are refused by the length they state.
        await oversized('POST', 'store', defaults.value + 1, {
          'VP-Remote-Cache-Key': Buffer.from(key).toString('base64url'),
        });
        await oversized('PUT', `blob/${name}`, defaults.blob + 1);
        // No refused write reserved anything, added an entry or left bytes under the blob's name.
        assert.deepEqual(await added(), []);
        await body(await lookup([key], 404));
        await body(await call('e2e', `blob/${name}`, 404));
        const limit = (await admin.sql("SELECT byte_limit FROM scopes WHERE scope_id = 'e2e'"))[0]![
          'byte_limit'
        ];
        assert.equal(typeof limit, 'number');
        // The bytes that a namespace's limit counts:
        // - `charged_bytes`, what the namespace has published: its entries' values and its blobs.
        //   A store adds its value when its entry exists. It reserves nothing before, unless the
        //   deployment lowered `unreserved`.
        // - What its uploads reserve. An upload reserves its blob's length before it writes a
        //   byte, and the row holds the reservation until a store takes the blob or Cron removes
        //   the row. A reservation has to fit beside what the namespace has published and every
        //   other reservation.
        const published = 'charged_bytes';
        const withReserved = `charged_bytes + (SELECT coalesce(sum(u.charged_bytes), 0) FROM uploads u
          WHERE u.scope_id = 'e2e')`;
        // The namespace is full when `held` is its limit.
        const fill = (held: string) =>
          admin.sql(`UPDATE scopes SET byte_limit = ${held} WHERE scope_id = 'e2e'`);
        const fits = async (held: string) =>
          assert.deepEqual(
            await admin.sql(
              `SELECT ${held} <= byte_limit AS fits FROM scopes WHERE scope_id = 'e2e'`,
            ),
            [{ fits: 1 }],
          );
        // Two entries used less recently than this run's others, so making room takes them
        // before any entry used since.
        // - The first holds more bytes than the upload below reserves.
        // - The second holds 16 bytes, a few more than the value of the store below. A
        //   publication that counted what uploads reserve would need more room than that, and
        //   would go on to the entries used since: the uploads that earlier checks left for Cron
        //   still reserve their bytes.
        const idle = await Promise.all(
          [8192, 16].map((size, i) =>
            seed(admin, 'e2e', `${prefix}-idle-${i}`, new Uint8Array(size)),
          ),
        );
        await admin.sql(
          `UPDATE entries SET used_at = unixepoch() - 3600 WHERE scope_id = 'e2e'
          AND key IN (${idle.map((entry) => sqlBytes(entry.key)).join(', ')})`,
        );
        // How many entries this run holds under its prefix, apart from the idle ones.
        const used = async () =>
          (
            await admin.sql(
              `SELECT count(*) AS entries FROM entries WHERE scope_id = 'e2e'
              AND key >= ${sqlBytes(bytes(`${prefix}-`))} AND key < ${sqlBytes(bytes(`${prefix}.`))}
              AND key NOT IN (${idle.map((entry) => sqlBytes(entry.key)).join(', ')})`,
            )
          )[0]!['entries'];
        const kept = await used();
        assert.equal(typeof kept, 'number');
        const uploaded = bytes(`${prefix}-full-upload`),
          stored = bytes(`${prefix}-full-store`);
        try {
          // A write longer than the namespace's limit is refused, and drops nothing: an upload
          // by its reservation, and a store before it writes its value.
          await admin.sql("UPDATE scopes SET byte_limit = 1 WHERE scope_id = 'e2e'");
          await body(await upload(name, blob, { status: 413 }));
          await body(await store(stored, bytes('stored'), undefined, { status: 413 }));
          assert.deepEqual(await added(), []);
          assert.deepEqual(await envelope(await lookup(idle.map((entry) => entry.key))), {
            results: idle.map((entry) => item(entry.key, [entry.value])),
          });
          // A full namespace refuses no write: its least recently used entries go to make room.
          // For an upload they go when it reserves. The reservation fits the limit beside what
          // the namespace has published and the other reservations, before a store names the
          // blob.
          await fill(withReserved);
          assert.deepEqual(await envelope(await upload(name, blob)), {});
          await fits(withReserved);
          // The store that names the blob publishes the waiting bytes, and what the namespace
          // has published fits the limit. The store follows before the limit changes again: an
          // upload waits under the policy it reserved with.
          assert.deepEqual(
            await envelope(await store(uploaded, bytes('uploaded'), undefined, { blobName: name })),
            {},
          );
          await fits(published);
          // For a store they go after its publication, until what the namespace has published
          // fits the limit. The publication counts no reservation: an entry that leaves frees no
          // reserved byte.
          await fill(published);
          assert.deepEqual(await envelope(await store(stored, bytes('stored'))), {});
          await fits(published);
        } finally {
          await admin.sql("UPDATE scopes SET byte_limit = ? WHERE scope_id = 'e2e'", [
            Number(limit),
          ]);
        }
        assert.deepEqual(await envelope(await lookup([uploaded, stored, fixture.key])), {
          results: [
            item(uploaded, [bytes('uploaded'), name]),
            item(stored, [bytes('stored')]),
            item(fixture.key, [fixture.value, fixture.blobName]),
          ],
        });
        assert.deepEqual(await body(await call('e2e', `blob/${name}`, 200)), blob);
        // Making room reached no entry used since: the run holds the entries it held, and the
        // two that these stores added.
        assert.equal(await used(), Number(kept) + 2);
        // The store took the upload's row, and the counters hold what the namespace has published.
        assert.deepEqual(await added(), []);
        await assertAccounting();
      },
    );
    if (options.own)
      await check('maximum values and four concurrent 64 MiB HTTP uploads', async () => {
        // Four uploads of the largest blob at once, each followed by a store of the largest value
        // that names it. The runtime hands every body to R2, so the isolate holds none of the
        // 272 MiB.
        const stored = await Promise.all(
          [0, 1, 2, 3].map(async (i) => {
            const key = bytes(`${prefix}-maximum-${i}`),
              value = new Uint8Array(defaults.value).fill(17 + i);
            const blob = new Uint8Array(defaults.blob).fill(29 + i);
            await body(await store(key, value, blob));
            const entry = newest(await envelope(await lookup([key])));
            assert.equal(digest(entry.value), digest(value));
            return { name: entry.blob, digest: digest(blob) };
          }),
        );
        // The downloads go one at a time. Node's `fetch` sends this suite's requests over one
        // HTTP/2 connection, and four 64 MiB bodies at once on it didn't arrive within a
        // request's 30 seconds on Cloudflare, where one alone takes a few seconds. `vp run`
        // downloads blobs over pooled HTTP/1.1 connections.
        for (const blob of stored)
          assert.equal(
            digest(await body(await call('e2e', `blob/${blob.name}`, 200))),
            blob.digest,
          );
      });
  }

  // The entry is in `other`, which no check purges, so Cron finds it by its age alone. The
  // namespace's `purged_at` is 0: Cron would take an entry last used at 0 for a purged one.
  const expired = await check('expired entries are immediately unavailable', async () => {
    const seeded = await seed(
      admin,
      'other',
      `${prefix}-expired`,
      bytes('expired'),
      bytes(`expired-blob:${prefix}`),
    );
    assert.deepEqual(await envelope(await lookup([seeded.key], 200, 'other')), {
      results: [item(seeded.key, [seeded.value, seeded.blobName])],
    });
    // An entry whose recorded use is a retention and a half old is gone for a fetch. Its blob stays
    // until Cron deletes the entry, once it has been gone for the grace period. Two retentions,
    // two days here, are past both.
    await admin.sql(`UPDATE entries SET used_at = unixepoch() -
      (SELECT 2 * retention_seconds FROM scopes WHERE scope_id = 'other')
      WHERE scope_id = 'other' AND key = ${sqlBytes(seeded.key)}`);
    await body(await lookup([seeded.key], 404, 'other'));
    return seeded;
  });
  if (!options.own) return report;

  const { operate } = options.own;
  const servedAfterPurge = await check(
    'a purge withdraws what a namespace held, and the namespace then takes new entries',
    async () => {
      const key = bytes(`${prefix}-purged`),
        blob = bytes(`purged-blob:${prefix}`),
        waiting = bytes(`purged-waiting-blob:${prefix}`);
      const name = blobName(blob);
      // Before the purge the namespace holds the entry and its blob, and an upload waits for a
      // store.
      assert.deepEqual(await envelope(await store(key, bytes('before'), blob)), {});
      assert.deepEqual(await envelope(await upload(blobName(waiting), waiting)), {});
      assert.deepEqual(await envelope(await lookup([key, fixture.key])), {
        results: [
          item(key, [bytes('before'), name]),
          item(fixture.key, [fixture.value, fixture.blobName]),
        ],
      });
      const gone = async () => {
        await body(await lookup([key, fixture.key], 404));
        await body(await call('e2e', `blob/${name}`, 404));
      };
      // The purge turns the namespace off: it serves nothing and takes no write.
      await operate(['purge', '--namespace', 'e2e', '--confirm', 'e2e']);
      await gone();
      await body(await store(key, bytes('rejected'), undefined, { status: 404 }));
      // Turned on again, it still serves nothing from before the purge. No store shares a blob from
      // before it, or takes the bytes that waited.
      await operate(['policy', '--namespace', 'e2e', '--enabled', 'on', '--writes', 'on']);
      await gone();
      for (const withdrawn of [name, blobName(waiting)])
        await body(
          await store(key, bytes('rejected'), undefined, { blobName: withdrawn, status: 404 }),
        );
      // A new store under the same key and the same blob name is served, and is all the key holds.
      // Another namespace keeps what it holds.
      assert.deepEqual(await envelope(await store(key, bytes('after'), blob)), {});
      const served = async () => {
        assert.deepEqual(await envelope(await lookup([key, fixture.key])), {
          results: [item(key, [bytes('after'), name])],
        });
        assert.deepEqual(await body(await call('e2e', `blob/${name}`, 200)), blob);
        await body(await lookup([bytes('manual-verification')], 200, 'manual'));
      };
      await served();
      return served;
    },
  );
  await check(
    'real Cron removes expired and purged entries, ended uploads and their objects',
    async () => {
      // Cron waits ten minutes before it removes what a purge withdrew. Every time of `e2e` and
      // `manual` moves 13 hours back, so that the wait is over and the order around the purge stays.
      // - The entries that have to stay are 13 hours old then: a run that removes too much takes
      //   them. By age alone every entry stays for 23 hours more, a retention of a day and half of
      //   it, so the purge alone makes the earlier ones due.
      // - An earlier check sets a use 12 hours back and fetches the entry. A purge within the last 12
      //   hours would hide it from a later run, which reuses this deployment if its removal fails.
      // - The purge's own time moves first, so that no Cron run in between takes a later entry for a
      //   purged one.
      const shift = 13 * 3600;
      await admin.sql(`UPDATE scopes SET purged_at = purged_at - ${shift} WHERE scope_id = 'e2e'`);
      await admin.sql(`UPDATE entries SET used_at = max(used_at - ${shift}, 0)
        WHERE scope_id IN ('e2e', 'manual')`);
      await admin.sql(`UPDATE blobs SET stored_at = stored_at - ${shift}
        WHERE scope_id IN ('e2e', 'manual')`);
      await admin.sql(`UPDATE uploads SET lease_until = lease_until - ${shift}
        WHERE scope_id = 'e2e' AND lease_until <= unixepoch()`);
      const due = `SELECT
        (SELECT count(*) FROM entries e JOIN scopes s ON s.scope_id = e.scope_id
          WHERE s.scope_id = 'other' OR (s.scope_id = 'e2e' AND e.used_at <= s.purged_at)) AS entries,
        (SELECT count(*) FROM uploads) AS uploads, (SELECT count(*) FROM garbage) AS objects,
        (SELECT count(*) FROM garbage WHERE object = ?) AS queued`;
      let left: Record<string, unknown> = {};
      let failures = 0;
      await eventually(
        async () => {
          try {
            left = (await admin.sql(due, [expired.valueObject]))[0]!;
            // A run that deletes an entry deletes its value object too, and queues nothing for it.
            assert.equal(left['queued'], 0, 'Cron queued the value object of an expired entry');
            if (!left['entries'] && !left['uploads'] && !left['objects']) return true;
            // An object whose record left waits ten minutes too, and that wait ends here. The blob of
            // an entry that Cron removes is such an object, so a later run of Cron deletes it.
            await admin.sql('UPDATE garbage SET delete_after = 0 WHERE delete_after > 0');
            // Reads keep the tail of the run connected: a connection that stays silent can end.
            await body(await lookup([expired.key], [404, 503], 'other'));
            failures = 0;
          } catch (error) {
            // The wait sends hundreds of requests. One that fails is no reason to end it, and six
            // polls in a row are.
            if (error instanceof assert.AssertionError || ++failures === 6) throw error;
          }
          return false;
        },
        () =>
          `Cron left ${String(left['entries'])} entries, ${String(left['uploads'])} uploads and ${String(left['objects'])} queued objects`,
        Date.now() + (options.cronTimeoutMs ?? 20 * 60000),
        10000,
      );
      // The bucket holds the objects that a row names and no other, and the counters what the rows
      // hold.
      const named = await admin.sql(
        'SELECT value_object AS object FROM entries UNION SELECT object FROM blobs ORDER BY object',
      );
      assert.deepEqual(
        (await admin.list()).sort(),
        named.map((row) => row['object']),
      );
      await assertAccounting();
      // Of the two namespaces' rows Cron left the entry stored after the purge, and its blob, whose
      // name a purged one had.
      assert.deepEqual(
        await admin.sql(`SELECT
          (SELECT count(*) FROM entries WHERE scope_id IN ('e2e', 'other')) AS entries,
          (SELECT count(*) FROM blobs WHERE scope_id IN ('e2e', 'other')) AS blobs`),
        [{ entries: 1, blobs: 1 }],
      );
      await servedAfterPurge();
    },
  );
  return report;
}
