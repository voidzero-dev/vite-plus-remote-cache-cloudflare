// Writes to the standing version 2 staging with a real GitHub token, over its public HTTP endpoint
// only. It holds no Cloudflare credentials. This file lives on the branch `probe/v2-staging`, which
// is never merged.
import assert from 'node:assert/strict';
import { createHash, randomBytes } from 'node:crypto';
import { appendFile } from 'node:fs/promises';
import { pathToFileURL } from 'node:url';
import { decode, encode } from 'cborg';
import { MiB, PROTOCOL_HEADER, PROTOCOL_VERSION } from '../src/limits.ts';
import { githubTokens } from './ci.ts';

export interface Options {
  // Where the requests go, and the audience of the token: the same endpoint outside a local test.
  endpoint: string;
  audience?: string;
  // The deployment ID that every answer must state.
  deployment: string;
  token(audience: string): Promise<string>;
  // Names this run in the keys and values it stores.
  run: string;
  // Whether no run came before this one, so that an empty history is no loss.
  first: boolean;
  log(line: string): void;
}

interface Entry {
  value: Uint8Array;
  blob: string | null;
}
// The value of a history entry. `n` counts the entries that all runs stored.
interface Past {
  run: string;
  n: number;
  blob: string;
  stored_at: string;
}

const bytes = (text: string) => new TextEncoder().encode(text);
const blobName = (blob: Uint8Array) => `sha256-${createHash('sha256').update(blob).digest('hex')}`;
const wait = (seconds: number) => new Promise((resolve) => setTimeout(resolve, seconds * 1000));
// The namespace's default `entries_per_key` and retention. An entry that runs read stays for the
// retention at least.
const KEPT = 8;
const RETENTION_MS = 7 * 24 * 60 * 60 * 1000;

// Who sent an unexpected answer. The Worker's errors are fixed texts, and every answer of the
// Worker states its protocol version. Cloudflare's own pages carry an error code and a ray.
function answerer(response: Response, body: Uint8Array): string {
  const text = Buffer.from(body.subarray(0, 4096)).toString();
  if (response.headers.has(PROTOCOL_HEADER))
    return /^[A-Za-z ]{1,40}( \([a-z_]{1,40}\))?$/.test(text)
      ? `the Worker's answer "${text}"`
      : "the Worker's answer";
  const code = /\berror(?: code:)? (\d{3,5})\b/i.exec(text)?.[1];
  const ray = /^[0-9a-f]{16}-[A-Z]{3}$/.exec(response.headers.get('CF-Ray') ?? '')?.[0];
  return `not the Worker's answer${code ? `, Cloudflare error ${code}` : ''}${ray ? `, ray ${ray}` : ''}`;
}

export async function probe(options: Options): Promise<string[]> {
  const { endpoint, run } = options;
  const lines: string[] = [];
  const say = (line: string) => {
    lines.push(line);
    options.log(line);
  };

  // `published` tells whether a refused store left its entry all the same: a server that lost D1's
  // answer doesn't know, and sending the store again would add a second entry.
  async function call(
    path: string,
    init: { method?: string; headers?: Record<string, string>; body?: Uint8Array },
    want: number,
    published?: () => Promise<boolean>,
  ): Promise<Uint8Array> {
    const what = `${init.method ?? 'GET'} /${path.replace(/(sha256-[0-9a-f]{8})[0-9a-f]*/, '$1')}`;
    let refused = 0;
    let edge = 0;
    for (;;) {
      let response: Response;
      let body: Uint8Array;
      try {
        response = await fetch(`${endpoint}/${path}`, {
          ...init,
          headers: { ...init.headers, [PROTOCOL_HEADER]: String(PROTOCOL_VERSION) },
          redirect: 'error',
          signal: AbortSignal.timeout(120_000),
        });
        body = new Uint8Array(await response.arrayBuffer());
      } catch (error) {
        const { name, cause } = error as Error & { cause?: { code?: string } };
        throw new Error(`${what}: no answer (${name}, ${cause?.code ?? 'no code'})`, {
          cause: error,
        });
      }
      const got = `${what}: ${response.status}, not ${want}: ${answerer(response, body)}`;
      const worker = response.headers.has(PROTOCOL_HEADER);
      // An edge server that doesn't know a new deployment yet answers 404 in the Worker's place.
      if (response.status === 404 && !worker && ++edge < 10) {
        say(`  ${what} got a 404 of Cloudflare's edge, sent again`);
        await wait(3);
        continue;
      }
      if (response.status !== want && [429, 503].includes(response.status)) {
        if (await published?.()) {
          say(`  ${what} got ${response.status}, and its entry exists`);
          return body;
        }
        if (++refused < 3) {
          const seconds = Math.min(Number(response.headers.get('Retry-After')) || 5, 60);
          say(`  ${got}. Sent again after ${seconds} seconds`);
          await wait(seconds);
          continue;
        }
      }
      assert.ok(response.status === want, got);
      assert.ok(worker, `${what}: ${response.status}, but ${answerer(response, body)}`);
      assert.equal(response.headers.get(PROTOCOL_HEADER), String(PROTOCOL_VERSION));
      const deployment = response.headers.get('X-Remote-Cache-Deployment');
      assert.ok(
        deployment === options.deployment,
        `${what}: deployment ${deployment} answered, not ${options.deployment}`,
      );
      return body;
    }
  }
  const authorization = async () => ({
    'Content-Type': 'application/octet-stream',
    Authorization: `Bearer ${await options.token(options.audience ?? endpoint)}`,
  });
  // Reads carry no token: any client can make them. `other` is a key that holds entries, for a key
  // that may hold none: the fetch then has an answer either way.
  async function lookup(key: string, other?: string): Promise<Entry[]> {
    const keys = [key, ...(other === undefined ? [] : [other])].map(bytes);
    const headers = { 'Content-Type': 'application/cbor' };
    const answer = decode(
      await call('fetch', { method: 'POST', headers, body: encode({ keys }) }, 200),
    ) as { results: { key: Uint8Array; entries: Entry[] }[] };
    const found = answer.results.find((item) => Buffer.from(item.key).equals(Buffer.from(key)));
    if (other === undefined) assert.ok(found, 'the fetch answered another key');
    return found?.entries ?? [];
  }
  async function miss(key: string): Promise<void> {
    const headers = { 'Content-Type': 'application/cbor' };
    await call('fetch', { method: 'POST', headers, body: encode({ keys: [bytes(key)] }) }, 404);
  }
  const download = (name: string, want = 200) => call(`blob/${name}`, {}, want);
  async function upload(blob: Uint8Array): Promise<string> {
    const name = blobName(blob);
    await call(`blob/${name}`, { method: 'PUT', headers: await authorization(), body: blob }, 200);
    return name;
  }
  // `known` is a key that holds entries already, to ask about a store whose answer says 503.
  let known: string | undefined;
  async function store(key: string, value: Uint8Array, blob?: string): Promise<void> {
    const headers = {
      ...(await authorization()),
      'VP-Remote-Cache-Key': Buffer.from(key).toString('base64url'),
      ...(blob === undefined ? {} : { 'VP-Remote-Cache-Blob': blob }),
    };
    // The values under one key all differ, so the newest one tells whether this store published.
    const published = async () => {
      if (known === undefined) return false;
      const [newest] = await lookup(key, known);
      return newest !== undefined && Buffer.compare(newest.value, value) === 0;
    };
    await call('store', { method: 'POST', headers, body: value }, 200, published);
    known = key;
  }
  async function check(name: string, action: () => Promise<string>): Promise<void> {
    const started = performance.now();
    let detail: string;
    try {
      detail = await action();
    } catch (error) {
      say(`FAIL ${name}`);
      throw error;
    }
    say(`ok   ${name} (${Math.round(performance.now() - started)} ms): ${detail}`);
  }
  const same = (got: Uint8Array, want: Uint8Array, what: string) =>
    assert.ok(Buffer.compare(got, want) === 0, `${what}: the bytes differ`);

  await check('a small entry: a store without a blob, read back without a token', async () => {
    const key = `probe:${run}:small`;
    await miss(key);
    await store(key, bytes('small'));
    const [entry, ...rest] = await lookup(key);
    same(entry!.value, bytes('small'), 'value');
    assert.equal(entry!.blob, null);
    assert.equal(rest.length, 0);
    return 'stored and read';
  });

  await check('a large entry: an upload, a store that names it, and a download', async () => {
    const key = `probe:${run}:large`;
    const value = randomBytes(256 * 1024);
    const blob = randomBytes(5 * MiB + 17);
    const name = await upload(blob);
    await store(key, value, name);
    const [entry] = await lookup(key);
    same(entry!.value, value, 'value');
    assert.equal(entry!.blob, name);
    same(await download(name), blob, 'blob');
    // A second key names the blob without uploading it again.
    await store(`${key}:shared`, bytes('shared'), name);
    assert.equal((await lookup(`${key}:shared`))[0]!.blob, name);
    return `${value.length} byte value, ${blob.length} byte blob, shared by two keys`;
  });

  await check(`a key keeps its newest ${KEPT} entries`, async () => {
    const key = `probe:${run}:overflow`;
    const blob = randomBytes(1024);
    const name = await upload(blob);
    // The first entry names a blob of its own. The last store drops both.
    await store(key, bytes('0'), name);
    same(await download(name), blob, 'blob');
    for (let index = 1; index <= KEPT; index++) await store(key, bytes(String(index)));
    const values = (await lookup(key)).map((entry) => Buffer.from(entry.value).toString());
    assert.deepEqual(
      values,
      Array.from({ length: KEPT }, (_, index) => String(KEPT - index)),
    );
    await download(name, 404);
    return 'the oldest entry and its blob are gone. Cron deletes the two objects in 10 to 15 minutes';
  });

  await check('an upload that no store names stays invisible', async () => {
    await download(await upload(randomBytes(1024)), 404);
    return 'Cron removes the upload in 25 to 30 minutes';
  });

  // The last check, so that a failed run adds nothing to the history.
  await check('entries of earlier runs are still there', async () => {
    const key = 'probe:history';
    const earlier = await lookup(key, `probe:${run}:small`);
    const past = earlier.map((entry) => JSON.parse(Buffer.from(entry.value).toString()) as Past);
    for (const [index, entry] of earlier.entries()) {
      assert.equal(entry.blob, past[index]!.blob, 'an earlier entry names another blob');
      const { blob } = past[index]!;
      assert.ok(
        blobName(await download(blob)) === blob,
        `the blob of run ${past[index]!.run} changed`,
      );
    }
    const newest = past[0];
    const expected = newest ? Math.min(newest.n, KEPT) : 0;
    const recent = newest && Date.now() - Date.parse(newest.stored_at) < RETENTION_MS;
    if (recent)
      assert.equal(earlier.length, expected, `${expected} earlier entries expected, by the newest`);

    const blob = await upload(randomBytes(2048));
    const next: Past = { run, n: (newest?.n ?? 0) + 1, blob, stored_at: new Date().toISOString() };
    await store(key, bytes(JSON.stringify(next)), blob);
    const now = await lookup(key);
    assert.deepEqual(JSON.parse(Buffer.from(now[0]!.value).toString()), next);
    assert.equal(now.length, Math.min(earlier.length + 1, KEPT));
    if (!newest)
      return options.first
        ? 'none yet: this is the first run'
        : 'WARNING: none found, and this is not the first run. They expired, no earlier run got this far, or the server lost them';
    const oldest = past.reduce((a, b) => (a.n < b.n ? a : b));
    return (
      `${earlier.length} of ${expected} found with intact blobs, the oldest from ${oldest.stored_at}` +
      (earlier.length === KEPT ? '. This store dropped one: Cron deletes two more objects' : '')
    );
  });
  return lines;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const { PROBE_ENDPOINT, PROBE_DEPLOYMENT, GITHUB_RUN_ID, GITHUB_RUN_NUMBER, GITHUB_RUN_ATTEMPT } =
    process.env;
  assert.ok(PROBE_ENDPOINT && PROBE_DEPLOYMENT, 'Set PROBE_ENDPOINT and PROBE_DEPLOYMENT');
  const lines: string[] = [];
  let failure = '';
  const token = githubTokens(process.env);
  try {
    await probe({
      endpoint: PROBE_ENDPOINT,
      deployment: PROBE_DEPLOYMENT,
      async token(audience) {
        const value = await token(audience);
        // `fetch` quotes a header it can't send in its error, and this log is public.
        if (!/^[\w-]+\.[\w-]+\.[\w-]+$/.test(value)) throw new Error('GitHub sent no token');
        return value;
      },
      first: GITHUB_RUN_NUMBER === '1' && GITHUB_RUN_ATTEMPT === '1',
      run: `${GITHUB_RUN_ID}-${GITHUB_RUN_ATTEMPT}`,
      log(line) {
        lines.push(line);
        console.log(line);
      },
    });
  } catch (error) {
    failure = error instanceof Error ? error.message : 'The probe failed';
    console.error(failure);
    process.exitCode = 1;
  }
  if (process.env['GITHUB_STEP_SUMMARY'])
    await appendFile(
      process.env['GITHUB_STEP_SUMMARY'],
      `### Version 2 staging probe\n\n\`\`\`text\n${[...lines, failure].join('\n').trim()}\n\`\`\`\n`,
    );
}
