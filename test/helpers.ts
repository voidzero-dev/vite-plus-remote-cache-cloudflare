import assert from 'node:assert/strict';
import { readdir, readFile } from 'node:fs/promises';
import { fileURLToPath, URL } from 'node:url';
import { Miniflare, convertV4MiniflareOptions } from 'miniflare';
import { exportJWK, generateKeyPair, SignJWT } from 'jose';
import { encode, decode } from 'cborg';
import { build } from 'vite-plus/pack';
import { readTemplate } from '../scripts/operator.ts';
import { ISSUER, JWKS_URL } from '../src/auth.ts';
import { getScope, reserve } from '../src/database.ts';

export type Harness = Awaited<ReturnType<typeof harness>>;
// The harness Worker's answer to a request.
export type Reply = Awaited<ReturnType<Harness['fetch']>>;

// The endpoint of the namespace `scope`.
export const endpointOf = (scope: string) => `https://cache.example.com/projects/${scope}`;
export const endpoint = endpointOf('test');
export const otherEndpoint = endpointOf('other');
export const bytes = (value: string) => new TextEncoder().encode(value);
export const decodeResponse = async (response: Pick<Response, 'arrayBuffer'>) =>
  decode(new Uint8Array(await response.arrayBuffer()));
// A request that must succeed. A failure shows the server's message.
export async function ok(pending: Promise<Pick<Response, 'status' | 'text'>>): Promise<void> {
  const response = await pending;
  assert.equal(response.status, 200, await response.text());
}
// The status of a request, with its body read to the end, so the request is over.
export async function statusOf(
  pending: Promise<Pick<Response, 'status' | 'arrayBuffer'>>,
): Promise<number> {
  const response = await pending;
  await response.arrayBuffer();
  return response.status;
}
// The bytes a download of the blob `name` returns.
export async function download(h: Harness, name: string): Promise<Uint8Array> {
  const response = await h.blob(name);
  assert.equal(response.status, 200);
  return new Uint8Array(await response.arrayBuffer());
}

// The header every request of a version 2 client carries.
export const protocol = { 'VP-Remote-Cache-Protocol': '2' };
// The headers of a version 2 request from `address`, with `token` if it carries one. Cloudflare
// states a request's address in `CF-Connecting-IP`. Miniflare passes the header on as sent, and
// states `127.0.0.1` for a request without it.
export const from = (address: string, token?: string): Record<string, string> => ({
  ...protocol,
  'CF-Connecting-IP': address,
  ...(token === undefined ? {} : { Authorization: `Bearer ${token}` }),
});
// The limit on reads counts within a wall-clock minute, and Miniflare starts each count again when
// the minute ends. A test whose counts must hold for `seconds` waits for the next minute when this
// one ends sooner.
export async function sameMinute(seconds = 5): Promise<void> {
  const left = 60_000 - (Date.now() % 60_000);
  if (left < seconds * 1000) await new Promise((resolve) => setTimeout(resolve, left + 100));
}
// The name the client gives an archive: `sha256-` and the hex SHA-256 of its bytes.
export async function blobName(data: Uint8Array): Promise<string> {
  const digest = new Uint8Array(await crypto.subtle.digest('SHA-256', data.slice()));
  return `sha256-${[...digest].map((byte) => byte.toString(16).padStart(2, '0')).join('')}`;
}

// Claims GitHub signs for a same-repository `pull_request` run of `head` against `base`.
export const pullRequest = (head: string, base = 'main', number = 27) => ({
  event_name: 'pull_request',
  ref: `refs/pull/${number}/merge`,
  ref_type: 'branch',
  base_ref: base,
  head_ref: head,
});
// The ref of the branch GitHub creates for a merge group of `branch`.
export const queueRef = (branch = 'main') =>
  `refs/heads/gh-readonly-queue/${branch}/pr-27-${'0'.repeat(40)}`;
// Claims GitHub signs for a merge queue run that builds `sha` for `branch`.
export const mergeGroup = (sha: string, branch = 'main') => ({
  event_name: 'merge_group',
  ref: queueRef(branch),
  ref_type: 'branch',
  sha,
});

// Wait for `check` to hold. What a request leaves for after its response has no other signal: a
// fetch records its uses and drops the row of a value it didn't find, and a failed store ends its
// lease.
export async function eventually(check: () => Promise<boolean>, what: string): Promise<void> {
  for (let attempt = 0; attempt < 400; attempt++) {
    if (await check()) return;
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  throw new Error(`Timed out waiting for ${what}`);
}

// The rows of a query.
export async function rows<T = Record<string, unknown>>(
  h: Harness,
  sql: string,
  ...values: unknown[]
): Promise<T[]> {
  return (
    await h.db
      .prepare(sql)
      .bind(...values)
      .all<T>()
  ).results;
}
// The first row of a query, or null when it has none.
export async function one<T = Record<string, unknown>>(
  h: Harness,
  sql: string,
  ...values: unknown[]
): Promise<T | null> {
  return h.db
    .prepare(sql)
    .bind(...values)
    .first<T>();
}
// How many rows of `table` match `where`.
export async function count(h: Harness, table: string, where = '1'): Promise<number> {
  return (await one<{ n: number }>(h, `SELECT count(*) AS n FROM ${table} WHERE ${where}`))!.n;
}
// The keys of the bucket's objects.
export async function objects(h: Harness): Promise<string[]> {
  return (await h.bucket.list()).objects.map((object) => object.key).sort();
}
// Every row that a publication can change, to compare before and after one.
export const snapshot = async (h: Harness) => ({
  entries: await rows(h, 'SELECT * FROM entries ORDER BY scope_id, key, seq'),
  blobs: await rows(h, 'SELECT * FROM blobs ORDER BY scope_id, name'),
  uploads: await rows(h, 'SELECT * FROM uploads ORDER BY upload_id'),
  garbage: await rows(h, 'SELECT * FROM garbage ORDER BY object'),
  counters: await rows(
    h,
    'SELECT scope_id, entry_count, charged_bytes FROM scopes ORDER BY scope_id',
  ),
});

// What a verified token gives a write: its expiry and its repository.
export const writer = () => ({ exp: Math.floor(Date.now() / 1000) + 300, repository_id: '123' });
// Reserve `size` bytes for a write of `scope`, as the Worker does: for a store's value, or for an
// upload of the blob `name`.
export async function reserved(
  h: Harness,
  size: number,
  { name, scope = 'test' }: { name?: string; scope?: string } = {},
) {
  return reserve(h.db, await getScope(h.db, scope), writer(), size, undefined, name);
}

// The publication of a store counts what it adds: no trigger counts an inserted row. A test that
// inserts entries or blobs itself brings every namespace's counters up to date with this.
export async function recount(db: {
  prepare(sql: string): { run(): Promise<unknown> };
}): Promise<void> {
  await db
    .prepare(`UPDATE scopes SET
      entry_count = (SELECT count(*) FROM entries e WHERE e.scope_id = scopes.scope_id),
      charged_bytes = (SELECT coalesce(sum(value_size), 0) FROM entries e WHERE e.scope_id = scopes.scope_id)
        + (SELECT coalesce(sum(size), 0) FROM blobs b WHERE b.scope_id = scopes.scope_id)`)
    .run();
}

// A Worker in front of the cache, for a client that leaves. Closing a socket to local workerd
// cancels no request, and a caller that aborts its request over a service binding does.
// - `X-Client` names the client of a request. The request goes on without the header, and its
//   client gets the cache's answer.
// - `PUT /leave/{name}` makes that client leave: the caller aborts its request to the cache, and
//   answers with an `X-Left` header. `PUT /leave/` makes every client leave, and each that arrives
//   later leaves at once.
// - A request without the header passes through.
const front = `const left = new Set();
export default {
  async fetch(request, env) {
    const leaving = /^\\/leave\\/(.*)$/.exec(new URL(request.url).pathname);
    if (leaving) {
      left.add(leaving[1]);
      return new Response('left');
    }
    const headers = new Headers(request.headers);
    const name = headers.get('X-Client');
    if (name === null) return env.CACHE.fetch(request);
    headers.delete('X-Client');
    const client = new AbortController();
    const timer = setInterval(() => (left.has('') || left.has(name)) && client.abort(), 10);
    try {
      return await env.CACHE.fetch(new Request(request, { headers, signal: client.signal }));
    } catch (error) {
      if (!client.signal.aborted) throw error;
      return new Response('left', { headers: { 'X-Left': '1' } });
    } finally {
      clearInterval(timer);
    }
  },
};`;

// What a deployment of version 1 left in D1: its schema, and three namespaces at `origin`. `one`
// takes pull request uploads, `two` has the default policy, and `three` was withdrawn.
export async function versionOne(
  h: Pick<Harness, 'db' | 'migrate'>,
  origin: string,
): Promise<void> {
  await h.migrate((name) => name < '0004');
  for (const [scope, id, on, pullRequests] of [
    ['one', '1', 1, 1],
    ['two', '2', 1, 0],
    ['three', '3', 0, 0],
  ] as const)
    await h.db
      .prepare(`INSERT INTO scopes (scope_id, endpoint, repository, repository_id, repository_owner_id,
        branch, enabled, writes_enabled, pull_requests, policy_version, retention_seconds)
      VALUES (?1, ?2, 'acme/' || ?1, ?3, '456', 'refs/heads/main', ?4, ?4, ?5, 5, 259200)`)
      .bind(scope, `${origin}/projects/${scope}`, id, on, pullRequests)
      .run();
}
// Every namespace's registration and policy, in the columns that versions 1 and 2 share.
export async function policies(h: Pick<Harness, 'db'>): Promise<Record<string, unknown>[]> {
  const { results } = await h.db
    .prepare(`SELECT scope_id, endpoint, repository, repository_id, repository_owner_id, enabled,
      writes_enabled, pull_requests, policy_version, retention_seconds, byte_limit, entry_limit,
      entries_per_key FROM scopes ORDER BY scope_id`)
    .all();
  return results;
}

// `fetch` for a script that checks its deployment: each request reaches the harness Worker.
export const reaching =
  (h: Pick<Harness, 'mf'>): typeof fetch =>
  async (input, init) => {
    const request = new Request(input, init);
    const response = await h.mf.dispatchFetch(request.url, {
      method: request.method,
      headers: Object.fromEntries(request.headers),
      body: await request.arrayBuffer(),
    });
    return new Response(await response.arrayBuffer(), {
      status: response.status,
      headers: Object.fromEntries(response.headers),
    });
  };

export async function harness(
  options: {
    jwksStatus?: number;
    jwksDelayMs?: number;
    limits?: Record<string, number>;
    inspector?: boolean;
    deploymentId?: string;
    namespaces?: string[];
    initializeDatabase?: boolean;
    // The limit on reads without a token of the repository, in keys a minute: the Worker gets the
    // `READS` binding. Without it the Worker has none, as a deployment that limits no read.
    readLimit?: number;
    // Log every request, for `logged` and `lines`.
    log?: boolean;
    // Put `front` before the Worker, for `client` and `leave`.
    clients?: boolean;
    // The Worker's compatibility flags. Without it the Worker has those of `wrangler.jsonc`.
    flags?: string[];
  } = {},
) {
  const pair = await generateKeyPair('RS256', { extractable: true });
  const jwk = { ...(await exportJWK(pair.publicKey)), kid: 'test-key', alg: 'RS256', use: 'sig' };
  // The request log's lines, by request.
  const lines = new Map<string, Record<string, unknown>>();
  const { bundles } = await build({
    entry: [fileURLToPath(new URL('../src/index.ts', import.meta.url))],
    config: false,
    // Keep the bundle in memory. Without `clean: false` the build still empties `dist`.
    write: false,
    clean: false,
    dts: false,
    format: 'esm',
    platform: 'neutral',
    target: 'es2022',
    logLevel: 'warn',
    deps: { neverBundle: [/^node:/, /^cloudflare:/], alwaysBundle: [/.*/] },
  });
  const worker = bundles[0]?.chunks.find((chunk) => chunk.type === 'chunk' && chunk.isEntry);
  if (worker?.type !== 'chunk') throw new Error('The Worker bundle has no entry chunk');
  let jwksRequests = 0;
  const template = await readTemplate();
  const mf = new Miniflare(
    convertV4MiniflareOptions({
      // Tests must not discover or restart other local dev sessions.
      unsafeDevRegistryPath: '',
      unsafeRegisterWorker: false,
      ...(options.inspector ? { inspectorPort: 0 } : {}),
      ...(options.log
        ? {
            handleStructuredLogs({ message }: { message: string }) {
              // The Worker's other lines, a warning for one, name no request.
              let line: unknown;
              try {
                line = JSON.parse(message);
              } catch {
                return;
              }
              const id = (line as { request_id?: unknown } | null)?.request_id;
              if (typeof id === 'string') lines.set(id, line as Record<string, unknown>);
            },
          }
        : {}),
      // The first Worker takes the requests.
      workers: [
        ...(options.clients
          ? [
              {
                name: 'front',
                modules: true,
                script: front,
                compatibilityDate: '2026-09-11',
                serviceBindings: { CACHE: 'cache' },
              },
            ]
          : []),
        {
          name: 'cache',
          modules: true,
          script: worker.code,
          compatibilityDate: template.compatibility_date,
          compatibilityFlags: options.flags ?? template.compatibility_flags,
          d1Databases: ['INDEX'],
          r2Buckets: ['ARTIFACTS'],
          ...(options.readLimit === undefined
            ? {}
            : {
                ratelimits: {
                  READS: { namespace_id: '1001', simple: { limit: options.readLimit, period: 60 } },
                },
              }),
          bindings: {
            DEPLOYMENT_ID: options.deploymentId ?? 'local',
            NAMESPACES: JSON.stringify(options.namespaces ?? ['test', 'other']),
            LIMITS: JSON.stringify(options.limits ?? {}),
            GC_BATCH_SIZE: '16',
            LOG_SAMPLE_RATE: options.log ? '1' : '0',
          },
          outboundService: async (request: { url: string }) => {
            if (request.url !== JWKS_URL) throw new Error('Unexpected outbound request');
            jwksRequests++;
            if (options.jwksDelayMs)
              await new Promise((resolve) => setTimeout(resolve, options.jwksDelayMs));
            return new Response(JSON.stringify({ keys: [jwk] }), {
              status: options.jwksStatus ?? 200,
              headers: { 'Content-Type': 'application/json' },
            });
          },
        },
      ],
    }),
  );
  try {
    const db = await mf.getD1Database('INDEX', 'cache');
    const bucket = await mf.getR2Bucket('ARTIFACTS', 'cache');
    // Apply every migration in order, like `cf d1 migrations apply`. Preserve complete
    // trigger bodies. Each prepared statement is a real D1 migration statement.
    const migrations = new URL('../migrations/', import.meta.url);
    const files: { name: string; statements: string[] }[] = [];
    for (const name of (await readdir(migrations)).filter((file) => file.endsWith('.sql')).sort())
      files.push({
        name,
        statements: (await readFile(new URL(name, migrations), 'utf8')).match(
          /CREATE TRIGGER[\s\S]*?\nEND;|(?:CREATE TABLE|CREATE (?:UNIQUE )?INDEX|INSERT INTO|UPDATE|ALTER TABLE|DROP TRIGGER|DROP TABLE)[\s\S]*?;/g,
        )!,
      });
    // `only` picks migration files by name, to stop at an earlier schema and upgrade from it. Like
    // `cf`, this applies the files that `d1_migrations` doesn't name, and records each one there.
    const migrate = async (only: (name: string) => boolean = () => true) => {
      await db
        .prepare(`CREATE TABLE IF NOT EXISTS d1_migrations (id INTEGER PRIMARY KEY AUTOINCREMENT,
          name TEXT UNIQUE, applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL)`)
        .run();
      const { results } = await db.prepare('SELECT name FROM d1_migrations').all();
      const applied = new Set(results.map((row) => row['name']));
      const missing = files.filter((file) => only(file.name) && !applied.has(file.name));
      if (missing.length)
        await db.batch(
          missing.flatMap((file) => [
            ...file.statements.map((sql) => db.prepare(sql)),
            db.prepare('INSERT INTO d1_migrations (name) VALUES (?)').bind(file.name),
          ]),
        );
    };
    if (options.initializeDatabase !== false) {
      await migrate();
      for (const name of ['test', 'other'])
        await db
          .prepare(`INSERT INTO scopes (scope_id, endpoint, repository, repository_id, repository_owner_id)
    VALUES (?, ?, 'owner/repo', '123', '456')`)
          .bind(name, endpointOf(name))
          .run();
    }
    async function token(claims: Record<string, unknown> = {}, kid = 'test-key') {
      const now = Math.floor(Date.now() / 1000);
      return new SignJWT({
        iss: ISSUER,
        aud: endpoint,
        repository_id: '123',
        repository_owner_id: '456',
        repository_visibility: 'public',
        ref: 'refs/heads/main',
        ref_type: 'branch',
        event_name: 'push',
        exp: now + 300,
        iat: now,
        nbf: now - 1,
        ...claims,
      })
        .setProtectedHeader({ alg: 'RS256', kid })
        .sign(pair.privateKey);
    }
    // Upload a blob's bytes under `name`: `PUT /blob/{name}`, with the bytes as the body. `headers`
    // replaces the protocol header and the content type, and `unsized` sends the body as a stream,
    // so the request states no `Content-Length`.
    async function upload(
      name: string,
      blob: Uint8Array,
      options: {
        token?: string;
        scope?: string;
        headers?: Record<string, string>;
        unsized?: boolean;
      } = {},
    ) {
      return mf.dispatchFetch(`${endpointOf(options.scope ?? 'test')}/blob/${name}`, {
        method: 'PUT',
        headers: {
          Authorization: `Bearer ${options.token ?? (await token())}`,
          ...(options.headers ?? { 'Content-Type': 'application/octet-stream', ...protocol }),
        },
        ...(options.unsized
          ? { body: new Blob([blob]).stream(), duplex: 'half' as const }
          : { body: blob }),
      });
    }
    // A store's body is its value, and its headers state its key and the name of its blob.
    // - With `blob`, the helper first uploads those bytes under the name the client would give
    //   them, unless `blobName` says otherwise: a name of its own, or null to upload nothing and
    //   name no blob. An upload that fails is the helper's answer.
    // - `blobName` without bytes names a blob the namespace holds.
    // - `headers` replaces the protocol header and the content type, and `extra` adds headers.
    //   `unsized` sends the value as a stream, so the request states no `Content-Length`.
    async function store(
      key: Uint8Array,
      value: Uint8Array,
      blob?: Uint8Array,
      options: {
        token?: string;
        scope?: string;
        blobName?: string | null;
        headers?: Record<string, string>;
        extra?: Record<string, string>;
        unsized?: boolean;
      } = {},
    ) {
      const name =
        options.blobName !== undefined
          ? options.blobName
          : blob === undefined
            ? null
            : await blobName(blob);
      const authorization = `Bearer ${options.token ?? (await token())}`;
      if (blob !== undefined && name !== null) {
        const uploaded = await upload(name, blob, {
          token: authorization.slice('Bearer '.length),
          ...(options.scope === undefined ? {} : { scope: options.scope }),
          ...(options.headers === undefined ? {} : { headers: options.headers }),
        });
        if (uploaded.status !== 200) return uploaded;
        await uploaded.arrayBuffer();
      }
      return mf.dispatchFetch(`${endpointOf(options.scope ?? 'test')}/store`, {
        method: 'POST',
        headers: {
          Authorization: authorization,
          'VP-Remote-Cache-Key': Buffer.from(key).toString('base64url'),
          ...(name === null ? {} : { 'VP-Remote-Cache-Blob': name }),
          ...(options.headers ?? { 'Content-Type': 'application/octet-stream', ...protocol }),
          ...options.extra,
        },
        ...(options.unsized
          ? { body: new Blob([value]).stream(), duplex: 'half' as const }
          : { body: value }),
      });
    }
    // A fetch names one key or several, the ones it wants most first.
    function fetch(
      keys: Uint8Array | Uint8Array[],
      scope = 'test',
      options: { fields?: Record<string, unknown>; headers?: Record<string, string> } = {},
    ) {
      return mf.dispatchFetch(`${endpointOf(scope)}/fetch`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/cbor', ...(options.headers ?? protocol) },
        body: encode({ keys: Array.isArray(keys) ? keys : [keys], ...options.fields }),
      });
    }
    // Download the blob that `name` names.
    function blob(name: string, scope = 'test', headers: Record<string, string> = protocol) {
      return mf.dispatchFetch(`${endpointOf(scope)}/blob/${name}`, {
        headers,
      });
    }
    // Send a request of a client that will leave: `left` once it did, and the status of the answer
    // if one came before. The body is a byte short of the length it states, so the request stays in
    // the cache until its client leaves. A `GET` has no body.
    async function client(
      method: string,
      path: string,
      headers: Record<string, string> = {},
      body: Uint8Array = new Uint8Array(),
    ): Promise<string> {
      const response = await mf.dispatchFetch(`${endpoint}/${path}`, {
        method,
        headers: {
          ...protocol,
          ...headers,
          'X-Client': 'client',
          ...(method === 'GET' ? {} : { 'Content-Length': String(body.length + 1) }),
        },
        ...(method === 'GET'
          ? {}
          : {
              body: new ReadableStream<Uint8Array>({
                start: (controller) => controller.enqueue(body),
              }),
              duplex: 'half' as const,
            }),
      });
      await response.arrayBuffer();
      return response.headers.has('X-Left') ? 'left' : `answered ${response.status}`;
    }
    // Make the client that `X-Client` names leave, or the clients of all these requests.
    async function leave(name = ''): Promise<void> {
      await (
        await mf.dispatchFetch(`https://cache.example.com/leave/${name}`, { method: 'PUT' })
      ).arrayBuffer();
    }
    // Run the Cron handler once.
    const cron = async () => {
      await (await mf.getWorker('cache')).scheduled();
    };
    // The request log's line for a response. The line reaches the harness after the response.
    async function logged(response: {
      headers: { get(name: string): string | null };
    }): Promise<Record<string, unknown>> {
      const id = response.headers.get('X-Request-Id') ?? '';
      await eventually(async () => lines.has(id), `the log line of request ${id}`);
      return lines.get(id)!;
    }
    return {
      mf,
      db,
      bucket,
      migrate,
      token,
      // The keys that verify the tokens `token` signs, as GitHub publishes its own.
      jwks: { keys: [jwk] },
      store,
      upload,
      fetch,
      blob,
      client,
      leave,
      cron,
      logged,
      // The request log's lines so far. A request whose client left has no response to ask with.
      lines: () => [...lines.values()],
      jwksRequests: () => jwksRequests,
      close: () => mf.dispose(),
    };
  } catch (error) {
    await mf.dispose();
    throw error;
  }
}
