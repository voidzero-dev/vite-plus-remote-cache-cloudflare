import { readdir, readFile } from 'node:fs/promises';
import { fileURLToPath, URL } from 'node:url';
import { Miniflare, convertV4MiniflareOptions } from 'miniflare';
import { exportJWK, generateKeyPair, SignJWT } from 'jose';
import { encode, decode } from 'cborg';
import { build } from 'vite-plus/pack';
import { ISSUER, JWKS_URL } from '../src/auth.ts';

export const endpoint = 'https://cache.example.com/projects/test';
export const bytes = (value: string) => new TextEncoder().encode(value);
export const decodeResponse = async (response: Pick<Response, 'arrayBuffer'>) =>
  decode(new Uint8Array(await response.arrayBuffer()));

// The header every request of a version 2 client carries.
export const protocol = { 'VP-Remote-Cache-Protocol': '2' };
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
// Claims GitHub signs for a merge queue run that builds `sha` for `branch`.
export const mergeGroup = (sha: string, branch = 'main') => ({
  event_name: 'merge_group',
  ref: `refs/heads/gh-readonly-queue/${branch}/pr-27-${'0'.repeat(40)}`,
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

export async function harness(
  options: {
    jwksStatus?: number;
    jwksDelayMs?: number;
    limits?: Record<string, number>;
    inspector?: boolean;
    deploymentId?: string;
    namespaces?: string[];
    initializeDatabase?: boolean;
  } = {},
) {
  const pair = await generateKeyPair('RS256', { extractable: true });
  const jwk = { ...(await exportJWK(pair.publicKey)), kid: 'test-key', alg: 'RS256', use: 'sig' };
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
  const mf = new Miniflare(
    convertV4MiniflareOptions({
      // Tests must not discover or restart other local dev sessions.
      unsafeDevRegistryPath: '',
      unsafeRegisterWorker: false,
      ...(options.inspector ? { inspectorPort: 0 } : {}),
      modules: true,
      script: worker.code,
      compatibilityDate: '2026-09-11',
      compatibilityFlags: ['nodejs_compat'],
      d1Databases: ['INDEX'],
      r2Buckets: ['ARTIFACTS'],
      bindings: {
        DEPLOYMENT_ID: options.deploymentId ?? 'local',
        NAMESPACES: JSON.stringify(options.namespaces ?? ['test', 'other']),
        LIMITS: JSON.stringify(options.limits ?? {}),
        GC_BATCH_SIZE: '16',
        LOG_SAMPLE_RATE: '0',
      },
      outboundService: async (request) => {
        if (request.url !== JWKS_URL) throw new Error('Unexpected outbound request');
        jwksRequests++;
        if (options.jwksDelayMs)
          await new Promise((resolve) => setTimeout(resolve, options.jwksDelayMs));
        return new Response(JSON.stringify({ keys: [jwk] }), {
          status: options.jwksStatus ?? 200,
          headers: { 'Content-Type': 'application/json' },
        });
      },
    }),
  );
  try {
    const db = await mf.getD1Database('INDEX');
    const bucket = await mf.getR2Bucket('ARTIFACTS');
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
    // `only` picks migration files by name, to stop at an earlier schema and upgrade from it.
    const migrate = (only: (name: string) => boolean = () => true) =>
      db.batch(
        files
          .filter((file) => only(file.name))
          .flatMap((file) => file.statements)
          .map((sql) => db.prepare(sql)),
      );
    if (options.initializeDatabase !== false) {
      await migrate();
      for (const name of ['test', 'other'])
        await db
          .prepare(`INSERT INTO scopes (scope_id, endpoint, repository, repository_id, repository_owner_id)
    VALUES (?, ?, 'owner/repo', '123', '456')`)
          .bind(name, `https://cache.example.com/projects/${name}`)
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
    // A store's metadata is `{ key, value, blob? }`. A blob part gets the name the client would give
    // its bytes, unless `blobName` says otherwise: a name of its own, or null for none. `blobName`
    // without a blob part names a blob the namespace holds. `fields` adds other fields, and
    // `headers` replaces the protocol header. `unsized` sends the body as a stream, so the request
    // states no `Content-Length`.
    async function store(
      key: Uint8Array,
      value: Uint8Array,
      blob?: Uint8Array,
      options: {
        token?: string;
        scope?: string;
        blobFirst?: boolean;
        blobName?: string | null;
        fields?: Record<string, unknown>;
        headers?: Record<string, string>;
        unsized?: boolean;
      } = {},
    ) {
      const form = new FormData();
      const addBlob = () => {
        if (blob !== undefined)
          form.append('blob', new Blob([blob], { type: 'application/octet-stream' }), 'blob');
      };
      if (options.blobFirst) addBlob();
      const name =
        options.blobName !== undefined
          ? options.blobName
          : blob === undefined
            ? null
            : await blobName(blob);
      const metadata = { key, value, ...(name === null ? {} : { blob: name }), ...options.fields };
      form.append(
        'metadata',
        new Blob([encode(metadata)], { type: 'application/cbor' }),
        'metadata',
      );
      if (!options.blobFirst) addBlob();
      const request = new Request(
        `https://cache.example.com/projects/${options.scope ?? 'test'}/store`,
        {
          method: 'POST',
          headers: {
            Authorization: `Bearer ${options.token ?? (await token())}`,
            ...(options.headers ?? protocol),
          },
          body: form,
        },
      );
      return mf.dispatchFetch(request.url, {
        method: 'POST',
        headers: Object.fromEntries(request.headers),
        ...(options.unsized
          ? { body: request.body, duplex: 'half' as const }
          : { body: await request.arrayBuffer() }),
      });
    }
    // A fetch names one key or several, the ones it wants most first.
    function fetch(
      keys: Uint8Array | Uint8Array[],
      scope = 'test',
      options: { fields?: Record<string, unknown>; headers?: Record<string, string> } = {},
    ) {
      return mf.dispatchFetch(`https://cache.example.com/projects/${scope}/fetch`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/cbor', ...(options.headers ?? protocol) },
        body: encode({ keys: Array.isArray(keys) ? keys : [keys], ...options.fields }),
      });
    }
    // Download the blob that `name` names.
    function blob(name: string, scope = 'test', headers: Record<string, string> = protocol) {
      return mf.dispatchFetch(`https://cache.example.com/projects/${scope}/blob/${name}`, {
        headers,
      });
    }
    // Run the Cron handler once.
    const cron = async () => {
      await (await mf.getWorker()).scheduled();
    };
    return {
      mf,
      db,
      bucket,
      migrate,
      token,
      store,
      fetch,
      blob,
      cron,
      jwksRequests: () => jwksRequests,
      close: () => mf.dispose(),
    };
  } catch (error) {
    await mf.dispose();
    throw error;
  }
}
