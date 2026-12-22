import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import { syncBuiltinESMExports } from 'node:module';
import { test } from 'vite-plus/test';
import { deploy, checkDeployment } from '../scripts/deploy.ts';
import { ApiError, readTemplate, type Config, type OperatorIO } from '../scripts/operator.ts';
import { harness, policies, reaching, versionOne } from './helpers.ts';

test('button deployment uses provisioned bindings and preserves policies on a fresh-checkout retry', async () => {
  const h = await harness({
    initializeDatabase: false,
    namespaces: ['cache'],
    deploymentId: 'button-test',
  });
  const template = await readTemplate();
  template.name = 'custom-worker';
  template.vars['CACHE_REPOSITORY'] = 'owner/repo';
  template.d1_databases[0]!.database_id = '12345678-1234-1234-1234-123456789abc';
  template.d1_databases[0]!.database_name = 'custom-index';
  template.r2_buckets[0]!.bucket_name = 'custom-artifacts';
  let config = structuredClone(template);
  let migrated = false;
  let repositoryId = 123;
  let bucketMissing = false;
  let staleResponse = true;
  const commands: string[][] = [];
  const mutations: string[] = [];
  const waits: number[] = [];
  const io: OperatorIO = {
    async api(path, method, body) {
      if (path === '/workers/subdomain') return { subdomain: 'team' };
      if (path === `/d1/database/${template.d1_databases[0]!.database_id}`)
        return { uuid: template.d1_databases[0]!.database_id, name: 'custom-index' };
      if (path.endsWith('/query')) {
        assert.ok(path.includes(template.d1_databases[0]!.database_id));
        const { sql, params } = body as { sql: string; params: (string | number | null)[] };
        if (!sql.startsWith('SELECT')) mutations.push(sql);
        return [
          await h.db
            .prepare(sql)
            .bind(...params)
            .all(),
        ];
      }
      if (path === '/r2/buckets/custom-artifacts') {
        if (bucketMissing) throw new ApiError(404);
        return { storage_class: 'Standard' };
      }
      if (path === '/r2/buckets/custom-artifacts/domains/custom') return { domains: [] };
      if (path === '/r2/buckets/custom-artifacts/domains/managed') {
        assert.equal(method, 'PUT');
        assert.deepEqual(body, { enabled: false });
        mutations.push('disable public bucket');
        return {};
      }
      throw new Error(`Unexpected API request: ${path}`);
    },
    async github() {
      return {
        id: repositoryId,
        full_name: 'owner/repo',
        owner: { id: 456 },
        private: false,
        visibility: 'public',
      };
    },
    async cf(args) {
      assert.ok(!args.includes('create'), 'Provisioned resources must not be recreated');
      commands.push(args);
      if (args[1] === 'migrations' && !migrated) {
        await h.migrate();
        migrated = true;
      }
    },
    async readConfig() {
      return structuredClone(config);
    },
    async writeConfig(value) {
      config = structuredClone(value);
      mutations.push('config');
    },
    async lifecycle(bucket) {
      assert.equal(bucket, 'custom-artifacts');
      mutations.push('lifecycle');
    },
    print() {},
  };
  const request: typeof fetch = async (input, init) => {
    if (staleResponse) {
      staleResponse = false;
      return new Response(null, {
        status: 401,
        headers: { 'X-Remote-Cache-Deployment': 'old', 'Cache-Control': 'no-store' },
      });
    }
    const req = new Request(input, init);
    const response = await h.mf.dispatchFetch(req.url, {
      method: req.method,
      headers: Object.fromEntries(req.headers),
      body: await req.arrayBuffer(),
    });
    return new Response(await response.arrayBuffer(), {
      status: response.status,
      headers: Object.fromEntries(response.headers),
    });
  };
  const run = (profile = 'free') =>
    deploy(
      template,
      io,
      { WORKERS_CI_BUILD_UUID: 'button-test', CACHE_PROFILE: profile },
      request,
      async (ms) => {
        waits.push(ms);
      },
    );
  try {
    await run();
    assert.deepEqual(waits, [3000]);
    assert.equal(config.name, 'custom-worker');
    assert.equal(config.d1_databases[0]!.database_name, 'custom-index');
    assert.equal(config.r2_buckets[0]!.bucket_name, 'custom-artifacts');
    assert.equal(config.vars['GC_BATCH_SIZE'], '16');
    // The profile sets the cleanup batch alone.
    assert.ok(!('FETCH_ENTRY_LIMIT' in config.vars));
    assert.equal(config.vars['DEPLOYMENT_ID'], 'button-test');
    assert.deepEqual(JSON.parse(config.vars['NAMESPACES']!), ['cache']);
    assert.equal(commands.at(-1)![0], 'deploy');
    const scope = await h.db.prepare('SELECT * FROM scopes').first();
    assert.equal(scope!.endpoint, 'https://custom-worker.team.workers.dev/projects/cache');
    assert.equal(scope!.repository_id, '123');

    await h.db
      .prepare(
        "UPDATE scopes SET enabled = 0, writes_enabled = 0, byte_limit = 12345 WHERE scope_id = 'cache'",
      )
      .run();
    const withdrawn = await h.db.prepare('SELECT * FROM scopes').first();
    config = structuredClone(template); // A new Workers Build has no wrangler.operator.json.
    await run('paid');
    assert.equal(config.vars['GC_BATCH_SIZE'], '256');
    assert.ok(!('FETCH_ENTRY_LIMIT' in config.vars));
    assert.deepEqual(await h.db.prepare('SELECT * FROM scopes').first(), withdrawn);

    mutations.length = 0;
    repositoryId = 999;
    await assert.rejects(run(), /different repository/);
    assert.deepEqual(mutations, []);
    repositoryId = 123;
    bucketMissing = true;
    await assert.rejects(run(), /Cloudflare API failed/);
    assert.deepEqual(mutations, []);
  } finally {
    await h.close();
  }
});

test('button deployment takes the limit on anonymous reads from CACHE_ANONYMOUS_READS, else from the template variable', async () => {
  const h = await harness({
    initializeDatabase: false,
    namespaces: ['cache'],
    deploymentId: 'button-test',
  });
  const database = '12345678-1234-1234-1234-123456789abc';
  const template = await readTemplate();
  template.name = 'custom-worker';
  template.vars['CACHE_REPOSITORY'] = 'owner/repo';
  template.d1_databases[0]!.database_id = database;
  template.r2_buckets[0]!.bucket_name = 'custom-artifacts';
  let config = structuredClone(template);
  let migrated = false;
  const writes: string[] = [];
  const io: OperatorIO = {
    async api(path, _method, body) {
      if (path === '/workers/subdomain') return { subdomain: 'example' };
      if (path === `/d1/database/${database}`) return { uuid: database, name: 'custom-index' };
      if (path.endsWith('/query')) {
        const { sql, params } = body as { sql: string; params: (string | number | null)[] };
        if (!sql.startsWith('SELECT')) writes.push(sql);
        return [
          await h.db
            .prepare(sql)
            .bind(...params)
            .all(),
        ];
      }
      if (path.endsWith('/domains/custom')) return { domains: [] };
      return {};
    },
    async github() {
      return {
        id: 123,
        full_name: 'owner/repo',
        owner: { id: 456 },
        private: false,
        visibility: 'public',
      };
    },
    async cf(args) {
      writes.push(args[0]!);
      if (args[1] === 'migrations' && !migrated) {
        await h.migrate();
        migrated = true;
      }
    },
    async readConfig() {
      return structuredClone(config);
    },
    async writeConfig(value) {
      config = structuredClone(value);
      writes.push('config');
    },
    async lifecycle() {},
    print() {},
  };
  const request: typeof fetch = async (input, init) => {
    const req = new Request(input, init);
    const response = await h.mf.dispatchFetch(req.url, {
      method: req.method,
      headers: Object.fromEntries(req.headers),
      body: await req.arrayBuffer(),
    });
    return new Response(await response.arrayBuffer(), {
      status: response.status,
      headers: Object.fromEntries(response.headers),
    });
  };
  // The limit a deployment writes, given the build's variable and the template's.
  const deployed = async (variable?: string, templated?: string) => {
    const source = structuredClone(template);
    if (templated === undefined) delete source.vars['CACHE_ANONYMOUS_READS'];
    else source.vars['CACHE_ANONYMOUS_READS'] = templated;
    await deploy(
      source,
      io,
      {
        WORKERS_CI_BUILD_UUID: 'button-test',
        ...(variable === undefined ? {} : { CACHE_ANONYMOUS_READS: variable }),
      },
      request,
      async () => {},
    );
    return {
      limit: config.ratelimits?.map((limit) => ({ ...limit, namespace_id: 'own' })),
      variable: config.vars['CACHE_ANONYMOUS_READS'],
    };
  };
  const limit = (keys: number) => ({
    limit: [{ name: 'READS', namespace_id: 'own', simple: { limit: keys, period: 60 } }],
    variable: String(keys),
  });
  try {
    // The setup page writes the variable it shows back to the template: 6000 unless changed.
    assert.equal(template.vars['CACHE_ANONYMOUS_READS'], '6000');
    assert.deepEqual(await deployed(undefined, '6000'), limit(6000));
    const namespace = config.ratelimits![0]!.namespace_id;
    assert.match(namespace, /^[1-9][0-9]*$/);
    assert.notEqual(namespace, template.ratelimits![0]!.namespace_id);
    assert.deepEqual(await deployed(undefined, '1200'), limit(1200));
    // The build's variable goes before the template's.
    assert.deepEqual(await deployed('250', '1200'), limit(250));
    assert.equal(config.ratelimits![0]!.namespace_id, namespace);
    assert.deepEqual(await deployed('off', '1200'), { limit: undefined, variable: 'off' });
    assert.deepEqual(await deployed(undefined, 'off'), { limit: undefined, variable: 'off' });
    // Without either, setup keeps the limit of the template file.
    assert.deepEqual(await deployed(), limit(6000));
    // A value that is no limit stops the deployment before it writes anything.
    writes.length = 0;
    for (const value of ['many', '0', '1000001'])
      await assert.rejects(deployed(value, '1200'), /Use off or a number of keys a minute/, value);
    await assert.rejects(deployed(undefined, 'many'), /Use off or a number of keys a minute/);
    assert.deepEqual(writes, []);
  } finally {
    await h.close();
  }
});

// Run `action` in a repository whose `wrangler.jsonc` holds `config`. Setup reads that file itself,
// and a test must not replace this repository's own.
async function withTemplate<T>(config: Config, action: () => Promise<T>): Promise<T> {
  const read = fs.readFile;
  fs.readFile = (async (path: string, ...rest: [never]) =>
    String(path).endsWith('/wrangler.jsonc')
      ? JSON.stringify(config)
      : read(path, ...rest)) as typeof fs.readFile;
  syncBuiltinESMExports();
  try {
    return await action();
  } finally {
    fs.readFile = read;
    syncBuiltinESMExports();
  }
}

test('button deployment of a repository that keeps its version 1 wrangler.jsonc adds the limit on reads and keeps the policies', async () => {
  const h = await harness({
    initializeDatabase: false,
    namespaces: ['one', 'two', 'three'],
    deploymentId: 'button-test',
  });
  const database = '12345678-1234-1234-1234-123456789abc';
  // The file has no setting of the limit.
  const copy = await readTemplate();
  delete copy.ratelimits;
  delete copy.vars['CACHE_ANONYMOUS_READS'];
  copy.name = 'custom-worker';
  copy.vars['CACHE_REPOSITORY'] = 'acme/one';
  copy.vars['CACHE_NAMESPACE'] = 'one';
  copy.d1_databases[0]!.database_id = database;
  let config: Config | undefined;
  let deployed: Config | undefined;
  const io: OperatorIO = {
    async api(path, _method, body) {
      if (path === '/workers/subdomain') return { subdomain: 'team' };
      if (path === `/d1/database/${database}`) return { uuid: database, name: 'custom-index' };
      if (!path.endsWith('/query')) return { domains: [] };
      const { sql, params } = body as { sql: string; params: (string | number | null)[] };
      return [
        await h.db
          .prepare(sql)
          .bind(...params)
          .all(),
      ];
    },
    async github(repository) {
      return {
        id: 1,
        full_name: repository,
        owner: { id: 456 },
        private: false,
        visibility: 'public',
      };
    },
    async cf(args) {
      if (args[1] === 'migrations') await h.migrate();
      if (args[0] === 'deploy') deployed = config;
    },
    async readConfig() {
      return structuredClone(config!);
    },
    async writeConfig(value) {
      config = structuredClone(value);
    },
    async lifecycle() {},
    print() {},
  };
  try {
    await versionOne(h, 'https://custom-worker.team.workers.dev');
    const before = await policies(h);
    await withTemplate(copy, () =>
      deploy(copy, io, { WORKERS_CI_BUILD_UUID: 'button-test' }, reaching(h), async () => {}),
    );
    assert.equal(deployed!.ratelimits![0]!.name, 'READS');
    assert.deepEqual(deployed!.ratelimits![0]!.simple, { limit: 6000, period: 60 });
    assert.equal(deployed!.vars['CACHE_ANONYMOUS_READS'], '6000');
    assert.deepEqual(JSON.parse(deployed!.vars['NAMESPACES']!).sort(), ['one', 'three', 'two']);
    assert.deepEqual(await policies(h), before);
  } finally {
    await h.close();
  }
});

test('button deployment rejects incomplete configuration before contacting Cloudflare', async () => {
  const config = await readTemplate();
  const unexpected = async () => {
    throw new Error('Unexpected operator call');
  };
  const io: OperatorIO = {
    api: unexpected,
    github: unexpected,
    cf: unexpected,
    readConfig: unexpected,
    writeConfig: unexpected,
    lifecycle: unexpected,
    print() {
      throw new Error('Unexpected output');
    },
  };
  await assert.rejects(deploy(config, io, {}), /CACHE_REPOSITORY/);
  config.vars['CACHE_REPOSITORY'] = 'owner/repo';
  await assert.rejects(deploy(config, io, {}), /provisioned/);
  config.d1_databases[0]!.database_id = '12345678-1234-1234-1234-123456789abc';
  for (const name of ['WRANGLER_CI_OVERRIDE_NAME', 'CLOUDFLARE_CI_OVERRIDE_WORKER_NAME'])
    await assert.rejects(deploy(config, io, { [name]: 'different-worker' }), /Worker name/);
});

test('deployment checks reject a stale revision, unexpected status, or cached response', async () => {
  for (const response of [
    new Response(null, {
      status: 401,
      headers: { 'X-Remote-Cache-Deployment': 'old', 'Cache-Control': 'no-store' },
    }),
    new Response(null, {
      status: 200,
      headers: { 'X-Remote-Cache-Deployment': 'new', 'Cache-Control': 'no-store' },
    }),
    new Response(null, { status: 401, headers: { 'X-Remote-Cache-Deployment': 'new' } }),
  ]) {
    await assert.rejects(
      checkDeployment('https://cache.example.com/projects/test', 'new', true, async () => response),
      /Deployment check failed/,
    );
  }
});
