import assert from 'node:assert/strict';
import { test } from 'vite-plus/test';
import {
  runOperator,
  resolveRepository,
  lifecycleRules,
  readTemplate,
  ApiError,
  type OperatorIO,
} from '../scripts/operator.ts';
import { bytes, harness } from './helpers.ts';

type Harness = Awaited<ReturnType<typeof harness>>;

// An operator of a deployed cache. Its D1 queries run against the harness database, and `api`
// answers its other Cloudflare API requests. It records what it prints and the `cf` commands it
// runs.
async function deployedOperator(h: Harness, api: (path: string) => unknown = () => ({})) {
  const config = await readTemplate();
  const printed: string[] = [];
  const commands: string[] = [];
  const unexpected = async () => {
    throw new Error('Unexpected operator call');
  };
  const io: OperatorIO = {
    async api(path, _method, body) {
      if (!path.endsWith('/query')) return api(path);
      const { sql, params } = body as { sql: string; params: unknown[] };
      return [
        await h.db
          .prepare(sql)
          .bind(...params)
          .all(),
      ];
    },
    github: unexpected,
    async readConfig() {
      return config;
    },
    writeConfig: unexpected,
    lifecycle: unexpected,
    async cf(args) {
      commands.push(args.slice(0, 2).join(' '));
    },
    print: (message) => printed.push(message),
  };
  return { config, io, printed, commands };
}

// A store in flight: it reserved 100 bytes and wrote its value object, and its lease still runs.
async function uploadInFlight(h: Harness, scope: string, id: string) {
  await h.db
    .prepare(`INSERT INTO uploads (upload_id, scope_id, policy_version, token_exp, lease_until, value_object, blob_object, charged_bytes)
    SELECT ?1, scope_id, policy_version, unixepoch() + 300, unixepoch() + 900, ?3, ?4, 100 FROM scopes WHERE scope_id = ?2`)
    .bind(id, scope, `v2_/${scope}/${id}/value`, `v2_/${scope}/${id}/blob`)
    .run();
  await h.bucket.put(`v2_/${scope}/${id}/value`, 'value');
}

// The upload grace period passes: ended leases and dropped objects become due for Cron.
const passGracePeriod = (h: Harness) =>
  h.db.batch([
    h.db.prepare('UPDATE uploads SET lease_until = lease_until - 600'),
    h.db.prepare('UPDATE garbage SET delete_after = delete_after - 600'),
  ]);

test('operator setup validates before writes and preserves withdrawal on retries', async () => {
  let config = await readTemplate();
  const h = await harness();
  const commands: string[][] = [];
  const output: string[] = [];
  const lifecycle: unknown[] = [];
  const writes: string[] = [];
  let repositoryId = 123;
  let failDeploy = false;
  const io: OperatorIO = {
    async api(path, _method, body) {
      if (path.startsWith('/d1/database?')) return [{ name: 'cache', uuid: 'test-database' }];
      if (path.endsWith('/query')) {
        const { sql, params } = body as { sql: string; params: unknown[] };
        if (!sql.startsWith('SELECT')) writes.push(sql);
        return [
          await h.db
            .prepare(sql)
            .bind(...params)
            .all(),
        ];
      }
      if (path.endsWith('/domains/custom')) return { domains: [] };
      if (_method && _method !== 'GET') writes.push(path);
      return {};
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
      writes.push(args.join(' '));
      commands.push(args);
      if (failDeploy && args[0] === 'deploy') throw new Error('Deployment failed');
    },
    async readConfig() {
      return config;
    },
    async writeConfig(value) {
      writes.push('config');
      config = structuredClone(value);
    },
    async lifecycle(_bucket, rules) {
      writes.push('lifecycle');
      lifecycle.push(rules);
    },
    print(message) {
      output.push(message);
    },
  };
  try {
    const args = [
      'setup',
      '--name',
      'cache',
      '--namespace',
      'new',
      '--repo',
      'owner/repo',
      '--origin',
      'https://cache.example.com',
    ];
    const originalConfig = structuredClone(config);
    const originalScopes = await h.db.prepare('SELECT * FROM scopes ORDER BY scope_id').all();
    const originalDeployment = await h.db.prepare('SELECT * FROM deployment').first();
    await assert.rejects(
      runOperator([...args.slice(0, -1), 'https://wrong.example.com', '--byte-limit', '1'], io),
      /different public origin/,
    );
    repositoryId = 999;
    await assert.rejects(
      runOperator(
        args.map((arg) => (arg === 'new' ? 'test' : arg)),
        io,
      ),
      /different repository/,
    );
    repositoryId = 123;
    assert.deepEqual(writes, []);
    assert.deepEqual(config, originalConfig);
    assert.deepEqual(
      (await h.db.prepare('SELECT * FROM scopes ORDER BY scope_id').all()).results,
      originalScopes.results,
    );
    assert.deepEqual(await h.db.prepare('SELECT * FROM deployment').first(), originalDeployment);
    await runOperator(args, io);
    await runOperator(['policy', '--namespace', 'new', '--enabled', 'off', '--writes', 'off'], io);
    await runOperator(args, io);
    const row = await h.db.prepare("SELECT * FROM scopes WHERE scope_id = 'new'").first();
    assert.equal(row!.enabled, 0);
    assert.equal(row!.writes_enabled, 0);
    assert.equal(row!.pull_requests, 0);
    assert.equal(row!.policy_version, 2);
    await assert.rejects(
      runOperator(['policy', '--namespace', 'new', '--pull-requests', 'yes'], io),
      /on or off/,
    );
    await runOperator(['policy', '--namespace', 'new', '--pull-requests', 'on'], io);
    const opted = await h.db.prepare("SELECT * FROM scopes WHERE scope_id = 'new'").first();
    assert.equal(opted!.pull_requests, 1);
    assert.equal(opted!.policy_version, 3);
    assert.equal(opted!.entries_per_key, 8);
    for (const value of ['0', '17', 'many'])
      await assert.rejects(
        runOperator(['policy', '--namespace', 'new', '--entries-per-key', value], io),
      );
    await runOperator(['policy', '--namespace', 'new', '--entries-per-key', '16'], io);
    const deeper = await h.db.prepare("SELECT * FROM scopes WHERE scope_id = 'new'").first();
    assert.equal(deeper!.entries_per_key, 16);
    // Retention counts from an entry's last use. A longer one installs no lifecycle rule.
    await runOperator(['policy', '--namespace', 'new', '--retention-days', '30'], io);
    const longer = await h.db.prepare("SELECT * FROM scopes WHERE scope_id = 'new'").first();
    assert.equal(longer!.retention_seconds, 30 * 86400);
    assert.equal(config.workers_dev, false);
    assert.equal(config.preview_urls, false);
    assert.deepEqual(config.routes, [{ pattern: 'cache.example.com', custom_domain: true }]);
    assert.equal(
      JSON.parse(config.vars.NAMESPACES!).filter((name: string) => name === 'new').length,
      1,
    );
    assert.equal(
      commands.some((args) => args.includes('create')),
      false,
    );
    assert.equal(lifecycle.length, 2);
    assert.equal(output.at(-1), 'https://cache.example.com/projects/new');
    // Setup installs a lifecycle rule for every namespace of the deployment.
    const namespaces = (await h.db.prepare('SELECT scope_id FROM scopes').all()).results.map(
      (scope) => String(scope.scope_id),
    );
    assert.deepEqual([...namespaces].sort(), ['new', 'other', 'test']);
    assert.deepEqual(lifecycle.at(-1), lifecycleRules(namespaces));
    await assert.rejects(runOperator(['teardown'], io), /confirm/);
    await assert.rejects(runOperator(['purge', '--namespace', 'test'], io), /confirm/);
    failDeploy = true;
    const bind = ['bind', '--namespace', 'retry', '--repo', 'owner/repo'];
    await assert.rejects(runOperator(bind, io), /Deployment failed/);
    const attempts = commands.length;
    failDeploy = false;
    await runOperator(bind, io);
    assert.equal(commands.length, attempts + 1);
    assert.equal(commands.at(-1)![0], 'deploy');
    assert.ok(JSON.parse(config.vars.NAMESPACES!).includes('retry'));
    // A bound namespace refuses pull request uploads until its policy turns them on.
    const bound = await h.db
      .prepare("SELECT pull_requests FROM scopes WHERE scope_id = 'retry'")
      .first();
    assert.equal(bound!.pull_requests, 0);
  } finally {
    await h.close();
  }
});

test('operator upgrade applies migrations before deploying', async () => {
  const config = await readTemplate();
  const steps: string[] = [];
  let installed: unknown;
  const io: OperatorIO = {
    async api() {
      return [{ success: true, results: [{ scope_id: 'docs' }] }];
    },
    async github() {
      throw new Error('Unexpected GitHub request');
    },
    async readConfig() {
      return structuredClone(config);
    },
    async writeConfig() {
      steps.push('write');
    },
    async cf(args) {
      steps.push(args.join(' '));
    },
    async lifecycle(_bucket, rules) {
      steps.push('lifecycle');
      installed = rules;
    },
    print() {},
  };
  await runOperator(['upgrade'], io);
  assert.deepEqual(steps, [
    `d1 migrations apply ${config.d1_databases[0]!.database_id} --dir migrations`,
    'lifecycle',
    'deploy --mode operator --force',
  ]);
  // The rules delete the objects of the version that the migration replaced.
  assert.deepEqual(installed, lifecycleRules(['docs']));
});

test('lifecycle rules delete the objects of earlier versions and none of this version', async () => {
  const rules = lifecycleRules(['test', 'other']);
  assert.deepEqual(rules, {
    rules: [
      {
        id: 'remote-cache-multipart-uploads',
        enabled: true,
        conditions: { prefix: '' },
        abortMultipartUploadsTransition: { condition: { type: 'Age', maxAge: 86400 } },
      },
      {
        id: 'remote-cache-earlier-versions-test',
        enabled: true,
        conditions: { prefix: 'test/' },
        deleteObjectsTransition: { condition: { type: 'Age', maxAge: 86400 } },
      },
      {
        id: 'remote-cache-earlier-versions-other',
        enabled: true,
        conditions: { prefix: 'other/' },
        deleteObjectsTransition: { condition: { type: 'Age', maxAge: 86400 } },
      },
    ],
  });
  const deleted = (object: string) =>
    rules.rules.some(
      (rule) => 'deleteObjectsTransition' in rule && object.startsWith(rule.conditions.prefix),
    );
  // An earlier version kept a namespace's objects under the namespace's name.
  assert.ok(deleted('test/5f0c0a4e-6d0b-4c53-9a39-3f6f5b8e1c2d/value'));
  assert.ok(deleted('other/5f0c0a4e-6d0b-4c53-9a39-3f6f5b8e1c2d/blob'));
  const h = await harness();
  try {
    assert.equal((await h.store(bytes('key'), bytes('value'), bytes('archive'))).status, 200);
    const objects = (await h.bucket.list()).objects.map((object) => object.key);
    assert.equal(objects.length, 2);
    for (const object of objects) assert.ok(!deleted(object), object);
  } finally {
    await h.close();
  }
});

test('operator setup creates resources and initializes an empty database', async () => {
  const h = await harness({ initializeDatabase: false });
  let config = await readTemplate();
  let database = false;
  let bucket = false;
  let deployed = false;
  const io: OperatorIO = {
    async api(path, _method, body) {
      if (path.startsWith('/d1/database?'))
        return database ? [{ name: 'cache', uuid: 'test-database' }] : [];
      if (path.endsWith('/query')) {
        const { sql, params } = body as { sql: string; params: unknown[] };
        return [
          await h.db
            .prepare(sql)
            .bind(...params)
            .all(),
        ];
      }
      if (path === '/r2/buckets/cache' && !bucket) throw new ApiError(404);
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
    async readConfig() {
      return structuredClone(config);
    },
    async writeConfig(value) {
      config = structuredClone(value);
    },
    async cf(args) {
      if (args[0] === 'd1' && args[1] === 'create') database = true;
      if (args[0] === 'r2' && args[2] === 'create') bucket = true;
      if (args[1] === 'migrations') await h.migrate();
      if (args[0] === 'deploy') deployed = true;
    },
    async lifecycle() {},
    print() {},
  };
  try {
    await runOperator(
      [
        'setup',
        '--name',
        'cache',
        '--namespace',
        'test',
        '--repo',
        'owner/repo',
        '--origin',
        'https://cache.example.com',
        '--pull-requests',
        'on',
        '--entries-per-key',
        '4',
      ],
      io,
    );
    assert.ok(database && bucket && deployed);
    assert.equal(config.vars['GC_BATCH_SIZE'], '16');
    // The profile sets the cleanup batch alone.
    assert.ok(!('FETCH_ENTRY_LIMIT' in config.vars));
    assert.deepEqual(JSON.parse(config.vars['NAMESPACES']!), ['test']);
    const scope = await h.db
      .prepare(
        "SELECT endpoint, pull_requests, entries_per_key FROM scopes WHERE scope_id = 'test'",
      )
      .first();
    assert.equal(scope!.endpoint, 'https://cache.example.com/projects/test');
    assert.equal(scope!.pull_requests, 1);
    assert.equal(scope!.entries_per_key, 4);
  } finally {
    await h.close();
  }
});

test('teardown resumes after partial resource deletion', async () => {
  const config = await readTemplate();
  let database = true,
    bucket = true,
    failDatabase = true,
    failWorker = true;
  const deleted: string[] = [];
  const io: OperatorIO = {
    async api(path) {
      if (path.endsWith('/query')) return [{ success: true, results: [{ count: 0 }] }];
      if ((path.startsWith('/d1/') && !database) || (path.startsWith('/r2/') && !bucket))
        throw new ApiError(404);
      return {};
    },
    async github() {
      throw new Error('Unexpected GitHub request');
    },
    async readConfig() {
      return config;
    },
    async writeConfig() {
      throw new Error('Unexpected config write');
    },
    async lifecycle() {
      throw new Error('Unexpected lifecycle write');
    },
    print() {},
    async cf(args) {
      if (args[0] === 'r2') {
        bucket = false;
        deleted.push('bucket');
      } else if (args[0] === 'd1') {
        if (failDatabase) {
          failDatabase = false;
          throw new Error('D1 deletion failed');
        }
        database = false;
        deleted.push('database');
      } else {
        if (failWorker) {
          failWorker = false;
          throw new Error('Worker deletion failed');
        }
        deleted.push('worker');
      }
    },
  };
  const args = ['teardown', '--confirm', config.name];
  await assert.rejects(runOperator(args, io), /D1 deletion failed/);
  await assert.rejects(runOperator(args, io), /Worker deletion failed/);
  await runOperator(args, io);
  assert.deepEqual(deleted, ['bucket', 'database', 'worker']);
});

test('purge withdraws one namespace, and Cron removes its entries, blobs and uploads', async () => {
  const h = await harness();
  const { io, printed } = await deployedOperator(h);
  const rows = async (table: string, scope: string) =>
    (await h.db
      .prepare(`SELECT count(*) AS n FROM ${table} WHERE scope_id = ?`)
      .bind(scope)
      .first())!.n;
  const objects = async (scope: string) =>
    (await h.bucket.list({ prefix: `v2_/${scope}/` })).objects.length;
  try {
    const other = {
      scope: 'other',
      token: await h.token({ aud: 'https://cache.example.com/projects/other' }),
    };
    assert.equal((await h.store(bytes('key'), bytes('value'), bytes('archive'))).status, 200);
    assert.equal(
      (await h.store(bytes('key'), bytes('value'), bytes('archive'), other)).status,
      200,
    );
    await uploadInFlight(h, 'test', 'purged');
    await uploadInFlight(h, 'other', 'running');
    await assert.rejects(
      runOperator(['purge', '--namespace', 'test', '--confirm', 'other'], io),
      /confirm/,
    );
    await runOperator(['purge', '--namespace', 'test', '--confirm', 'test'], io);
    assert.deepEqual(printed, [
      'Namespace withdrawn. Cron will remove its data after the upload grace period.',
    ]);

    // The namespace serves nothing from now on. Its entries are expired and its upload's lease
    // has ended. The other namespace keeps its policy, its entry and its upload.
    assert.equal((await h.fetch(bytes('key'))).status, 404);
    assert.deepEqual(
      (
        await h.db
          .prepare(
            'SELECT scope_id, enabled, writes_enabled, policy_version FROM scopes ORDER BY scope_id',
          )
          .all()
      ).results,
      [
        { scope_id: 'other', enabled: 1, writes_enabled: 1, policy_version: 1 },
        { scope_id: 'test', enabled: 0, writes_enabled: 0, policy_version: 2 },
      ],
    );
    assert.deepEqual(
      (
        await h.db
          .prepare('SELECT scope_id, used_at > 0 AS live FROM entries ORDER BY scope_id')
          .all()
      ).results,
      [
        { scope_id: 'other', live: 1 },
        { scope_id: 'test', live: 0 },
      ],
    );
    assert.deepEqual(
      (
        await h.db
          .prepare(
            'SELECT upload_id, lease_until > unixepoch() AS leased FROM uploads ORDER BY upload_id',
          )
          .all()
      ).results,
      [
        { upload_id: 'purged', leased: 0 },
        { upload_id: 'running', leased: 1 },
      ],
    );

    // Cron drops the entries and their blob at once. The upload and the three objects, the
    // entry's value and blob and the upload's value, wait out the grace period.
    await h.cron();
    assert.deepEqual(
      [await rows('entries', 'test'), await rows('blobs', 'test'), await rows('uploads', 'test')],
      [0, 0, 1],
    );
    assert.equal(await objects('test'), 3);
    await passGracePeriod(h);
    await h.cron();
    assert.equal(await rows('uploads', 'test'), 0);
    assert.equal(await objects('test'), 0);
    assert.equal((await h.db.prepare('SELECT count(*) AS n FROM garbage').first())!.n, 0);
    assert.deepEqual(
      await h.db
        .prepare("SELECT charged_bytes, entry_count FROM scopes WHERE scope_id = 'test'")
        .first(),
      { charged_bytes: 0, entry_count: 0 },
    );

    assert.deepEqual(
      [
        await rows('entries', 'other'),
        await rows('blobs', 'other'),
        await rows('uploads', 'other'),
      ],
      [1, 1, 1],
    );
    assert.equal(await objects('other'), 3);
    assert.equal((await h.fetch(bytes('key'), 'other')).status, 200);
  } finally {
    await h.close();
  }
});

test('teardown withdraws every namespace and keeps the bucket until Cron removed the data', async () => {
  const h = await harness();
  const { config, io, commands } = await deployedOperator(h);
  const args = ['teardown', '--confirm', config.name];
  const remaining = () =>
    h.db
      .prepare(`SELECT (SELECT count(*) FROM entries) AS entries, (SELECT count(*) FROM uploads) AS uploads,
      (SELECT count(*) FROM garbage) AS garbage`)
      .first();
  try {
    const other = {
      scope: 'other',
      token: await h.token({ aud: 'https://cache.example.com/projects/other' }),
    };
    assert.equal((await h.store(bytes('key'), bytes('value'), bytes('archive'))).status, 200);
    assert.equal(
      (await h.store(bytes('key'), bytes('value'), bytes('archive'), other)).status,
      200,
    );
    await uploadInFlight(h, 'other', 'running');

    // The first run withdraws the data of every namespace and deletes no resource.
    await assert.rejects(runOperator(args, io), /entries, uploads and garbage reach zero/);
    assert.deepEqual(commands, []);
    assert.deepEqual(await h.db.prepare('SELECT enabled, writes_enabled FROM deployment').first(), {
      enabled: 0,
      writes_enabled: 0,
    });
    assert.equal((await h.fetch(bytes('key'))).status, 404);
    assert.equal((await h.fetch(bytes('key'), 'other')).status, 404);
    assert.equal(
      (await h.db.prepare('SELECT count(*) AS n FROM entries WHERE used_at > 0').first())!.n,
      0,
    );
    assert.equal(
      (await h.db
        .prepare('SELECT count(*) AS n FROM uploads WHERE lease_until > unixepoch()')
        .first())!.n,
      0,
    );

    // Cron drops the entries. Their objects wait out the grace period, and so does the upload.
    await h.cron();
    assert.deepEqual(await remaining(), { entries: 0, uploads: 1, garbage: 4 });
    await assert.rejects(runOperator(args, io), /reach zero/);
    // Objects that Cron has yet to delete keep the bucket, with no entry or upload left.
    await h.db.prepare('UPDATE uploads SET lease_until = lease_until - 600').run();
    await h.cron();
    assert.deepEqual(await remaining(), { entries: 0, uploads: 0, garbage: 4 });
    await assert.rejects(runOperator(args, io), /reach zero/);
    assert.deepEqual(commands, []);

    await passGracePeriod(h);
    await h.cron();
    assert.deepEqual(await remaining(), { entries: 0, uploads: 0, garbage: 0 });
    assert.equal((await h.bucket.list()).objects.length, 0);
    await runOperator(args, io);
    assert.deepEqual(commands, ['r2 buckets', 'd1 delete', 'workers delete']);
  } finally {
    await h.close();
  }
});

test('status reports the policies and what the cache tables hold', async () => {
  const h = await harness();
  let databaseBytes = 123;
  const { io, printed } = await deployedOperator(h, () => ({ file_size: databaseBytes }));
  try {
    // Three entries of one key, the last two with one blob name: the second bytes for the name
    // replace the first, whose object waits for Cron.
    const other = {
      scope: 'other',
      token: await h.token({ aud: 'https://cache.example.com/projects/other' }),
    };
    assert.equal((await h.store(bytes('key'), bytes('aa'))).status, 200);
    assert.equal(
      (await h.store(bytes('key'), bytes('bbb'), bytes('first'), { blobName: 'archive' })).status,
      200,
    );
    assert.equal(
      (await h.store(bytes('key'), bytes('cccc'), bytes('second!'), { blobName: 'archive' }))
        .status,
      200,
    );
    assert.equal((await h.store(bytes('key'), bytes('d'), undefined, other)).status, 200);
    await uploadInFlight(h, 'test', 'running');
    await runOperator(['deployment', '--writes', 'off', '--entry-limit', '5000'], io);

    await runOperator(['status'], io);
    const report = JSON.parse(printed[0]!);
    // The deployment row holds switches and limits, and no counters.
    assert.deepEqual(report.deployment, [
      { id: 1, enabled: 1, writes_enabled: 0, byte_limit: 8000000000, entry_limit: 5000 },
    ]);
    assert.deepEqual(report.scopes, (await h.db.prepare('SELECT * FROM scopes').all()).results);
    assert.deepEqual(
      Object.fromEntries(
        report.scopes.map((scope: Record<string, unknown>) => [
          scope['scope_id'],
          [scope['charged_bytes'], scope['entry_count']],
        ]),
      ),
      { test: [2 + 3 + 4 + 7 + 100, 1], other: [1, 1] },
    );
    // The deployment's usage is the sum over its namespaces.
    assert.deepEqual(report.usage, {
      entries: 4,
      blobs: 1,
      uploads: 1,
      garbage: 1,
      charged_bytes: 117,
      entry_count: 2,
    });
    assert.equal(report.database_bytes, 123);
    assert.equal(report.warning, undefined);

    databaseBytes = 400000000;
    await runOperator(['status'], io);
    assert.equal(JSON.parse(printed[1]!).warning, 'D1 storage is at or above 400 MB');
  } finally {
    await h.close();
  }
});

test('operator rejects private repositories and injection-shaped names', async () => {
  const io = {
    github: async () => ({ id: 123, owner: { id: 456 }, private: true, visibility: 'private' }),
  };
  await assert.rejects(resolveRepository(io, 'owner/repo'), /public/);
  await assert.rejects(
    resolveRepository(io, "owner/repo'; DROP TABLE scopes;"),
    /owner\/repository/,
  );
});
