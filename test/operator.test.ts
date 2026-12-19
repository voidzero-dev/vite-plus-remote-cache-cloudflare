import assert from 'node:assert/strict';
import { test, vi } from 'vite-plus/test';
import {
  runOperator,
  operatorIO,
  resolveRepository,
  lifecycleRules,
  readTemplate,
  ApiError,
  type OperatorIO,
} from '../scripts/operator.ts';
import { harness } from './helpers.ts';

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
        default_branch: 'main',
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
    assert.deepEqual(lifecycleRules(30), {
      rules: [
        {
          id: 'remote-cache-generations',
          enabled: true,
          conditions: { prefix: '' },
          deleteObjectsTransition: { condition: { type: 'Age', maxAge: 32 * 86400 } },
          abortMultipartUploadsTransition: { condition: { type: 'Age', maxAge: 86400 } },
        },
      ],
    });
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
  } finally {
    await h.close();
  }
});

test('operator upgrade applies migrations before deploying', async () => {
  const config = await readTemplate();
  const steps: string[] = [];
  const io: OperatorIO = {
    async api() {
      return [{ success: true, results: [{ retention: 604800 }] }];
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
    async lifecycle() {
      steps.push('lifecycle');
    },
    print() {},
  };
  await runOperator(['upgrade'], io);
  assert.deepEqual(steps, [
    `d1 migrations apply ${config.d1_databases[0]!.database_id} --dir migrations`,
    'lifecycle',
    'deploy --mode operator --force',
  ]);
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
        default_branch: 'main',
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

const publicRepository = {
  id: 123,
  full_name: 'owner/repo',
  owner: { id: 456 },
  private: false,
  visibility: 'public',
  default_branch: 'main',
};

test('a failed API request names the service, the request and the response', async () => {
  const failure = (call: Promise<unknown>) =>
    call.then(
      () => assert.fail('Expected the request to fail'),
      (error: unknown) => error,
    );
  const unexpected = async () => {
    throw new Error('Unexpected operator call');
  };
  let status = 403;
  let body: string | null = '{"message":"API rate limit exceeded"}';
  vi.stubGlobal('fetch', async () => new Response(body, { status }));
  vi.stubEnv('CLOUDFLARE_ACCOUNT_ID', 'a'.repeat(32));
  vi.stubEnv('CLOUDFLARE_API_TOKEN', 'test-token');
  try {
    // GitHub answers 403 to an unauthenticated client that exceeds its rate limit.
    const limited = 'GitHub API failed (HTTP 403)\n{"message":"API rate limit exceeded"}';
    const github = await failure(operatorIO.github('owner/repo'));
    assert.ok(github instanceof Error);
    assert.equal(github.message, limited);
    // Setup looks the repository up first, so the same message reaches the deployment log.
    await assert.rejects(
      runOperator(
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
        ],
        {
          api: unexpected,
          github: (repository) => operatorIO.github(repository),
          cf: unexpected,
          readConfig: unexpected,
          writeConfig: unexpected,
          lifecycle: unexpected,
          print() {},
        },
      ),
      { message: limited },
    );
    // A missing repository is not a missing Cloudflare resource, which the operator creates.
    status = 404;
    body = null;
    const missing = await failure(operatorIO.github('owner/repo'));
    assert.ok(missing instanceof Error && !(missing instanceof ApiError));
    assert.equal(missing.message, 'GitHub API failed (HTTP 404)');
    const cloudflare = await failure(operatorIO.api('/r2/buckets/missing'));
    assert.ok(cloudflare instanceof ApiError);
    assert.equal(cloudflare.status, 404);
    assert.equal(cloudflare.message, 'Cloudflare API failed (HTTP 404): GET /r2/buckets/missing');
    // The response says why. CI logs are public: the message leaves out the account and
    // resource IDs, in the request and in the response.
    status = 400;
    body =
      '{"success":false,"errors":[{"code":7500,"message":"table scopes has no column named branch"}],' +
      '"database":"12345678-1234-1234-1234-123456789abc"}\n';
    const query = await failure(
      operatorIO.api('/d1/database/12345678-1234-1234-1234-123456789abc/query', 'POST', {
        sql: 'SELECT 1',
        params: [],
      }),
    );
    assert.ok(query instanceof ApiError);
    assert.equal(
      query.message,
      'Cloudflare API failed (HTTP 400): POST /d1/database/<id>/query\n' +
        '{"success":false,"errors":[{"code":7500,"message":"table scopes has no column named branch"}],' +
        '"database":"<id>"}',
    );
    // A long response, such as an HTML error page, is cut short.
    body = 'x'.repeat(5000);
    const long = await failure(operatorIO.api('/workers/subdomain'));
    assert.ok(long instanceof ApiError);
    assert.equal(
      long.message,
      `Cloudflare API failed (HTTP 400): GET /workers/subdomain\n${'x'.repeat(2000)}…`,
    );
    assert.equal(new ApiError(404).message, 'Cloudflare API failed (HTTP 404)');
  } finally {
    vi.unstubAllGlobals();
    vi.unstubAllEnvs();
  }
});

test('the GitHub lookup sends GITHUB_TOKEN only when the environment sets one', async () => {
  const sent: (string | null)[] = [];
  vi.stubGlobal('fetch', async (input: RequestInfo | URL, init?: RequestInit) => {
    const request = new Request(input, init);
    assert.equal(request.url, 'https://api.github.com/repos/owner/repo');
    sent.push(request.headers.get('Authorization'));
    return Response.json(publicRepository);
  });
  try {
    for (const token of ['test-token', '', undefined]) {
      vi.stubEnv('GITHUB_TOKEN', token);
      assert.deepEqual(await operatorIO.github('owner/repo'), publicRepository);
    }
    assert.deepEqual(sent, ['Bearer test-token', null, null]);
  } finally {
    vi.unstubAllGlobals();
    vi.unstubAllEnvs();
  }
});
