import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { mkdir, mkdtemp, readdir, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath, URL } from 'node:url';
import { promisify } from 'node:util';
import { runInNewContext } from 'node:vm';
import { test, vi } from 'vite-plus/test';
import { cloudflareAdmin, settingsFrom, stagingTarget } from '../scripts/ci.ts';
import { deployTarget, runContext, type Target } from '../scripts/ci/deploy.ts';
import { removeDeployment, type Objects } from '../scripts/ci/remove.ts';
import { parseRepositories, production, productionTarget } from '../scripts/ci/production.ts';
import { seed, type Admin } from '../scripts/e2e/fixtures.ts';
import { readTemplate, type Config, type OperatorIO } from '../scripts/operator.ts';
import { harness, policies, reaching, versionOne } from './helpers.ts';

const sha = 'a'.repeat(40);
const deployment = `${sha}-42-1`;
const database = '12345678-1234-1234-1234-123456789abc';
const dispatch = {
  repository: production.source,
  event: 'workflow_dispatch',
  ref: 'refs/heads/main',
  sha,
};

test('CI run context identifies the source commit and workflow attempt', () => {
  const env = {
    GITHUB_REPOSITORY: 'owner/repo',
    GITHUB_REPOSITORY_ID: '123',
    GITHUB_SHA: sha,
    GITHUB_RUN_ID: '42',
    GITHUB_RUN_ATTEMPT: '1',
    GITHUB_EVENT_NAME: 'workflow_dispatch',
    GITHUB_REF: 'refs/heads/main',
  };
  assert.deepEqual(runContext(env), {
    repository: 'owner/repo',
    repositoryId: '123',
    sha,
    deployment,
    event: 'workflow_dispatch',
    ref: 'refs/heads/main',
  });
  const head = 'b'.repeat(40);
  assert.equal(runContext({ ...env, REMOTE_CACHE_SOURCE_SHA: head }).sha, head);
  for (const override of [
    { GITHUB_REPOSITORY: 'owner' },
    { GITHUB_REPOSITORY_ID: '0' },
    { GITHUB_SHA: 'abc' },
    { GITHUB_RUN_ATTEMPT: '' },
  ])
    assert.throws(() => runContext({ ...env, ...override }));
});

test('CI deployments set up every namespace before one Worker deployment and preserve withdrawals', async () => {
  const h = await harness({
    initializeDatabase: false,
    namespaces: ['one', 'two'],
    deploymentId: deployment,
  });
  const repositories: Record<string, number> = { 'acme/one': 1, 'acme/two': 2 };
  let lookups = 0;
  let config: Config | undefined;
  let migrated = false;
  const log: string[] = [];
  const waits: number[] = [];
  const io: OperatorIO = {
    async api(path, method, body) {
      if (path === '/workers/subdomain') return { subdomain: 'team' };
      if (path === '/d1/database?name=prod-cache&per_page=100')
        return [{ name: 'prod-cache', uuid: database }];
      if (path === `/d1/database/${database}/query`) {
        const { sql, params } = body as { sql: string; params: (string | number | null)[] };
        return [
          await h.db
            .prepare(sql)
            .bind(...params)
            .all(),
        ];
      }
      if (path === '/r2/buckets/prod-cache') return { storage_class: 'Standard' };
      if (path === '/r2/buckets/prod-cache/domains/custom') return { domains: [] };
      if (path === '/r2/buckets/prod-cache/domains/managed')
        return method === 'PUT' ? {} : { enabled: false };
      throw new Error(`Unexpected API request: ${path}`);
    },
    async github(repository) {
      lookups++;
      return {
        id: repositories[repository],
        full_name: repository,
        owner: { id: 456 },
        private: false,
        visibility: 'public',
      };
    },
    async cf(args) {
      log.push(args.slice(0, 2).join(' '));
      if (args[1] === 'migrations' && !migrated) {
        await h.migrate();
        migrated = true;
      }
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
  const target: Target = {
    name: 'prod-cache',
    profile: 'free',
    bindings: { one: 'acme/one', two: 'acme/two' },
    async prepare() {
      log.push('prepare');
    },
  };
  const run = (overrides: Partial<Target> = {}) =>
    deployTarget({ ...target, ...overrides }, { deployment }, io, request, async (ms) => {
      waits.push(ms);
    });
  const deploys = () => log.filter((entry) => entry === 'prepare' || entry.startsWith('deploy'));
  try {
    const result = await run();
    assert.deepEqual(deploys(), ['prepare', 'deploy --mode']);
    assert.deepEqual(waits, []);
    assert.equal(config!.vars['DEPLOYMENT_ID'], deployment);
    assert.deepEqual(JSON.parse(config!.vars['NAMESPACES']!).sort(), ['one', 'two']);
    assert.deepEqual(result.endpoints, [
      {
        namespace: 'one',
        endpoint: 'https://prod-cache.team.workers.dev/projects/one',
        enabled: true,
      },
      {
        namespace: 'two',
        endpoint: 'https://prod-cache.team.workers.dev/projects/two',
        enabled: true,
      },
    ]);
    const scopes = await h.db
      .prepare('SELECT scope_id, repository_id FROM scopes ORDER BY scope_id')
      .all();
    assert.deepEqual(scopes.results, [
      { scope_id: 'one', repository_id: '1' },
      { scope_id: 'two', repository_id: '2' },
    ]);

    // The setup of every namespace writes the template's limit on anonymous reads, under the
    // namespace of the deployment's name. A target's setup arguments give another limit, or none.
    const namespace = config!.ratelimits![0]!.namespace_id;
    const limit = (keys: number) => [
      { name: 'READS', namespace_id: namespace, simple: { limit: keys, period: 60 } },
    ];
    assert.match(namespace, /^[1-9][0-9]*$/);
    assert.deepEqual(config!.ratelimits, limit(6000));
    assert.equal(config!.vars['CACHE_ANONYMOUS_READS'], '6000');
    assert.deepEqual(
      (await run({ setupArgs: ['--anonymous-reads', '300'] })).config.ratelimits,
      limit(300),
    );
    assert.equal(config!.vars['CACHE_ANONYMOUS_READS'], '300');
    const unlimited = await run({ setupArgs: ['--anonymous-reads', 'off'] });
    assert.ok(!('ratelimits' in unlimited.config));
    assert.equal(config!.vars['CACHE_ANONYMOUS_READS'], 'off');
    log.length = 0;
    await assert.rejects(run({ setupArgs: ['--anonymous-reads', '0'] }), /Use off or a number/);
    assert.deepEqual([...log], []);

    // A new runner has no wrangler.operator.json, and redeployment must not re-enable a namespace.
    await h.db.prepare("UPDATE scopes SET enabled = 0 WHERE scope_id = 'two'").run();
    config = undefined;
    log.length = 0;
    const retry = await run();
    assert.deepEqual(deploys(), ['prepare', 'deploy --mode']);
    assert.equal(retry.endpoints[1]!.enabled, false);

    // What refuses one of the namespaces stops the run before the first setup migrates the
    // database: a namespace that belongs to another repository, and a repository that GitHub
    // doesn't know.
    log.length = 0;
    repositories['acme/two'] = 3;
    await assert.rejects(run(), /different repository/);
    delete repositories['acme/two'];
    await assert.rejects(run(), /Invalid GitHub IDs/);
    assert.deepEqual([...log], []);

    log.length = 0;
    await assert.rejects(run({ subdomain: 'other' }), /Workers subdomain/);
    assert.deepEqual([...log], []);

    // `verify` runs once, after the lookups and before setup changes anything. Past that moment the
    // run finishes: a run that stops after a migration leaves the earlier Worker on the new schema.
    repositories['acme/two'] = 2;
    log.length = 0;
    lookups = 0;
    await run({
      async verify() {
        log.push(`verify after ${lookups} lookups`);
      },
    });
    assert.equal(log[0], 'verify after 2 lookups');
    assert.equal(log.filter((entry) => entry.startsWith('verify')).length, 1);
    // Setup got the answers of those lookups.
    assert.equal(lookups, 2);

    // A stale run stops before setup changes anything.
    log.length = 0;
    await assert.rejects(
      run({
        async verify() {
          throw new Error('stale run');
        },
      }),
      /stale run/,
    );
    assert.deepEqual(log, []);
  } finally {
    await h.close();
  }
});

test('a production deployment moves version 1 to this version and keeps its policies', async () => {
  const h = await harness({
    initializeDatabase: false,
    namespaces: ['one', 'two', 'three'],
    deploymentId: deployment,
  });
  let config: Config | undefined;
  let deployed: Config | undefined;
  const steps: string[] = [];
  const io: OperatorIO = {
    async api(path, _method, body) {
      if (path === '/workers/subdomain') return { subdomain: 'team' };
      if (path.startsWith('/d1/database?')) return [{ name: production.name, uuid: database }];
      if (!path.endsWith('/query')) return { domains: [], enabled: false };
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
        id: { 'acme/one': 1, 'acme/two': 2 }[repository],
        full_name: repository,
        owner: { id: 456 },
        private: false,
        visibility: 'public',
      };
    },
    async cf(args) {
      steps.push(args.slice(0, 2).join(' '));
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
    await versionOne(h, `https://${production.name}.team.workers.dev`);
    const before = await policies(h);
    // The list agrees with the policies: `three` was withdrawn, so it is not listed.
    const list = '{ "one": { "repository": "acme/one", "pullRequests": true }, "two": "acme/two" }';
    const { endpoints } = await deployTarget(
      productionTarget(dispatch, production, list, async () => sha),
      { deployment },
      io,
      reaching(h),
      async () => {},
    );
    assert.deepEqual(steps, ['d1 migrations', 'd1 migrations', 'deploy --mode']);
    assert.deepEqual(
      endpoints.map(({ namespace, enabled }) => [namespace, enabled]),
      [
        ['one', true],
        ['two', true],
      ],
    );
    assert.deepEqual(await policies(h), before);
    assert.deepEqual((await h.db.prepare('PRAGMA foreign_key_check').all()).results, []);
    assert.equal(deployed!.ratelimits![0]!.name, 'READS');
    assert.deepEqual(deployed!.ratelimits![0]!.simple, { limit: 6000, period: 60 });
    assert.deepEqual(JSON.parse(deployed!.vars['NAMESPACES']!).sort(), ['one', 'three', 'two']);
  } finally {
    await h.close();
  }
});

test('a production deployment turns a new namespace on only after it read that main still points to its commit', async () => {
  const other = 'b'.repeat(40);
  for (const [last, enabled] of [
    [async () => sha, 1],
    [async () => other, 0],
    [
      async () => {
        throw new Error('GitHub is unreachable');
      },
      0,
    ],
  ] as const) {
    const h = await harness({ namespaces: ['test', 'other', 'added'], deploymentId: deployment });
    let config: Config | undefined;
    const switches = async () =>
      (
        await h.db
          .prepare('SELECT scope_id, enabled, writes_enabled FROM scopes ORDER BY scope_id')
          .all()
      ).results;
    // The new namespace's switches when the run reads main the second time.
    let created: unknown;
    let reads = 0;
    const io: OperatorIO = {
      async api(path, _method, body) {
        if (path === '/workers/subdomain') return { subdomain: 'team' };
        if (path.startsWith('/d1/database?')) return [{ name: production.name, uuid: database }];
        if (!path.endsWith('/query')) return { domains: [], enabled: false };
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
          id: 123,
          full_name: repository,
          owner: { id: 456 },
          private: false,
          visibility: 'public',
        };
      },
      async cf() {},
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
      const origin = `https://${production.name}.team.workers.dev`;
      await h.db
        .prepare("UPDATE scopes SET endpoint = ? || '/projects/' || scope_id")
        .bind(origin)
        .run();
      const { endpoints } = await deployTarget(
        productionTarget(
          dispatch,
          production,
          '{ "test": "owner/repo", "other": "owner/repo", "added": "owner/repo" }',
          async () => {
            if (++reads === 1) return sha;
            created = (await switches()).find((row) => row['scope_id'] === 'added');
            return last();
          },
        ),
        { deployment },
        io,
        reaching(h),
        async () => {},
      );
      assert.deepEqual(created, { scope_id: 'added', enabled: 0, writes_enabled: 0 });
      assert.deepEqual(await switches(), [
        { scope_id: 'added', enabled, writes_enabled: enabled },
        { scope_id: 'other', enabled: 1, writes_enabled: 1 },
        { scope_id: 'test', enabled: 1, writes_enabled: 1 },
      ]);
      assert.equal(
        endpoints.find((endpoint) => endpoint.namespace === 'added')!.enabled,
        enabled === 1,
      );
    } finally {
      await h.close();
    }
  }
});

test('a new namespace of a production deployment that stopped, or that main moved past, stays off until the next one turns it on', async () => {
  const h = await harness({ namespaces: ['test', 'added'], deploymentId: deployment });
  let config: Config | undefined;
  let stop = false;
  const printed: string[] = [];
  const io: OperatorIO = {
    async api(path, _method, body) {
      if (path === '/workers/subdomain') return { subdomain: 'team' };
      if (path.startsWith('/d1/database?')) return [{ name: production.name, uuid: database }];
      if (!path.endsWith('/query')) return { domains: [], enabled: false };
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
        id: 123,
        full_name: repository,
        owner: { id: 456 },
        private: false,
        visibility: 'public',
      };
    },
    async cf() {},
    async readConfig() {
      return structuredClone(config!);
    },
    async writeConfig(value) {
      config = structuredClone(value);
    },
    // Setup writes the rules right after it created the namespace.
    async lifecycle(_bucket, rules) {
      if (stop && JSON.stringify(rules).includes('v2_/added/')) throw new Error('Injected');
    },
    print: (message) => printed.push(message),
  };
  const added = async () =>
    h.db
      .prepare("SELECT enabled, writes_enabled, pull_requests FROM scopes WHERE scope_id = 'added'")
      .first();
  const run = async (heads: string[]) => {
    printed.length = 0;
    return deployTarget(
      productionTarget(
        dispatch,
        production,
        '{ "test": "owner/repo", "added": { "repository": "owner/repo", "pullRequests": true } }',
        async () => heads.shift()!,
      ),
      { deployment },
      io,
      reaching(h),
      async () => {},
    );
  };
  const off = { enabled: 0, writes_enabled: 0, pull_requests: 0 };
  try {
    await h.db
      .prepare("UPDATE scopes SET endpoint = ? || '/projects/' || scope_id")
      .bind(`https://${production.name}.team.workers.dev`)
      .run();
    // The run stops before `prepare`.
    stop = true;
    await assert.rejects(run([sha]), /Injected/);
    assert.deepEqual(await added(), off);
    // Main moves after `verify`. The run finishes, and says what it left off.
    stop = false;
    await run([sha, 'b'.repeat(40)]);
    assert.deepEqual(await added(), off);
    assert.match(printed.join('\n'), /a new namespace stays off: run the workflow again/);
    // Neither run left anything that keeps the next one from turning the namespace on.
    await run([sha, sha]);
    assert.deepEqual(await added(), { enabled: 1, writes_enabled: 1, pull_requests: 1 });
    // A repeated setup has nothing to say about the switches of a namespace that exists.
    assert.doesNotMatch(printed.join('\n'), /keeps its policy|stays off/);
  } finally {
    await h.close();
  }
});

test('production deploys only manual default-branch runs from this repository', () => {
  const context = dispatch;
  // Also validates the committed repository list.
  const target = productionTarget(context);
  assert.equal(target.name, production.name);
  assert.equal(target.profile, production.profile);
  assert.ok(Object.keys(target.bindings).length > 0);
  assert.throws(() => productionTarget({ ...context, event: 'push' }), /manually/);
  assert.throws(() => productionTarget({ ...context, ref: 'refs/heads/feature' }), /main/);
  assert.throws(() => productionTarget({ ...context, repository: 'someone/copy' }), /voidzero-dev/);
  for (const name of ['vp-cache-ci', 'vp-cache-ci-staging'])
    assert.throws(() => productionTarget(context, { ...production, name }), /staging/);
});

test('production deploys only the commit main points to when it checks', async () => {
  const heads = [sha, 'b'.repeat(40)];
  const target = productionTarget(dispatch, production, '{ "test": "owner/repo" }', async () =>
    heads.shift()!,
  );
  await target.verify!();
  // A revert is the way back only while no migration changed the schema.
  await assert.rejects(
    target.verify!(),
    /refs\/heads\/main is at b{40}.*revert.*migration.*0004.*docs\/e2e-plan\.md/,
  );
});

test('production repository lists map namespaces to public owner/repo names', () => {
  assert.deepEqual(
    parseRepositories(
      '// comment\n{ "one": "acme/one", "two-x": "Acme/two.js", ' +
        '"three": { "repository": "acme/three", "pullRequests": true }, ' +
        '"four": { "repository": "acme/four", "pullRequests": false }, "five": { "repository": "acme/five" }, }',
    ),
    {
      one: { repository: 'acme/one', pullRequests: false },
      'two-x': { repository: 'Acme/two.js', pullRequests: false },
      three: { repository: 'acme/three', pullRequests: true },
      four: { repository: 'acme/four', pullRequests: false },
      five: { repository: 'acme/five', pullRequests: false },
    },
  );
  for (const text of [
    '',
    '{}',
    '["acme/one"]',
    '{ "One": "acme/one" }',
    '{ "-one": "acme/one" }',
    '{ "one": "https://github.com/acme/one" }',
    '{ "one": 1 }',
    '{ "one": null }',
    '{ "one": ["acme/one"] }',
    '{ "one": {} }',
    '{ "one": { "repository": "https://github.com/acme/one" } }',
    '{ "one": { "repository": "acme/one", "pullRequests": "true" } }',
    '{ "one": { "repository": "acme/one", "pullRequest": true } }',
    '{ "one": "acme/one" ',
  ])
    assert.throws(() => parseRepositories(text), /production repositor/i);
});

// The production prepare step against the harness database, with every other operator call refused.
// `head` is the commit that main points to then: the run's own unless given.
async function productionDatabase() {
  const h = await harness();
  const config = await readTemplate();
  config.d1_databases[0]!.database_id = database;
  const printed: string[] = [];
  const unexpected = async () => {
    throw new Error('Unexpected operator call');
  };
  const io: OperatorIO = {
    async api(path, _method, body) {
      assert.equal(path, `/d1/database/${database}/query`);
      const { sql, params } = body as { sql: string; params: (string | number | null)[] };
      return [
        await h.db
          .prepare(sql)
          .bind(...params)
          .all(),
      ];
    },
    github: unexpected,
    cf: unexpected,
    readConfig: unexpected,
    writeConfig: unexpected,
    lifecycle: unexpected,
    print: (message) => printed.push(message),
  };
  const prepare = (repositories: string, head = async () => sha) =>
    productionTarget(dispatch, production, repositories, head).prepare!(config, io);
  return { h, printed, prepare };
}

test('production deployments enable listed namespaces and disable all others', async () => {
  const { h, printed, prepare } = await productionDatabase();
  const policies = async () =>
    (
      await h.db
        .prepare(
          'SELECT scope_id, enabled, writes_enabled, policy_version FROM scopes ORDER BY scope_id',
        )
        .all()
    ).results;
  const expected = [
    { scope_id: 'other', enabled: 0, writes_enabled: 0, policy_version: 2 },
    { scope_id: 'test', enabled: 1, writes_enabled: 1, policy_version: 3 },
  ];
  try {
    // A manual upload pause on a listed namespace lasts only until the next deployment.
    // The pause and its reversal each bump policy_version.
    await h.db.prepare("UPDATE scopes SET writes_enabled = 0 WHERE scope_id = 'test'").run();
    await prepare('{ "test": "owner/repo" }');
    assert.deepEqual(await policies(), expected);
    assert.deepEqual(printed, ['Disabled namespace other: it is not in the repository list']);

    // A deployment that changes no switch leaves in-flight uploads alone.
    printed.length = 0;
    await prepare('{ "test": "owner/repo" }');
    assert.deepEqual(await policies(), expected);
    assert.deepEqual(printed, []);
  } finally {
    await h.close();
  }
});

test('production deployments accept pull request uploads only for opted-in namespaces', async () => {
  const { h, printed, prepare } = await productionDatabase();
  const policies = async () =>
    (
      await h.db
        .prepare('SELECT scope_id, pull_requests, policy_version FROM scopes ORDER BY scope_id')
        .all()
    ).results;
  const list =
    '{ "test": { "repository": "owner/repo", "pullRequests": true }, "other": "owner/repo" }';
  const expected = [
    { scope_id: 'other', pull_requests: 0, policy_version: 3 },
    { scope_id: 'test', pull_requests: 1, policy_version: 2 },
  ];
  try {
    // A manual opt-in that the list doesn't make lasts only until the next deployment.
    // Each switch bumps policy_version, which stops uploads admitted under the old policy.
    await h.db.prepare("UPDATE scopes SET pull_requests = 1 WHERE scope_id = 'other'").run();
    await prepare(list);
    assert.deepEqual(await policies(), expected);
    assert.deepEqual(printed.sort(), [
      'Disabled pull request uploads for namespace other',
      'Enabled pull request uploads for namespace test',
    ]);

    printed.length = 0;
    await prepare(list);
    assert.deepEqual(await policies(), expected);
    assert.deepEqual(printed, []);

    // Switching back to the string form withdraws the opt-in.
    printed.length = 0;
    await prepare('{ "test": "owner/repo", "other": "owner/repo" }');
    assert.deepEqual(await policies(), [
      { scope_id: 'other', pull_requests: 0, policy_version: 3 },
      { scope_id: 'test', pull_requests: 0, policy_version: 3 },
    ]);
    assert.deepEqual(printed, ['Disabled pull request uploads for namespace test']);
  } finally {
    await h.close();
  }
});

test('a production deployment switches nothing back on once main has moved, and still finishes', async () => {
  const { h, printed, prepare } = await productionDatabase();
  const list = '{ "test": { "repository": "owner/repo", "pullRequests": true } }';
  try {
    // An operator withdrew `test` and its opt-in by hand while the run was under way, and the
    // commit that removes them from the list reached main.
    await h.db
      .prepare(
        `UPDATE scopes SET enabled = (scope_id = 'other'), writes_enabled = (scope_id = 'other'),
        pull_requests = (scope_id = 'other')`,
      )
      .run();
    const heads = [
      async () => 'b'.repeat(40),
      async () => {
        throw new Error('GitHub is unreachable');
      },
    ];
    for (const head of heads) {
      printed.length = 0;
      await prepare(list, head);
      assert.match(printed[0]!, /switches no namespace or pull request opt-in back on/);
      assert.deepEqual(
        (await policies(h)).map((row) => [
          row['scope_id'],
          row['enabled'],
          row['writes_enabled'],
          row['pull_requests'],
        ]),
        [
          ['other', 0, 0, 0],
          ['test', 0, 0, 0],
        ],
      );
    }
  } finally {
    await h.close();
  }
});

test('a staging deployment sets the counters from the rows, whatever an interrupted run left', async () => {
  const h = await harness({ initializeDatabase: false });
  const settings = settingsFrom({
    REMOTE_CACHE_WORKERS_SUBDOMAIN: 'team',
    GITHUB_REPOSITORY: 'owner/repo',
    GITHUB_REPOSITORY_ID: '123',
    GITHUB_SHA: sha,
    GITHUB_RUN_ID: '42',
    GITHUB_RUN_ATTEMPT: '1',
    GITHUB_EVENT_NAME: 'push',
    GITHUB_REF: 'refs/heads/main',
    REMOTE_CACHE_DEFAULT_BRANCH: 'main',
  });
  const config = await readTemplate();
  config.name = settings.name;
  config.d1_databases[0]!.database_name = settings.name;
  config.r2_buckets[0]!.bucket_name = settings.name;
  const all = async (sql: string, params: (string | number | null)[] = []) =>
    h.db
      .prepare(sql)
      .bind(...params)
      .all();
  let fail = false;
  const admin: Admin = {
    async sql(sql, params) {
      if (fail && sql.startsWith('INSERT INTO entries')) throw new Error('Injected API error');
      return (await all(sql, params)).results;
    },
    async put() {},
    async delete() {},
    exists: async () => true,
    list: async () => [],
  };
  let written = 0;
  const io = {
    async api(_path: string, _method: string, body: { sql: string; params: string[] }) {
      const result = await all(body.sql, body.params);
      written += result.meta.rows_written;
      return [result];
    },
  } as unknown as OperatorIO;
  const prepare = () => stagingTarget(settings).prepare!(config, io);
  const counters = async () =>
    (await all('SELECT scope_id, entry_count, charged_bytes FROM scopes ORDER BY scope_id'))
      .results;
  try {
    await h.migrate();
    await all(
      `INSERT INTO scopes (scope_id, endpoint, repository, repository_id, repository_owner_id)
      VALUES ('e2e', ?, 'owner/repo', '123', '456')`,
      [`${settings.origin}/projects/e2e`],
    );
    await prepare();
    // Two entries share one blob. The run that seeds the third stops after it charged it.
    const [value, blob] = [new Uint8Array(5), new Uint8Array(7)];
    await seed(admin, 'manual', 'one', value, blob);
    await seed(admin, 'manual', 'two', value, blob);
    fail = true;
    await assert.rejects(seed(admin, 'manual', 'three', value), /Injected/);
    assert.equal((await counters())[2]!['entry_count'], 3);
    written = 0;
    await prepare();
    assert.deepEqual(await counters(), [
      { scope_id: 'e2e', entry_count: 0, charged_bytes: 0 },
      { scope_id: 'limited', entry_count: 0, charged_bytes: 0 },
      { scope_id: 'manual', entry_count: 2, charged_bytes: 17 },
      { scope_id: 'other', entry_count: 0, charged_bytes: 0 },
    ]);
    // The switches' own statement sets the counters, so they cost no row more: the deployment's
    // row, and each namespace's row and its new policy version.
    assert.equal(written, 9);
  } finally {
    await h.close();
  }
});

test("Cron runs every minute on a pull request's own deployment, and at the template's times on shared staging", async () => {
  const env = {
    REMOTE_CACHE_WORKERS_SUBDOMAIN: 'team',
    GITHUB_REPOSITORY: 'owner/repo',
    GITHUB_REPOSITORY_ID: '123',
    GITHUB_SHA: sha,
    GITHUB_RUN_ID: '42',
    GITHUB_RUN_ATTEMPT: '1',
    GITHUB_EVENT_NAME: 'pull_request',
    GITHUB_REF: 'refs/pull/718/merge',
    REMOTE_CACHE_DEFAULT_BRANCH: 'main',
  };
  const io = { api: async () => [{ success: true, results: [] }] } as unknown as OperatorIO;
  // `prepare` runs before the Worker is deployed with this configuration.
  const crons = async (settings: ReturnType<typeof settingsFrom>) => {
    const config = await readTemplate();
    config.name = settings.name;
    config.d1_databases[0]!.database_name = settings.name;
    config.r2_buckets[0]!.bucket_name = settings.name;
    await stagingTarget(settings).prepare!(config, io);
    return config.triggers.crons;
  };
  assert.deepEqual(await crons(settingsFrom(env)), (await readTemplate()).triggers.crons);
  assert.deepEqual(await crons(settingsFrom({ ...env, REMOTE_CACHE_ISOLATED_PR: '718' })), [
    '* * * * *',
  ]);
});

test('workflow steps that run operator setup pass the GitHub token for its repository lookup', async () => {
  const workflows = new URL('../.github/workflows/', import.meta.url);
  const deploying: string[] = [];
  for (const file of await readdir(workflows)) {
    const workflow = await readFile(new URL(file, workflows), 'utf8');
    // Each step is a list item at this indent; a step's text ends where the next one starts.
    for (const step of workflow.split(/^ {6}- /m).slice(1)) {
      if (!/^ +run: vp run (ci:)?deploy\b/m.test(step)) continue;
      deploying.push(file);
      assert.match(step, /^ {10}GITHUB_TOKEN: \$\{\{ github\.token \}\}$/m, file);
    }
  }
  assert.deepEqual(deploying.sort(), ['remote-cache-deploy.yml', 'remote-cache-production.yml']);
});

test('a refused fixture object request names the request', async () => {
  const config = await readTemplate();
  const bucket = config.r2_buckets[0]!.bucket_name;
  vi.stubGlobal('fetch', async () => new Response('Authentication error', { status: 403 }));
  vi.stubEnv('CLOUDFLARE_ACCOUNT_ID', 'a'.repeat(32));
  vi.stubEnv('CLOUDFLARE_API_TOKEN', 'test-token');
  try {
    await assert.rejects(
      cloudflareAdmin(config).exists('v2_/e2e/12345678-1234-1234-1234-123456789abc/value'),
      {
        message: `Cloudflare API failed (HTTP 403): GET /r2/buckets/${bucket}/objects/v2_/e2e/<id>/value\nAuthentication error`,
      },
    );
  } finally {
    vi.unstubAllGlobals();
    vi.unstubAllEnvs();
  }
});

// What `removeDeployment` does to a deployment named `name`, whose bucket holds `held`, and whose
// rows name `named`.
async function removal(
  name: string,
  held: string[],
  named: string[],
  fail: { list?: boolean; delete?: string; bucket?: boolean; schema?: boolean } = {},
) {
  const config = await readTemplate();
  config.name = name;
  config.d1_databases[0] = {
    ...config.d1_databases[0]!,
    database_name: name,
    database_id: database,
  };
  config.r2_buckets[0] = { ...config.r2_buckets[0]!, bucket_name: name };
  const log: string[] = [];
  const notes: string[] = [];
  const remaining = new Set(held);
  const io: OperatorIO = {
    async api(path, _method, body) {
      if (path === `/d1/database/${database}/query`) {
        const { sql } = body as { sql: string };
        if (/FROM sqlite_master/.test(sql))
          return [{ success: true, results: fail.schema ? [] : [{ name: 'deployment' }] }];
        if (fail.schema) throw new Error('no such table');
        log.push(sql.startsWith('UPDATE deployment') ? 'disable' : 'named');
        return [{ success: true, results: named.map((object) => ({ object })) }];
      }
      // Teardown asks whether each resource exists.
      if (
        [`/d1/database/${database}`, `/workers/workers/${name}`, `/r2/buckets/${name}`].includes(
          path,
        )
      )
        return {};
      throw new Error(`Unexpected API request: ${path}`);
    },
    async github() {
      throw new Error('Unexpected GitHub request');
    },
    async cf(args) {
      const command = args.slice(0, args[0] === 'r2' ? 3 : 2).join(' ');
      if (command === 'r2 buckets delete') {
        if (fail.bucket || remaining.size) throw new Error('The bucket is not empty');
      }
      log.push(command);
    },
    async readConfig() {
      return structuredClone(config);
    },
    async writeConfig() {
      throw new Error('Unexpected configuration write');
    },
    async lifecycle() {
      log.push('lifecycle');
    },
    print() {},
  };
  const objects: Objects = {
    async list() {
      if (fail.list) throw new Error('Injected list failure');
      log.push('list');
      return [...remaining];
    },
    async delete(key) {
      if (key === fail.delete) throw new Error('Injected delete failure');
      remaining.delete(key);
      log.push(`delete ${key}`);
    },
  };
  let error: unknown;
  try {
    await removeDeployment(config, io, objects, (line) => notes.push(line));
  } catch (caught) {
    error = caught;
  }
  return { log, notes: notes.join('\n'), remaining: [...remaining], error };
}

test("removing a pull request's own deployment empties its bucket, then deletes its Worker, database and bucket", async () => {
  const held = ['v2_/e2e/1/value', 'v2_/e2e/1/blob', 'v2_/other/2/value'];
  const done = await removal('vp-cache-ci-pr718', held, held);
  assert.equal(done.error, undefined);
  assert.deepEqual(done.remaining, []);
  // The rows are read before the bucket is listed: Cron can delete an object with its row in between.
  // The objects go before teardown asks R2 to delete the bucket, which refuses one that holds any.
  assert.deepEqual(done.log, [
    'named',
    'list',
    'delete v2_/e2e/1/value',
    'delete v2_/e2e/1/blob',
    'delete v2_/other/2/value',
    'disable',
    'workers delete',
    'lifecycle',
    'd1 delete',
    'r2 buckets delete',
  ]);
  assert.match(done.notes, /R2 held 3 objects, and a row named each of them/);
  assert.match(done.notes, /Removed the Worker, the database and the bucket/);
});

test("removing a pull request's own deployment reports the objects that no row names", async () => {
  const done = await removal(
    'vp-cache-ci-pr718',
    ['v2_/e2e/1/value', 'v2_/e2e/stray/blob'],
    ['v2_/e2e/1/value', 'v2_/e2e/gone/value'],
  );
  assert.equal(done.error, undefined);
  assert.deepEqual(done.remaining, []);
  assert.match(done.notes, /R2 held 2 objects, and no row named 1 of them/);
  assert.match(done.notes, /`v2_\/e2e\/stray\/blob`/);
  // An empty bucket has nothing to compare.
  const empty = await removal('vp-cache-ci-pr718', [], []);
  assert.equal(empty.error, undefined);
  assert.deepEqual(empty.log, [
    'named',
    'list',
    'disable',
    'workers delete',
    'lifecycle',
    'd1 delete',
    'r2 buckets delete',
  ]);
  // A deployment that stopped before its first migration has no table and no object.
  const unmigrated = await removal('vp-cache-ci-pr718', [], [], { schema: true });
  assert.equal(unmigrated.error, undefined);
  assert.deepEqual(
    unmigrated.log,
    empty.log.filter((step) => step !== 'named' && step !== 'disable'),
  );
});

test("removing a pull request's own deployment still deletes the Worker and the database when its bucket can't be emptied", async () => {
  for (const fail of [{ list: true }, { delete: 'v2_/e2e/1/blob' }]) {
    const done = await removal(
      'vp-cache-ci-pr718',
      ['v2_/e2e/1/value', 'v2_/e2e/1/blob'],
      [],
      fail,
    );
    // The step fails, so the run says that something is left.
    assert.ok(done.error instanceof Error);
    assert.ok(done.log.includes('workers delete'));
    assert.ok(done.log.includes('d1 delete'));
    // Teardown installed the rule that empties the bucket, for a later run to delete it.
    assert.ok(done.log.includes('lifecycle'));
    assert.ok(!done.log.includes('r2 buckets delete'));
  }
});

test('only a deployment that belongs to one pull request can be removed', async () => {
  for (const name of [
    'vp-cache-ci-staging',
    'vp-cache-ci',
    'vp-cache-ci-pr',
    'vp-cache-ci-pr0',
    'prod-cache',
    'vp-cache-ci-pr718-x',
  ]) {
    const done = await removal(name, ['v2_/e2e/1/value'], []);
    assert.ok(done.error instanceof Error, name);
    assert.match((done.error as Error).message, /own deployment/);
    assert.deepEqual(done.log, [], name);
    assert.deepEqual(done.remaining, ['v2_/e2e/1/value'], name);
  }
  // The database and the bucket must carry the deployment's name too.
  const config = await readTemplate();
  config.name = 'vp-cache-ci-pr718';
  await assert.rejects(
    removeDeployment(
      config,
      {} as OperatorIO,
      { list: async () => [], delete: async () => {} },
      () => {},
    ),
    /own deployment/,
  );
});

test('the staging workflow keeps a pull request that changes migrations away from shared staging, and removes what it deployed', async () => {
  const workflow = await readFile(
    new URL('../.github/workflows/remote-cache-deploy.yml', import.meta.url),
    'utf8',
  );
  // The deploy job runs only when the check job answered, with `true` or `false`.
  assert.match(
    workflow,
    /\(needs\.check\.outputs\.own == 'true' \|\| needs\.check\.outputs\.own == 'false'\)/,
  );
  // The job's commands learn the pull request's number only when it has a deployment of its own.
  assert.match(
    workflow,
    /^ {6}REMOTE_CACHE_ISOLATED_PR: \$\{\{ needs\.check\.outputs\.own == 'true' && github\.event\.pull_request\.number \|\| '' \}\}$/m,
  );
  const steps = workflow.split(/^ {6}- /m).slice(1);
  const remove = steps.filter((step) => /^ +run: vp run ci:remove$/m.test(step));
  assert.equal(remove.length, 1);
  // The removal runs after a failed deployment or failed checks too, and only for such a run.
  assert.match(
    remove[0]!,
    /^ {8}if: always\(\) && env\.REMOTE_CACHE_ISOLATED_PR != '' && steps\.deploy\.outcome != 'skipped'$/m,
  );
  assert.match(
    remove[0]!,
    /^ {10}CLOUDFLARE_API_TOKEN: \$\{\{ secrets\.CLOUDFLARE_API_TOKEN \}\}$/m,
  );
  const order = steps.map((step) => /^ +run: (vp run [\w:]+)/m.exec(step)?.[1]).filter(Boolean);
  assert.deepEqual(order.slice(-3), ['vp run ci:deploy', 'vp run e2e', 'vp run ci:remove']);
});

test('the staging workflow gives a pull request resources of its own when its migrations differ from the ones on main, whatever its own diff lists', async () => {
  const workflow = await readFile(
    new URL('../.github/workflows/remote-cache-deploy.yml', import.meta.url),
    'utf8',
  );
  // The script of the step that decides, as the workflow runs it.
  const step = workflow.split(/^ {6}- /m).find((text) => /^ {8}id: staging$/m.test(text))!;
  const script = /^ {10}script: \|\n((?: {12}.*\n|\n)+)/m.exec(step)![1]!;
  const run = (globals: Record<string, unknown>) =>
    runInNewContext(`(async () => {${script}})()`, globals) as Promise<void>;
  const main = 'c'.repeat(40);
  const child = 'd'.repeat(40);
  const decide = async (options: {
    event?: string;
    // The hash of `migrations/` at the pull request's commit, and on main. None without the directory.
    migrations?: string;
    onMain?: string;
    // What GitHub lists as the pull request's own diff against its base.
    files?: string[];
    // The commit or the branch that GitHub refuses to read.
    refuse?: string;
  }) => {
    const outputs: Record<string, string> = {};
    const summary = { addHeading: () => summary, addRaw: () => summary, write: async () => {} };
    const listFiles = () => {};
    await run({
      github: {
        rest: {
          pulls: { listFiles },
          git: {
            async getTree({ tree_sha: at }: { tree_sha: string }) {
              const hash = {
                [child]: options.migrations,
                [main]: options.onMain,
                main: options.onMain,
              }[at];
              assert.ok(at === child || at === main || at === 'main', at);
              if (at === options.refuse) throw new Error('GitHub API failed');
              return {
                data: {
                  truncated: false,
                  tree: [
                    { path: 'docs', type: 'tree', sha: 'docs' },
                    ...(hash === undefined
                      ? []
                      : [{ path: 'migrations', type: 'tree', sha: hash }]),
                  ],
                },
              };
            },
          },
        },
        paginate: async (method: unknown) => {
          assert.equal(method, listFiles);
          return (options.files ?? []).map((filename) => ({ filename }));
        },
      },
      context: {
        eventName: options.event ?? 'pull_request',
        repo: { owner: 'owner', repo: 'repo' },
        issue: { number: 61 },
        sha: main,
        payload: { repository: { default_branch: 'main' } },
      },
      core: { summary, setOutput: (name: string, value: string) => (outputs[name] = value) },
      process: { env: { REMOTE_CACHE_SOURCE_SHA: child, REMOTE_CACHE_DEFAULT_BRANCH: 'main' } },
    });
    return outputs['own'];
  };
  // A pull request onto main that adds a migration, and one that changes none.
  assert.equal(
    await decide({ migrations: 'four', onMain: 'three', files: ['migrations/0004.sql'] }),
    'true',
  );
  assert.equal(
    await decide({ migrations: 'three', onMain: 'three', files: ['docs/a.md'] }),
    'false',
  );
  // A pull request stacked on the one that adds the migration changes documents only. Its commit
  // holds the parent's migration all the same, and main doesn't.
  assert.equal(await decide({ migrations: 'four', onMain: 'three', files: ['docs/a.md'] }), 'true');
  // Once main has the migration, both use shared staging, and a branch that lacks it doesn't.
  assert.equal(await decide({ migrations: 'four', onMain: 'four', files: ['docs/a.md'] }), 'false');
  assert.equal(await decide({ migrations: 'three', onMain: 'four', files: ['docs/a.md'] }), 'true');
  // Without an answer about either, the run stays away from shared staging.
  assert.equal(await decide({ onMain: 'three' }), 'true');
  assert.equal(await decide({ migrations: 'three' }), 'true');
  assert.equal(await decide({}), 'true');
  // A request that fails fails the step, so the deploy job doesn't run.
  for (const refuse of [child, 'main'])
    await assert.rejects(
      decide({ migrations: 'three', onMain: 'three', refuse }),
      /GitHub API failed/,
    );
  // Main's own runs use shared staging.
  for (const event of ['push', 'workflow_dispatch'])
    assert.equal(await decide({ event, migrations: 'four', onMain: 'three' }), 'false', event);
});

test('the staging workflow refuses resources of its own to a commit whose scripts would deploy to shared staging', async () => {
  const workflow = await readFile(
    new URL('../.github/workflows/remote-cache-deploy.yml', import.meta.url),
    'utf8',
  );
  const steps = workflow.split(/^ {6}- /m).slice(1);
  const guard = steps.findIndex((step) => step.includes('grep -q REMOTE_CACHE_ISOLATED_PR'));
  // It reads the commit's own scripts, and nothing before it has the Cloudflare credentials.
  assert.match(steps[guard - 1]!, /^uses: actions\/checkout@/);
  assert.ok(steps.slice(0, guard + 1).every((step) => !step.includes('CLOUDFLARE_API_TOKEN')));
  assert.match(steps[guard]!, /^ {8}if: env\.REMOTE_CACHE_ISOLATED_PR != ''$/m);
  // The job's `refused` output reads the step by this id.
  assert.match(steps[guard]!, /^ {8}id: scripts$/m);
  const script = /^ {8}run: \|\n((?: {10}.*\n)+)/m.exec(steps[guard]!)![1]!;
  const directory = await mkdtemp(join(tmpdir(), 'remote-cache-'));
  const check = (cwd: string) =>
    promisify(execFile)('bash', ['-e', '-c', script], {
      cwd,
      env: {
        ...process.env,
        REMOTE_CACHE_DEFAULT_BRANCH: 'main',
        GITHUB_STEP_SUMMARY: join(directory, 'summary.md'),
        GITHUB_OUTPUT: join(directory, 'output.txt'),
      },
    });
  try {
    // This version's scripts read the number.
    await check(fileURLToPath(new URL('..', import.meta.url)));
    await mkdir(join(directory, 'scripts'));
    await writeFile(join(directory, 'scripts/ci.ts'), 'const name = `${prefix}-staging`;\n');
    await assert.rejects(check(directory), { code: 1 });
    assert.match(
      await readFile(join(directory, 'summary.md'), 'utf8'),
      /Nothing was deployed\. Merge main into the branch\./,
    );
    assert.match(
      await readFile(join(directory, 'output.txt'), 'utf8'),
      /^refused=.*Merge main into the branch\.\n$/,
    );
  } finally {
    await rm(directory, { recursive: true });
  }
});

test('the staging workflow compares migrations again right before it deploys to shared staging, and says why it refused a commit', async () => {
  const workflow = await readFile(
    new URL('../.github/workflows/remote-cache-deploy.yml', import.meta.url),
    'utf8',
  );
  const [, deploy, notify] = workflow.split(/^ {2}(?:deploy|notify):$/m);
  const scriptOf = (job: string) => /^ {10}script: \|\n((?: {12}.*\n|\n)+)/m.exec(job)![1]!;
  const commit = 'd'.repeat(40);
  const pull = { state: 'open', head: { sha: commit }, number: 61 };
  const run = async (
    script: string,
    env: Record<string, string>,
    options: { state?: string; migrations?: string; onMain?: string } = {},
  ) => {
    const outputs: Record<string, string> = {};
    const failures: string[] = [];
    let comment = '';
    await runInNewContext(`(async () => {${script}})()`, {
      github: {
        rest: {
          pulls: { get: async () => ({ data: { ...pull, state: options.state ?? 'open' } }) },
          git: {
            getTree: async ({ tree_sha: at }: { tree_sha: string }) => {
              assert.ok(at === commit || at === 'main', at);
              const hash = at === commit ? options.migrations : options.onMain;
              return { data: { tree: [{ path: 'migrations', type: 'tree', sha: hash }] } };
            },
          },
          issues: {
            listComments: () => {},
            createComment: async ({ body }: { body: string }) => (comment = body),
          },
        },
        paginate: async () => [],
      },
      context: {
        repo: { owner: 'owner', repo: 'repo' },
        issue: { number: 61 },
        serverUrl: 'https://github.com',
        runId: 42,
      },
      core: {
        setOutput: (name: string, value: string) => (outputs[name] = value),
        setFailed: (message: string) => failures.push(message),
      },
      process: {
        env: { REMOTE_CACHE_SOURCE_SHA: commit, REMOTE_CACHE_DEFAULT_BRANCH: 'main', ...env },
      },
    });
    return { outputs, failures, comment };
  };

  // The check job said that the migrations are the same. "Re-run failed jobs" keeps that answer
  // after main gained a migration.
  const shared = { REMOTE_CACHE_ISOLATED_PR: '' };
  const same = await run(scriptOf(deploy!), shared, { migrations: 'three', onMain: 'three' });
  assert.deepEqual(same, { outputs: {}, failures: [], comment: '' });
  const moved = await run(scriptOf(deploy!), shared, { migrations: 'three', onMain: 'four' });
  assert.equal(moved.failures.length, 1);
  assert.match(moved.failures[0]!, /Nothing was deployed\. Re-run all jobs/);
  assert.equal(moved.outputs['refused'], moved.failures[0]);
  // A deployment of its own works with any migrations, and an obsolete commit gets one message.
  const own = await run(
    scriptOf(deploy!),
    { REMOTE_CACHE_ISOLATED_PR: '61' },
    { migrations: 'three', onMain: 'four' },
  );
  assert.deepEqual(own.failures, []);
  const closed = await run(scriptOf(deploy!), shared, {
    state: 'closed',
    migrations: 'three',
    onMain: 'four',
  });
  assert.deepEqual(closed.failures, ['This PR deployment is obsolete.']);

  // Both refusals reach the comment, which then names no resources that the run never created.
  assert.match(
    deploy!,
    /^ {6}refused: \$\{\{ steps\.current\.outputs\.refused \|\| steps\.scripts\.outputs\.refused \}\}$/m,
  );
  const comparing = deploy!.split(/^ {6}- /m).find((step) => step.includes("setOutput('refused'"));
  assert.match(comparing!, /^ {8}id: current$/m);
  assert.match(notify!, /^ {10}DEPLOY_REFUSED: \$\{\{ needs\.deploy\.outputs\.refused \}\}$/m);
  for (const isOwn of ['true', 'false']) {
    const { comment } = await run(scriptOf(notify!), {
      DEPLOY_RESULT: 'failure',
      CHECK_RESULT: 'success',
      OWN_DEPLOYMENT: isOwn,
      DEPLOY_REFUSED: 'Nothing was deployed. Merge main into the branch.',
    });
    assert.match(comment, /Nothing was deployed\. Merge main into the branch\./);
    assert.doesNotMatch(comment, /a database and a bucket of its own|verification failed/);
  }
});
