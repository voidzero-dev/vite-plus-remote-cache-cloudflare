import assert from 'node:assert/strict';
import fs from 'node:fs';
import { syncBuiltinESMExports } from 'node:module';
import { test, vi } from 'vite-plus/test';
import cloudflareConfig from '../cloudflare.config.ts';
import {
  runOperator,
  operatorIO,
  resolveRepository,
  lifecycleRules,
  readTemplate,
  ApiError,
  type Config,
  type OperatorIO,
} from '../scripts/operator.ts';
import { blobName, bytes, decodeResponse, harness, policies, versionOne } from './helpers.ts';

type Harness = Awaited<ReturnType<typeof harness>>;

// An operator of a deployed cache. Its D1 queries run against the harness database. `api` answers
// its other Cloudflare API requests, and sees each query first, so it can refuse one. The operator
// records what it prints and the lifecycle rules it installs. `steps` lists every statement that
// writes, every lifecycle installation and every `cf` command, in the order it issued them.
// `written` lists the table of each statement that writes and the rows D1 counts as written.
async function deployedOperator(
  h: Harness,
  cloudflare: {
    api?: (path: string) => unknown;
    cf?: (args: string[]) => void | Promise<void>;
  } = {},
) {
  const config = await readTemplate();
  const printed: string[] = [];
  const steps: string[] = [];
  const written: { table: string; rows: number }[] = [];
  const rules: unknown[] = [];
  const unexpected = async () => {
    throw new Error('Unexpected operator call');
  };
  const io: OperatorIO = {
    async api(path, _method, body) {
      const answer = await cloudflare.api?.(path);
      if (!path.endsWith('/query')) return answer ?? {};
      const { sql, params } = body as { sql: string; params: unknown[] };
      const result = await h.db
        .prepare(sql)
        .bind(...params)
        .all();
      if (!sql.startsWith('SELECT')) {
        steps.push(sql);
        written.push({
          table: /^(?:UPDATE|INSERT INTO|DELETE FROM) (\w+)/.exec(sql)![1]!,
          rows: result.meta.rows_written,
        });
      }
      return [result];
    },
    github: unexpected,
    async readConfig() {
      return config;
    },
    writeConfig: unexpected,
    async lifecycle(bucket, installed) {
      steps.push(`lifecycle ${bucket}`);
      rules.push(installed);
    },
    async cf(args) {
      steps.push(args.join(' '));
      await cloudflare.cf?.(args);
    },
    print: (message) => printed.push(message),
  };
  return { config, io, printed, steps, written, rules };
}

// The status of a response, with its body read: Miniflare wants each body read before the next
// request.
async function status(
  response: Promise<{ status: number; arrayBuffer(): Promise<ArrayBuffer> }>,
): Promise<number> {
  const answered = await response;
  await answered.arrayBuffer();
  return answered.status;
}

// A store in flight: it reserved 100 bytes and wrote its value object, and its lease still runs.
async function uploadInFlight(h: Harness, scope: string, id: string) {
  await h.db
    .prepare(`INSERT INTO uploads (upload_id, scope_id, seq, policy_version, token_exp, lease_until, value_object, blob_object, charged_bytes)
    SELECT ?1, scope_id, (SELECT coalesce(max(seq), 0) + 1 FROM uploads), policy_version, unixepoch() + 300, unixepoch() + 900, ?3, ?4, 100 FROM scopes WHERE scope_id = ?2`)
    .bind(id, scope, `v2_/${scope}/${id}/value`, `v2_/${scope}/${id}/blob`)
    .run();
  await h.bucket.put(`v2_/${scope}/${id}/value`, 'value');
}

// The grace period passes: every time the database recorded is ten minutes older.
const passGracePeriod = (h: Harness) =>
  h.db.batch([
    h.db.prepare('UPDATE scopes SET purged_at = purged_at - 600 WHERE purged_at > 0'),
    h.db.prepare('UPDATE entries SET used_at = used_at - 600'),
    h.db.prepare('UPDATE blobs SET stored_at = stored_at - 600'),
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
    // Retention counts from an entry's last use, and an entry exists for a retention and a half
    // after its recorded use. R2 deletes a namespace's objects two days past that from a retention
    // of 59 days, so a longer retention installs the longer rule first.
    const before = lifecycle.length;
    await runOperator(['policy', '--namespace', 'new', '--retention-days', '60'], io);
    const longer = await h.db.prepare("SELECT * FROM scopes WHERE scope_id = 'new'").first();
    assert.equal(longer!.retention_seconds, 60 * 86400);
    // Once before the policy changes, and once after it.
    assert.equal(lifecycle.length, before + 2);
    assert.deepEqual(lifecycle.at(-1), lifecycle.at(-2));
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
    assert.equal(lifecycle.length, 4);
    assert.equal(output.at(-1), 'https://cache.example.com/projects/new');
    // Setup installs a lifecycle rule for every namespace of the deployment.
    const scopes = (
      await h.db.prepare('SELECT scope_id, retention_seconds FROM scopes ORDER BY scope_id').all()
    ).results;
    const namespaces = scopes.map((scope) => String(scope.scope_id));
    assert.deepEqual(namespaces, ['new', 'other', 'test']);
    assert.deepEqual(
      lifecycle.at(-1),
      lifecycleRules(
        Object.fromEntries(scopes.map((scope) => [scope.scope_id, scope.retention_seconds])),
      ),
    );
    await assert.rejects(runOperator(['teardown'], io), /confirm/);
    await assert.rejects(runOperator(['purge', '--namespace', 'test'], io), /confirm/);
    failDeploy = true;
    // The age at which the installed rules delete a namespace's objects.
    const aged = (rules: unknown, namespace: string) =>
      (
        rules as {
          rules: { id: string; deleteObjectsTransition?: { condition: { maxAge: number } } }[];
        }
      ).rules.find((rule) => rule.id === `remote-cache-object-age-${namespace}`)
        ?.deleteObjectsTransition?.condition.maxAge;
    const bind = ['bind', '--namespace', 'retry', '--repo', 'owner/repo'];
    await assert.rejects(runOperator(bind, io), /Deployment failed/);
    // A bound namespace gets the rule that deletes its objects by age before the deployment, so
    // the failed deployment left it installed.
    assert.equal(aged(lifecycle.at(-1), 'retry'), 90 * 86400);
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
    assert.equal(aged(lifecycle.at(-1), 'retry'), 90 * 86400);

    // A longer retention installs the longer rule before the policy holds it: under the old rule
    // R2 would take objects that the new retention keeps.
    const day = 86400;
    const retentionAt: unknown[] = [];
    const watching: OperatorIO = {
      ...io,
      async lifecycle(bucket, rules) {
        const row = await h.db
          .prepare("SELECT retention_seconds FROM scopes WHERE scope_id = 'retry'")
          .first();
        retentionAt.push([row!.retention_seconds, aged(rules, 'retry')]);
        await io.lifecycle(bucket, rules);
      },
    };
    await runOperator(['policy', '--namespace', 'retry', '--retention-days', '60'], watching);
    assert.deepEqual(retentionAt, [
      [7 * day, 92 * day],
      [60 * day, 92 * day],
    ]);
    // A shorter retention keeps the longer rule until the policy holds the shorter one.
    retentionAt.length = 0;
    await runOperator(['policy', '--namespace', 'retry', '--retention-days', '10'], watching);
    assert.deepEqual(retentionAt, [
      [60 * day, 92 * day],
      [10 * day, 90 * day],
    ]);
    // The other namespaces keep their rules, and a change of another setting installs none.
    assert.equal(aged(lifecycle.at(-1), 'new'), 92 * day);
    assert.equal(aged(lifecycle.at(-1), 'test'), 90 * day);
    retentionAt.length = 0;
    await runOperator(['policy', '--namespace', 'retry', '--entry-limit', '100'], watching);
    assert.deepEqual(retentionAt, []);

    // A repeated setup keeps the policy of a namespace that exists. It names the options that ask
    // for another one, and says nothing of those that match: `new` keeps its entries for 60 days.
    output.length = 0;
    const repeated = ['--retention-days', '60', '--entry-limit', '500', '--pull-requests', 'off'];
    await runOperator([...args, ...repeated], io);
    assert.deepEqual(output, [
      'Namespace new exists and keeps its policy. Change it with `pnpm operator policy`: --pull-requests, --entry-limit.',
      'https://cache.example.com/projects/new',
    ]);
    const kept = await h.db
      .prepare("SELECT pull_requests, entry_limit FROM scopes WHERE scope_id = 'new'")
      .first();
    assert.deepEqual(kept, { pull_requests: 1, entry_limit: 20000 });
  } finally {
    await h.close();
  }
});

test('operator upgrade moves a version 1 deployment to this version, and keeps its policies and its settings', async () => {
  const h = await harness({ initializeDatabase: false });
  try {
    const origin = 'https://cache.example.com';
    await versionOne(h, origin);
    const before = await policies(h);
    const { config, io, printed, steps, rules } = await deployedOperator(h, {
      cf: async (args) => {
        if (args[1] === 'migrations') await h.migrate();
      },
    });
    const template = structuredClone(config);
    // The file that version 1 wrote has no limit on reads by this version's name, and another
    // compatibility date and flags. Until November 2026 version 1 wrote two limits of its own. The
    // operator set `LIMITS`. A setup that stopped early left no namespace in the file.
    config.ratelimits = [
      { name: 'READ_LIMITER', namespace_id: '1001', simple: { limit: 600, period: 60 } },
      { name: 'STORE_LIMITER', namespace_id: '1002', simple: { limit: 30, period: 60 } },
    ];
    delete config.vars['CACHE_ANONYMOUS_READS'];
    Object.assign(config, { name: 'version-one', compatibility_date: '2026-01-01' });
    config.compatibility_flags = [];
    config.vars['LIMITS'] = '{"value":1048576}';
    config.vars['NAMESPACES'] = '[]';
    const saved = structuredClone(config);
    let written: Config | undefined;
    const upgrade = () =>
      runOperator(['upgrade'], {
        ...io,
        async writeConfig(value) {
          steps.push('config');
          written = structuredClone(value);
        },
      });

    // A `LIMITS` that this version's Worker refuses stops the upgrade before the migration.
    config.vars['LIMITS'] = '{"store":75497472}';
    await assert.rejects(upgrade(), /refuses the `LIMITS` variable/);
    assert.deepEqual(steps, []);
    config.vars['LIMITS'] = saved.vars['LIMITS']!;

    await upgrade();
    assert.deepEqual(steps, [
      `d1 migrations apply ${config.d1_databases[0]!.database_id} --dir migrations`,
      'config',
      `lifecycle ${config.r2_buckets[0]!.bucket_name}`,
      'deploy --mode operator --force',
    ]);
    // The rules delete the objects of the version that the migration replaced, and this version's
    // objects at their age limit.
    assert.deepEqual(rules, [lifecycleRules({ one: 259200, three: 259200, two: 259200 })]);
    assert.deepEqual(await policies(h), before);
    assert.deepEqual((await h.db.prepare('PRAGMA foreign_key_check').all()).results, []);
    // The code's compatibility settings and the limit on reads come from the template. Everything
    // else in the file is the operator's.
    const namespace = written!.ratelimits![0]!.namespace_id;
    assert.notEqual(namespace, template.ratelimits![0]!.namespace_id);
    const reads = { namespace_id: namespace, simple: { limit: 6000, period: 60 } };
    assert.deepEqual(written, {
      ...saved,
      compatibility_date: template.compatibility_date,
      compatibility_flags: template.compatibility_flags,
      ratelimits: [{ name: 'READS', ...reads }],
      vars: {
        ...saved.vars,
        CACHE_ANONYMOUS_READS: '6000',
        NAMESPACES: written!.vars['NAMESPACES'],
      },
    });
    assert.deepEqual(JSON.parse(written!.vars['NAMESPACES']!).sort(), ['one', 'three', 'two']);
    const worker = workerConfig(written!);
    assert.deepEqual('READS' in worker.env ? worker.env.READS : undefined, {
      type: 'rate-limit',
      namespace,
      simple: reads.simple,
    });
    assert.equal(printed.length, 1);
    assert.match(printed[0]!, /6000 keys a minute/);

    // A later upgrade keeps the limit that the file states, `off` included, and says nothing.
    for (const [limit, variable] of [
      [[{ name: 'READS', namespace_id: '7', simple: { limit: 42, period: 60 } }], '42'],
      [undefined, 'off'],
    ] as const) {
      if (limit) config.ratelimits = structuredClone([...limit]) as Config['ratelimits'] & {};
      else delete config.ratelimits;
      config.vars['CACHE_ANONYMOUS_READS'] = variable;
      await upgrade();
      assert.deepEqual(written!.ratelimits, limit);
      assert.equal(written!.vars['CACHE_ANONYMOUS_READS'], variable);
    }
    assert.equal(printed.length, 1);
  } finally {
    await h.close();
  }
});

test('commands that need the schema of this version stop before a write when the database lacks a migration', async () => {
  const h = await harness({ initializeDatabase: false });
  try {
    await versionOne(h, 'https://cache.example.com');
    const before = await policies(h);
    // `cf` asks before it applies a migration, and exits with 0 when the answer is No.
    const { config, io, printed, steps } = await deployedOperator(h, {
      api: (path) =>
        path.startsWith('/d1/database?')
          ? [{ name: 'cache', uuid: 'database' }]
          : { domains: [], storage_class: 'Standard' },
    });
    const operator: OperatorIO = {
      ...io,
      github: async () => ({ ...publicRepository, id: 1 }),
      async writeConfig() {
        steps.push('config');
      },
    };
    const run = (...args: string[]) => runOperator(args, operator);
    const migrate = `d1 migrations apply ${config.d1_databases[0]!.database_id} --dir migrations`;
    const lacks = /lacks 0004_protocol_version_2\.sql\. Run `pnpm operator upgrade` and confirm/;
    await assert.rejects(run('upgrade'), lacks);
    assert.deepEqual(steps.splice(0), [migrate]);
    for (const args of [
      ['bind', '--namespace', 'one', '--repo', 'acme/one'],
      ['bind', '--namespace', 'four', '--repo', 'acme/one'],
      ['status'],
      ['purge', '--namespace', 'one', '--confirm', 'one'],
      ['policy', '--namespace', 'one', '--retention-days', '14'],
    ])
      await assert.rejects(run(...args), lacks, args.join(' '));
    // Setup writes its configuration before the migration, so that teardown can remove what a
    // stopped setup created.
    const setup = ['setup', '--name', 'cache', '--namespace', 'one', '--repo', 'acme/one'];
    await assert.rejects(
      run(...setup, '--origin', 'https://cache.example.com'),
      /lacks 0004_protocol_version_2\.sql\. Run the command again and confirm/,
    );
    assert.deepEqual(steps.splice(0), ['config', 'd1 migrations apply database --dir migrations']);
    assert.deepEqual(await policies(h), before);
    assert.deepEqual(printed, []);

    // An operator can stop a deployment from any checkout.
    await run('policy', '--namespace', 'one', '--enabled', 'off');
    await run('deployment', '--enabled', 'off', '--writes', 'off');
    assert.equal((await policies(h)).find((row) => row['scope_id'] === 'one')!['enabled'], 0);
    assert.deepEqual(await h.db.prepare('SELECT enabled, writes_enabled FROM deployment').first(), {
      enabled: 0,
      writes_enabled: 0,
    });

    // A database that `cf` never migrated has no record of any migration.
    await h.db.prepare('DROP TABLE d1_migrations').run();
    await assert.rejects(run('status'), /lacks 0001_cache\.sql, .*0004_protocol_version_2\.sql\./);
  } finally {
    await h.close();
  }
});

test('operator help names every command and says what the entry limit counts', async () => {
  const printed: string[] = [];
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
    print: (message) => printed.push(message),
  };
  await runOperator(['--help'], io);
  await runOperator([], io);
  assert.equal(printed.length, 2);
  assert.equal(printed[0], printed[1]);
  for (const command of [
    'setup',
    'bind',
    'policy',
    'deployment',
    'status',
    'upgrade',
    'purge',
    'teardown',
  ])
    assert.ok(printed[0]!.includes(command), command);
  assert.match(printed[0]!, /--entry-limit counts entries/);
  await assert.rejects(runOperator(['destroy'], io), /Unknown command/);
});

test('lifecycle rules delete a namespace objects at their age limit, and the objects of earlier versions after a day', async () => {
  const day = 86400;
  // A retention of a week, and one whose entries exist for longer than the 90 days: 120 days.
  const rules = lifecycleRules({ test: 7 * day, other: 80 * day });
  assert.deepEqual(rules, {
    rules: [
      {
        id: 'remote-cache-multipart-uploads',
        enabled: true,
        conditions: { prefix: '' },
        abortMultipartUploadsTransition: { condition: { type: 'Age', maxAge: day } },
      },
      {
        id: 'remote-cache-object-age-test',
        enabled: true,
        conditions: { prefix: 'v2_/test/' },
        deleteObjectsTransition: { condition: { type: 'Age', maxAge: 90 * day } },
      },
      {
        id: 'remote-cache-object-age-other',
        enabled: true,
        conditions: { prefix: 'v2_/other/' },
        deleteObjectsTransition: { condition: { type: 'Age', maxAge: 122 * day } },
      },
      {
        id: 'remote-cache-earlier-versions-test',
        enabled: true,
        conditions: { prefix: 'test/' },
        deleteObjectsTransition: { condition: { type: 'Age', maxAge: day } },
      },
      {
        id: 'remote-cache-earlier-versions-other',
        enabled: true,
        conditions: { prefix: 'other/' },
        deleteObjectsTransition: { condition: { type: 'Age', maxAge: day } },
      },
      {
        id: 'remote-cache-object-age',
        enabled: true,
        conditions: { prefix: '' },
        deleteObjectsTransition: { condition: { type: 'Age', maxAge: 122 * day } },
      },
    ],
  });
  // The age at which the first rule that matches an object deletes it.
  const age = (object: string) =>
    rules.rules.find(
      (rule) => 'deleteObjectsTransition' in rule && object.startsWith(rule.conditions.prefix),
    )?.deleteObjectsTransition?.condition.maxAge;
  // An earlier version kept a namespace's objects under the namespace's name.
  assert.equal(age('test/5f0c0a4e-6d0b-4c53-9a39-3f6f5b8e1c2d/value'), day);
  assert.equal(age('other/5f0c0a4e-6d0b-4c53-9a39-3f6f5b8e1c2d/blob'), day);
  // An object of a namespace without a rule leaves at the longest of the namespaces' ages.
  assert.equal(age('v2_/unknown/5f0c0a4e-6d0b-4c53-9a39-3f6f5b8e1c2d/value'), 122 * day);
  const h = await harness();
  try {
    assert.equal(await status(h.store(bytes('key'), bytes('value'), bytes('archive'))), 200);
    const objects = (await h.bucket.list()).objects.map((object) => object.key);
    assert.equal(objects.length, 2);
    // What a store writes leaves 90 days later at the latest, and never after a day.
    for (const object of objects) assert.equal(age(object), 90 * day, object);
  } finally {
    await h.close();
  }
});

test('every object keeps an age limit when the database no longer names its namespace', async () => {
  const day = 86400;
  // R2 deletes an object at the first of the ages that a matching rule gives.
  const age = (rules: ReturnType<typeof lifecycleRules>, object: string) =>
    Math.min(
      ...rules.rules.flatMap((rule) =>
        'deleteObjectsTransition' in rule &&
        rule.deleteObjectsTransition &&
        object.startsWith(rule.conditions.prefix)
          ? [rule.deleteObjectsTransition.condition.maxAge]
          : [],
      ),
    );
  // The database held `test` and `other`, and a restore took it back to a point before `other`.
  const before = lifecycleRules({ test: 7 * day, other: 80 * day });
  assert.equal(age(before, 'v2_/test/id/value'), 90 * day);
  assert.equal(age(before, 'v2_/other/id/value'), 122 * day);
  const after = lifecycleRules({ test: 7 * day });
  assert.equal(age(after, 'v2_/test/id/value'), 90 * day);
  for (const object of ['v2_/other/id/value', 'v2_/other/id/blob', 'other/id/value'])
    assert.equal(age(after, object), 90 * day, object);
  // The limit on what no namespace claims is never below a registered namespace's own.
  const long = lifecycleRules({ test: 80 * day });
  assert.equal(age(long, 'v2_/test/id/value'), 122 * day);
  assert.equal(age(long, 'v2_/other/id/value'), 122 * day);
  // A database that lost every namespace too.
  assert.equal(age(lifecycleRules({}), 'v2_/other/id/value'), 90 * day);

  // A change of a retention writes the rules for the longer one before the policy holds it, and
  // for the new one after. The limit on the whole bucket follows both times.
  const h = await harness();
  try {
    const { io, rules, steps } = await deployedOperator(h);
    for (const [days, first, last] of [
      ['80', 122, 122],
      ['7', 122, 90],
    ] as const) {
      rules.length = steps.length = 0;
      await runOperator(['policy', '--namespace', 'test', '--retention-days', days], io);
      const installed = rules as ReturnType<typeof lifecycleRules>[];
      for (const object of ['v2_/test/id/value', 'v2_/lost/id/value'])
        assert.deepEqual(
          installed.map((set) => age(set, object)),
          [first * day, last * day],
          object,
        );
      assert.deepEqual(
        steps.map((step) => step.split(' ')[0]),
        ['lifecycle', 'UPDATE', 'lifecycle'],
      );
    }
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

// An operator whose every call fails the test: a command that is refused makes none.
function idleOperator() {
  let calls = 0;
  const unexpected = async () => {
    calls++;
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
      calls++;
    },
  };
  return { io, calls: () => calls };
}

// What `cf` gets from cloudflare.config.ts for the configuration that the operator wrote. The file
// reads `wrangler.operator.json` beside it in `--mode operator`, and the test answers that one
// read: a file written there would replace an operator's own.
function workerConfig(config: Config) {
  const read = fs.readFileSync;
  fs.readFileSync = ((path: fs.PathOrFileDescriptor, ...rest: [never]) =>
    String(path).endsWith('/wrangler.operator.json')
      ? JSON.stringify(config)
      : read(path, ...rest)) as typeof fs.readFileSync;
  // The file imports `readFileSync` by name, which this call points at the replacement.
  syncBuiltinESMExports();
  try {
    return cloudflareConfig({ mode: 'operator', isPreview: false }).worker;
  } finally {
    fs.readFileSync = read;
    syncBuiltinESMExports();
  }
}

test('setup writes the limit on anonymous reads it is given, the template limit without the flag, and none for off', async () => {
  const h = await harness();
  let config = await readTemplate();
  // The template holds the default, which Deploy to Cloudflare shows as a variable.
  assert.deepEqual(config.ratelimits, [
    { name: 'READS', namespace_id: '1001', simple: { limit: 6000, period: 60 } },
  ]);
  assert.equal(config.vars['CACHE_ANONYMOUS_READS'], '6000');
  const io: OperatorIO = {
    async api(path, _method, body) {
      if (path.startsWith('/d1/database?'))
        return [{ name: new URLSearchParams(path.split('?')[1]).get('name'), uuid: 'database' }];
      if (path.endsWith('/query')) {
        const { sql, params } = body as { sql: string; params: unknown[] };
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
    async cf() {},
    async readConfig() {
      return config;
    },
    async writeConfig(value) {
      config = structuredClone(value);
    },
    async lifecycle() {},
    print() {},
  };
  // The configuration that setup of the deployment `name` writes, with `reads` as the flag's value.
  const setup = async (name: string, reads?: string) => {
    await runOperator(
      [
        'setup',
        '--name',
        name,
        '--namespace',
        'test',
        '--repo',
        'owner/repo',
        '--origin',
        'https://cache.example.com',
        ...(reads === undefined ? [] : ['--anonymous-reads', reads]),
      ],
      io,
    );
    return config;
  };
  // What a configuration says of the limit: the limit, the variable, and the binding `cf` deploys.
  const limitOf = (written: Config) => {
    const limit = written.ratelimits?.[0];
    if (limit) assert.deepEqual(written.ratelimits, [{ ...limit, name: 'READS' }]);
    const worker = workerConfig(written);
    return {
      limit: limit?.simple,
      variable: written.vars['CACHE_ANONYMOUS_READS'],
      binding: 'READS' in worker.env ? worker.env.READS : undefined,
      shown: worker.env.CACHE_ANONYMOUS_READS,
    };
  };
  try {
    const names = ['cache', 'cache-2', 'vp-remote-cache', 'voidzero-remote-cache', 'staging'];
    const namespaces = new Map<string, string>();
    for (const name of names) {
      const written = await setup(name, '300');
      const namespace = written.ratelimits![0]!.namespace_id;
      // A rate limit's namespace is a positive integer in a string.
      assert.match(namespace, /^[1-9][0-9]*$/, name);
      assert.ok(Number.isSafeInteger(Number(namespace)), name);
      namespaces.set(name, namespace);
      assert.deepEqual(limitOf(written), {
        limit: { limit: 300, period: 60 },
        variable: '300',
        binding: { type: 'rate-limit', namespace, simple: { limit: 300, period: 60 } },
        shown: { type: 'text', value: '300' },
      });
    }
    // Each deployment has a namespace of its own, so no two share their counts.
    assert.equal(new Set(namespaces.values()).size, names.length);
    // The smallest and the largest limit, the template's limit without the flag, and no limit.
    // The namespace is the deployment's, whatever the limit.
    const cache = namespaces.get('cache')!;
    for (const [reads, limit] of [
      ['1', 1],
      ['1000000', 1_000_000],
      [undefined, 6000],
    ] as const)
      assert.deepEqual(limitOf(await setup('cache', reads)), {
        limit: { limit, period: 60 },
        variable: String(limit),
        binding: { type: 'rate-limit', namespace: cache, simple: { limit, period: 60 } },
        shown: { type: 'text', value: String(limit) },
      });
    const unlimited = await setup('cache', 'off');
    assert.ok(!('ratelimits' in unlimited));
    assert.deepEqual(limitOf(unlimited), {
      limit: undefined,
      variable: 'off',
      binding: undefined,
      shown: { type: 'text', value: 'off' },
    });
    // A limit after no limit: each setup starts from the template.
    assert.equal((await setup('cache', '42')).ratelimits![0]!.namespace_id, cache);
    assert.equal(config.ratelimits![0]!.simple.limit, 42);
    // A command that deploys again keeps the limit that setup wrote.
    const written = structuredClone(config);
    await runOperator(['bind', '--namespace', 'bound', '--repo', 'owner/repo'], io);
    assert.ok(JSON.parse(config.vars['NAMESPACES']!).includes('bound'));
    assert.deepEqual(config.ratelimits, written.ratelimits);
    assert.equal(config.vars['CACHE_ANONYMOUS_READS'], '42');
  } finally {
    await h.close();
  }
});

test('cloudflare.config.ts gives the Worker of the template the READS binding with the template limit', () => {
  const worker = cloudflareConfig({ mode: undefined, isPreview: false }).worker;
  assert.deepEqual('READS' in worker.env ? worker.env.READS : undefined, {
    type: 'rate-limit',
    namespace: '1001',
    simple: { limit: 6000, period: 60 },
  });
  assert.deepEqual(worker.env.CACHE_ANONYMOUS_READS, { type: 'text', value: '6000' });
});

test('setup refuses a limit on anonymous reads that is no whole number from 1 to 1000000, before any call', async () => {
  const { io, calls } = idleOperator();
  const args = [
    'setup',
    '--name',
    'cache',
    '--namespace',
    'test',
    '--repo',
    'owner/repo',
    '--origin',
    'https://cache.example.com',
  ];
  for (const value of [
    '0',
    '-1',
    '1.5',
    'abc',
    '1000001',
    '01',
    '1e3',
    '+5',
    ' 5',
    '5 ',
    'OFF',
    'on',
  ])
    await assert.rejects(
      runOperator([...args, `--anonymous-reads=${value}`], io),
      /Use off or a number of keys a minute, at most 1000000/,
      value,
    );
  // The argument parser takes a value that starts with a dash for another option.
  await assert.rejects(runOperator([...args, '--anonymous-reads', '-1'], io), /ambiguous/);
  await assert.rejects(runOperator([...args, '--anonymous-reads'], io), /argument missing/);
  assert.equal(calls(), 0);
});

test('--anonymous-reads on any command but setup is refused before any call', async () => {
  const { io, calls } = idleOperator();
  for (const command of [
    ['bind', '--namespace', 'test', '--repo', 'owner/repo'],
    ['policy', '--namespace', 'test'],
    ['deployment'],
    ['status'],
    ['upgrade'],
    ['purge', '--namespace', 'test', '--confirm', 'test'],
    ['teardown', '--confirm', 'vp-remote-cache'],
  ])
    for (const value of ['300', 'off'])
      await assert.rejects(
        runOperator([...command, '--anonymous-reads', value], io),
        /--anonymous-reads belongs to setup/,
        command[0],
      );
  assert.equal(calls(), 0);
});

test('setup refuses a template whose LIMITS the Worker refuses before any call but the lookup of the repository', async () => {
  const { io, calls } = idleOperator();
  const read = fs.promises.readFile;
  fs.promises.readFile = (async (path: string, ...rest: [never]) => {
    const file = await read(path, ...rest);
    return path.endsWith('wrangler.jsonc')
      ? String(file).replace(/"LIMITS": "[^\n]*"/, '"LIMITS": "{\\"store\\":75497472}"')
      : file;
  }) as typeof fs.promises.readFile;
  syncBuiltinESMExports();
  try {
    assert.equal((await readTemplate()).vars['LIMITS'], '{"store":75497472}');
    const args = ['setup', '--name', 'cache', '--namespace', 'test', '--repo', 'owner/repo'];
    await assert.rejects(
      runOperator([...args, '--origin', 'https://cache.example.com'], {
        ...io,
        github: async () => publicRepository,
      }),
      /This version refuses the `LIMITS` variable/,
    );
    assert.equal(calls(), 0);
  } finally {
    fs.promises.readFile = read;
    syncBuiltinESMExports();
  }
});

test('a command refuses the options it does not read, before any call', async () => {
  const { io, calls } = idleOperator();
  const setup = ['setup', '--name', 'cache', '--namespace', 'test', '--repo', 'owner/repo'];
  const bind = ['bind', '--namespace', 'test', '--repo', 'owner/repo'];
  for (const [args, options, hint] of [
    // `policy` sets what these would have set.
    [[...setup, '--origin', 'https://cache.example.com', '--writes', 'off'], '--writes', true],
    [[...bind, '--entry-limit', '5000'], '--entry-limit', true],
    [[...bind, '--writes', 'off', '--enabled', 'off'], '--writes, --enabled', true],
    [[...bind, '--entries-per-key', '3'], '--entries-per-key', true],
    [['deployment', '--pull-requests', 'off'], '--pull-requests', true],
    [[...bind, '--profile', 'paid'], '--profile', false],
    [['deployment', '--namespace', 'test', '--writes', 'off'], '--namespace', false],
    [['policy', '--namespace', 'test', '--confirm', 'test'], '--confirm', false],
    [['status', '--namespace', 'test'], '--namespace', false],
    [['upgrade', '--retention-days', '30', '--name', 'cache'], '--retention-days, --name', false],
    [['purge', '--namespace', 'test', '--confirm', 'test', '--repo', 'o/r'], '--repo', false],
    [['teardown', '--confirm', 'cache', '--name', 'cache'], '--name', false],
  ] as const)
    await assert.rejects(
      runOperator([...args], io),
      {
        message:
          `\`${args[0]}\` doesn't take ${options}. Nothing changed.` +
          (hint ? " `pnpm operator policy` changes a namespace's settings." : ''),
      },
      args.join(' '),
    );
  // A name without its option: the command would act on the whole deployment.
  await assert.rejects(runOperator(['deployment', 'docs', '--enabled', 'off'], io), {
    message: "`deployment` doesn't take docs. Nothing changed.",
  });
  assert.equal(calls(), 0);
});

test('teardown resumes after a step failed', async () => {
  const config = await readTemplate();
  // The resources that are gone, and the ones whose next deletion fails, by the first word of
  // their `cf` command, which is the first segment of their API path too.
  const gone = new Set<string>();
  const failing = new Set(['workers', 'd1']);
  const steps: string[] = [];
  const io: OperatorIO = {
    async api(path, _method, body) {
      if (gone.has(path.split('/')[1]!)) throw new ApiError(404);
      if (!path.endsWith('/query')) return {};
      const { sql } = body as { sql: string };
      if (sql.startsWith('SELECT')) return [{ success: true, results: [{ name: 'deployment' }] }];
      steps.push('disable');
      return [{ success: true, results: [] }];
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
      steps.push('rule');
    },
    print() {},
    async cf(args) {
      const resource = args[0]!;
      if (failing.delete(resource)) throw new Error(`${resource} deletion failed`);
      gone.add(resource);
      steps.push(`delete ${resource}`);
    },
  };
  const args = ['teardown', '--confirm', config.name];
  await assert.rejects(runOperator(args, io), /workers deletion failed/);
  assert.deepEqual(steps.splice(0), ['disable']);
  // The Worker is gone. The rule is installed before the database goes.
  await assert.rejects(runOperator(args, io), /d1 deletion failed/);
  assert.deepEqual(steps.splice(0), ['disable', 'delete workers', 'rule']);
  await runOperator(args, io);
  assert.deepEqual(steps.splice(0), ['disable', 'rule', 'delete d1', 'delete r2']);
});

test('teardown removes a deployment whose first migration never ran', async () => {
  const h = await harness({ initializeDatabase: false });
  // Setup created the database and the bucket and stopped before the migration: no Worker exists.
  const { config, io, printed, steps } = await deployedOperator(h, {
    api(path) {
      if (path.startsWith('/workers/')) throw new ApiError(404);
    },
  });
  try {
    await runOperator(['teardown', '--confirm', config.name], io);
    assert.deepEqual(steps, [
      `lifecycle ${config.r2_buckets[0]!.bucket_name}`,
      `d1 delete ${config.d1_databases[0]!.database_id} --force`,
      `r2 buckets delete ${config.r2_buckets[0]!.bucket_name} --force`,
    ]);
    assert.deepEqual(printed, ['Removed cache storage and Worker.']);
  } finally {
    await h.close();
  }
});

test('purge records a later time than the last purge, also when the clock is behind it', async () => {
  const h = await harness();
  const { io } = await deployedOperator(h);
  try {
    const { ahead } = (await h.db
      .prepare(
        "UPDATE scopes SET purged_at = unixepoch() + 60 WHERE scope_id = 'test' RETURNING purged_at AS ahead",
      )
      .first<{ ahead: number }>())!;
    await runOperator(['purge', '--namespace', 'test', '--confirm', 'test'], io);
    assert.deepEqual(
      await h.db.prepare("SELECT purged_at FROM scopes WHERE scope_id = 'test'").first(),
      { purged_at: ahead + 1 },
    );
  } finally {
    await h.close();
  }
});

test('purge withdraws one namespace by one written row, and Cron removes its entries, blobs and uploads', async () => {
  const h = await harness();
  const { io, printed, written } = await deployedOperator(h);
  const rows = async (table: string, scope: string) =>
    (await h.db
      .prepare(`SELECT count(*) AS n FROM ${table} WHERE scope_id = ?`)
      .bind(scope)
      .first())!.n;
  const held = async (scope: string) => [
    await rows('entries', scope),
    await rows('blobs', scope),
    await rows('uploads', scope),
  ];
  const objects = async (scope: string) =>
    (await h.bucket.list({ prefix: `v2_/${scope}/` })).objects.length;
  const uses = async () =>
    (
      await h.db
        .prepare(
          'SELECT scope_id, hex(key) AS key, seq, used_at FROM entries ORDER BY scope_id, key, seq',
        )
        .all()
    ).results;
  try {
    const other = {
      scope: 'other',
      token: await h.token({ aud: 'https://cache.example.com/projects/other' }),
    };
    const archive = bytes('archive');
    const name = await blobName(archive);
    // Three entries of two keys. Two of them name one blob.
    assert.equal(await status(h.store(bytes('key'), bytes('older'))), 200);
    assert.equal(await status(h.store(bytes('key'), bytes('value'), archive)), 200);
    assert.equal(
      await status(h.store(bytes('shared'), bytes('value'), undefined, { blobName: name })),
      200,
    );
    assert.equal(await status(h.store(bytes('key'), bytes('value'), archive, other)), 200);
    await uploadInFlight(h, 'test', 'purged');
    await uploadInFlight(h, 'other', 'running');
    const stored = await uses();
    await assert.rejects(
      runOperator(['purge', '--namespace', 'test', '--confirm', 'other'], io),
      /confirm/,
    );
    assert.deepEqual(written, []);
    await runOperator(['purge', '--namespace', 'test', '--confirm', 'test'], io);
    assert.deepEqual(printed, [
      'Namespace withdrawn. Its data is gone for readers and stays gone when the namespace is enabled again. Cron removes the rows and objects in its batches.',
    ]);

    // The purge wrote the namespace's row and its upload's lease. It wrote no entry: each one
    // keeps its time of use.
    assert.deepEqual(written, [
      { table: 'scopes', rows: 1 },
      { table: 'uploads', rows: 1 },
    ]);
    assert.deepEqual(await uses(), stored);
    assert.deepEqual(
      (
        await h.db
          .prepare(`SELECT scope_id, enabled, writes_enabled, policy_version,
            purged_at > 0 AS purged, entry_count FROM scopes ORDER BY scope_id`)
          .all()
      ).results,
      [
        {
          scope_id: 'other',
          enabled: 1,
          writes_enabled: 1,
          policy_version: 1,
          purged: 0,
          entry_count: 1,
        },
        {
          scope_id: 'test',
          enabled: 0,
          writes_enabled: 0,
          policy_version: 2,
          purged: 1,
          entry_count: 3,
        },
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
    assert.equal(await status(h.fetch(bytes('key'))), 404);
    assert.equal(await status(h.blob(name)), 404);

    // The operator enables the namespace again. What it held stays gone: for a fetch, for a
    // download, and for a store that names the blob without an upload.
    await runOperator(['policy', '--namespace', 'test', '--enabled', 'on', '--writes', 'on'], io);
    assert.equal(await status(h.fetch([bytes('key'), bytes('shared')])), 404);
    assert.equal(await status(h.blob(name)), 404);
    const kept = await objects('test');
    assert.equal(
      await status(h.store(bytes('shared'), bytes('value'), undefined, { blobName: name })),
      404,
    );
    // The store is refused before it writes its value.
    assert.equal(await objects('test'), kept);
    // A store after the purge is served, also within the second of the purge. Its key answers
    // with the new entry alone.
    const fresh = bytes('fresh archive');
    assert.equal(await status(h.store(bytes('key'), bytes('fresh'), fresh)), 200);
    assert.deepEqual(await decodeResponse(await h.fetch(bytes('key'))), {
      results: [
        { key: bytes('key'), entries: [{ value: bytes('fresh'), blob: await blobName(fresh) }] },
      ],
    });
    assert.equal(await status(h.blob(await blobName(fresh))), 200);

    // Cron leaves the purged rows until they have been gone for the grace period.
    await h.cron();
    assert.deepEqual(await held('test'), [4, 2, 1]);
    assert.equal(await objects('test'), 7);
    // Then one run deletes the three entries with their value objects, and the upload with its
    // object. The blob went with the last entry that named it, and its object waits out a grace
    // period of its own.
    await passGracePeriod(h);
    await h.cron();
    assert.deepEqual(await held('test'), [1, 1, 0]);
    assert.equal(await objects('test'), 3);
    assert.equal((await h.db.prepare('SELECT count(*) AS n FROM garbage').first())!.n, 1);
    await passGracePeriod(h);
    await h.cron();
    assert.equal(await objects('test'), 2);
    assert.equal((await h.db.prepare('SELECT count(*) AS n FROM garbage').first())!.n, 0);
    // The namespace is charged for the entry stored after the purge and its blob.
    assert.deepEqual(
      await h.db
        .prepare("SELECT charged_bytes, entry_count FROM scopes WHERE scope_id = 'test'")
        .first(),
      { charged_bytes: bytes('fresh').length + fresh.length, entry_count: 1 },
    );
    assert.equal(await status(h.fetch(bytes('key'))), 200);

    // The other namespace keeps its entry, its blob and its upload.
    assert.deepEqual(await held('other'), [1, 1, 1]);
    assert.equal(await objects('other'), 3);
    assert.equal(await status(h.fetch(bytes('key'), 'other')), 200);
  } finally {
    await h.close();
  }
});

test('teardown disables the deployment, deletes the Worker and the database, and leaves the objects to a lifecycle rule', async () => {
  const h = await harness();
  // The resources that are gone, by the first word of their `cf` command. R2 refuses to delete a
  // bucket that holds objects.
  const gone = new Set<string>();
  const { config, io, printed, steps, written, rules } = await deployedOperator(h, {
    api(path) {
      const resource = resources[path.replace(/\/query$/, '')];
      if (!resource) throw new Error(`Unexpected API request: ${path}`);
      if (gone.has(resource)) throw new ApiError(404);
    },
    async cf(args) {
      if (args[0] === 'r2' && (await h.bucket.list()).objects.length)
        throw new Error('cf failed (exit 1)');
      gone.add(args[0]!);
    },
  });
  const database = config.d1_databases[0]!.database_id;
  const bucket = config.r2_buckets[0]!.bucket_name;
  // The API paths that tell the operator what exists.
  const resources: Record<string, string> = {
    [`/workers/workers/${config.name}`]: 'workers',
    [`/d1/database/${database}`]: 'd1',
    [`/r2/buckets/${bucket}`]: 'r2',
  };
  // One rule covers the whole bucket: R2 deletes each object and aborts each multipart upload
  // after a day.
  const rule = {
    rules: [
      {
        id: 'remote-cache-teardown',
        enabled: true,
        conditions: { prefix: '' },
        deleteObjectsTransition: { condition: { type: 'Age', maxAge: 86400 } },
        abortMultipartUploadsTransition: { condition: { type: 'Age', maxAge: 86400 } },
      },
    ],
  };
  const args = ['teardown', '--confirm', config.name];
  const refused =
    /The Worker and the database are gone\. R2 did not delete the bucket .* within about two days\. Repeat teardown then\./;
  const entries = async () => (await h.db.prepare('SELECT * FROM entries').all()).results;
  try {
    const other = {
      scope: 'other',
      token: await h.token({ aud: 'https://cache.example.com/projects/other' }),
    };
    assert.equal(await status(h.store(bytes('key'), bytes('value'), bytes('archive'))), 200);
    assert.equal(await status(h.store(bytes('key'), bytes('value'), bytes('archive'), other)), 200);
    await uploadInFlight(h, 'other', 'running');
    const stored = await entries();
    assert.equal(stored.length, 2);

    // One run takes every step. R2 refuses the last one while the bucket holds objects.
    await assert.rejects(runOperator(args, io), refused);
    assert.deepEqual(steps.splice(0), [
      'UPDATE deployment SET enabled = 0, writes_enabled = 0',
      `workers delete ${config.name} --force`,
      `lifecycle ${bucket}`,
      `d1 delete ${database} --force`,
      `r2 buckets delete ${bucket} --force`,
    ]);
    assert.deepEqual(rules, [rule]);
    // The run wrote one row, the deployment's. No Cron run came before the database went: it
    // still holds every entry, as stored, and the upload.
    assert.deepEqual(written, [{ table: 'deployment', rows: 1 }]);
    assert.deepEqual(await entries(), stored);
    assert.equal((await h.db.prepare('SELECT count(*) AS n FROM uploads').first())!.n, 1);
    // The harness Worker outlives its deletion here, and shows what the first step did.
    assert.equal(await status(h.fetch(bytes('key'))), 404);
    assert.equal(await status(h.fetch(bytes('key'), 'other')), 404);

    // A repeat finds the Worker and the database gone. It installs the rule again and tries the
    // bucket, which R2 still refuses.
    await assert.rejects(runOperator(args, io), refused);
    assert.deepEqual(steps.splice(0), [
      `lifecycle ${bucket}`,
      `r2 buckets delete ${bucket} --force`,
    ]);
    assert.deepEqual(printed, []);

    // The rule emptied the bucket: the repeat deletes it.
    for (const object of (await h.bucket.list()).objects) await h.bucket.delete(object.key);
    await runOperator(args, io);
    assert.deepEqual(steps.splice(0), [
      `lifecycle ${bucket}`,
      `r2 buckets delete ${bucket} --force`,
    ]);
    assert.deepEqual(rules, [rule, rule, rule]);
    assert.deepEqual(printed, ['Removed cache storage and Worker.']);

    // A run that finds nothing left takes no step.
    await runOperator(args, io);
    assert.deepEqual(steps, []);
    assert.deepEqual(written, [{ table: 'deployment', rows: 1 }]);
  } finally {
    await h.close();
  }
});

test('status reports the policies and what the cache tables hold', async () => {
  const h = await harness();
  let databaseBytes = 123;
  const { io, printed } = await deployedOperator(h, {
    api: () => ({ file_size: databaseBytes }),
  });
  try {
    // Three entries of one key, which the namespace counts as three. The last two give one blob
    // name: the second bytes for the name replace the first, whose object waits for Cron.
    const other = {
      scope: 'other',
      token: await h.token({ aud: 'https://cache.example.com/projects/other' }),
    };
    assert.equal(await status(h.store(bytes('key'), bytes('aa'))), 200);
    assert.equal(
      await status(h.store(bytes('key'), bytes('bbb'), bytes('first'), { blobName: 'archive' })),
      200,
    );
    assert.equal(
      await status(h.store(bytes('key'), bytes('cccc'), bytes('second!'), { blobName: 'archive' })),
      200,
    );
    assert.equal(await status(h.store(bytes('key'), bytes('d'), undefined, other)), 200);
    await uploadInFlight(h, 'test', 'running');
    const limits = ['--entry-limit', '5000', '--byte-limit', '7000000000'];
    await runOperator(['deployment', '--writes', 'off', ...limits], io);
    await runOperator(['policy', '--namespace', 'other', ...limits], io);

    await runOperator(['status'], io);
    const report = JSON.parse(printed[0]!);
    // The deployment row holds switches, limits and the time a store last found the deployment
    // near a limit. It holds no counters.
    assert.deepEqual(report.deployment, [
      {
        id: 1,
        enabled: 1,
        writes_enabled: 0,
        byte_limit: 7000000000,
        entry_limit: 5000,
        near_limit_at: 0,
      },
    ]);
    assert.deepEqual(report.scopes, (await h.db.prepare('SELECT * FROM scopes').all()).results);
    assert.deepEqual(
      Object.fromEntries(
        report.scopes.map((scope: Record<string, unknown>) => [
          scope['scope_id'],
          [scope['charged_bytes'], scope['entry_count'], scope['byte_limit'], scope['entry_limit']],
        ]),
      ),
      {
        test: [2 + 3 + 4 + 7, 3, 8000000000, 20000],
        other: [1, 1, 7000000000, 5000],
      },
    );
    // The deployment's usage is the sum over its namespaces. What the upload in flight reserves
    // is in no namespace's counter.
    assert.deepEqual(report.usage, {
      entries: 4,
      blobs: 1,
      uploads: 1,
      garbage: 1,
      charged_bytes: 17,
      reserved_bytes: 100,
      entry_count: 4,
      // The replaced blob's object and the upload are not due yet.
      cleanup_delay_seconds: 0,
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

test('status reports how long the oldest work that is due has waited for Cron', async () => {
  const h = await harness({ namespaces: ['test', 'other'] });
  const { io, printed } = await deployedOperator(h);
  // The delay that `status` prints now, against the one a test expects: the clock moves on between
  // the statement that ages a row and the report.
  const waits = async (seconds: number, what: string) => {
    await runOperator(['status'], io);
    const { usage } = JSON.parse(printed.pop()!);
    const late = usage.cleanup_delay_seconds - seconds;
    assert.ok(late >= 0 && late < (seconds ? 30 : 1), `${what}: ${usage.cleanup_delay_seconds}`);
  };
  // Cron removes what is due, and the delay is gone.
  const cleaned = async (what: string) => {
    await h.cron();
    await waits(0, `${what}, after Cron`);
  };
  const run = (sql: string) => h.db.prepare(sql).run();
  // An entry expires a retention and a half after its last use, and leaves ten minutes later.
  const gone = 1.5 * 7 * 86400 + 600;
  try {
    await waits(0, 'an empty cache');
    assert.equal(await status(h.store(bytes('A'), bytes('value'))), 200);
    assert.equal(await status(h.store(bytes('B'), bytes('value'))), 200);

    await run(`UPDATE entries SET used_at = unixepoch() - ${gone - 60} WHERE key = X'41'`);
    await waits(0, 'an entry inside its grace period');
    await run(`UPDATE entries SET used_at = unixepoch() - ${gone + 1000} WHERE key = X'41'`);
    await waits(1000, 'an expired entry');
    await cleaned('an expired entry');

    await run('UPDATE scopes SET purged_at = unixepoch() - 540');
    await run('UPDATE entries SET used_at = unixepoch() - 5000');
    await waits(0, 'a purge inside its grace period');
    await run('UPDATE scopes SET purged_at = unixepoch() - 2600');
    await waits(2000, 'a purged entry');
    await cleaned('a purged entry');

    await uploadInFlight(h, 'other', 'stopped');
    await run('UPDATE uploads SET lease_until = unixepoch() - 540');
    await waits(0, 'an upload inside its grace period');
    await run('UPDATE uploads SET lease_until = unixepoch() - 3600');
    await waits(3000, 'an upload whose lease ended');
    await cleaned('an upload whose lease ended');

    await run("INSERT INTO garbage (delete_after, object) VALUES (unixepoch() + 60, 'later')");
    await waits(0, 'an object inside its grace period');
    await run("INSERT INTO garbage (delete_after, object) VALUES (unixepoch() - 4000, 'due')");
    await waits(4000, 'an object');

    // The oldest of several counts.
    await uploadInFlight(h, 'other', 'older');
    await run('UPDATE uploads SET lease_until = unixepoch() - 5600');
    await waits(5000, 'an upload older than an object');
    await cleaned('several');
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
