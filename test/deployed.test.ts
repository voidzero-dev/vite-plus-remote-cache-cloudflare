import assert from 'node:assert/strict';
import { test } from 'vite-plus/test';
import { harness } from './helpers.ts';
import { runSuite } from '../scripts/e2e/suite.ts';
import { retireTestData, seedManual, type Admin } from '../scripts/e2e/fixtures.ts';
import { githubTokens, settingsFrom } from '../scripts/ci.ts';

// The event of a run decides what its token may do. A manual run's is refused, a pull request's
// stores while the namespace takes pull request uploads, and a push's stores.
const modes = [
  { mode: 'manual smoke', event: 'workflow_dispatch', full: false, checks: 10, runs: 2 },
  { mode: 'pull request smoke', event: 'pull_request', full: false, checks: 11, runs: 2 },
  { mode: 'push smoke', event: 'push', full: false, checks: 16, runs: 2 },
  { mode: 'push full', event: 'push', full: true, checks: 17, runs: 1 },
];

for (const { mode, event, full, checks, runs } of modes)
  test(`deployed HTTP suite runs against workerd: ${mode}`, async () => {
    const writes = event === 'push';
    const pullRequest = event === 'pull_request';
    const h = await harness({
      deploymentId: 'suite-local',
      namespaces: ['test', 'other', 'e2e', 'manual'],
    });
    try {
      // Staging turns pull request uploads on for its namespaces.
      for (const scope of ['e2e', 'manual'])
        await h.db
          .prepare(`INSERT INTO scopes
      (scope_id, endpoint, repository, repository_id, repository_owner_id, pull_requests)
      VALUES (?, ?, 'owner/repo', '123', '456', 1)`)
          .bind(scope, `https://cache.example.com/projects/${scope}`)
          .run();
      const admin: Admin = {
        async sql(sql, params = []) {
          // The suite polls with these statements while it waits for Cron.
          if (/^SELECT (seq FROM entries|object FROM garbage) WHERE /.test(sql)) await h.cron();
          return (
            await h.db
              .prepare(sql)
              .bind(...params)
              .all()
          ).results;
        },
        async put(key, value) {
          await h.bucket.put(key, value);
        },
        async delete(key) {
          await h.bucket.delete(key);
        },
        async exists(key) {
          return (await h.bucket.head(key)) !== null;
        },
      };
      // Reuse storage for consecutive smoke runs, including previous test entries.
      for (let attempt = 0; attempt < runs; attempt++) {
        const manual = await seedManual(admin, 'suite-local');
        const report = await runSuite({
          origin: 'https://cache.example.com',
          deployment: 'suite-local',
          admin,
          writes,
          ...(pullRequest ? { pullRequest: 'feature/cache' } : {}),
          full,
          cron: full,
          cronTimeoutMs: 5000,
          pollMs: 1,
          token: (aud) =>
            h.token({
              aud,
              event_name: event,
              ...(pullRequest
                ? { ref: 'refs/pull/718/merge', head_ref: 'feature/cache', base_ref: 'main' }
                : {}),
            }),
          async request(url, init) {
            // Serialize Node FormData before crossing Miniflare's fetch implementation.
            const request = new Request(url, init);
            const response = await h.mf.dispatchFetch(url, {
              method: request.method,
              headers: Object.fromEntries(request.headers),
              ...(request.method === 'GET' ? {} : { body: await request.arrayBuffer() }),
            });
            return new Response(await response.arrayBuffer(), {
              status: response.status,
              headers: response.headers,
            });
          },
        });
        assert.equal(report.results.length, checks);
        assert.ok(report.results.every((result) => result.status === 'passed'));
        assert.equal(
          report.results.some((result) => result.name.startsWith('real Cron')),
          full,
        );
        // Retirement expires the suite's entries and keeps the manual fixture.
        await retireTestData(admin);
        assert.deepEqual(
          await admin.sql(
            "SELECT count(*) AS live FROM entries WHERE scope_id IN ('e2e', 'other') AND used_at > 0",
          ),
          [{ live: 0 }],
        );
        assert.ok(await admin.exists(manual.valueObject));
        assert.ok(await admin.exists(manual.blobObject));
        assert.deepEqual(
          await admin.sql('SELECT used_at > 0 AS live FROM entries WHERE value_object = ?', [
            manual.valueObject,
          ]),
          [{ live: 1 }],
        );
      }
      // Cron removes what the runs retired and what their refused stores left, once the grace
      // periods end. The namespace then holds no object and is charged for nothing.
      for (let run = 0; run < 8; run++) {
        await h.db.batch([
          h.db.prepare('UPDATE uploads SET lease_until = 0'),
          h.db.prepare('UPDATE garbage SET delete_after = 0'),
        ]);
        await h.cron();
      }
      assert.deepEqual(
        await admin.sql("SELECT charged_bytes, entry_count FROM scopes WHERE scope_id = 'e2e'"),
        [{ charged_bytes: 0, entry_count: 0 }],
      );
      assert.deepEqual((await h.bucket.list({ prefix: 'v2_/e2e/' })).objects, []);
    } finally {
      await h.close();
    }
  });

test('CI shares persistent staging across events and only permits writes on default-branch pushes', () => {
  const env = {
    REMOTE_CACHE_WORKERS_SUBDOMAIN: 'example',
    GITHUB_REPOSITORY: 'owner/repo',
    GITHUB_REPOSITORY_ID: '123',
    REMOTE_CACHE_SOURCE_SHA: 'a'.repeat(40),
    GITHUB_RUN_ID: '42',
    GITHUB_RUN_ATTEMPT: '2',
    REMOTE_CACHE_DEFAULT_BRANCH: 'main',
    GITHUB_REF: 'refs/heads/main',
    GITHUB_EVENT_NAME: 'push',
  };
  const main = settingsFrom(env);
  assert.equal(main.name, 'vp-cache-ci-staging');
  assert.equal(main.origin, 'https://vp-cache-ci-staging.example.workers.dev');
  assert.equal(main.writes, true);
  assert.equal(main.profile, 'free');
  assert.equal(settingsFrom({ ...env, REMOTE_CACHE_PROFILE: '' }).profile, 'free');
  for (const profile of ['free', 'paid'])
    assert.equal(settingsFrom({ ...env, REMOTE_CACHE_PROFILE: profile }).profile, profile);
  assert.throws(() => settingsFrom({ ...env, REMOTE_CACHE_PROFILE: 'invalid' }), /free or paid/);
  for (const override of [
    { GITHUB_EVENT_NAME: 'workflow_dispatch' },
    { GITHUB_EVENT_NAME: 'pull_request', GITHUB_REF: 'refs/pull/718/merge' },
    { GITHUB_EVENT_NAME: 'pull_request', GITHUB_REF: 'refs/pull/719/merge' },
  ]) {
    const settings = settingsFrom({ ...env, ...override });
    assert.equal(settings.name, main.name);
    assert.equal(settings.origin, main.origin);
    assert.equal(settings.writes, false);
  }
  const retry = settingsFrom({ ...env, GITHUB_RUN_ATTEMPT: '3' });
  assert.equal(retry.origin, main.origin);
  assert.notEqual(retry.deployment, main.deployment);
  assert.equal(
    settingsFrom({ ...env, REMOTE_CACHE_RESOURCE_PREFIX: 'custom-ci' }).name,
    'custom-ci-staging',
  );
  assert.throws(() => settingsFrom({ ...env, REMOTE_CACHE_RESOURCE_PREFIX: 'production' }));
  for (const GITHUB_EVENT_NAME of ['push', 'workflow_dispatch'])
    assert.throws(() =>
      settingsFrom({ ...env, GITHUB_EVENT_NAME, GITHUB_REF: 'refs/heads/feature' }),
    );
  assert.throws(() => settingsFrom({ ...env, GITHUB_EVENT_NAME: 'pull_request_target' }));
});

test('OIDC requests use only GitHub, reject redirects, and reuse tokens only for the same audience', async () => {
  const calls: { url: string; init?: RequestInit }[] = [];
  const request: typeof fetch = async (url, init) => {
    const requestUrl = url instanceof Request ? url.url : String(url);
    calls.push({ url: requestUrl, init });
    return new Response(JSON.stringify({ value: 'signed-token' }));
  };
  const env = {
    ACTIONS_ID_TOKEN_REQUEST_URL: 'https://run-actions.example.actions.githubusercontent.com/token',
    ACTIONS_ID_TOKEN_REQUEST_TOKEN: 'runner-credential',
  };
  const token = githubTokens(env, request);
  await token('https://cache.example/projects/e2e');
  await token('https://cache.example/projects/e2e');
  await token('https://cache.example/projects/other');
  assert.equal(calls.length, 2);
  assert.equal(
    new URL(calls[0]!.url).searchParams.get('audience'),
    'https://cache.example/projects/e2e',
  );
  assert.equal(calls[0]!.init?.redirect, 'error');
  await assert.rejects(
    githubTokens(
      { ...env, ACTIONS_ID_TOKEN_REQUEST_URL: 'https://attacker.example/token' },
      request,
    )('audience'),
  );
  assert.equal(calls.length, 2);
});
