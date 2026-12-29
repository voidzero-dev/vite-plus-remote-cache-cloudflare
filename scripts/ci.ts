import assert from 'node:assert/strict';
import { appendFile, mkdir, writeFile } from 'node:fs/promises';
import { URL, pathToFileURL } from 'node:url';
import { encode } from 'cborg';
import {
  deployTarget,
  reportDeployment,
  runContext,
  type Deployment,
  type RunContext,
  type Target,
} from './ci/deploy.ts';
import { CHECK_HEADER, cpuLines, leave, startTail, summarize, type Tail } from './ci/cpu.ts';
import { productionTarget } from './ci/production.ts';
import { removeDeployment, type Objects } from './ci/remove.ts';
import { ApiError, operatorIO, query, runOperator, type Config } from './operator.ts';
import { retireTestData, seedManual, type Admin } from './e2e/fixtures.ts';
import { failureDetail, runSuite, type Report } from './e2e/suite.ts';
import { readJson, readStart } from './http.ts';

const resultsDir = new URL('../e2e-results/', import.meta.url);

interface Settings extends RunContext {
  name: string;
  subdomain: string;
  origin: string;
  // Whether the run's own token stores: a push to the default branch, or a pull request on a
  // deployment of its own.
  writes: boolean;
  profile: 'free' | 'paid';
  // The number of the pull request whose run deploys to a Worker, a database and a bucket of its
  // own, and removes them. The workflow sets it for a pull request whose `migrations/` differs
  // from the default branch's: the pull request changes the directory, one that it is stacked on
  // does, or the default branch has a migration that this branch lacks. Staging has one database,
  // shared by the default branch and every pull request, and takes the default branch's
  // migrations only.
  isolated?: number;
}

export function settingsFrom(env: Record<string, string | undefined>): Settings {
  const profile = env['REMOTE_CACHE_PROFILE'] || 'free';
  if (profile !== 'free' && profile !== 'paid')
    throw new Error('Set REMOTE_CACHE_PROFILE to free or paid');
  const prefix = env['REMOTE_CACHE_RESOURCE_PREFIX'] || 'vp-cache-ci';
  if (!/^[a-z0-9][a-z0-9-]{0,30}-ci$/.test(prefix))
    throw new Error(
      'The resource prefix must end in -ci and contain at most 34 lowercase letters, digits, or hyphens',
    );
  const subdomain = env['REMOTE_CACHE_WORKERS_SUBDOMAIN'];
  if (!subdomain || !/^[a-z0-9][a-z0-9-]{0,62}$/.test(subdomain))
    throw new Error(
      'Set REMOTE_CACHE_WORKERS_SUBDOMAIN to the account subdomain, without workers.dev',
    );
  const context = runContext(env);
  const defaultBranch = env['REMOTE_CACHE_DEFAULT_BRANCH'];
  if (!['pull_request', 'push', 'workflow_dispatch'].includes(context.event))
    throw new Error('Unsupported staging deployment event');
  const onDefaultBranch = context.ref === `refs/heads/${defaultBranch}`;
  if (context.event !== 'pull_request' && !onDefaultBranch)
    throw new Error('Push and manual staging deployments require the default branch');
  const number = env['REMOTE_CACHE_ISOLATED_PR'];
  if (number && (!/^[1-9][0-9]{0,6}$/.test(number) || context.event !== 'pull_request'))
    throw new Error("A deployment of its own belongs to a pull request's run and its number");
  const isolated = number ? Number(number) : undefined;
  const name = isolated === undefined ? `${prefix}-staging` : `${prefix}-pr${isolated}`;
  // On a deployment of its own a pull request's token stores: the namespaces take pull request
  // uploads, and no other run shares the data.
  const writes = (context.event === 'push' && onDefaultBranch) || isolated !== undefined;
  return {
    ...context,
    name,
    subdomain,
    origin: `https://${name}.${subdomain}.workers.dev`,
    writes,
    profile,
    ...(isolated === undefined ? {} : { isolated }),
  };
}

function checkConfig(config: Config, settings: Settings): void {
  if (
    config.name !== settings.name ||
    config.r2_buckets[0]?.bucket_name !== settings.name ||
    config.d1_databases[0]?.database_name !== settings.name
  )
    throw new Error('CI can only operate on its dedicated staging resources');
}

async function checkAccountOrigin(settings: Settings): Promise<void> {
  const account = (await operatorIO.api('/workers/subdomain')) as { subdomain: string };
  assert.equal(
    new URL(settings.origin).hostname,
    `${settings.name}.${account.subdomain}.workers.dev`,
    'The configured Workers subdomain must belong to the authenticated Cloudflare account',
  );
}

// The authenticated object API behind `cf r2 objects`, for the deployment's bucket. Binary
// responses cannot pass through the operator's JSON API adapter.
// - `rest` follows the bucket's objects in the URL, and `named` is the part of it that an error
//   states.
// - With `allowMissing` a `404` is an answer.
function bucketApi(config: Config) {
  const account = process.env['CLOUDFLARE_ACCOUNT_ID'];
  const token = process.env['CLOUDFLARE_API_TOKEN'];
  if (!account || !/^[a-f0-9]{32}$/.test(account) || !token)
    throw new Error('Cloudflare staging credentials are required');
  const objects = `/r2/buckets/${config.r2_buckets[0]!.bucket_name}/objects`;
  return async function call(
    method: string,
    rest: string,
    options: { body?: Uint8Array; named?: string; allowMissing?: boolean } = {},
  ): Promise<Response> {
    const response = await fetch(
      `https://api.cloudflare.com/client/v4/accounts/${account}${objects}${rest}`,
      {
        method,
        headers: { Authorization: `Bearer ${token}` },
        ...(options.body === undefined ? {} : { body: options.body }),
        redirect: 'error',
        signal: AbortSignal.timeout(60000),
      },
    );
    if (!response.ok && !(options.allowMissing && response.status === 404))
      throw new ApiError(
        response.status,
        `${method} ${objects}${options.named ?? ''}`,
        await readStart(response),
      );
    return response;
  };
}

export function cloudflareAdmin(config: Config): Admin {
  const call = bucketApi(config);
  async function object(key: string, method: string, body?: Uint8Array) {
    if (!/^v2_\/(e2e|other|manual)\/[a-f0-9-]{36}\/(value|blob)$/.test(key))
      throw new Error('Invalid fixture object key');
    const path = `/${key}`;
    const response = await call(method, path, { body, named: path, allowMissing: true });
    await response.body?.cancel();
    return response.status !== 404;
  }
  return {
    sql: (sql, params = []) => query(operatorIO, config, sql, params),
    async put(key, value) {
      if (!(await object(key, 'PUT', value))) throw new Error('Fixture bucket is missing');
    },
    async delete(key) {
      await object(key, 'DELETE');
    },
    exists: (key) => object(key, 'GET'),
    list: () => cloudflareObjects(config).list(),
  };
}

// Every object of the deployment's bucket, through the authenticated Cloudflare API.
export function cloudflareObjects(config: Config): Objects {
  const call = bucketApi(config);
  return {
    async list() {
      const keys: string[] = [];
      const seen = new Set<string>();
      let cursor: string | undefined;
      // A page holds 1,000 keys. A cursor is followed while it is new, for 100 pages at most.
      do {
        if (cursor) seen.add(cursor);
        const query = new URLSearchParams({ per_page: '1000', ...(cursor ? { cursor } : {}) });
        const page = (await readJson(
          await call('GET', `?${query.toString()}`),
          4 * 1024 * 1024,
          'The object list exceeds its limit',
        )) as { result?: { key?: unknown }[]; result_info?: { cursor?: unknown } };
        const found = (page.result ?? []).flatMap((object) =>
          typeof object.key === 'string' ? [object.key] : [],
        );
        keys.push(...found);
        const next = page.result_info?.cursor;
        cursor =
          found.length && typeof next === 'string' && next && !seen.has(next) ? next : undefined;
      } while (cursor && seen.size < 100);
      return keys;
    },
    async delete(key) {
      const path = `/${key.split('/').map(encodeURIComponent).join('/')}`;
      const response = await call('DELETE', path, { allowMissing: true });
      await response.body?.cancel();
    },
  };
}

export function githubTokens(
  env: Record<string, string | undefined>,
  request: typeof fetch = fetch,
): (audience: string) => Promise<string> {
  const cached = new Map<string, { token: string; until: number }>();
  return async function token(audience: string): Promise<string> {
    const previous = cached.get(audience);
    if (previous && previous.until > Date.now()) return previous.token;
    const raw = env['ACTIONS_ID_TOKEN_REQUEST_URL'];
    const credential = env['ACTIONS_ID_TOKEN_REQUEST_TOKEN'];
    if (!raw || !credential) throw new Error('The e2e job requires id-token: write');
    const url = new URL(raw);
    if (
      url.protocol !== 'https:' ||
      !url.hostname.endsWith('.actions.githubusercontent.com') ||
      url.username ||
      url.password ||
      url.port
    )
      throw new Error('Unexpected GitHub OIDC request URL');
    url.searchParams.set('audience', audience);
    const response = await request(url, {
      headers: { Authorization: `Bearer ${credential}` },
      redirect: 'error',
      signal: AbortSignal.timeout(15000),
    });
    if (!response.ok) {
      await response.body?.cancel();
      throw new Error('GitHub OIDC request failed');
    }
    const data = (await readJson(response, 32768, 'OIDC response exceeds its limit')) as {
      value?: unknown;
    };
    if (typeof data.value !== 'string' || data.value.length > 16384)
      throw new Error('Invalid GitHub OIDC response');
    cached.set(audience, { token: data.value, until: Date.now() + 180000 });
    return data.value;
  };
}

// Shared staging, or a pull request's own deployment: the verification namespaces, with the policy
// and the counters that every run starts from.
export function stagingTarget(settings: Settings): Target {
  return {
    name: settings.name,
    subdomain: settings.subdomain,
    profile: settings.profile,
    bindings: { e2e: settings.repository },
    setupArgs: ['--retention-days', '1', '--byte-limit', '2000000000', '--entry-limit', '1000'],
    async prepare(config, io) {
      checkConfig(config, settings);
      // The suite waits for several Cron runs on a deployment of the pull request's own, so they
      // come every minute there. The template's schedule is every five.
      if (settings.isolated !== undefined) config.triggers = { crons: ['* * * * *'] };
      const existing = await query(
        io,
        config,
        'SELECT scope_id, repository_id, endpoint FROM scopes',
      );
      if (
        existing.some(
          (scope) =>
            !['e2e', 'other', 'manual', 'limited'].includes(String(scope['scope_id'])) ||
            scope['repository_id'] !== settings.repositoryId ||
            scope['endpoint'] !== `${settings.origin}/projects/${String(scope['scope_id'])}`,
        )
      )
        throw new Error('CI resources must contain only this repository’s verification namespaces');
      // `limited` holds no data: it takes the flood of the check of the read limit.
      for (const scope of ['other', 'manual', 'limited'])
        await query(
          io,
          config,
          `INSERT INTO scopes
    (scope_id, endpoint, repository, repository_id, repository_owner_id, retention_seconds)
    SELECT ?, ?, repository, repository_id, repository_owner_id, 86400 FROM scopes WHERE scope_id = 'e2e'
    ON CONFLICT(scope_id) DO NOTHING`,
          [scope, `${settings.origin}/projects/${scope}`],
        );
      // Recover policy changes left by an interrupted e2e run. These resources belong to CI only.
      await query(io, config, 'UPDATE deployment SET enabled = 1, writes_enabled = 1');
      // A namespace takes no pull request uploads by default. PR runs check that a pull request
      // token stores, and that it can't once the namespace turns them off, so turn them on.
      // `seed` charges a namespace in one call and inserts the rows in later ones. A run that
      // stopped in between left the counters too high for good, so set them from the rows.
      await query(
        io,
        config,
        `UPDATE scopes SET enabled = 1, writes_enabled = 1, pull_requests = 1,
    byte_limit = 2000000000, entry_limit = 1000,
    (entry_count, charged_bytes) = (SELECT count(*), coalesce(sum(value_size), 0) +
      (SELECT coalesce(sum(size), 0) FROM blobs WHERE blobs.scope_id = scopes.scope_id)
      FROM entries WHERE entries.scope_id = scopes.scope_id)`,
      );
    },
  };
}

async function deploy(settings: Settings): Promise<Deployment> {
  const result = await deployTarget(stagingTarget(settings), settings);
  const fixture = await seedManual(cloudflareAdmin(result.config), settings.deployment);
  await mkdir(resultsDir, { recursive: true });
  await writeFile(new URL('manual-fetch.cbor', resultsDir), encode({ keys: [fixture.key] }));
  await writeFile(
    new URL('manual-manifest.json', resultsDir),
    JSON.stringify(
      {
        deployment: settings.deployment,
        source_sha: settings.sha,
        endpoint: `${settings.origin}/projects/manual`,
        blob_url: `${settings.origin}/projects/manual/blob/${fixture.blobName}`,
        value_utf8: Buffer.from(fixture.value).toString(),
        blob_utf8: Buffer.from(fixture.blob!).toString(),
      },
      null,
      2,
    ) + '\n',
  );
  if (process.env['GITHUB_OUTPUT'])
    await appendFile(
      process.env['GITHUB_OUTPUT'],
      `endpoint=${settings.origin}/projects/manual\ndeployment=${settings.deployment}\n`,
    );
  return result;
}

async function verify(settings: Settings): Promise<void> {
  await checkAccountOrigin(settings);
  const config = await operatorIO.readConfig();
  checkConfig(config, settings);
  const admin = cloudflareAdmin(config);
  // The limit that setup wrote for the deployed Worker. A deployment without one has no check.
  const limit = config.ratelimits?.find((entry) => entry.name === 'READS')?.simple.limit;
  let report: Report | undefined;
  await mkdir(resultsDir, { recursive: true });
  // The CPU time of each invocation comes from the Worker's tail. The run goes on without one.
  let tail: Tail | undefined;
  let unavailable = '';
  try {
    tail = await startTail(operatorIO, settings.name);
  } catch (error) {
    unavailable =
      error instanceof ApiError ? `the tail got HTTP ${error.status}` : 'the tail did not connect';
  }
  // The check in progress, counted from 1, and the requests the run sent for each check. Each
  // request names its check in a header, which the tail's event carries.
  let current = 1;
  const sent = new Map<number, number>();
  try {
    await runSuite({
      origin: settings.origin,
      deployment: settings.deployment,
      admin,
      request(url, init) {
        sent.set(current, (sent.get(current) ?? 0) + 1);
        const headers = new Headers(init?.headers);
        headers.set(CHECK_HEADER, String(current));
        return fetch(url, { ...init, headers });
      },
      token: githubTokens(process.env),
      writes: settings.writes,
      ...(settings.event === 'pull_request' && process.env['GITHUB_HEAD_REF']
        ? { pullRequest: process.env['GITHUB_HEAD_REF'] }
        : {}),
      // Shared staging has a byte budget and data that other runs use, and its Cron runs every five
      // minutes. So the maximum payloads, a purge and the wait for Cron belong to a deployment of
      // the pull request's own.
      ...(settings.isolated === undefined
        ? {}
        : { own: { operate: (args) => runOperator(args, operatorIO) } }),
      // The deployment is a moment old. For about half a minute an edge server can still answer
      // with the previous one, or in the place of a Worker that was just created.
      settleMs: 30000,
      ...(limit === undefined ? {} : { readLimit: limit }),
      async record(value) {
        report = value;
        current = value.results.length + 1;
        await writeFile(new URL('report.json', resultsDir), JSON.stringify(report, null, 2) + '\n');
      },
    });
  } finally {
    try {
      await retireTestData(admin);
    } finally {
      // The report says what the tail saw, whether the checks passed or one failed. It fails no
      // run: a number over the allowance is for a person to read.
      let lines = ['CPU time on Cloudflare: not measured (the report failed)'];
      try {
        const names = report?.results.map((result) => result.name) ?? [];
        const total = [...sent.values()].reduce((sum, count) => sum + count, 0);
        const cpu = tail
          ? summarize(await tail.stop(total), sent, names)
          : { ...summarize({ invocations: [], sampling: false }, sent, names), unavailable };
        await writeFile(new URL('cpu.json', resultsDir), JSON.stringify(cpu, null, 2) + '\n');
        lines = cpuLines(cpu);
      } catch {}
      if (report?.resent)
        lines.push(
          `Cloudflare's edge answered 404 in the Worker's place ${report.resent} times. Those requests went again.`,
        );
      if (report?.left)
        lines.push(
          `The Worker had the row of an upload of ${report.left.length} bytes once ${report.left.sent} of them were sent. Its client left then.`,
        );
      for (const line of lines) console.log(line);
      if (process.env['GITHUB_STEP_SUMMARY'] && report)
        await appendFile(
          process.env['GITHUB_STEP_SUMMARY'],
          `### Remote cache Cloudflare verification\n\nDeployment: \`${settings.deployment}\`\n\n` +
            `Mode: ${report.mode}. Manual endpoint: ${settings.origin}/projects/manual\n\n` +
            report.results.map((result) => `- ${result.status}: ${result.name}`).join('\n') +
            `\n\n${lines.join('\n')}\n`,
        );
    }
  }
}

// Remove the deployment that this pull request's run made for itself, and say what it held.
async function remove(settings: Settings): Promise<void> {
  if (settings.isolated === undefined)
    throw new Error("Only a pull request's own deployment can be removed");
  const lines: string[] = [];
  try {
    const config = await operatorIO.readConfig();
    checkConfig(config, settings);
    await removeDeployment(config, operatorIO, cloudflareObjects(config), (line) => {
      console.log(line);
      lines.push(line);
    });
  } finally {
    if (process.env['GITHUB_STEP_SUMMARY'])
      await appendFile(
        process.env['GITHUB_STEP_SUMMARY'],
        `### Removal of the pull request's own deployment\n\n${
          lines.join('\n') ||
          'Nothing was removed. The next run of this pull request that deploys to resources of its own removes what this one created. If no such run follows, a maintainer deletes it by hand.'
        }\n`,
      );
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  try {
    const [command, target] = process.argv.slice(2);
    if (command === 'deploy' && target === 'staging')
      await reportDeployment(await deploy(settingsFrom(process.env)));
    else if (command === 'deploy' && target === 'production') {
      const context = runContext(process.env);
      await reportDeployment(await deployTarget(productionTarget(context), context));
    } else if (command === 'test') await verify(settingsFrom(process.env));
    else if (command === 'remove') await remove(settingsFrom(process.env));
    else throw new Error('Use deploy staging, deploy production, test, or remove');
  } catch (error) {
    console.error(error instanceof Error ? error.message : 'Cloudflare CI failed');
    // What a failed check of the deployed suite got, and where.
    const detail = failureDetail(error);
    if (detail) console.error(detail);
    process.exitCode = 1;
  }
  // A tail's connection can keep the process running after its command finished.
  await leave();
}
