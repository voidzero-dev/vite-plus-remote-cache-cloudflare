import { spawn } from 'node:child_process';
import { readdir, readFile, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { dirname, join } from 'node:path';
import { fileURLToPath, pathToFileURL, URL } from 'node:url';
import { parseArgs } from 'node:util';
import { parse, type ParseError } from 'jsonc-parser';
import { readJson, readStart } from './http.ts';
import {
  GRACE_SECONDS,
  KEPT,
  limitsFrom,
  OBJECT_AGE_SECONDS,
  OBJECT_PREFIX,
  objectAge,
} from '../src/limits.ts';

const root = fileURLToPath(new URL('../', import.meta.url));
const configPath = join(root, 'wrangler.operator.json');
const require = createRequire(import.meta.url);
// `--mode operator` makes cloudflare.config.ts read wrangler.operator.json. `--force` keeps the
// `wrangler deploy` behavior: without it a non-interactive `cf deploy` stops when the Worker was
// last changed in the dashboard or through the API.
const deployCommand = ['deploy', '--mode', 'operator', '--force'];
// `cf` addresses D1 by database ID and applies migrations to the remote database by default.
const migrateCommand = (config: Config) => {
  const database = config.d1_databases[0]!;
  return ['d1', 'migrations', 'apply', database.database_id, '--dir', database.migrations_dir];
};

export async function readTemplate(): Promise<Config> {
  const errors: ParseError[] = [];
  const config = parse(await readFile(join(root, 'wrangler.jsonc'), 'utf8'), errors, {
    allowTrailingComma: true,
  });
  if (errors.length) throw new Error('Invalid Wrangler JSONC template');
  return config;
}

export interface OperatorIO {
  api(path: string, method?: string, body?: unknown): Promise<unknown>;
  github(repository: string): Promise<unknown>;
  cf(args: string[]): Promise<void>;
  readConfig(): Promise<Config>;
  writeConfig(config: Config): Promise<void>;
  lifecycle(bucket: string, rules: unknown): Promise<void>;
  print(message: string): void;
}
export type Config = {
  name: string;
  main: string;
  compatibility_date: string;
  compatibility_flags: string[];
  workers_dev: boolean;
  preview_urls: boolean;
  routes?: { pattern: string; custom_domain: boolean }[];
  observability: { enabled: boolean; head_sampling_rate: number };
  triggers: { crons: string[] };
  d1_databases: {
    binding: string;
    database_name: string;
    database_id: string;
    migrations_dir: string;
  }[];
  r2_buckets: { binding: string; bucket_name: string }[];
  // The `READS` limit on reads without a token of the repository. Absent: no limit.
  ratelimits?: { name: string; namespace_id: string; simple: { limit: number; period: 10 | 60 } }[];
  vars: Record<string, string>;
};

function object(value: unknown): Record<string, unknown> {
  if (!value || typeof value !== 'object' || Array.isArray(value))
    throw new Error('Invalid API response');
  return value as Record<string, unknown>;
}
function text(value: unknown): string {
  if (typeof value !== 'string' || !value) throw new Error('Expected a nonempty string');
  return value;
}
function positive(value: string | undefined, fallback: number): number {
  const number = value === undefined ? fallback : Number(value);
  if (!Number.isSafeInteger(number) || number <= 0) throw new Error('Expected a positive integer');
  return number;
}
function optionalPositive(value: string | undefined): number | null {
  return value ? positive(value, 1) : null;
}
// How many entries of a key a namespace keeps, the most recently used ones. A fetch reads up to
// this many values per key.
function entriesPerKey(value: string | undefined): number | null {
  if (value === undefined) return null;
  const number = positive(value, 1);
  if (number > 16) throw new Error('A namespace keeps at most 16 entries per key');
  return number;
}
// What `--anonymous-reads` asks for: a number of keys a minute, `null` for no limit, or
// `undefined` to keep the template's.
function anonymousReads(value: string | undefined): number | null | undefined {
  if (value === undefined || value === '') return undefined;
  if (value === 'off') return null;
  const number = Number(value);
  if (!/^[1-9][0-9]*$/.test(value) || number > 1_000_000)
    throw new Error('Use off or a number of keys a minute, at most 1000000');
  return number;
}
// A rate limit's namespace is an integer of the account's choosing, and limits that share one
// share their counts. Each deployment gets its own, from its name.
function limitNamespace(name: string): string {
  let hash = 0x811c9dc5;
  for (const byte of new TextEncoder().encode(name))
    hash = Math.imul(hash ^ byte, 0x01000193) >>> 0;
  return String((hash % 2_000_000_000) + 1);
}
// The limit of a deployment whose operator chose none: the template's, in keys a minute, or `null`
// for no limit. The template of a repository that Deploy to Cloudflare created is that repository's
// own, and one from before the limit has neither setting. It gets the limit that the docs state.
function defaultReads(template: Config): number | null {
  const limit = template.ratelimits?.find((entry) => entry.name === 'READS')?.simple.limit;
  if (limit) return limit;
  const chosen = anonymousReads(template.vars['CACHE_ANONYMOUS_READS']);
  return chosen === undefined ? 6000 : chosen;
}
// The limit on reads without a token of the repository, `null` for none: the Worker's binding, and
// the variable that states it.
function limitReads(config: Config, limit: number | null): void {
  if (limit === null) delete config.ratelimits;
  else
    config.ratelimits = [
      { name: 'READS', namespace_id: limitNamespace(config.name), simple: { limit, period: 60 } },
    ];
  config.vars['CACHE_ANONYMOUS_READS'] = limit === null ? 'off' : String(limit);
}
// The Worker answers every request with `500` under a `LIMITS` that it refuses. A deployment with
// one stops before its migration, which has no way back.
function requireLimits(config: Config): void {
  try {
    // A configuration without the variable deploys an empty one, which the Worker refuses too.
    limitsFrom(config.vars['LIMITS'] ?? '');
  } catch (error) {
    throw new Error(
      'This version refuses the `LIMITS` variable. Set it to `{}`, or to names and values that "Limits and authorization" in docs/README.md allows.',
      { cause: error },
    );
  }
}
function toggle(value: string | undefined): number | null {
  if (value === undefined) return null;
  if (value !== 'on' && value !== 'off') throw new Error('Use on or off');
  return Number(value === 'on');
}
function identifier(value: string | undefined): string {
  if (!value || !/^[a-z0-9][a-z0-9-]{0,62}$/.test(value))
    throw new Error('Use a lowercase name with letters, digits, and hyphens (1–63 characters)');
  return value;
}

export interface Repository {
  name: string;
  id: string;
  owner: string;
}

export async function resolveRepository(
  io: Pick<OperatorIO, 'github'>,
  name: string,
): Promise<Repository> {
  if (!/^[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+$/.test(name)) throw new Error('Use owner/repository');
  const repo = object(await io.github(name));
  if (repo['private'] !== false || repo['visibility'] !== 'public')
    throw new Error('Only public repositories can publish');
  const owner = object(repo['owner']);
  if (!Number.isSafeInteger(repo['id']) || !Number.isSafeInteger(owner['id']))
    throw new Error('Invalid GitHub IDs');
  return {
    name: text(repo['full_name']),
    id: String(repo['id']),
    owner: String(owner['id']),
  };
}

export async function query(
  io: OperatorIO,
  config: Config,
  sql: string,
  params: (string | number | null)[] = [],
): Promise<Record<string, unknown>[]> {
  const result = await io.api(`/d1/database/${config.d1_databases[0]!.database_id}/query`, 'POST', {
    sql,
    params,
  });
  if (!Array.isArray(result) || result.some((row) => object(row)['success'] !== true))
    throw new Error('D1 query failed');
  return result.flatMap((row) => {
    const rows = object(row)['results'];
    if (!Array.isArray(rows)) throw new Error('Invalid D1 results');
    return rows.map(object);
  });
}

async function hasTable(io: OperatorIO, config: Config, name: string): Promise<boolean> {
  const tables = await query(
    io,
    config,
    "SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?",
    [name],
  );
  return tables.length > 0;
}

// Stop when the database lacks a migration of this checkout. This version's Worker answers `503` on
// an older schema, and its lifecycle rules delete the objects that an earlier Worker still serves.
// - `cf d1 migrations apply` asks first, and exits with 0 when the answer is No.
// - `cf` records each file it applied by its name in the table `d1_migrations`, as `wrangler` does.
async function requireMigrations(
  io: OperatorIO,
  config: Config,
  remedy = 'Run `pnpm operator upgrade`',
): Promise<void> {
  const directory = join(root, config.d1_databases[0]!.migrations_dir);
  const files = (await readdir(directory)).filter((name) => name.endsWith('.sql')).sort();
  const applied = new Set(
    (await hasTable(io, config, 'd1_migrations'))
      ? (await query(io, config, 'SELECT name FROM d1_migrations')).map((row) => row['name'])
      : [],
  );
  const missing = files.filter((name) => !applied.has(name));
  if (missing.length)
    throw new Error(
      `The database lacks ${missing.join(', ')}. ${remedy} and confirm the migration.`,
    );
}

async function exists(io: OperatorIO, path: string): Promise<boolean> {
  try {
    await io.api(path);
    return true;
  } catch (error) {
    if (error instanceof ApiError && error.status === 404) return false;
    throw error;
  }
}

// The bucket's rules, from each namespace's retention in seconds. This version's objects live
// under `OBJECT_PREFIX` and the namespace's name.
// - The first rule covers the whole bucket and aborts multipart uploads left unfinished a day ago.
//   A store starts none: the rule is for those of a Worker of an earlier version.
// - A namespace's first rule deletes its objects at `objectAge`: 90 days after their creation, or
//   two days past the time an unused entry exists when that is longer, which is a retention and a
//   half: past 90 days from a retention of 59 days. Cron deletes the objects of entries that leave, and this
//   rule is the backstop for an object that no row names. It also takes the objects of entries
//   still in use: the Worker drops an entry or a blob whose object is gone, and the next store
//   writes it again.
// - A namespace's second rule deletes the day-old objects of earlier versions, whose keys were
//   `<namespace>/<id>/...`. The migration emptied their records.
// - The last rule covers the whole bucket, at the longest age that a namespace's first rule gives,
//   or 90 days without a namespace. It is for the objects of a namespace that the database doesn't
//   name, such as one registered after the point that D1 was restored to: no other rule matches
//   them, and no row leads Cron to them. R2 deletes an object at the earliest age of the rules that
//   match it, and a namespace's own rules never give a later one, so this rule changes nothing for
//   a namespace that the database names.
export function lifecycleRules(retentions: Record<string, number>) {
  const namespaces = Object.keys(retentions);
  const longest = Math.max(OBJECT_AGE_SECONDS, ...Object.values(retentions).map(objectAge));
  return {
    rules: [
      {
        id: 'remote-cache-multipart-uploads',
        enabled: true,
        conditions: { prefix: '' },
        abortMultipartUploadsTransition: { condition: { type: 'Age', maxAge: 86400 } },
      },
      ...namespaces.map((namespace) => ({
        id: `remote-cache-object-age-${namespace}`,
        enabled: true,
        conditions: { prefix: `${OBJECT_PREFIX}${namespace}/` },
        deleteObjectsTransition: {
          condition: { type: 'Age', maxAge: objectAge(retentions[namespace]!) },
        },
      })),
      ...namespaces.map((namespace) => ({
        id: `remote-cache-earlier-versions-${namespace}`,
        enabled: true,
        conditions: { prefix: `${namespace}/` },
        deleteObjectsTransition: { condition: { type: 'Age', maxAge: 86400 } },
      })),
      {
        id: 'remote-cache-object-age',
        enabled: true,
        conditions: { prefix: '' },
        deleteObjectsTransition: { condition: { type: 'Age', maxAge: longest } },
      },
    ],
  };
}

// Teardown's one rule for the whole bucket. R2 deletes every object a day after its creation and
// aborts every multipart upload a day after its start, so the bucket empties with no row read or
// written and without Cron. R2 deletes a bucket only when it holds neither.
export function teardownRules() {
  return {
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
}

// The retention of each namespace in seconds.
async function readRetentions(io: OperatorIO, config: Config): Promise<Record<string, number>> {
  const scopes = await query(
    io,
    config,
    'SELECT scope_id, retention_seconds FROM scopes ORDER BY scope_id',
  );
  const retentions: Record<string, number> = {};
  for (const row of scopes) {
    const retention = row['retention_seconds'];
    if (typeof retention !== 'number' || !Number.isSafeInteger(retention) || retention <= 0)
      throw new Error('Invalid retention');
    retentions[text(row['scope_id'])] = retention;
  }
  return retentions;
}

// Install the rules for the namespaces' retentions. `atLeast` names a retention that a namespace
// is about to get: its rule, and the age limit of the whole bucket, are written for the longer of
// the two.
async function updateLifecycle(
  io: OperatorIO,
  config: Config,
  atLeast?: { namespace: string; retention: number },
): Promise<void> {
  const retentions = await readRetentions(io, config);
  if (atLeast && atLeast.namespace in retentions)
    retentions[atLeast.namespace] = Math.max(retentions[atLeast.namespace]!, atLeast.retention);
  await io.lifecycle(config.r2_buckets[0]!.bucket_name, lifecycleRules(retentions));
}

// Deploy the Worker with every namespace that the database has. Each one gets its lifecycle rule
// before the Worker takes a store for it. The file's own list can be empty: a setup that stopped
// after it wrote the file left it without namespaces.
export async function deployWorker(io: OperatorIO, config: Config): Promise<void> {
  const retentions = await readRetentions(io, config);
  config.vars['NAMESPACES'] = JSON.stringify(Object.keys(retentions));
  await io.writeConfig(config);
  await io.lifecycle(config.r2_buckets[0]!.bucket_name, lifecycleRules(retentions));
  await io.cf(deployCommand);
}

async function findDatabase(
  io: OperatorIO,
  name: string,
): Promise<Record<string, unknown> | undefined> {
  const databases = await io.api(`/d1/database?name=${encodeURIComponent(name)}&per_page=100`);
  if (!Array.isArray(databases)) throw new Error('Invalid D1 list');
  return databases.map(object).find((database) => database['name'] === name);
}

async function ensurePrivateBucket(io: OperatorIO, name: string, create = true): Promise<void> {
  try {
    const bucket = object(await io.api(`/r2/buckets/${name}`));
    if (bucket['storage_class'] && bucket['storage_class'] !== 'Standard')
      throw new Error('Use an R2 Standard bucket');
  } catch (error) {
    if (!create || !(error instanceof ApiError) || error.status !== 404) throw error;
    await io.cf(['r2', 'buckets', 'create', '--name', name, '--storage-class', 'Standard']);
  }
  // Refuse to adopt a bucket with public custom domains, then disable r2.dev.
  const domains = object(await io.api(`/r2/buckets/${name}/domains/custom`));
  if (!Array.isArray(domains['domains']) || domains['domains'].length)
    throw new Error('Remove R2 public custom domains before setup');
  await io.api(`/r2/buckets/${name}/domains/managed`, 'PUT', { enabled: false });
}

// The options that each command reads. One that a command would ignore is refused: `bind` with
// `--writes off` would otherwise register a namespace that takes writes.
const OPTIONS: Record<string, readonly string[]> = {
  setup: [
    'name',
    'namespace',
    'repo',
    'origin',
    'profile',
    'retention-days',
    'byte-limit',
    'entry-limit',
    'entries-per-key',
    'pull-requests',
    'anonymous-reads',
  ],
  bind: ['namespace', 'repo'],
  policy: [
    'namespace',
    'enabled',
    'writes',
    'pull-requests',
    'retention-days',
    'byte-limit',
    'entry-limit',
    'entries-per-key',
  ],
  deployment: ['enabled', 'writes', 'byte-limit', 'entry-limit'],
  status: [],
  upgrade: [],
  purge: ['namespace', 'confirm'],
  teardown: ['confirm'],
};
function requireOptions(command: string, given: string[]): void {
  const known = OPTIONS[command]!;
  const unknown = given.filter((option) => !known.includes(option));
  if (!unknown.length) return;
  if (unknown.includes('anonymous-reads'))
    throw new Error('--anonymous-reads belongs to setup: the limit is part of the deployment');
  const settings = OPTIONS['policy']!.filter((option) => option !== 'namespace');
  throw new Error(
    `\`${command}\` doesn't take ${unknown.map((option) => `--${option}`).join(', ')}. Nothing changed.` +
      (unknown.every((option) => settings.includes(option))
        ? " `pnpm operator policy` changes a namespace's settings."
        : ''),
  );
}

// What a script that runs `setup` can state, and the command line can't.
export interface SetupOptions {
  // Deploy to Cloudflare supplies these bindings; never rediscover them by Worker name.
  resources?: {
    database: Config['d1_databases'][number];
    bucket: Config['r2_buckets'][number];
  };
  // The repository of every namespace that the caller sets up, as GitHub answered. Each setup then
  // checks them all against the database before it changes anything, and asks GitHub nothing.
  repositories?: ReadonlyMap<string, Repository>;
  // The switches of a namespace that setup creates, `on` by default. A caller that passes `off`
  // turns it on itself. The command has no option for this: a repeated setup names the options
  // that an existing namespace ignores, and would name this one each time.
  newNamespaces?: 'on' | 'off';
}

export async function runOperator(
  argv: string[],
  io: OperatorIO,
  { resources, repositories = new Map(), newNamespaces = 'on' }: SetupOptions = {},
): Promise<void> {
  const { values, positionals } = parseArgs({
    args: argv,
    allowPositionals: true,
    options: {
      name: { type: 'string' },
      namespace: { type: 'string' },
      repo: { type: 'string' },
      origin: { type: 'string' },
      profile: { type: 'string' },
      'retention-days': { type: 'string' },
      'byte-limit': { type: 'string' },
      'entry-limit': { type: 'string' },
      'entries-per-key': { type: 'string' },
      enabled: { type: 'string' },
      writes: { type: 'string' },
      'pull-requests': { type: 'string' },
      'anonymous-reads': { type: 'string' },
      confirm: { type: 'string' },
      help: { type: 'boolean' },
    },
  });
  const command = positionals[0];
  if (values.help || !command) {
    io.print(
      'Commands: setup, bind, policy, deployment, status, upgrade, purge, teardown. See docs/README.md for options. --entry-limit counts entries: a key that holds several counts once for each.',
    );
    return;
  }
  if (!Object.hasOwn(OPTIONS, command)) throw new Error('Unknown command');
  const extra = positionals.slice(1);
  if (extra.length)
    throw new Error(`\`${command}\` doesn't take ${extra.join(', ')}. Nothing changed.`);
  requireOptions(command, Object.keys(values));
  for (const name of ['retention-days', 'byte-limit', 'entry-limit'] as const) {
    if (values[name] !== undefined) positive(values[name], 1);
  }
  if (values['retention-days'] && positive(values['retention-days'], 7) > 365)
    throw new Error('Retention cannot exceed 365 days');
  entriesPerKey(values['entries-per-key']);
  toggle(values.enabled);
  toggle(values.writes);
  toggle(values['pull-requests']);
  const reads = anonymousReads(values['anonymous-reads']);
  if (command === 'setup') {
    const name = identifier(values.name);
    if (name.length < 3 || name.endsWith('-'))
      throw new Error('Use a deployment name of 3–63 characters that ends with a letter or digit');
    const namespace = identifier(values.namespace);
    const repo = repositories.get(namespace) ?? (await resolveRepository(io, text(values.repo)));
    const origin = new URL(text(values.origin));
    if (
      origin.protocol !== 'https:' ||
      origin.username ||
      origin.password ||
      origin.pathname !== '/' ||
      origin.search ||
      origin.hash ||
      origin.port
    )
      throw new Error('Use an HTTPS origin without a path');
    if (
      origin.hostname.endsWith('.workers.dev') &&
      (!origin.hostname.startsWith(`${name}.`) || origin.hostname.split('.').length !== 4)
    )
      throw new Error('Use the deployment name and account subdomain in the workers.dev origin');
    const profile = values.profile ?? 'free';
    if (profile !== 'free' && profile !== 'paid') throw new Error('Use free or paid');
    const config = await readTemplate();
    requireLimits(config);
    let db = resources
      ? object(await io.api(`/d1/database/${resources.database.database_id}`))
      : await findDatabase(io, name);
    if (!db) {
      await io.cf(['d1', 'create', '--name', name]);
      db = await findDatabase(io, name);
    }
    if (!db) throw new Error('D1 creation did not return the database');
    config.name = name;
    config.d1_databases[0] = {
      binding: 'INDEX',
      database_name: resources ? text(db['name']) : name,
      database_id: text(db['uuid']),
      migrations_dir: 'migrations',
    };
    // New databases have no schema. Existing policies must pass validation before any writes.
    if (await hasTable(io, config, 'scopes')) {
      const scopes = await query(
        io,
        config,
        'SELECT scope_id, endpoint, repository_id FROM scopes',
      );
      if (scopes.some((row) => new URL(text(row['endpoint'])).origin !== origin.origin))
        throw new Error('Use a separate deployment for a different public origin');
      const claimed = new Map([...repositories, [namespace, repo]]);
      for (const row of scopes) {
        const repository = claimed.get(text(row['scope_id']));
        if (repository && repository.id !== row['repository_id'])
          throw new Error('Use a new namespace for a different repository');
      }
    }
    const bucketName = resources?.bucket.bucket_name ?? name;
    await ensurePrivateBucket(io, bucketName, !resources);
    config.r2_buckets[0] = { binding: 'ARTIFACTS', bucket_name: bucketName };
    config.workers_dev = origin.hostname.endsWith('.workers.dev');
    if (!config.workers_dev) config.routes = [{ pattern: origin.hostname, custom_domain: true }];
    config.vars['GC_BATCH_SIZE'] = profile === 'free' ? '16' : '256';
    limitReads(config, reads === undefined ? defaultReads(config) : reads);
    await io.writeConfig(config);
    await io.cf(migrateCommand(config));
    // `upgrade` would deploy without this namespace, which is registered below: repeat the setup.
    await requireMigrations(io, config, 'Run the command again');
    // Repeated setup only creates a missing policy; it never re-enables a withdrawn scope.
    const policy = [
      ['pull-requests', 'pull_requests', toggle(values['pull-requests']) ?? 0],
      ['retention-days', 'retention_seconds', positive(values['retention-days'], 7) * 86400],
      ['byte-limit', 'byte_limit', positive(values['byte-limit'], 8000000000)],
      ['entry-limit', 'entry_limit', positive(values['entry-limit'], 20000)],
      ['entries-per-key', 'entries_per_key', entriesPerKey(values['entries-per-key']) ?? 8],
    ] as const;
    const columns = policy.map(([, column]) => column).join(', ');
    await query(
      io,
      config,
      `INSERT INTO scopes (scope_id, endpoint, repository, repository_id, repository_owner_id, enabled, writes_enabled, ${columns})
      VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?6, ?7, ?8, ?9, ?10, ?11) ON CONFLICT(scope_id) DO NOTHING`,
      [
        namespace,
        `${origin.origin}/projects/${namespace}`,
        repo.name,
        repo.id,
        repo.owner,
        toggle(newNamespaces),
        ...policy.map(([, , value]) => value),
      ],
    );
    await query(
      io,
      config,
      `UPDATE deployment SET byte_limit = coalesce(?, byte_limit), entry_limit = coalesce(?, entry_limit)`,
      [optionalPositive(values['byte-limit']), optionalPositive(values['entry-limit'])],
    );
    const [registered] = await query(
      io,
      config,
      `SELECT endpoint, ${columns} FROM scopes WHERE scope_id = ?`,
      [namespace],
    );
    const ignored = policy.filter(
      ([option, column, value]) => values[option] !== undefined && registered?.[column] !== value,
    );
    if (ignored.length)
      io.print(
        `Namespace ${namespace} exists and keeps its policy. Change it with \`pnpm operator policy\`: ${ignored.map(([option]) => `--${option}`).join(', ')}.`,
      );
    await deployWorker(io, config);
    io.print(text(registered?.['endpoint']));
    return;
  }
  const config = await io.readConfig();
  if (command === 'upgrade') {
    requireLimits(config);
    await io.cf(migrateCommand(config));
    await requireMigrations(io, config);
    // The saved file holds the operator's choices, and an earlier version may have written it. What
    // the code of this checkout needs comes from its template.
    const template = await readTemplate();
    config.compatibility_date = template.compatibility_date;
    config.compatibility_flags = template.compatibility_flags;
    // A file with neither of the two is older than the limit on reads, also when it holds the
    // limits that version 1 had until November 2026. One without a limit by choice says `off`.
    if (
      !config.ratelimits?.some((entry) => entry.name === 'READS') &&
      config.vars['CACHE_ANONYMOUS_READS'] === undefined
    ) {
      const limit = defaultReads(template);
      limitReads(config, limit);
      if (limit !== null)
        io.print(
          `Added the limit on reads without a token: ${limit} keys a minute for each address and namespace. Setup with --anonymous-reads changes it.`,
        );
    }
    await deployWorker(io, config);
    return;
  }
  // `deployment` and `teardown` also work on the schema of every earlier version, and a `policy`
  // that keeps the retention from migration 0003 on: an operator can stop a deployment from any
  // checkout.
  if (
    ['bind', 'status', 'purge'].includes(command) ||
    (command === 'policy' && values['retention-days'])
  )
    await requireMigrations(io, config);
  if (command === 'status') {
    const deployment = await query(io, config, 'SELECT * FROM deployment');
    const scopes = await query(io, config, 'SELECT * FROM scopes');
    // Row counts of the cache tables, and what the deployment's namespaces hold in total. A
    // namespace's `entry_count` counts its entries, and its `entry_limit` bounds that number, so
    // the sum equals `entries`. Both count the rows that Cron has yet to remove. `charged_bytes`
    // is what entries and blobs hold, which the byte limits bound after each store.
    // `reserved_bytes` is what the rows of `uploads` reserve: a new reservation has to fit a byte
    // limit beside both, except for a store that names a blob (see `reserve`).
    // `cleanup_delay_seconds` is how long the oldest work that is due has waited for Cron, 0 when
    // nothing is due. Its three parts are Cron's three jobs. In a namespace, the entry used the
    // longest ago is due first, by its retention as by a purge.
    const usage = await query(
      io,
      config,
      `SELECT (SELECT count(*) FROM entries) AS entries, (SELECT count(*) FROM blobs) AS blobs,
      (SELECT count(*) FROM uploads) AS uploads, (SELECT count(*) FROM garbage) AS garbage,
      coalesce(sum(charged_bytes), 0) AS charged_bytes,
      (SELECT coalesce(sum(charged_bytes), 0) FROM uploads) AS reserved_bytes,
      coalesce(sum(entry_count), 0) AS entry_count,
      coalesce(max(0, unixepoch() - (SELECT min(due) FROM (
        SELECT min(used_at + kept,
          CASE WHEN used_at <= purged_at THEN purged_at ELSE 9e15 END) + ?1 AS due
        FROM (SELECT ${KEPT} AS kept, purged_at, (SELECT min(used_at) FROM entries e
          WHERE e.scope_id = s.scope_id) AS used_at FROM scopes s)
        UNION ALL SELECT min(lease_until) + ?1 FROM uploads
        UNION ALL SELECT min(delete_after) FROM garbage
      ))), 0) AS cleanup_delay_seconds
      FROM scopes`,
      [GRACE_SECONDS],
    );
    const db = object(await io.api(`/d1/database/${config.d1_databases[0]!.database_id}`));
    io.print(
      JSON.stringify(
        {
          deployment,
          scopes,
          usage: usage[0],
          database_bytes: db['file_size'],
          warning:
            Number(db['file_size']) >= 400000000 ? 'D1 storage is at or above 400 MB' : undefined,
        },
        null,
        2,
      ),
    );
    return;
  }
  if (command === 'deployment') {
    await query(
      io,
      config,
      `UPDATE deployment SET enabled = coalesce(?, enabled), writes_enabled = coalesce(?, writes_enabled),
      byte_limit = coalesce(?, byte_limit), entry_limit = coalesce(?, entry_limit)`,
      [
        toggle(values.enabled),
        toggle(values.writes),
        optionalPositive(values['byte-limit']),
        optionalPositive(values['entry-limit']),
      ],
    );
    return;
  }
  if (command === 'teardown') {
    if (values.confirm !== config.name)
      throw new Error(
        'Pass --confirm with the exact deployment name to delete its data and resources',
      );
    const database = config.d1_databases[0]!.database_id;
    const bucket = config.r2_buckets[0]!.bucket_name;
    // No step writes a row per entry or waits for Cron: the database goes with its rows, and R2
    // empties the bucket by a lifecycle rule. Each step checks what is left, so a repeat goes on
    // where the last run stopped.
    const databaseExists = await exists(io, `/d1/database/${database}`);
    // The Worker stops serving at once, also when its deletion fails. A database whose first
    // migration never ran has no switches, and no Worker uses it.
    if (databaseExists && (await hasTable(io, config, 'deployment')))
      await query(io, config, 'UPDATE deployment SET enabled = 0, writes_enabled = 0');
    // The Worker goes first. After it nothing stores an object, so every object's day has started
    // when the rule is installed.
    if (await exists(io, `/workers/workers/${config.name}`))
      await io.cf(['workers', 'delete', config.name, '--force']);
    const bucketExists = await exists(io, `/r2/buckets/${bucket}`);
    if (bucketExists) await io.lifecycle(bucket, teardownRules());
    if (databaseExists) await io.cf(['d1', 'delete', database, '--force']);
    if (bucketExists) {
      try {
        await io.cf(['r2', 'buckets', 'delete', bucket, '--force']);
      } catch (error) {
        throw new Error(
          `The Worker and the database are gone. R2 did not delete the bucket ${bucket}: it refuses a bucket that holds objects or unfinished multipart uploads. The lifecycle rule of this run empties the bucket within about two days. Repeat teardown then.`,
          { cause: error },
        );
      }
    }
    io.print('Removed cache storage and Worker.');
    return;
  }
  const namespace = identifier(values.namespace);
  const existing = await query(io, config, 'SELECT * FROM scopes WHERE scope_id = ?', [namespace]);
  if (command === 'bind') {
    const repo = await resolveRepository(io, text(values.repo));
    if (existing.length) {
      if (existing[0]!['repository_id'] !== repo.id)
        throw new Error('Use a new namespace for a different repository');
      await query(
        io,
        config,
        `UPDATE scopes SET repository = ?, repository_owner_id = ?, policy_version = policy_version + 1 WHERE scope_id = ?`,
        [repo.name, repo.owner, namespace],
      );
    } else {
      const scopes = await query(io, config, 'SELECT endpoint FROM scopes LIMIT 1');
      const origin = new URL(text(scopes[0]?.['endpoint'])).origin;
      await query(
        io,
        config,
        `INSERT INTO scopes (scope_id, endpoint, repository, repository_id, repository_owner_id) VALUES (?, ?, ?, ?, ?)`,
        [namespace, `${origin}/projects/${namespace}`, repo.name, repo.id, repo.owner],
      );
    }
    // Retry deployment even if an earlier attempt committed the binding first.
    await deployWorker(io, config);
    const scopes = await query(io, config, 'SELECT endpoint FROM scopes WHERE scope_id = ?', [
      namespace,
    ]);
    io.print(text(scopes[0]?.['endpoint']));
    return;
  }
  if (!existing.length) throw new Error('Namespace does not exist');
  if (command === 'purge') {
    if (values.confirm !== namespace)
      throw new Error(
        'Pass --confirm with the exact namespace to withdraw and delete its public data',
      );
    // One written row withdraws everything the namespace stored up to this second, however many
    // entries it holds. No reader gets an entry or a blob from before `purged_at`, also after
    // the namespace is enabled again. The time never moves back: a store after a purge records
    // `purged_at + 1` at the least, and a second purge in the same second covers it too.
    await query(
      io,
      config,
      'UPDATE scopes SET enabled = 0, writes_enabled = 0, purged_at = max(unixepoch(), purged_at + 1), policy_version = policy_version + 1 WHERE scope_id = ?',
      [namespace],
    );
    // A write in flight can't publish under the new policy version, and no store takes the
    // bytes of an upload that waits. Their leases end now, so Cron removes their objects after
    // the grace period.
    await query(
      io,
      config,
      'UPDATE uploads SET lease_until = min(lease_until, unixepoch()) WHERE scope_id = ?',
      [namespace],
    );
    io.print(
      'Namespace withdrawn. Its data is gone for readers and stays gone when the namespace is enabled again. Cron removes the rows and objects in its batches.',
    );
    return;
  }
  // R2 deletes a namespace's objects 90 days after their creation, or two days past a retention and
  // a half where that is longer. A longer retention needs the longer rule first: under the old rule
  // R2 would take the objects of entries that the new retention keeps.
  const retention = values['retention-days'] ? positive(values['retention-days'], 7) * 86400 : null;
  if (retention !== null) await updateLifecycle(io, config, { namespace, retention });
  await query(
    io,
    config,
    `UPDATE scopes SET enabled = coalesce(?, enabled), writes_enabled = coalesce(?, writes_enabled),
    pull_requests = coalesce(?, pull_requests), retention_seconds = coalesce(?, retention_seconds), byte_limit = coalesce(?, byte_limit), entry_limit = coalesce(?, entry_limit),
    entries_per_key = coalesce(?, entries_per_key), policy_version = policy_version + 1 WHERE scope_id = ?`,
    [
      toggle(values.enabled),
      toggle(values.writes),
      toggle(values['pull-requests']),
      retention,
      optionalPositive(values['byte-limit']),
      optionalPositive(values['entry-limit']),
      entriesPerKey(values['entries-per-key']),
      namespace,
    ],
  );
  // A shorter retention shortens the rule once the policy holds it.
  if (retention !== null) await updateLifecycle(io, config);
}

// A failure message, followed by the response body when the response has one.
function withResponse(message: string, body?: string): string {
  return body ? `${message}\n${body}` : message;
}

export class ApiError extends Error {
  // `request` is the method and the path below the account, and `body` is the start of the
  // response. CI logs are public, so the message leaves out resource IDs.
  constructor(
    public status: number,
    request?: string,
    body?: string,
  ) {
    const failed = `Cloudflare API failed (HTTP ${status})${request ? `: ${request}` : ''}`;
    super(
      withResponse(failed, body).replace(/[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}/gi, '<id>'),
    );
  }
}

async function jsonResponse(
  response: Response,
  failure: (status: number, body: string) => Error,
): Promise<unknown> {
  if (!response.ok) throw failure(response.status, await readStart(response));
  return readJson(response, 4 * 1024 * 1024, 'API response too large');
}

export const operatorIO: OperatorIO = {
  async api(path, method = 'GET', body) {
    const account = process.env['CLOUDFLARE_ACCOUNT_ID'];
    const token = process.env['CLOUDFLARE_API_TOKEN'];
    if (!account || !/^[a-f0-9]{32}$/.test(account) || !token)
      throw new Error(
        'Set CLOUDFLARE_ACCOUNT_ID and CLOUDFLARE_API_TOKEN in the operator environment',
      );
    const response = await fetch(
      `https://api.cloudflare.com/client/v4/accounts/${account}${path}`,
      {
        method,
        headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
        ...(body === undefined ? {} : { body: JSON.stringify(body) }),
        signal: AbortSignal.timeout(30_000),
        redirect: 'error',
      },
    );
    const result = object(
      await jsonResponse(
        response,
        (status, body) => new ApiError(status, `${method} ${path}`, body),
      ),
    );
    if (result['success'] !== true) throw new Error('Cloudflare API operation failed');
    return result['result'];
  },
  async github(repository) {
    // GitHub limits unauthenticated requests by client address, which CI runners share.
    const token = process.env['GITHUB_TOKEN'];
    return jsonResponse(
      await fetch(`https://api.github.com/repos/${repository}`, {
        headers: {
          Accept: 'application/vnd.github+json',
          'X-GitHub-Api-Version': '2022-11-28',
          'User-Agent': 'vp-remote-cache-operator',
          ...(token ? { Authorization: `Bearer ${token}` } : {}),
        },
        redirect: 'error',
        signal: AbortSignal.timeout(15_000),
      }),
      // ApiError is for Cloudflare: its 404 tells the operator to create the missing resource.
      (status, body) => new Error(withResponse(`GitHub API failed (HTTP ${status})`, body)),
    );
  },
  async cf(args) {
    const cf = join(dirname(require.resolve('cf/package.json')), 'bin/cf');
    await new Promise<void>((resolve, reject) => {
      const child = spawn(process.execPath, [cf, ...args], {
        cwd: root,
        stdio: 'inherit',
        shell: false,
      });
      child.once('error', reject);
      child.once('exit', (code) =>
        code === 0 ? resolve() : reject(new Error(`cf failed (exit ${code})`)),
      );
    });
  },
  async readConfig() {
    return JSON.parse(await readFile(configPath, 'utf8'));
  },
  async writeConfig(config) {
    await writeFile(configPath, JSON.stringify(config, null, 2) + '\n');
  },
  async lifecycle(bucket, rules) {
    await operatorIO.cf([
      'r2',
      'buckets',
      'lifecycle',
      'replace',
      bucket,
      '--body',
      JSON.stringify(rules),
      '--force',
    ]);
  },
  print: (message) => console.log(message),
};

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  runOperator(process.argv.slice(2), operatorIO).catch((error) => {
    console.error(error instanceof Error ? error.message : 'Operator command failed');
    process.exitCode = 1;
  });
}
