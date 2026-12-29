import { execFile } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { URL } from 'node:url';
import { promisify } from 'node:util';
import { parse, type ParseError } from 'jsonc-parser';
import { query } from '../operator.ts';
import type { RunContext, Target } from './deploy.ts';

interface ProductionConfig {
  source: string;
  ref: string;
  name: string;
  profile: Target['profile'];
}

export const production: ProductionConfig = {
  source: 'voidzero-dev/vite-plus-remote-cache-cloudflare',
  ref: 'refs/heads/main',
  name: 'voidzero-remote-cache',
  profile: 'free',
};

// The commit that a public repository's branch points to now. Reads the remote, not the checkout.
export async function branchHead(repository: string, ref: string): Promise<string> {
  const { stdout } = await promisify(execFile)(
    'git',
    ['ls-remote', `https://github.com/${repository}.git`, ref],
    { timeout: 30_000 },
  );
  const sha = /^([a-f0-9]{40})\t/.exec(stdout)?.[1];
  if (!sha) throw new Error(`Could not read ${ref} of ${repository}`);
  return sha;
}

// Add or remove production repositories in this file.
const repositoriesFile = new URL('../../.github/production-repositories.jsonc', import.meta.url);

export interface ProductionRepository {
  repository: string;
  // Also accept uploads from same-repository `pull_request` runs, whatever their base branch.
  pullRequests: boolean;
}

export function parseRepositories(text: string): Record<string, ProductionRepository> {
  const errors: ParseError[] = [];
  const value: unknown = parse(text, errors, { allowTrailingComma: true });
  if (errors.length || !value || typeof value !== 'object' || Array.isArray(value))
    throw new Error('Production repositories must be a JSONC object keyed by namespace');
  const entries = Object.entries(value);
  if (!entries.length || entries.length > 100)
    throw new Error('List between 1 and 100 production repositories');
  const repositories: Record<string, ProductionRepository> = {};
  for (const [namespace, entry] of entries) {
    // "owner/repo" is shorthand for { "repository": "owner/repo", "pullRequests": false }.
    const fields: Record<string, unknown> =
      typeof entry === 'string'
        ? { repository: entry }
        : entry && typeof entry === 'object' && !Array.isArray(entry)
          ? entry
          : {};
    const { repository, pullRequests = false, ...unknown } = fields;
    if (
      !/^[a-z0-9][a-z0-9-]{0,62}$/.test(namespace) ||
      typeof repository !== 'string' ||
      !/^[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+$/.test(repository) ||
      typeof pullRequests !== 'boolean' ||
      Object.keys(unknown).length
    )
      throw new Error(`Invalid production repository entry: ${namespace}`);
    repositories[namespace] = { repository, pullRequests };
  }
  return repositories;
}

export function productionTarget(
  context: Pick<RunContext, 'repository' | 'event' | 'ref' | 'sha'>,
  config: ProductionConfig = production,
  repositories: string = readFileSync(repositoriesFile, 'utf8'),
  head: () => Promise<string> = () => branchHead(config.source, config.ref),
): Target {
  // Repositories created by Deploy to Cloudflare copy this workflow; they must not deploy it.
  if (context.repository !== config.source)
    throw new Error(`Production deploys only from ${config.source}`);
  if (context.event !== 'workflow_dispatch')
    throw new Error('Start production deployments manually');
  if (context.ref !== config.ref) throw new Error(`Production deploys only from ${config.ref}`);
  if (/-(ci|staging)$/.test(config.name))
    throw new Error('Production cannot use CI staging resources');
  const entries = Object.entries(parseRepositories(repositories));
  const listed = JSON.stringify(entries.map(([namespace]) => namespace));
  const pullRequests = JSON.stringify(
    entries.filter(([, entry]) => entry.pullRequests).map(([namespace]) => namespace),
  );
  return {
    name: config.name,
    profile: config.profile,
    bindings: Object.fromEntries(
      entries.map(([namespace, entry]) => [namespace, entry.repository]),
    ),
    // A commit that reaches main after `verify` read it can take a new namespace off the list again.
    // Setup therefore creates the namespace off, and `prepare` turns it on once it has read main too.
    newNamespaces: 'off',
    // A re-run deploys its original commit, and prepare applies that commit's list. Deploy only the
    // commit main points to when the run is about to change production.
    async verify() {
      const current = await head();
      if (current !== context.sha)
        throw new Error(
          `${config.ref} is at ${current}, but this run would deploy ${context.sha}. ` +
            'To roll back, revert the change on main and run the workflow again. ' +
            "A revert can't go back past a migration that changes the schema, such as 0004: " +
            'see docs/e2e-plan.md, "Production deployment".',
        );
    },
    // The list decides which namespaces serve reads, accept uploads, and accept pull request
    // uploads, overriding `pnpm operator policy`. Only changed rows are updated: the changed_policy
    // trigger bumps policy_version on any switch update, which stops in-flight uploads from publishing.
    async prepare(deployed, io) {
      // A commit that reached main since `verify` can withdraw a namespace or its opt-in, which an
      // operator may have switched off by hand already. This run must finish, as it may have
      // migrated the database, so it leaves every such switch off, and a namespace that setup
      // created stays off too. The commit's own run follows.
      const current = await head().then(
        (commit) => commit === context.sha,
        () => false,
      );
      if (current)
        await query(
          io,
          deployed,
          `UPDATE scopes SET enabled = 1, writes_enabled = 1
          WHERE scope_id IN (SELECT value FROM json_each(?)) AND (enabled = 0 OR writes_enabled = 0)`,
          [listed],
        );
      else
        io.print(
          `${config.ref} no longer points to ${context.sha}, or could not be read. This run switches no namespace or pull request opt-in back on, and a new namespace stays off: run the workflow again.`,
        );
      const disabled = await query(
        io,
        deployed,
        `UPDATE scopes SET enabled = 0, writes_enabled = 0
        WHERE scope_id NOT IN (SELECT value FROM json_each(?)) AND (enabled = 1 OR writes_enabled = 1)
        RETURNING scope_id`,
        [listed],
      );
      for (const scope of disabled)
        io.print(
          `Disabled namespace ${String(scope['scope_id'])}: it is not in the repository list`,
        );
      const switched = await query(
        io,
        deployed,
        `UPDATE scopes SET pull_requests = (scope_id IN (SELECT value FROM json_each(?)))
        WHERE pull_requests != (scope_id IN (SELECT value FROM json_each(?))) AND (pull_requests = 1 OR ?)
        RETURNING scope_id, pull_requests`,
        [pullRequests, pullRequests, Number(current)],
      );
      for (const scope of switched)
        io.print(
          `${scope['pull_requests'] === 1 ? 'Enabled' : 'Disabled'} pull request uploads for namespace ${String(scope['scope_id'])}`,
        );
    },
  };
}
