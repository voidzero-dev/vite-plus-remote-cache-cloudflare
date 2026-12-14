import { execFile } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { URL } from 'node:url';
import { promisify } from 'node:util';
import { parse, type ParseError } from 'jsonc-parser';
import { protectedRefs, query } from '../operator.ts';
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
  // Accept uploads from same-repository `pull_request` runs. Their entries go to the partition of
  // the pull request's branch, which protected-branch builds never read. On unless the list says
  // false.
  pullRequests: boolean;
  // Branches besides the default branch whose pushes and merge queues store protected entries,
  // as the policy holds them: a JSON array of full refs.
  protectedBranches: string;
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
    // "owner/repo" is shorthand for
    // { "repository": "owner/repo", "pullRequests": true, "protectedBranches": [] }.
    const fields: Record<string, unknown> =
      typeof entry === 'string'
        ? { repository: entry }
        : entry && typeof entry === 'object' && !Array.isArray(entry)
          ? entry
          : {};
    const { repository, pullRequests = true, protectedBranches = [], ...unknown } = fields;
    if (
      !/^[a-z0-9][a-z0-9-]{0,62}$/.test(namespace) ||
      typeof repository !== 'string' ||
      !/^[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+$/.test(repository) ||
      typeof pullRequests !== 'boolean' ||
      !Array.isArray(protectedBranches) ||
      !protectedBranches.every((branch) => typeof branch === 'string') ||
      Object.keys(unknown).length
    )
      throw new Error(`Invalid production repository entry: ${namespace}`);
    let branches: string;
    try {
      branches = protectedRefs(protectedBranches);
    } catch {
      throw new Error(`Invalid production repository entry: ${namespace}`);
    }
    repositories[namespace] = { repository, pullRequests, protectedBranches: branches };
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
  const protectedBranches = JSON.stringify(
    Object.fromEntries(entries.map(([namespace, entry]) => [namespace, entry.protectedBranches])),
  );
  return {
    name: config.name,
    profile: config.profile,
    bindings: Object.fromEntries(
      entries.map(([namespace, entry]) => [namespace, entry.repository]),
    ),
    // A re-run deploys its original commit, and prepare applies that commit's list. Deploy only the
    // commit main points to now, checked again right before the policy changes.
    async verify() {
      const current = await head();
      if (current !== context.sha)
        throw new Error(
          `${config.ref} is at ${current}, but this run would deploy ${context.sha}. ` +
            'To roll back, revert the change on main and run the workflow again.',
        );
    },
    // The list decides which namespaces serve reads, accept uploads, and accept pull request
    // uploads, and which branches besides the default one are protected, overriding
    // `pnpm operator policy`. Only changed rows are updated: the changed_policy trigger bumps
    // policy_version on any such update, which stops in-flight uploads from publishing.
    async prepare(deployed, io) {
      await query(
        io,
        deployed,
        `UPDATE scopes SET enabled = 1, writes_enabled = 1
        WHERE scope_id IN (SELECT value FROM json_each(?)) AND (enabled = 0 OR writes_enabled = 0)`,
        [listed],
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
        `UPDATE scopes SET pull_requests = (scope_id IN (SELECT value FROM json_each(?1)))
        WHERE scope_id IN (SELECT value FROM json_each(?2))
          AND pull_requests != (scope_id IN (SELECT value FROM json_each(?1)))
        RETURNING scope_id, pull_requests`,
        [pullRequests, listed],
      );
      for (const scope of switched)
        io.print(
          `${scope['pull_requests'] === 1 ? 'Enabled' : 'Disabled'} pull request uploads for namespace ${String(scope['scope_id'])}`,
        );
      const registered = await query(
        io,
        deployed,
        `UPDATE scopes SET protected_branches = (SELECT value FROM json_each(?1) WHERE key = scope_id)
        WHERE scope_id IN (SELECT key FROM json_each(?1))
          AND protected_branches != (SELECT value FROM json_each(?1) WHERE key = scope_id)
        RETURNING scope_id, protected_branches`,
        [protectedBranches],
      );
      for (const scope of registered)
        io.print(
          `Set the protected branches of namespace ${String(scope['scope_id'])} to ${String(scope['protected_branches'])}`,
        );
    },
  };
}
