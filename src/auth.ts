import {
  createRemoteJWKSet,
  customFetch,
  decodeProtectedHeader,
  errors,
  jwtVerify,
  type JWTVerifyGetKey,
  type JWTPayload,
} from 'jose';
import { HttpError, unavailable } from './errors.ts';
import { Deadline, readBody } from './streams.ts';
import type { Scope } from './database.ts';

export const ISSUER = 'https://token.actions.githubusercontent.com';
export const JWKS_URL = `${ISSUER}/.well-known/jwks`;

export function githubKeys(): JWTVerifyGetKey {
  // Only reusable public-key cache state lives across requests. Failed refreshes
  // also have a cooldown; jose's own cooldown starts only after a successful fetch.
  //
  // On Workers, jose doesn't share a pending fetch between requests, so every request
  // that needs keys while a fetch runs calls this too. They share one fetch per 30
  // seconds instead of failing on the cooldown: a request that arrives during a fetch
  // waits for it, polling with its own timer so no request resolves another's promise,
  // then reuses the body it fetched. A fetch whose request was cancelled without
  // finishing stops counting as running after its five-second timeout.
  let lastAttempt = -Infinity;
  let fetchingSince: number | undefined;
  let fetched: { body: Uint8Array; at: number } | undefined;
  const json = (body: Uint8Array) =>
    new Response(body.slice(), { headers: { 'Content-Type': 'application/json' } });
  return createRemoteJWKSet(new URL(JWKS_URL), {
    timeoutDuration: 5000,
    cooldownDuration: 30_000,
    cacheMaxAge: 10 * 60_000,
    [customFetch]: async (url, options) => {
      const deadline = new Deadline(5000, options.signal);
      try {
        while (fetchingSince !== undefined && Date.now() - fetchingSince < 5000)
          await deadline.run(new Promise((resolve) => setTimeout(resolve, 25)));
        if (fetched && Date.now() - fetched.at < 30_000) return json(fetched.body);
        if (Date.now() - lastAttempt < 30_000) unavailable();
        lastAttempt = fetchingSince = Date.now();
        try {
          const response = await deadline.run(fetch(url, options));
          if (response.status !== 200) {
            void response.body?.cancel();
            unavailable();
          }
          const bytes = await readBody(response.body, 64 * 1024, deadline);
          fetched = { body: bytes, at: Date.now() };
          return json(bytes);
        } finally {
          fetchingSince = undefined;
        }
      } catch {
        unavailable();
      } finally {
        deadline.dispose();
      }
    },
  });
}

export interface WriteIdentity {
  exp: number;
  repository_id: string;
  // Where the run's entries are kept: `protected`, `shared:<branch>` or `queue:<commit>`.
  partition: string;
  workflow_ref?: string;
  run_id?: string;
  run_attempt?: string;
  sha?: string;
  event_name?: string;
  head_ref?: string;
}

// The refs whose pushes store `protected` entries: the default branch, and the other branches the
// namespace registers.
export function protectedRefs(scope: Pick<Scope, 'branch' | 'protected_branches'>): string[] {
  const refs = [scope.branch];
  const registered: unknown = JSON.parse(scope.protected_branches);
  if (Array.isArray(registered))
    for (const ref of registered)
      if (typeof ref === 'string' && ref.startsWith('refs/heads/') && !refs.includes(ref))
        refs.push(ref);
  return refs;
}

// The partition a run's token earns, or null when the write policy rejects the run.
// - A `push` to a protected branch stores `protected` entries.
// - A `merge_group` run stores under `queue:` and the commit it builds. GitHub runs it on a branch
//   `gh-readonly-queue/<target>/<name>`, and the target must be a protected branch. Its commit isn't
//   on that branch yet, so its entries reach `protected` when the push to that commit stores them
//   again.
// - A `pull_request` run stores under `shared:` and its head branch, whatever its base, in a
//   namespace that takes pull requests. GitHub signs `ref` `refs/pull/<number>/merge` for it. The
//   `closed` run of a merged PR has the base branch in `ref` and is denied. Fork PR runs carry the
//   base repository's IDs too; only GitHub withholding `id-token: write` from them keeps them out.
// An event such as `pull_request_target` or `workflow_run` runs on a protected ref and can build
// other code, so the ref alone earns nothing.
function writerPartition(payload: JWTPayload, scope: Scope): string | null {
  const { ref, sha, head_ref: head } = payload;
  if (typeof ref !== 'string') return null;
  const branches = protectedRefs(scope);
  if (payload.event_name === 'push') return branches.includes(ref) ? 'protected' : null;
  if (payload.event_name === 'merge_group') {
    const queued = branches.some((branch) => {
      const prefix = `refs/heads/gh-readonly-queue/${branch.slice('refs/heads/'.length)}/`;
      return ref.startsWith(prefix) && /^[^/]+$/.test(ref.slice(prefix.length));
    });
    return queued && typeof sha === 'string' && /^(?:[0-9a-f]{40}|[0-9a-f]{64})$/.test(sha)
      ? `queue:${sha}`
      : null;
  }
  if (payload.event_name === 'pull_request')
    return scope.pull_requests === 1 &&
      /^refs\/pull\/[1-9][0-9]*\/merge$/.test(ref) &&
      typeof head === 'string' &&
      head.length > 0 &&
      head.length <= 255
      ? `shared:${head}`
      : null;
  return null;
}

export async function authorize(
  request: Request,
  scope: Scope,
  keys: JWTVerifyGetKey,
): Promise<WriteIdentity> {
  const authorization = request.headers.get('Authorization');
  if (
    !authorization ||
    authorization.length > 16 * 1024 ||
    !/^Bearer [A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+$/i.test(authorization)
  ) {
    throw new HttpError(401, 'invalid_token');
  }
  const token = authorization.slice(7);
  let payload: JWTPayload;
  try {
    const header = decodeProtectedHeader(token);
    if (
      header.alg !== 'RS256' ||
      typeof header.kid !== 'string' ||
      header.kid.length > 256 ||
      header.jku ||
      header.x5u ||
      header.jwk
    ) {
      throw new HttpError(401, 'invalid_token');
    }
    ({ payload } = await jwtVerify(token, keys, {
      algorithms: ['RS256'],
      issuer: ISSUER,
      requiredClaims: ['exp', 'nbf', 'iat'],
      clockTolerance: 30,
      maxTokenAge: '15 minutes',
    }));
  } catch (error) {
    if (error instanceof HttpError) throw error;
    if (
      error instanceof errors.JWTExpired ||
      error instanceof errors.JWTClaimValidationFailed ||
      error instanceof errors.JWSSignatureVerificationFailed ||
      error instanceof errors.JWSInvalid ||
      error instanceof errors.JWTInvalid ||
      error instanceof errors.JOSENotSupported ||
      error instanceof errors.JWKSNoMatchingKey ||
      error instanceof errors.JOSEAlgNotAllowed
    ) {
      throw new HttpError(401, 'invalid_token');
    }
    unavailable();
  }
  const now = Date.now() / 1000;
  const { exp, nbf, iat } = payload;
  if (
    typeof exp !== 'number' ||
    typeof nbf !== 'number' ||
    typeof iat !== 'number' ||
    !Number.isSafeInteger(exp) ||
    !Number.isSafeInteger(nbf) ||
    !Number.isSafeInteger(iat) ||
    exp <= now ||
    nbf > now + 30 ||
    iat > now + 30 ||
    iat < now - 930 ||
    nbf > exp ||
    iat >= exp ||
    exp - iat > 900
  ) {
    throw new HttpError(401, 'invalid_token');
  }
  const partition = writerPartition(payload, scope);
  if (
    !scope.writes_enabled ||
    payload.aud !== scope.endpoint ||
    payload.repository_id !== scope.repository_id ||
    payload.repository_owner_id !== scope.repository_owner_id ||
    payload.repository_visibility !== 'public' ||
    payload.ref_type !== 'branch' ||
    partition === null
  ) {
    throw new HttpError(403, 'write_policy');
  }
  const identity: WriteIdentity = { exp, repository_id: scope.repository_id, partition };
  for (const name of [
    'workflow_ref',
    'run_id',
    'run_attempt',
    'sha',
    'event_name',
    'head_ref',
  ] as const) {
    const value = payload[name];
    if (typeof value === 'string' && value && value.length <= 512) identity[name] = value;
  }
  return identity;
}
