import {
  createRemoteJWKSet,
  customFetch,
  decodeProtectedHeader,
  errors,
  jwtVerify,
  type JWTVerifyGetKey,
  type JWTPayload,
  type ProtectedHeaderParameters,
} from 'jose';
import { HttpError, unavailable } from './errors.ts';
import { Deadline, readBody } from './streams.ts';
import type { Scope } from './database.ts';

export const ISSUER = 'https://token.actions.githubusercontent.com';
export const JWKS_URL = `${ISSUER}/.well-known/jwks`;

// How long a request for GitHub's keys may take.
const KEYS_MS = 5000;

export function githubKeys(): JWTVerifyGetKey {
  // Only reusable public-key cache state lives across requests. Failed refreshes
  // also have a cooldown; jose's own cooldown starts only after a successful fetch.
  //
  // On Workers, jose doesn't share a pending fetch between requests, so every request
  // that needs keys while a fetch runs calls this too. They share one fetch per 30
  // seconds instead of failing on the cooldown: a request that arrives during a fetch
  // waits for it, polling with its own timer so no request resolves another's promise,
  // then reuses the body it fetched. A fetch that hasn't ended half a second after its
  // deadline never will: the runtime dropped the request that made it. It didn't fail
  // either, so it has no cooldown, and the next request that needs keys fetches them.
  let failedAt = -Infinity;
  let fetchingSince: number | undefined;
  let fetched: { body: Uint8Array; at: number } | undefined;
  const json = (body: Uint8Array) =>
    new Response(body.slice(), { headers: { 'Content-Type': 'application/json' } });
  return createRemoteJWKSet(new URL(JWKS_URL), {
    cooldownDuration: 30_000,
    cacheMaxAge: 10 * 60_000,
    [customFetch]: async (url, options) => {
      while (fetchingSince !== undefined && Date.now() - fetchingSince < KEYS_MS + 500)
        await new Promise((resolve) => setTimeout(resolve, 25));
      if (fetched && Date.now() - fetched.at < 30_000) return json(fetched.body);
      if (Date.now() - failedAt < 30_000) unavailable();
      const started = (fetchingSince = Date.now());
      // jose's own signal counts the wait for another request's fetch too.
      const deadline = new Deadline(KEYS_MS);
      try {
        const response = await deadline.run(
          fetch(url, { ...options, signal: deadline.abortSignal }),
        );
        if (response.status !== 200) {
          void response.body?.cancel();
          unavailable();
        }
        const bytes = await readBody(response.body, 64 * 1024, deadline);
        fetched = { body: bytes, at: Date.now() };
        return json(bytes);
      } catch {
        failedAt = started;
        unavailable();
      } finally {
        deadline.dispose();
        fetchingSince = undefined;
      }
    },
  });
}

export interface WriteIdentity {
  exp: number;
  repository_id: string;
  workflow_ref?: string;
  run_id?: string;
  run_attempt?: string;
  sha?: string;
  event_name?: string;
  ref?: string;
  head_ref?: string;
  base_ref?: string;
}

// The branches GitHub's merge queue creates: `gh-readonly-queue/<base>/pr-<number>-<commit>`.
const QUEUE = 'refs/heads/gh-readonly-queue/';

// Whether the write policy admits the run that the token signs. The event decides, with no list of
// branches.
// - A `push` to any branch of the repository stores, except to a merge queue's branch. A workflow
//   that runs on `push` with no branch filter runs for that branch too. Its token is a push to a
//   branch, its client stores under the branch's name, and no run reads the keys of a branch that
//   exists for one merge group.
// - A `pull_request` run stores, whatever its base, in a namespace that takes pull requests. GitHub
//   signs `ref` `refs/pull/<number>/merge` for it. The `closed` run of a merged pull request has the
//   base branch in `ref` and is refused. A fork's pull request carries the base repository's IDs
//   too: only GitHub withholding `id-token: write` from it keeps it out.
// Every other event is refused: `pull_request_target` and `workflow_run` run on a branch's ref and
// can build other code, a `merge_group` run builds a commit that may never reach its branch, and
// scheduled and manual runs and runs on tags get nothing either. A writer the policy admits is
// trusted with every key: the server never reads a key, so it can't hold a run to its own branch's.
function admitted(payload: JWTPayload, scope: Scope): boolean {
  const { ref } = payload;
  if (typeof ref !== 'string' || payload.ref_type !== 'branch') return false;
  if (payload.event_name === 'push') return ref.startsWith('refs/heads/') && !ref.startsWith(QUEUE);
  if (payload.event_name === 'pull_request')
    return scope.pull_requests === 1 && /^refs\/pull\/[1-9][0-9]*\/merge$/.test(ref);
  return false;
}

// What a namespace's row says about its repository. A token is checked against it.
export type Repository = Pick<Scope, 'endpoint' | 'repository_id' | 'repository_owner_id'>;

// The token a request carries, if it has the shape of one.
function bearer(request: Request): string | null {
  const authorization = request.headers.get('Authorization');
  if (
    !authorization ||
    authorization.length > 16 * 1024 ||
    !/^Bearer [A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+$/i.test(authorization)
  )
    return null;
  return authorization.slice(7);
}

// The claims of a token that GitHub signed and that is valid now. Anything else is a `401`, and
// keys that can't be fetched are a `503`.
async function verified(
  token: string,
  keys: JWTVerifyGetKey,
): Promise<JWTPayload & { exp: number }> {
  let header: ProtectedHeaderParameters;
  try {
    header = decodeProtectedHeader(token);
  } catch {
    // The first part is no JSON object.
    throw new HttpError(401, 'invalid_token');
  }
  let payload: JWTPayload;
  try {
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
  return { ...payload, exp };
}

// Whether the token is one of the namespace's repository, requested for the namespace's endpoint.
// A workflow chooses its token's audience, so the audience alone proves nothing: a run in any
// repository can ask GitHub for a token with this endpoint in it.
function ofRepository(payload: JWTPayload, repository: Repository): boolean {
  return (
    payload.aud === repository.endpoint &&
    payload.repository_id === repository.repository_id &&
    payload.repository_owner_id === repository.repository_owner_id
  );
}

// Whether a read carries a token of the namespace's repository: the time its token expires, or
// `null`. Reads are public, so a token that fails any check makes the read an anonymous one, and
// so do keys that can't be fetched. The write policy doesn't apply: a run of any event reads.
// `repository` is asked only for a token that GitHub signed.
export async function reader(
  request: Request,
  keys: JWTVerifyGetKey,
  repository: () => Promise<Repository | null>,
): Promise<number | null> {
  const token = bearer(request);
  if (!token) return null;
  try {
    const payload = await verified(token, keys);
    const namespace = await repository();
    return namespace && ofRepository(payload, namespace) ? payload.exp : null;
  } catch {
    return null;
  }
}

export async function authorize(
  request: Request,
  scope: Scope,
  keys: JWTVerifyGetKey,
): Promise<WriteIdentity> {
  const token = bearer(request);
  if (!token) throw new HttpError(401, 'invalid_token');
  const payload = await verified(token, keys);
  const { exp } = payload;
  if (
    !scope.writes_enabled ||
    !ofRepository(payload, scope) ||
    payload.repository_visibility !== 'public' ||
    !admitted(payload, scope)
  ) {
    throw new HttpError(403, 'write_policy');
  }
  const identity: WriteIdentity = { exp, repository_id: scope.repository_id };
  for (const name of [
    'workflow_ref',
    'run_id',
    'run_attempt',
    'sha',
    'event_name',
    'ref',
    'head_ref',
    'base_ref',
  ] as const) {
    const value = payload[name];
    if (typeof value === 'string' && value && value.length <= 512) identity[name] = value;
  }
  return identity;
}
