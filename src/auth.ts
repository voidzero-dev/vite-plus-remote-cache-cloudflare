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
  workflow_ref?: string;
  run_id?: string;
  run_attempt?: string;
  sha?: string;
  event_name?: string;
  ref?: string;
  head_ref?: string;
}

// Whether the write policy admits the run that the token signs. The event decides, with no list of
// branches.
// - A `push` to any branch of the repository stores.
// - A `pull_request` run stores, whatever its base, in a namespace that takes pull requests. GitHub
//   signs `ref` `refs/pull/<number>/merge` for it. The `closed` run of a merged pull request has the
//   base branch in `ref` and is refused. A fork's pull request carries the base repository's IDs
//   too: only GitHub withholding `id-token: write` from it keeps it out.
// Every other event is refused: `pull_request_target` and `workflow_run` run on a branch's ref and
// can build other code, a `merge_group` run builds a commit that may never reach its branch, and
// scheduled and manual runs and runs on tags get nothing either. A merge queue's branch is a
// branch, so a workflow that also runs on `push` for it stores, like a push to any branch that
// nobody reads. A writer the policy admits is trusted with every key: the server never reads a
// key, so it can't hold a run to its own branch's.
function admitted(payload: JWTPayload, scope: Scope): boolean {
  const { ref } = payload;
  if (typeof ref !== 'string' || payload.ref_type !== 'branch') return false;
  if (payload.event_name === 'push') return ref.startsWith('refs/heads/');
  if (payload.event_name === 'pull_request')
    return scope.pull_requests === 1 && /^refs\/pull\/[1-9][0-9]*\/merge$/.test(ref);
  return false;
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
  if (
    !scope.writes_enabled ||
    payload.aud !== scope.endpoint ||
    payload.repository_id !== scope.repository_id ||
    payload.repository_owner_id !== scope.repository_owner_id ||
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
  ] as const) {
    const value = payload[name];
    if (typeof value === 'string' && value && value.length <= 512) identity[name] = value;
  }
  return identity;
}
