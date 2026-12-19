import type { JWTVerifyGetKey } from 'jose';
import { reader, type Repository } from './auth.ts';
import { getScope } from './database.ts';
import { HttpError } from './errors.ts';
import type { Observations } from './observations.ts';

// How long an isolate keeps what it read about a namespace's repository. A namespace never moves
// to another repository or another origin. `bind` records a new owner after a transfer, and an
// isolate then counts the new owner's tokens as anonymous for up to this long.
const REPOSITORY_MS = 10 * 60_000;
// How long it keeps the answer that a namespace has none: it is disabled, or D1 failed.
const NO_REPOSITORY_MS = 60_000;
// How many verified tokens an isolate remembers. A run sends hundreds of reads with one token.
const TOKENS = 256;

// The address an anonymous read is counted under. An IPv6 host has the 2^64 addresses of its
// network to send from, so the network counts as one: its first four groups.
export function address(request: Request): string {
  const ip = request.headers.get('CF-Connecting-IP')?.trim().toLowerCase() ?? '';
  // An IPv4 address, also when it is written inside an IPv6 one (`::ffff:192.0.2.1`).
  const v4 = /(?:^|:)(\d+\.\d+\.\d+\.\d+)$/.exec(ip);
  if (v4) return v4[1]!;
  if (!ip.includes(':')) return ip || 'unknown';
  const [head = '', tail] = ip.split('::');
  const groups = head ? head.split(':') : [];
  if (tail !== undefined) {
    const rest = tail ? tail.split(':') : [];
    while (groups.length + rest.length < 8) groups.push('0');
    groups.push(...rest);
  }
  return groups
    .slice(0, 4)
    .map((group) => group.replace(/^0+(?=.)/, ''))
    .join(':');
}

// Admits reads. Reads need no token, so anyone can spend the deployment's D1 rows, and the
// `READS` rate limit bounds what one address spends on one namespace: a fetch counts as the keys
// it names, a blob download as one. A read that carries a GitHub token of the namespace's
// repository is not counted, so the limit can be low without slowing CI.
// - A deployment without the binding limits nothing, and verifies no token.
// - The limit is Cloudflare's: counted in each of its locations, and approximate.
// - A read past the limit is a `429`, before it reads a row.
// The answer says how the read was admitted, for the request log: with a `token` of the
// repository, as an `anonymous` one, or `undefined` where nothing is counted.
export function readGate(keys: JWTVerifyGetKey) {
  const repositories = new Map<string, { repository: Repository | null; until: number }>();
  const tokens = new Map<string, number>();

  async function repositoryOf(
    db: D1Database,
    scope: string,
    stats: Observations,
  ): Promise<Repository | null> {
    const known = repositories.get(scope);
    if (known && known.until > Date.now()) return known.repository;
    // A namespace that is disabled or unreadable has no reader: its reads are anonymous.
    const repository = await getScope(db, scope, stats).catch(() => null);
    repositories.set(scope, {
      repository,
      until: Date.now() + (repository ? REPOSITORY_MS : NO_REPOSITORY_MS),
    });
    return repository;
  }

  async function ofRepository(
    request: Request,
    db: D1Database,
    scope: string,
    stats: Observations,
  ): Promise<boolean> {
    const cached = `${scope} ${request.headers.get('Authorization') ?? ''}`;
    const until = tokens.get(cached);
    if (until !== undefined) {
      if (until > Date.now() / 1000) return true;
      tokens.delete(cached);
    }
    const exp = await reader(request, keys, () => repositoryOf(db, scope, stats));
    if (exp === null) return false;
    // The oldest goes first: a `Map` lists its keys in the order they were added.
    if (tokens.size >= TOKENS) tokens.delete(tokens.keys().next().value!);
    tokens.set(cached, exp);
    return true;
  }

  return async function admit(
    request: Request,
    env: Pick<Env, 'INDEX' | 'READS'>,
    scope: string,
    weight: number,
    stats: Observations,
  ): Promise<'token' | 'anonymous' | undefined> {
    const limit: RateLimit | undefined = env.READS;
    if (!limit) return undefined;
    if (await ofRepository(request, env.INDEX, scope, stats)) return 'token';
    // A limiter that fails admits the read: the cache keeps serving without it.
    let admitted = true;
    try {
      const key = `${scope}/${address(request)}`;
      ({ success: admitted } = await limit.limit({ key, delta: Math.max(1, weight) }));
    } catch {}
    if (!admitted) throw new HttpError(429, 'read_limit');
    return 'anonymous';
  };
}
