import { authorize, githubKeys, type WriteIdentity } from './auth.ts';
import { cleanup, dropBlob, getScope, selectBlob } from './database.ts';
import { errorResponse, HttpError, unavailable } from './errors.ts';
import { fetchEntries } from './fetch.ts';
import { BLOB_NAME, limitsFrom, PROTOCOL_HEADER, PROTOCOL_VERSION } from './limits.ts';
import { readGate } from './reads.ts';
import { store, storeRequest, upload, uploadRequest } from './store.ts';
import { Deadline } from './streams.ts';
import { Admission } from './admission.ts';
import { Observations } from './observations.ts';

const keys = githubKeys();
const admission = new Admission();
const reads = readGate(keys);
const ROUTE = new RegExp(
  `^/projects/([a-z0-9][a-z0-9-]{0,62})/(fetch|store|blob/(${BLOB_NAME.source.slice(1, -1)}))$`,
);

// The protocol version a client states. A request without the header comes from a version 1
// client, which this server no longer serves: it answers such a request with a message to upgrade.
// The client sets the value, so it decides the shape of the answer and never who may read or store.
function clientProtocol(request: Request): number | 'invalid' {
  const stated = request.headers.get(PROTOCOL_HEADER);
  if (stated === null) return 1;
  return /^[1-9][0-9]{0,5}$/.test(stated.trim()) ? Number(stated.trim()) : 'invalid';
}

// The check of a token can load GitHub's keys, which the isolate's next requests need too. It goes
// on when its own request ends before it, as one whose client leaves does.
function kept<T>(ctx: ExecutionContext, check: Promise<T>): Promise<T> {
  ctx.waitUntil(check.catch(() => {}));
  return check;
}

async function handle(request: Request, env: Env, ctx: ExecutionContext): Promise<Response> {
  const started = Date.now();
  const id = crypto.randomUUID();
  const stats = new Observations();
  let scopeId = 'unknown';
  let operation = 'unknown';
  let outcome = 'error';
  let identity: WriteIdentity | undefined;
  let reader: 'token' | 'anonymous' | undefined;
  let waited = 0;
  let deadline: Deadline | undefined;
  let release: (() => void) | undefined;
  let response: Response;
  try {
    const limits = limitsFrom(env.LIMITS);
    const url = new URL(request.url);
    const route = ROUTE.exec(url.pathname);
    const namespaces: unknown = JSON.parse(env.NAMESPACES);
    if (
      !Array.isArray(namespaces) ||
      namespaces.length > 100 ||
      namespaces.some((value) => typeof value !== 'string')
    )
      throw new Error('Invalid namespaces');
    const known = route && namespaces.includes(route[1]);
    // A blob's path takes `GET`, a download, and `PUT`, an upload. The others take `POST`.
    if (known) {
      scopeId = route[1]!;
      operation = !route[2]!.startsWith('blob/')
        ? route[2]!
        : request.method === 'PUT'
          ? 'upload'
          : 'blob';
    }
    if (
      !known ||
      url.search ||
      request.method !== (operation === 'blob' ? 'GET' : operation === 'upload' ? 'PUT' : 'POST')
    )
      throw new HttpError(404, 'unknown_route');
    // A write lasts as long as its body takes to arrive.
    const write = operation === 'store' || operation === 'upload';
    deadline = new Deadline(
      write ? limits.deadlineMs : Math.min(limits.deadlineMs, 15000),
      request.signal,
    );
    const client = clientProtocol(request);
    if (client === 'invalid' || client < PROTOCOL_VERSION)
      throw new HttpError(400, 'client_version');
    const arrived = Date.now();
    try {
      release = await admission.acquire(write, deadline.abortSignal);
    } finally {
      waited = Date.now() - arrived;
    }
    if (operation === 'store') {
      // A request whose headers are wrong ends before it reads a row.
      const input = storeRequest(request, limits);
      // Only a write needs the namespace's policy. A read checks the switches in its own query.
      const scope = await deadline.run(getScope(env.INDEX, scopeId, stats, input.blob));
      identity = await deadline.run(kept(ctx, authorize(request, scope, keys)));
      response = await store(request, env, ctx, scope, identity, input, limits, deadline, stats);
      outcome = 'stored';
    } else if (operation === 'upload') {
      const length = uploadRequest(request, limits);
      const scope = await deadline.run(getScope(env.INDEX, scopeId, stats));
      identity = await deadline.run(kept(ctx, authorize(request, scope, keys)));
      response = await upload(
        request,
        env,
        ctx,
        scope,
        identity,
        route[3]!,
        length,
        deadline,
        stats,
      );
      outcome = 'uploaded';
    } else if (operation === 'fetch') {
      const within = deadline;
      response = await fetchEntries(
        request,
        env,
        ctx,
        scopeId,
        limits,
        deadline,
        stats,
        async (keys) => {
          reader = await within.run(kept(ctx, reads(request, env, scopeId, keys, stats)));
        },
      );
      outcome = 'hit';
    } else {
      reader = await deadline.run(kept(ctx, reads(request, env, scopeId, 1, stats)));
      const selected = await deadline.run(selectBlob(env.INDEX, scopeId, route[3]!, stats));
      if (!selected) throw new HttpError(404, 'blob_missing');
      stats.r2_operations++;
      const object = await deadline
        .run(env.ARTIFACTS.get(selected.object))
        .catch(() => unavailable());
      if (!object) {
        // R2 deleted the object by age. Its row goes too, after the response, so that the next
        // store sends the bytes again. Left in place, it would let stores share a blob that no
        // download can read.
        const gone = selected.object;
        ctx.waitUntil(
          dropBlob(env.INDEX, scopeId, route[3]!, gone).catch(() => {
            console.warn(JSON.stringify({ operation: 'blob', error: 'drop_missing_failed' }));
          }),
        );
        throw new HttpError(404, 'blob_missing');
      }
      if (object.size !== selected.size) unavailable();
      response = new Response(object.body, {
        headers: {
          'Content-Type': 'application/octet-stream',
          'Content-Length': String(object.size),
          'Cache-Control': 'no-store',
        },
      });
      outcome = 'blob';
    }
  } catch (error) {
    response = errorResponse(error);
    if (error instanceof HttpError) outcome = error.code;
  } finally {
    deadline?.dispose();
    release?.();
  }
  // Every answer states the protocol version, an error included: a client takes an answer
  // without it as a version 1 server's.
  response.headers.set(PROTOCOL_HEADER, String(PROTOCOL_VERSION));
  response.headers.set('X-Request-Id', id);
  response.headers.set('X-Remote-Cache-Deployment', env.DEPLOYMENT_ID ?? 'local');
  const sample = Math.min(1, Math.max(0, Number(env.LOG_SAMPLE_RATE) || 0));
  // Fixed sampling bounds error volume as well as successful request volume.
  if (Math.random() < sample)
    console.log(
      JSON.stringify({
        request_id: id,
        scope: scopeId,
        operation,
        client_protocol: clientProtocol(request),
        status: response.status,
        outcome,
        ...(response.status >= 400 ? { error_class: outcome } : {}),
        response_bytes: Number(response.headers.get('Content-Length') ?? 0),
        duration_ms: Date.now() - started,
        // How long the request waited for room in its isolate, also when it got none.
        admission_ms: waited,
        ...stats.toJSON(),
        ...(stats.d1_storage_bytes >= 400000000 ? { warning: 'd1_storage_400mb' } : {}),
        // How a read passed the read limit: with a `token` of the repository, or `anonymous`.
        ...(reader ? { reader } : {}),
        ...(identity
          ? {
              repository_id: identity.repository_id,
              workflow_ref: identity.workflow_ref,
              run_id: identity.run_id,
              run_attempt: identity.run_attempt,
              sha: identity.sha,
              event_name: identity.event_name,
              ref: identity.ref,
              head_ref: identity.head_ref,
              base_ref: identity.base_ref,
            }
          : {}),
      }),
    );
  return response;
}

export default {
  fetch(request, env, ctx) {
    const handled = handle(request, env, ctx);
    // When a client leaves, the runtime drops its request where it stands, before the `finally`
    // that gives the slot back, and the isolate would keep the slot taken for good. Work given to
    // `waitUntil` goes on for up to 30 seconds after that. With `enable_request_signal` the
    // request's signal ends the work at once. A deployment without the flag needs this alone.
    ctx.waitUntil(handled);
    return handled;
  },
  async scheduled(_event, env) {
    await cleanup(env);
  },
} satisfies ExportedHandler<Env>;
