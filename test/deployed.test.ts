import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { test } from 'vite-plus/test';
import { harness } from './helpers.ts';
import { failureDetail, runSuite, type Report } from '../scripts/e2e/suite.ts';
import { retireTestData, seedManual, type Admin } from '../scripts/e2e/fixtures.ts';
import { githubTokens, settingsFrom } from '../scripts/ci.ts';
import { ApiError, readTemplate, runOperator, type OperatorIO } from '../scripts/operator.ts';
import { defaults, MiB } from '../src/limits.ts';

// The event of a run decides what its token may do. A manual run's is refused, a pull request's
// stores while the namespace takes pull request uploads, and a push's stores.
// A pull request that deploys to resources of its own runs the store checks with its own token,
// the maximum payloads, a purge and the wait for Cron: nothing else uses those resources.
const modes = [
  { mode: 'manual smoke', event: 'workflow_dispatch', checks: 11, runs: 2 },
  { mode: 'pull request smoke', event: 'pull_request', checks: 14, runs: 2 },
  { mode: 'push smoke', event: 'push', checks: 20, runs: 2 },
  {
    mode: 'pull request on a deployment of its own',
    event: 'pull_request',
    own: true,
    checks: 24,
    runs: 2,
  },
];
// The limit on anonymous reads of the local deployment, in keys a minute: 32 fetches of 64 keys.
// Every request of a run comes from one address, and the other checks read far fewer keys of a
// namespace in a minute.
const readLimit = 2048;

type Harness = Awaited<ReturnType<typeof harness>>;

// The administrator of a deployment, as the suite uses it, and the rows that D1 counts as written
// by its statements.
function administrator(h: Harness): { admin: Admin; written: () => number } {
  let written = 0;
  const admin: Admin = {
    async sql(sql, params = []) {
      const result = await h.db
        .prepare(sql)
        .bind(...params)
        .all();
      written += result.meta.rows_written;
      // The suite ends the grace periods of objects with this statement while it waits for Cron.
      if (sql.startsWith('UPDATE garbage SET delete_after = 0')) await h.cron();
      return result.results;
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
    list: async () => (await h.bucket.list()).objects.map((object) => object.key),
  };
  return { admin, written: () => written };
}

// The suite's requests, sent to the harness. Each one names a client of its own. When the suite
// aborts a request, its client leaves: aborting the request to local workerd would cancel nothing.
// That takes a harness with `clients`.
function requests(h: Harness): (url: string, init?: RequestInit) => Promise<Response> {
  return async (url, init) => {
    // A body of bytes crosses Miniflare's fetch implementation whole, with its length stated.
    // A body that the suite streams stays a stream: it reaches the Worker without a
    // `Content-Length`, or with the one the suite states beside it.
    const request = new Request(url, init);
    const body =
      request.method === 'GET'
        ? {}
        : init?.body instanceof ReadableStream
          ? { body: request.body, duplex: 'half' as const }
          : { body: await request.arrayBuffer() };
    const client = randomUUID();
    const leave = () => void h.leave(client);
    init?.signal?.addEventListener('abort', leave, { once: true });
    try {
      const response = await h.mf.dispatchFetch(url, {
        method: request.method,
        headers: { ...Object.fromEntries(request.headers), 'X-Client': client },
        ...body,
      });
      const answer = await response.arrayBuffer();
      init?.signal?.throwIfAborted();
      return new Response(answer, { status: response.status, headers: response.headers });
    } finally {
      init?.signal?.removeEventListener('abort', leave);
    }
  };
}

// The operator's commands on the harness database. `purge` and `policy` need the file that setup
// wrote and D1's API, and nothing else of Cloudflare's.
function operator(h: Harness): (args: string[]) => Promise<void> {
  const refused = async () => {
    throw new Error('Unexpected operator call');
  };
  const io: OperatorIO = {
    async api(path, _method, body) {
      if (!path.endsWith('/query')) return refused();
      const { sql, params } = body as { sql: string; params: string[] };
      return [
        await h.db
          .prepare(sql)
          .bind(...params)
          .all(),
      ];
    },
    readConfig: readTemplate,
    github: refused,
    cf: refused,
    writeConfig: refused,
    lifecycle: refused,
    print() {},
  };
  return (args) => runOperator(args, io);
}

// The namespaces of staging that the harness doesn't create: it has `test` and `other`. Staging
// turns pull request uploads on for its namespaces, and a namespace here keeps an entry for as long
// as there, a retention of a day.
async function staging(h: Harness): Promise<void> {
  for (const scope of ['e2e', 'manual', 'limited'])
    await h.db
      .prepare(`INSERT INTO scopes
      (scope_id, endpoint, repository, repository_id, repository_owner_id, pull_requests)
      VALUES (?, ?, 'owner/repo', '123', '456', 1)`)
      .bind(scope, `https://cache.example.com/projects/${scope}`)
      .run();
  await h.db.prepare('UPDATE scopes SET retention_seconds = 86400').run();
}

for (const { mode, event, checks, runs, own = false } of modes)
  test(`deployed HTTP suite runs against workerd: ${mode}`, async () => {
    const writes = event === 'push' || own;
    const pullRequest = event === 'pull_request';
    const h = await harness({
      deploymentId: 'suite-local',
      namespaces: ['test', 'other', 'e2e', 'manual', 'limited'],
      readLimit,
      clients: true,
    });
    try {
      await staging(h);
      const { admin, written } = administrator(h);
      // Reuse storage for consecutive smoke runs, including previous test entries.
      for (let attempt = 0; attempt < runs; attempt++) {
        const manual = await seedManual(admin, 'suite-local');
        const report = await runSuite({
          origin: 'https://cache.example.com',
          deployment: 'suite-local',
          admin,
          writes,
          ...(pullRequest ? { pullRequest: 'feature/cache' } : {}),
          ...(own ? { own: { operate: operator(h) } } : {}),
          readLimit,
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
          request: requests(h),
        });
        assert.equal(report.results.length, checks);
        assert.ok(report.results.every((result) => result.status === 'passed'));
        assert.equal(report.mode, writes ? (pullRequest ? 'pull-request' : 'push') : 'read-only');
        assert.equal(
          report.results.some((result) => result.name.startsWith('real Cron')),
          own,
        );
        assert.equal(
          report.results.some((result) => result.name.startsWith('maximum values')),
          own,
        );
        // Only a run whose token stores uploads a blob and names it.
        assert.equal(
          report.results.some((result) => result.name.startsWith('an uploaded blob')),
          writes,
        );
        // No write that the server refused left an upload behind, a store took every blob that
        // waited, and the upload whose client left ended: no lease runs.
        assert.deepEqual(
          await admin.sql('SELECT count(*) AS live FROM uploads WHERE lease_until > unixepoch()'),
          [{ live: 0 }],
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
        // A repeated retirement leaves the retired rows alone: it writes no row.
        const retired = written();
        await retireTestData(admin);
        assert.equal(written(), retired);
      }
      // A run that stores leaves the upload whose client left. One whose own token stores also
      // leaves the older of two uploads of one name, whose lease ended when a store took the newer
      // one. A run on a deployment of its own waited until Cron removed both.
      const left = own ? 0 : runs * (writes ? 2 : pullRequest ? 1 : 0);
      assert.deepEqual(
        await admin.sql('SELECT count(*) AS left, count(blob) AS named FROM uploads'),
        [{ left, named: left }],
      );
      // Cron removes what the runs retired: each run takes a batch of entries with their value
      // objects, and the blobs' objects and the uploads once their grace periods end. The
      // namespace then holds no object and is charged for nothing.
      for (let run = 0; run < 8; run++) {
        await h.db.prepare('UPDATE garbage SET delete_after = 0').run();
        await h.db.prepare('UPDATE uploads SET lease_until = 0').run();
        await h.cron();
      }
      assert.deepEqual(await admin.sql('SELECT count(*) AS left FROM uploads'), [{ left: 0 }]);
      assert.deepEqual(
        await admin.sql("SELECT charged_bytes, entry_count FROM scopes WHERE scope_id = 'e2e'"),
        [{ charged_bytes: 0, entry_count: 0 }],
      );
      assert.deepEqual((await h.bucket.list({ prefix: 'v2_/e2e/' })).objects, []);
    } finally {
      await h.close();
    }
  });

// How much of a long body the edge reads before the Worker runs. Cloudflare's held all but the last
// byte of a 4 MiB upload, started no Worker for 15 seconds, and reset the connection.
for (const holds of [2 * MiB, defaults.blob])
  test(`the suite passes behind an edge that reads a streamed body whole before the Worker runs, and states its length: ${holds / MiB} MiB of an upload`, async () => {
    const h = await harness({
      deploymentId: 'suite-local',
      namespaces: ['test', 'other', 'e2e', 'manual', 'limited'],
      clients: true,
    });
    try {
      await staging(h);
      const { admin } = administrator(h);
      await seedManual(admin, 'suite-local');
      const send = requests(h);
      // How much the edge held back of the upload whose client leaves, and the other streamed bodies:
      // the length each stated, the bytes the edge read, and the answer.
      let held = 0;
      // How many uploads the edge read to their last byte.
      let wholes = 0;
      const streamed: { stated: number | null; read: number; status: number }[] = [];
      const report = await runSuite({
        origin: 'https://cache.example.com',
        deployment: 'suite-local',
        admin,
        writes: true,
        pollMs: 1,
        // No answer comes while the edge reads, so the suite sends the rest of a body after this.
        answerMs: 20,
        token: (aud) => h.token({ aud, event_name: 'push' }),
        async request(url, init) {
          if (!(init?.body instanceof ReadableStream)) return send(url, init);
          const length = Number(new Headers(init.headers).get('Content-Length'));
          // The upload whose client leaves. The edge reads `holds` bytes of it, and then passes them
          // on with the rest as it comes. It resets the connection of a body that stalls.
          if (length > 0 && length <= defaults.blob && url.includes('/blob/')) {
            const reader = init.body.getReader();
            const parts: Uint8Array[] = [];
            const read = async () => {
              const stalled = new AbortController();
              try {
                const part = await Promise.race([
                  reader.read(),
                  delay(2000, undefined, { signal: stalled.signal }).then(() => {
                    throw new TypeError('fetch failed', {
                      cause: Object.assign(new Error(), { code: 'ERR_HTTP2_STREAM_ERROR' }),
                    });
                  }),
                ]);
                return part.value;
              } finally {
                stalled.abort();
              }
            };
            held = 0;
            while (held < holds) {
              const part = (await read())!;
              parts.push(part);
              held += part.length;
            }
            // R2 takes a while to store a long body: its last part arrives half a second later.
            const last = held === length ? parts.pop() : undefined;
            const body = new ReadableStream<Uint8Array>({
              start: (controller) => parts.forEach((part) => controller.enqueue(part)),
              async pull(controller) {
                if (!last) return controller.enqueue((await reader.read()).value);
                await delay(500);
                controller.enqueue(last);
                controller.close();
              },
            });
            // The first of these is stored before the Worker hears that its client left.
            if (last && ++wholes === 1) {
              await send(url, { ...init, body, signal: null });
              init.signal!.throwIfAborted();
            }
            return send(url, { ...init, body });
          }
          const whole = new Uint8Array(await new Response(init.body).arrayBuffer());
          const headers = new Headers(init.headers);
          const stated = headers.get('Content-Length');
          // A body without a length gets the length the edge counted. A body that states one over
          // a limit keeps it. The Worker refuses that body by its length and reads none of it, and
          // workerd closes the connection on a client that still writes: the edge here passes on
          // the first byte alone.
          const response = await send(
            url,
            stated === null
              ? { ...init, headers, body: whole }
              : {
                  ...init,
                  headers,
                  body: new ReadableStream<Uint8Array>({
                    start: (controller) => controller.enqueue(whole.subarray(0, 1)),
                  }),
                },
          );
          streamed.push({
            stated: stated === null ? null : Number(stated),
            read: whole.length,
            status: response.status,
          });
          return response;
        },
      });
      assert.equal(report.results.length, 19);
      assert.ok(report.results.every((result) => result.status === 'passed'));
      assert.ok(held >= holds && held < holds + 4 * MiB, `${held} bytes held back`);
      // The report says how much of the upload was sent when the Worker had its row.
      assert.equal(report.left!.length, defaults.blob);
      assert.ok(report.left!.sent >= holds, `${report.left!.sent} bytes sent`);
      assert.equal(report.left!.sent === defaults.blob, holds === defaults.blob);
      // The Worker took the store and the upload that stated no length, and refused the value and
      // the blob over their limits once the edge had every byte of them.
      assert.deepEqual(
        streamed.map(({ stated, status }) => [stated, status]),
        [
          [null, 200],
          [null, 200],
          [defaults.value + 1, 413],
          [defaults.blob + 1, 413],
        ],
      );
      assert.ok(streamed.every(({ stated, read }) => stated === null || read === stated));
      // A store took the blob whose upload stated no length. The upload that was stored before the
      // Worker heard of its client still waits for a store, and another took its place in the check.
      assert.equal(wholes, holds === defaults.blob ? 2 : 0);
      assert.deepEqual(
        await admin.sql('SELECT count(*) AS live FROM uploads WHERE lease_until > unixepoch()'),
        [{ live: wholes ? 1 : 0 }],
      );
    } finally {
      await h.close();
    }
  });

test("the suite sends a request again when Cloudflare's edge answers 404 in the Worker's place, and no other answer of the edge's", async () => {
  const h = await harness({
    deploymentId: 'suite-local',
    namespaces: ['test', 'other', 'e2e', 'manual', 'limited'],
    clients: true,
  });
  try {
    await staging(h);
    const { admin } = administrator(h);
    await seedManual(admin, 'suite-local');
    const send = requests(h);
    // An edge server that doesn't have a new route yet answers `404` itself, without the
    // Worker's headers, while other servers already pass requests to the Worker.
    const edge = (status: number) =>
      new Response('error code: 1042', { status, headers: { 'CF-Ray': 'a6d811e60f69e2d8-SEA' } });
    const suite = (
      writes: boolean,
      request: (url: string, init?: RequestInit) => Promise<Response>,
    ) =>
      runSuite({
        origin: 'https://cache.example.com',
        deployment: 'suite-local',
        admin,
        writes,
        pollMs: 1,
        token: (aud) => h.token({ aud, event_name: writes ? 'push' : 'workflow_dispatch' }),
        request,
      });

    // Every third request reaches such a server, a store and an upload among them. None of them
    // reaches the Worker, and each goes again.
    let sent = 0,
      replaced = 0;
    const report = await suite(true, async (url, init) => {
      if (init?.body instanceof ReadableStream || ++sent % 3) return send(url, init);
      replaced++;
      return edge(404);
    });
    assert.equal(report.results.length, 19);
    assert.ok(report.results.every((result) => result.status === 'passed'));
    assert.ok(replaced > 30, `${replaced} requests replaced`);
    assert.equal(report.resent, replaced);

    // An edge that keeps answering `404` fails the check after ten attempts, and the job log
    // says that the Worker didn't answer.
    const failed = async (status: number) => {
      let attempts = 0;
      try {
        await suite(false, async (url, init) => {
          if (!url.endsWith('/projects/manual/fetch')) return send(url, init);
          attempts++;
          return edge(status);
        });
      } catch (error) {
        assert.match((error as Error).message, /^Cloudflare e2e failed: manual verification/);
        return { attempts, detail: failureDetail(error) };
      }
      return assert.fail('The suite passed');
    };
    const missing = await failed(404);
    assert.equal(missing.attempts, 10);
    assert.match(
      missing.detail,
      /unexpected HTTP status 404, expected 200 \(not the Worker's answer/,
    );
    // Another status without the Worker's headers is not sent again: an error page of
    // Cloudflare's can say that the Worker passed a limit.
    assert.equal((await failed(503)).attempts, 1);
  } finally {
    await h.close();
  }
});

test('the wait for Cron outlasts five failed polls in a row, and a wait that ends says what was left', async () => {
  const h = await harness({
    deploymentId: 'suite-local',
    namespaces: ['test', 'other', 'e2e', 'manual', 'limited'],
    clients: true,
  });
  try {
    await staging(h);
    const { admin } = administrator(h);
    await seedManual(admin, 'suite-local');
    // Cron never runs here, and the first `failing` polls get an error from Cloudflare's API.
    const waited = async (failing: number) => {
      let polls = 0;
      try {
        await runSuite({
          origin: 'https://cache.example.com',
          deployment: 'suite-local',
          admin: {
            ...admin,
            async sql(sql, params) {
              if (sql.includes(' AS queued') && ++polls <= failing) throw new ApiError(500);
              // The harness runs Cron after this statement of the wait.
              return sql.startsWith('UPDATE garbage') ? [] : admin.sql(sql, params);
            },
          },
          writes: true,
          own: { operate: operator(h) },
          cronTimeoutMs: 200,
          pollMs: 1,
          token: (aud) => h.token({ aud, event_name: 'push' }),
          request: requests(h),
        });
      } catch (error) {
        assert.match((error as Error).message, /^Cloudflare e2e failed: real Cron/);
        return { polls, detail: failureDetail(error) };
      }
      return assert.fail('The suite passed');
    };
    const timed = await waited(5);
    assert.ok(timed.polls > 5);
    assert.match(
      timed.detail,
      /^Cron left [1-9]\d* entries, [1-9]\d* uploads and [1-9]\d* queued objects at suite\.ts:/,
    );
    // The sixth failure in a row ends the wait, and the log has the status that the API gave.
    const refused = await waited(6);
    assert.equal(refused.polls, 6);
    assert.match(refused.detail, /^Error HTTP 500 at suite\.ts:/);
  } finally {
    await h.close();
  }
});

test('the suite waits until a new deployment has answered every request for a while before it runs its checks', async () => {
  const h = await harness({
    deploymentId: 'suite-local',
    namespaces: ['test', 'other', 'e2e', 'manual', 'limited'],
  });
  try {
    await staging(h);
    const { admin } = administrator(h);
    await seedManual(admin, 'suite-local');
    const send = requests(h);
    // A Worker created a minute ago: the edge serves it, and now and then a server answers in
    // its place, with a `500` or a `404` of its own. Here the fifth and the ninth request get
    // such an answer, and every later one reaches the Worker.
    let sent = 0;
    const edge = new Map([
      [5, 500],
      [9, 404],
    ]);
    const report = await runSuite({
      origin: 'https://cache.example.com',
      deployment: 'suite-local',
      admin,
      writes: false,
      pollMs: 1,
      // The deployment is ready once it has answered every request for this long.
      settleMs: 100,
      token: (aud) => h.token({ aud, event_name: 'workflow_dispatch' }),
      async request(url, init) {
        const status = edge.get(++sent);
        return status === undefined
          ? send(url, init)
          : new Response('Internal Server Error', {
              status,
              headers: { 'CF-Ray': 'a6d81e13d9a3100a-SEA' },
            });
      },
    });
    // Both answers fell in the wait, which began again after each: no check saw them, and no
    // check's request went again.
    assert.ok(report.results.every((result) => result.status === 'passed'));
    assert.equal(report.resent, 0);
    assert.ok(report.results[0]!.duration_ms >= 100, `${report.results[0]!.duration_ms} ms`);
  } finally {
    await h.close();
  }
});

test('the suite checks the read limit only of a deployment that has one, and fails when no read is refused', async () => {
  // This deployment has no limit: its Worker has no `READS` binding.
  const h = await harness({
    deploymentId: 'suite-local',
    namespaces: ['test', 'other', 'e2e', 'manual', 'limited'],
  });
  const check = 'anonymous reads past the limit get 429';
  try {
    await staging(h);
    const { admin } = administrator(h);
    await seedManual(admin, 'suite-local');
    let recorded: Report | undefined;
    let flood = 0;
    const send = requests(h);
    const run = (limit?: number) =>
      runSuite({
        origin: 'https://cache.example.com',
        deployment: 'suite-local',
        admin,
        writes: false,
        ...(limit === undefined ? {} : { readLimit: limit }),
        pollMs: 1,
        token: (aud) => h.token({ aud, event_name: 'workflow_dispatch' }),
        request(url, init) {
          if (url.endsWith('/projects/limited/fetch')) flood++;
          return send(url, init);
        },
        async record(report) {
          recorded = report;
        },
      });
    // Without a limit the suite has ten checks, and none of the limit.
    const report = await run();
    assert.equal(report.results.length, 10);
    assert.ok(report.results.every((result) => result.status === 'passed'));
    assert.ok(report.results.every((result) => !result.name.startsWith(check)));
    assert.equal(flood, 0);
    // Told of a limit of 128 keys that the deployment doesn't have, the suite sends its fetches
    // of 64 keys 16 at a time, stops once they name seven times the limit, and fails.
    await assert.rejects(run(128), new RegExp(`Cloudflare e2e failed: ${check}`));
    assert.equal(flood, 16);
    assert.deepEqual(
      recorded!.results.filter((result) => result.status === 'failed').map((result) => result.name),
      [
        'anonymous reads past the limit get 429, and a read with a token of the repository is served',
      ],
    );
    assert.equal(recorded!.results.at(-1)!.error, 'Assertion failed');
  } finally {
    await h.close();
  }
});

test('a failed check tells the job log the status it got, who answered and where the suite failed, and no other header or body', async () => {
  const h = await harness({
    deploymentId: 'suite-local',
    namespaces: ['test', 'other', 'e2e', 'manual', 'limited'],
  });
  try {
    await staging(h);
    const { admin } = administrator(h);
    await seedManual(admin, 'suite-local');
    const send = requests(h);
    // The suite against a deployment whose answer to the manual fixture's fetch is replaced.
    const failure = async (answer: (response: Response) => Response | Promise<Response>) => {
      try {
        await runSuite({
          origin: 'https://cache.example.com',
          deployment: 'suite-local',
          admin,
          writes: false,
          pollMs: 1,
          token: (aud) => h.token({ aud, event_name: 'workflow_dispatch' }),
          async request(url, init) {
            const response = await send(url, init);
            return url.endsWith('/projects/manual/fetch') ? answer(response) : response;
          },
        });
      } catch (error) {
        assert.match((error as Error).message, /^Cloudflare e2e failed: manual verification/);
        return failureDetail(error);
      }
      return assert.fail('The suite passed');
    };
    const secret = 'secret-body-and-header';
    // An unexpected status: the suite's own message names the route and the status.
    const status = await failure(
      (response) =>
        new Response(secret, { status: 503, headers: [...response.headers, ['X-Secret', secret]] }),
    );
    assert.match(
      status,
      /^manual\/fetch: unexpected HTTP status 503, expected 200 \(the Worker's answer\) at suite\.ts:\d+( < suite\.ts:\d+)*$/,
    );
    // The Worker's own error is a fixed text, which names the cause of a 503.
    const own = await failure(
      (response) =>
        new Response('Service unavailable (deadline)', { status: 503, headers: response.headers }),
    );
    assert.match(
      own,
      /^manual\/fetch: unexpected HTTP status 503, expected 200 \(the Worker's answer "Service unavailable \(deadline\)"\) at suite\.ts:/,
    );
    // An answer without the Worker's header came from Cloudflare: its error code and the
    // request's ray, and nothing else of its page.
    const platform = await failure(
      () =>
        new Response(`<title>Worker threw exception | Error 1101</title>${secret}`, {
          status: 500,
          headers: { 'CF-Ray': '8f1a2b3c4d5e6f70-IAD', 'X-Secret': secret },
        }),
    );
    assert.match(
      platform,
      /^manual\/fetch: unexpected HTTP status 500, expected 200 \(not the Worker's answer, Cloudflare error 1101, ray 8f1a2b3c4d5e6f70-IAD\) at suite\.ts:/,
    );
    const unknown = await failure(
      () => new Response(secret, { status: 502, headers: { 'CF-Ray': secret } }),
    );
    assert.match(
      unknown,
      /^manual\/fetch: unexpected HTTP status 502, expected 200 \(not the Worker's answer\) at suite\.ts:/,
    );
    // A header that differs: Node writes that message from the two values, so the log gets the
    // comparison's name and its place alone.
    const header = await failure((response) => {
      const headers = new Headers(response.headers);
      headers.set('Cache-Control', secret);
      return new Response(response.body, { status: response.status, headers });
    });
    assert.match(header, /^assertion strictEqual at suite\.ts:\d+( < suite\.ts:\d+)*$/);
    // A request that fails: the error's name and the code of its cause.
    const network = await failure(() => {
      throw new TypeError(`fetch failed ${secret}`, {
        cause: Object.assign(new Error(secret), { code: 'EPIPE' }),
      });
    });
    assert.match(network, /^TypeError EPIPE( at suite\.ts:\d+( < suite\.ts:\d+)*)?$/);
    for (const detail of [status, own, platform, unknown, header, network])
      assert.ok(!detail.includes(secret), detail);
    // Another error tells nothing.
    assert.equal(failureDetail(new Error('Use deploy staging', { cause: new Error(secret) })), '');
    assert.equal(failureDetail('text'), '');
  } finally {
    await h.close();
  }
});

test('an upload that ends before its client leaves fails its check, and the job log gets no token and no address', async () => {
  const h = await harness({
    deploymentId: 'suite-local',
    namespaces: ['test', 'other', 'e2e', 'manual', 'limited'],
  });
  try {
    await staging(h);
    const { admin } = administrator(h);
    await seedManual(admin, 'suite-local');
    const send = requests(h);
    // The suite against a deployment that ends this upload itself, with the request's `init`.
    const failure = async (end: (url: string, init: RequestInit) => Promise<Response>) => {
      try {
        await runSuite({
          origin: 'https://cache.example.com',
          deployment: 'suite-local',
          admin,
          writes: false,
          pullRequest: 'feature/cache',
          pollMs: 1,
          answerMs: 20,
          token: (aud) =>
            h.token({
              aud,
              event_name: 'pull_request',
              ref: 'refs/pull/718/merge',
              head_ref: 'feature/cache',
              base_ref: 'main',
            }),
          request: (url, init) =>
            init?.body instanceof ReadableStream && new Headers(init.headers).has('Content-Length')
              ? end(url, init)
              : send(url, init),
        });
      } catch (error) {
        assert.match(
          (error as Error).message,
          /^Cloudflare e2e failed: an upload whose client leaves/,
        );
        return failureDetail(error);
      }
      return assert.fail('The suite passed');
    };
    // An answer, and a request that fails. Both carry what the request sent.
    const said = (url: string, init: RequestInit) => `${url} ${JSON.stringify(init.headers)}`;
    const answered = await failure(
      async (url, init) =>
        new Response(said(url, init), {
          status: 503,
          headers: { 'VP-Remote-Cache-Protocol': '2' },
        }),
    );
    assert.match(
      answered,
      /^HTTP status 503 before the client left \(the Worker's answer\) at suite\.ts:\d+( < suite\.ts:\d+)*$/,
    );
    const failed = await failure(async (url, init) => {
      throw new TypeError(said(url, init), {
        cause: Object.assign(new Error(said(url, init)), { code: 'EPIPE' }),
      });
    });
    assert.match(
      failed,
      /^TypeError after \d+ of 67108864 bytes EPIPE( at suite\.ts:\d+( < suite\.ts:\d+)*)?$/,
    );
  } finally {
    await h.close();
  }
});

test('retirement ends the lease of an upload in flight in the namespaces of the suite, and a repeat writes no row', async () => {
  const h = await harness();
  try {
    const { admin, written } = administrator(h);
    // An upload in flight and one whose lease ended long ago in a namespace of the suite, and an
    // upload in flight in a namespace that the suite leaves alone.
    for (const [id, scope, lease] of [
      ['running', 'other', 'unixepoch() + 900'],
      ['ended', 'other', '100'],
      ['kept', 'test', 'unixepoch() + 900'],
    ] as const)
      await h.db
        .prepare(`INSERT INTO uploads (upload_id, scope_id, seq, policy_version, lease_until, object, charged_bytes)
        SELECT ?1, scope_id, (SELECT coalesce(max(seq), 0) + 1 FROM uploads), policy_version, ${lease}, ?1 || '/value', 0
        FROM scopes WHERE scope_id = ?2`)
        .bind(id, scope)
        .run();
    const leases = () =>
      admin.sql(`SELECT upload_id, CASE WHEN lease_until > unixepoch() THEN 'runs'
        WHEN lease_until > unixepoch() - 60 THEN 'ended now' ELSE 'ended long ago' END AS lease
        FROM uploads ORDER BY upload_id`);
    await retireTestData(admin);
    assert.deepEqual(await leases(), [
      { upload_id: 'ended', lease: 'ended long ago' },
      { upload_id: 'kept', lease: 'runs' },
      { upload_id: 'running', lease: 'ended now' },
    ]);
    // The one upload whose lease ran is the one row written.
    assert.equal(written(), 1);
    await retireTestData(admin);
    assert.equal(written(), 1);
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

test('a pull request that changes migrations gets a deployment of its own, where its token stores', () => {
  const env = {
    REMOTE_CACHE_WORKERS_SUBDOMAIN: 'example',
    GITHUB_REPOSITORY: 'owner/repo',
    GITHUB_REPOSITORY_ID: '123',
    REMOTE_CACHE_SOURCE_SHA: 'a'.repeat(40),
    GITHUB_RUN_ID: '42',
    GITHUB_RUN_ATTEMPT: '2',
    REMOTE_CACHE_DEFAULT_BRANCH: 'main',
    GITHUB_REF: 'refs/pull/718/merge',
    GITHUB_EVENT_NAME: 'pull_request',
  };
  // Without the variable, and with it empty, the run uses shared staging and stores nothing.
  for (const shared of [
    settingsFrom(env),
    settingsFrom({ ...env, REMOTE_CACHE_ISOLATED_PR: '' }),
  ]) {
    assert.equal(shared.name, 'vp-cache-ci-staging');
    assert.equal(shared.isolated, undefined);
    assert.equal(shared.writes, false);
  }
  const own = settingsFrom({ ...env, REMOTE_CACHE_ISOLATED_PR: '718' });
  assert.equal(own.name, 'vp-cache-ci-pr718');
  assert.equal(own.origin, 'https://vp-cache-ci-pr718.example.workers.dev');
  assert.equal(own.isolated, 718);
  assert.equal(own.writes, true);
  assert.equal(
    settingsFrom({
      ...env,
      REMOTE_CACHE_ISOLATED_PR: '9999999',
      REMOTE_CACHE_RESOURCE_PREFIX: `${'a'.repeat(31)}-ci`,
    }).name.length,
    44,
  );
  // Another pull request gets other resources.
  assert.equal(settingsFrom({ ...env, REMOTE_CACHE_ISOLATED_PR: '719' }).name, 'vp-cache-ci-pr719');
  for (const number of ['0', '-1', '1.5', '007', 'main', '12345678', ' 718'])
    assert.throws(() => settingsFrom({ ...env, REMOTE_CACHE_ISOLATED_PR: number }), /pull request/);
  // Only a pull request's run has a deployment of its own.
  for (const GITHUB_EVENT_NAME of ['push', 'workflow_dispatch'])
    assert.throws(
      () =>
        settingsFrom({
          ...env,
          GITHUB_EVENT_NAME,
          GITHUB_REF: 'refs/heads/main',
          REMOTE_CACHE_ISOLATED_PR: '718',
        }),
      /pull request/,
    );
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
