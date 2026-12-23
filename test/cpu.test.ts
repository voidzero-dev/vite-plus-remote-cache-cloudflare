import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { URL, fileURLToPath } from 'node:url';
import { Miniflare, convertV4MiniflareOptions } from 'miniflare';
import { test } from 'vite-plus/test';
import {
  CHECK_HEADER,
  cpuLines,
  readEvent,
  startTail,
  summarize,
  type Invocation,
  type Socket,
} from '../scripts/ci/cpu.ts';
import { ApiError } from '../scripts/operator.ts';

const SECRET = 'eyJhbGciOiJSUzI1NiJ9.secret-token-of-the-run';

// A tail event as Cloudflare sends it for a request, with what a report must leave out.
function requestEvent(
  path: string,
  fields: Record<string, unknown> = {},
  headers: Record<string, string> = {},
  method = 'POST',
) {
  return {
    outcome: 'ok',
    scriptName: 'vp-cache-ci-pr111',
    cpuTime: 3,
    wallTime: 41,
    eventTimestamp: 1766300000000,
    logs: [{ level: 'log', message: [`{"repository":"owner/repo","token":"${SECRET}"}`] }],
    exceptions: [{ name: 'Error', message: SECRET }],
    event: {
      request: {
        url: `https://vp-cache-ci-pr111.example.workers.dev${path}?token=${SECRET}`,
        method,
        headers: {
          authorization: `Bearer ${SECRET}`,
          'cf-connecting-ip': '203.0.113.7',
          ...headers,
        },
        cf: { colo: 'IAD', asOrganization: SECRET },
      },
      response: { status: 200 },
    },
    ...fields,
  };
}

const invocation = (fields: Partial<Invocation> = {}): Invocation => ({
  check: 1,
  operation: 'fetch',
  outcome: 'ok',
  status: 200,
  cpu_ms: 1,
  wall_ms: 10,
  ...fields,
});

test('a tail event becomes numbers and words of fixed lists, and nothing else of it', () => {
  const fetched = readEvent(
    requestEvent('/projects/e2e/fetch', {}, { 'x-remote-cache-check': '7' }),
  );
  assert.deepEqual(fetched, {
    check: 7,
    operation: 'fetch',
    outcome: 'ok',
    status: 200,
    cpu_ms: 3,
    wall_ms: 41,
  });
  assert.ok(!JSON.stringify(fetched).includes('secret'));

  // The header's name in any case, and the operations of the routes.
  const stored = readEvent(
    requestEvent(
      '/projects/e2e/store',
      { cpuTime: 12, outcome: 'exceededCpu', event: undefined },
      {},
    ),
  );
  assert.deepEqual(stored, {
    check: 0,
    operation: 'other',
    outcome: 'exceededCpu',
    status: null,
    cpu_ms: 12,
    wall_ms: 41,
  });
  assert.equal(
    (readEvent(requestEvent('/projects/e2e/store', {}, { [CHECK_HEADER]: '12' })) as Invocation)
      .operation,
    'store',
  );
  // Cloudflare replaces parts of an address that look like secrets. A blob's path takes a
  // download, and an upload as a `PUT`.
  const operation = (path: string, method: string) =>
    (readEvent(requestEvent(path, {}, {}, method)) as Invocation).operation;
  assert.equal(operation('/projects/e2e/blob/REDACTED', 'GET'), 'blob');
  assert.equal(operation('/projects/e2e/blob/REDACTED', 'PUT'), 'upload');
  // Another method on the path is refused as a download, and `PUT` is no upload elsewhere.
  for (const method of ['POST', 'HEAD', 'put', SECRET])
    assert.equal(operation('/projects/e2e/blob/REDACTED', method), 'blob', method);
  assert.equal(operation('/projects/e2e/store', 'PUT'), 'store');
  assert.equal(operation('/projects/e2e/fetch', 'PUT'), 'fetch');
  assert.equal(operation('/projects/e2e', 'PUT'), 'other');
  // A report keeps nothing of the method or the blob's name.
  const upload = readEvent(
    requestEvent(`/projects/e2e/blob/sha256-${SECRET}`, {}, { [CHECK_HEADER]: '9' }, 'PUT'),
  );
  assert.deepEqual(upload, {
    check: 9,
    operation: 'upload',
    outcome: 'ok',
    status: 200,
    cpu_ms: 3,
    wall_ms: 41,
  });
  const named = requestEvent('/projects/e2e/blob/REDACTED');
  (named.event.request as { method: unknown }).method = { secret: SECRET };
  assert.ok(!JSON.stringify(readEvent(named)).includes('secret'));
  assert.equal((readEvent(named) as Invocation).operation, 'blob');
  assert.equal((readEvent(requestEvent('/projects/e2e')) as Invocation).operation, 'other');
  assert.equal((readEvent(requestEvent('/projects/e2e/fetched')) as Invocation).operation, 'other');

  // A Cron run has no request.
  assert.deepEqual(
    readEvent({
      outcome: 'ok',
      cpuTime: 2,
      wallTime: 90,
      event: { cron: '*/5 * * * *', scheduledTime: 1766300000000 },
    }),
    { check: 0, operation: 'scheduled', outcome: 'ok', status: null, cpu_ms: 2, wall_ms: 90 },
  );
});

test('the event of a Cron run says what the run removed, and keeps nothing else of its log', () => {
  const run = (...logs: unknown[]) =>
    readEvent({ outcome: 'ok', cpuTime: 2, wallTime: 90, event: { cron: '* * * * *' }, logs });
  const line = (fields: Record<string, unknown>) => ({
    level: 'log',
    message: [JSON.stringify({ operation: 'cleanup', ...fields })],
  });
  const counts = { expired: 16, uploads: 2, objects: 1000 };
  const seen = {
    check: 0,
    operation: 'scheduled',
    outcome: 'ok',
    status: null,
    cpu_ms: 2,
    wall_ms: 90,
  };
  // A step that failed logs a line of its own before the one with the counts.
  assert.deepEqual(
    run(
      { level: 'warn', message: [SECRET] },
      line({ error: 'expiry_failed' }),
      line({ ...counts, d1_rows_read: 251, extra: SECRET }),
    ),
    { ...seen, removed: counts },
  );
  // Counts that are none, another operation, and logs that are no lines.
  for (const log of [
    line({ ...counts, expired: SECRET }),
    line({ ...counts, uploads: -1 }),
    line({ ...counts, objects: 1001 }),
    line({ expired: 1, uploads: 1 }),
    { message: [JSON.stringify({ operation: 'store', ...counts })] },
    { message: 7 },
    { message: [] },
    null,
    SECRET,
  ])
    assert.deepEqual(run(log), seen);
  assert.deepEqual(
    readEvent({ outcome: 'ok', cpuTime: 2, wallTime: 90, event: { cron: '* * * * *' }, logs: 'x' }),
    seen,
  );
  // A request's log lines are not read.
  assert.ok(
    !(
      'removed' in
      (readEvent(requestEvent('/projects/e2e/fetch', { logs: [line(counts)] })) as Invocation)
    ),
  );
});

test('a tail event that states something else than expected loses that part alone', () => {
  // An outcome outside the list, durations that are no durations, a status that is none, and a
  // header that is no check number.
  for (const header of ['0', '1000', '7; drop', SECRET, ' 7'])
    assert.equal(
      (readEvent(requestEvent('/projects/e2e/fetch', {}, { [CHECK_HEADER]: header })) as Invocation)
        .check,
      0,
      header,
    );
  const odd = requestEvent('/projects/e2e/fetch', {
    outcome: SECRET,
    cpuTime: '3',
    wallTime: -1,
  });
  (odd.event.response as { status: unknown }).status = SECRET;
  assert.deepEqual(readEvent(odd), {
    check: 0,
    operation: 'fetch',
    outcome: 'unknown',
    status: null,
    cpu_ms: null,
    wall_ms: null,
  });
  for (const cpuTime of [Infinity, Number.NaN, 3_600_000, null, undefined, {}])
    assert.equal(
      (readEvent(requestEvent('/projects/e2e/fetch', { cpuTime })) as Invocation).cpu_ms,
      null,
    );
  // An address that is none.
  const unparsed = requestEvent('/projects/e2e/fetch');
  unparsed.event.request.url = SECRET;
  assert.equal((readEvent(unparsed) as Invocation).operation, 'other');

  // Cloudflare's notice that it drops events, the notice that it stopped, and what is no event.
  assert.equal(
    readEvent({ outcome: 'ok', event: { type: 'overload', message: 'Tail is in sampling mode' } }),
    'sampling',
  );
  assert.equal(readEvent({ event: { type: 'overload-stop', message: 'Tail left it' } }), null);
  assert.equal(readEvent({ type: 'overload', message: 'Tail is in sampling mode' }), 'sampling');
  for (const message of [null, 'text', 7, [], {}, { event: {} }])
    assert.equal(readEvent(message), null);
});

test('the report counts each operation and each check, and says what the tail missed', () => {
  const seen = {
    invocations: [
      invocation({ check: 1, cpu_ms: 1 }),
      invocation({ check: 1, cpu_ms: 4 }),
      invocation({ check: 1, cpu_ms: 2, wall_ms: 300 }),
      invocation({ check: 1, operation: 'blob', cpu_ms: 2 }),
      invocation({ check: 2, operation: 'upload', cpu_ms: 1, wall_ms: 1500 }),
      invocation({ check: 2, operation: 'upload', cpu_ms: 3 }),
      invocation({ check: 2, operation: 'store', cpu_ms: 11, wall_ms: 900 }),
      invocation({ check: 2, operation: 'store', cpu_ms: 10, outcome: 'canceled' }),
      invocation({
        check: 2,
        operation: 'store',
        cpu_ms: null,
        outcome: 'exceededCpu',
        status: null,
      }),
      invocation({ check: 0, operation: 'scheduled', cpu_ms: 6, wall_ms: 80, status: null }),
      invocation({
        check: 0,
        operation: 'scheduled',
        cpu_ms: 7,
        status: null,
        removed: { expired: 16, uploads: 2, objects: 0 },
      }),
      // A run that found nothing due gets no line of its own.
      invocation({
        check: 0,
        operation: 'scheduled',
        cpu_ms: 1,
        status: null,
        removed: { expired: 0, uploads: 0, objects: 0 },
      }),
    ],
    sampling: false,
  };
  // The second check sent six requests, uploads and stores, and the tail saw five. The third
  // check ended no check of the suite, so it has no name.
  const report = summarize(
    seen,
    new Map([
      [2, 6],
      [1, 4],
      [3, 1],
    ]),
    ['reads', 'stores'],
  );
  // An upload and a download share a path and are two operations. The operations come in one
  // order, whatever the order of the events.
  assert.deepEqual(report, {
    limit_ms: 10,
    sampling: false,
    requests: 11,
    seen: 9,
    operations: [
      {
        operation: 'fetch',
        invocations: 3,
        cpu_ms: { median: 2, max: 4 },
        wall_ms_max: 300,
        over_limit: 0,
        failed: {},
      },
      {
        operation: 'store',
        invocations: 3,
        cpu_ms: { median: 10, max: 11 },
        wall_ms_max: 900,
        over_limit: 1,
        failed: { canceled: 1, exceededCpu: 1 },
      },
      {
        operation: 'upload',
        invocations: 2,
        cpu_ms: { median: 1, max: 3 },
        wall_ms_max: 1500,
        over_limit: 0,
        failed: {},
      },
      {
        operation: 'blob',
        invocations: 1,
        cpu_ms: { median: 2, max: 2 },
        wall_ms_max: 10,
        over_limit: 0,
        failed: {},
      },
      {
        operation: 'scheduled',
        invocations: 3,
        cpu_ms: { median: 6, max: 7 },
        wall_ms_max: 80,
        over_limit: 0,
        failed: {},
      },
    ],
    checks: [
      {
        check: 'reads',
        requests: 4,
        invocations: 4,
        cpu_ms: { median: 2, max: 4 },
        wall_ms_max: 300,
        over_limit: 0,
        failed: {},
      },
      {
        check: 'stores',
        requests: 6,
        invocations: 5,
        cpu_ms: { median: 3, max: 11 },
        wall_ms_max: 1500,
        over_limit: 1,
        failed: { canceled: 1, exceededCpu: 1 },
      },
      {
        check: 'check 3',
        requests: 1,
        invocations: 0,
        cpu_ms: null,
        wall_ms_max: null,
        over_limit: 0,
        failed: {},
      },
    ],
    invocations: seen.invocations,
  });
  // The log names every operation, and the checks that used half the allowance or broke.
  assert.deepEqual(cpuLines(report), [
    "CPU time on Cloudflare, from the Worker's tail: 9 of 11 requests seen. Workers Free allows 10 ms a request.",
    '- fetch: 3 invocations, CPU median 2 ms, max 4 ms, wall max 300 ms',
    '- store: 3 invocations, CPU median 10 ms, max 11 ms, wall max 900 ms, 1 over 10 ms, 1 canceled, 1 exceededCpu',
    '- upload: 2 invocations, CPU median 1 ms, max 3 ms, wall max 1500 ms',
    '- blob: 1 invocations, CPU median 2 ms, max 2 ms, wall max 10 ms',
    '- scheduled: 3 invocations, CPU median 6 ms, max 7 ms, wall max 80 ms',
    '- a Cron run removed 16 entries, 2 uploads and 0 queued objects: CPU 7 ms',
    '- check "stores": 5 invocations, CPU median 3 ms, max 11 ms, wall max 1500 ms, 1 over 10 ms, 1 canceled, 1 exceededCpu',
  ]);
  assert.match(
    cpuLines({ ...report, sampling: true })[0]!,
    /9 of 11 requests seen, and Cloudflare dropped events\./,
  );
  // A tail that carried no CPU time, and a run without a tail.
  assert.deepEqual(
    cpuLines(
      summarize(
        { invocations: [invocation({ cpu_ms: null })], sampling: false },
        new Map([[1, 1]]),
        [],
      ),
    ),
    [
      "CPU time on Cloudflare, from the Worker's tail: 1 of 1 requests seen. Workers Free allows 10 ms a request.",
      '- fetch: 1 invocations, no CPU time reported, wall max 10 ms',
      '- scheduled: the tail recorded no Cron run',
    ],
  );
  assert.deepEqual(cpuLines({ ...report, unavailable: 'the tail got HTTP 403' }), [
    'CPU time on Cloudflare: not measured (the tail got HTTP 403)',
  ]);
});

// A socket that a test drives: it opens or fails when told to, and delivers what it is given.
function fakeSocket() {
  const listeners = new Map<string, ((event: { data?: unknown }) => void)[]>();
  const socket = {
    binaryType: 'blob',
    sent: [] as string[],
    closed: false,
    addEventListener(type: string, listener: (event: { data?: unknown }) => void) {
      listeners.set(type, [...(listeners.get(type) ?? []), listener]);
    },
    send(data: string) {
      socket.sent.push(data);
    },
    close() {
      socket.closed = true;
    },
    emit(type: string, data?: unknown) {
      for (const listener of listeners.get(type) ?? []) listener({ data });
    },
  };
  return socket satisfies Socket;
}

function fakeApi(result: unknown = { id: 'tail-1', url: 'wss://tail.example/tail-1' }) {
  const calls: [path: string, method: string | undefined, body: unknown][] = [];
  return {
    calls,
    async api(path: string, method?: string, body?: unknown) {
      calls.push([path, method, body]);
      return method === 'POST' ? result : null;
    },
  };
}

const fast = { open: 200, settled: 10, quiet: 60, most: 500 };

test('a tail collects the events of every encoding until the run sent requests are seen', async () => {
  const io = fakeApi();
  const socket = fakeSocket();
  const urls: string[] = [];
  const opening = startTail(
    io,
    'vp-cache-ci-pr111',
    (url) => {
      urls.push(url);
      return socket;
    },
    fast,
  );
  await new Promise((resolve) => setImmediate(resolve));
  socket.emit('open');
  const tail = await opening;
  assert.deepEqual(io.calls, [
    ['/workers/scripts/vp-cache-ci-pr111/tails', 'POST', { filters: [] }],
  ]);
  assert.deepEqual(urls, ['wss://tail.example/tail-1']);
  assert.equal(socket.binaryType, 'arraybuffer');
  assert.deepEqual(socket.sent, ['{"debug":false}']);

  const event = (check: number) =>
    JSON.stringify(requestEvent('/projects/e2e/fetch', {}, { [CHECK_HEADER]: String(check) }));
  socket.emit('message', event(1));
  socket.emit('message', new TextEncoder().encode(event(2)).buffer);
  socket.emit('message', Buffer.from(event(3)));
  socket.emit('message', new Blob([event(4)]));
  // What is no JSON or no event is skipped, and a Cron run counts for no request.
  socket.emit('message', 'not JSON');
  socket.emit('message', JSON.stringify({ event: {} }));
  socket.emit(
    'message',
    JSON.stringify({ outcome: 'ok', cpuTime: 2, event: { cron: '* * * * *' } }),
  );
  socket.emit(
    'message',
    JSON.stringify({ outcome: 'ok', event: { type: 'overload', message: 'sampling' } }),
  );
  // The fifth request's event arrives while the run waits for it.
  setTimeout(() => socket.emit('message', event(5)), 30);
  const seen = await tail.stop(5);
  assert.deepEqual(
    seen.invocations.map((item) => item.check),
    [1, 2, 3, 4, 0, 5],
  );
  assert.equal(seen.sampling, true);
  assert.equal(socket.closed, true);
  assert.deepEqual(io.calls.at(-1), [
    '/workers/scripts/vp-cache-ci-pr111/tails/tail-1',
    'DELETE',
    undefined,
  ]);
});

test('a tail that misses events ends after a quiet time, and one that never connects is removed', async () => {
  const io = fakeApi();
  const socket = fakeSocket();
  const opening = startTail(io, 'worker', () => socket, fast);
  await new Promise((resolve) => setImmediate(resolve));
  socket.emit('open');
  const tail = await opening;
  socket.emit(
    'message',
    JSON.stringify(requestEvent('/projects/e2e/fetch', {}, { [CHECK_HEADER]: '1' })),
  );
  const started = Date.now();
  const seen = await tail.stop(3);
  assert.equal(seen.invocations.length, 1);
  assert.ok(Date.now() - started >= fast.quiet);
  assert.ok(Date.now() - started < fast.most);

  // A socket that fails, one that closes, one that never opens, and a connection that throws.
  for (const fail of ['error', 'close', 'never', 'throw']) {
    const failing = fakeApi();
    const broken = fakeSocket();
    const attempt = startTail(
      failing,
      'worker',
      () => {
        if (fail === 'throw') throw new Error(`no route to ${SECRET}`);
        return broken;
      },
      fast,
    );
    const rejected = assert.rejects(attempt, { message: 'The tail did not connect' });
    await new Promise((resolve) => setImmediate(resolve));
    if (fail === 'error' || fail === 'close') broken.emit(fail);
    await rejected;
    assert.deepEqual(
      failing.calls.at(-1),
      ['/workers/scripts/worker/tails/tail-1', 'DELETE', undefined],
      fail,
    );
  }
});

test('a tail starts only at an address Cloudflare gave it, and a refused start keeps its status', async () => {
  for (const result of [
    null,
    {},
    { id: 'tail-1' },
    { id: 'a/b', url: 'wss://tail.example/x' },
    { id: 'tail-1', url: 'https://tail.example/x' },
    { id: 'tail-1', url: 'ws://tail.example/x' },
    { id: 'tail-1', url: 7 },
  ])
    await assert.rejects(
      startTail(fakeApi(result), 'worker', () => assert.fail('connected'), fast),
      { message: 'Cloudflare started no tail' },
    );
  // The token may not start a tail: the run reports the status and goes on.
  await assert.rejects(
    startTail(
      {
        async api() {
          throw new ApiError(403, 'POST /workers/scripts/worker/tails', 'Authentication error');
        },
      },
      'worker',
      () => assert.fail('connected'),
      fast,
    ),
    (error) => error instanceof ApiError && error.status === 403,
  );
});

test('a tail reads events from a WebSocket server that speaks the tail protocol', async () => {
  // The server answers the client's first message with two events, one as text and one as bytes.
  const mf = new Miniflare(
    convertV4MiniflareOptions({
      // Tests must not discover or restart other local dev sessions.
      unsafeDevRegistryPath: '',
      unsafeRegisterWorker: false,
      compatibilityDate: '2026-09-11',
      modules: true,
      script: `export default {
      fetch(request) {
        const protocol = request.headers.get('Sec-WebSocket-Protocol');
        if (request.headers.get('Upgrade') !== 'websocket' || protocol !== 'trace-v1')
          return new Response('expected a tail client', { status: 426 });
        const [client, server] = Object.values(new WebSocketPair());
        server.accept();
        server.addEventListener('message', (message) => {
          if (JSON.parse(message.data).debug !== false) return;
          const event = (check, cpuTime) => JSON.stringify({
            outcome: 'ok', cpuTime, wallTime: 20,
            event: {
              request: { url: 'https://worker.example/projects/e2e/fetch', method: 'POST',
                headers: { 'x-remote-cache-check': String(check) } },
              response: { status: 200 },
            },
          });
          server.send(event(1, 3));
          server.send(new TextEncoder().encode(event(2, 7)));
        });
        return new Response(null, {
          status: 101, webSocket: client, headers: { 'Sec-WebSocket-Protocol': protocol },
        });
      },
    }`,
    }),
  );
  try {
    const address = await mf.ready;
    const io = fakeApi({ id: 'tail-1', url: `ws://127.0.0.1:${address.port}/tail-1` });
    const tail = await startTail(io, 'worker', undefined, {
      open: 5000,
      settled: 50,
      quiet: 2000,
      most: 5000,
    });
    const seen = await tail.stop(2);
    assert.deepEqual(
      seen.invocations.map((item) => [item.check, item.cpu_ms, item.status]),
      [
        [1, 3, 200],
        [2, 7, 200],
      ],
    );
  } finally {
    await mf.dispose();
  }
});

test('a command that used a tail ends, with its output and exit code, when the server never answers the closing handshake', async () => {
  // Node keeps running while a WebSocket waits for the server's answer to its closing handshake.
  // The server here completes the opening handshake and then says nothing, so only `leave` ends
  // the process.
  const module = fileURLToPath(new URL('../scripts/ci/cpu.ts', import.meta.url));
  const script = `
    import { createHash } from 'node:crypto';
    import { createServer } from 'node:net';
    import { leave, startTail } from ${JSON.stringify(module)};
    const server = createServer((socket) => {
      socket.once('data', (data) => {
        const key = /sec-websocket-key: (.+)\\r\\n/i.exec(data.toString())[1];
        const accept = createHash('sha1')
          .update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11')
          .digest('base64');
        socket.write(
          'HTTP/1.1 101 Switching Protocols\\r\\nUpgrade: websocket\\r\\nConnection: Upgrade\\r\\n' +
            'Sec-WebSocket-Accept: ' + accept + '\\r\\nSec-WebSocket-Protocol: trace-v1\\r\\n\\r\\n',
        );
        socket.on('data', () => {});
      });
    });
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
    const io = { api: async (path, method) =>
      method === 'POST' ? { id: 'tail-1', url: 'ws://127.0.0.1:' + server.address().port + '/' } : null };
    const tail = await startTail(io, 'worker', undefined, { open: 5000, settled: 10, quiet: 50, most: 500 });
    await tail.stop(0);
    console.log('x'.repeat(200000));
    console.error('the last line');
    process.exitCode = 7;
    await leave();
  `;
  const started = Date.now();
  const child = await new Promise<{ code: unknown; stdout: string; stderr: string }>((resolve) => {
    execFile(
      process.execPath,
      ['--input-type=module', '-e', script],
      { timeout: 20000, maxBuffer: 1024 * 1024 },
      (error, stdout, stderr) => resolve({ code: error?.code ?? 0, stdout, stderr }),
    );
  });
  assert.equal(child.code, 7, child.stderr.slice(-500));
  assert.equal(child.stdout.length, 200001);
  assert.ok(child.stderr.endsWith('the last line\n'));
  assert.ok(Date.now() - started < 15000);
});
