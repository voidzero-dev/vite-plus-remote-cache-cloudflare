import { setTimeout as delay } from 'node:timers/promises';
import type { OperatorIO } from '../operator.ts';

// The CPU time that Cloudflare reports for each invocation of the deployed Worker while the suite
// runs. Workers Free allows 10 ms per request, and local workerd reports none.
// - A tail is Cloudflare's live stream of a Worker's invocations, the one `wrangler tail` reads.
//   The token that deploys the Worker may start one.
// - An event carries the invocation's outcome, its CPU and wall time in whole milliseconds, and
//   its request with its headers. CI logs and artifacts are public, so an `Invocation` keeps
//   numbers and words of fixed lists, and nothing else of an event.
// - The report groups the invocations by operation: `fetch`, `store`, `upload` for the `PUT` of a
//   blob's bytes, `blob` for a download, and `scheduled` for a Cron run.
// - The run adds a header to each request that names the check it belongs to, so the report says
//   which check a number comes from.
export const CPU_LIMIT_MS = 10;
export const CHECK_HEADER = 'X-Remote-Cache-Check';

const OUTCOMES = [
  'ok',
  'exception',
  'exceededCpu',
  'exceededMemory',
  'canceled',
  'scriptNotFound',
  'responseStreamDisconnected',
  'unknown',
] as const;
type Outcome = (typeof OUTCOMES)[number];
// The report's rows, in this order. `other` is a request that names no route of the Worker.
const OPERATIONS = ['fetch', 'store', 'upload', 'blob', 'scheduled', 'other'] as const;
type Operation = (typeof OPERATIONS)[number];

export interface Invocation {
  // The number of the check whose request this answered, counted from 1. 0 for an invocation
  // without the header: a Cron run, or a request that the run didn't send.
  check: number;
  operation: Operation;
  outcome: Outcome;
  status: number | null;
  cpu_ms: number | null;
  wall_ms: number | null;
  // What a Cron run removed, from the line it logs: entries, uploads, and queued objects, whose
  // record left before. The objects that went with the entries and uploads have no count.
  removed?: Removed;
}
const REMOVED = ['expired', 'uploads', 'objects'] as const;
type Removed = Record<(typeof REMOVED)[number], number>;

const object = (value: unknown): Record<string, unknown> | null =>
  typeof value === 'object' && value !== null && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : null;
// A duration in milliseconds. An hour bounds it, so no other number of an event passes for one.
const duration = (value: unknown): number | null =>
  typeof value === 'number' && Number.isFinite(value) && value >= 0 && value < 3_600_000
    ? value
    : null;

// What a Cron run says it removed. The event carries the run's log lines, and the one of `cleanup`
// states three counts. A count is a whole number of a batch's size at most.
function removed(logs: unknown): Removed | undefined {
  if (!Array.isArray(logs)) return undefined;
  for (const entry of logs) {
    const message = object(entry)?.['message'];
    try {
      const line = object(JSON.parse(String(Array.isArray(message) ? message[0] : message)));
      if (line?.['operation'] !== 'cleanup') continue;
      const counts = REMOVED.map((name) => line[name]);
      if (
        counts.every(
          (count) => Number.isInteger(count) && Number(count) >= 0 && Number(count) <= 1000,
        )
      )
        return Object.fromEntries(REMOVED.map((name, i) => [name, counts[i]])) as Removed;
    } catch {}
  }
  return undefined;
}

// What one message of a tail says: an invocation, `sampling` when Cloudflare announces that it
// drops events of a tail under load, or null for anything else.
export function readEvent(message: unknown): Invocation | 'sampling' | null {
  const item = object(message);
  if (!item) return null;
  const event = object(item['event']);
  // The notice is the `event` of a message. One at the top of a message counts too.
  for (const notice of [event, item])
    if (notice && typeof notice['type'] === 'string' && 'message' in notice)
      return notice['type'] === 'overload' ? 'sampling' : null;
  if (typeof item['outcome'] !== 'string') return null;
  const outcome = OUTCOMES.find((known) => known === item['outcome']) ?? 'unknown';
  const invocation: Invocation = {
    check: 0,
    operation: event && 'cron' in event ? 'scheduled' : 'other',
    outcome,
    status: null,
    cpu_ms: duration(item['cpuTime']),
    wall_ms: duration(item['wallTime']),
  };
  if (invocation.operation === 'scheduled') {
    const counts = removed(item['logs']);
    if (counts) invocation.removed = counts;
  }
  const request = object(event?.['request']);
  if (!request) return invocation;
  // The route comes from the address's path. A blob's path takes two requests, which the method
  // tells apart: a `PUT` uploads the blob's bytes, and any other method is a download or refused
  // as one. The report keeps the word of the operation, and nothing of the address or the method.
  try {
    const path = new URL(String(request['url'])).pathname;
    const route = /^\/projects\/[^/]+\/(fetch|store|blob)(?:\/|$)/.exec(path)?.[1];
    if (route === 'fetch' || route === 'store') invocation.operation = route;
    else if (route === 'blob')
      invocation.operation = request['method'] === 'PUT' ? 'upload' : 'blob';
  } catch {}
  const status = object(event?.['response'])?.['status'];
  if (typeof status === 'number' && Number.isInteger(status) && status >= 100 && status <= 599)
    invocation.status = status;
  const name = CHECK_HEADER.toLowerCase();
  for (const [header, value] of Object.entries(object(request['headers']) ?? {}))
    if (
      header.toLowerCase() === name &&
      typeof value === 'string' &&
      /^[1-9][0-9]{0,2}$/.test(value)
    )
      invocation.check = Number(value);
  return invocation;
}

// The part of a WebSocket that a tail uses.
export interface Socket {
  binaryType: string;
  addEventListener(type: string, listener: (event: { data?: unknown }) => void): void;
  send(data: string): void;
  close(): void;
}

export interface Tail {
  // Wait for the events of the run's last requests, end the tail and say what it saw. `expected`
  // is the number of requests the run sent.
  stop(expected: number): Promise<{ invocations: Invocation[]; sampling: boolean }>;
}

async function text(data: unknown): Promise<string> {
  if (typeof data === 'string') return data;
  if (data instanceof ArrayBuffer || ArrayBuffer.isView(data))
    return new TextDecoder().decode(data as ArrayBuffer);
  if (data instanceof Blob) return data.text();
  return '';
}

// Start a tail of `script` and collect its events until `stop`.
// - The tail's address lets anyone who has it read the Worker's events, so no error names it.
// - `waits` bounds, in milliseconds, the wait for the connection (`open`) and for the last events
//   (`most`). The last events count as arrived once the tail saw every request and stayed quiet
//   for `settled`, or stayed quiet for `quiet`.
export async function startTail(
  io: Pick<OperatorIO, 'api'>,
  script: string,
  connect: (url: string) => Socket = (url) => new WebSocket(url, 'trace-v1') as unknown as Socket,
  waits = { open: 15_000, settled: 500, quiet: 5000, most: 30_000 },
): Promise<Tail> {
  const path = `/workers/scripts/${script}/tails`;
  const created = object(await io.api(path, 'POST', { filters: [] }));
  const id = created?.['id'];
  const url = created?.['url'];
  if (typeof id !== 'string' || !/^[A-Za-z0-9_-]{1,64}$/.test(id) || typeof url !== 'string')
    throw new Error('Cloudflare started no tail');
  // An encrypted connection, or the local server of a test.
  if (!/^wss:\/\/|^ws:\/\/127\.0\.0\.1[:/]/.test(url))
    throw new Error('Cloudflare started no tail');
  const remove = () => io.api(`${path}/${id}`, 'DELETE').catch(() => {});
  const invocations: Invocation[] = [];
  let sampling = false;
  let last = Date.now();
  let reading = Promise.resolve();
  let socket: Socket;
  try {
    socket = connect(url);
    socket.binaryType = 'arraybuffer';
    const opened = new Promise<boolean>((resolve) => {
      socket.addEventListener('open', () => resolve(true));
      socket.addEventListener('error', () => resolve(false));
      socket.addEventListener('close', () => resolve(false));
    });
    socket.addEventListener('message', ({ data }) => {
      // A message that is no JSON, or no event, is skipped: the report counts what arrived.
      reading = reading
        .then(async () => {
          const event = readEvent(JSON.parse(await text(data)));
          if (event === 'sampling') sampling = true;
          else if (event) invocations.push(event);
          last = Date.now();
        })
        .catch(() => {});
    });
    const timer = new AbortController();
    const connected = await Promise.race([
      opened,
      delay(waits.open, false, { signal: timer.signal }).catch(() => false),
    ]);
    timer.abort();
    if (!connected) throw new Error('The tail did not connect');
    // The first message of a client says whether it wants debug events.
    socket.send(JSON.stringify({ debug: false }));
  } catch {
    await remove();
    throw new Error('The tail did not connect');
  }
  return {
    async stop(expected) {
      const started = Date.now();
      for (;;) {
        await reading;
        const now = Date.now();
        const quiet = now - Math.max(last, started);
        const all = invocations.filter((invocation) => invocation.check > 0).length >= expected;
        if ((all && quiet >= waits.settled) || quiet >= waits.quiet) break;
        if (now - started >= waits.most) break;
        await delay(Math.min(100, waits.settled));
      }
      try {
        socket.close();
      } catch {}
      await remove();
      return { invocations: [...invocations], sampling };
    },
  };
}

export interface CpuRow {
  invocations: number;
  // Null when no event of the row carried a CPU time.
  cpu_ms: { median: number; max: number } | null;
  wall_ms_max: number | null;
  // The invocations that used more CPU than Workers Free allows a request.
  over_limit: number;
  // Every outcome but `ok`, with its count.
  failed: Record<string, number>;
}
export interface CpuReport {
  limit_ms: number;
  // Why the report holds no invocation: the tail could not start.
  unavailable?: string;
  // Cloudflare dropped events of the tail, so numbers are missing.
  sampling: boolean;
  // The requests the run sent, and the invocations the tail saw for them.
  requests: number;
  seen: number;
  operations: (CpuRow & { operation: Operation })[];
  // One row per check that sent a request, in the suite's order.
  checks: (CpuRow & { check: string; requests: number })[];
  // What the tail saw, in the order it arrived, 5,000 invocations at most.
  invocations: Invocation[];
}

function row(invocations: Invocation[]): CpuRow {
  const cpu = invocations
    .flatMap((invocation) => (invocation.cpu_ms === null ? [] : [invocation.cpu_ms]))
    .sort((a, b) => a - b);
  const wall = invocations.flatMap((invocation) =>
    invocation.wall_ms === null ? [] : [invocation.wall_ms],
  );
  const failed: Record<string, number> = {};
  for (const { outcome } of invocations)
    if (outcome !== 'ok') failed[outcome] = (failed[outcome] ?? 0) + 1;
  return {
    invocations: invocations.length,
    cpu_ms: cpu.length ? { median: cpu[(cpu.length - 1) >> 1]!, max: cpu.at(-1)! } : null,
    wall_ms_max: wall.length ? Math.max(...wall) : null,
    over_limit: cpu.filter((value) => value > CPU_LIMIT_MS).length,
    failed,
  };
}

// The report of a run. `sent` holds the requests the run sent for each check, by the check's
// number, and `names` the names of the checks that ended, in order.
export function summarize(
  seen: { invocations: Invocation[]; sampling: boolean },
  sent: Map<number, number>,
  names: string[],
): CpuReport {
  const operations = OPERATIONS.flatMap((operation) => {
    const matching = seen.invocations.filter((invocation) => invocation.operation === operation);
    return matching.length ? [{ operation, ...row(matching) }] : [];
  });
  const checks = [...sent.keys()]
    .sort((a, b) => a - b)
    .map((number) => ({
      check: names[number - 1] ?? `check ${number}`,
      requests: sent.get(number)!,
      ...row(seen.invocations.filter((invocation) => invocation.check === number)),
    }));
  return {
    limit_ms: CPU_LIMIT_MS,
    sampling: seen.sampling,
    requests: [...sent.values()].reduce((sum, count) => sum + count, 0),
    seen: seen.invocations.filter((invocation) => invocation.check > 0).length,
    operations,
    checks,
    invocations: seen.invocations.slice(0, 5000),
  };
}

// The outcomes that end an invocation before its handler finished.
const BROKEN = ['exception', 'exceededCpu', 'exceededMemory'];

const cell = (row: CpuRow): string =>
  (row.cpu_ms === null
    ? 'no CPU time reported'
    : `CPU median ${row.cpu_ms.median} ms, max ${row.cpu_ms.max} ms`) +
  (row.wall_ms_max === null ? '' : `, wall max ${row.wall_ms_max} ms`) +
  (row.over_limit ? `, ${row.over_limit} over ${CPU_LIMIT_MS} ms` : '') +
  Object.entries(row.failed)
    .map(([outcome, count]) => `, ${count} ${outcome}`)
    .join('');

// The report as lines for the job log and the job summary: every operation, each Cron run that
// removed something, and the checks worth a look, which used half of what Workers Free allows a
// request or had an invocation break.
export function cpuLines(report: CpuReport): string[] {
  if (report.unavailable) return [`CPU time on Cloudflare: not measured (${report.unavailable})`];
  return [
    `CPU time on Cloudflare, from the Worker's tail: ${report.seen} of ${report.requests} requests seen` +
      `${report.sampling ? ', and Cloudflare dropped events' : ''}. Workers Free allows ${CPU_LIMIT_MS} ms a request.`,
    ...report.operations.map(
      (row) => `- ${row.operation}: ${row.invocations} invocations, ${cell(row)}`,
    ),
    // The tail records only some invocations, so a report without a Cron run says so.
    ...(report.operations.some((row) => row.operation === 'scheduled')
      ? []
      : ['- scheduled: the tail recorded no Cron run']),
    ...report.invocations.flatMap(({ removed, cpu_ms }) =>
      removed && Object.values(removed).some((count) => count > 0)
        ? [
            `- a Cron run removed ${removed.expired} entries, ${removed.uploads} uploads and ${removed.objects} queued objects: ` +
              (cpu_ms === null ? 'no CPU time reported' : `CPU ${cpu_ms} ms`),
          ]
        : [],
    ),
    ...report.checks
      .filter(
        (row) =>
          (row.cpu_ms !== null && row.cpu_ms.max >= CPU_LIMIT_MS / 2) ||
          BROKEN.some((outcome) => row.failed[outcome]),
      )
      .map((row) => `- check "${row.check}": ${row.invocations} invocations, ${cell(row)}`),
  ];
}

// End the process once a command that used a tail has finished.
// - Node keeps running while a WebSocket waits for the server's answer to its closing handshake.
//   The first run with a tail printed its report and then stayed alive until the job was
//   cancelled, eight minutes later, though the tail was closed and deleted.
// - What the command printed is written out first. A pipe takes output asynchronously, and an
//   exit drops what it has not taken. The exit code is the one the command set.
export async function leave(): Promise<never> {
  for (const stream of [process.stdout, process.stderr])
    await new Promise<void>((resolve) => stream.write('', () => resolve()));
  process.exit();
}
