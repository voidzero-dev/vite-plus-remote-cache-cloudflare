import { HttpError } from './errors.ts';
import { MiB, PART_SIZE, type Limits } from './limits.ts';

export interface AdmissionOptions {
  /** The bytes of buffers that the stores of an isolate hold at once. */
  storeBytes: number;
  /** How many stores an isolate serves at once, however small. */
  stores: number;
  reads: number;
  /** How long a store waits for room before failing. */
  storeWaitMs: number;
  /** How long a fetch or blob read waits for a free slot before failing. */
  readWaitMs: number;
  /** How often a waiting request checks for room. */
  pollMs: number;
  /** How long a waiting store keeps its place in line without checking for room. */
  staleMs: number;
}

// A store buffers its metadata and one blob part, so the stores of an isolate share a budget of
// bytes: two stores at every limit fit, which is what ran at once when an isolate admitted two
// stores of any size, and what the release exercise tests. A store of a few KiB takes a few
// hundred KiB of it. A read holds its request body and the rows of its lookup in D1: a fetch's
// statement returns 129 rows at most, with the values that rows hold, 1 MiB of hex text. Values
// and blobs in R2 stream after its slot is released. Reads come in bursts, one lookup for every
// task of a build, so many run at once.
const defaults: AdmissionOptions = {
  storeBytes: 40 * MiB,
  stores: 32,
  reads: 32,
  storeWaitMs: 30_000,
  readWaitMs: 10_000,
  pollMs: 50,
  staleMs: 5_000,
};

// What a request holds besides its buffers: the window it reads its body through, the multipart
// framing and the rows of its queries.
const REQUEST_BYTES = 128 * 1024;

// The most a store whose request is `length` bytes long holds at once. No buffer is larger than
// the request:
// - the metadata part, read whole
// - the value, where the decoder joins a value sent in chunks into a copy of its own
// - a blob part, and a second one for a blob longer than a part: the first waits to be collected
export function storeBytes(length: number, limits: Limits): number {
  return (
    REQUEST_BYTES +
    Math.min(length, limits.metadata) +
    Math.min(length, limits.value) +
    Math.min(length, PART_SIZE) +
    (length > PART_SIZE ? PART_SIZE : 0)
  );
}

// A store that waits for room: what it needs, and when it last checked.
interface Waiter {
  bytes: number;
  seen: number;
}

// Isolate-wide resource counters contain no request data or I/O promises. They bound what the
// requests of an isolate buffer at once. A request without room waits before failing, so a burst
// of requests from one build is served in turn. A waiting request has read none of its body.
// - Stores wait in line: one is admitted when there is room for it and for every store that
//   waits ahead of it. A large store needs more room than a small one, and small ones that
//   arrived later would otherwise take every byte that frees up.
// - Waiters poll with their own timers rather than being woken by the releasing request, so no
//   promise is resolved from another request's context.
// - A waiter that stopped polling loses its place after `staleMs`: a request that the runtime
//   dropped must not hold the line. One that polls again later is admitted like a store that
//   just arrived.
export class Admission {
  private bytes = 0;
  private stores = 0;
  private reads = 0;
  private line: Waiter[] = [];
  private options: AdmissionOptions;
  constructor(options: Partial<AdmissionOptions> = {}) {
    this.options = { ...defaults, ...options };
  }
  private releaser(give: () => void): () => void {
    let released = false;
    return () => {
      if (released) return;
      released = true;
      give();
    };
  }
  private leave(waiter?: Waiter): void {
    const at = waiter ? this.line.indexOf(waiter) : -1;
    if (at !== -1) this.line.splice(at, 1);
  }
  private tryRead(): (() => void) | undefined {
    if (this.reads >= this.options.reads) return;
    this.reads++;
    return this.releaser(() => this.reads--);
  }
  // `waiter` is the caller's place in line. A store that just arrived has none, and waits behind
  // the whole line.
  private tryStore(bytes: number, waiter?: Waiter): (() => void) | undefined {
    const now = Date.now();
    // What the stores ahead of this one need. Their room is theirs, whoever checks first.
    let ahead = 0;
    let aheadBytes = 0;
    for (let i = 0; i < this.line.length;) {
      const other = this.line[i]!;
      if (other === waiter) break;
      if (now - other.seen > this.options.staleMs) {
        this.line.splice(i, 1);
        continue;
      }
      ahead++;
      aheadBytes += other.bytes;
      i++;
    }
    if (this.stores + ahead >= this.options.stores) return;
    // A store alone always fits, so a budget lowered under one store's size still serves it.
    if (this.stores + ahead > 0 && this.bytes + aheadBytes + bytes > this.options.storeBytes)
      return;
    this.leave(waiter);
    this.stores++;
    this.bytes += bytes;
    return this.releaser(() => {
      this.stores--;
      this.bytes -= bytes;
    });
  }
  // `bytes` is what a store holds at most (`storeBytes`). A read passes none.
  async acquire(store: boolean, signal?: AbortSignal, bytes = 0): Promise<() => void> {
    const until = Date.now() + (store ? this.options.storeWaitMs : this.options.readWaitMs);
    let waiter: Waiter | undefined;
    try {
      for (;;) {
        if (signal?.aborted) throw new HttpError(503, 'deadline');
        if (waiter) waiter.seen = Date.now();
        const release = store ? this.tryStore(bytes, waiter) : this.tryRead();
        if (release) return release;
        if (Date.now() >= until) throw new HttpError(503, 'concurrency_limit');
        if (store && !waiter) {
          waiter = { bytes, seen: Date.now() };
          this.line.push(waiter);
        }
        await new Promise<void>((resolve) => {
          const timer = setTimeout(done, this.options.pollMs);
          signal?.addEventListener('abort', done, { once: true });
          function done() {
            clearTimeout(timer);
            signal?.removeEventListener('abort', done);
            resolve();
          }
        });
      }
    } finally {
      this.leave(waiter);
    }
  }
}
