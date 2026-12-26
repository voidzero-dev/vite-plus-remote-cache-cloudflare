import { HttpError } from './errors.ts';

export interface AdmissionOptions {
  /** How many stores and uploads an isolate serves at once. */
  writes: number;
  reads: number;
  /** How long a store or an upload waits for a free slot before failing. */
  writeWaitMs: number;
  /** How long a fetch or blob read waits for a free slot before failing. */
  readWaitMs: number;
  /** How often a waiting request checks for a free slot. */
  pollMs: number;
}

// A write holds no buffer of its body: R2 takes a store's value and an upload's blob from the
// runtime as they arrive. A read holds only its request body and the lookups it makes in D1 and
// R2: values and blobs stream after its slot is released. So both are admitted by count. Reads
// come in bursts, one lookup for every task of a build, so many run at once.
const defaults: AdmissionOptions = {
  writes: 32,
  reads: 32,
  writeWaitMs: 30_000,
  readWaitMs: 10_000,
  pollMs: 50,
};

// Isolate-wide counters contain no request data or I/O promises. They bound what the requests of
// an isolate hold open at once. A request without a slot waits before failing, so a burst of
// requests from one build is served in turn. A waiting request has read none of its body.
// Waiters poll with their own timers rather than being woken by the releasing request, so no
// promise is resolved from another request's context.
export class Admission {
  private writes = 0;
  private reads = 0;
  private options: AdmissionOptions;
  constructor(options: Partial<AdmissionOptions> = {}) {
    this.options = { ...defaults, ...options };
  }
  private take(write: boolean): (() => void) | undefined {
    if (write ? this.writes >= this.options.writes : this.reads >= this.options.reads) return;
    if (write) this.writes++;
    else this.reads++;
    let released = false;
    return () => {
      if (released) return;
      released = true;
      if (write) this.writes--;
      else this.reads--;
    };
  }
  async acquire(write: boolean, signal?: AbortSignal): Promise<() => void> {
    const until = Date.now() + (write ? this.options.writeWaitMs : this.options.readWaitMs);
    for (;;) {
      if (signal?.aborted) throw new HttpError(503, 'deadline');
      const release = this.take(write);
      if (release) return release;
      if (Date.now() >= until) throw new HttpError(503, 'concurrency_limit');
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
  }
}
