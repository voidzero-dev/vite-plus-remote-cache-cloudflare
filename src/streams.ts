import { badRequest, HttpError, tooLarge } from './errors.ts';

export class Deadline {
  private controller = new AbortController();
  private timer: ReturnType<typeof setTimeout>;
  private cancelled: Promise<never>;
  private onAbort = () => this.controller.abort();
  constructor(
    ms: number,
    private signal?: AbortSignal,
  ) {
    this.timer = setTimeout(this.onAbort, ms);
    signal?.addEventListener('abort', this.onAbort, { once: true });
    this.cancelled = new Promise((_, reject) =>
      this.controller.signal.addEventListener(
        'abort',
        () => reject(new HttpError(503, 'deadline')),
        { once: true },
      ),
    );
    // Cancellation can precede the first awaited operation.
    void this.cancelled.catch(() => {});
    if (signal?.aborted) this.onAbort();
  }
  get abortSignal(): AbortSignal {
    return this.controller.signal;
  }
  check(): void {
    if (this.controller.signal.aborted) throw new HttpError(503, 'deadline');
  }
  async run<T>(operation: Promise<T>): Promise<T> {
    this.check();
    return Promise.race([operation, this.cancelled]);
  }
  dispose(): void {
    clearTimeout(this.timer);
    this.signal?.removeEventListener('abort', this.onAbort);
  }
}

// Read a small body whole: a fetch's request, or a response the Worker asked for. A body longer
// than `limit` is `413`. The buffer has the limit's size from the start, which also bounds the
// bookkeeping for a body that arrives a byte at a time.
export async function readBody(
  body: ReadableStream<Uint8Array> | null,
  limit: number,
  deadline: Deadline,
): Promise<Uint8Array<ArrayBuffer>> {
  if (!body) badRequest();
  const reader = body.getReader();
  const buffer = new Uint8Array(limit);
  let size = 0;
  try {
    for (;;) {
      const { done, value } = await deadline.run(reader.read());
      if (done) return buffer.subarray(0, size);
      if (value.length > limit - size) tooLarge();
      buffer.set(value, size);
      size += value.length;
    }
  } finally {
    void reader.cancel().catch(() => {});
  }
}

export function contentLength(request: Request, maximum: number): number | null {
  const raw = request.headers.get('Content-Length');
  if (raw === null) return null;
  if (!/^\d+$/.test(raw)) badRequest();
  const length = Number(raw);
  if (!Number.isSafeInteger(length) || length > maximum) tooLarge();
  return length;
}
