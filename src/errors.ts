import { PROTOCOL_VERSION } from './limits.ts';

export class HttpError extends Error {
  constructor(
    public status: number,
    public code: string,
  ) {
    super(code);
  }
}

// D1's answer that a publication added no entry. After any other failure the entry may exist.
export class Refused extends HttpError {}

export function badRequest(): never {
  throw new HttpError(400, 'invalid_request');
}

export function tooLarge(): never {
  throw new HttpError(413, 'size_limit');
}

export function unavailable(): never {
  throw new HttpError(503, 'unavailable');
}

// The message a client of an earlier protocol version gets, for its user.
export const CLIENT_VERSION_MESSAGE = `This remote cache speaks protocol version ${PROTOCOL_VERSION}. Upgrade Vite+ to a version that supports it.`;

export function errorResponse(error: unknown): Response {
  const status = error instanceof HttpError ? error.status : 500;
  // A client of an earlier version gets a message for its user, as JSON: a client that knows the
  // `VP-Remote-Cache-Protocol` header prints it, and `curl` and logs show it as it is.
  if (error instanceof HttpError && error.code === 'client_version')
    return new Response(JSON.stringify({ error: CLIENT_VERSION_MESSAGE }), {
      status,
      headers: { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' },
    });
  const messages: Record<number, string> = {
    400: 'Invalid request',
    401: 'Invalid credentials',
    403: 'Write not permitted',
    404: 'Not found',
    411: 'Length required',
    413: 'Request too large',
    429: 'Too many requests',
    500: 'Operation failed',
    503: 'Service unavailable',
  };
  let message = messages[status] ?? messages[500];
  // A 503 has many causes; name which one, so clients can tell them apart.
  if (status === 503 && error instanceof HttpError) message += ` (${error.code})`;
  return new Response(message, {
    status,
    headers: {
      'Content-Type': 'text/plain; charset=utf-8',
      'Cache-Control': 'no-store',
      // A read past its limit can go on when the limit's minute has passed.
      ...(status === 503 || status === 429 ? { 'Retry-After': '60' } : {}),
    },
  });
}
