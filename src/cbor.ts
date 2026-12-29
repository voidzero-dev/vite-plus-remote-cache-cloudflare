import { badRequest, tooLarge } from './errors.ts';
import { FETCH_KEYS, type Limits } from './limits.ts';

export interface FetchRequest {
  // The keys the server reads: the first distinct ones the request names, in its order. The map
  // holds a key's bytes under their lowercase hex. A fetch makes that text once, here, and names
  // the key by it from then on.
  keys: Map<string, Uint8Array>;
}

// The field names this version knows are short. A field with a longer name is one this version
// doesn't know.
const NAME_LIMIT = 256;
// The nesting depth of a field this version doesn't know.
const DEPTH_LIMIT = 16;

// Each byte as two lowercase hex digits. A fetch converts up to 64 keys of 1 KiB, and a lookup
// costs less CPU than formatting each byte.
const HEX = Array.from({ length: 256 }, (_, byte) => byte.toString(16).padStart(2, '0'));

// Bytes as text, to compare keys and to use them as map keys.
function hex(bytes: Uint8Array): string {
  let text = '';
  for (let i = 0; i < bytes.length; i++) text += HEX[bytes[i]!];
  return text;
}

// One decoder for every text: a fetch's body can name 65,000 fields that this version doesn't know,
// and making a decoder for each cost most of the request's CPU.
const utf8 = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });

function text(bytes: Uint8Array): string {
  try {
    return utf8.decode(bytes);
  } catch {
    badRequest();
  }
}

// This codec only decodes the protocol envelope. Opaque bytes are never decoded. It reads the
// fields this version knows and skips every other field, whatever its type.
class Decoder {
  offset = 0;
  constructor(private data: Uint8Array) {}
  byte(): number {
    return this.data[this.offset++] ?? badRequest();
  }
  // The argument of an item head. Null for an indefinite length.
  argument(info: number): number | null {
    if (info < 24) return info;
    if (info === 31) return null;
    if (info > 27) badRequest();
    let value = 0;
    for (let i = 0; i < 2 ** (info - 24); i++) value = value * 256 + this.byte();
    return value;
  }
  head(major: number): number | null {
    const first = this.byte();
    if (first >> 5 !== major) badRequest();
    const length = this.argument(first & 31);
    if (length !== null && !Number.isSafeInteger(length)) tooLarge();
    return length;
  }
  string(major: number, limit: number): Uint8Array {
    const length = this.head(major);
    if (length !== null) return this.take(length, limit);
    const chunks: Uint8Array[] = [];
    let size = 0;
    while (this.data[this.offset] !== 255) {
      const chunkLength = this.head(major);
      if (chunkLength === null) badRequest();
      size += chunkLength;
      if (size > limit) tooLarge();
      chunks.push(this.take(chunkLength, limit));
      // Bound bookkeeping even for a malicious sequence of empty chunks.
      if (chunks.length > 4096) tooLarge();
    }
    this.offset++;
    return join(chunks);
  }
  take(size: number, limit: number): Uint8Array {
    if (size > limit) tooLarge();
    if (size > this.data.length - this.offset) badRequest();
    const value = this.data.subarray(this.offset, this.offset + size);
    this.offset += size;
    return value;
  }
  // The byte strings of an array by their hex: the first `count` distinct ones, in order. The rest
  // are checked and dropped. An item of another type is invalid.
  byteStrings(limit: number, count: number): Map<string, Uint8Array> {
    const length = this.head(4);
    const values = new Map<string, Uint8Array>();
    for (let i = 0; length === null ? !this.break() : i < length; i++) {
      const bytes = this.string(2, limit);
      // A repeated one keeps its first place in the map.
      if (values.size < count) values.set(hex(bytes), bytes);
    }
    return values;
  }
  // Pass over one item of any type. Every item takes at least one byte, so the data's length bounds
  // the work, and `depth` bounds the recursion.
  skip(depth = 0): void {
    if (depth > DEPTH_LIMIT) badRequest();
    const first = this.byte();
    const major = first >> 5;
    const info = first & 31;
    // A break outside an indefinite container is invalid, as are the reserved values 28 to 30.
    if (major === 7 && info >= 28) badRequest();
    const argument = this.argument(info);
    if (major === 2 || major === 3) {
      if (argument !== null) {
        this.take(argument, Infinity);
        return;
      }
      while (!this.break()) {
        const length = this.head(major);
        if (length === null) badRequest();
        this.take(length, Infinity);
      }
      return;
    }
    if (major === 4 || major === 5) {
      const items = major === 5 ? 2 : 1;
      for (let i = 0; argument === null ? !this.break() : i < argument; i++)
        for (let item = 0; item < items; item++) this.skip(depth + 1);
      return;
    }
    // Integers, simple values and floats end with their head. A tag wraps one item.
    if (argument === null) badRequest();
    if (major === 6) this.skip(depth + 1);
  }
  finished(): boolean {
    return this.offset === this.data.length;
  }
  break(): boolean {
    if (this.data[this.offset] !== 255) return false;
    this.offset++;
    return true;
  }
}

export function join(chunks: Uint8Array[]): Uint8Array<ArrayBuffer> {
  const data = new Uint8Array(chunks.reduce((sum, chunk) => sum + chunk.length, 0));
  let offset = 0;
  for (const chunk of chunks) {
    data.set(chunk, offset);
    offset += chunk.length;
  }
  return data;
}

// Read a fetch: a map with text names, whose `keys` lists byte strings. The server reads the first
// distinct ones, in the request's order. It skips a field that it doesn't know, so a later version
// can add one. A second `keys` is invalid.
export function decodeFetch(data: Uint8Array, limits: Limits): FetchRequest {
  const decoder = new Decoder(data);
  const count = decoder.head(5);
  let keys: FetchRequest['keys'] | undefined;
  for (let i = 0; count === null ? !decoder.break() : i < count; i++) {
    // The request's size limit bounds a name.
    const name = decoder.string(3, data.length);
    if (name.length > NAME_LIMIT || text(name) !== 'keys') {
      decoder.skip();
      continue;
    }
    const named = decoder.byteStrings(limits.key, FETCH_KEYS);
    if (keys) badRequest();
    keys = named;
  }
  if (!decoder.finished() || !keys?.size) badRequest();
  return { keys };
}

export function header(major: number, length: number): Uint8Array {
  if (length < 24) return Uint8Array.of((major << 5) | length);
  if (length <= 255) return Uint8Array.of((major << 5) | 24, length);
  if (length <= 65535) return Uint8Array.of((major << 5) | 25, length >> 8, length & 255);
  return Uint8Array.of(
    (major << 5) | 26,
    length >>> 24,
    (length >>> 16) & 255,
    (length >>> 8) & 255,
    length & 255,
  );
}

// A CBOR text or byte string with its header.
export function cborString(value: string | Uint8Array): Uint8Array[] {
  const bytes = typeof value === 'string' ? new TextEncoder().encode(value) : value;
  return [header(typeof value === 'string' ? 3 : 2, bytes.length), bytes];
}

// The answer to a write: an empty map. A later version can add a field, which this version's clients
// ignore.
export function emptyMap(): Response {
  return new Response(header(5, 0), {
    headers: {
      'Content-Type': 'application/cbor',
      'Content-Length': '1',
      'Cache-Control': 'no-store',
    },
  });
}
