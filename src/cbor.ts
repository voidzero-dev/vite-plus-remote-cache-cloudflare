import { Buffer } from 'node:buffer';
import { badRequest, tooLarge } from './errors.ts';
import { BLOB_NAME, FETCH_KEYS, type Limits } from './limits.ts';

export interface FetchRequest {
  // The keys the server reads: the first distinct ones the request names, in its order.
  keys: Uint8Array[];
}

export interface StoreMetadata {
  key: Uint8Array;
  value: Uint8Array;
  // The name of the entry's blob. The store's blob part holds its bytes. Without that part, the
  // entry names a blob the server holds.
  blob: string | null;
}

// The field names this version knows are short. A field with a longer name is one this version
// doesn't know.
const NAME_LIMIT = 256;
// The nesting depth of a field this version doesn't know.
const DEPTH_LIMIT = 16;

// Bytes as text, to compare keys and to use them as map keys.
export function hex(bytes: Uint8Array): string {
  let text = '';
  for (const byte of bytes) text += byte.toString(16).padStart(2, '0');
  return text;
}

// The bytes that `text` spells in hex, in an array of their own: a small `Buffer` is a view of a
// pool that other buffers share.
export function unhex(text: string): Uint8Array<ArrayBuffer> {
  return new Uint8Array(Buffer.from(text, 'hex'));
}

function text(bytes: Uint8Array): string {
  try {
    return new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(bytes);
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
  major(): number {
    return (this.data[this.offset] ?? badRequest()) >> 5;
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
    return join(chunks, size);
  }
  take(size: number, limit: number): Uint8Array {
    if (size > limit) tooLarge();
    if (size > this.data.length - this.offset) badRequest();
    const value = this.data.subarray(this.offset, this.offset + size);
    this.offset += size;
    return value;
  }
  // Text, or null for the CBOR null.
  optionalText(limit: number): string | null {
    if (this.data[this.offset] === 246) {
      this.offset++;
      return null;
    }
    return text(this.string(3, limit));
  }
  // The byte strings of an array: the first `count` distinct ones, in order. The rest are checked
  // and dropped. An item of another type is invalid.
  byteStrings(limit: number, count: number): Uint8Array[] {
    const length = this.head(4);
    const values: Uint8Array[] = [];
    const seen = new Set<string>();
    for (let i = 0; length === null ? !this.break() : i < length; i++) {
      const bytes = this.string(2, limit);
      if (values.length === count) continue;
      const id = hex(bytes);
      if (seen.has(id)) continue;
      seen.add(id);
      values.push(bytes);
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

export function join(chunks: Uint8Array[], size: number): Uint8Array<ArrayBuffer> {
  const data = new Uint8Array(size);
  let offset = 0;
  for (const chunk of chunks) {
    data.set(chunk, offset);
    offset += chunk.length;
  }
  return data;
}

// Decode a map with text names. `read` decodes the value of a field this version knows and returns
// true. Other fields are skipped, so a later version can add one. A known field that appears twice
// is invalid.
function decodeMap(data: Uint8Array, read: (name: string, decoder: Decoder) => boolean): void {
  const decoder = new Decoder(data);
  const count = decoder.head(5);
  const seen = new Set<string>();
  for (let i = 0; count === null ? !decoder.break() : i < count; i++) {
    // The request's size limit bounds a name.
    const bytes = decoder.string(3, data.length);
    const name = bytes.length > NAME_LIMIT ? null : text(bytes);
    if (name === null || !read(name, decoder)) {
      decoder.skip();
      continue;
    }
    if (seen.has(name)) badRequest();
    seen.add(name);
  }
  if (!decoder.finished()) badRequest();
}

export function decodeFetch(data: Uint8Array, limits: Limits): FetchRequest {
  let keys: Uint8Array[] | undefined;
  decodeMap(data, (name, decoder) => {
    if (name !== 'keys') return false;
    keys = decoder.byteStrings(limits.key, FETCH_KEYS);
    return true;
  });
  if (!keys?.length) badRequest();
  return { keys };
}

export function decodeStore(data: Uint8Array, limits: Limits): StoreMetadata {
  const fields: Partial<StoreMetadata> = {};
  decodeMap(data, (name, decoder) => {
    if (name === 'key') fields.key = decoder.string(2, limits.key);
    else if (name === 'value') fields.value = decoder.string(2, limits.value);
    // Read a name of any length: one that is too long is invalid, like one with other characters.
    else if (name === 'blob') fields.blob = decoder.optionalText(limits.metadata);
    else return false;
    return true;
  });
  if (!fields.key || !fields.value) badRequest();
  const blob = fields.blob ?? null;
  if (blob !== null && !BLOB_NAME.test(blob)) badRequest();
  return { key: fields.key, value: fields.value, blob };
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

export function encodeEnvelope(
  fields: Record<string, string | Uint8Array | null>,
): Uint8Array<ArrayBuffer> {
  const chunks = [header(5, Object.keys(fields).length)];
  const string = (value: string | Uint8Array) => chunks.push(...cborString(value));
  for (const [key, value] of Object.entries(fields)) {
    string(key);
    if (value === null) chunks.push(Uint8Array.of(246));
    else string(value);
  }
  return join(
    chunks,
    chunks.reduce((sum, chunk) => sum + chunk.length, 0),
  );
}

export function cborResponse(fields: Record<string, string | Uint8Array | null>): Response {
  const body = encodeEnvelope(fields);
  return new Response(body, {
    headers: {
      'Content-Type': 'application/cbor',
      'Content-Length': String(body.length),
      'Cache-Control': 'no-store',
    },
  });
}
