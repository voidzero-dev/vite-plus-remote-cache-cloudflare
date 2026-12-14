import { badRequest, tooLarge } from './errors.ts';
import type { Limits } from './limits.ts';

export interface FetchRequest {
  key: Uint8Array;
  // The names in the request's `accept` field, in its order. Null when the request has no such
  // field, as a version 1 client's.
  accept: string[] | null;
}

export interface StoreMetadata {
  key: Uint8Array;
  value: Uint8Array;
  // The ID of a blob the new entry shares, in place of a blob part.
  blob_id: string | null;
}

// The field names this version knows, and blob IDs, are short. A field with a longer name is one
// this version doesn't know.
const NAME_LIMIT = 256;
const PARTITION_LIMIT = 1024;
// The nesting depth of a field this version doesn't know.
const DEPTH_LIMIT = 16;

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
  // The text items of an array. Text longer than `limit` and items of any other type are skipped.
  texts(limit: number): string[] {
    const count = this.head(4);
    const values: string[] = [];
    for (let i = 0; count === null ? !this.break() : i < count; i++) {
      if (this.major() !== 3) {
        this.skip(1);
        continue;
      }
      // The request's size limit bounds the text.
      const bytes = this.string(3, this.data.length);
      if (bytes.length <= limit) values.push(text(bytes));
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
  const fields: Partial<FetchRequest> = {};
  decodeMap(data, (name, decoder) => {
    if (name === 'key') fields.key = decoder.string(2, limits.key);
    else if (name === 'accept') fields.accept = decoder.texts(PARTITION_LIMIT);
    else return false;
    return true;
  });
  if (!fields.key) badRequest();
  return { key: fields.key, accept: fields.accept ?? null };
}

export function decodeStore(data: Uint8Array, limits: Limits): StoreMetadata {
  const fields: Partial<StoreMetadata> = {};
  decodeMap(data, (name, decoder) => {
    if (name === 'key') fields.key = decoder.string(2, limits.key);
    else if (name === 'value') fields.value = decoder.string(2, limits.value);
    else if (name === 'blob_id') fields.blob_id = decoder.optionalText(NAME_LIMIT);
    else return false;
    return true;
  });
  if (!fields.key || !fields.value) badRequest();
  return { key: fields.key, value: fields.value, blob_id: fields.blob_id ?? null };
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
