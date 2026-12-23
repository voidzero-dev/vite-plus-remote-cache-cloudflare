import assert from 'node:assert/strict';
import { setFlagsFromString } from 'node:v8';
import { runInNewContext } from 'node:vm';
import { test, vi } from 'vite-plus/test';
import { decode, encode } from 'cborg';
import { bytes, endpoint } from './helpers.ts';
import { cborString, decodeFetch, emptyMap, join } from '../src/cbor.ts';
import { objectName, type Entry } from '../src/database.ts';
import { answered, pump } from '../src/fetch.ts';
import {
  BLOB_HEADER,
  BLOB_NAME,
  defaults,
  FETCH_ENTRIES,
  FETCH_KEYS,
  KEY_HEADER,
  limitsFrom,
  MiB,
  type Limits,
} from '../src/limits.ts';
import { mediaType } from '../src/media.ts';
import { storeRequest, uploadRequest } from '../src/store.ts';
import { Deadline, readBody } from '../src/streams.ts';

const hex = (value: string) => new Uint8Array(Buffer.from(value, 'hex'));
const inHex = (value: Uint8Array) => Buffer.from(value).toString('hex');
// The text item `keys`, the name of a fetch's one field.
const KEYS = '646b657973';
// What the server reads of a fetch's body: each key in hex with its bytes, in order.
const decoded = (body: Uint8Array, limits: Limits = defaults) => [
  ...decodeFetch(body, limits).keys,
];
const named = (...keys: Uint8Array[]) => keys.map((key) => [inHex(key), key]);

test('CBOR fixtures preserve opaque, empty, indefinite, and noncanonical bytes', async () => {
  // One fetch, `{ keys: [h'', h'00ff'] }`, in three encodings.
  for (const [name, fixture] of [
    ['definite lengths', `a1${KEYS}82404200ff`],
    ['indefinite map and array, chunked byte strings', `bf${KEYS}9f5f40ff5f410041ffffffff`],
    ['noncanonical lengths', `b8017804${KEYS.slice(2)}980258005a0000000200ff`],
  ] as const)
    assert.deepEqual(decoded(hex(fixture)), named(new Uint8Array(), Uint8Array.of(0, 255)), name);
  // Bytes that read as CBOR themselves stay bytes.
  const value = Uint8Array.of(0, 255, 159, 255);
  assert.deepEqual(decode(join(cborString(value))), value);
  assert.equal(decode(join(cborString('sha256-00'))), 'sha256-00');
  // The answer to a write, with its length.
  const written = emptyMap();
  const body = new Uint8Array(await written.arrayBuffer());
  assert.deepEqual(decode(body), {});
  assert.equal(written.headers.get('Content-Length'), String(body.length));
  // Every length the encoder writes a head for: in the first byte, then in 1, 2 and 4 more.
  for (const length of [0, 23, 24, 255, 256, 65535, 65536]) {
    const long = new Uint8Array(length).fill(7);
    assert.deepEqual(decode(join(cborString(long))), long, String(length));
  }
});

test('a fetch names keys, a key named twice counts once, and fields of a later version are skipped', () => {
  const a = Uint8Array.of(0, 255),
    b = new Uint8Array(),
    c = bytes('c');
  assert.deepEqual(decoded(encode({ keys: [a] })), named(a));
  assert.deepEqual(decoded(encode({ keys: [c, a, b] })), named(c, a, b));
  // A key keeps the place of its first mention.
  assert.deepEqual(decoded(encode({ keys: [c, a, c, b, a, c] })), named(c, a, b));
  const largest = new Uint8Array(defaults.key).fill(165);
  const every = Uint8Array.from({ length: 256 }, (_, i) => i);
  assert.deepEqual(decoded(encode({ keys: [largest, a, every] })), named(largest, a, every));
  // An indefinite array of chunked strings, one of them in two chunks and one in none.
  assert.deepEqual(
    decoded(hex(`a1${KEYS}9f5f41004101ff5fff4163ff`)),
    named(Uint8Array.of(0, 1), b, c),
  );
  // Unknown fields of every type, before and after the known one. A version 1 client's fields are
  // unknown too.
  const later = {
    future: { list: [1, -2, 2.5, null, true, undefined, { bytes: new Uint8Array(3) }], text: 'x' },
    keys: [a],
    big: 2n ** 63n,
    accept: ['protected'],
    key: c,
    secondary_key: new Uint8Array(),
  };
  assert.deepEqual(decoded(encode(later)), named(a));
  // A name longer than any this version knows is another unknown field.
  assert.deepEqual(decoded(encode({ ['n'.repeat(300)]: 1, keys: [a] })), named(a));
  // A tagged value, a 64-bit float, a one-byte simple value, and indefinite strings and containers.
  for (const unknown of [
    'c11a514b67b0',
    'fb3ff8000000000000',
    'f8ff',
    '5f4100ff',
    '9fbf6161f4ffff',
  ])
    assert.deepEqual(decoded(hex(`a2617a${unknown}${KEYS}8140`)), named(new Uint8Array()), unknown);
});

test('a fetch keeps its first 64 distinct keys in order, and still checks the ones after them', () => {
  assert.equal(FETCH_KEYS, 64);
  const keys = Array.from({ length: 70 }, (_, i) => bytes(`key-${i}`));
  const first = named(...keys.slice(0, 64));
  assert.deepEqual(decoded(encode({ keys })), first);
  // A key named again takes no place among the 64.
  assert.deepEqual(
    decoded(encode({ keys: [keys[0], keys[1], keys[0], ...keys, keys[69]] })),
    first,
  );
  assert.deepEqual(decoded(encode({ keys: keys.slice(0, 64) })), first);
  // The server reads none of the keys past the 64th, but an invalid one still fails the request.
  assert.throws(() => decodeFetch(encode({ keys: [...keys, 'text'] }), defaults), { status: 400 });
  assert.throws(
    () => decodeFetch(encode({ keys: [...keys, new Uint8Array(defaults.key + 1)] }), defaults),
    { status: 413 },
  );
  // A request with 64 keys of the largest size fits the fetch limit.
  const full = Array.from({ length: 64 }, (_, i) => new Uint8Array(defaults.key).fill(i));
  assert.ok(encode({ keys: full }).length <= defaults.fetch);
  assert.deepEqual(decoded(encode({ keys: full })), named(...full));
});

test('the names of a fetch are read with one text decoder, also after a name that is not UTF-8', () => {
  let made = 0;
  vi.stubGlobal(
    'TextDecoder',
    class extends TextDecoder {
      constructor(...options: ConstructorParameters<typeof TextDecoder>) {
        super(...options);
        made++;
      }
    },
  );
  try {
    // 1000 fields that this version doesn't know, each with an empty name and the value 0.
    const a = bytes('a');
    const unknown = '6000'.repeat(1000);
    assert.deepEqual(decoded(hex(`bf${unknown}${KEYS}814161ff`)), named(a));
    // A name that ends inside a character, and one that starts there.
    for (const name of ['61c3', '6180'])
      assert.throws(() => decodeFetch(hex(`a1${name}00`), defaults), { status: 400 }, name);
    assert.deepEqual(decoded(hex(`a262c3a900${KEYS}814161`)), named(a));
  } finally {
    vi.unstubAllGlobals();
  }
  assert.equal(made, 0);
});

// A key as a client spells it in the key header: base64url without padding.
const spelled = (key: Uint8Array) => Buffer.from(key).toString('base64url');
// The headers of a write as the Worker receives it: a store of the key `k` whose body is 5 bytes
// long. `changes` replaces a header, or removes it with null. The request has no body: the server
// reads a write's headers alone.
function write(changes: Record<string, string | null> = {}): Request {
  const headers = new Headers({
    'Content-Type': 'application/octet-stream',
    'Content-Length': '5',
    [KEY_HEADER]: 'aw',
  });
  for (const [name, value] of Object.entries(changes))
    if (value === null) headers.delete(name);
    else headers.set(name, value);
  return new Request(`${endpoint}/store`, { method: 'POST', headers });
}

test('a store states its key in a header, as base64url without padding in its canonical spelling', () => {
  assert.deepEqual([KEY_HEADER, BLOB_HEADER], ['VP-Remote-Cache-Key', 'VP-Remote-Cache-Blob']);
  assert.deepEqual(storeRequest(write(), defaults), { key: bytes('k'), blob: null, length: 5 });
  // A key is opaque bytes of 1 to 1024, and the header carries every one of them. The third key
  // spells as `-_-_`, the two characters that base64url has in place of `+` and `/`.
  for (const key of [
    Uint8Array.of(0),
    Uint8Array.of(0, 255, 159, 255),
    Uint8Array.of(251, 255, 191),
    new Uint8Array(defaults.key).fill(165),
  ])
    assert.deepEqual(
      storeRequest(write({ [KEY_HEADER]: spelled(key) }), defaults),
      { key, blob: null, length: 5 },
      spelled(key).slice(0, 16),
    );
  // A header that this version doesn't know is ignored, so a later version can add one.
  assert.deepEqual(
    storeRequest(write({ 'VP-Remote-Cache-Later': 'x', 'X-Other': '1' }), defaults),
    { key: bytes('k'), blob: null, length: 5 },
  );
  // No key, an empty one, padding, the characters of standard base64, and other characters. A
  // header sent twice reads as its two values with a comma between them.
  for (const key of [null, '', 'aw==', 'aw=', 'a+b/', 'a w', 'a.w', '"aw"', 'aw, aw', 'a\u00e9'])
    assert.throws(
      () => storeRequest(write({ [KEY_HEADER]: key }), defaults),
      { status: 400, code: 'invalid_request' },
      String(key),
    );
  // Spellings that no encoder writes: a length that holds no whole byte, and bits set past the
  // last byte. `ax` decodes to the byte of `aw`, and one key must have one spelling.
  for (const key of ['a', 'aaaaa', 'ax', 'aw1', 'AAB'])
    assert.throws(
      () => storeRequest(write({ [KEY_HEADER]: key }), defaults),
      { status: 400, code: 'invalid_request' },
      key,
    );
  // A key longer than the key limit is too large. The spelling's length says so, before the
  // server decodes it.
  for (const key of [spelled(new Uint8Array(defaults.key + 1)), 'A'.repeat(64 * 1024)])
    assert.throws(
      () => storeRequest(write({ [KEY_HEADER]: key }), defaults),
      { status: 413, code: 'size_limit' },
      `${key.length} characters`,
    );
  // A character outside the alphabet makes a header invalid, whatever its length.
  assert.throws(() => storeRequest(write({ [KEY_HEADER]: `${'A'.repeat(2000)}=` }), defaults), {
    status: 400,
  });
  // A lowered limit applies to the key.
  const lowered = { ...defaults, key: 4 };
  assert.deepEqual(storeRequest(write({ [KEY_HEADER]: 'AQIDBA' }), lowered).key, hex('01020304'));
  assert.throws(() => storeRequest(write({ [KEY_HEADER]: 'AQIDBAU' }), lowered), { status: 413 });
});

test('a blob name is 1 to 128 characters that a URL path segment carries unescaped, and any other name is invalid', () => {
  // Without the header, the entry has no blob.
  assert.equal(storeRequest(write(), defaults).blob, null);
  for (const name of [
    'a',
    'Z',
    '0',
    `sha256-${'0123456789abcdef'.repeat(4)}`,
    'archive.tar.zst',
    'a_b-c.d',
    '0..',
    'x'.repeat(128),
  ])
    assert.equal(storeRequest(write({ [BLOB_HEADER]: name }), defaults).blob, name, name);
  for (const name of [
    '',
    '.',
    '..',
    '.hidden',
    '-a',
    '_a',
    'a/b',
    'a b',
    'a%2F',
    'a,b',
    'caf\u00e9',
    'x'.repeat(129),
    // A name of any length is invalid, never too large.
    'x'.repeat(256),
    'x'.repeat(257),
    'x'.repeat(64 * 1024),
  ])
    assert.throws(
      () => storeRequest(write({ [BLOB_HEADER]: name }), defaults),
      { status: 400, code: 'invalid_request' },
      `${name.length} characters: ${JSON.stringify(name.slice(0, 16))}`,
    );
  // A header carries no line break. The pattern that an upload's path and this header share
  // refuses a name that ends with one all the same.
  assert.equal(BLOB_NAME.test('a\n'), false);
  assert.equal(BLOB_NAME.test('a'), true);
});

test('a write states application/octet-stream and its length, and a length over its limit is too large', () => {
  // A store's body is its value, up to the value limit. An upload's is its blob, up to the blob
  // limit.
  for (const [what, parse, limit] of [
    ['store', (request: Request, limits: Limits) => storeRequest(request, limits).length, 'value'],
    ['upload', uploadRequest, 'blob'],
  ] as const) {
    const length = (changes: Record<string, string | null>, limits = defaults) =>
      parse(write(changes), limits);
    assert.equal(length({}), 5, what);
    // An empty body is a value, and a blob.
    assert.equal(length({ 'Content-Length': '0' }), 0, what);
    assert.equal(length({ 'Content-Length': String(defaults[limit]) }), defaults[limit], what);
    // The media type is read without its case and without its parameters.
    for (const type of ['Application/Octet-Stream', 'application/octet-stream; charset=binary'])
      assert.equal(length({ 'Content-Type': type }), 5, `${what}: ${type}`);
    // No media type, another one, and one whose parameters are malformed.
    for (const type of [
      null,
      '',
      'application/cbor',
      'multipart/form-data; boundary=x',
      'text/plain',
      'application/octet-stream-x',
      'application/octet-stream;',
    ])
      assert.throws(
        () => length({ 'Content-Type': type }),
        { status: 400, code: 'invalid_request' },
        `${what}: ${type}`,
      );
    // R2 takes a stream only with its length, so a write must state one.
    assert.throws(() => length({ 'Content-Length': null }), {
      status: 411,
      code: 'length_required',
    });
    // The media type is checked first.
    assert.throws(() => length({ 'Content-Type': 'application/cbor', 'Content-Length': null }), {
      status: 400,
    });
    for (const stated of ['', 'five', '-1', '+1', '1.5', '0x10', '5 5', '5, 5'])
      assert.throws(
        () => length({ 'Content-Length': stated }),
        { status: 400, code: 'invalid_request' },
        `${what}: ${stated}`,
      );
    // A byte over the limit, and a length that no body has.
    for (const stated of [String(defaults[limit] + 1), '9'.repeat(30)])
      assert.throws(
        () => length({ 'Content-Length': stated }),
        { status: 413, code: 'size_limit' },
        `${what}: ${stated}`,
      );
    // A lowered limit applies to the write it names.
    const lowered = { ...defaults, [limit]: 4 };
    assert.equal(length({ 'Content-Length': '4' }, lowered), 4, what);
    assert.throws(() => length({}, lowered), { status: 413 }, what);
  }
  // Each write has its own limit: a blob of 64 MiB is an upload, and too large for a store.
  const blob = write({ 'Content-Length': String(defaults.blob) });
  assert.equal(uploadRequest(blob, defaults), 64 * MiB);
  assert.throws(() => storeRequest(blob, defaults), { status: 413 });
  // An upload has no key: its path names the blob.
  assert.equal(uploadRequest(write({ [KEY_HEADER]: null }), defaults), 5);
  // A store's length is checked before its key, and its key before its blob's name.
  assert.throws(
    () => storeRequest(write({ 'Content-Length': null, [KEY_HEADER]: null }), defaults),
    { status: 411 },
  );
  assert.throws(
    () => storeRequest(write({ [KEY_HEADER]: 'A'.repeat(2000), [BLOB_HEADER]: '.' }), defaults),
    { status: 413 },
  );
});

test('a write without a stated length is refused with 411, and no byte of its body is read', () => {
  let pulled = false;
  const request = new Request(`${endpoint}/store`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/octet-stream', [KEY_HEADER]: 'aw' },
    // Pull only when a reader asks.
    body: new ReadableStream(
      {
        pull() {
          pulled = true;
        },
      },
      { highWaterMark: 0 },
    ),
    duplex: 'half',
  } as RequestInit);
  assert.equal(request.headers.has('Content-Length'), false);
  assert.throws(() => storeRequest(request, defaults), { status: 411, code: 'length_required' });
  assert.throws(() => uploadRequest(request, defaults), { status: 411, code: 'length_required' });
  assert.equal(pulled, false);
  assert.equal(request.bodyUsed, false);
});

test('a media type is read without its case and its parameters, and a malformed parameter is invalid', () => {
  assert.equal(mediaType('application/octet-stream'), 'application/octet-stream');
  assert.equal(mediaType(' Application/CBOR '), 'application/cbor');
  assert.equal(mediaType(''), '');
  assert.equal(mediaType('multipart/form-data; boundary=x'), 'multipart/form-data');
  // A quoted value can hold a semicolon, an escaped quote, or nothing.
  assert.equal(mediaType('text/plain;Charset=UTF-8 ; q="a;b \\"c\\""; empty=""'), 'text/plain');
  // A parameter named twice, one without a name or a value, and what is no parameter.
  for (const invalid of [
    'a/b; x=1; x=2',
    'a/b; x=1; X=2',
    'a/b;',
    'a/b; x',
    'a/b; x=',
    'a/b; =1',
    'a/b; x=1 y=2',
    'a/b; x=1;',
    'a/b; x="1" 2',
  ])
    assert.throws(() => mediaType(invalid), { status: 400, code: 'invalid_request' }, invalid);
});

// A body that arrives in `chunks`, one for each read. `state` records whether its reader
// cancelled it.
function arriving(chunks: Uint8Array[], state = { cancelled: false }): ReadableStream<Uint8Array> {
  const left = [...chunks];
  return new ReadableStream<Uint8Array>(
    {
      pull(controller) {
        const chunk = left.shift();
        if (chunk) controller.enqueue(chunk);
        else controller.close();
      },
      cancel() {
        state.cancelled = true;
      },
    },
    { highWaterMark: 0 },
  );
}

test('a small body is read whole up to its limit, and a longer one is too large', async () => {
  const deadline = new Deadline(5000);
  try {
    assert.deepEqual(
      await readBody(arriving([Uint8Array.of(1, 2), Uint8Array.of(3)]), 8, deadline),
      Uint8Array.of(1, 2, 3),
    );
    // A body of exactly the limit fits, and so does one without a byte.
    assert.deepEqual(
      await readBody(arriving([Uint8Array.of(1, 2), Uint8Array.of(3)]), 3, deadline),
      Uint8Array.of(1, 2, 3),
    );
    assert.deepEqual(await readBody(arriving([]), 3, deadline), new Uint8Array());
    assert.deepEqual(await readBody(arriving([new Uint8Array()]), 3, deadline), new Uint8Array());
    // A body that arrives a byte at a time.
    const slow = Array.from({ length: 1000 }, (_, i) => Uint8Array.of(i % 256));
    assert.deepEqual(
      await readBody(arriving(slow), 1000, deadline),
      Uint8Array.from(slow, (chunk) => chunk[0]!),
    );
    // A byte past the limit is `413`, in a chunk of its own or within one. The reader cancels
    // the rest of the body.
    for (const chunks of [
      [Uint8Array.of(1, 2, 3), Uint8Array.of(4), Uint8Array.of(5)],
      [Uint8Array.of(1, 2), Uint8Array.of(3, 4), Uint8Array.of(5)],
      [Uint8Array.of(1, 2, 3, 4), Uint8Array.of(5)],
    ]) {
      const state = { cancelled: false };
      await assert.rejects(readBody(arriving(chunks, state), 3, deadline), {
        status: 413,
        code: 'size_limit',
      });
      assert.equal(state.cancelled, true);
    }
    // A request without a body.
    await assert.rejects(readBody(null, 3, deadline), { status: 400, code: 'invalid_request' });
    // A body that fails fails its read.
    const failing = new ReadableStream<Uint8Array>({
      pull(controller) {
        controller.error(new Error('Injected body failure'));
      },
    });
    await assert.rejects(readBody(failing, 3, deadline), { message: 'Injected body failure' });
  } finally {
    deadline.dispose();
  }
});

test('a body that stops arriving fails its read at the deadline, and is cancelled', async () => {
  const state = { cancelled: false };
  // The first chunk arrives, and no other.
  const stalled = new ReadableStream<Uint8Array>(
    {
      start(controller) {
        controller.enqueue(Uint8Array.of(1));
      },
      cancel() {
        state.cancelled = true;
      },
    },
    { highWaterMark: 1 },
  );
  const deadline = new Deadline(20);
  try {
    await assert.rejects(readBody(stalled, 8, deadline), { status: 503, code: 'deadline' });
    assert.equal(state.cancelled, true);
    // A read that starts after the deadline fails the same way.
    const late = { cancelled: false };
    await assert.rejects(readBody(arriving([Uint8Array.of(1)], late), 8, deadline), {
      status: 503,
      code: 'deadline',
    });
    assert.equal(late.cancelled, true);
  } finally {
    deadline.dispose();
  }
});

test('CBOR rejects duplicate, missing, wrong-type, nested, oversized, and trailing fields', () => {
  for (const invalid of [
    // `keys` twice, no field, a version 1 `key` alone, and `keys` without a key.
    `a2${KEYS}8140${KEYS}8140`,
    'a0',
    'a1636b657940',
    `a1${KEYS}80`,
    `a1${KEYS}9fff`,
    // `keys` that is bytes, text or null.
    `a1${KEYS}40`,
    `a1${KEYS}60`,
    `a1${KEYS}f6`,
    // An item that is text, an integer, null or an array, also after a key.
    `a1${KEYS}8160`,
    `a1${KEYS}8101`,
    `a1${KEYS}81f6`,
    `a1${KEYS}818140`,
    `a1${KEYS}824060`,
    // A chunked key with a chunk of text, and one with a chunk of indefinite length.
    `a1${KEYS}815f6161ff`,
    `a1${KEYS}815f5f4100ffff`,
    // A trailing byte, a missing field, a map and an array that never end, and a key cut short.
    `a1${KEYS}814000`,
    `a2${KEYS}8140`,
    `bf${KEYS}8140`,
    `a1${KEYS}9f40`,
    `a1${KEYS}814201`,
    // A body that isn't a map, and no body.
    '8140',
    '',
    // A name that isn't text or isn't UTF-8, a break outside a container, a reserved value, and a
    // field nested deeper than a later version's would be.
    `a2${KEYS}814001f4`,
    `a2${KEYS}814061ff00`,
    `a2${KEYS}8140617aff`,
    `a2${KEYS}8140617afc`,
    `a2${KEYS}8140617a${'81'.repeat(20)}00`,
    // An unknown field cut short.
    `a2${KEYS}8140617a5803`,
  ])
    assert.throws(() => decodeFetch(hex(invalid), defaults), { status: 400 }, invalid);
  // A key longer than the limit, and a length no key can have.
  assert.throws(() => decodeFetch(encode({ keys: [new Uint8Array(defaults.key + 1)] }), defaults), {
    status: 413,
  });
  assert.throws(
    () => decodeFetch(encode({ keys: [bytes('a'), new Uint8Array(defaults.key + 1)] }), defaults),
    { status: 413 },
  );
  assert.throws(() => decodeFetch(hex(`a1${KEYS}815bffffffffffffffff`), defaults), {
    status: 413,
  });
  // The chunks of a key count together, and a key takes a bounded number of them.
  const lowered = { ...defaults, key: 4 };
  assert.deepEqual(
    decoded(hex(`a1${KEYS}815f420102420304ff`), lowered),
    named(Uint8Array.of(1, 2, 3, 4)),
  );
  assert.throws(() => decodeFetch(hex(`a1${KEYS}815f43010203420405ff`), lowered), {
    status: 413,
  });
  assert.throws(() => decodeFetch(hex(`a1${KEYS}815f${'40'.repeat(4097)}ff`), defaults), {
    status: 413,
  });
});

test('limits default to the tested values, and a deployment can only lower them', () => {
  assert.deepEqual(limitsFrom('{}'), defaults);
  assert.deepEqual(limitsFrom(JSON.stringify(defaults)), defaults);
  // A key is 1 KiB, a value 4 MiB and a blob 64 MiB. A fetch's request is 128 KiB, and its answer
  // holds 8 MiB of values. A store reserves nothing for a value of up to 4 MiB, which is every
  // value. A write takes two minutes.
  assert.deepEqual(defaults, {
    key: 1024,
    value: 4 * MiB,
    fetch: 128 * 1024,
    answer: 8 * MiB,
    blob: 64 * MiB,
    unreserved: 4 * MiB,
    deadlineMs: 120_000,
  });
  // Lowering one limit leaves the others, and the defaults themselves.
  assert.deepEqual(limitsFrom(JSON.stringify({ value: 1024, answer: 1, deadlineMs: 1000 })), {
    ...defaults,
    value: 1024,
    answer: 1,
    deadlineMs: 1000,
  });
  assert.equal(defaults.answer, 8 * MiB);
  for (const invalid of ['null', '[]', '1', 'true', '"limits"'])
    assert.throws(() => limitsFrom(invalid), /Invalid limits/, invalid);
  assert.throws(() => limitsFrom(''), SyntaxError);
  for (const invalid of [
    { unknown: 1 },
    { fetchEntries: 40 },
    { value: 0 },
    { value: -1 },
    { value: 1.5 },
    { value: '1024' },
    { value: null },
    { value: defaults.value + 1 },
    { answer: defaults.answer + 1 },
    { key: defaults.key + 1 },
    { blob: defaults.blob + 1 },
    { unreserved: defaults.unreserved + 1 },
    { deadlineMs: defaults.deadlineMs + 1 },
  ])
    assert.throws(
      () => limitsFrom(JSON.stringify(invalid)),
      /Limits must be positive integers no larger than the tested defaults/,
      JSON.stringify(invalid),
    );
});

test('the limits of the multipart store are gone, and a deployment that still names one is refused', () => {
  const unknown = /Limits must be positive integers no larger than the tested defaults/;
  // A store's body is its value and an upload's is its blob, so no limit bounds a whole store,
  // its metadata or the headers of a part. Each is an unknown name now, at any value.
  for (const name of ['store', 'metadata', 'headers'])
    for (const value of [1, 1024, 72 * MiB]) {
      assert.throws(() => limitsFrom(JSON.stringify({ [name]: value })), unknown, name);
      assert.equal(Object.hasOwn(defaults, name), false, name);
    }
  // Beside limits that exist too, which the refusal leaves alone.
  assert.throws(() => limitsFrom(JSON.stringify({ value: 64, blob: 1024, store: 2256 })), unknown);
  assert.deepEqual(limitsFrom(JSON.stringify({ value: 64, blob: 1024 })), {
    ...defaults,
    value: 64,
    blob: 1024,
  });
});

test('a deployment can lower the length a store sends without a reservation, and neither raise it nor set it to 0', () => {
  // By default the length is the value limit, 4 MiB: no store reserves.
  assert.equal(defaults.unreserved, 4 * MiB);
  assert.equal(defaults.unreserved, defaults.value);
  assert.equal(limitsFrom('{}').unreserved, 4 * MiB);
  // A deployment that lowers it makes a store of a longer value reserve. At 1 every store
  // reserves, but one whose value is a single byte or empty.
  for (const unreserved of [1, 512, 64 * 1024, defaults.unreserved - 1, defaults.unreserved])
    assert.deepEqual(limitsFrom(JSON.stringify({ unreserved })), { ...defaults, unreserved });
  const refused = /Limits must be positive integers no larger than the tested defaults/;
  for (const unreserved of [0, -1, 1.5, '1024', null, defaults.unreserved + 1, defaults.blob])
    assert.throws(
      () => limitsFrom(JSON.stringify({ unreserved })),
      refused,
      JSON.stringify(unreserved),
    );
  // It depends on no other limit. A deployment that lowers the value limit alone keeps the
  // length, and no store reserves there either.
  const short = { key: 16, value: 64, blob: 1024 };
  assert.equal(limitsFrom(JSON.stringify(short)).unreserved, defaults.unreserved);
});

test('a limit named like a property that every object inherits is refused as an unknown name', () => {
  const unknown = /Limits must be positive integers no larger than the tested defaults/;
  for (const name of ['toString', 'constructor', 'hasOwnProperty', 'valueOf', '__proto__'])
    assert.throws(() => limitsFrom(`{"${name}": 1}`), unknown, name);
  // Beside a known limit too, which it doesn't lower.
  assert.throws(() => limitsFrom('{"value": 1024, "toString": 1}'), unknown);
  assert.equal(limitsFrom('{"value": 1024}').value, 1024);
});

test('the fetch limit must hold a key of the key limit and its framing, and no other limit depends on another', () => {
  const framing = /The fetch limit must hold a key of the key limit and its framing/;
  const lowered = (limits: Partial<Limits>) => limitsFrom(JSON.stringify(limits));
  // A fetch holds a key and 128 bytes of framing.
  assert.equal(lowered({ fetch: defaults.key + 128 }).fetch, defaults.key + 128);
  assert.throws(() => lowered({ fetch: defaults.key + 127 }), framing);
  assert.throws(() => lowered({ fetch: 1 }), framing);
  // A lower key limit lets the fetch limit go lower.
  const small = { key: 16, value: 64, fetch: 144, blob: 1024 };
  assert.deepEqual(lowered(small), { ...defaults, ...small });
  assert.throws(() => lowered({ ...small, fetch: 143 }), framing);
  assert.equal(lowered({ key: 1, fetch: 129 }).fetch, 129);
  assert.throws(() => lowered({ key: 1, fetch: 128 }), framing);
  // A store's key travels in a header, and its value and its blob are bodies of their own. So
  // the value, blob and reservation limits go down to a byte whatever the others are, and so
  // does the answer's budget: the first key is answered whatever its size.
  const least = { value: 1, blob: 1, answer: 1, unreserved: 1, deadlineMs: 1 };
  assert.deepEqual(lowered(least), { ...defaults, ...least });
  // A value limit under the key limit, and a blob limit under the value limit.
  assert.deepEqual(lowered({ value: 512, blob: 256 }), { ...defaults, value: 512, blob: 256 });
});

// A row of `selectEntries`: an entry of `key`, in hex, with a value of `size` bytes.
const row = (key: string, seq: number, size: number, entriesPerKey = 8): Entry => ({
  key,
  seq,
  value_object: objectName('test', String(seq), 'value'),
  value_size: size,
  blob: null,
  stale: 0,
  entries_per_key: entriesPerKey,
});
// The keys of an answer, each with the `seq` of its entries.
const summary = (results: ReturnType<typeof answered>) =>
  results.map((result) => [
    Buffer.from(result.key, 'hex').toString(),
    result.entries.map((entry) => entry.seq),
  ]);

test('a fetch answers its keys in the order of the request, with no item for a key without entries', () => {
  const a = inHex(bytes('a')),
    b = inHex(bytes('b')),
    c = inHex(bytes('c')),
    empty = '';
  // The rows come sorted by key, newest first within a key.
  const rows = [
    row(empty, 9, 1),
    row(a, 2, 1),
    row(a, 1, 1),
    row(c, 5, 1),
    row(c, 4, 1),
    row(c, 3, 1),
  ];
  assert.deepEqual(summary(answered([c, b, a, empty], rows, 100)), [
    ['c', [5, 4, 3]],
    ['a', [2, 1]],
    ['', [9]],
  ]);
  assert.deepEqual(summary(answered([a, c], rows, 100)), [
    ['a', [2, 1]],
    ['c', [5, 4, 3]],
  ]);
  // An item carries the key and the entry's row.
  const [item] = answered([c], rows, 100);
  assert.equal(item!.key, c);
  assert.equal(item!.entries[0], rows[3]);
  assert.deepEqual(answered([b], rows, 100), []);
  assert.deepEqual(answered([a, c], [], 100), []);
});

test('a fetch stops before a key that takes the answer past its byte budget, and always answers the first', () => {
  const a = inHex(bytes('a')),
    b = inHex(bytes('b')),
    c = inHex(bytes('c'));
  const rows = [row(a, 1, 3), row(b, 3, 2), row(b, 2, 2), row(c, 4, 1)];
  const all = [
    ['a', [1]],
    ['b', [3, 2]],
    ['c', [4]],
  ];
  // An answer of exactly the budget fits.
  assert.deepEqual(summary(answered([a, b, c], rows, 8)), all);
  assert.deepEqual(summary(answered([a, b, c], rows, 7)), all.slice(0, 2));
  // A key's entries are answered together or not at all. The fetch stops at the first key that
  // doesn't fit: `c` alone would fit, and gets no item.
  assert.deepEqual(summary(answered([a, b, c], rows, 6)), all.slice(0, 1));
  // The first key that holds entries is answered whatever its size.
  assert.deepEqual(summary(answered([a, b, c], rows, 1)), all.slice(0, 1));
  assert.deepEqual(summary(answered([b, c, a], rows, 0)), all.slice(1, 2));
  assert.deepEqual(summary(answered([inHex(bytes('none')), b, c], rows, 1)), all.slice(1, 2));
  // The order of the request decides which keys the budget cuts.
  assert.deepEqual(summary(answered([c, a, b], rows, 4)), [
    ['c', [4]],
    ['a', [1]],
  ]);
});

test('a fetch stops before a key that takes the answer past 128 entries', () => {
  assert.equal(FETCH_ENTRIES, 128);
  const keys = Array.from({ length: 10 }, (_, i) => inHex(bytes(`k${i}`)));
  // Empty values, so only the entries count.
  const full = (perKey: number) =>
    keys.flatMap((key) => Array.from({ length: perKey }, (_, i) => row(key, perKey - i, 0, 16)));
  // 8 keys of 16 entries are 128.
  assert.equal(answered(keys, full(16), 0).length, 8);
  // 8 keys of 15 are 120, and a ninth would make 135.
  assert.equal(answered(keys, full(15), 0).length, 8);
  assert.equal(answered(keys, full(12), 0).length, 10);
  // The first key is answered whatever it holds.
  const many = Array.from({ length: 200 }, (_, i) => row(keys[0]!, 200 - i, 0, 200));
  const [first, ...rest] = answered(keys, [...many, row(keys[1]!, 1, 0)], 0);
  assert.equal(first!.entries.length, 200);
  assert.deepEqual(rest, []);
});

test('a fetch answers the newest entries of a key up to the lowered entries_per_key', () => {
  const a = inHex(bytes('a')),
    b = inHex(bytes('b'));
  // The namespace lowered `entries_per_key` to 2 while the key held 5.
  const rows = [5, 4, 3, 2, 1].map((seq) => row(a, seq, 10, 2));
  assert.deepEqual(summary(answered([a], rows, 100)), [['a', [5, 4]]]);
  // Only the entries it answers count toward the budget.
  assert.deepEqual(summary(answered([a, b], [...rows, row(b, 6, 80, 2)], 100)), [
    ['a', [5, 4]],
    ['b', [6]],
  ]);
  assert.deepEqual(summary(answered([a, b], [...rows, row(b, 6, 81, 2)], 100)), [['a', [5, 4]]]);
});

// A response body that records what `pump` does to it: the chunks of each write, its close and
// its abort.
function recorded() {
  const record = { writes: [] as number[][], closed: 0, aborted: [] as unknown[] };
  const writable = new WritableStream<Uint8Array>({
    write(chunk) {
      record.writes.push([...chunk]);
    },
    close() {
      record.closed++;
    },
    abort(reason) {
      record.aborted.push(reason);
    },
  });
  return { record, writable };
}
// A value that R2 streams in `chunks`.
const streamed = (...chunks: Uint8Array[]) =>
  new ReadableStream<Uint8Array>({
    start(controller) {
      for (const chunk of chunks) controller.enqueue(chunk);
      controller.close();
    },
  });

test('a response writes the bytes between two streams in one write, and pipes each stream', async () => {
  const { record, writable } = recorded();
  await pump(
    [
      Uint8Array.of(1),
      Uint8Array.of(2, 3),
      streamed(Uint8Array.of(4), Uint8Array.of(5, 6)),
      Uint8Array.of(7),
      new Uint8Array(),
      Uint8Array.of(8),
      // Two streams with no bytes between them, the first one empty.
      streamed(),
      streamed(Uint8Array.of(9)),
      Uint8Array.of(10),
    ],
    writable,
  );
  // A stream's chunks arrive as R2 gave them, and the byte arrays around them joined.
  assert.deepEqual(record.writes, [[1, 2, 3], [4], [5, 6], [7, 8], [9], [10]]);
  assert.deepEqual([record.closed, record.aborted], [1, []]);

  // An answer of small values holds no stream: it is one write.
  const whole = recorded();
  await pump(
    [Uint8Array.of(1), Uint8Array.of(2), new Uint8Array(3).fill(3), Uint8Array.of(4)],
    whole.writable,
  );
  assert.deepEqual(whole.record.writes, [[1, 2, 3, 3, 3, 4]]);
  assert.equal(whole.record.closed, 1);

  // A stream first and last, and nothing at all.
  const edges = recorded();
  await pump(
    [streamed(Uint8Array.of(1)), Uint8Array.of(2), streamed(Uint8Array.of(3))],
    edges.writable,
  );
  assert.deepEqual(edges.record.writes, [[1], [2], [3]]);
  assert.equal(edges.record.closed, 1);
  const empty = recorded();
  await pump([], empty.writable);
  assert.deepEqual([empty.record.writes, empty.record.closed], [[], 1]);
});

test('an answer that its client does not read holds the joined bytes and not the values they came from', async () => {
  setFlagsFromString('--expose-gc');
  const gc = runInNewContext('gc') as () => void;
  const held: WeakRef<Uint8Array>[] = [];
  const answer = () => {
    const values = Array.from({ length: 4 }, (_, i) => new Uint8Array(1024).fill(i));
    held.push(...values.map((value) => new WeakRef(value)));
    // The framing after the last value, as in every answer.
    return [...values, Uint8Array.of(246)];
  };
  // Nothing reads the answer, so its one write waits.
  const { readable, writable } = new TransformStream<Uint8Array, Uint8Array>();
  const done = pump(answer(), writable);
  await new Promise((resolve) => setTimeout(resolve));
  gc();
  assert.deepEqual(
    held.map((value) => value.deref()?.length),
    Array(4).fill(undefined),
  );
  const reader = readable.getReader();
  assert.equal((await reader.read()).value!.length, 4097);
  await reader.read();
  await done;
});

test('a value that fails on its way aborts the response, and cancels the values after it', async () => {
  const { record, writable } = recorded();
  const failure = new Error('Injected R2 read failure');
  let reads = 0;
  // An R2 body that gives one chunk and then fails.
  const failing = new ReadableStream<Uint8Array>(
    {
      pull(controller) {
        if (reads++ === 0) controller.enqueue(Uint8Array.of(4));
        else controller.error(failure);
      },
    },
    { highWaterMark: 0 },
  );
  let later = false;
  const rest = new ReadableStream<Uint8Array>({
    cancel: () => {
      later = true;
    },
  });
  // The response is on its way when `pump` runs, so the failure goes to the body and `pump`
  // itself never throws: the client reads a body cut short.
  await pump([Uint8Array.of(1), failing, Uint8Array.of(2), rest, Uint8Array.of(3)], writable);
  assert.deepEqual(record.writes, [[1], [4]]);
  assert.deepEqual(record.aborted, [failure]);
  assert.equal(record.closed, 0);
  assert.equal(later, true);
});

test('a response that fails while a run of bytes is written cancels every value', async () => {
  const cancelled: string[] = [];
  const value = (name: string) =>
    new ReadableStream<Uint8Array>({
      cancel: () => {
        cancelled.push(name);
      },
    });
  const writes: number[][] = [];
  const writable = new WritableStream<Uint8Array>({
    write(chunk) {
      writes.push([...chunk]);
      throw new Error('The client went away');
    },
  });
  await pump([Uint8Array.of(1), value('first'), Uint8Array.of(2), value('second')], writable);
  assert.deepEqual(writes, [[1]]);
  assert.deepEqual(cancelled, ['first', 'second']);
});

test('a cancelled response cancels the value being copied and the ones after it', async () => {
  let copying = false,
    later = false;
  // An R2 body whose next read never settles on its own.
  const stalled = new ReadableStream<Uint8Array>({
    pull: () => new Promise(() => {}),
    cancel: () => {
      copying = true;
    },
  });
  const rest = new ReadableStream<Uint8Array>({
    cancel: () => {
      later = true;
    },
  });
  const { readable, writable } = new TransformStream<Uint8Array, Uint8Array>();
  const done = pump([Uint8Array.of(1), stalled, Uint8Array.of(2), rest], writable);
  const reader = readable.getReader();
  assert.deepEqual((await reader.read()).value, Uint8Array.of(1));
  await reader.cancel();
  // Without cancellation the pending read never settles; fail instead of hanging.
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    await Promise.race([
      done,
      new Promise((_, reject) => {
        timer = setTimeout(
          () => reject(new Error('the copy outlived the cancelled response')),
          1000,
        );
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
  assert.equal(copying, true);
  assert.equal(later, true);
});
