import assert from 'node:assert/strict';
import { test } from 'vite-plus/test';
import { decode, encode } from 'cborg';
import { decodeFetch, decodeStore, encodeEnvelope } from '../src/cbor.ts';
import type { Entry } from '../src/database.ts';
import { answered, pump } from '../src/fetch.ts';
import { defaults, FETCH_ENTRIES, FETCH_KEYS, limitsFrom, MiB } from '../src/limits.ts';
import { multipart } from '../src/multipart.ts';
import { collect, Deadline, Input } from '../src/streams.ts';

const bytes = (value: string) => new TextEncoder().encode(value);
const hex = (value: string) => new Uint8Array(Buffer.from(value, 'hex'));
// CBOR items in a row, for a map that no encoder writes, such as one with a field twice.
const items = (...parts: (string | Uint8Array)[]) =>
  new Uint8Array(Buffer.concat(parts.map((part) => (typeof part === 'string' ? hex(part) : part))));
// The text item `keys`, the name of a fetch's one field.
const KEYS = '646b657973';

test('CBOR fixtures preserve opaque, empty, indefinite, and noncanonical bytes', () => {
  // One fetch, `{ keys: [h'', h'00ff'] }`, in three encodings.
  for (const [name, fixture] of [
    ['definite lengths', `a1${KEYS}82404200ff`],
    ['indefinite map and array, chunked byte strings', `bf${KEYS}9f5f40ff5f410041ffffffff`],
    ['noncanonical lengths', `b8017804${KEYS.slice(2)}980258005a0000000200ff`],
  ] as const)
    assert.deepEqual(
      decodeFetch(hex(fixture), defaults),
      { keys: [new Uint8Array(), Uint8Array.of(0, 255)] },
      name,
    );
  // Bytes that read as CBOR themselves stay bytes.
  const value = Uint8Array.of(0, 255, 159, 255);
  assert.deepEqual(decode(encodeEnvelope({ key: value, blob: null, name: 'sha256-00' })), {
    key: value,
    blob: null,
    name: 'sha256-00',
  });
  assert.deepEqual(decode(encodeEnvelope({})), {});
  // Every length the encoder writes a head for: in the first byte, then in 1, 2 and 4 more.
  for (const length of [0, 23, 24, 255, 256, 65535, 65536]) {
    const long = new Uint8Array(length).fill(7);
    assert.deepEqual(decode(encodeEnvelope({ value: long })), { value: long }, String(length));
  }
});

test('a fetch names keys, a key named twice counts once, and fields of a later version are skipped', () => {
  const a = Uint8Array.of(0, 255),
    b = new Uint8Array(),
    c = bytes('c');
  assert.deepEqual(decodeFetch(encode({ keys: [a] }), defaults), { keys: [a] });
  assert.deepEqual(decodeFetch(encode({ keys: [c, a, b] }), defaults), { keys: [c, a, b] });
  // A key keeps the place of its first mention.
  assert.deepEqual(decodeFetch(encode({ keys: [c, a, c, b, a, c] }), defaults), {
    keys: [c, a, b],
  });
  const largest = new Uint8Array(defaults.key).fill(165);
  assert.deepEqual(decodeFetch(encode({ keys: [largest, a] }), defaults), { keys: [largest, a] });
  // An indefinite array of chunked strings, one of them in two chunks and one in none.
  assert.deepEqual(decodeFetch(hex(`a1${KEYS}9f5f41004101ff5fff4163ff`), defaults), {
    keys: [Uint8Array.of(0, 1), b, c],
  });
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
  assert.deepEqual(decodeFetch(encode(later), defaults), { keys: [a] });
  // A name longer than any this version knows is another unknown field.
  assert.deepEqual(decodeFetch(encode({ ['n'.repeat(300)]: 1, keys: [a] }), defaults), {
    keys: [a],
  });
  // A tagged value, a 64-bit float, a one-byte simple value, and indefinite strings and containers.
  for (const unknown of [
    'c11a514b67b0',
    'fb3ff8000000000000',
    'f8ff',
    '5f4100ff',
    '9fbf6161f4ffff',
  ])
    assert.deepEqual(
      decodeFetch(hex(`a2617a${unknown}${KEYS}8140`), defaults),
      { keys: [new Uint8Array()] },
      unknown,
    );
});

test('a fetch keeps its first 64 distinct keys in order, and still checks the ones after them', () => {
  assert.equal(FETCH_KEYS, 64);
  const keys = Array.from({ length: 70 }, (_, i) => bytes(`key-${i}`));
  assert.deepEqual(decodeFetch(encode({ keys }), defaults).keys, keys.slice(0, 64));
  // A key named again takes no place among the 64.
  assert.deepEqual(
    decodeFetch(encode({ keys: [keys[0], keys[1], keys[0], ...keys, keys[69]] }), defaults).keys,
    keys.slice(0, 64),
  );
  assert.deepEqual(
    decodeFetch(encode({ keys: keys.slice(0, 64) }), defaults).keys,
    keys.slice(0, 64),
  );
  // The server reads none of the keys past the 64th, but an invalid one still fails the request.
  assert.throws(() => decodeFetch(encode({ keys: [...keys, 'text'] }), defaults), { status: 400 });
  assert.throws(
    () => decodeFetch(encode({ keys: [...keys, new Uint8Array(defaults.key + 1)] }), defaults),
    { status: 413 },
  );
  // A request with 64 keys of the largest size fits the fetch limit.
  const full = Array.from({ length: 64 }, (_, i) => new Uint8Array(defaults.key).fill(i));
  assert.ok(encode({ keys: full }).length <= defaults.fetch);
  assert.deepEqual(decodeFetch(encode({ keys: full }), defaults).keys, full);
});

test('store metadata names a blob or none, and skips other fields', () => {
  const key = bytes('k'),
    value = Uint8Array.of(0, 255),
    name = `sha256-${'0123456789abcdef'.repeat(4)}`;
  // An absent `blob` and a null one both mean an entry without a blob.
  assert.deepEqual(decodeStore(encode({ key, value }), defaults), { key, value, blob: null });
  assert.deepEqual(decodeStore(encode({ key, value, blob: null }), defaults), {
    key,
    value,
    blob: null,
  });
  assert.deepEqual(decodeStore(encode({ value, blob: name, key }), defaults), {
    key,
    value,
    blob: name,
  });
  // A name in two chunks.
  assert.deepEqual(
    decodeStore(
      items(
        'a3',
        encode('key'),
        encode(key),
        encode('value'),
        encode(value),
        '64626c6f62',
        '7f6161',
        '6162ff',
      ),
      defaults,
    ),
    { key, value, blob: 'ab' },
  );
  // An empty key and an empty value are a key and a value.
  assert.deepEqual(
    decodeStore(encode({ key: new Uint8Array(), value: new Uint8Array() }), defaults),
    { key: new Uint8Array(), value: new Uint8Array(), blob: null },
  );
  // The fields of a version 1 store are fields this version doesn't know.
  assert.deepEqual(
    decodeStore(
      encode({ key, secondary_key: bytes('s'), value, blob_id: 'b1', class: 'protected' }),
      defaults,
    ),
    { key, value, blob: null },
  );
  assert.deepEqual(
    decodeStore(encode({ key, ['n'.repeat(300)]: [value], value, blob: name }), defaults),
    { key, value, blob: name },
  );
  for (const invalid of [
    {},
    { key },
    { value },
    { key: 'k', value },
    { key, value: 'v' },
    { key: null, value },
    { key, value, blob: 1 },
    { key, value, blob: false },
    { key, value, blob: bytes('b1') },
    { key, value, blob: [name] },
  ])
    assert.throws(() => decodeStore(encode(invalid), defaults), { status: 400 });
  // A known field twice, whatever its values, and a trailing byte.
  const field = (name: string, item: unknown) => [encode(name), encode(item)];
  for (const invalid of [
    items('a3', ...field('key', key), ...field('value', value), ...field('key', key)),
    items('a3', ...field('key', key), ...field('value', value), ...field('value', value)),
    items(
      'a4',
      ...field('key', key),
      ...field('value', value),
      ...field('blob', null),
      ...field('blob', name),
    ),
    items('a2', ...field('key', key), ...field('value', value), '00'),
  ])
    assert.throws(() => decodeStore(invalid, defaults), { status: 400 });
  assert.throws(
    () => decodeStore(encode({ key, value: new Uint8Array(defaults.value + 1) }), defaults),
    { status: 413 },
  );
  assert.throws(
    () => decodeStore(encode({ key: new Uint8Array(defaults.key + 1), value }), defaults),
    { status: 413 },
  );
  // A lowered limit applies to the field it names.
  const lowered = { ...defaults, key: 1, value: 2 };
  assert.deepEqual(decodeStore(encode({ key, value }), lowered), { key, value, blob: null });
  assert.throws(() => decodeStore(encode({ key: bytes('kk'), value }), lowered), { status: 413 });
  assert.throws(() => decodeStore(encode({ key, value: bytes('vvv') }), lowered), { status: 413 });
});

test('a blob name is 1 to 128 characters that a URL path segment carries unescaped, and any other name is invalid', () => {
  const key = bytes('k'),
    value = bytes('v');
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
    assert.equal(decodeStore(encode({ key, value, blob: name }), defaults).blob, name, name);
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
    'a\n',
    'caf\u00e9',
    'x'.repeat(129),
    // A name of any length is invalid, not too large: the metadata's limit bounds it.
    'x'.repeat(256),
    'x'.repeat(257),
    'x'.repeat(64 * 1024),
  ])
    assert.throws(
      () => decodeStore(encode({ key, value, blob: name }), defaults),
      { status: 400 },
      `${name.length} characters: ${JSON.stringify(name.slice(0, 16))}`,
    );
  // A name that isn't UTF-8.
  assert.throws(
    () =>
      decodeStore(
        items(
          'a3',
          encode('key'),
          encode(key),
          encode('value'),
          encode(value),
          '64626c6f62',
          '61ff',
        ),
        defaults,
      ),
    { status: 400 },
  );
});

test('multipart accepts bounded preamble, padding, and epilogue and rejects invalid parts', async () => {
  const headers =
    'Content-Disposition: form-data; name="metadata"\r\nContent-Type: application/cbor\r\n\r\n';
  const valid = `preamble\r\n--x \t\r\n${headers}abc\r\n--x-- \t\r\nepilogue`;
  async function parse(data: string, limit = 1024) {
    const deadline = new Deadline(5000);
    const input = new Input(new Blob([data]).stream(), 4096, deadline);
    try {
      const parts = [];
      for await (const part of multipart(input, 'x', limit))
        parts.push(Buffer.from(await collect(part.body, 1024)).toString());
      return parts;
    } finally {
      input.close();
      deadline.dispose();
    }
  }
  assert.deepEqual(await parse(valid), ['abc']);
  for (const data of [
    `--x\r\n${headers}abc\r\n--x\r\n${headers}abc\r\n--x--`,
    `--x\r\n${headers.replace('metadata', 'unknown')}abc\r\n--x--`,
    `--x\r\n${headers.replace('application/cbor', 'text/plain')}abc\r\n--x--`,
    `--x\r\n${headers}abc\r\n--x--invalid`,
  ])
    await assert.rejects(parse(data), { status: 400 });
  await assert.rejects(parse('a'.repeat(1025) + '\r\n' + valid), { status: 413 });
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
  assert.deepEqual(decodeFetch(hex(`a1${KEYS}815f420102420304ff`), lowered), {
    keys: [Uint8Array.of(1, 2, 3, 4)],
  });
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
  // A key is 1 KiB, and a fetch answers with 8 MiB of values.
  assert.deepEqual([defaults.key, defaults.answer], [1024, 8 * MiB]);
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
  ])
    assert.throws(
      () => limitsFrom(JSON.stringify(invalid)),
      /Limits must be positive integers no larger than the tested defaults/,
      JSON.stringify(invalid),
    );
});

test('a deployment can lower the length a store sends without a reservation, and neither raise it nor set it to 0', () => {
  // A store whose request is at most 64 KiB reserves nothing.
  assert.equal(defaults.unreserved, 64 * 1024);
  assert.equal(limitsFrom('{}').unreserved, 64 * 1024);
  // At 1 every store reserves: no request is that short.
  for (const unreserved of [1, 512, defaults.unreserved])
    assert.deepEqual(limitsFrom(JSON.stringify({ unreserved })), { ...defaults, unreserved });
  const refused = /Limits must be positive integers no larger than the tested defaults/;
  for (const unreserved of [0, -1, 1.5, '1024', null, defaults.unreserved + 1, defaults.store])
    assert.throws(
      () => limitsFrom(JSON.stringify({ unreserved })),
      refused,
      JSON.stringify(unreserved),
    );
  // It depends on no other limit. Under a store limit below it, no store reserves.
  const short = { key: 16, value: 64, metadata: 208, blob: 1024, store: 2256 };
  assert.equal(limitsFrom(JSON.stringify(short)).unreserved, defaults.unreserved);
});

test('a deployment can lower the longest value an entry holds in its row, down to 0, and not raise it', () => {
  // A value of at most 4 KiB lives in its entry's row in D1, and a longer one in an R2 object.
  assert.equal(defaults.inline, 4 * 1024);
  assert.equal(limitsFrom('{}').inline, 4 * 1024);
  // At 0 every value that has bytes is an object.
  for (const inline of [0, 1, 2048, defaults.inline])
    assert.deepEqual(limitsFrom(JSON.stringify({ inline })), { ...defaults, inline });
  const refused = /Limits must be positive integers no larger than the tested defaults/;
  for (const inline of [-1, 1.5, '1024', null, defaults.inline + 1])
    assert.throws(() => limitsFrom(JSON.stringify({ inline })), refused, JSON.stringify(inline));
  // No other limit takes 0.
  for (const name of ['value', 'unreserved', 'answer'])
    assert.throws(() => limitsFrom(JSON.stringify({ [name]: 0 })), refused, name);
});

test('a limit named like a property that every object inherits is refused as an unknown name', () => {
  const unknown = /Limits must be positive integers no larger than the tested defaults/;
  for (const name of ['toString', 'constructor', 'hasOwnProperty', 'valueOf', '__proto__'])
    assert.throws(() => limitsFrom(`{"${name}": 1}`), unknown, name);
  // Beside a known limit too, which it doesn't lower.
  assert.throws(() => limitsFrom('{"value": 1024, "toString": 1}'), unknown);
  assert.equal(limitsFrom('{"value": 1024}').value, 1024);
});

test('envelope limits must hold their fields and framing', () => {
  const envelope = /Envelope limits must accommodate field limits and framing/;
  const lowered = (limits: Partial<typeof defaults>) => limitsFrom(JSON.stringify(limits));
  // A store's metadata holds a key, a value and 128 bytes of framing.
  const metadata = defaults.key + defaults.value + 128;
  assert.equal(lowered({ metadata }).metadata, metadata);
  assert.throws(() => lowered({ metadata: metadata - 1 }), envelope);
  // A fetch holds a key and 128 bytes of framing.
  assert.equal(lowered({ fetch: defaults.key + 128 }).fetch, defaults.key + 128);
  assert.throws(() => lowered({ fetch: defaults.key + 127 }), envelope);
  // A store holds its metadata, a blob and 1024 bytes of framing.
  const store = defaults.metadata + defaults.blob + 1024;
  assert.equal(lowered({ store }).store, store);
  assert.throws(() => lowered({ store: store - 1 }), envelope);
  // Lower fields let the envelopes go lower.
  const small = { key: 16, value: 64, metadata: 208, fetch: 144, blob: 1024, store: 2256 };
  assert.deepEqual(lowered(small), { ...defaults, ...small });
  assert.throws(() => lowered({ ...small, metadata: 207 }), envelope);
  assert.throws(() => lowered({ ...small, fetch: 143 }), envelope);
  assert.throws(() => lowered({ ...small, store: 2255 }), envelope);
  // The answer's budget depends on no other limit: the first key is answered whatever its size.
  assert.equal(lowered({ answer: 1 }).answer, 1);
});

// A row of `selectEntries`: an entry of `key` with a value of `size` bytes.
const row = (key: Uint8Array, seq: number, size: number, entriesPerKey = 8): Entry => ({
  key: Buffer.from(key).toString('hex'),
  seq,
  value_object: `v2_/test/${seq}/value`,
  value_size: size,
  value: null,
  blob: null,
  stale: 0,
  entries_per_key: entriesPerKey,
});
// The keys of an answer, each with the `seq` of its entries.
const summary = (results: ReturnType<typeof answered>) =>
  results.map((result) => [
    Buffer.from(result.key).toString(),
    result.entries.map((entry) => entry.seq),
  ]);

test('a fetch answers its keys in the order of the request, with no item for a key without entries', () => {
  const a = bytes('a'),
    b = bytes('b'),
    c = bytes('c'),
    empty = new Uint8Array();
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
  // An item carries the key as the request wrote it, and the entry's row.
  const [item] = answered([c], rows, 100);
  assert.equal(item!.key, c);
  assert.equal(item!.entries[0], rows[3]);
  assert.deepEqual(answered([b], rows, 100), []);
  assert.deepEqual(answered([a, c], [], 100), []);
});

test('a fetch stops before a key that takes the answer past its byte budget, and always answers the first', () => {
  const a = bytes('a'),
    b = bytes('b'),
    c = bytes('c');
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
  assert.deepEqual(summary(answered([bytes('none'), b, c], rows, 1)), all.slice(1, 2));
  // The order of the request decides which keys the budget cuts.
  assert.deepEqual(summary(answered([c, a, b], rows, 4)), [
    ['c', [4]],
    ['a', [1]],
  ]);
});

test('a fetch stops before a key that takes the answer past 128 entries', () => {
  assert.equal(FETCH_ENTRIES, 128);
  const keys = Array.from({ length: 10 }, (_, i) => bytes(`k${i}`));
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
  const a = bytes('a'),
    b = bytes('b');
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

test('multipart accepts every split point, either part order, and boundary-like blob bytes', async () => {
  for (const blobFirst of [false, true]) {
    const metadata =
      '--test\r\nContent-Disposition: form-data; name="metadata"\r\nContent-Type: application/cbor\r\n\r\nabc\r\n';
    const blob =
      '--test\r\nContent-Disposition: form-data; name="blob"; filename="out"\r\nContent-Type: application/octet-stream\r\n\r\nx\r\n--testXYz\r\n--test--XYz\r\n';
    const data = Buffer.from((blobFirst ? blob + metadata : metadata + blob) + '--test--\r\n');
    for (let split = 1; split < data.length; split++) {
      const stream = new ReadableStream({
        start(controller) {
          controller.enqueue(data.subarray(0, split));
          controller.enqueue(data.subarray(split));
          controller.close();
        },
      });
      const deadline = new Deadline(5000);
      const input = new Input(stream, 4096, deadline);
      try {
        const result: Record<string, string> = {};
        for await (const part of multipart(input, 'test', 1024))
          result[part.name] = Buffer.from(await collect(part.body, 1024)).toString();
        assert.deepEqual(result, { metadata: 'abc', blob: 'x\r\n--testXYz\r\n--test--XYz' });
      } finally {
        deadline.dispose();
        input.close();
      }
    }
  }
});

test('multipart streams a part whose bytes repeat padded boundary prefixes', async () => {
  // Each prefix is followed by padding up to the header limit and then a non-CRLF byte, so it
  // stays body data. The parser must still yield as it reads instead of buffering the whole body.
  const prefix = '\r\n--b' + ' '.repeat(8186) + 'X';
  const value = prefix.repeat(128);
  const data = Buffer.from(
    'preamble\r\n--b\r\nContent-Disposition: form-data; name="metadata"\r\nContent-Type: application/cbor\r\n\r\n' +
      value +
      '\r\n--b--\r\n',
  );
  let offset = 0;
  const stream = new ReadableStream<Uint8Array>({
    pull(controller) {
      if (offset >= data.length) return controller.close();
      controller.enqueue(data.subarray(offset, offset + 65536));
      offset += 65536;
    },
  });
  const deadline = new Deadline(5000);
  const input = new Input(stream, data.length, deadline);
  let largest = 0;
  const fill = input.fill.bind(input);
  input.fill = async () => {
    const more = await fill();
    largest = Math.max(largest, input.buffer.length);
    return more;
  };
  try {
    const chunks: Uint8Array[] = [];
    for await (const part of multipart(input, 'b', 8192))
      for await (const chunk of part.body) chunks.push(chunk);
    assert.equal(Buffer.concat(chunks).toString(), value);
    assert.ok(chunks.length > 1, `expected several chunks, received ${chunks.length}`);
    assert.ok(largest < 128 * 1024, `buffer reached ${largest} bytes`);
  } finally {
    deadline.dispose();
    input.close();
  }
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
