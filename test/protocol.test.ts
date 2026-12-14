import assert from 'node:assert/strict';
import { test } from 'vite-plus/test';
import { decode, encode } from 'cborg';
import { decodeFetch, decodeStore, encodeEnvelope } from '../src/cbor.ts';
import { acceptedPartitions, pump } from '../src/fetch.ts';
import { defaults, fetchEntryLimit } from '../src/limits.ts';
import { multipart } from '../src/multipart.ts';
import { collect, Deadline, Input } from '../src/streams.ts';
import fixtures from './fixtures/protocol.json';

const bytes = (value: string) => new TextEncoder().encode(value);
const hex = (value: string) => new Uint8Array(Buffer.from(value, 'hex'));

test('CBOR fixtures preserve opaque, empty, indefinite, and noncanonical bytes', () => {
  // The fixtures are a version 1 client's requests. Its `secondary_key` is a field this version
  // doesn't know.
  for (const fixture of fixtures.fetch) {
    const actual = decodeFetch(Buffer.from(fixture.hex, 'hex'), defaults);
    assert.deepEqual(Array.from(actual.key), fixtures.expectedKey, fixture.name);
    assert.equal(actual.accept, null, fixture.name);
  }
  const value = Uint8Array.of(0, 255, 159, 255);
  assert.deepEqual(decode(encodeEnvelope({ kind: 'exact', key: value, blob_id: null })), {
    kind: 'exact',
    key: value,
    blob_id: null,
  });
});

test('a fetch names partitions, and fields of a later version are skipped', () => {
  const key = Uint8Array.of(0, 255);
  assert.deepEqual(decodeFetch(encode({ key }), defaults), { key, accept: null });
  assert.deepEqual(
    decodeFetch(encode({ key, accept: ['protected', 'shared:feature', 'queue:c1'] }), defaults),
    { key, accept: ['protected', 'shared:feature', 'queue:c1'] },
  );
  assert.deepEqual(decodeFetch(encode({ accept: [], key }), defaults), { key, accept: [] });
  // Items that aren't text are skipped, as is a name too long to be a partition's.
  assert.deepEqual(
    decodeFetch(
      encode({ key, accept: [1, 'protected', null, ['shared:nested'], 'x'.repeat(1025), 'b'] }),
      defaults,
    ),
    { key, accept: ['protected', 'b'] },
  );
  // An indefinite array, with a chunked name and an integer.
  const indefinite = hex(
    'a2636b657940666163636570749f6970726f7465637465647f63736861657265643a78ff01ff',
  );
  assert.deepEqual(decodeFetch(indefinite, defaults), {
    key: new Uint8Array(),
    accept: ['protected', 'shared:x'],
  });
  // Unknown fields of every type, before and after the known ones.
  const later = {
    future: { list: [1, -2, 2.5, null, true, undefined, { bytes: new Uint8Array(3) }], text: 'x' },
    key,
    big: 2n ** 63n,
    accept: ['protected'],
    secondary_key: new Uint8Array(),
  };
  assert.deepEqual(decodeFetch(encode(later), defaults), { key, accept: ['protected'] });
  // A name longer than any this version knows is another unknown field.
  assert.deepEqual(decodeFetch(encode({ ['n'.repeat(300)]: 1, key }), defaults), {
    key,
    accept: null,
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
      decodeFetch(hex(`a2617a${unknown}636b657940`), defaults),
      { key: new Uint8Array(), accept: null },
      unknown,
    );
  assert.deepEqual(acceptedPartitions(null), ['protected']);
  assert.deepEqual(acceptedPartitions([]), []);
  assert.deepEqual(
    acceptedPartitions([
      'shared:a/b',
      'protected',
      'shared:',
      'queue:',
      'local',
      'Protected',
      'shared:a/b',
      'queue:c1',
    ]),
    ['shared:a/b', 'protected', 'queue:c1'],
  );
  assert.deepEqual(
    acceptedPartitions(Array.from({ length: 12 }, (_, i) => `shared:${i}`)),
    Array.from({ length: 8 }, (_, i) => `shared:${i}`),
  );
});

test('the fetch entry limit comes from the profile, and is the Workers Free value without one', () => {
  assert.equal(fetchEntryLimit(undefined), 40);
  assert.equal(fetchEntryLimit('40'), 40);
  assert.equal(fetchEntryLimit('128'), 128);
  for (const invalid of ['', '0', '-1', '1.5', '129', 'many'])
    assert.throws(() => fetchEntryLimit(invalid), /Invalid fetch entry limit/);
});

test('store metadata takes a blob ID in place of a blob, and skips other fields', () => {
  const key = bytes('k'),
    value = Uint8Array.of(0, 255);
  assert.deepEqual(decodeStore(encode({ key, value }), defaults), { key, value, blob_id: null });
  assert.deepEqual(decodeStore(encode({ value, blob_id: 'b1', key }), defaults), {
    key,
    value,
    blob_id: 'b1',
  });
  assert.deepEqual(
    decodeStore(encode({ key, secondary_key: bytes('s'), value, blob_id: null }), defaults),
    { key, value, blob_id: null },
  );
  assert.deepEqual(decodeStore(encode({ key, ['n'.repeat(300)]: [value], value }), defaults), {
    key,
    value,
    blob_id: null,
  });
  for (const invalid of [
    { key },
    { value },
    { key, value, blob_id: 1 },
    { key, value, blob_id: bytes('b1') },
    { key: 'k', value },
  ])
    assert.throws(() => decodeStore(encode(invalid), defaults), { status: 400 });
  assert.throws(
    () => decodeStore(encode({ key, value: new Uint8Array(defaults.value + 1) }), defaults),
    { status: 413 },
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
  for (const hex of [
    // `key` twice, no `key`, and a `key` that is text or an array.
    'a2636b657940636b657940',
    'a16d7365636f6e646172795f6b657940',
    'a2636b6579606d7365636f6e646172795f6b657940',
    'a2636b657981406d7365636f6e646172795f6b657940',
    // A trailing byte, a missing field, and a map that never ends.
    'a2636b6579406d7365636f6e646172795f6b65794000',
    'a2636b657940',
    'bf636b657940',
    // `accept` twice, and an `accept` that isn't an array.
    'a3636b657940666163636570748066616363657074 80'.replace(' ', ''),
    'a2636b657940666163636570746970726f746563746564',
    // A name that isn't text, a break outside a container, a reserved value, and a field nested
    // deeper than a later version's would be.
    'a2636b65794001f4',
    'a2636b657940617aff',
    'a2636b657940617afc',
    `a2636b657940617a${'81'.repeat(20)}00`,
    // An unknown field cut short.
    'a2636b657940617a5803',
  ]) {
    assert.throws(() => decodeFetch(Buffer.from(hex, 'hex'), defaults), { status: 400 }, hex);
  }
  // A key longer than the limit, and a length no key can have.
  assert.throws(() => decodeFetch(encode({ key: new Uint8Array(defaults.key + 1) }), defaults), {
    status: 413,
  });
  assert.throws(() => decodeFetch(Buffer.from('a2636b65795bffffffffffffffff', 'hex'), defaults), {
    status: 413,
  });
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
