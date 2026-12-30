import assert from 'node:assert/strict';
import { registerHooks } from 'node:module';
import { gzipSync } from 'node:zlib';
import test from 'node:test';
import avro from 'avsc';
import { FileBasedSource } from 'airbyte-typescript/connectors/file-based';
import { KafkaSource } from 'airbyte-typescript/connectors/kafka';
import { compileAvroReader } from '../../dist/connectors/avro-reader.js';

// Wire fixtures are independent of the reader's integer encoding.
const maxSafe = 'feffffffffffff1f';
const nextId = '8280808080808020';
const minLong = 'ffffffffffffffffff01';
const maxLong = 'feffffffffffffffff01';
const overflow = 'ffffffffffffffffff02';
const item = { type: 'record', name: 'Item', fields: [
  { name: 'id', type: ['null', 'long'], default: null },
  { name: 'times', type: { type: 'array', items: { type: 'long', logicalType: 'timestamp-micros' } } },
] };
const order = { type: 'record', name: 'Order', fields: [
  { name: 'id', type: 'long', default: 0 },
  { name: 'item', type: 'Item' },
] };
const first = maxSafe + '02' + nextId + '04' + minLong + maxLong + '00';
const second = nextId + '0000';
const expected = [
  { id: Number.MAX_SAFE_INTEGER, item: { id: '9007199254740993', times: ['-9223372036854775808', '9223372036854775807'] } },
  { id: '9007199254740993', item: { id: null, times: [] } },
];

test('Avro long keeps both safe boundaries numeric and preserves wrapped numeric unions', () => {
  const long = compileAvroReader('long');
  for (const [hex, value] of [
    ['00', 0], ['01', -1], ['fdffffffffffff1f', Number.MIN_SAFE_INTEGER], [maxSafe, Number.MAX_SAFE_INTEGER],
    ['ffffffffffffff1f', -9007199254740992n], ['8080808080808020', 9007199254740992n],
    [minLong, -(1n << 63n)], [maxLong, (1n << 63n) - 1n],
  ]) {
    const bytes = Buffer.from(hex, 'hex');
    assert.equal(long.fromBuffer(bytes), value);
    assert.deepEqual(long.toBuffer(value), bytes);
  }
  for (const invalid of ['80', overflow, '8080808080808080808000', '0000']) {
    assert.throws(() => long.fromBuffer(Buffer.from(invalid, 'hex')), /truncated|64 bits|trailing/u);
  }
  const union = compileAvroReader(['int', { type: 'long' }]);
  assert.deepEqual({ ...union.fromBuffer(Buffer.from('0002', 'hex')) }, { int: 1 });
  assert.deepEqual({ ...union.fromBuffer(Buffer.from('02' + nextId, 'hex')) }, { long: 9007199254740993n });
  assert.equal(compileAvroReader(['long', 'string']).fromBuffer(Buffer.from('020261', 'hex')), 'a');
});

function fileSource(payload, read, gzip = false) {
  const schema = { ...order, fields: [order.fields[0], { name: 'item', type: item }] };
  const metadata = avro.Type.forSchema({ type: 'map', values: 'bytes' })
    .toBuffer({ 'avro.schema': Buffer.from(JSON.stringify(schema)) });
  const marker = Buffer.alloc(16, 17);
  const data = Buffer.concat([Buffer.from('Obj\x01'), metadata, marker, Buffer.from([4]),
    avro.Type.forSchema('bytes').toBuffer(Buffer.from(payload, 'hex')), marker]);
  const name = gzip ? 'orders.avro.gz' : 'orders.avro';
  const bytes = gzip ? gzipSync(data) : data;
  const file = { uri: 'memory://' + name, name, relativePath: name,
    modifiedAt: '2026-01-01T00:00:00.000Z', sizeBytes: bytes.length, version: '1' };
  return new FileBasedSource({ reader: {
    async *listFiles() { yield file; },
    async *openFile(_config, _file, signal) {
      if (read) return yield* read(bytes, signal);
      for (let i = 0; i < bytes.length; i += 7) yield bytes.subarray(i, i + 7);
    },
  } });
}

const catalog = (name) => ({ streams: [{ stream: { name }, sync_mode: 'incremental', destination_sync_mode: 'append' }] });
const fileConfig = { streams: [{ name: 'orders', format: 'avro', globs: ['*'] }] };

test('Avro files infer mixed ID types, preserve nested values and resume only complete files', async () => {
  const config = fileConfig;
  const source = fileSource(first + second);
  const schema = (await source.discover(config)).streams[0].json_schema;
  assert.deepEqual(schema.properties.id.anyOf, [{ type: 'integer' }, { type: 'string' }]);
  const rows = [];
  const states = [];
  for await (const msg of source.read(config, catalog('orders'))) {
    if (msg.type === 'RECORD') {
      const { id, item } = msg.record.data;
      rows.push({ id, item });
    }
    if (msg.type === 'STATE') states.push(msg.state);
  }
  assert.deepEqual(rows, expected);
  assert.ok(states.length);
  for await (const msg of source.read(config, catalog('orders'), states)) assert.notEqual(msg.type, 'RECORD');
  await assert.rejects(async () => {
    for await (const msg of fileSource(first + overflow + '0000').read(config, catalog('orders'))) {
      assert.notEqual(msg.type, 'STATE');
    }
  }, /Could not parse Avro/u);
});

test('Avro input failures and incomplete final blocks leave the file unacknowledged', async () => {
  const failure = new Error('input interrupted');
  for (const read of [
    async function* () { throw failure; },
    async function* (data) { yield data; throw failure; },
    async function* (data) { yield data.subarray(0, 3); },
    async function* (data) { yield data.subarray(0, -1); },
    async function* (data) { yield data; yield Buffer.from([2, 128]); },
    async function* (data) { yield data; yield Buffer.from([2, 4, 1]); },
  ]) {
    const messages = [];
    await assert.rejects(async () => {
      const source = fileSource(first + second, read);
      for await (const msg of source.read(fileConfig, catalog('orders'))) messages.push(msg.type);
    }, (error) => error.cause === failure || error.cause?.message === 'Truncated Avro container');
    assert.ok(!messages.includes('STATE'));
  }
});

test('Avro checks the listed size at a complete block boundary and handles outer gzip separately', async () => {
  const short = fileSource(first + second, async function* (data) {
    const marker = Buffer.alloc(16, 17);
    yield data.subarray(0, data.indexOf(marker) + marker.length);
  });
  await assert.rejects(async () => {
    for await (const msg of short.read(fileConfig, catalog('orders'))) assert.notEqual(msg.type, 'STATE');
  }, (error) => /Expected \d+ Avro bytes, received/u.test(error.cause?.message));
  const ids = [];
  for await (const msg of fileSource(first + second, undefined, true).read(fileConfig, catalog('orders'))) {
    if (msg.type === 'RECORD') ids.push(msg.record.data.id);
  }
  assert.deepEqual(ids, expected.map((row) => row.id));
});

test('Avro sampling, cancellation and early return close an in-flight file read', { timeout: 3000 }, async () => {
  for (const mode of ['sample', 'abort', 'return']) {
    let closed = false;
    const source = fileSource(first + second, async function* (data, signal) {
      try {
        yield data;
        if (!signal.aborted) await new Promise((resolve) => signal.addEventListener('abort', resolve, { once: true }));
      } finally {
        closed = true;
      }
    });
    if (mode === 'sample') {
      await source.discover({ ...fileConfig, max_records_for_schema_inference: 1 });
    } else {
      const controller = new AbortController();
      const messages = source.read(fileConfig, catalog('orders'), undefined, controller.signal);
      assert.equal((await messages.next()).value.type, 'RECORD');
      if (mode === 'abort') {
        const reason = new Error('stop this read');
        controller.abort(reason);
        await assert.rejects(messages.next(), (error) => error === reason);
      } else await messages.return();
    }
    assert.equal(closed, true, mode);
  }
});

// Resolve just the optional native driver to this module. The real connector
// still handles framing, registry references, decoding and acknowledgements.
export const RdKafka = {
  CODES: { ERRORS: {} },
  KafkaConsumer: class {
    on() {}
    setDefaultConsumeTimeout() {}
    connect(_, done) { done(); }
    assign() { this.offset = 0; }
    consume(_, done) {
      const offset = this.offset++;
      const datum = [first, second, overflow + '0000'][offset];
      done(null, [{ topic: 'orders', partition: 0, offset, value: Buffer.from('000000002a' + datum, 'hex') }]);
    }
    disconnect(done) { done(); }
  },
};

test('Kafka reads exact longs through Registry references and stops the checkpoint before overflow', async (t) => {
  const hooks = registerHooks({
    resolve(name, context, next) {
      return name === '@confluentinc/kafka-javascript' ? { shortCircuit: true, url: import.meta.url } : next(name, context);
    },
  });
  t.after(() => hooks.deregister());
  const requests = [];
  t.mock.method(globalThis, 'fetch', async (url) => {
    requests.push(url);
    return Response.json(url.endsWith('/schemas/ids/42')
      ? { schema: JSON.stringify(order), references: [{ name: 'Item', subject: 'items', version: 1 }] }
      : { schema: JSON.stringify(item) });
  });
  const config = { bootstrap_servers: 'example.invalid:9092', protocol: { security_protocol: 'PLAINTEXT' },
    subscription: { subscription_type: 'assign', topic_partitions: 'orders:0' },
    MessageFormat: { deserialization_type: 'AVRO', schema_registry_url: 'https://registry.invalid/' },
    auto_offset_reset: 'earliest', max_records_process: 3, max_poll_records: 1 };
  const rows = [];
  const offsets = [];
  await assert.rejects(async () => {
    for await (const msg of new KafkaSource().read(config, catalog('orders:0'))) {
      if (msg.type === 'RECORD') rows.push(msg.record.data);
      if (msg.type === 'STATE') offsets.push(msg.state.stream.stream_state.offset);
    }
  }, (error) => /schema ID 42/u.test(error.message) && /64 bits/u.test(error.cause?.message));
  assert.deepEqual(rows, expected);
  assert.deepEqual(offsets, ['1', '2']);
  assert.deepEqual(requests, ['https://registry.invalid/schemas/ids/42', 'https://registry.invalid/subjects/items/versions/1']);
});
