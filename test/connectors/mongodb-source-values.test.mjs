import assert from 'node:assert/strict';
import test from 'node:test';
import { Binary, BSONRegExp, BSONSymbol, Code, Decimal128, Double, Int32, Long, MongoClient, ObjectId, Timestamp } from 'mongodb';
import { MongoDbSource } from '../../dist/connectors/mongodb.js';

const config = { connection_string: 'mongodb://localhost/app', checkpoint_interval: 1 };

function mockMongo(t, documents) {
  let closed = 0;
  const queries = [];
  t.mock.method(MongoClient.prototype, 'connect', async function () { return this; });
  t.mock.method(MongoClient.prototype, 'close', async () => { closed++; });
  t.mock.method(MongoClient.prototype, 'db', (database) => ({
    listCollections: () => ({ toArray: async () => [
      { name: 'items', type: 'collection' }, { name: 'view', type: 'view' }, { name: null },
    ] }),
    command: async () => ({ ok: 1 }),
    collection(name) {
      assert.equal(name, 'items');
      return {
        find(filter, options) {
          queries.push({ database, filter, options });
          return {
            async toArray() { return documents; },
            async *[Symbol.asyncIterator]() { yield* documents; },
            async close() {},
          };
        },
      };
    },
  }));
  return { queries, closed: () => closed };
}

test('MongoDB discovers BSON types and preserves their values in snapshots', async (t) => {
  const id = new ObjectId('0123456789abcdef01234567');
  const documents = [{
    _id: id, small: Long.fromNumber(42), large: Long.fromString('9007199254740993'),
    decimal: Decimal128.fromString('123.4500'), int: new Int32(7), double: new Double(1.5),
    infinity: new Double(Infinity), binary: new Binary(Buffer.from('abc')),
    date: new Date('2025-01-01T00:00:00Z'), regex: new BSONRegExp('abc', 'im'),
    symbol: new BSONSymbol('symbol'), code: new Code('return x', { x: 1 }),
    timestamp: new Timestamp({ t: 10, i: 2 }), nested: { values: [1, null, 2] },
  }, { _id: new ObjectId('0123456789abcdef01234568'), nested: { values: [] }, optional: true }];
  const db = mockMongo(t, documents);
  const source = new MongoDbSource();
  assert.deepEqual(await source.check(config), { status: 'SUCCEEDED' });
  const catalog = await source.discover(config);
  assert.equal(catalog.streams.length, 1);
  const stream = catalog.streams[0];
  assert.deepEqual(stream.source_defined_primary_key, [['_id']]);
  const properties = stream.json_schema.properties;
  assert.equal(properties._id.format, 'objectid');
  assert.equal(properties.large['x-mongodb-bson-type'], 'Long');
  assert.equal(properties.decimal['x-mongodb-bson-type'], 'Decimal128');
  assert.equal(properties.binary.contentEncoding, 'base64');
  assert.equal(properties.date.format, 'date-time');
  assert.deepEqual(properties.nested.properties.values.items.type, ['integer', 'null']);
  assert.deepEqual(properties.optional.type, ['boolean', 'null']);
  const records = [];
  for await (const message of source.read(config, { streams: [{
    stream, sync_mode: 'full_refresh', destination_sync_mode: 'append',
  }] })) if (message.type === 'RECORD') records.push(message.record.data);
  assert.deepEqual(records[0], {
    _id: id.toHexString(), small: 42, large: '9007199254740993', decimal: '123.4500',
    int: 7, double: 1.5, infinity: null, binary: 'YWJj', date: '2025-01-01T00:00:00.000Z',
    regex: '/abc/im', symbol: 'symbol', code: 'return x', timestamp: '42949672962',
    nested: { values: [1, null, 2] },
  });
  assert.equal(db.closed(), 3);
  assert.deepEqual(db.queries[0].options, { sort: { _id: 1 }, limit: 1000 });
});

test('MongoDB validates database and collection selection before reading', async (t) => {
  const db = mockMongo(t, [{ _id: 1 }]);
  const source = new MongoDbSource();
  for (const [changes, expected] of [
    [{ databases: ['app'], database: 'app' }, /either database or databases/u],
    [{ databases: [] }, /Set database or databases/u],
    [{ databases: ['app', 'app'] }, /duplicate/u],
    [{ collection_names: [1] }, /array of non-empty strings/u],
    [{ collection_names: ['missing'] }, /was not found/u],
    [{ collection_names: ['items', 'items'] }, /more than once/u],
    [{ databases: ['app', 'other'], collection_names: ['items'] }, /ambiguous/u],
    [{ sample_size: 0 }, /sample_size/u],
  ]) {
    const result = await source.check({ ...config, ...changes });
    assert.equal(result.status, 'FAILED');
    assert.match(result.message, expected);
  }
  await assert.rejects(source.discover({ ...config, databases: ['app', 'other'], collection_names: ['items'] }), /ambiguous/u);
  const selected = await source.discover({ ...config, databases: ['app', 'other'], collection_names: ['other.items'] });
  assert.deepEqual(selected.streams.map(stream => stream.namespace), ['other']);
  assert.equal(db.queries.at(-1).database, 'other');
});
