import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { MongoClient, Timestamp } from 'mongodb';
import { MongoDbDestination } from '../../dist/connectors/mongodb.js';

const connectionString = process.env.AIRBYTE_TEST_MONGODB_URL;
const stream = (mode, name = 'items') => ({
  stream: { name, json_schema: { type: 'object', properties: {
    id: { type: 'string' }, value: { type: 'object', properties: { count: { type: 'integer' } } },
  } } },
  sync_mode: 'full_refresh', destination_sync_mode: mode,
});
const record = (id, value, name = 'items', emitted_at = 1234567) => ({
  type: 'RECORD', record: { stream: name, emitted_at, data: { id, value, ignored: 'extra' } },
});
const state = { type: 'STREAM', stream: { stream_descriptor: { name: 'items' }, stream_state: { offset: 2 } } };
const checkpoint = { type: 'STATE', state };

test('MongoDB destination appends, stages overwrites, and cleans up failed writes', {
  skip: !connectionString,
}, async () => {
  const database = 'airbyte_dest_' + randomUUID().replaceAll('-', '');
  const client = new MongoClient(connectionString);
  const destination = new MongoDbDestination();
  const config = { connection_string: connectionString, database, collection_prefix: 'prefix_', write_batch_size: 1 };
  const catalog = (mode) => ({ streams: [stream(mode)] });
  const collection = () => client.db(database).collection('prefix_items');
  async function write(mode, messages) {
    const states = [];
    for await (const item of destination.write(config, catalog(mode), messages)) states.push(item);
    return states;
  }
  try {
    await client.connect();
    assert.equal((await destination.check(config)).status, 'SUCCEEDED');
    assert.equal((await destination.check({})).status, 'FAILED');
    assert.deepEqual(await write('append', [record('old', { count: 1 }), checkpoint]), [state]);
    const old = await collection().findOne({});
    assert.deepEqual(old._airbyte_data, { id: 'old', value: { count: 1 }, ignored: 'extra' });
    assert.ok(old._airbyte_emitted_at instanceof Timestamp);
    assert.equal(old._airbyte_emitted_at.getHighBitsUnsigned(), 1234);
    assert.equal(old._airbyte_emitted_at.getLowBitsUnsigned(), 567);

    const failure = async function* () {
      yield record('partial', { count: 2 });
      yield checkpoint;
      throw new Error('source stopped');
    };
    await assert.rejects(write('overwrite', failure()), /source stopped/u);
    assert.deepEqual((await collection().find({}).toArray()).map((item) => item._airbyte_data.id), ['old']);
    assert.deepEqual((await client.db(database).listCollections().toArray()).map((item) => item.name), ['prefix_items']);
    assert.deepEqual(await write('overwrite', [record('new', { count: 3 }), checkpoint]), [state]);
    assert.deepEqual((await collection().find({}).toArray()).map((item) => item._airbyte_data.id), ['new']);

    await assert.rejects(write('append', [record('bad', {}, 'other')]), /unconfigured stream/u);
    await assert.rejects(write('append', [record('bad', {}, 'items', -1)]), /timestamp/u);
    await assert.rejects(write('append_dedup', []), /does not support/u);
    await assert.rejects(async () => {
      for await (const _ of destination.write(config, { streams: [stream('append'), stream('append')] }, [])) {}
    }, /Multiple streams/u);
    await destination.clear(config, catalog('overwrite'));
    assert.equal(await collection().countDocuments(), 0);
  } finally {
    try { await client.db(database).dropDatabase(); } finally { await client.close(); }
  }
});
