import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { MongoClient, ObjectId } from 'mongodb';
import { MongoDbSource } from '../../dist/connectors/mongodb.js';

const connectionString = process.env.AIRBYTE_TEST_MONGODB_URL;

async function fixture(run) {
  const database = 'airbyte_' + randomUUID().replaceAll('-', '');
  const client = new MongoClient(connectionString);
  try {
    await client.connect();
    const collection = client.db(database).collection('items');
    const config = { connection_string: connectionString, database, checkpoint_interval: 1,
      max_await_time_ms: 100, fetch_size: 2 };
    await collection.insertMany([
      { _id: 1, value: 'number' }, { _id: '$string', value: 'string' },
      { _id: new ObjectId(), value: 'object' }, { _id: new Date('2025-01-01Z'), value: 'date' },
    ]);
    const source = new MongoDbSource();
    const discovered = (await source.discover(config)).streams[0];
    assert.equal(discovered.is_resumable, true);
    const catalog = (mode) => ({ streams: [{ stream: discovered, sync_mode: mode, destination_sync_mode: 'append' }] });
    const read = async (mode, state, stopAtFirstSnapshot = false, stopAtCdc = false) => {
      const values = [];
      let checkpoint;
      for await (const message of source.read(config, catalog(mode), state ? [state] : undefined)) {
        if (message.type === 'RECORD') values.push(message.record.data);
        if (message.type === 'STATE') {
          checkpoint = message.state;
          if (stopAtFirstSnapshot && checkpoint.stream.stream_state.snapshot_cursor !== undefined) break;
          if (stopAtCdc && checkpoint.stream.stream_state.phase === 'cdc') break;
        }
      }
      return { values, checkpoint };
    };
    await run({ collection, read });
  } finally {
    try { await client.db(database).dropDatabase(); } finally { await client.close(); }
  }
}

test('MongoDB full refresh resumes across BSON id types and keeps its final checkpoint', {
  skip: !connectionString,
}, async () => fixture(async ({ read }) => {
  const first = await read('full_refresh', undefined, true);
  assert.deepEqual(first.values.map((row) => row.value), ['number']);
  const second = await read('full_refresh', first.checkpoint, true);
  assert.deepEqual(second.values.map((row) => row.value), ['string']);
  const third = await read('full_refresh', second.checkpoint, true);
  assert.deepEqual(third.values.map((row) => row.value), ['object']);
  const resumed = await read('full_refresh', first.checkpoint);
  assert.deepEqual(resumed.values.map((row) => row.value), ['string', 'object', 'date']);
  assert.deepEqual((await read('full_refresh', third.checkpoint)).values.map((row) => row.value), ['date']);
  assert.deepEqual((await read('full_refresh', resumed.checkpoint)).values, []);
}));

test('MongoDB incremental snapshots resume and continue with change streams', {
  skip: !connectionString,
}, async () => fixture(async ({ collection, read }) => {
  const first = await read('incremental', undefined, true);
  const snapshot = await read('incremental', first.checkpoint, false, true);
  assert.deepEqual(snapshot.values.map((row) => row.value), ['string', 'object', 'date']);
  // Change streams can replay writes overlapping the initial snapshot.
  const resumed = await read('incremental', snapshot.checkpoint);
  await collection.insertOne({ _id: 2, value: 'inserted' });
  const inserted = await read('incremental', resumed.checkpoint);
  assert.deepEqual(inserted.values.map((row) => row.value), ['inserted']);
  await collection.updateOne({ _id: 2 }, { $set: { value: 'updated' } });
  const updated = await read('incremental', inserted.checkpoint);
  assert.deepEqual(updated.values.map((row) => row.value), ['updated']);
  await collection.deleteOne({ _id: 2 });
  const changes = await read('incremental', updated.checkpoint);
  assert.deepEqual(changes.values.map((row) => row.value ?? 'deleted'), ['deleted']);
  assert.ok(changes.values[0]._ab_cdc_deleted_at);
  assert.deepEqual((await read('incremental', changes.checkpoint)).values, []);
}));
