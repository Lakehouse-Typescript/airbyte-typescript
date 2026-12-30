import assert from 'node:assert/strict';
import test from 'node:test';
import { GooglePubSubDestination } from '../../dist/connectors/google-pubsub-destination.js';

const config = { project_id: 'project', topic_id: 'topic',
  credentials_json: JSON.stringify({ type: 'service_account', client_email: 'example@project.test', private_key: 'fixture' }),
  ordering_enabled: true, batching_enabled: true, batching_delay_threshold: 5,
  batching_element_count_threshold: 2, batching_request_bytes_threshold: 1024 };
const stream = (name, namespace) => ({ stream: { name, ...(namespace ? { namespace } : {}),
  json_schema: { type: 'object', properties: { id: { type: 'integer' } } } },
sync_mode: 'full_refresh', destination_sync_mode: 'append' });
const record = (id, namespace) => ({ type: 'RECORD', record: { stream: 'items',
  ...(namespace ? { namespace } : {}), emitted_at: 123, data: { id } } });
const checkpoint = { type: 'STATE', state: { type: 'STREAM',
  stream: { stream_descriptor: { name: 'items' }, stream_state: { cursor: 2 } } } };

function fixture({ exists = true, failure } = {}) {
  const calls = [], messages = [], pending = [];
  const destination = new GooglePubSubDestination({ clientFactory: (options) => {
    calls.push(['client', options]);
    return {
      topic(name, options) {
        calls.push(['topic', name, options]);
        return {
          async exists() { return [exists]; },
          publishMessage(message) {
            messages.push(message);
            return new Promise((resolve, reject) => pending.push({ resolve, reject }));
          },
          async flush() {
            calls.push(['flush', pending.length]);
            for (const entry of pending.splice(0)) {
              if (failure) entry.reject(new Error('publish failed'));
              else entry.resolve('message-id');
            }
          },
        };
      },
      async close() { calls.push(['close']); },
    };
  } });
  return { destination, calls, messages };
}
async function write(destination, settings, catalog, input, callback) {
  const states = [];
  for await (const state of destination.write(settings, catalog, input, callback)) states.push(state);
  return states;
}

test('Pub/Sub batches ordered records and flushes before acknowledging state', async () => {
  const { destination, calls, messages } = fixture();
  const forwarded = [];
  assert.deepEqual(await destination.check(config), { status: 'SUCCEEDED' });
  assert.deepEqual(await write(destination, config, { streams: [stream('items', 'sales')] },
    [record(1, 'sales'), record(2, 'sales'), record(3, 'sales'), checkpoint, { type: 'LOG', log: { message: 'done' } }],
    (message) => forwarded.push(message.type)), [checkpoint.state]);
  assert.deepEqual(forwarded, ['STATE', 'LOG']);
  assert.deepEqual(calls.filter(([name]) => name === 'flush').map(([, count]) => count), [2, 1, 0]);
  assert.deepEqual(calls.find(([name]) => name === 'topic')[2], {
    messageOrdering: true, batching: { maxMilliseconds: 5, maxMessages: 2, maxBytes: 1024 },
  });
  assert.equal(calls.filter(([name]) => name === 'close').length, 2);
  assert.deepEqual(messages[0].attributes, { _stream: 'items', _namespace: 'sales' });
  assert.equal(messages[0].orderingKey, 'items');
  const envelope = JSON.parse(messages[0].data.toString());
  assert.match(envelope._airbyte_ab_id, /^[0-9a-f-]{36}$/u);
  assert.equal(envelope._airbyte_emitted_at, 123);
  assert.deepEqual(JSON.parse(envelope._airbyte_data), { id: 1 });
});

test('Pub/Sub validates configuration and does not acknowledge failed publishes', async () => {
  const { destination, calls } = fixture({ exists: false, failure: true });
  assert.equal((await destination.check(config)).status, 'FAILED');
  assert.match((await destination.check({ ...config, credentials_json: '{' })).message, /valid JSON/u);
  assert.match((await destination.check({ ...config, credentials_json: '{}' })).message, /service-account/u);
  assert.match((await destination.check({ ...config, ordering_enabled: 'yes' })).message, /boolean/u);
  assert.match((await destination.check({ ...config, batching_delay_threshold: 0 })).message, /positive integer/u);
  const catalog = { streams: [stream('items')] };
  const acknowledged = [];
  await assert.rejects(write(destination, { ...config, batching_enabled: false }, catalog,
    [record(1), checkpoint], (message) => acknowledged.push(message)), /write could not complete/u);
  assert.deepEqual(acknowledged, []);
  await assert.rejects(write(destination, config, { streams: [{ ...stream('items'), destination_sync_mode: 'overwrite' }] }, []),
    /supports append/u);
  await assert.rejects(write(destination, config, catalog, [record(1, 'wrong')]), /unconfigured stream/u);
  const controller = new AbortController();
  controller.abort(new Error('cancelled'));
  await assert.rejects(async () => {
    for await (const _ of destination.write(config, catalog, [], undefined, controller.signal)) {}
  }, /cancelled/u);
  assert.equal(calls.at(-1)[0], 'close');
});
