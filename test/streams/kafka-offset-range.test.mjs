import assert from 'node:assert/strict';
import { registerHooks } from 'node:module';
import test from 'node:test';
import { KafkaSource } from '../../dist/connectors/kafka.js';

let requests = 0;
let disconnects = 0;

export const KafkaJS = {
  IsolationLevel: { READ_COMMITTED: 1 },
  Kafka: class {
    admin() {
      return {
        async connect() {},
        async disconnect() { disconnects++; },
        async fetchTopicOffsets(topic, options) {
          assert.equal(topic, 'tickets');
          assert.equal(options.isolationLevel, 1);
          requests++;
          return [{ partition: 0, low: '2', high: '4' }, { partition: 1, low: '10', high: '10' }];
        },
      };
    }
  },
};

export const RdKafka = {
  CODES: { ERRORS: {} },
  KafkaConsumer: class {
    on() {}
    setDefaultConsumeTimeout() {}
    connect(_, done) { done(); }
    disconnect(done) { done(); }
    assign(partitions) {
      assert.deepEqual(partitions, [
        { topic: 'tickets', partition: 0, offset: 2 },
        { topic: 'tickets', partition: 1, offset: 10 },
      ]);
    }
    consume(_, done) {
      done(null, [{ topic: 'tickets', partition: 0, offset: 2, value: Buffer.from('{"id":3}') }]);
    }
  },
};

test('saved Kafka offsets must fall within the retained range before any partition starts', async (t) => {
  const hooks = registerHooks({
    resolve(name, context, next) {
      return name === '@confluentinc/kafka-javascript' ? { shortCircuit: true, url: import.meta.url } : next(name, context);
    },
  });
  t.after(() => hooks.deregister());
  const read = (offsets, manual, reset = 'earliest') => {
    const names = manual ? Object.keys(offsets).map((p) => 'tickets:' + p) : ['tickets'];
    const config = { bootstrap_servers: 'example.invalid:9092', protocol: { security_protocol: 'PLAINTEXT' },
      subscription: manual ? { subscription_type: 'assign', topic_partitions: names.join(',') }
        : { subscription_type: 'subscribe', topic_pattern: 'tickets' },
      auto_offset_reset: reset, max_records_process: 1 };
    const catalog = { streams: names.map((name) => ({
      stream: { name }, sync_mode: 'incremental', destination_sync_mode: 'append',
    })) };
    const state = names.map((name) => ({ type: 'STREAM', stream: {
      stream_descriptor: { name }, stream_state: manual ? { offset: offsets[name.split(':')[1]] } : { offsets },
    } }));
    return new KafkaSource().read(config, catalog, state);
  };
  for (const manual of [true, false]) {
    await assert.rejects(read({ 0: '1' }, manual).next(), /offset 1 for tickets:0.*\[2, 4\]/u);
    await assert.rejects(read({ 0: '4', 1: '11' }, manual, 'latest').next(), /offset 11 for tickets:1/u);
    await assert.rejects(read({ 3: '0' }, manual).next(), /missing partition/u);
  }
  const messages = [];
  for await (const message of read({ 0: '2', 1: '10' }, true)) messages.push(message);
  assert.deepEqual(messages[0].record.data, { id: 3 });
  assert.equal(messages.at(-1).state.stream.stream_state.offset, '3');
  assert.equal(requests, 7);
  assert.equal(disconnects, 7);
});
