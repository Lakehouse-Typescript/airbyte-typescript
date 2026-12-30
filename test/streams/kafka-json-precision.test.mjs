import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { parseKafkaJsonRecord } from '../../dist/connectors/kafka-json.js';
import { KafkaSource } from '../../dist/connectors/kafka.js';

test('Kafka JSON records preserve numbers and UTF-8', () => {
  for (const number of ['9007199254740993', '-9007199254740993', '1.0000000000000001', '1e400', '1e-400']) {
    assert.throws(() => parseKafkaJsonRecord(Buffer.from(`{"nested":[{"id":${number}}]}`)), /number.*precision/iu);
  }
  assert.throws(() => parseKafkaJsonRecord(Buffer.from([0x7b, 0x22, 0x78, 0x22, 0x3a, 0x22, 0xff, 0x22, 0x7d])), /UTF-8/u);
  assert.throws(() => parseKafkaJsonRecord(Buffer.from('[]')), /JSON object/u);
  assert.throws(() => parseKafkaJsonRecord(Buffer.from('{broken')), /could not be decoded/u);
  assert.deepEqual(parseKafkaJsonRecord(Buffer.from('{"id":"9007199254740993","amount":1.2300,"label":"Grüße"}')),
    { id: '9007199254740993', amount: 1.23, label: 'Grüße' });
});

const brokers = process.env.AIRBYTE_TEST_KAFKA_BROKERS;
test('Kafka checkpoints stop before a lossy JSON message', { skip: !brokers, timeout: 120_000 }, async () => {
  const { KafkaJS } = await import('@confluentinc/kafka-javascript');
  const client = new KafkaJS.Kafka({ 'bootstrap.servers': brokers });
  const admin = client.admin();
  const producer = client.producer();
  const topic = 'airbyte_precision_' + randomUUID().replaceAll('-', '');
  const source = new KafkaSource();
  const config = { bootstrap_servers: brokers, protocol: { security_protocol: 'PLAINTEXT' },
    subscription: { subscription_type: 'subscribe', topic_pattern: topic + '$' },
    auto_offset_reset: 'earliest', polling_time: 100, repeated_calls: 2, max_poll_records: 1, max_records_process: 10 };
  try {
    await admin.connect();
    await admin.createTopics({ topics: [{ topic, numPartitions: 1, replicationFactor: 1 }] });
    await producer.connect();
    await producer.send({ topic, messages: [
      { partition: 0, value: '{"id":1}' },
      { partition: 0, value: '{"id":9007199254740993}' },
      { partition: 0, value: '{"id":3}' },
    ] });
    for (const manual of [false, true]) {
      const name = manual ? topic + ':0' : topic;
      const settings = manual ? { ...config, subscription: { subscription_type: 'assign', topic_partitions: topic + ':0' } } : config;
      const messages = [];
      await assert.rejects(async () => {
        for await (const message of source.read(settings, { streams: [{
          stream: { name }, sync_mode: 'incremental', destination_sync_mode: 'append',
        }] })) messages.push(message);
      }, /number.*precision/iu);
      assert.deepEqual(messages.filter((message) => message.type === 'RECORD').map((message) => message.record.data.id), [1]);
      const states = messages.filter((message) => message.type === 'STATE');
      assert.equal(states.length, 1);
      const state = states[0].state.stream.stream_state;
      assert.equal(manual ? state.offset : state.offsets['0'], '1');
    }
  } finally {
    await producer.disconnect().catch(() => undefined);
    await admin.deleteTopics({ topics: [topic] }).catch(() => undefined);
    await admin.disconnect().catch(() => undefined);
  }
});
