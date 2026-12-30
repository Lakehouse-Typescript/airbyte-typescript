import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import avro from 'avsc';
import { KafkaSource } from '../../dist/connectors/kafka.js';

const brokers = process.env.AIRBYTE_TEST_KAFKA_BROKERS;
const item = { type: 'record', name: 'Item', namespace: 'example',
  fields: [{ name: 'id', type: 'string' }] };
const order = { type: 'record', name: 'Order', namespace: 'example', fields: [
  { name: 'item', type: 'example.Item' },
  { name: 'payload', type: 'bytes' },
  { name: 'tags', type: { type: 'array', items: 'string' } },
] };

test('Kafka validates Schema Registry settings before connecting', async () => {
  const source = new KafkaSource();
  const config = { bootstrap_servers: '127.0.0.1:1', protocol: { security_protocol: 'PLAINTEXT' },
    subscription: { subscription_type: 'assign', topic_partitions: 'items:0' } };
  for (const [format, message] of [
    [{ deserialization_type: 'XML' }, /deserialization_type/u],
    [{ deserialization_type: 'AVRO', deserialization_strategy: 'unknown' }, /deserialization_strategy/u],
    [{ deserialization_type: 'AVRO' }, /schema_registry_url is required/u],
    [{ deserialization_type: 'AVRO', schema_registry_url: 'not a URL' }, /valid URL/u],
    [{ deserialization_type: 'AVRO', schema_registry_url: 'file:///registry' }, /HTTP or HTTPS/u],
    [{ deserialization_type: 'AVRO', schema_registry_url: 'https://user:pass@registry.invalid' }, /embedded credentials/u],
    [{ deserialization_type: 'AVRO', schema_registry_url: 'http://registry.invalid', schema_registry_password: 'secret' }, /must use HTTPS/u],
  ]) {
    await assert.rejects(source.read({ ...config, MessageFormat: format }, { streams: [] }).next(), message);
  }
});

test('Kafka resolves and caches Avro references and reports registry failures', {
  skip: !brokers, timeout: 120_000,
}, async () => {
  const { KafkaJS } = await import('@confluentinc/kafka-javascript');
  const client = new KafkaJS.Kafka({ 'bootstrap.servers': brokers });
  const admin = client.admin();
  const producer = client.producer();
  const topic = 'airbyte_avro_' + randomUUID().replaceAll('-', '');
  const registry = {};
  avro.Type.forSchema(item, { registry });
  const type = avro.Type.forSchema(order, { registry });
  const frame = (id, value) => {
    const prefix = Buffer.alloc(5);
    prefix.writeUInt32BE(id, 1);
    return Buffer.concat([prefix, type.toBuffer(value)]);
  };
  const values = [
    { item: { id: 'a' }, payload: Buffer.from('one'), tags: ['first'] },
    { item: { id: 'b' }, payload: Buffer.from('two'), tags: [] },
  ];
  const config = { bootstrap_servers: brokers, protocol: { security_protocol: 'PLAINTEXT' },
    subscription: { subscription_type: 'assign', topic_partitions: topic + ':0' },
    MessageFormat: { deserialization_type: 'AVRO', schema_registry_url: 'https://registry.invalid/',
      schema_registry_username: 'reader', schema_registry_password: 'secret' },
    auto_offset_reset: 'earliest', polling_time: 100, repeated_calls: 2, max_records_process: 2 };
  const catalog = { streams: [{ stream: { name: topic + ':0' }, sync_mode: 'incremental',
    destination_sync_mode: 'append' }] };
  const originalFetch = globalThis.fetch;
  const requests = [];
  const root = { schema: JSON.stringify(order), references: [
    { name: 'example.Item', subject: 'item/value', version: 1 },
    { name: 'example.Item', subject: 'item/value', version: 1 },
  ] };
  const json = (body, status = 200) => new Response(JSON.stringify(body), { status });
  let responseFor = (url) => url.endsWith('/schemas/ids/42') ? json(root)
    : json({ schema: JSON.stringify(item) });
  globalThis.fetch = async (url, options) => {
    requests.push({ url, headers: options.headers, redirect: options.redirect });
    return responseFor(url);
  };
  const read = async () => {
    const messages = [];
    for await (const message of new KafkaSource().read(config, catalog)) messages.push(message);
    return messages;
  };
  try {
    await admin.connect();
    await admin.createTopics({ topics: [{ topic, numPartitions: 1, replicationFactor: 1 }] });
    await producer.connect();
    await producer.send({ topic, messages: values.map((value) => ({ partition: 0, value: frame(42, value) })) });
    const messages = await read();
    assert.deepEqual(messages.filter((message) => message.type === 'RECORD').map((message) => message.record.data), [
      { item: { id: 'a' }, payload: 'b25l', tags: ['first'] },
      { item: { id: 'b' }, payload: 'dHdv', tags: [] },
    ]);
    assert.deepEqual(requests.map(({ url }) => url), [
      'https://registry.invalid/schemas/ids/42', 'https://registry.invalid/subjects/item%2Fvalue/versions/1',
    ]);
    assert.equal(requests[0].headers.get('authorization'), 'Basic ' + Buffer.from('reader:secret').toString('base64'));
    assert.equal(requests[0].redirect, 'error');
    for (const [reply, message] of [
      [() => new Response('missing', { status: 404 }), /HTTP 404/u],
      [() => new Response('busy', { status: 503 }), /HTTP 503/u],
      [() => new Response('{broken'), /invalid JSON/u],
      [() => new Response(Uint8Array.from([0xff])), /invalid UTF-8/u],
      [() => json({}), /invalid schema response/u],
      [() => json({ schema: '{}', references: {} }), /invalid reference list/u],
      [() => json({ schema: '{}', references: [{ name: 'x', subject: 'y', version: 0 }] }), /invalid reference/u],
      [() => json({ schema: '{broken' }), /invalid Avro schema JSON/u],
      [() => new Response('x', { headers: { 'content-length': String(16 * 1024 * 1024 + 1) } }), /exceeds 16 MiB/u],
      [() => { throw new Error('offline'); }, /request could not be completed/u],
    ]) {
      responseFor = reply;
      await assert.rejects(read(), message);
    }
    await producer.send({ topic, messages: [{ partition: 0, value: Buffer.from([1, 2, 3]) }] });
    config.max_records_process = 3;
    responseFor = (url) => url.endsWith('/schemas/ids/42') ? json(root) : json({ schema: JSON.stringify(item) });
    await assert.rejects(read(), /Confluent Schema Registry framing/u);
  } finally {
    globalThis.fetch = originalFetch;
    await producer.disconnect().catch(() => undefined);
    await admin.deleteTopics({ topics: [topic] }).catch(() => undefined);
    await admin.disconnect().catch(() => undefined);
  }
});
