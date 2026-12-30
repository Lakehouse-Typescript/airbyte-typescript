import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { KafkaSource, KafkaDestination } from '../../dist/connectors/kafka.js';
import { buildConnectionConfiguration } from '../../dist/control-plane/stream-config.js';

const brokers = process.env.AIRBYTE_TEST_KAFKA_BROKERS;
const saslBrokers = process.env.AIRBYTE_TEST_KAFKA_SASL_BROKERS;
const protocol = { security_protocol: 'PLAINTEXT' };
const checkpoint = (name, data) => ({ type: 'STREAM', stream: {
  stream_descriptor: { name }, stream_state: data,
} });
const sourceConfig = (topic, mode, bootstrap = brokers) => ({ bootstrap_servers: bootstrap, protocol,
  subscription: mode === 'assign' ? { subscription_type: 'assign', topic_partitions: `${topic}:0,${topic}:1` }
    : { subscription_type: 'subscribe', topic_pattern: topic + '$' },
  auto_offset_reset: 'earliest', polling_time: 200, repeated_calls: 20, max_poll_records: 2, max_records_process: 4 });

test('Kafka rejects invalid saved offsets before connecting', async () => {
  const source = new KafkaSource();
  for (const [mode, name, saved] of [
    ['assign', 'items:0', { offset: '9007199254740993' }],
    ['assign', 'items:0', { offset: 'bad' }],
    ['subscribe', 'items', { offsets: { 0: '9007199254740993' } }],
    ['subscribe', 'items', { offsets: { '01': '1' } }],
    ['subscribe', 'items', { offsets: { 0: null } }],
  ]) {
    const catalog = { streams: [{ stream: { name }, sync_mode: 'incremental', destination_sync_mode: 'append' }] };
    await assert.rejects(source.read(sourceConfig('items', mode, '127.0.0.1:1'), catalog,
      [checkpoint(name, saved)]).next(), /Kafka state/u);
  }
});

test('Kafka validates partition assignments and anchors every pattern alternative', async () => {
  const source = new KafkaSource();
  const emptyCatalog = { streams: [] };
  for (const topicPartitions of [',,', 'items:', 'items:0x1', 'items:2147483648', 'items:1,items:01']) {
    const config = { ...sourceConfig('items', 'assign', '127.0.0.1:1'),
      subscription: { subscription_type: 'assign', topic_partitions: topicPartitions } };
    await assert.rejects(source.read(config, emptyCatalog).next(), /partition/iu);
  }
  const config = { ...sourceConfig('items', 'subscribe', '127.0.0.1:1'),
    subscription: { subscription_type: 'subscribe', topic_pattern: 'foo|bar' } };
  const catalog = { streams: [{ stream: { name: 'xbar' }, sync_mode: 'incremental', destination_sync_mode: 'append' }] };
  await assert.rejects(source.read(config, catalog).next(), /does not match/u);
});

test('Kafka checkpoints an idle latest start and ignores broker offsets when auto-commit is off', {
  skip: !brokers, timeout: 120_000,
}, async () => {
  const { KafkaJS } = await import('@confluentinc/kafka-javascript');
  const client = new KafkaJS.Kafka({ 'bootstrap.servers': brokers });
  const admin = client.admin();
  const producer = client.producer();
  const topic = 'airbyte_offsets_' + randomUUID().replaceAll('-', '');
  const group = 'airbyte_group_' + randomUUID().replaceAll('-', '');
  const source = new KafkaSource();
  const config = { bootstrap_servers: brokers, protocol, group_id: group,
    subscription: { subscription_type: 'subscribe', topic_pattern: topic + '$' },
    auto_offset_reset: 'earliest', polling_time: 100, repeated_calls: 2, max_records_process: 2 };
  const catalogFor = (name) => ({ streams: [{ stream: { name }, sync_mode: 'incremental',
    destination_sync_mode: 'append' }] });
  try {
    await admin.connect();
    await admin.createTopics({ topics: [{ topic, numPartitions: 1, replicationFactor: 1 }] });
    await producer.connect();
    await producer.send({ topic, messages: [0, 1, 2].map((id) => ({ partition: 0, value: JSON.stringify({ id }) })) });
    for await (const _ of source.read({ ...config, enable_auto_commit: true }, catalogFor(topic))) {}
    const committed = await admin.fetchOffsets({ groupId: group, topics: [topic] });
    assert.equal(committed[0].partitions[0].offset, '2');

    for (const mode of ['assign', 'subscribe']) {
      const name = mode === 'assign' ? topic + ':0' : topic;
      const selected = { ...config, max_records_process: 10, subscription: mode === 'assign'
        ? { subscription_type: 'assign', topic_partitions: topic + ':0' } : config.subscription };
      const ids = [];
      for await (const message of source.read(selected, catalogFor(name))) {
        if (message.type === 'RECORD') ids.push(message.record.data.id);
      }
      assert.deepEqual(ids, [0, 1, 2]);
      await assert.rejects(async () => {
        for await (const _ of source.read({ ...selected, auto_offset_reset: 'none' }, catalogFor(name))) {}
      }, /needs saved state/u);
    }

    const latestRuns = [];
    for (const mode of ['assign', 'subscribe']) {
      const name = mode === 'assign' ? topic + ':0' : topic;
      const latest = { ...config, auto_offset_reset: 'latest', subscription: mode === 'assign'
        ? { subscription_type: 'assign', topic_partitions: topic + ':0' } : config.subscription };
      const states = [];
      for await (const message of source.read(latest, catalogFor(name))) {
        assert.equal(message.type, 'STATE');
        states.push(message.state);
      }
      assert.equal(states.length, 1);
      assert.equal(mode === 'assign' ? states[0].stream.stream_state.offset
        : states[0].stream.stream_state.offsets['0'], '3');
      latestRuns.push({ latest, name, states });
    }
    await producer.send({ topic, messages: [{ partition: 0, value: JSON.stringify({ id: 3 }) }] });
    for (const { latest, name, states } of latestRuns) {
      const resumed = [];
      for await (const message of source.read(latest, catalogFor(name), states)) {
        if (message.type === 'RECORD') resumed.push(message.record.data.id);
      }
      assert.deepEqual(resumed, [3]);
    }
    await admin.deleteTopicRecords({ topic, partitions: [{ partition: 0, offset: '2' }] });
    for (const mode of ['assign', 'subscribe']) {
      const name = mode === 'assign' ? topic + ':0' : topic;
      const selected = { ...config, subscription: mode === 'assign'
        ? { subscription_type: 'assign', topic_partitions: topic + ':0' } : config.subscription };
      const state = checkpoint(name, mode === 'assign' ? { offset: '1' } : { offsets: { 0: '1' } });
      await assert.rejects(async () => {
        for await (const _ of source.read(selected, catalogFor(name), [state])) {}
      }, /offset/iu);
    }
  } finally {
    await producer.disconnect().catch(() => undefined);
    await admin.deleteGroups([group]).catch(() => undefined);
    await admin.deleteTopics({ topics: [topic] }).catch(() => undefined);
    await admin.disconnect().catch(() => undefined);
  }
});

test('Kafka latest checkpoints preserve transactions that commit later', {
  skip: !brokers, timeout: 120_000,
}, async () => {
  const { KafkaJS } = await import('@confluentinc/kafka-javascript');
  const client = new KafkaJS.Kafka({ 'bootstrap.servers': brokers });
  const admin = client.admin();
  const topic = 'airbyte_tx_' + randomUUID().replaceAll('-', '');
  const producer = client.producer({ 'transactional.id': topic });
  const source = new KafkaSource();
  const config = { bootstrap_servers: brokers, protocol, auto_offset_reset: 'latest',
    subscription: { subscription_type: 'subscribe', topic_pattern: topic + '$' },
    polling_time: 100, repeated_calls: 2, request_timeout_ms: 15000 };
  const catalog = { streams: [{ stream: { name: topic }, sync_mode: 'incremental',
    destination_sync_mode: 'append' }] };
  try {
    await admin.connect();
    await admin.createTopics({ topics: [{ topic, numPartitions: 1, replicationFactor: 1 }] });
    await producer.connect();
    await producer.transaction();
    await producer.send({ topic, messages: [{ partition: 0, value: JSON.stringify({ id: 1 }) }] });
    const states = [];
    for await (const message of source.read(config, catalog)) {
      assert.equal(message.type, 'STATE');
      states.push(message.state);
    }
    assert.equal(states[0].stream.stream_state.offsets['0'], '0');
    await producer.commit();
    const records = [];
    for await (const message of source.read(config, catalog, states)) {
      if (message.type === 'RECORD') records.push(message.record.data.id);
    }
    assert.deepEqual(records, [1]);
  } finally {
    if (producer.isActive()) await producer.abort().catch(() => undefined);
    await producer.disconnect().catch(() => undefined);
    await admin.deleteTopics({ topics: [topic] }).catch(() => undefined);
    await admin.disconnect().catch(() => undefined);
  }
});

test('Kafka source resumes partition offsets and destination acknowledges written records', {
  skip: !brokers, timeout: 120_000,
}, async () => {
  const { KafkaJS } = await import('@confluentinc/kafka-javascript');
  const client = new KafkaJS.Kafka({ 'bootstrap.servers': brokers });
  const admin = client.admin();
  const producer = client.producer();
  const topic = 'airbyte_' + randomUUID().replaceAll('-', '');
  const output = topic + '_output';
  const tombstones = topic + '_tombstones';
  const empty = topic + '_empty';
  const groups = [];
  try {
    await admin.connect();
    await admin.createTopics({ topics: [topic, output, tombstones, empty].map((name) => ({ topic: name, numPartitions: 2, replicationFactor: 1 })) });
    await producer.connect();
    await producer.send({ topic, messages: [0, 1, 2, 3].map((id) => ({ partition: id % 2, value: JSON.stringify({ id }) })) });
    const source = new KafkaSource();
    for (const mode of ['assign', 'subscribe']) {
      const config = sourceConfig(topic, mode);
      assert.equal((await source.check(config)).status, 'SUCCEEDED');
      assert.equal((await source.check({ ...config, test_topic: topic })).status, 'SUCCEEDED');
      const discovered = await source.discover(config);
      assert.ok(discovered.streams.every((stream) => stream.source_defined_cursor && stream.is_resumable));
      const { catalog } = buildConnectionConfiguration({ streams: discovered.streams.map((stream) => ({ name: stream.name,
        syncMode: 'incremental_append' })) }, discovered, new KafkaDestination().spec());
      const first = [];
      const states = [];
      const limited = { ...config, max_records_process: 2 };
      for await (const message of source.read(limited, catalog)) {
        if (message.type === 'RECORD') first.push(message.record.data.id);
        if (message.type === 'STATE') states.push(message.state);
      }
      assert.equal(first.length, 2);
      const rest = [];
      for await (const message of source.read(config, catalog, states)) {
        if (message.type === 'RECORD') rest.push(message.record.data.id);
      }
      assert.deepEqual([...first, ...rest].sort(), [0, 1, 2, 3]);

      const emptyConfig = { ...sourceConfig(empty, mode), polling_time: 100, repeated_calls: 2, request_timeout_ms: 15000 };
      const emptyCatalog = await source.discover(emptyConfig);
      const emptyMessages = [];
      for await (const message of source.read(emptyConfig, { streams: emptyCatalog.streams.map((stream) => ({
        stream, sync_mode: 'incremental', destination_sync_mode: 'append',
      })) })) emptyMessages.push(message);
      assert.deepEqual(emptyMessages, []);

      const group = 'airbyte_test_' + randomUUID().replaceAll('-', '');
      groups.push(group);
      const committingConfig = { ...config, group_id: group, enable_auto_commit: true, max_records_process: 1 };
      for await (const _ of source.read(committingConfig, catalog)) {}
      const committed = await admin.fetchOffsets({ groupId: group, topics: [topic] });
      assert.ok(committed[0].partitions.some((partition) => Number(partition.offset) === 1));
    }

    const destination = new KafkaDestination();
    const state = checkpoint('items', { offset: 4 });
    async function* messages() {
      yield { type: 'RECORD', record: { stream: 'items', data: { id: 42 }, emitted_at: 1234 } };
      yield { type: 'STATE', state };
    }
    const catalog = { streams: [{ stream: { name: 'items', json_schema: { type: 'object' } },
      sync_mode: 'full_refresh', destination_sync_mode: 'append' }] };
    const acknowledgements = [];
    for await (const ack of destination.write({ bootstrap_servers: brokers, topic_pattern: output, protocol,
      acks: 'all' }, catalog, messages())) acknowledgements.push(ack);
    assert.deepEqual(acknowledgements, [state]);
    const config = sourceConfig(output, 'subscribe');
    const discovered = await source.discover(config);
    const records = [];
    for await (const message of source.read(config, { streams: [{ stream: discovered.streams[0],
      sync_mode: 'incremental', destination_sync_mode: 'append' }] })) {
      if (message.type === 'RECORD') records.push(message.record.data);
    }
    assert.equal(records.length, 1);
    assert.deepEqual(records[0]._airbyte_data, { id: 42 });
    assert.equal(records[0]._airbyte_emitted_at, 1234);

    await producer.send({ topic: tombstones, messages: [
      { partition: 0, value: null }, { partition: 0, value: JSON.stringify({ id: 99 }) },
    ] });
    for (const mode of ['assign', 'subscribe']) {
      const config = { ...sourceConfig(tombstones, mode), max_records_process: 1 };
      const discovered = await source.discover(config);
      const catalog = { streams: discovered.streams.map((stream) => ({ stream,
        sync_mode: 'incremental', destination_sync_mode: 'append' })) };
      const states = [];
      for await (const message of source.read(config, catalog)) {
        assert.notEqual(message.type, 'RECORD');
        if (message.type === 'STATE') states.push(message.state);
      }
      assert.equal(states.length, 1);
      const resumed = [];
      for await (const message of source.read(config, catalog, states)) {
        if (message.type === 'RECORD') resumed.push(message.record.data.id);
      }
      assert.deepEqual(resumed, [99]);
    }
  } finally {
    await producer.disconnect().catch(() => undefined);
    if (groups.length) await admin.deleteGroups(groups).catch(() => undefined);
    await admin.deleteTopics({ topics: [topic, output, tombstones, empty] }).catch(() => undefined);
    await admin.disconnect().catch(() => undefined);
  }
});

test('Kafka authenticates checks, discovery, reads, and writes with SASL PLAIN', {
  skip: !saslBrokers, timeout: 120_000,
}, async () => {
  const protocol = { security_protocol: 'SASL_PLAINTEXT', sasl_mechanism: 'PLAIN',
    sasl_jaas_config: 'org.apache.kafka.common.security.plain.PlainLoginModule required username="testuser" password="testpass";' };
  const topic = 'airbyte_sasl_' + randomUUID().replaceAll('-', '');
  const source = new KafkaSource();
  const destination = new KafkaDestination();
  const config = { bootstrap_servers: saslBrokers, protocol,
    subscription: { subscription_type: 'subscribe', topic_pattern: topic + '$' },
    auto_offset_reset: 'earliest', polling_time: 100, repeated_calls: 3 };
  const destinationConfig = { bootstrap_servers: saslBrokers, protocol, topic_pattern: topic, acks: 'all' };
  assert.equal((await source.check(config)).status, 'SUCCEEDED');
  assert.deepEqual((await source.discover(config)).streams, []);
  assert.equal((await destination.check(destinationConfig)).status, 'SUCCEEDED');
  const { KafkaJS } = await import('@confluentinc/kafka-javascript');
  const admin = new KafkaJS.Kafka({ 'bootstrap.servers': saslBrokers, 'security.protocol': 'sasl_plaintext',
    'sasl.mechanisms': 'PLAIN', 'sasl.username': 'testuser', 'sasl.password': 'testpass' }).admin();
  const catalog = { streams: [{ stream: { name: 'items', json_schema: { type: 'object' } },
    sync_mode: 'full_refresh', destination_sync_mode: 'append' }] };
  async function* messages() {
    yield { type: 'RECORD', record: { stream: 'items', data: { id: 1 }, emitted_at: 1 } };
    yield { type: 'STATE', state: checkpoint('items', { offset: 1 }) };
  }
  try {
    await admin.connect();
    await admin.createTopics({ topics: [{ topic, numPartitions: 1, replicationFactor: 1 }] });
    for await (const _ of destination.write(destinationConfig, catalog, messages())) {}
    assert.equal((await source.check({ ...config, test_topic: topic })).status, 'SUCCEEDED');
    for (const subscription of [config.subscription, { subscription_type: 'assign', topic_partitions: topic + ':0' }]) {
      const selected = { ...config, subscription, max_records_process: 1 };
      const discovered = await source.discover(selected);
      const records = [];
      for await (const message of source.read(selected, { streams: discovered.streams.map((stream) => ({
        stream, sync_mode: 'incremental', destination_sync_mode: 'append',
      })) })) if (message.type === 'RECORD') records.push(message.record.data._airbyte_data);
      assert.deepEqual(records, [{ id: 1 }]);
    }
  } finally {
    await admin.deleteTopics({ topics: [topic] }).catch(() => undefined);
    await admin.disconnect().catch(() => undefined);
  }
});
