import { snapshotDestinationMessage } from '../protocol/message-snapshot.js';
import { randomUUID } from 'node:crypto';
import avro from 'avsc';
import type { KafkaJS as KafkaClientTypes, RdKafka as NativeKafkaTypes } from '@confluentinc/kafka-javascript';
import { ConfigurationError, SyncError } from '../core/errors.js';
import { connectorDriverError } from '../runtime/drivers.js';
import { setJsonProperty } from '../core/json-value.js';
import { ConnectorStateManager } from '../core/state-manager.js';
import { stateEnvelope } from '../protocol/messages.js';
import { projectAirbyteRecordData } from '../protocol/record-schema.js';
import { AIRBYTE_PROTOCOL_VERSION } from '../protocol/types.js';
import { assertSecureApiUrl } from './secure-api-url.js';
import { parseKafkaJsonRecord } from './kafka-json.js';
import { compileAvroReader } from './avro-reader.js';
import type {
  AirbyteCatalog,
  AirbyteConnectionStatus,
  AirbyteDestination,
  AirbyteMessage,
  AirbyteSource,
  AirbyteStateMessage,
  AirbyteStream,
  ConfiguredAirbyteCatalog,
  ConnectorSpecification,
  JsonObject,
  JsonValue,
} from '../protocol/types.js';

const maxSchemaRegistryResponseBytes = 16 * 1024 * 1024;
const maxSchemaRegistryGraphResponseBytes = 64 * 1024 * 1024;
const maxSchemaRegistryReferenceCount = 512;
const maxSchemaRegistryReferenceDepth = 64;

function loadKafkaDriver() {
  return import('@confluentinc/kafka-javascript').catch(connectorDriverError('kafka'));
}

interface KafkaProtocolConfiguration {
  securityProtocol: 'PLAINTEXT' | 'SASL_PLAINTEXT' | 'SASL_SSL';
  saslMechanism?: string;
  saslJaasConfig?: string;
  oauthTokenEndpointUrl?: string;
  allowInsecureHttp?: boolean;
}

interface KafkaSourceConfiguration {
  bootstrapServers: string;
  clientId: string;
  groupId?: string;
  subscription:
    | { type: 'assign'; partitions: Array<{ topic: string; partition: number }> }
    | { type: 'subscribe'; pattern: RegExp };
  protocol: KafkaProtocolConfiguration;
  messageFormat: 'JSON' | 'AVRO';
  avroSubjectStrategy: 'TopicNameStrategy' | 'RecordNameStrategy' | 'TopicRecordNameStrategy';
  schemaRegistryUrl?: string;
  schemaRegistryUsername?: string;
  schemaRegistryPassword?: string;
  testTopic?: string;
  maxPollRecords: number;
  pollingTimeMs: number;
  enableAutoCommit: boolean;
  autoCommitIntervalMs: number;
  clientDnsLookup: 'use_all_dns_ips' | 'resolve_canonical_bootstrap_servers_only';
  retryBackoffMs: number;
  requestTimeoutMs: number;
  receiveBufferBytes: number;
  autoOffsetReset: 'latest' | 'earliest' | 'none';
  repeatedCalls: number;
  maxRecordsProcess: number;
}

interface KafkaDestinationConfiguration {
  bootstrapServers: string;
  clientId: string;
  topicPattern: string;
  protocol: KafkaProtocolConfiguration;
  testTopic?: string;
  syncProducer: boolean;
  acks: '0' | '1' | 'all';
  enableIdempotence: boolean;
  compressionType: 'none' | 'gzip' | 'snappy' | 'lz4' | 'zstd';
  batchSize: number;
  lingerMs: number;
  maxInFlightRequests: number;
  clientDnsLookup: 'use_all_dns_ips' | 'resolve_canonical_bootstrap_servers_only';
  bufferMemory: number;
  maxRequestSize: number;
  retries: number;
  socketConnectionSetupTimeoutMs: number;
  socketConnectionSetupTimeoutMaxMs: number;
  maxBlockMs: number;
  requestTimeoutMs: number;
  deliveryTimeoutMs: number;
  sendBufferBytes: number;
  receiveBufferBytes: number;
}

const sourceProtocolSpecification = kafkaProtocolSpecification(true);
const destinationProtocolSpecification = kafkaProtocolSpecification(false);

const sourceSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  supportsIncremental: true,
  supported_source_sync_modes: ['append'],
  connectionSpecification: {
    type: 'object',
    required: ['bootstrap_servers', 'subscription', 'protocol'],
    additionalProperties: true,
    properties: {
      bootstrap_servers: {
        type: 'string',
        minLength: 1,
        examples: ['kafka-broker1:9092,kafka-broker2:9092'],
        description: 'Comma-separated Kafka broker addresses used to discover the cluster.',
      },
      MessageFormat: {
        type: 'object',
        title: 'Message format',
        oneOf: [
          {
            title: 'JSON',
            required: ['deserialization_type'],
            properties: { deserialization_type: { type: 'string', const: 'JSON' } },
          },
          {
            title: 'AVRO',
            required: ['deserialization_type', 'schema_registry_url'],
            properties: {
              deserialization_type: { type: 'string', const: 'AVRO' },
              deserialization_strategy: {
                type: 'string',
                enum: ['TopicNameStrategy', 'RecordNameStrategy', 'TopicRecordNameStrategy'],
                default: 'TopicNameStrategy',
              },
              schema_registry_url: {
                type: 'string',
                minLength: 1,
                examples: ['http://localhost:8081'],
                description: 'Use HTTPS when Schema Registry credentials are configured.',
              },
              schema_registry_username: { type: 'string', default: '' },
              schema_registry_password: { type: 'string', default: '', airbyte_secret: true },
            },
          },
        ],
      },
      subscription: {
        type: 'object',
        title: 'Subscription method',
        oneOf: [
          {
            title: 'Manually assign partitions',
            required: ['subscription_type', 'topic_partitions'],
            properties: {
              subscription_type: { type: 'string', const: 'assign' },
              topic_partitions: { type: 'string', examples: ['orders:0, orders:1'] },
            },
          },
          {
            title: 'Subscribe by topic pattern',
            required: ['subscription_type', 'topic_pattern'],
            properties: {
              subscription_type: { type: 'string', const: 'subscribe' },
              topic_pattern: { type: 'string', minLength: 1, examples: ['orders-.*'] },
            },
          },
        ],
      },
      test_topic: { type: 'string', description: 'Optional topic used to validate consumer access.' },
      group_id: { type: 'string', description: 'Kafka consumer group ID.' },
      max_poll_records: { type: 'integer', minimum: 1, default: 500 },
      polling_time: { type: 'integer', minimum: 1, default: 100 },
      protocol: sourceProtocolSpecification,
      client_id: { type: 'string', default: 'airbyte-consumer' },
      enable_auto_commit: { type: 'boolean', default: false },
      auto_commit_interval_ms: { type: 'integer', minimum: 1, default: 5000 },
      client_dns_lookup: {
        type: 'string',
        enum: ['default', 'use_all_dns_ips', 'resolve_canonical_bootstrap_servers_only'],
        default: 'use_all_dns_ips',
      },
      retry_backoff_ms: { type: 'integer', minimum: 0, default: 100 },
      request_timeout_ms: { type: 'integer', minimum: 1, default: 30000 },
      receive_buffer_bytes: { type: 'integer', minimum: -1, default: 32768 },
      auto_offset_reset: { type: 'string', enum: ['latest', 'earliest', 'none'], default: 'latest' },
      repeated_calls: { type: 'integer', minimum: 1, default: 3 },
      max_records_process: { type: 'integer', minimum: 1, default: 100000,
        description: 'Maximum Kafka messages to process per sync, including tombstones.' },
    },
  },
};

const destinationSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  supportsIncremental: true,
  supportsNormalization: false,
  supportsDBT: false,
  supported_destination_sync_modes: ['append'],
  connectionSpecification: {
    type: 'object',
    required: [
      'bootstrap_servers',
      'topic_pattern',
      'protocol',
      'acks',
      'enable_idempotence',
      'compression_type',
      'batch_size',
      'linger_ms',
      'max_in_flight_requests_per_connection',
      'client_dns_lookup',
      'buffer_memory',
      'max_request_size',
      'retries',
      'socket_connection_setup_timeout_ms',
      'socket_connection_setup_timeout_max_ms',
      'max_block_ms',
      'request_timeout_ms',
      'delivery_timeout_ms',
      'send_buffer_bytes',
      'receive_buffer_bytes',
    ],
    additionalProperties: true,
    properties: {
      bootstrap_servers: { type: 'string', minLength: 1, examples: ['kafka-broker1:9092,kafka-broker2:9092'] },
      topic_pattern: {
        type: 'string',
        minLength: 1,
        examples: ['sample.topic', '{namespace}.{stream}.sample'],
        description: 'Kafka topic name or pattern using {namespace} and {stream}.',
      },
      test_topic: { type: 'string', description: 'Optional topic used to validate producer access.' },
      sync_producer: { type: 'boolean', default: false },
      protocol: destinationProtocolSpecification,
      client_id: { type: 'string', default: 'airbyte-producer' },
      acks: { type: 'string', enum: ['0', '1', 'all'], default: '1' },
      enable_idempotence: { type: 'boolean', default: false },
      compression_type: { type: 'string', enum: ['none', 'gzip', 'snappy', 'lz4', 'zstd'], default: 'none' },
      batch_size: { type: 'integer', minimum: 0, default: 16384 },
      linger_ms: { type: 'integer', minimum: 0, default: 0 },
      max_in_flight_requests_per_connection: { type: 'integer', minimum: 1, default: 5 },
      client_dns_lookup: {
        type: 'string',
        enum: ['default', 'use_all_dns_ips', 'resolve_canonical_bootstrap_servers_only'],
        default: 'use_all_dns_ips',
      },
      buffer_memory: { type: 'integer', minimum: 1, default: 33554432 },
      max_request_size: { type: 'integer', minimum: 1, default: 1048576 },
      retries: { type: 'integer', minimum: 0, default: 2147483647 },
      socket_connection_setup_timeout_ms: { type: 'integer', minimum: 1, default: 10000 },
      socket_connection_setup_timeout_max_ms: { type: 'integer', minimum: 1, default: 30000 },
      max_block_ms: { type: 'integer', minimum: 1, default: 60000 },
      request_timeout_ms: { type: 'integer', minimum: 1, default: 30000 },
      delivery_timeout_ms: { type: 'integer', minimum: 1, default: 120000 },
      send_buffer_bytes: { type: 'integer', minimum: -1, default: 131072 },
      receive_buffer_bytes: { type: 'integer', minimum: -1, default: 32768 },
    },
  },
};

export class KafkaSource implements AirbyteSource {
  spec(): ConnectorSpecification {
    return sourceSpecification;
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    throwIfAborted(signal);
    let admin: KafkaClientTypes.Admin | undefined;
    try {
      const settings = parseKafkaSourceConfiguration(config);
      const { KafkaJS } = await loadKafkaDriver();
      const client = new KafkaJS.Kafka(kafkaGlobalConfiguration(settings, settings.clientId));
      admin = client.admin();
      await admin.connect();
      if (settings.testTopic === undefined) {
        await admin.listTopics({ timeout: settings.requestTimeoutMs });
      } else {
        const metadata = await admin.fetchTopicMetadata({ topics: [settings.testTopic], timeout: settings.requestTimeoutMs });
        if (!metadata.some((topic) => topic.name === settings.testTopic && topic.partitions.length > 0)) {
          throw new ConfigurationError(`Kafka test topic ${settings.testTopic} was not found`);
        }
      }
      return { status: 'SUCCEEDED' };
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      return {
        status: 'FAILED',
        message: error instanceof ConfigurationError ? error.message : 'Kafka source connection could not be established',
      };
    } finally {
      await admin?.disconnect().catch(() => undefined);
    }
  }

  async discover(config: JsonObject, signal?: AbortSignal): Promise<AirbyteCatalog> {
    throwIfAborted(signal);
    const settings = parseKafkaSourceConfiguration(config);
    const { KafkaJS } = await loadKafkaDriver();
    const admin = new KafkaJS.Kafka(kafkaGlobalConfiguration(settings, settings.clientId)).admin();
    await admin.connect();
    try {
      const subscription = settings.subscription;
      const assignedTopics = subscription.type === 'assign'
        ? new Set(subscription.partitions.map(({ topic }) => topic))
        : undefined;
      const topicNames = (await admin.listTopics({ timeout: settings.requestTimeoutMs })).filter((name) =>
        !name.startsWith('__') && (subscription.type === 'subscribe'
          ? subscription.pattern.test(name)
          : assignedTopics?.has(name) === true));
      const metadata = topicNames.length === 0
        ? []
        : await admin.fetchTopicMetadata({ topics: topicNames, timeout: settings.requestTimeoutMs });
      const topics = new Map(metadata
        .filter((topic) => !topic.name.startsWith('__'))
        .map((topic) => [topic.name, topic.partitions.map((partition) => partition.partitionId)]));
      const streams = settings.subscription.type === 'assign'
        ? settings.subscription.partitions
          .filter(({ topic, partition }) => topics.get(topic)?.includes(partition) === true)
          .map(({ topic, partition }) => makeKafkaStream(`${topic}:${partition}`))
        : [...topics.entries()]
          .filter(([topic]) => settings.subscription.type === 'subscribe' && settings.subscription.pattern.test(topic))
          .map(([topic]) => makeKafkaStream(topic));
      return { streams };
    } finally {
      await admin.disconnect();
    }
  }

  async *read(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    state?: AirbyteStateMessage[],
    signal?: AbortSignal,
  ): AsyncGenerator<AirbyteMessage> {
    throwIfAborted(signal);
    const settings = parseKafkaSourceConfiguration(config);
    const stateManager = new ConnectorStateManager(state ?? []);
    const selected = configuredKafkaStreams(catalog, settings.subscription);
    if (selected.length === 0) return;

    if (settings.subscription.type === 'assign') {
      yield* readKafkaPartitions(settings, selected, stateManager, [], signal);
      return;
    }

    const resumeOffsets = selected.flatMap((stream) => {
      const saved = stateManager.getStreamState(stream.name, stream.namespace);
      if (saved.offset !== undefined) {
        throw new ConfigurationError(`Kafka state for ${stream.name} contains an assigned partition offset`);
      }
      if (saved.offsets !== undefined && !isObject(saved.offsets)) {
        throw new ConfigurationError(`Kafka state offsets for ${stream.name} must be an object`);
      }
      return Object.entries(asObject(saved.offsets)).map(([partitionText, value]) => {
        const partition = Number(partitionText);
        if (!/^\d+$/u.test(partitionText) || String(partition) !== partitionText
          || !Number.isSafeInteger(partition) || partition > 0x7fff_ffff) {
          throw new ConfigurationError(`Kafka state for ${stream.name} contains an invalid partition`);
        }
        return { topic: stream.topic, partition, offset: kafkaResumeOffset(value, stream.name) };
      });
    });

    yield* readKafkaPartitions(settings, selected, stateManager, resumeOffsets, signal);
  }
}

async function* readKafkaPartitions(
  settings: KafkaSourceConfiguration,
  selected: KafkaConfiguredStream[],
  stateManager: ConnectorStateManager,
  resumeOffsets: Array<{ topic: string; partition: number; offset: string }>,
  signal?: AbortSignal,
): AsyncGenerator<AirbyteMessage> {
  const manual = settings.subscription.type === 'assign';
  const latestOffsets = new Map<string, string>();
  const offsets = new Map(resumeOffsets.map(({ topic, partition, offset }) =>
    [kafkaPartitionKey(topic, partition), Number(offset)]));
  if (manual) {
    for (const stream of selected) {
      const offset = initialAssignedOffset(stream, stateManager, settings);
      if (offset >= 0) offsets.set(kafkaPartitionKey(stream.topic, stream.manualPartition!), offset);
    }
  }
  const { RdKafka } = await loadKafkaDriver();
  const startLatest = settings.autoOffsetReset === 'latest'
    && (!settings.enableAutoCommit || manual || settings.groupId === undefined);
  if (startLatest || offsets.size) {
    const initialOffsets = await kafkaStartingOffsets(settings, selected, offsets, startLatest, signal);
    for (const { stream, partition, offset } of initialOffsets) {
      offsets.set(kafkaPartitionKey(stream.topic, partition), Number(offset));
      advanceKafkaStreamState(stateManager, stream, partition, offset);
      latestOffsets.set(stream.key, offset);
    }
  }
  const assignments = manual ? selected.map((stream) => ({
    topic: stream.topic,
    partition: stream.manualPartition as number,
    offset: initialAssignedOffset(stream, stateManager, settings),
  })) : [];
  const pendingManualCommits = new Map<string, NativeKafkaTypes.TopicPartitionOffset>();
  const assigned = new Set<string>();
  const caughtUp = new Set<string>();
  const selectedByTopic = new Map(selected.map((stream) => [stream.topic, stream]));
  const selectedByPartition = new Map(manual ? selected.map((stream) =>
    [kafkaPartitionKey(stream.topic, stream.manualPartition as number), stream]) : []);
  const decodeCache = new Map<number, Promise<avro.Type>>();
  let lastProgressAt = Date.now();
  let readingError: unknown;
  const consumer = new RdKafka.KafkaConsumer({
    ...kafkaNativeGlobalConfiguration(settings, settings.clientId),
    'group.id': settings.groupId ?? `airbyte-ts-${randomUUID()}`,
    'auto.offset.reset': !settings.enableAutoCommit || settings.autoOffsetReset === 'none'
      ? 'error' : settings.autoOffsetReset,
    'enable.auto.commit': settings.enableAutoCommit && !manual,
    'auto.commit.interval.ms': settings.autoCommitIntervalMs,
    'enable.auto.offset.store': false,
    'enable.partition.eof': true,
    'partition.assignment.strategy': 'range',
    'fetch.wait.max.ms': settings.pollingTimeMs,
    'socket.receive.buffer.bytes': Math.max(0, settings.receiveBufferBytes),
    'retry.backoff.ms': settings.retryBackoffMs,
    ...(manual ? {} : { rebalance_cb: true }),
  } as NativeKafkaTypes.ConsumerGlobalConfig);
  if (!manual) {
    consumer.on('rebalance', (error, partitions) => {
      if (error.code === RdKafka.CODES.ERRORS.ERR__ASSIGN_PARTITIONS) {
        assigned.clear();
        caughtUp.clear();
        for (const partition of partitions) {
          const key = kafkaPartitionKey(partition.topic, partition.partition);
          assigned.add(key);
          const offset = offsets.get(key);
          if (offset !== undefined) {
            Object.assign(partition, { offset });
          } else if (!settings.enableAutoCommit) {
            if (settings.autoOffsetReset === 'none') {
              readingError = new ConfigurationError(
                `Kafka partition ${partition.topic}:${partition.partition} needs saved state when auto_offset_reset is none`,
              );
            } else {
              Object.assign(partition, {
                offset: settings.autoOffsetReset === 'earliest' ? -2 : -1,
              });
            }
          }
        }
        lastProgressAt = Date.now();
      } else if (error.code === RdKafka.CODES.ERRORS.ERR__REVOKE_PARTITIONS) {
        assigned.clear();
        caughtUp.clear();
        lastProgressAt = Date.now();
      }
    });
    consumer.on('rebalance.error', (error) => { readingError = error; });
  }
  consumer.on('event.error', (error) => { if (error.isFatal) readingError = error; });
  consumer.on('partition.eof', ({ topic, partition }) => {
    const key = kafkaPartitionKey(topic, partition);
    if (assigned.has(key)) {
      caughtUp.add(key);
      lastProgressAt = Date.now();
    }
  });
  const consumeTimeoutMs = Math.min(settings.pollingTimeMs, settings.requestTimeoutMs, 1000);
  consumer.setDefaultConsumeTimeout(consumeTimeoutMs);
  let connected = false;
  let processedMessages = 0;
  let checkpointRecords = 0;
  let idleSince: number | undefined;
  let lastCommitAt = Date.now();
  const commitManualOffsets = (): void => {
    if (pendingManualCommits.size === 0) return;
    consumer.commitSync([...pendingManualCommits.values()]);
    pendingManualCommits.clear();
    lastCommitAt = Date.now();
  };
  try {
    await connectNativeKafkaConsumer(consumer);
    connected = true;
    lastProgressAt = Date.now();
    if (manual) {
      for (const { topic, partition } of assignments) assigned.add(kafkaPartitionKey(topic, partition));
      consumer.assign(assignments);
    } else {
      consumer.subscribe(selected.map((stream) => stream.topic));
    }

    while (processedMessages < settings.maxRecordsProcess) {
      throwIfAborted(signal);
      if (readingError !== undefined) throw readingError;
      const messages = await consumeNativeKafkaMessages(consumer, 1, RdKafka.CODES.ERRORS.ERR__TIMED_OUT);
      if (messages.length > 0 && settings.maxPollRecords > 1 && settings.maxRecordsProcess - processedMessages > 1) {
        consumer.setDefaultConsumeTimeout(0);
        try {
          const buffered = await consumeNativeKafkaMessages(
            consumer, Math.min(settings.maxPollRecords - 1, settings.maxRecordsProcess - processedMessages - 1, 10_000),
            RdKafka.CODES.ERRORS.ERR__TIMED_OUT,
          );
          for (const message of buffered) messages.push(message);
        } finally {
          consumer.setDefaultConsumeTimeout(consumeTimeoutMs);
        }
      }
      if (readingError !== undefined) throw readingError;
      if (messages.length === 0) {
        if (manual && settings.enableAutoCommit && Date.now() - lastCommitAt >= settings.autoCommitIntervalMs) {
          commitManualOffsets();
        }
        const ready = assigned.size > 0 && [...assigned].every((key) => caughtUp.has(key));
        if (!ready) {
          idleSince = undefined;
          if (Date.now() - lastProgressAt >= settings.requestTimeoutMs) {
            throw new SyncError('Kafka consumer did not reach the end of its assigned partitions before the request timeout',
              undefined, 'transient_error');
          }
          continue;
        }
        idleSince ??= Date.now();
        if (Date.now() - idleSince >= settings.pollingTimeMs * settings.repeatedCalls) break;
        continue;
      }
      idleSince = undefined;
      lastProgressAt = Date.now();
      for (const message of messages) {
        throwIfAborted(signal);
        const key = kafkaPartitionKey(message.topic, message.partition);
        const stream = manual ? selectedByPartition.get(key) : selectedByTopic.get(message.topic);
        if (stream === undefined) continue;
        const nextOffset = nextKafkaOffset(message.offset);
        const numericOffset = Number(kafkaResumeOffset(nextOffset, stream.name));
        if ((offsets.get(key) ?? 0) >= numericOffset) continue;
        const data = message.value === null ? undefined : settings.messageFormat === 'JSON'
          ? parseKafkaJsonRecord(message.value)
          : await decodeAvroRecord(message.value, settings, decodeCache, signal);
        processedMessages += 1;
        offsets.set(key, numericOffset);
        advanceKafkaStreamState(stateManager, stream, message.partition, nextOffset);
        latestOffsets.set(stream.key, nextOffset);
        checkpointRecords += 1;

        if (data !== undefined) {
          yield {
            type: 'RECORD',
            record: {
              stream: stream.name,
              ...(stream.namespace === undefined ? {} : { namespace: stream.namespace }),
              data,
              emitted_at: timestampFromKafka(message.timestamp),
            },
          };
        }
        throwIfAborted(signal);
        if (settings.enableAutoCommit && manual) {
          pendingManualCommits.set(key, { topic: message.topic, partition: message.partition, offset: numericOffset });
        } else if (settings.enableAutoCommit) {
          consumer.offsetsStore([{ topic: message.topic, partition: message.partition, offset: numericOffset }]);
        }
        if (manual && settings.enableAutoCommit && Date.now() - lastCommitAt >= settings.autoCommitIntervalMs) {
          commitManualOffsets();
        }
        if (checkpointRecords >= settings.maxPollRecords) {
          yield* kafkaStateMessages(selected, latestOffsets, stateManager);
          checkpointRecords = 0;
        }
        if (processedMessages >= settings.maxRecordsProcess) break;
      }
      lastProgressAt = Date.now();
    }
    commitManualOffsets();
    yield* kafkaStateMessages(selected, latestOffsets, stateManager);
  } finally {
    if (connected) await disconnectNativeKafkaConsumer(consumer);
  }
}

async function kafkaStartingOffsets(
  settings: KafkaSourceConfiguration,
  selected: KafkaConfiguredStream[],
  savedOffsets: Map<string, number>,
  startLatest: boolean,
  signal?: AbortSignal,
): Promise<Array<{ stream: KafkaConfiguredStream; partition: number; offset: string }>> {
  // A native consumer can keep polling an expired offset until the request
  // timeout. Check saved positions before emitting any records or new state.
  const pending = new Set(savedOffsets.keys());
  const byTopic = new Map<string, Map<number | undefined, KafkaConfiguredStream>>();
  for (const stream of selected) {
    let streams = byTopic.get(stream.topic);
    if (!streams) {
      streams = new Map();
      byTopic.set(stream.topic, streams);
    }
    streams.set(stream.manualPartition, stream);
  }
  const { KafkaJS } = await loadKafkaDriver();
  const admin = new KafkaJS.Kafka(kafkaGlobalConfiguration(settings, settings.clientId)).admin();
  const result: Array<{ stream: KafkaConfiguredStream; partition: number; offset: string }> = [];
  await admin.connect();
  try {
    for (const [topic, streams] of byTopic) {
      throwIfAborted(signal);
      // The consumer reads committed messages, so use the last stable offset.
      const partitions = await admin.fetchTopicOffsets(topic, {
        timeout: settings.requestTimeoutMs, isolationLevel: KafkaJS.IsolationLevel.READ_COMMITTED,
      });
      for (const { partition, low, high } of partitions) {
        const stream = streams.get(partition) ?? streams.get(undefined);
        if (!stream) continue;
        const key = kafkaPartitionKey(topic, partition);
        const saved = savedOffsets.get(key);
        if (saved !== undefined) {
          if (BigInt(saved) < BigInt(low) || BigInt(saved) > BigInt(high)) {
            throw new ConfigurationError(
              `Kafka offset ${saved} for ${topic}:${partition} is outside the available range [${low}, ${high}]`,
            );
          }
          pending.delete(key);
        } else if (startLatest) result.push({ stream, partition, offset: kafkaResumeOffset(high, stream.name) });
      }
    }
    throwIfAborted(signal);
    if (pending.size) {
      throw new ConfigurationError(`Kafka offset refers to a missing partition: ${pending.values().next().value}`);
    }
    return result;
  } finally {
    await admin.disconnect();
  }
}

function kafkaPartitionKey(topic: string, partition: number): string {
  return JSON.stringify([topic, partition]);
}

export class KafkaDestination implements AirbyteDestination {
  spec(): ConnectorSpecification {
    return destinationSpecification;
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    throwIfAborted(signal);
    let producer: KafkaClientTypes.Producer | undefined;
    try {
      const settings = parseKafkaDestinationConfiguration(config);
      const { KafkaJS } = await loadKafkaDriver();
      producer = new KafkaJS.Kafka(kafkaGlobalConfiguration(settings, settings.clientId)).producer(
        kafkaProducerConfiguration(settings),
      );
      await producer.connect();
      if (settings.testTopic !== undefined) {
        const id = randomUUID();
        await producer.send({
          topic: transformKafkaTopic(settings.testTopic),
          messages: [{ key: id, value: JSON.stringify({ _airbyte_ab_id: id, _airbyte_data: {} }) }],
        });
        await producer.flush({ timeout: settings.maxBlockMs });
      }
      return { status: 'SUCCEEDED' };
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      return {
        status: 'FAILED',
        message: error instanceof ConfigurationError ? error.message : 'Kafka destination connection could not be established',
      };
    } finally {
      await producer?.disconnect().catch(() => undefined);
    }
  }

  async *write(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    messages: AsyncIterable<AirbyteMessage>,
    onMessage?: (message: AirbyteMessage) => void | Promise<void>,
    signal?: AbortSignal,
  ): AsyncGenerator<AirbyteStateMessage> {
    throwIfAborted(signal);
    const settings = parseKafkaDestinationConfiguration(config);
    const streams = new Map(catalog.streams.map((stream) => [
      streamDescriptorKey(stream.stream.name, stream.stream.namespace),
      stream,
    ]));
    for (const stream of catalog.streams) {
      if (stream.destination_sync_mode !== 'append') {
        throw new ConfigurationError(`Kafka destination supports append mode for ${stream.stream.name}`);
      }
    }

    const { KafkaJS } = await loadKafkaDriver();
    const producer = new KafkaJS.Kafka(kafkaGlobalConfiguration(settings, settings.clientId)).producer(
      kafkaProducerConfiguration(settings),
    );
    const pending = new Map<string, KafkaClientTypes.Message[]>();
    const pendingBytes = new Map<string, number>();
    const flush = async (): Promise<void> => {
      if (pending.size === 0) return;
      throwIfAborted(signal);
      const topicMessages = [...pending.entries()].map(([topic, topicRecords]) => ({ topic, messages: topicRecords }));
      await producer.sendBatch({ topicMessages });
      await producer.flush({ timeout: settings.maxBlockMs });
      pending.clear();
      pendingBytes.clear();
    };

    try {
      await producer.connect();
      for await (const incoming of messages) {
        const message = snapshotDestinationMessage(incoming);
        throwIfAborted(signal);
        if (message.type === 'RECORD') {
          const record = message.record;
          const configured = streams.get(streamDescriptorKey(record.stream, record.namespace));
          if (configured === undefined) {
            throw new ConfigurationError(`Kafka destination received unconfigured stream ${record.stream}`);
          }
          const data = projectAirbyteRecordData(record.data, configured.stream.json_schema);
          const topic = destinationTopic(settings.topicPattern, record.namespace, record.stream);
          const id = randomUUID();
          const value = JSON.stringify({
            _airbyte_ab_id: id,
            _airbyte_emitted_at: record.emitted_at ?? Date.now(),
            _airbyte_data: data,
            _airbyte_stream: record.stream,
          });
          const records = pending.get(topic) ?? [];
          records.push({ key: id, value });
          pending.set(topic, records);
          pendingBytes.set(topic, (pendingBytes.get(topic) ?? 0) + Buffer.byteLength(value));
          const totalBytes = [...pendingBytes.values()].reduce((sum, size) => sum + size, 0);
          if (settings.syncProducer || totalBytes >= settings.batchSize) await flush();
          continue;
        }
        if (message.type === 'STATE') {
          await flush();
          await onMessage?.(message);
          yield message.state;
          continue;
        }
        await onMessage?.(message);
      }
      await flush();
    } finally {
      await producer.disconnect().catch(() => undefined);
    }
  }
}

interface KafkaConfiguredStream {
  key: string;
  name: string;
  namespace?: string;
  topic: string;
  manualPartition?: number;
}

function kafkaProtocolSpecification(source: boolean): JsonObject {
  const sourceSaslSslMechanisms = ['GSSAPI', 'OAUTHBEARER', 'SCRAM-SHA-256', 'SCRAM-SHA-512', 'PLAIN', 'AWS_MSK_IAM'];
  const destinationSaslSslMechanisms = ['GSSAPI', 'OAUTHBEARER', 'SCRAM-SHA-256', 'SCRAM-SHA-512', 'PLAIN'];
  return {
    type: 'object',
    title: 'Broker protocol',
    oneOf: [
      {
        title: 'PLAINTEXT',
        required: ['security_protocol'],
        properties: { security_protocol: { type: 'string', const: 'PLAINTEXT' } },
      },
      {
        title: 'SASL PLAINTEXT',
        required: ['security_protocol', 'sasl_mechanism', 'sasl_jaas_config'],
        properties: {
          security_protocol: { type: 'string', const: 'SASL_PLAINTEXT' },
          sasl_mechanism: {
            type: 'string',
            ...(source ? { const: 'PLAIN' } : { enum: ['GSSAPI', 'OAUTHBEARER', 'SCRAM-SHA-256', 'SCRAM-SHA-512', 'PLAIN'] }),
            default: 'PLAIN',
          },
          sasl_jaas_config: { type: 'string', default: '', airbyte_secret: true },
        },
      },
      {
        title: 'SASL SSL',
        required: ['security_protocol', 'sasl_mechanism', 'sasl_jaas_config'],
        properties: {
          security_protocol: { type: 'string', const: 'SASL_SSL' },
          sasl_mechanism: {
            type: 'string',
            enum: source ? sourceSaslSslMechanisms : destinationSaslSslMechanisms,
            default: 'GSSAPI',
          },
          sasl_jaas_config: { type: 'string', default: '', airbyte_secret: true },
          ...(source ? {
            oauthbearer_token_endpoint_url: { type: 'string', default: '' },
            allow_insecure_http: {
              type: 'boolean',
              default: false,
              description: 'Allow the OAuth token endpoint to use HTTP for a trusted private or local service.',
            },
          } : {}),
        },
      },
    ],
  };
}

function parseKafkaSourceConfiguration(config: JsonObject): KafkaSourceConfiguration {
  const subscriptionValue = asObject(config.subscription);
  const subscriptionType = stringValue(subscriptionValue.subscription_type, 'subscription.subscription_type');
  let subscription: KafkaSourceConfiguration['subscription'];
  if (subscriptionType === 'assign') {
    const partitions = stringValue(subscriptionValue.topic_partitions, 'subscription.topic_partitions')
      .split(',')
      .map((entry) => entry.trim())
      .filter((entry) => entry.length > 0)
      .map((entry) => {
        const separator = entry.lastIndexOf(':');
        if (separator < 1) throw new ConfigurationError(`Invalid Kafka topic partition ${entry}`);
        const topic = entry.slice(0, separator).trim();
        const partitionText = entry.slice(separator + 1).trim();
        const partition = Number(partitionText);
        if (!topic || !/^\d+$/u.test(partitionText) || !Number.isSafeInteger(partition) || partition > 0x7fff_ffff) {
          throw new ConfigurationError(`Invalid Kafka topic partition ${entry}`);
        }
        return { topic, partition };
      });
    if (partitions.length === 0) throw new ConfigurationError('subscription.topic_partitions must contain a partition');
    if (new Set(partitions.map(({ topic, partition }) => `${topic}:${partition}`)).size !== partitions.length) {
      throw new ConfigurationError('subscription.topic_partitions contains a duplicate partition');
    }
    subscription = { type: 'assign', partitions };
  } else if (subscriptionType === 'subscribe') {
    const patternText = stringValue(subscriptionValue.topic_pattern, 'subscription.topic_pattern');
    try {
      subscription = { type: 'subscribe', pattern: new RegExp(`^(?:${patternText})`) };
    } catch (error) {
      throw new ConfigurationError('subscription.topic_pattern must be a valid regular expression', { cause: error });
    }
  } else {
    throw new ConfigurationError('subscription.subscription_type must be "assign" or "subscribe"');
  }

  const protocol = parseKafkaProtocol(config.protocol, 'source');
  const messageFormat = asObject(config.MessageFormat);
  const deserializationType = optionalString(messageFormat.deserialization_type) ?? 'JSON';
  if (deserializationType !== 'JSON' && deserializationType !== 'AVRO') {
    throw new ConfigurationError('MessageFormat.deserialization_type must be "JSON" or "AVRO"');
  }
  const avroSubjectStrategy = optionalString(messageFormat.deserialization_strategy) ?? 'TopicNameStrategy';
  if (!['TopicNameStrategy', 'RecordNameStrategy', 'TopicRecordNameStrategy'].includes(avroSubjectStrategy)) {
    throw new ConfigurationError('MessageFormat.deserialization_strategy is not supported');
  }
  const schemaRegistryUrl = optionalString(messageFormat.schema_registry_url);
  const schemaRegistryUsername = optionalString(messageFormat.schema_registry_username);
  const schemaRegistryPassword = optionalString(messageFormat.schema_registry_password);
  let schemaRegistryProtocol: string | undefined;
  if (schemaRegistryUrl !== undefined) {
    let parsedSchemaRegistryUrl: URL;
    try {
      parsedSchemaRegistryUrl = new URL(schemaRegistryUrl);
    } catch (error) {
      throw new ConfigurationError('MessageFormat.schema_registry_url must be a valid URL', { cause: error });
    }
    if (parsedSchemaRegistryUrl.protocol !== 'http:' && parsedSchemaRegistryUrl.protocol !== 'https:') {
      throw new ConfigurationError('MessageFormat.schema_registry_url must use HTTP or HTTPS');
    }
    if (parsedSchemaRegistryUrl.username.length > 0 || parsedSchemaRegistryUrl.password.length > 0) {
      throw new ConfigurationError('MessageFormat.schema_registry_url must not contain embedded credentials');
    }
    schemaRegistryProtocol = parsedSchemaRegistryUrl.protocol;
  }
  if (deserializationType === 'AVRO' && schemaRegistryUrl === undefined) {
    throw new ConfigurationError('MessageFormat.schema_registry_url is required for Avro messages');
  }
  if (deserializationType === 'AVRO'
    && (schemaRegistryUsername !== undefined || schemaRegistryPassword !== undefined)
    && schemaRegistryProtocol !== 'https:') {
    throw new ConfigurationError('MessageFormat.schema_registry_url must use HTTPS when Schema Registry credentials are configured');
  }
  const autoOffsetReset = optionalString(config.auto_offset_reset) ?? 'latest';
  if (!['latest', 'earliest', 'none'].includes(autoOffsetReset)) {
    throw new ConfigurationError('auto_offset_reset must be latest, earliest, or none');
  }
  const clientDnsLookup = normalizeClientDnsLookup(config.client_dns_lookup);
  const groupId = optionalString(config.group_id);
  const testTopic = optionalString(config.test_topic);

  return {
    bootstrapServers: requiredString(config, 'bootstrap_servers'),
    clientId: optionalString(config.client_id) ?? 'airbyte-consumer',
    ...(groupId === undefined ? {} : { groupId }),
    subscription,
    protocol,
    messageFormat: deserializationType,
    avroSubjectStrategy: avroSubjectStrategy as KafkaSourceConfiguration['avroSubjectStrategy'],
    ...(schemaRegistryUrl === undefined ? {} : { schemaRegistryUrl }),
    ...(schemaRegistryUsername === undefined ? {} : { schemaRegistryUsername }),
    ...(schemaRegistryPassword === undefined ? {} : { schemaRegistryPassword }),
    ...(testTopic === undefined ? {} : { testTopic }),
    maxPollRecords: positiveInteger(config.max_poll_records, 500, 'max_poll_records'),
    pollingTimeMs: positiveInteger(config.polling_time, 100, 'polling_time'),
    enableAutoCommit: config.enable_auto_commit === true,
    autoCommitIntervalMs: positiveInteger(config.auto_commit_interval_ms, 5000, 'auto_commit_interval_ms'),
    clientDnsLookup,
    retryBackoffMs: nonNegativeInteger(config.retry_backoff_ms, 100, 'retry_backoff_ms'),
    requestTimeoutMs: positiveInteger(config.request_timeout_ms, 30000, 'request_timeout_ms'),
    receiveBufferBytes: integerAtLeast(config.receive_buffer_bytes, 32768, 'receive_buffer_bytes', -1),
    autoOffsetReset: autoOffsetReset as KafkaSourceConfiguration['autoOffsetReset'],
    repeatedCalls: positiveInteger(config.repeated_calls, 3, 'repeated_calls'),
    maxRecordsProcess: positiveInteger(config.max_records_process, 100000, 'max_records_process'),
  };
}

function parseKafkaDestinationConfiguration(config: JsonObject): KafkaDestinationConfiguration {
  const testTopic = optionalString(config.test_topic);
  return {
    bootstrapServers: requiredString(config, 'bootstrap_servers'),
    clientId: optionalString(config.client_id) ?? 'airbyte-producer',
    topicPattern: requiredString(config, 'topic_pattern'),
    protocol: parseKafkaProtocol(config.protocol, 'destination'),
    ...(testTopic === undefined ? {} : { testTopic }),
    syncProducer: config.sync_producer === true,
    acks: enumString(config.acks, ['0', '1', 'all'], '1', 'acks'),
    enableIdempotence: config.enable_idempotence === true,
    compressionType: enumString(config.compression_type, ['none', 'gzip', 'snappy', 'lz4', 'zstd'], 'none', 'compression_type'),
    batchSize: nonNegativeInteger(config.batch_size, 16384, 'batch_size'),
    lingerMs: nonNegativeInteger(config.linger_ms, 0, 'linger_ms'),
    maxInFlightRequests: positiveInteger(config.max_in_flight_requests_per_connection, 5, 'max_in_flight_requests_per_connection'),
    clientDnsLookup: normalizeClientDnsLookup(config.client_dns_lookup),
    bufferMemory: positiveInteger(config.buffer_memory, 33554432, 'buffer_memory'),
    maxRequestSize: positiveInteger(config.max_request_size, 1048576, 'max_request_size'),
    retries: nonNegativeInteger(config.retries, 2147483647, 'retries'),
    socketConnectionSetupTimeoutMs: positiveInteger(config.socket_connection_setup_timeout_ms, 10000, 'socket_connection_setup_timeout_ms'),
    socketConnectionSetupTimeoutMaxMs: positiveInteger(config.socket_connection_setup_timeout_max_ms, 30000, 'socket_connection_setup_timeout_max_ms'),
    maxBlockMs: positiveInteger(config.max_block_ms, 60000, 'max_block_ms'),
    requestTimeoutMs: positiveInteger(config.request_timeout_ms, 30000, 'request_timeout_ms'),
    deliveryTimeoutMs: positiveInteger(config.delivery_timeout_ms, 120000, 'delivery_timeout_ms'),
    sendBufferBytes: integerAtLeast(config.send_buffer_bytes, 131072, 'send_buffer_bytes', -1),
    receiveBufferBytes: integerAtLeast(config.receive_buffer_bytes, 32768, 'receive_buffer_bytes', -1),
  };
}

function parseKafkaProtocol(
  value: JsonValue | undefined,
  role: 'source' | 'destination',
): KafkaProtocolConfiguration {
  const protocol = asObject(value);
  const securityProtocol = stringValue(protocol.security_protocol, 'protocol.security_protocol');
  if (!['PLAINTEXT', 'SASL_PLAINTEXT', 'SASL_SSL'].includes(securityProtocol)) {
    throw new ConfigurationError('protocol.security_protocol must be PLAINTEXT, SASL_PLAINTEXT, or SASL_SSL');
  }
  const normalizedSecurityProtocol = securityProtocol as KafkaProtocolConfiguration['securityProtocol'];
  if (normalizedSecurityProtocol === 'PLAINTEXT') return { securityProtocol: normalizedSecurityProtocol };
  const saslMechanism = optionalString(protocol.sasl_mechanism) ?? 'PLAIN';
  const allowedMechanisms = normalizedSecurityProtocol === 'SASL_PLAINTEXT'
    ? (role === 'source'
      ? ['PLAIN']
      : ['GSSAPI', 'OAUTHBEARER', 'SCRAM-SHA-256', 'SCRAM-SHA-512', 'PLAIN'])
    : (role === 'source'
      ? ['GSSAPI', 'OAUTHBEARER', 'SCRAM-SHA-256', 'SCRAM-SHA-512', 'PLAIN', 'AWS_MSK_IAM']
      : ['GSSAPI', 'OAUTHBEARER', 'SCRAM-SHA-256', 'SCRAM-SHA-512', 'PLAIN']);
  if (!allowedMechanisms.includes(saslMechanism)) {
    throw new ConfigurationError(`Kafka SASL mechanism ${saslMechanism} is not supported`);
  }
  const oauthTokenEndpointUrl = optionalString(protocol.oauthbearer_token_endpoint_url);
  const allowInsecureHttp = protocol.allow_insecure_http;
  if (allowInsecureHttp !== undefined && typeof allowInsecureHttp !== 'boolean') {
    throw new ConfigurationError('protocol.allow_insecure_http must be a boolean');
  }
  return {
    securityProtocol: normalizedSecurityProtocol,
    saslMechanism,
    saslJaasConfig: optionalString(protocol.sasl_jaas_config) ?? '',
    ...(oauthTokenEndpointUrl === undefined ? {} : { oauthTokenEndpointUrl }),
    ...(allowInsecureHttp === true ? { allowInsecureHttp } : {}),
  };
}

function kafkaGlobalConfiguration(
  settings: KafkaSourceConfiguration | KafkaDestinationConfiguration,
  clientId: string,
): KafkaClientTypes.CommonConstructorConfig {
  const protocol = settings.protocol;
  const jaas = parseJaasOptions(protocol.saslJaasConfig ?? '');
  const mechanism = protocol.saslMechanism ?? '';
  const bootstrapServers = settings.bootstrapServers.split(',').map((broker) => broker.trim()).filter(Boolean);
  if (bootstrapServers.length === 0) throw new ConfigurationError('bootstrap_servers must contain at least one broker');

  const global: Record<string, unknown> = {
    'bootstrap.servers': settings.bootstrapServers,
    'client.id': clientId,
    'security.protocol': protocol.securityProtocol.toLowerCase(),
    'socket.timeout.ms': settings.requestTimeoutMs,
    'client.dns.lookup': settings.clientDnsLookup,
    kafkaJS: { brokers: bootstrapServers, clientId },
  };
  if (mechanism.length > 0) global['sasl.mechanisms'] = mechanism === 'AWS_MSK_IAM' ? 'OAUTHBEARER' : mechanism;
  if (mechanism === 'PLAIN' || mechanism.startsWith('SCRAM-')) {
    const username = jaas.username;
    const password = jaas.password;
    if (username === undefined || password === undefined) {
      throw new ConfigurationError('SASL JAAS config must include username and password');
    }
    global['sasl.username'] = username;
    global['sasl.password'] = password;
  }
  if (mechanism === 'GSSAPI') {
    global['sasl.kerberos.service.name'] = jaas.serviceName ?? 'kafka';
    if (jaas.principal !== undefined) global['sasl.kerberos.principal'] = jaas.principal;
    if (jaas.keyTab !== undefined) global['sasl.kerberos.keytab'] = jaas.keyTab;
  }
  if (mechanism === 'OAUTHBEARER') {
    const endpoint = protocol.oauthTokenEndpointUrl
      ?? jaas.tokenEndpointUrl
      ?? jaas.token_endpoint_url
      ?? jaas['sasl.oauthbearer.token.endpoint.url'];
    if (endpoint === undefined || endpoint.length === 0) {
      throw new ConfigurationError('protocol.oauthbearer_token_endpoint_url is required for OAUTHBEARER');
    }
    const clientIdValue = jaas.clientId ?? jaas['client.id'];
    const clientSecretValue = jaas.clientSecret ?? jaas['client.secret'];
    if (clientIdValue === undefined || clientSecretValue === undefined) {
      throw new ConfigurationError('SASL JAAS config must include clientId and clientSecret for OAUTHBEARER');
    }
    let tokenEndpoint: URL;
    try {
      tokenEndpoint = new URL(endpoint);
    } catch (error) {
      throw new ConfigurationError('protocol.oauthbearer_token_endpoint_url must be an absolute URL', { cause: error });
    }
    assertSecureApiUrl(tokenEndpoint, {
      ...(protocol.allowInsecureHttp === true ? { allow_insecure_http: true } : {}),
    }, 'protocol.oauthbearer_token_endpoint_url');
    global['sasl.oauthbearer.method'] = 'oidc';
    global['sasl.oauthbearer.token.endpoint.url'] = endpoint;
    global['sasl.oauthbearer.client.id'] = clientIdValue;
    global['sasl.oauthbearer.client.secret'] = clientSecretValue;
    if (jaas.scope !== undefined) global['sasl.oauthbearer.scope'] = jaas.scope;
  }
  if (mechanism === 'AWS_MSK_IAM') {
    const region = awsRegionFromBootstrap(settings.bootstrapServers);
    global['oauthbearer_token_refresh_cb'] = async () => {
      const signer = await import('aws-msk-iam-sasl-signer-js').catch(connectorDriverError('kafka'));
      const token = jaas.awsProfileName !== undefined
        ? await signer.generateAuthTokenFromProfile({ region, awsProfileName: jaas.awsProfileName })
        : jaas.awsRoleArn !== undefined
          ? await signer.generateAuthTokenFromRole({
            region,
            awsRoleArn: jaas.awsRoleArn,
            ...(jaas.awsRoleSessionName === undefined ? {} : { awsRoleSessionName: jaas.awsRoleSessionName }),
          })
          : await signer.generateAuthToken({ region });
      return {
        tokenValue: token.token,
        lifetime: token.expiryTime,
        principal: 'airbyte',
      };
    };
  }
  return global as KafkaClientTypes.CommonConstructorConfig;
}

function kafkaNativeGlobalConfiguration(
  settings: KafkaSourceConfiguration,
  clientId: string,
): Record<string, unknown> {
  const global = { ...kafkaGlobalConfiguration(settings, clientId) } as unknown as Record<string, unknown>;
  delete global.kafkaJS;
  return global;
}

function connectNativeKafkaConsumer(consumer: NativeKafkaTypes.KafkaConsumer): Promise<void> {
  return new Promise((resolve, reject) => {
    consumer.connect({}, (error) => {
      if (error) reject(error);
      else resolve();
    });
  });
}

function consumeNativeKafkaMessages(
  consumer: NativeKafkaTypes.KafkaConsumer,
  count: number,
  timeoutErrorCode: number,
): Promise<NativeKafkaTypes.Message[]> {
  return new Promise((resolve, reject) => {
    consumer.consume(count, (error, messages) => {
      if (error && error.code !== timeoutErrorCode) {
        reject(error);
        return;
      }
      resolve(messages ?? []);
    });
  });
}

function disconnectNativeKafkaConsumer(consumer: NativeKafkaTypes.KafkaConsumer): Promise<void> {
  return new Promise((resolve) => {
    consumer.disconnect(() => resolve());
  });
}

function initialAssignedOffset(
  stream: KafkaConfiguredStream,
  stateManager: ConnectorStateManager,
  settings: KafkaSourceConfiguration,
): number {
  const saved = stateManager.getStreamState(stream.name, stream.namespace);
  if (saved.offsets !== undefined) {
    throw new ConfigurationError(`Kafka state for ${stream.name} contains subscribed partition offsets`);
  }
  if (saved.offset !== undefined) return Number(kafkaResumeOffset(saved.offset, stream.name));
  if (settings.autoOffsetReset === 'none') {
    if (!settings.enableAutoCommit || settings.groupId === undefined) {
      throw new ConfigurationError(`Kafka stream ${stream.name} needs saved state when auto_offset_reset is none`);
    }
    return -1000;
  }
  return settings.autoOffsetReset === 'earliest' ? -2 : -1;
}

function kafkaResumeOffset(value: unknown, streamName: string): string {
  if ((typeof value !== 'string' || !/^\d+$/u.test(value))
    && (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0)) {
    throw new ConfigurationError(`Kafka state for ${streamName} contains an invalid offset`);
  }
  const offset = BigInt(value);
  if (offset > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw new ConfigurationError(`Kafka state offset for ${streamName} exceeds the supported integer range`);
  }
  return offset.toString();
}

function nextKafkaOffset(offset: string | number): string {
  let current: bigint;
  if (typeof offset === 'number') {
    if (!Number.isSafeInteger(offset) || offset < 0) {
      throw new ConfigurationError('Kafka returned an offset outside the supported integer range');
    }
    current = BigInt(offset);
  } else {
    if (!/^\d+$/u.test(offset)) throw new ConfigurationError('Kafka returned an invalid message offset');
    current = BigInt(offset);
  }
  return (current + 1n).toString();
}

function advanceKafkaStreamState(
  stateManager: ConnectorStateManager,
  stream: KafkaConfiguredStream,
  partition: number,
  nextOffset: string,
): void {
  const streamState = stateManager.getStreamState(stream.name, stream.namespace);
  if (stream.manualPartition === undefined) {
    const offsets = { ...asObject(streamState.offsets) } as JsonObject;
    offsets[String(partition)] = nextOffset;
    streamState.offsets = offsets;
  } else {
    streamState.offset = nextOffset;
  }
  stateManager.setStreamState(stream.name, stream.namespace, streamState);
}

function kafkaStateMessages(
  selected: KafkaConfiguredStream[],
  latestOffsets: Map<string, string>,
  stateManager: ConnectorStateManager,
): AirbyteMessage[] {
  const messages: AirbyteMessage[] = [];
  for (const stream of selected) {
    if (!latestOffsets.has(stream.key)) continue;
    messages.push(stateEnvelope(streamStateSnapshot(stateManager, stream.name, stream.namespace)));
  }
  latestOffsets.clear();
  return messages;
}

function kafkaProducerConfiguration(settings: KafkaDestinationConfiguration): KafkaClientTypes.ProducerConstructorConfig {
  const acks = settings.acks === 'all' ? -1 : Number(settings.acks);
  const config: Record<string, unknown> = {
    acks,
    'enable.idempotence': settings.enableIdempotence,
    'compression.type': settings.compressionType,
    'batch.size': Math.max(1, settings.batchSize),
    'linger.ms': settings.lingerMs,
    'max.in.flight.requests.per.connection': settings.maxInFlightRequests,
    'client.dns.lookup': settings.clientDnsLookup,
    'queue.buffering.max.kbytes': Math.max(1, Math.floor(settings.bufferMemory / 1024)),
    'message.max.bytes': settings.maxRequestSize,
    'retries': settings.retries,
    'socket.connection.setup.timeout.ms': Math.max(1000, Math.min(
      settings.socketConnectionSetupTimeoutMs, settings.socketConnectionSetupTimeoutMaxMs,
    )),
    'request.timeout.ms': settings.requestTimeoutMs,
    'message.timeout.ms': settings.deliveryTimeoutMs,
    'socket.send.buffer.bytes': Math.max(0, settings.sendBufferBytes),
    'socket.receive.buffer.bytes': Math.max(0, settings.receiveBufferBytes),
    kafkaJS: {
      acks,
      timeout: settings.requestTimeoutMs,
      idempotent: settings.enableIdempotence,
      maxInFlightRequests: settings.maxInFlightRequests,
    },
  };
  return config as KafkaClientTypes.ProducerConstructorConfig;
}

function configuredKafkaStreams(
  catalog: ConfiguredAirbyteCatalog,
  subscription: KafkaSourceConfiguration['subscription'],
): KafkaConfiguredStream[] {
  const streams: KafkaConfiguredStream[] = [];
  const assignedPartitions = subscription.type === 'assign'
    ? new Set(subscription.partitions.map(({ topic, partition }) => `${topic}:${partition}`))
    : undefined;
  for (const configured of catalog.streams) {
    const name = configured.stream.name;
    if (subscription.type === 'assign') {
      const separator = name.lastIndexOf(':');
      if (separator < 1) throw new ConfigurationError(`Kafka assigned stream ${name} must be named topic:partition`);
      const topic = name.slice(0, separator);
      const partition = Number(name.slice(separator + 1));
      if (!Number.isSafeInteger(partition) || partition < 0) {
        throw new ConfigurationError(`Kafka assigned stream ${name} has an invalid partition`);
      }
      if (!assignedPartitions?.has(`${topic}:${partition}`)) {
        throw new ConfigurationError(`Kafka stream ${name} is not part of the configured partition assignment`);
      }
      streams.push({
        key: streamDescriptorKey(name, configured.stream.namespace),
        name,
        ...(configured.stream.namespace == null ? {} : { namespace: configured.stream.namespace }),
        topic,
        manualPartition: partition,
      });
    } else {
      if (!subscription.pattern.test(name)) {
        throw new ConfigurationError(`Kafka stream ${name} does not match the configured topic pattern`);
      }
      streams.push({
        key: streamDescriptorKey(name, configured.stream.namespace),
        name,
        ...(configured.stream.namespace == null ? {} : { namespace: configured.stream.namespace }),
        topic: name,
      });
    }
  }
  return streams;
}

function makeKafkaStream(name: string): AirbyteStream {
  return {
    name,
    json_schema: { type: 'object', additionalProperties: true },
    supported_sync_modes: ['full_refresh', 'incremental'],
    source_defined_cursor: true,
    default_cursor_field: [],
    is_resumable: true,
  };
}

function parseJaasOptions(value: string): Record<string, string> {
  const options: Record<string, string> = {};
  const expression = /([A-Za-z][A-Za-z0-9_.-]*)\s*=\s*("(?:\\.|[^"])*"|'(?:\\.|[^'])*'|[^\s;]+)/gu;
  for (const match of value.matchAll(expression)) {
    const name = match[1];
    const raw = match[2];
    if (name === undefined || raw === undefined) continue;
    const unquoted = raw.startsWith('"') || raw.startsWith("'") ? raw.slice(1, -1) : raw;
    options[name] = unquoted.replaceAll('\\"', '"').replaceAll("\\'", "'").replaceAll('\\\\', '\\');
  }
  return options;
}

async function decodeAvroRecord(
  value: Buffer,
  settings: KafkaSourceConfiguration,
  cache: Map<number, Promise<avro.Type>>,
  signal?: AbortSignal,
): Promise<JsonObject> {
  if (value.length < 6 || value[0] !== 0) {
    throw new ConfigurationError('Kafka Avro messages must use Confluent Schema Registry framing');
  }
  const schemaId = value.readUInt32BE(1);
  let schemaPromise = cache.get(schemaId);
  if (schemaPromise === undefined) {
    schemaPromise = loadAvroType(schemaId, settings, signal);
    cache.set(schemaId, schemaPromise);
  }
  const schema = await schemaPromise;
  let decoded: unknown;
  try {
    decoded = schema.fromBuffer(value.subarray(5));
  } catch (error) {
    throw new ConfigurationError(`Kafka Avro message using schema ID ${schemaId} could not be decoded`, { cause: error });
  }
  const json = toJsonValue(decoded);
  if (!isObject(json)) throw new ConfigurationError('Kafka Avro records must decode to an object');
  return json as JsonObject;
}

async function loadAvroType(
  schemaId: number,
  settings: KafkaSourceConfiguration,
  signal?: AbortSignal,
): Promise<avro.Type> {
  const registryUrl = settings.schemaRegistryUrl;
  if (registryUrl === undefined) throw new ConfigurationError('MessageFormat.schema_registry_url is required for Avro messages');
  const registry = new Map<string, avro.Type>();
  const budget: SchemaRegistryBudget = {
    seenReferences: new Set(),
    remainingResponseBytes: maxSchemaRegistryGraphResponseBytes,
  };
  const root = await fetchSchemaById(registryUrl, schemaId, settings, budget, signal);
  await addSchemaReferences(registryUrl, root.references ?? [], settings, registry, budget, 1, signal);
  return compileAvroReader(parseSchema(root.schema), objectRegistry(registry));
}

async function addSchemaReferences(
  baseUrl: string,
  references: Array<{ name: string; subject: string; version: number }>,
  settings: KafkaSourceConfiguration,
  registry: Map<string, avro.Type>,
  budget: SchemaRegistryBudget,
  depth: number,
  signal?: AbortSignal,
): Promise<void> {
  for (const reference of references) {
    const key = `${reference.subject}:${reference.version}`;
    if (budget.seenReferences.has(key)) continue;
    if (depth > maxSchemaRegistryReferenceDepth) {
      throw new ConfigurationError(`Kafka Schema Registry references exceed depth ${maxSchemaRegistryReferenceDepth}`);
    }
    if (budget.seenReferences.size >= maxSchemaRegistryReferenceCount) {
      throw new ConfigurationError(`Kafka Schema Registry references exceed ${maxSchemaRegistryReferenceCount} schemas`);
    }
    budget.seenReferences.add(key);
    const referred = await fetchSchemaBySubject(baseUrl, reference.subject, reference.version, settings, budget, signal);
    await addSchemaReferences(baseUrl, referred.references ?? [], settings, registry, budget, depth + 1, signal);
    compileAvroReader(parseSchema(referred.schema), objectRegistry(registry));
  }
}

interface SchemaRegistrySchema {
  schema: string;
  references?: Array<{ name: string; subject: string; version: number }>;
}

interface SchemaRegistryBudget {
  seenReferences: Set<string>;
  remainingResponseBytes: number;
}

async function fetchSchemaById(
  baseUrl: string,
  id: number,
  settings: KafkaSourceConfiguration,
  budget: SchemaRegistryBudget,
  signal?: AbortSignal,
): Promise<SchemaRegistrySchema> {
  return fetchSchemaRegistryJson(`${baseUrl.replace(/\/$/u, '')}/schemas/ids/${id}`, settings, budget, signal);
}

async function fetchSchemaBySubject(
  baseUrl: string,
  subject: string,
  version: number,
  settings: KafkaSourceConfiguration,
  budget: SchemaRegistryBudget,
  signal?: AbortSignal,
): Promise<SchemaRegistrySchema> {
  return fetchSchemaRegistryJson(
    `${baseUrl.replace(/\/$/u, '')}/subjects/${encodeURIComponent(subject)}/versions/${version}`,
    settings,
    budget,
    signal,
  );
}

async function fetchSchemaRegistryJson(
  url: string,
  settings: KafkaSourceConfiguration,
  budget: SchemaRegistryBudget,
  signal?: AbortSignal,
): Promise<SchemaRegistrySchema> {
  throwIfAborted(signal);
  const headers = new Headers({ accept: 'application/vnd.schemaregistry.v1+json, application/json' });
  if (settings.schemaRegistryUsername !== undefined || settings.schemaRegistryPassword !== undefined) {
    const credentials = `${settings.schemaRegistryUsername ?? ''}:${settings.schemaRegistryPassword ?? ''}`;
    headers.set('authorization', `Basic ${Buffer.from(credentials).toString('base64')}`);
  }
  const timeoutSignal = AbortSignal.timeout(settings.requestTimeoutMs);
  const requestSignal = signal === undefined ? timeoutSignal : AbortSignal.any([signal, timeoutSignal]);
  let response: Response;
  try {
    response = await fetch(url, {
      headers,
      redirect: 'error',
      signal: requestSignal,
    });
  } catch (error) {
    if (signal?.aborted) throw abortReason(signal);
    throw new SyncError(
      'Kafka Schema Registry request could not be completed',
      { cause: error },
      'transient_error',
    );
  }
  if (!response.ok) {
    await cancelSchemaRegistryResponseBody(response);
    const message = `Kafka Schema Registry returned HTTP ${response.status}`;
    if (isTransientSchemaRegistryStatus(response.status)) {
      throw new SyncError(message, undefined, 'transient_error');
    }
    throw new ConfigurationError(message);
  }
  let value: unknown;
  try {
    value = await readSchemaRegistryResponse(response, requestSignal, budget);
  } catch (error) {
    if (signal?.aborted) throw abortReason(signal);
    if (error instanceof ConfigurationError) throw error;
    throw new SyncError('Kafka Schema Registry response could not be read', { cause: error }, 'transient_error');
  }
  if (!isObject(value) || typeof value.schema !== 'string') {
    throw new ConfigurationError('Kafka Schema Registry returned an invalid schema response');
  }
  let references: SchemaRegistrySchema['references'];
  if (value.references !== undefined) {
    if (!Array.isArray(value.references)) {
      throw new ConfigurationError('Kafka Schema Registry returned an invalid reference list');
    }
    if (value.references.length > maxSchemaRegistryReferenceCount) {
      throw new ConfigurationError(`Kafka Schema Registry returned more than ${maxSchemaRegistryReferenceCount} references`);
    }
    references = value.references.map((reference): { name: string; subject: string; version: number } => {
      if (!isObject(reference) || typeof reference.name !== 'string' || reference.name.trim().length === 0
        || typeof reference.subject !== 'string' || reference.subject.trim().length === 0
        || !Number.isSafeInteger(reference.version) || (reference.version as number) < 1) {
        throw new ConfigurationError('Kafka Schema Registry returned an invalid reference');
      }
      return {
        name: reference.name,
        subject: reference.subject,
        version: reference.version as number,
      };
    });
  }
  return { schema: value.schema, ...(references === undefined ? {} : { references }) };
}

function isTransientSchemaRegistryStatus(status: number): boolean {
  return status === 408 || status === 429 || status >= 500;
}

async function readSchemaRegistryResponse(
  response: Response,
  signal: AbortSignal,
  budget: SchemaRegistryBudget,
): Promise<unknown> {
  const responseLimit = Math.min(maxSchemaRegistryResponseBytes, budget.remainingResponseBytes);
  if (responseLimit <= 0) {
    await cancelSchemaRegistryResponseBody(response);
    throw new ConfigurationError('Kafka Schema Registry reference graph exceeds 64 MiB');
  }
  const declaredSize = response.headers.get('content-length')?.trim();
  if (declaredSize !== undefined && /^\d+$/u.test(declaredSize)
    && BigInt(declaredSize) > BigInt(responseLimit)) {
    await cancelSchemaRegistryResponseBody(response);
    throw schemaRegistrySizeLimitError(responseLimit);
  }

  const reader = response.body?.getReader();
  if (reader === undefined) throw new ConfigurationError('Kafka Schema Registry returned an empty response');
  const chunks: Buffer[] = [];
  let totalBytes = 0;
  let completed = false;
  try {
    while (true) {
      signal.throwIfAborted();
      const { done, value } = await reader.read();
      if (done) {
        completed = true;
        break;
      }
      totalBytes += value.byteLength;
      if (totalBytes > responseLimit) {
        throw schemaRegistrySizeLimitError(responseLimit);
      }
      chunks.push(Buffer.from(value));
    }
  } finally {
    if (!completed) await reader.cancel().catch(() => undefined);
    reader.releaseLock();
  }
  budget.remainingResponseBytes -= totalBytes;

  let text: string;
  try {
    text = new TextDecoder('utf-8', { fatal: true }).decode(Buffer.concat(chunks, totalBytes));
  } catch (error) {
    throw new ConfigurationError('Kafka Schema Registry returned invalid UTF-8', { cause: error });
  }
  try {
    return JSON.parse(text) as unknown;
  } catch (error) {
    throw new ConfigurationError('Kafka Schema Registry returned invalid JSON', { cause: error });
  }
}

function schemaRegistrySizeLimitError(responseLimit: number): ConfigurationError {
  return responseLimit < maxSchemaRegistryResponseBytes
    ? new ConfigurationError('Kafka Schema Registry reference graph exceeds 64 MiB')
    : new ConfigurationError('Kafka Schema Registry response exceeds 16 MiB');
}

async function cancelSchemaRegistryResponseBody(response: Response): Promise<void> {
  await response.body?.cancel().catch(() => undefined);
}

function parseSchema(schema: string): avro.Schema {
  let parsed: unknown;
  try {
    parsed = JSON.parse(schema) as unknown;
  } catch (error) {
    throw new ConfigurationError('Kafka Schema Registry returned invalid Avro schema JSON', { cause: error });
  }
  return parsed as avro.Schema;
}

function objectRegistry(registry: Map<string, avro.Type>): Record<string, avro.Type> {
  return new Proxy(Object.fromEntries(registry), {
    set(target, property, value): boolean {
      if (typeof property === 'string') {
        if (avro.Type.isType(value)) registry.set(property, value);
        Object.defineProperty(target, property, {
          value,
          enumerable: true,
          configurable: true,
          writable: true,
        });
        return true;
      }
      return Reflect.set(target, property, value);
    },
  });
}

function toJsonValue(value: unknown): JsonValue {
  if (value === null || typeof value === 'string' || typeof value === 'boolean') return value;
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) throw new ConfigurationError('Kafka Avro value contains a non-finite number');
    return value;
  }
  if (typeof value === 'bigint') return value.toString();
  if (Buffer.isBuffer(value)) return value.toString('base64');
  if (value instanceof Date) return value.toISOString();
  if (Array.isArray(value)) return value.map((item) => toJsonValue(item));
  if (isObject(value)) {
    const result: JsonObject = {};
    for (const [key, item] of Object.entries(value)) {
      if (item !== undefined) setJsonProperty(result, key, toJsonValue(item));
    }
    return result;
  }
  throw new ConfigurationError('Kafka Avro value cannot be represented as JSON');
}

function streamDescriptorKey(streamName: string, namespace: string | null | undefined): string {
  return JSON.stringify([streamName, namespace ?? null]);
}

function streamStateSnapshot(
  stateManager: ConnectorStateManager,
  name: string,
  namespace?: string | null,
): AirbyteStateMessage {
  const message = stateManager.createStreamStateMessage(name, namespace);
  if (message.type !== 'STATE') throw new Error('Connector state manager returned a non-state message');
  return message.state;
}

function destinationTopic(pattern: string, namespace: string | null | undefined, stream: string): string {
  const rendered = pattern.replaceAll('{namespace}', namespace ?? '').replaceAll('{stream}', stream);
  return transformKafkaTopic(rendered);
}

function transformKafkaTopic(value: string): string {
  const transformed = value.toLowerCase().replace(/[^a-z0-9._-]+/gu, '_').replace(/^[_-]+|[_-]+$/gu, '');
  if (!transformed) throw new ConfigurationError('Kafka destination topic pattern produced an empty topic name');
  return transformed;
}

function normalizeClientDnsLookup(value: JsonValue | undefined): 'use_all_dns_ips' | 'resolve_canonical_bootstrap_servers_only' {
  const configured = optionalString(value) ?? 'use_all_dns_ips';
  if (configured === 'default' || configured === 'use_all_dns_ips') return 'use_all_dns_ips';
  if (configured === 'resolve_canonical_bootstrap_servers_only') return configured;
  throw new ConfigurationError('client_dns_lookup is not supported');
}

function awsRegionFromBootstrap(bootstrapServers: string): string {
  const configured = process.env.AWS_REGION ?? process.env.AWS_DEFAULT_REGION;
  if (configured) return configured;
  const match = bootstrapServers.match(/(?:^|[.-])((?:af|ap|ca|cn|eu|il|me|mx|sa|us)-(?:gov-)?[a-z]+-\d)(?:[.-]|$)/u);
  if (match?.[1]) return match[1];
  throw new ConfigurationError('Set AWS_REGION when using AWS_MSK_IAM if the broker region cannot be read from bootstrap_servers');
}

function asObject(value: unknown): Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return {};
  return value as Record<string, unknown>;
}

function stringValue(value: unknown, field: string): string {
  if (typeof value !== 'string' || value.trim().length === 0) throw new ConfigurationError(`${field} must be a non-empty string`);
  return value.trim();
}

function requiredString(config: JsonObject, key: string): string {
  return stringValue(config[key], key);
}

function optionalString(value: unknown): string | undefined {
  if (typeof value !== 'string' || value.trim().length === 0) return undefined;
  return value.trim();
}

function positiveInteger(value: unknown, fallback: number, field: string): number {
  const resolved = value === undefined ? fallback : Number(value);
  if (!Number.isSafeInteger(resolved) || resolved < 1) throw new ConfigurationError(`${field} must be a positive whole number`);
  return resolved;
}

function nonNegativeInteger(value: unknown, fallback: number, field: string): number {
  const resolved = value === undefined ? fallback : Number(value);
  if (!Number.isSafeInteger(resolved) || resolved < 0) throw new ConfigurationError(`${field} must be a non-negative whole number`);
  return resolved;
}

function integerAtLeast(value: unknown, fallback: number, field: string, minimum: number): number {
  const resolved = value === undefined ? fallback : Number(value);
  if (!Number.isSafeInteger(resolved) || resolved < minimum) {
    throw new ConfigurationError(`${field} must be a whole number greater than or equal to ${minimum}`);
  }
  return resolved;
}

function enumString<const T extends readonly string[]>(
  value: unknown,
  values: T,
  fallback: T[number],
  field: string,
): T[number] {
  const resolved = optionalString(value) ?? fallback;
  if (!values.includes(resolved)) throw new ConfigurationError(`${field} must be one of ${values.join(', ')}`);
  return resolved as T[number];
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function timestampFromKafka(value: string | number | undefined): number {
  const timestamp = Number(value);
  return Number.isFinite(timestamp) && timestamp > 0 ? timestamp : Date.now();
}

function throwIfAborted(signal?: AbortSignal): void {
  if (signal?.aborted) throw abortReason(signal);
}

function abortReason(signal: AbortSignal): unknown {
  return signal.reason ?? new Error('Kafka connector operation was aborted');
}
