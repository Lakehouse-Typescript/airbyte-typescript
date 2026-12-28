import { snapshotDestinationMessage } from '../protocol/message-snapshot.js';
import { createRequire } from 'node:module';
import type { JWTInput } from 'google-auth-library';
import { randomUUID } from 'node:crypto';
import { ConfigurationError, SyncError } from '../core/errors.js';
import { connectorDriverError } from '../runtime/drivers.js';
import { AIRBYTE_PROTOCOL_VERSION } from '../protocol/types.js';
import { projectAirbyteRecordData } from '../protocol/record-schema.js';
import type {
  AirbyteConnectionStatus,
  AirbyteDestination,
  AirbyteMessage,
  AirbyteStateMessage,
  ConfiguredAirbyteCatalog,
  ConfiguredAirbyteStream,
  ConnectorSpecification,
  JsonObject,
} from '../protocol/types.js';

const require = createRequire(import.meta.url);

function defaultClient(options: GooglePubSubClientOptions): GooglePubSubClient {
  let sdk: typeof import('@google-cloud/pubsub');
  try {
    sdk = require('@google-cloud/pubsub') as typeof import('@google-cloud/pubsub');
  } catch (cause) {
    return connectorDriverError('pubsub', 'destination')(cause);
  }
  return new sdk.PubSub(options);
}

interface GooglePubSubConfiguration {
  projectId: string;
  topicId: string;
  credentials: JWTInput;
  orderingEnabled: boolean;
  batchingEnabled: boolean;
  batchingDelayThreshold: number;
  batchingElementCountThreshold: number;
  batchingRequestBytesThreshold: number;
}

export interface GooglePubSubTopic {
  exists(): Promise<[boolean]>;
  flush(): Promise<void>;
  publishMessage(message: {
    data: Buffer;
    attributes: Record<string, string>;
    orderingKey?: string;
  }): Promise<string>;
}

/** The publishing settings supplied by the connector to each topic. */
export interface GooglePubSubPublishOptions {
  messageOrdering: boolean;
  batching: {
    maxMilliseconds: number;
    maxMessages: number;
    maxBytes: number;
  };
}

export interface GooglePubSubClient {
  topic(name: string, options: GooglePubSubPublishOptions): GooglePubSubTopic;
  close(): Promise<void>;
}

export interface GooglePubSubClientOptions {
  projectId: string;
  credentials: JWTInput;
}

export interface GooglePubSubDestinationOptions {
  clientFactory?: (options: GooglePubSubClientOptions) => GooglePubSubClient;
}

interface GooglePubSubDestinationStream {
  configured: ConfiguredAirbyteStream;
}

const googlePubSubDestinationSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  documentationUrl: 'https://docs.airbyte.com/integrations/destinations/pubsub',
  supported_destination_sync_modes: ['append'],
  connectionSpecification: {
    type: 'object',
    required: [
      'project_id',
      'topic_id',
      'credentials_json',
      'ordering_enabled',
      'batching_enabled',
    ],
    additionalProperties: false,
    properties: {
      project_id: {
        type: 'string',
        minLength: 1,
        description: 'Google Cloud project that contains the Pub/Sub topic.',
      },
      topic_id: {
        type: 'string',
        minLength: 1,
        description: 'Pub/Sub topic that receives records from every configured stream.',
      },
      credentials_json: {
        type: 'string',
        minLength: 1,
        airbyte_secret: true,
        description: 'Google Cloud service-account key serialized as JSON.',
      },
      ordering_enabled: {
        type: 'boolean',
        default: false,
        description: 'Publish messages in order for each stream.',
      },
      batching_enabled: {
        type: 'boolean',
        default: false,
        description: 'Batch messages before publishing them to Pub/Sub.',
      },
      batching_delay_threshold: {
        type: 'integer',
        minimum: 1,
        default: 1,
        description: 'Maximum time in milliseconds to wait before sending a batch.',
      },
      batching_element_count_threshold: {
        type: 'integer',
        minimum: 1,
        default: 1,
        description: 'Maximum number of messages in a batch.',
      },
      batching_request_bytes_threshold: {
        type: 'integer',
        minimum: 1,
        default: 1,
        description: 'Maximum number of bytes in a batch.',
      },
    },
  },
};

/** Publishes each configured stream to a Google Pub/Sub topic. */
export class GooglePubSubDestination implements AirbyteDestination {
  private readonly clientFactory: (options: GooglePubSubClientOptions) => GooglePubSubClient;

  constructor(options: GooglePubSubDestinationOptions = {}) {
    this.clientFactory = options.clientFactory ?? defaultClient;
  }

  spec(): ConnectorSpecification {
    return structuredClone(googlePubSubDestinationSpecification);
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    let client: GooglePubSubClient | undefined;
    try {
      throwIfAborted(signal);
      const settings = parseConfiguration(config);
      client = this.createClient(settings);
      const topic = client.topic(settings.topicId, publishOptions(settings));
      const [exists] = await topic.exists();
      throwIfAborted(signal);
      if (!exists) {
        return { status: 'FAILED', message: 'Google Pub/Sub topic could not be found' };
      }
      return { status: 'SUCCEEDED' };
    } catch (error) {
      throwIfAborted(signal);
      return {
        status: 'FAILED',
        message: error instanceof ConfigurationError
          ? error.message
          : 'Google Pub/Sub destination connection could not be established',
      };
    } finally {
      await client?.close().catch(() => undefined);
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
    const settings = parseConfiguration(config);
    const streams = new Map<string, GooglePubSubDestinationStream>();
    for (const configured of catalog.streams) {
      if (configured.destination_sync_mode !== 'append') {
        throw new ConfigurationError(
          'Google Pub/Sub destination supports append mode for ' + configured.stream.name,
        );
      }
      const key = streamDescriptorKey(configured.stream.name, configured.stream.namespace);
      streams.set(key, { configured });
    }

    let client: GooglePubSubClient | undefined;
    try {
      client = this.createClient(settings);
      const topic = client.topic(settings.topicId, publishOptions(settings));
      const pending: Promise<string>[] = [];
      const maximumPending = settings.batchingEnabled
        ? settings.batchingElementCountThreshold
        : 1;

      const flush = async (): Promise<void> => {
        throwIfAborted(signal);
        await topic.flush();
        const publishes = pending.splice(0, pending.length);
        await Promise.all(publishes);
      };

      for await (const incoming of messages) {
        const message = snapshotDestinationMessage(incoming);
        throwIfAborted(signal);
        if (message.type === 'RECORD') {
          const record = message.record;
          const stream = streams.get(streamDescriptorKey(record.stream, record.namespace));
          if (stream === undefined) {
            throw new ConfigurationError(
              'Google Pub/Sub destination received unconfigured stream ' + record.stream,
            );
          }
          const data = projectAirbyteRecordData(record.data, stream.configured.stream.json_schema);
          const attributes: Record<string, string> = { _stream: record.stream };
          if (record.namespace !== undefined && record.namespace !== null) {
            attributes._namespace = record.namespace;
          }
          const envelope = {
            _airbyte_ab_id: randomUUID(),
            _airbyte_emitted_at: record.emitted_at,
            _airbyte_data: JSON.stringify(data),
          };
          const publish = topic.publishMessage({
            data: Buffer.from(JSON.stringify(envelope)),
            attributes,
            ...(settings.orderingEnabled ? { orderingKey: record.stream } : {}),
          });
          publish.catch(() => undefined);
          pending.push(publish);
          if (pending.length >= maximumPending) await flush();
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
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      if (error instanceof ConfigurationError || error instanceof SyncError) throw error;
      throw new SyncError('Google Pub/Sub destination write could not complete', { cause: error });
    } finally {
      await client?.close().catch(() => undefined);
    }
  }

  private createClient(settings: GooglePubSubConfiguration): GooglePubSubClient {
    return this.clientFactory({
      projectId: settings.projectId,
      credentials: settings.credentials,
    });
  }
}

function parseConfiguration(config: JsonObject): GooglePubSubConfiguration {
  const credentialsJson = requiredString(config, 'credentials_json');
  let parsed: unknown;
  try {
    parsed = JSON.parse(credentialsJson);
  } catch (error) {
    throw new ConfigurationError('Google Pub/Sub credentials_json must contain valid JSON', { cause: error });
  }
  if (!isObject(parsed) || parsed.type !== 'service_account'
    || typeof parsed.client_email !== 'string' || typeof parsed.private_key !== 'string') {
    throw new ConfigurationError('Google Pub/Sub credentials_json must contain a service-account key');
  }

  return {
    projectId: requiredString(config, 'project_id'),
    topicId: requiredString(config, 'topic_id'),
    credentials: parsed as JWTInput,
    orderingEnabled: requiredBoolean(config, 'ordering_enabled'),
    batchingEnabled: requiredBoolean(config, 'batching_enabled'),
    batchingDelayThreshold: positiveInteger(config, 'batching_delay_threshold', 1),
    batchingElementCountThreshold: positiveInteger(config, 'batching_element_count_threshold', 1),
    batchingRequestBytesThreshold: positiveInteger(config, 'batching_request_bytes_threshold', 1),
  };
}

function publishOptions(settings: GooglePubSubConfiguration): GooglePubSubPublishOptions {
  const batching = settings.batchingEnabled
    ? {
      maxMilliseconds: settings.batchingDelayThreshold,
      maxMessages: settings.batchingElementCountThreshold,
      maxBytes: settings.batchingRequestBytesThreshold,
    }
    : { maxMilliseconds: 1, maxMessages: 1, maxBytes: 1 };
  return {
    messageOrdering: settings.orderingEnabled,
    batching,
  };
}

function streamDescriptorKey(name: string, namespace: string | null | undefined): string {
  return JSON.stringify([name, namespace ?? null]);
}

function requiredString(config: JsonObject, name: string): string {
  const value = config[name];
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new ConfigurationError('Google Pub/Sub configuration field ' + name + ' is required');
  }
  return value.trim();
}

function requiredBoolean(config: JsonObject, name: string): boolean {
  const value = config[name];
  if (typeof value !== 'boolean') {
    throw new ConfigurationError('Google Pub/Sub configuration field ' + name + ' must be a boolean');
  }
  return value;
}

function positiveInteger(config: JsonObject, name: string, fallback: number): number {
  const value = config[name];
  if (value === undefined) return fallback;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1) {
    throw new ConfigurationError('Google Pub/Sub configuration field ' + name + ' must be a positive integer');
  }
  return value;
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function throwIfAborted(signal?: AbortSignal): void {
  if (signal?.aborted) throw abortReason(signal);
}

function abortReason(signal: AbortSignal | undefined): Error {
  return signal?.reason instanceof Error ? signal.reason : new Error('Google Pub/Sub operation was aborted');
}
