import { ConfigurationError, SyncError } from '../core/errors.js';
import { projectAirbyteRecordData } from '../protocol/record-schema.js';
import {
  AIRBYTE_PROTOCOL_VERSION,
  type AirbyteDestination,
  type AirbyteRecordMessage,
  type AirbyteStateMessage,
} from '../protocol/types.js';

/** Drain the interval and resolve only after its writes have committed. */
export type WriteCheckpoint = (records: AsyncIterable<AirbyteRecordMessage>, signal: AbortSignal) => Promise<unknown>;

/** Stream each nonempty interval between STATE messages into a transactional consumer. */
export function checkpointDestination(consume: WriteCheckpoint): AirbyteDestination {
  if (typeof consume !== 'function') {
    throw new ConfigurationError('Expected a checkpoint writer');
  }
  return {
    spec: () => ({
      protocol_version: AIRBYTE_PROTOCOL_VERSION,
      supported_destination_sync_modes: ['append'],
      connectionSpecification: { type: 'object', properties: {}, additionalProperties: false },
    }),
    check: () => ({ status: 'SUCCEEDED' }),
    async *write(_config, catalog, messages, onMessage, signal = new AbortController().signal) {
      signal.throwIfAborted();
      const schemas = new Map(catalog.streams.map(({ stream, destination_sync_mode }) => {
        if (destination_sync_mode !== 'append') {
          throw new ConfigurationError('Checkpoint writers support append mode');
        }
        return [JSON.stringify([stream.name, stream.namespace ?? null]), stream.json_schema];
      }));

      async function* read() {
        for await (const message of messages) {
          signal.throwIfAborted();
          if (message.type === 'RECORD') {
            const { record } = message;
            const schema = schemas.get(JSON.stringify([record.stream, record.namespace ?? null]));
            if (!schema) {
              throw new SyncError(`Unexpected checkpoint stream ${record.stream}`);
            }
            yield {
              type: 'RECORD' as const,
              record: { ...record, data: projectAirbyteRecordData(record.data, schema) },
            };
          } else if (message.type === 'STATE') {
            yield message;
          } else {
            await onMessage?.(message);
          }
          signal.throwIfAborted();
        }
        signal.throwIfAborted();
      }

      const input = read();
      for await (const first of input) {
        signal.throwIfAborted();
        if (first.type === 'STATE') {
          yield first.state;
          continue;
        }
        let state: AirbyteStateMessage | undefined;
        let drained = false;
        // Only the consumer pulls more records. Stop at STATE so the next interval
        // cannot start until this commit and its acknowledgement both succeed.
        const records = (async function* () {
          yield first.record;
          for (;;) {
            const item = await input.next();
            if (item.done) {
              break;
            }
            if (item.value.type === 'STATE') {
              state = item.value.state;
              break;
            }
            yield item.value.record;
          }
          drained = true;
        })();
        try {
          await consume(records, signal);
          if (!drained) {
            signal.throwIfAborted();
            throw new SyncError('Checkpoint writer finished before consuming all records');
          }
        } finally {
          await records.return(undefined);
        }
        signal.throwIfAborted();
        if (state) {
          yield state;
        }
      }
    },
  };
}
