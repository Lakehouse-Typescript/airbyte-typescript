import type { AirbyteStream, ConfiguredAirbyteCatalog } from '../protocol/types.js';
import type { ConnectionConfigurations, ConnectionStreamConfiguration } from './types.js';

export function findStreamConfiguration(
  configurations: ConnectionConfigurations | undefined,
  catalog: ConfiguredAirbyteCatalog,
  stream: AirbyteStream,
  error: (message: string) => Error,
): ConnectionStreamConfiguration | undefined {
  const matches: ConnectionStreamConfiguration[] = [];
  for (const configuration of configurations?.streams ?? []) {
    if ((configuration.name ?? configuration.streamName) !== stream.name) continue;
    const qualified = Object.hasOwn(configuration, 'namespace') || Object.hasOwn(configuration, 'streamNamespace');
    const namespace = Object.hasOwn(configuration, 'namespace') ? configuration.namespace : configuration.streamNamespace;
    if (!qualified && catalog.streams.filter((entry) => entry.stream.name === stream.name).length > 1) {
      throw error(`Stream ${stream.name} has multiple namespaces; specify namespace`);
    }
    if (!qualified || (namespace ?? null) === (stream.namespace ?? null)) matches.push(configuration);
  }
  if (matches.length > 1) throw error(`Stream ${stream.name} appears more than once in configurations.streams`);
  return matches[0];
}
