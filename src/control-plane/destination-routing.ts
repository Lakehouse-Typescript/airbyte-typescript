import type {
  AirbyteRecordMessage,
  ConfiguredAirbyteCatalog,
  ConfiguredAirbyteStream,
  StreamDescriptor,
} from '../protocol/types.js';
import type { NamespaceDefinition } from './types.js';

export interface DestinationRoutingOptions {
  namespaceDefinition: NamespaceDefinition;
  namespaceFormat?: string;
  prefix: string;
}

export interface DestinationRoutingPlan {
  catalog: ConfiguredAirbyteCatalog;
  requiresTransform: boolean;
  transformRecord(record: AirbyteRecordMessage): AirbyteRecordMessage;
}

export function createDestinationRoutingPlan(
  catalog: ConfiguredAirbyteCatalog,
  options: DestinationRoutingOptions,
): DestinationRoutingPlan {
  const targets = new Map<string, { name: string; namespace: string | null }>();
  const outputStreams: ConfiguredAirbyteStream[] = [];
  const destinationStreamKeys = new Set<string>();
  const destinationObjectKeys = new Set<string>();
  let requiresTransform = false;

  for (const configured of catalog.streams) {
    const sourceName = configured.stream.name;
    const sourceNamespace = configured.stream.namespace ?? null;
    const { name: destinationName, namespace: destinationNamespace } = destinationStream(configured.stream, options);
    if (destinationName !== sourceName || destinationNamespace !== sourceNamespace) requiresTransform = true;
    const destinationKey = streamKey(destinationName, destinationNamespace);
    const objectName = configured.destination_object_name ?? destinationName;
    const objectKey = streamKey(objectName, destinationNamespace);
    if (destinationStreamKeys.has(destinationKey) || destinationObjectKeys.has(objectKey)) {
      throw new Error(`Multiple source streams map to destination stream ${objectName}`);
    }
    destinationStreamKeys.add(destinationKey);
    destinationObjectKeys.add(objectKey);
    targets.set(streamKey(sourceName, sourceNamespace), {
      name: destinationName,
      namespace: destinationNamespace,
    });

    outputStreams.push({
      ...configured,
      stream: {
        ...configured.stream,
        name: destinationName,
        namespace: destinationNamespace,
      },
    });
  }

  return {
    catalog: { ...catalog, streams: outputStreams },
    requiresTransform,
    transformRecord(record) {
      const target = targets.get(streamKey(record.stream, record.namespace ?? null));
      if (!target) return record;
      return {
        ...record,
        stream: target.name,
        namespace: target.namespace,
      };
    },
  };
}

export function assertSelectedDestinationRoutesUnique(
  catalog: ConfiguredAirbyteCatalog,
  options: DestinationRoutingOptions,
  selected: StreamDescriptor[],
  destinationObjectKey?: (stream: ConfiguredAirbyteStream) => string,
): void {
  const selectedKeys = new Set(selected.map((stream) => streamKey(stream.name, stream.namespace ?? null)));
  const targets = new Map<string, boolean>();
  for (const configured of catalog.streams) {
    const { stream } = configured;
    const target = destinationStream(stream, options);
    const isSelected = selectedKeys.has(streamKey(stream.name, stream.namespace ?? null));
    const objectName = configured.destination_object_name ?? target.name;
    const keys = [
      JSON.stringify(['stream', target.name, target.namespace]),
      JSON.stringify(['object', objectName, target.namespace]),
    ];
    if (destinationObjectKey !== undefined) {
      keys.push(JSON.stringify(['destination', destinationObjectKey({
        ...configured, stream: { ...stream, name: target.name, namespace: target.namespace },
      })]));
    }
    for (const key of keys) {
      const previous = targets.get(key);
      if (previous !== undefined && (previous || isSelected)) {
        throw new Error(`Multiple source streams map to destination stream ${objectName}`);
      }
      targets.set(key, isSelected);
    }
  }
}

function destinationStream(stream: StreamDescriptor, options: DestinationRoutingOptions): { name: string; namespace: string | null } {
  return { name: options.prefix + stream.name, namespace: resolveNamespace(stream.namespace ?? null, options) };
}

function resolveNamespace(
  sourceNamespace: string | null,
  options: DestinationRoutingOptions,
): string | null {
  if (options.namespaceDefinition === 'source') return sourceNamespace;
  if (options.namespaceDefinition === 'destination') return null;
  const format = options.namespaceFormat?.trim() ?? '';
  if (format.length === 0) return null;
  return format.replaceAll('${SOURCE_NAMESPACE}', sourceNamespace ?? '');
}

function streamKey(name: string, namespace: string | null): string {
  return JSON.stringify([name, namespace]);
}
