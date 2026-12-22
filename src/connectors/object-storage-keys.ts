import { ConfigurationError } from '../core/errors.js';
import type { ConfiguredAirbyteStream } from '../protocol/types.js';

const pathVariables = new Set([
  'NAMESPACE', 'STREAM_NAME', 'YEAR', 'MONTH', 'DAY', 'HOUR', 'MINUTE', 'SECOND',
  'MILLISECOND', 'EPOCH', 'UUID', 'SYNC_ID',
]);
const filenameVariables = new Set([
  'date', 'date:yyyy_MM', 'timestamp', 'part_number', 'sync_id', 'sync_uuid', 'format_extension',
]);

export function validateObjectStorageNames(
  streams: ConfiguredAirbyteStream[],
  firstObjectName: (stream: ConfiguredAirbyteStream) => string,
): void {
  const names = new Set<string>();
  for (const stream of streams) {
    const name = firstObjectName(stream);
    if (names.has(name)) {
      throw new ConfigurationError('Multiple streams map to the same destination object path');
    }
    names.add(name);
  }
}

export function validateObjectFilenamePattern(pattern: string): void {
  if (!pattern.includes('{part_number}')) {
    throw new ConfigurationError('file_name_pattern must include {part_number} to keep output files distinct');
  }
  for (const match of pattern.matchAll(/\{([^{}]+)\}/gu)) {
    if (!filenameVariables.has(match[1]!)) {
      throw new ConfigurationError('Unsupported file_name_pattern variable: {' + match[1] + '}');
    }
  }
}

export function validateObjectPathFormat(pattern: string): void {
  if (!pattern.includes('${STREAM_NAME}')) {
    throw new ConfigurationError('path_format must include ${STREAM_NAME} so each stream has its own directory');
  }
  for (const match of pattern.matchAll(/\$\{([^}]+)\}/gu)) {
    if (!pathVariables.has(match[1]!)) {
      throw new ConfigurationError('Unsupported path_format variable: ' + match[1]);
    }
  }
}

export function assertNewObjectKey(uploadedKeys: ReadonlySet<string>, key: string): void {
  if (uploadedKeys.has(key)) {
    throw new ConfigurationError('Multiple output files map to the same destination object path');
  }
}
