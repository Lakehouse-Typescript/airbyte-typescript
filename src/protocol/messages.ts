import { createRequire } from 'node:module';
import { readFileSync } from 'node:fs';
import type { AnySchema, ValidateFunction } from 'ajv';
import { parse as parseYaml } from 'yaml';
import { ProtocolError } from '../core/errors.js';
import { jsonValueError } from '../core/json-value.js';
import type {
  AirbyteCatalog,
  AirbyteConnectionStatus,
  AirbyteMessage,
  AirbyteMessageType,
  AirbyteStateMessage,
  AirbyteSource,
  ConfiguredAirbyteCatalog,
  ConnectorSpecification,
  DestinationCatalog,
  JsonObject,
} from './types.js';

const require = createRequire(import.meta.url);
const Ajv = require('ajv') as typeof import('ajv').default;
const addFormats = require('ajv-formats') as typeof import('ajv-formats').default;
const protocolValidators = createProtocolValidators();
const validateProtocolMessage = protocolValidators.message;
const validateConfiguredCatalog = protocolValidators.configuredCatalog;
const validateDestinationCatalog = protocolValidators.destinationCatalog;
const messagePayloadFields: Record<AirbyteMessageType, string> = {
  RECORD: 'record',
  STATE: 'state',
  LOG: 'log',
  SPEC: 'spec',
  CONNECTION_STATUS: 'connectionStatus',
  CATALOG: 'catalog',
  TRACE: 'trace',
  CONTROL: 'control',
  DESTINATION_CATALOG: 'destination_catalog',
};
const messagePayloadFieldNames = Object.values(messagePayloadFields);

export function assertAirbyteMessage(value: unknown, label = 'Value'): asserts value is AirbyteMessage {
  const jsonError = jsonValueError(value);
  if (jsonError !== undefined) throw new ProtocolError(`${label}: ${jsonError}`);
  if (!isProtocolEnvelope(value)) {
    throw new ProtocolError(`${label} is not a recognized AirbyteMessage envelope`);
  }
}

export function isAirbyteMessage(value: unknown): value is AirbyteMessage {
  return jsonValueError(value) === undefined && isProtocolEnvelope(value);
}

function isProtocolEnvelope(value: unknown): value is AirbyteMessage {
  if (!isObject(value) || !validateProtocolMessage(value)) return false;
  const message = value as Record<string, unknown>;
  const expectedPayloadField = messagePayloadFields[message.type as AirbyteMessageType];
  if (expectedPayloadField === undefined) return false;
  if (!Object.hasOwn(message, expectedPayloadField)) return false;
  if (messagePayloadFieldNames.some((field) => (
    field !== expectedPayloadField && Object.hasOwn(message, field)
      && message[field] !== undefined && message[field] !== null
  ))) return false;

  switch (message.type as AirbyteMessageType) {
    case 'RECORD':
      return isObject(message.record);
    case 'STATE':
      return isObject(message.state)
        && (message.state.type !== 'STREAM' || isObject(message.state.stream))
        && (message.state.type !== 'GLOBAL' || isObject(message.state.global));
    case 'LOG':
      return isObject(message.log);
    case 'SPEC':
      return isObject(message.spec);
    case 'CONNECTION_STATUS':
      return isObject(message.connectionStatus);
    case 'CATALOG':
      return isObject(message.catalog);
    case 'TRACE':
      return isObject(message.trace);
    case 'CONTROL':
      return isObject(message.control);
    case 'DESTINATION_CATALOG':
      return isObject(message.destination_catalog);
    default:
      return false;
  }
}

export function isAirbyteMessageType(value: unknown): value is AirbyteMessageType {
  return typeof value === 'string' && Object.hasOwn(messagePayloadFields, value);
}

export function assertConfiguredAirbyteCatalog(
  value: unknown,
  label = 'Configured catalog',
): asserts value is ConfiguredAirbyteCatalog {
  if (!isConfiguredAirbyteCatalog(value)) {
    const jsonError = jsonValueError(value);
    if (jsonError !== undefined) throw new ProtocolError(`${label}: ${jsonError}`);
    throw new ProtocolError(`${label} is not a valid ConfiguredAirbyteCatalog`);
  }
}

export function isConfiguredAirbyteCatalog(value: unknown): value is ConfiguredAirbyteCatalog {
  return jsonValueError(value) === undefined && isObject(value) && validateConfiguredCatalog(value);
}

export function assertDestinationCatalog(
  value: unknown,
  label = 'Destination catalog',
): asserts value is DestinationCatalog {
  const jsonError = jsonValueError(value);
  if (jsonError !== undefined) throw new ProtocolError(`${label}: ${jsonError}`);
  if (!isObject(value) || !validateDestinationCatalog(value)) {
    throw new ProtocolError(`${label} is not a valid DestinationCatalog`);
  }
}

export function parseAirbyteStateMessages(value: unknown): AirbyteStateMessage[] {
  const jsonError = jsonValueError(value);
  if (jsonError !== undefined) throw new TypeError(`State input: ${jsonError}`);
  const pending: unknown[] = [value];
  const states: AirbyteStateMessage[] = [];
  while (pending.length > 0) {
    const current = pending.pop();
    if (Array.isArray(current)) {
      for (let index = current.length - 1; index >= 0; index -= 1) {
        pending.push(current[index]);
      }
      continue;
    }
    if (isAirbyteMessage(current)) {
      if (current.type !== 'STATE') throw new TypeError(`State input contains a ${current.type} message`);
      states.push(current.state);
      continue;
    }
    if (isObject(current)) {
      if (!isAirbyteMessage({ type: 'STATE', state: current })) {
        throw new TypeError('State input must be a valid Airbyte state object or an AirbyteMessage envelope');
      }
      states.push(current as AirbyteStateMessage);
      continue;
    }
    throw new TypeError('State input must be an Airbyte state object or an array of state objects');
  }
  return states;
}

function createProtocolValidators(): {
  message: ValidateFunction;
  configuredCatalog: ValidateFunction;
  destinationCatalog: ValidateFunction;
} {
  const protocolSchema: unknown = parseYaml(readFileSync(
    new URL('../../spec/airbyte_protocol_v0.yaml', import.meta.url),
    'utf8',
  ));
  if (!isObject(protocolSchema)
    || typeof protocolSchema.$schema !== 'string'
    || !isObject(protocolSchema.definitions)
    || !isObject(protocolSchema.definitions.AirbyteMessage)
    || !isObject(protocolSchema.definitions.ConfiguredAirbyteCatalog)
    || !isObject(protocolSchema.definitions.ConfiguredAirbyteStream)
    || !isObject(protocolSchema.definitions.DestinationCatalog)) {
    throw new Error('The bundled Airbyte protocol schema does not define required catalog messages');
  }

  allowNullInProtocolFields(protocolSchema.definitions);
  for (const property of ['generation_id', 'minimum_generation_id', 'sync_id']) {
    allowNullProperty(protocolSchema.definitions.ConfiguredAirbyteStream, property);
  }

  const validator = new Ajv({ allErrors: false, ownProperties: true, strict: false });
  addFormats(validator);
  const compile = (definition: string): ValidateFunction => validator.compile({
    $schema: protocolSchema.$schema,
    definitions: protocolSchema.definitions,
    $ref: `#/definitions/${definition}`,
  } as AnySchema);
  return {
    message: compile('AirbyteMessage'),
    configuredCatalog: compile('ConfiguredAirbyteCatalog'),
    destinationCatalog: compile('DestinationCatalog'),
  };
}

function allowNullInProtocolFields(definitions: Record<string, unknown>): void {
  const nullableMessagePayloads = [
    'log',
    'spec',
    'connectionStatus',
    'catalog',
    'record',
    'state',
    'trace',
    'control',
    'destination_catalog',
  ];
  for (const property of nullableMessagePayloads) {
    allowNullProperty(definitions.AirbyteMessage, property);
  }

  allowNullProperty(definitions.AirbyteStateMessage, 'stream');
  allowNullProperty(definitions.AirbyteStateMessage, 'global');
  allowNullProperty(definitions.AirbyteStateMessage, 'data');
  allowNullProperty(definitions.AirbyteStateMessage, 'sourceStats');
  allowNullProperty(definitions.AirbyteStateMessage, 'destinationStats');
  allowNullProperty(definitions.AirbyteStateStream, 'stream_state');
  allowNullProperty(definitions.AirbyteGlobalState, 'shared_state');
  allowNullProperty(definitions.AirbyteRecordMessage, 'namespace');
  allowNullProperty(definitions.StreamDescriptor, 'namespace');
  allowNullProperty(definitions.AirbyteEstimateTraceMessage, 'namespace');
  allowNullProperty(definitions.AirbyteStream, 'namespace');
  allowNullDefinition(definitions.AirbyteStateBlob);
}

function allowNullProperty(definition: unknown, property: string): void {
  if (!isObject(definition) || !isObject(definition.properties)) return;
  const propertySchema = definition.properties[property];
  if (!isObject(propertySchema)) return;

  if (typeof propertySchema.type === 'string') {
    propertySchema.type = [propertySchema.type, 'null'];
  } else if (typeof propertySchema.$ref === 'string') {
    definition.properties[property] = { anyOf: [propertySchema, { type: 'null' }] };
  }
}

function allowNullDefinition(definition: unknown): void {
  if (!isObject(definition) || typeof definition.type !== 'string') return;
  definition.type = [definition.type, 'null'];
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

export function asJsonObject(value: unknown, label: string): JsonObject {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new TypeError(`${label} must be a JSON object`);
  }
  return value as JsonObject;
}

export function specEnvelope(spec: ConnectorSpecification): AirbyteMessage {
  return { type: 'SPEC', spec };
}

export function checkEnvelope(connectionStatus: AirbyteConnectionStatus): AirbyteMessage {
  return { type: 'CONNECTION_STATUS', connectionStatus };
}

export function catalogEnvelope(catalog: AirbyteCatalog): AirbyteMessage {
  return { type: 'CATALOG', catalog };
}

export function destinationCatalogEnvelope(destination_catalog: DestinationCatalog): AirbyteMessage {
  return { type: 'DESTINATION_CATALOG', destination_catalog };
}

export function stateEnvelope(state: AirbyteStateMessage): AirbyteMessage {
  return { type: 'STATE', state };
}

export function logEnvelope(message: string, level: 'ERROR' | 'INFO' | 'WARN' = 'INFO'): AirbyteMessage {
  return { type: 'LOG', log: { level, message } };
}

export function isSource(value: unknown): value is AirbyteSource {
  if (typeof value !== 'object' || value === null) return false;
  const candidate = value as Partial<AirbyteSource>;
  return typeof candidate.spec === 'function'
    && typeof candidate.check === 'function'
    && typeof candidate.discover === 'function'
    && typeof candidate.read === 'function';
}
