import {
  constants,
  createCipheriv,
  createHash,
  createPublicKey,
  publicEncrypt,
  randomBytes,
} from 'node:crypto';
import type {
  AirbyteRecordMessage,
  ConfiguredAirbyteCatalog,
  ConfiguredAirbyteStream,
  JsonObject,
  JsonValue,
} from '../protocol/types.js';
import type { ConnectionConfigurations } from './types.js';
import { findStreamConfiguration } from './stream-configuration-match.js';
import { declaredStreamFields, mapStreamSchema } from './stream-schema-mapper.js';
import { schemaTypeNames } from '../protocol/schema-fields.js';
import { schemaAllowsPath } from '../protocol/schema-path.js';
import { preserveSchemaReferences, SchemaProjectionError } from '../protocol/schema-projection.js';
import { StreamMapperError } from '../error-definitions.js';


export { StreamMapperError } from '../error-definitions.js';

export interface CompiledStreamMapperPlan {
  destinationCatalog: ConfiguredAirbyteCatalog;
  transformRecord(record: AirbyteRecordMessage): AirbyteRecordMessage | undefined;
}

export type MapperSecretResolver = (coordinate: string) => string | undefined;

type MapperOperation =
  | { kind: 'hashing'; targetField: string; outputField: string; method: string }
  | { kind: 'encryption'; targetField: string; outputField: string; config: JsonObject }
  | { kind: 'field-filtering'; targetField: string }
  | { kind: 'field-renaming'; targetField: string; outputField: string }
  | { kind: 'row-filtering'; conditions: RowCondition };

type RowCondition =
  | { type: 'EQUAL'; fieldName: string; comparisonValue: string }
  | { type: 'AND' | 'OR' | 'NOT'; conditions: RowCondition[] };

const mapperNames = new Set([
  'encryption',
  'field-filtering',
  'field-renaming',
  'hashing',
  'row-filtering',
]);
const hashingMethods = new Set(['MD2', 'MD5', 'SHA-1', 'SHA-224', 'SHA-256', 'SHA-384', 'SHA-512']);
const aesModes = new Set(['CBC', 'CFB', 'OFB', 'CTR', 'GCM', 'ECB']);
const aesPaddings = new Set(['NoPadding', 'PKCS5Padding']);

export function compileStreamMappers(
  catalog: ConfiguredAirbyteCatalog,
  configurations?: ConnectionConfigurations,
  resolveSecret?: MapperSecretResolver,
): CompiledStreamMapperPlan {
  const destinationCatalog = structuredClone(catalog);
  const operationsByStream = new Map<string, MapperOperation[]>();
  const keyedCdcStreams = new Set<string>();

  for (const configuredStream of destinationCatalog.streams) {
    if (isKeyedCdcStream(configuredStream)) {
      keyedCdcStreams.add(streamKey(configuredStream.stream.name, configuredStream.stream.namespace));
    }
    const streamConfiguration = findStreamConfiguration(
      configurations, destinationCatalog, configuredStream.stream, (message) => new StreamMapperError(message),
    );
    const rawMappers = streamConfiguration?.mappers ?? configuredStream.mappers;
    const mapperList = readMapperList(rawMappers, configuredStream.stream.name);
    const operations = mapperList.map((mapper, index) => (
      compileMapper(mapper, configuredStream.stream.name, index, resolveSecret)
    ));
    const originalSchema = configuredStream.stream.json_schema;
    try {
      for (const operation of operations) applySchemaMapper(configuredStream, operation, originalSchema);
      if (configuredStream.stream.json_schema !== originalSchema) {
        configuredStream.stream.json_schema = preserveSchemaReferences(configuredStream.stream.json_schema, originalSchema);
      }
    } catch (error) {
      if (error instanceof SchemaProjectionError) {
        throw new StreamMapperError(`Cannot map schema for stream ${configuredStream.stream.name}: ${error.message}`, { cause: error });
      }
      throw error;
    }
    if (operations.length > 0) {
      operationsByStream.set(streamKey(configuredStream.stream.name, configuredStream.stream.namespace), operations);
      configuredStream.mappers = mapperList;
    }
  }

  return {
    destinationCatalog,
    transformRecord(record) {
      const operations = operationsByStream.get(streamKey(record.stream, record.namespace));
      if (!operations) return record;
      const keyedCdc = keyedCdcStreams.has(streamKey(record.stream, record.namespace));
      const data = structuredClone(record.data);
      for (const operation of operations) {
        if (operation.kind === 'row-filtering') {
          if (keyedCdc) {
            // Deletes and truncates must reach the destination even when filter fields are absent.
            if (data._ab_cdc_truncate === true || data._ab_cdc_deleted_at != null) continue;
            if (!hasConditionFields(operation.conditions, data)) {
              throw new StreamMapperError(`CDC row filter for stream ${record.stream} requires its fields on live records`);
            }
            if (!evaluateCondition(operation.conditions, data)) {
              const timestamp = data._ab_cdc_updated_at;
              if (typeof timestamp !== 'string' || timestamp.length === 0) {
                throw new StreamMapperError(`CDC row filter for stream ${record.stream} requires an update timestamp`);
              }
              // A previously matching row may already exist at the destination.
              data._ab_cdc_deleted_at = timestamp;
            }
          } else if (!evaluateCondition(operation.conditions, data)) return undefined;
          continue;
        }
        applyRecordMapper(operation, data);
      }
      return { ...record, data };
    },
  };
}

function isKeyedCdcStream(stream: ConfiguredAirbyteStream): boolean {
  const keyed = stream.destination_sync_mode === 'append_dedup'
    || stream.destination_sync_mode === 'update' || stream.destination_sync_mode === 'soft_delete';
  const schema = stream.stream.json_schema;
  const fields = declaredStreamFields(schema, schema);
  return keyed && fields.has('_ab_cdc_deleted_at') && fields.has('_ab_cdc_updated_at');
}

function readMapperList(value: unknown, streamName: string): JsonObject[] {
  if (value === undefined) return [];
  if (!Array.isArray(value)) throw new StreamMapperError(`Mappers for stream ${streamName} must be an array`);
  return value.map((mapper, index) => {
    if (!isObject(mapper)) {
      throw new StreamMapperError(`Mapper ${index} for stream ${streamName} must be an object`);
    }
    return mapper;
  });
}

function compileMapper(
  mapper: JsonObject,
  streamName: string,
  index: number,
  resolveSecret?: MapperSecretResolver,
): MapperOperation {
  const location = `Mapper ${index} for stream ${streamName}`;
  let nameValue = mapper.name ?? mapper.type;
  let rawConfiguration = mapper.config
    ?? mapper.mapperConfiguration
    ?? mapper.mapper_configuration
    ?? mapper.configuration;

  if (typeof nameValue !== 'string') {
    const wrapper = Object.entries(mapper).find(([key, value]) => mapperNames.has(normalizeMapperName(key)) && isObject(value));
    if (wrapper) {
      nameValue = wrapper[0];
      rawConfiguration = wrapper[1];
    }
  }
  if (typeof nameValue !== 'string') throw new StreamMapperError(`${location} needs a mapper name`);
  const name = normalizeMapperName(nameValue);
  if (!mapperNames.has(name)) throw new StreamMapperError(`${location} uses unsupported mapper ${nameValue}`);

  let configuration = rawConfiguration === undefined
    ? envelopeConfiguration(mapper)
    : requireObject(rawConfiguration, `${location} configuration must be an object`);
  const nestedConfiguration = Object.entries(configuration).find(([key, value]) => (
    normalizeMapperName(key) === name && isObject(value)
  ));
  if (nestedConfiguration) configuration = nestedConfiguration[1] as JsonObject;
  if (isObject(configuration.config)) configuration = configuration.config;

  if (name === 'field-renaming') {
    return {
      kind: name,
      targetField: requiredString(configuration, 'originalFieldName', 'original_field_name', location),
      outputField: requiredString(configuration, 'newFieldName', 'new_field_name', location),
    };
  }
  if (name === 'field-filtering') {
    return {
      kind: name,
      targetField: requiredString(configuration, 'targetField', 'target_field', location),
    };
  }
  if (name === 'hashing') {
    const targetField = requiredString(configuration, 'targetField', 'target_field', location);
    const method = optionalString(configuration, 'method', 'method') ?? 'SHA-256';
    if (!hashingMethods.has(method)) throw new StreamMapperError(`${location} uses unsupported hashing method ${method}`);
    const suffix = optionalString(configuration, 'fieldNameSuffix', 'field_name_suffix') ?? '_hashed';
    return { kind: name, targetField, outputField: targetField + suffix, method };
  }
  if (name === 'encryption') {
    const targetField = requiredString(configuration, 'targetField', 'target_field', location);
    const suffix = optionalString(configuration, 'fieldNameSuffix', 'field_name_suffix') ?? '';
    const encryptionConfiguration = hydrateEncryptionConfiguration(
      unwrapEncryptionConfiguration(configuration),
      location,
      resolveSecret,
    );
    validateEncryptionConfiguration(encryptionConfiguration, location);
    return {
      kind: name,
      targetField,
      outputField: targetField + suffix,
      config: encryptionConfiguration,
    };
  }
  return {
    kind: 'row-filtering',
    conditions: compileCondition(configuration.conditions, `${location} conditions`),
  };
}

function hydrateEncryptionConfiguration(
  configuration: JsonObject,
  location: string,
  resolveSecret: MapperSecretResolver | undefined,
): JsonObject {
  const value = configuration.key;
  if (!isObject(value) || typeof value._secret !== 'string' || !resolveSecret) return configuration;
  const key = resolveSecret(value._secret);
  if (key === undefined) {
    throw new StreamMapperError(`${location} encryption key secret coordinate was not found`);
  }
  return { ...configuration, key };
}

function envelopeConfiguration(mapper: JsonObject): JsonObject {
  const { name: _name, type: _type, id: _id, documentationUrl: _documentationUrl, ...configuration } = mapper;
  return configuration;
}

function unwrapEncryptionConfiguration(configuration: JsonObject): JsonObject {
  const nested = configuration.config;
  if (isObject(nested)) return nested;
  return configuration;
}

function compileCondition(value: unknown, location: string): RowCondition {
  const condition = requireObject(value, `${location} must be an object`);
  const rawType = condition.type;
  if (typeof rawType !== 'string') throw new StreamMapperError(`${location}.type must be a string`);
  const type = rawType.toUpperCase();
  if (type === 'EQUAL') {
    const comparisonValue = readAliased(condition, 'comparisonValue', 'comparison_value');
    if (typeof comparisonValue !== 'string') {
      throw new StreamMapperError(`${location}.comparisonValue must be a string`);
    }
    return {
      type,
      fieldName: requiredString(condition, 'fieldName', 'field_name', location),
      comparisonValue,
    };
  }
  if (type === 'AND' || type === 'OR' || type === 'NOT') {
    if (!Array.isArray(condition.conditions)) {
      throw new StreamMapperError(`${location}.conditions must be an array`);
    }
    return {
      type,
      conditions: condition.conditions.map((nested, index) => compileCondition(nested, `${location}.conditions[${index}]`)),
    };
  }
  throw new StreamMapperError(`${location} uses unsupported operation ${rawType}`);
}

function applySchemaMapper(stream: ConfiguredAirbyteStream, operation: MapperOperation, root: JsonObject): void {
  if (operation.kind === 'row-filtering') return;
  const outputField = operation.kind === 'field-filtering' ? undefined : operation.outputField;
  const oldField = operation.targetField;
  if (isKeyedCdcStream(stream) && (oldField.startsWith('_ab_cdc_') || outputField?.startsWith('_ab_cdc_'))) {
    throw new StreamMapperError(`Cannot map CDC control field ${oldField} in stream ${stream.stream.name}`);
  }
  const requiresPrimaryKey = stream.destination_sync_mode === 'append_dedup'
    || stream.destination_sync_mode === 'update' || stream.destination_sync_mode === 'soft_delete';
  const primaryKeys = stream.primary_key?.length ? stream.primary_key : stream.stream.source_defined_primary_key;
  if (requiresPrimaryKey && primaryKeys?.some((path) => path[0] === oldField)
    && (operation.kind === 'field-filtering' || operation.kind === 'encryption')) {
    throw new StreamMapperError(`Cannot ${operation.kind === 'field-filtering' ? 'remove' : 'encrypt'} primary key field ${oldField} in stream ${stream.stream.name}`);
  }
  const schema = stream.stream.json_schema;
  const fields = declaredStreamFields(schema, root);
  if (fields.size > 0 && !fields.has(oldField)) {
    throw new StreamMapperError(`Field ${oldField} was not found in stream ${stream.stream.name}`);
  }
  if (fields.size === 0 && !schemaAllowsPath(schema, [oldField])) {
    throw new StreamMapperError(`Field ${oldField} was not found in stream ${stream.stream.name}`);
  }
  if (outputField && outputField !== oldField && fields.has(outputField)) {
    throw new StreamMapperError(`Field ${outputField} already exists in stream ${stream.stream.name}`);
  }

  const changesType = operation.kind === 'hashing' || operation.kind === 'encryption';
  stream.stream.json_schema = mapStreamSchema(schema, root, oldField, outputField, changesType, (property) => {
    if (!changesType) return property;
    const types = schemaTypeNames(property, root);
    return { type: types === undefined || types.includes('null') ? ['null', 'string'] : 'string' };
  });

  const cursorField = updateSimpleField(stream.cursor_field, oldField, outputField);
  if (cursorField === undefined) delete stream.cursor_field;
  else stream.cursor_field = cursorField;
  const primaryKey = updateNestedField(stream.primary_key, oldField, outputField);
  if (primaryKey === undefined) delete stream.primary_key;
  else stream.primary_key = primaryKey;
  const defaultCursorField = updateSimpleField(stream.stream.default_cursor_field, oldField, outputField);
  if (defaultCursorField === undefined) delete stream.stream.default_cursor_field;
  else stream.stream.default_cursor_field = defaultCursorField;
  const sourcePrimaryKey = updateNestedField(
    stream.stream.source_defined_primary_key,
    oldField,
    outputField,
  );
  if (sourcePrimaryKey === undefined) delete stream.stream.source_defined_primary_key;
  else stream.stream.source_defined_primary_key = sourcePrimaryKey;
}

function updateSimpleField(
  fields: string[] | undefined,
  oldField: string,
  outputField: string | undefined,
): string[] | undefined {
  if (!fields?.length || fields[0] !== oldField) return fields;
  return outputField === undefined ? undefined : [outputField, ...fields.slice(1)];
}

function updateNestedField(
  paths: string[][] | undefined,
  oldField: string,
  outputField: string | undefined,
): string[][] | undefined {
  if (!paths) return undefined;
  if (outputField === undefined && paths.some((path) => path[0] === oldField)) return undefined;
  const next = paths.map((path) => path[0] === oldField && outputField !== undefined
    ? [outputField, ...path.slice(1)] : path);
  return next.length > 0 ? next : undefined;
}

function applyRecordMapper(operation: Exclude<MapperOperation, { kind: 'row-filtering' }>, data: JsonObject): void {
  const target = operation.targetField;
  if (!Object.hasOwn(data, target)) return;
  const inputValue = data[target];
  if (inputValue === undefined) return;
  if (operation.kind === 'field-filtering') {
    delete data[target];
    return;
  }

  const output = operation.outputField;
  if (output !== target && Object.hasOwn(data, output)) {
    throw new StreamMapperError(`Field ${output} already exists in record while mapping ${target}`);
  }
  let outputValue: JsonValue;
  if (inputValue === null || operation.kind === 'field-renaming') {
    outputValue = inputValue;
  } else if (operation.kind === 'hashing') {
    try {
      outputValue = createHash(nodeHashName(operation.method))
        .update(Buffer.from(valueAsString(inputValue), 'utf8'))
        .digest('hex');
    } catch (error) {
      if (operation.method === 'MD2') {
        outputValue = md2(valueAsString(inputValue));
      } else {
        throw new StreamMapperError(`Unable to hash field ${target}`, { cause: error });
      }
    }
  } else {
    outputValue = encryptValue(valueAsString(inputValue), operation.config);
  }
  Object.defineProperty(data, output, { value: outputValue, enumerable: true, configurable: true, writable: true });
  if (output !== target) delete data[target];
}

function evaluateCondition(condition: RowCondition, data: JsonObject): boolean {
  if (condition.type === 'EQUAL') {
    if (!Object.hasOwn(data, condition.fieldName)) return false;
    const value = data[condition.fieldName];
    return value !== null
      && (typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean')
      && String(value) === condition.comparisonValue;
  }
  if (condition.type === 'AND') return condition.conditions.every((nested) => evaluateCondition(nested, data));
  if (condition.type === 'OR') return condition.conditions.some((nested) => evaluateCondition(nested, data));
  return condition.conditions.every((nested) => !evaluateCondition(nested, data));
}

function hasConditionFields(condition: RowCondition, data: JsonObject): boolean {
  if (condition.type === 'EQUAL') return Object.hasOwn(data, condition.fieldName);
  return condition.conditions.every((nested) => hasConditionFields(nested, data));
}

function validateEncryptionConfiguration(configuration: JsonObject, location: string): void {
  const algorithm = requiredString(configuration, 'algorithm', 'algorithm', location).toUpperCase();
  if (algorithm === 'RSA') {
    const publicKey = requiredString(configuration, 'publicKey', 'public_key', location);
    try {
      const key = createPublicKey({ key: hexBuffer(publicKey, 'RSA public key'), format: 'der', type: 'spki' });
      publicEncrypt({ key, padding: constants.RSA_PKCS1_PADDING }, Buffer.from('sample data'));
    } catch (error) {
      throw new StreamMapperError(`${location} has an invalid RSA public key`, { cause: error });
    }
    return;
  }
  if (algorithm !== 'AES') throw new StreamMapperError(`${location} uses unsupported encryption algorithm ${algorithm}`);
  const mode = requiredString(configuration, 'mode', 'mode', location).toUpperCase();
  const padding = requiredString(configuration, 'padding', 'padding', location);
  if (!aesModes.has(mode)) throw new StreamMapperError(`${location} uses unsupported AES mode ${mode}`);
  if (!aesPaddings.has(padding)) throw new StreamMapperError(`${location} uses unsupported AES padding ${padding}`);
  if (mode === 'GCM' && padding !== 'NoPadding') {
    throw new StreamMapperError(`${location} requires NoPadding with AES GCM`);
  }
  const key = encryptionKey(configuration.key, location, true);
  if (!key) return;
  if (![16, 24, 32].includes(key.length)) throw new StreamMapperError(`${location} AES key must contain 16, 24, or 32 bytes`);
  try {
    const cipher = createCipheriv(aesCipherName(mode, key.length), key, mode === 'ECB' ? null : Buffer.alloc(16));
    cipher.setAutoPadding(padding === 'PKCS5Padding');
    cipher.update(Buffer.from('sample data'));
    cipher.final();
  } catch (error) {
    throw new StreamMapperError(`${location} has incompatible AES parameters`, { cause: error });
  }
}

function encryptValue(value: string, configuration: JsonObject): string {
  const algorithm = requiredString(configuration, 'algorithm', 'algorithm', 'encryption mapper').toUpperCase();
  if (algorithm === 'RSA') {
    const publicKey = requiredString(configuration, 'publicKey', 'public_key', 'encryption mapper');
    const key = createPublicKey({ key: hexBuffer(publicKey, 'RSA public key'), format: 'der', type: 'spki' });
    return publicEncrypt({ key, padding: constants.RSA_PKCS1_PADDING }, Buffer.from(value, 'utf8')).toString('hex');
  }
  const mode = requiredString(configuration, 'mode', 'mode', 'encryption mapper').toUpperCase();
  const padding = requiredString(configuration, 'padding', 'padding', 'encryption mapper');
  const key = encryptionKey(configuration.key, 'encryption mapper', false);
  if (!key) throw new StreamMapperError('Encryption key secret reference must be hydrated before sync');
  const iv = randomBytes(16);
  const cipher = createCipheriv(aesCipherName(mode, key.length), key, mode === 'ECB' ? null : iv);
  cipher.setAutoPadding(padding === 'PKCS5Padding');
  const encrypted = Buffer.concat([cipher.update(Buffer.from(value, 'utf8')), cipher.final()]);
  const output = mode === 'GCM'
    ? Buffer.concat([encrypted, (cipher as typeof cipher & { getAuthTag(): Buffer }).getAuthTag()])
    : encrypted;
  return Buffer.concat([iv, output]).toString('hex');
}

function encryptionKey(value: unknown, location: string, allowReference: boolean): Buffer | undefined {
  if (typeof value === 'string') {
    if (allowReference && value === '**********') return undefined;
    return hexBuffer(value, 'AES key');
  }
  if (isObject(value) && typeof value._secret === 'string' && allowReference) return undefined;
  if (isObject(value) && typeof value._secret === 'string') {
    throw new StreamMapperError(`${location} encryption key secret reference must be hydrated before sync`);
  }
  throw new StreamMapperError(`${location} key must be a hex-encoded string`);
}

function hexBuffer(value: string, label: string): Buffer {
  if (value.length === 0 || value.length % 2 !== 0 || !/^[\da-f]+$/i.test(value)) {
    throw new StreamMapperError(`${label} must be even-length hexadecimal data`);
  }
  return Buffer.from(value, 'hex');
}

function aesCipherName(mode: string, keyLength: number): string {
  return `aes-${keyLength * 8}-${mode.toLowerCase()}`;
}

function nodeHashName(method: string): string {
  return method.toLowerCase().replace('-', '');
}

function valueAsString(value: JsonValue): string {
  if (typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean') return String(value);
  throw new StreamMapperError('Mapper input fields must contain strings or numbers');
}

function requiredString(
  configuration: JsonObject,
  camelName: string,
  snakeName: string,
  location: string,
): string {
  const value = readAliased(configuration, camelName, snakeName);
  if (typeof value !== 'string' || value.length === 0) {
    throw new StreamMapperError(`${location} requires ${camelName}`);
  }
  return value;
}

function optionalString(
  configuration: JsonObject,
  camelName: string,
  snakeName: string,
): string | undefined {
  const value = readAliased(configuration, camelName, snakeName);
  if (value === undefined) return undefined;
  if (typeof value !== 'string') throw new StreamMapperError(`${camelName} must be a string`);
  return value;
}

function readAliased(configuration: JsonObject, camelName: string, snakeName: string): JsonValue | undefined {
  return Object.hasOwn(configuration, camelName) ? configuration[camelName] : configuration[snakeName];
}

function requireObject(value: unknown, message: string): JsonObject {
  if (!isObject(value)) throw new StreamMapperError(message);
  return value;
}

function isObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function normalizeMapperName(value: string): string {
  return value.trim().toLowerCase().replace(/mapper$/, '').replaceAll('_', '-');
}

function streamKey(name: string, namespace?: string | null): string {
  return JSON.stringify([name, namespace ?? null]);
}

function md2(value: string): string {
  const substitution = Uint8Array.from([
    41, 46, 67, 201, 162, 216, 124, 1, 61, 54, 84, 161, 236, 240, 6, 19,
    98, 167, 5, 243, 192, 199, 115, 140, 152, 147, 43, 217, 188, 76, 130, 202,
    30, 155, 87, 60, 253, 212, 224, 22, 103, 66, 111, 24, 138, 23, 229, 18,
    190, 78, 196, 214, 218, 158, 222, 73, 160, 251, 245, 142, 187, 47, 238, 122,
    169, 104, 121, 145, 21, 178, 7, 63, 148, 194, 16, 137, 11, 34, 95, 33,
    128, 127, 93, 154, 90, 144, 50, 39, 53, 62, 204, 231, 191, 247, 151, 3,
    255, 25, 48, 179, 72, 165, 181, 209, 215, 94, 146, 42, 172, 86, 170, 198,
    79, 184, 56, 210, 150, 164, 125, 182, 118, 252, 107, 226, 156, 116, 4, 241,
    69, 157, 112, 89, 100, 113, 135, 32, 134, 91, 207, 101, 230, 45, 168, 2,
    27, 96, 37, 173, 174, 176, 185, 246, 28, 70, 97, 105, 52, 64, 126, 15,
    85, 71, 163, 35, 221, 81, 175, 58, 195, 92, 249, 206, 186, 197, 234, 38,
    44, 83, 13, 110, 133, 40, 132, 9, 211, 223, 205, 244, 65, 129, 77, 82,
    106, 220, 55, 200, 108, 193, 171, 250, 36, 225, 123, 8, 12, 189, 177, 74,
    120, 136, 149, 139, 227, 99, 232, 109, 233, 203, 213, 254, 59, 0, 29, 57,
    242, 239, 183, 14, 102, 88, 208, 228, 166, 119, 114, 248, 235, 117, 75, 10,
    49, 68, 80, 180, 143, 237, 31, 26, 219, 153, 141, 51, 159, 17, 131, 20,
  ]);
  const message = Buffer.from(value, 'utf8');
  const paddingLength = 16 - (message.length % 16);
  const padded = Buffer.concat([message, Buffer.alloc(paddingLength, paddingLength)]);
  const checksum = Buffer.alloc(16);
  let lastByte = 0;
  for (let offset = 0; offset < padded.length; offset += 16) {
    for (let index = 0; index < 16; index += 1) {
      const valueByte = padded[offset + index] as number;
      checksum[index] = substitution[valueByte ^ lastByte] as number;
      lastByte = checksum[index] as number;
    }
  }
  const input = Buffer.concat([padded, checksum]);
  const state = Buffer.alloc(48);
  for (let offset = 0; offset < input.length; offset += 16) {
    for (let index = 0; index < 16; index += 1) {
      state[index + 16] = input[offset + index] as number;
      state[index + 32] = (state[index + 16] as number) ^ (state[index] as number);
    }
    let transform = 0;
    for (let round = 0; round < 18; round += 1) {
      for (let index = 0; index < 48; index += 1) {
        state[index] = (state[index] as number) ^ (substitution[transform] as number);
        transform = state[index] as number;
      }
      transform = (transform + round) & 0xff;
    }
  }
  return state.subarray(0, 16).toString('hex');
}
