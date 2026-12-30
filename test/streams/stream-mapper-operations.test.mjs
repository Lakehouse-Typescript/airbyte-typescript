import assert from 'node:assert/strict';
import { createDecipheriv, generateKeyPairSync } from 'node:crypto';
import test from 'node:test';
import { compileStreamMappers, StreamMapperError } from '../../dist/control-plane/stream-mappers.js';

function catalog(mappers, extra = {}) {
  return { streams: [{ stream: { name: 'items', json_schema: { type: 'object', properties: {
    value: { type: ['null', 'string'] }, category: { type: 'string' }, count: { type: 'integer' },
  } }, supported_sync_modes: ['full_refresh'] }, sync_mode: 'full_refresh', destination_sync_mode: 'append', mappers, ...extra }] };
}
const record = (data) => ({ stream: 'items', emitted_at: 1, data });
const equal = (field_name, comparison_value) => ({ type: 'EQUAL', field_name, comparison_value });
const encryption = (config) => ({ name: 'encryption', config: { targetField: 'value', ...config } });
const key = '00112233445566778899aabbccddeeff';

test('hashes fields with the supported algorithms and matches MD2 test vectors', () => {
  for (const [value, expected] of [
    ['', '8350e5a3e24c153df2275c9f80692773'], ['a', '32ec01ec4a6dac72c0ab96fb34c0b5d1'],
    ['abc', 'da853b0d3f88d99b30283a69e6ded6bb'], ['message digest', 'ab4f496bfb2a530b219ff33031fe06b0'],
  ]) {
    const plan = compileStreamMappers(catalog([{ hashing: { target_field: 'value', method: 'MD2', field_name_suffix: '_hash' } }]));
    assert.equal(plan.transformRecord(record({ value })).data.value_hash, expected);
  }
  for (const method of ['MD5', 'SHA-1', 'SHA-224', 'SHA-256', 'SHA-384', 'SHA-512']) {
    const plan = compileStreamMappers(catalog([{ name: 'hashing', config: { targetField: 'value', method } }]));
    assert.match(plan.transformRecord(record({ value: 12 })).data.value_hashed, /^[0-9a-f]+$/u);
    assert.throws(() => plan.transformRecord(record({ value: {} })), (error) => error instanceof StreamMapperError
      && /strings or numbers/u.test(error.cause?.message));
  }
  assert.throws(() => compileStreamMappers(catalog([{ name: 'hashing', config: { targetField: 'value', method: 'other' } }])),
    /unsupported hashing method/u);
});

test('encrypts and decrypts supported AES modes and validates settings', () => {
  for (const mode of ['CBC', 'CFB', 'OFB', 'CTR', 'GCM', 'ECB']) {
    const padding = mode === 'CBC' || mode === 'ECB' ? 'PKCS5Padding' : 'NoPadding';
    const plan = compileStreamMappers(catalog([encryption({ algorithm: 'AES', mode, padding, key })]));
    const output = Buffer.from(plan.transformRecord(record({ value: 'Hello, world' })).data.value, 'hex');
    const iv = output.subarray(0, 16);
    const encrypted = mode === 'GCM' ? output.subarray(16, -16) : output.subarray(16);
    const decipher = createDecipheriv(`aes-128-${mode.toLowerCase()}`, Buffer.from(key, 'hex'), mode === 'ECB' ? null : iv);
    decipher.setAutoPadding(padding === 'PKCS5Padding');
    if (mode === 'GCM') decipher.setAuthTag(output.subarray(-16));
    assert.equal(Buffer.concat([decipher.update(encrypted), decipher.final()]).toString(), 'Hello, world', mode);
  }
  for (const [config, error] of [
    [{ algorithm: 'other' }, /unsupported encryption algorithm/u],
    [{ algorithm: 'AES', mode: 'unknown', padding: 'NoPadding', key }, /unsupported AES mode/u],
    [{ algorithm: 'AES', mode: 'CTR', padding: 'unknown', key }, /unsupported AES padding/u],
    [{ algorithm: 'AES', mode: 'GCM', padding: 'PKCS5Padding', key }, /requires NoPadding/u],
    [{ algorithm: 'AES', mode: 'CTR', padding: 'NoPadding', key: 'zz' }, /hexadecimal/u],
    [{ algorithm: 'AES', mode: 'CTR', padding: 'NoPadding', key: '00' }, /16, 24, or 32 bytes/u],
    [{ algorithm: 'AES', mode: 'CBC', padding: 'NoPadding', key }, /incompatible AES parameters/u],
    [{ algorithm: 'RSA', publicKey: '0011' }, /invalid RSA public key/u],
  ]) assert.throws(() => compileStreamMappers(catalog([encryption(config)])), error);
  const secret = encryption({ algorithm: 'AES', mode: 'CTR', padding: 'NoPadding', key: { _secret: 'coordinate' } });
  assert.throws(() => compileStreamMappers(catalog([secret]), undefined, () => undefined), /was not found/u);
  assert.throws(() => compileStreamMappers(catalog([secret])).transformRecord(record({ value: 'hello' })), /must be hydrated/u);
  assert.equal(typeof compileStreamMappers(catalog([secret]), undefined, () => key).transformRecord(record({ value: 'hello' })).data.value, 'string');
});

test('accepts a valid RSA public key and rejects invalid mapper conditions', () => {
  const { publicKey } = generateKeyPairSync('rsa', { modulusLength: 1024 });
  const publicKeyHex = publicKey.export({ format: 'der', type: 'spki' }).toString('hex');
  const plan = compileStreamMappers(catalog([encryption({ algorithm: 'RSA', public_key: publicKeyHex })]));
  assert.equal(plan.transformRecord(record({ value: 'hello' })).data.value.length, 256);
  for (const [conditions, error] of [
    [null, /must be an object/u], [{ type: 1 }, /type must be a string/u],
    [{ type: 'EQUAL', fieldName: 'count', comparisonValue: 1 }, /comparisonValue must be a string/u],
    [{ type: 'AND', conditions: null }, /conditions must be an array/u], [{ type: 'OTHER' }, /unsupported operation/u],
  ]) assert.throws(() => compileStreamMappers(catalog([{ name: 'row-filtering', config: { conditions } }])), error);
});

test('combines row conditions and preserves input records', () => {
  const conditions = { type: 'AND', conditions: [
    { type: 'OR', conditions: [equal('category', 'active'), equal('count', '2')] },
    { type: 'NOT', conditions: [equal('value', 'blocked')] },
  ] };
  const plan = compileStreamMappers(catalog([{ row_filtering: { conditions } }]));
  const input = record({ value: 'hello', category: 'active', count: 1 });
  assert.deepEqual(plan.transformRecord(input), input);
  assert.notEqual(plan.transformRecord(input).data, input.data);
  assert.equal(plan.transformRecord(record({ value: 'blocked', category: 'active' })), undefined);
  assert.equal(plan.transformRecord(record({ value: null, count: 1 })), undefined);
  assert.throws(() => compileStreamMappers(catalog([{ name: 'field-renaming', config: {
    originalFieldName: 'value', newFieldName: 'category',
  } }])), StreamMapperError);
});
