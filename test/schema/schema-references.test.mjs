import assert from 'node:assert/strict';
import test from 'node:test';
import Ajv2020 from 'ajv/dist/2020.js';
import { createSecretTextRedactor, maskConfigurationSecrets, preserveMaskedSecretValues }
  from '../../dist/control-plane/secrets.js';
import { destinationRequiredFields, destinationSchemaProperties } from '../../dist/core/sql-schema.js';
import { projectAirbyteRecordData } from '../../dist/protocol/record-schema.js';
import { schemaFieldTypeSignature } from '../../dist/protocol/schema-fields.js';
import { resolveSchemaReference, schemaDeclaresPath, schemaPropertyNames } from '../../dist/protocol/schema-path.js';
import { projectSelectedSchema } from '../../dist/protocol/schema-projection.js';

test('resolves URI-encoded JSON Pointer fragments consistently', () => {
  const schema = { $ref: '#%2F$defs%2Froot', $defs: {
    root: { type: 'object', properties: { id: { $ref: '#%2F$defs%2Fcaf%C3%A9%20~1~01%25' },
      hidden: { type: 'string' } }, required: ['id'], additionalProperties: false },
    'café /~1%': { type: 'integer' }, choices: { allOf: [{ type: 'string' }] },
  } };
  assert.equal(resolveSchemaReference(schema, '#'), schema);
  assert.equal(resolveSchemaReference(schema, '#%2F$defs%2Fcaf%C3%A9%20~1~01%25'), schema.$defs['café /~1%']);
  assert.equal(resolveSchemaReference(schema, '#/$defs/choices/allOf/0'), schema.$defs.choices.allOf[0]);
  for (const reference of ['#/$defs/choices/allOf/length', '#/$defs/choices/allOf/00', '#/$defs/choices/allOf/-', '#/%ZZ', '#/bad~2', '#anchor']) {
    assert.equal(resolveSchemaReference(schema, reference), undefined, reference);
  }
  assert.deepEqual(schemaPropertyNames(schema), ['id', 'hidden']);
  assert.equal(schemaDeclaresPath(schema, ['id']), true);
  assert.equal(schemaFieldTypeSignature(schema, ['id']), JSON.stringify([['integer'], []]));
  assert.deepEqual([...destinationRequiredFields(schema)], ['id']);
  assert.equal(destinationSchemaProperties(schema).id.type, 'integer');
  const selected = projectSelectedSchema(schema, [['id']]);
  assert.deepEqual(projectAirbyteRecordData({ id: 7, hidden: 'omit' }, selected), { id: 7 });
  const validate = new Ajv2020({ strict: false }).compile(selected);
  assert.equal(validate({ id: 7 }), true);
  assert.equal(validate({ id: 'wrong' }), false);
});

test('masks and preserves secrets behind encoded local references', () => {
  const specification = { connectionSpecification: { type: 'object', properties: {
    token: { $ref: '#%2F$defs%2Fcredential' }, label: { type: 'string' },
  }, $defs: { credential: { type: 'string', airbyte_secret: true } } } };
  const configuration = { token: 'private-value', label: 'public' };
  assert.deepEqual(maskConfigurationSecrets(configuration, specification), { token: '**********', label: 'public' });
  assert.equal(createSecretTextRedactor([{ configuration, specification }])('token private-value'), 'token **********');
  assert.deepEqual(preserveMaskedSecretValues({ token: '**********', label: 'changed' }, configuration, specification),
    { token: 'private-value', label: 'changed' });
});

test('masks and restores secrets in maps, tuples and conditional schemas', () => {
  const secret = { $ref: '#/$defs/credential' };
  const specification = { connectionSpecification: { type: 'object', properties: {
    map: { type: 'object', properties: { public: { type: 'string' } },
      patternProperties: { '^token_': secret }, additionalProperties: secret },
    tuple: { type: 'array', prefixItems: [{ type: 'string' }, secret], items: secret },
    legacy: { type: 'array', items: [{ type: 'string' }, secret], additionalItems: secret },
    conditional: { type: 'object', if: { properties: { mode: { const: 'a' } } },
      then: { properties: { token: secret } }, else: { properties: { token: secret } } },
    dependent: { type: 'object', dependentSchemas: { enabled: { properties: { token: secret } } } },
  }, $defs: { credential: { type: 'string', airbyte_secret: true } } } };
  const configuration = { map: { public: 'visible', token_a: 'secret-a', other: 'secret-b' },
    tuple: ['visible', 'secret-c', 'secret-d'], legacy: ['visible', 'secret-e', 'secret-f'],
    conditional: { mode: 'a', token: 'secret-g' }, dependent: { enabled: true, token: 'secret-h' } };
  const masked = { map: { public: 'visible', token_a: '**********', other: '**********' },
    tuple: ['visible', '**********', '**********'], legacy: ['visible', '**********', '**********'],
    conditional: { mode: 'a', token: '**********' }, dependent: { enabled: true, token: '**********' } };
  assert.deepEqual(maskConfigurationSecrets(configuration, specification), masked);
  assert.deepEqual(preserveMaskedSecretValues(masked, configuration, specification), configuration);
  assert.equal(createSecretTextRedactor([{ configuration, specification }])('secret-a secret-h'), '********** **********');
});

test('keeps declared fields visible when only unevaluated properties are secret', () => {
  const specification = { connectionSpecification: { type: 'object', properties: {
    label: { type: 'string' },
  }, unevaluatedProperties: { type: 'string', airbyte_secret: true } } };
  assert.deepEqual(maskConfigurationSecrets({ label: 'visible', token: 'private' }, specification),
    { label: 'visible', token: '**********' });
});

test('masks values conservatively when a schema reference cannot be resolved', () => {
  const specification = { connectionSpecification: { type: 'object', properties: {
    label: { type: 'string' }, token: { $ref: '#credential' },
    credentials: { $ref: 'https://example.com/schema' }, dynamic: { $dynamicRef: '#node' },
    nested: { $id: 'nested', properties: { value: { type: 'string' } } },
  } } };
  const configuration = { label: 'visible', token: 'secret-a', credentials: { key: 'secret-b' },
    dynamic: ['secret-c'], nested: { value: 'secret-d' } };
  const masked = { label: 'visible', token: '**********', credentials: { key: '**********' },
    dynamic: ['**********'], nested: { value: '**********' } };
  assert.deepEqual(maskConfigurationSecrets(configuration, specification), masked);
  assert.deepEqual(preserveMaskedSecretValues(masked, configuration, specification), configuration);
  assert.equal(createSecretTextRedactor([{ configuration, specification }])('secret-b secret-d'), '********** **********');
  assert.throws(() => preserveMaskedSecretValues({ token: '**********' }, {}, specification), /no saved value/u);
});
