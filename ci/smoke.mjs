import assert from 'node:assert/strict';
import { schemaDeclaresPath } from '../src/protocol/schema-path.ts';

const schema = { properties: { order: { properties: { id: { type: 'integer' } } } } };
assert.equal(schemaDeclaresPath(schema, ['order', 'id']), true);
assert.equal(schemaDeclaresPath(schema, ['order', 'missing']), false);
