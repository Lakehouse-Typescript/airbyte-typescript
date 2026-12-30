import assert from 'node:assert/strict';
import test from 'node:test';
import { mergeSourceCatalogChanges } from '../../dist/control-plane/stream-config.js';
import { schemaFields } from '../../dist/protocol/schema-fields.js';

for (const legacy of [false, true]) {
  test(`catalog changes track ${legacy ? 'legacy tuple tails' : 'tuple prefixes'}`, () => {
    const tuple = (changed) => {
      const first = { type: 'object', properties: changed
        ? { id: { type: 'string' }, added: { type: 'boolean' } }
        : { id: { type: 'integer' }, removed: { type: 'string' } } };
      const tail = { type: 'object', properties: { tail: { type: changed ? 'integer' : 'string' } } };
      return legacy ? { type: 'array', items: [first], additionalItems: tail }
        : { type: 'array', prefixItems: [first], items: tail };
    };
    const stream = (changed) => ({ name: 'items', json_schema: { type: 'object', properties: { tuple: tuple(changed) } } });
    const previous = stream(false), discovered = stream(true);
    const fields = schemaFields(previous.json_schema);
    assert.ok(fields.has(JSON.stringify(['tuple', 'id'])));
    assert.ok(fields.has(JSON.stringify(['tuple', 'tail'])));
    const changes = mergeSourceCatalogChanges({ streams: [{ name: 'items' }] }, { streams: [previous] }, { streams: [discovered] });
    assert.ok(changes.addedFields.includes('items.tuple.added'));
    assert.ok(changes.removedFields.includes('items.tuple.removed'));
    assert.ok(changes.modifiedFields.includes('items.tuple.id'));
    assert.ok(changes.modifiedFields.includes('items.tuple.tail'));
  });
}
