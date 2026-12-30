import assert from 'node:assert/strict';
import test from 'node:test';
import { createSecretTextRedactor, maskConfigurationSecrets, preserveMaskedSecretValues }
  from '../../dist/control-plane/secrets.js';
import { resolveSchemaReference } from '../../dist/protocol/schema-path.js';
import { listBuiltinConnectors, loadConnector } from '../../dist/runtime/load-connector.js';

test('built-in connector specifications mask and restore their declared secrets', async () => {
  let checked = 0;
  for (const role of ['source', 'destination']) {
    for (const name of listBuiltinConnectors(role)) {
      const connector = await loadConnector(name, role);
      const specification = await connector.spec();
      const root = specification.connectionSpecification;
      const paths = new Map();
      const visit = (schema, path, active) => {
        if (!schema || typeof schema !== 'object' || Array.isArray(schema) || active.has(schema)) return;
        if (schema.airbyte_secret === true) { paths.set(JSON.stringify(path), path); return; }
        const next = new Set(active);
        next.add(schema);
        if (typeof schema.$ref === 'string') visit(resolveSchemaReference(root, schema.$ref), path, next);
        for (const [key, child] of Object.entries(schema.properties ?? {})) visit(child, [...path, key], next);
        for (const key of ['allOf', 'anyOf', 'oneOf']) {
          if (Array.isArray(schema[key])) for (const child of schema[key]) visit(child, path, next);
        }
        for (const key of ['then', 'else']) visit(schema[key], path, next);
        if (Array.isArray(schema.prefixItems)) schema.prefixItems.forEach((child, index) => visit(child, [...path, index], next));
        if (Array.isArray(schema.items)) schema.items.forEach((child, index) => visit(child, [...path, index], next));
        else if (schema.items) visit(schema.items, [...path, 0], next);
      };
      visit(root, [], new Set());
      for (const path of paths.values()) {
        if (path.length === 0) continue;
        const marker = 'PRIVATE-FIXTURE-123';
        const configuration = path.reduceRight((value, key) => typeof key === 'number'
          ? Array.from({ length: key + 1 }, (_, index) => index === key ? value : null)
          : { [key]: value }, marker);
        const label = `${role} ${name} ${JSON.stringify(path)}`;
        const masked = maskConfigurationSecrets(configuration, specification);
        assert.equal(JSON.stringify(masked).includes(marker), false, label);
        assert.equal(createSecretTextRedactor([{ configuration, specification }])(marker).includes(marker), false, label);
        assert.deepEqual(preserveMaskedSecretValues(masked, configuration, specification), configuration, label);
        checked++;
      }
    }
  }
  assert.ok(checked > 0);
});
