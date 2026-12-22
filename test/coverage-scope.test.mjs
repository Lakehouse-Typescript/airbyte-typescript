import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';

test('coverage excludes only the compiled type-only control-plane module', async () => {
  const config = JSON.parse(await readFile(new URL('../.c8rc.json', import.meta.url), 'utf8'));
  assert.deepEqual(config.exclude, ['dist/control-plane/types.js']);
  const output = await readFile(new URL('../dist/control-plane/types.js', import.meta.url), 'utf8');
  const code = output.split('\n').filter((line) => !line.startsWith('//# sourceMappingURL=')).join('\n').trim();
  assert.equal(code, 'export {};', 'Include this module in coverage if it gains runtime behavior');
});
