import assert from 'node:assert/strict';
import { access, readFile } from 'node:fs/promises';
import test from 'node:test';
import * as api from 'airbyte-typescript';

test('the package exposes its documented entry points and declarations', async () => {
  const manifest = JSON.parse(await readFile(new URL('../package.json', import.meta.url), 'utf8'));
  for (const [subpath, target] of Object.entries(manifest.exports)) {
    if (subpath === './package.json') {
      const metadata = await import('airbyte-typescript/package.json', { with: { type: 'json' } });
      assert.deepEqual(metadata.default, manifest);
      continue;
    }
    await access(new URL('../' + target.types, import.meta.url));
    const name = subpath === '.' ? manifest.name : manifest.name + subpath.slice(1);
    const exports = await import(name);
    assert.ok(Object.keys(exports).length > 0, name);
  }
  assert.equal(api.AIRBYTE_PROTOCOL_VERSION, '0.19.0');
  assert.equal(typeof api.runSourceActor, 'function');
  assert.equal(typeof api.runLocalSync, 'function');
  assert.equal(typeof (await import('airbyte-typescript/control-plane')).ControlPlaneService, 'function');
  assert.equal((await import('airbyte-typescript/all')).runLocalSync, api.runLocalSync);
  assert.equal(api.JsonlFileSource, (await import('airbyte-typescript/connectors/jsonl-file')).JsonlFileSource);
});
