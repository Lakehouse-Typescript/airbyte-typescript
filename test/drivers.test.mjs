import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import { connectorDrivers, listBuiltinConnectors } from 'airbyte-typescript';

const manifest = JSON.parse(readFileSync(new URL('../package.json', import.meta.url), 'utf8'));

test('driver profiles cover both roles and use only declared optional peers', () => {
  const seen = new Set();
  for (const role of ['source', 'destination']) {
    for (const name of listBuiltinConnectors(role)) {
      const drivers = connectorDrivers(name, role);
      assert.deepEqual(drivers, [...new Set(drivers)].sort());
      for (const driver of drivers) {
        assert.equal(manifest.peerDependenciesMeta[driver]?.optional, true, driver);
        assert.equal(manifest.dependencies[driver], undefined);
        seen.add(driver);
      }
    }
  }
  assert.deepEqual([...seen].sort(), Object.keys(manifest.peerDependencies).sort());
  assert.deepEqual(connectorDrivers('jsonl-file', 'destination'), []);
  assert.throws(() => connectorDrivers('constructor', 'source'), TypeError);
  assert.throws(() => connectorDrivers('gcs', 'source'), TypeError);
  for (const name of ['gcs', 'azure-blob', 'sftp']) {
    assert.ok(connectorDrivers(name, 'destination').every(driver => !driver.startsWith('@aws-sdk/')));
  }
});

test('the core imports and the CLI list drivers without loading optional SDKs', () => {
  const result = execFileSync(process.execPath, ['--input-type=module', '-e', `
    import assert from 'node:assert/strict';
    import { registerHooks } from 'node:module';
    const peers = new Set(${JSON.stringify(Object.keys(manifest.peerDependencies))});
    registerHooks({ resolve(name, context, next) {
      if (peers.has(name)) {
        throw Object.assign(new Error("Cannot find package '" + name + "'"), {code:'ERR_MODULE_NOT_FOUND'});
      }
      return next(name, context);
    }});
    const {loadAirbyteConnector, loadConnector} = await import('airbyte-typescript');
    await import('airbyte-typescript/errors');
    await loadConnector('jsonl-file', 'source');
    await loadConnector('sqlite', 'destination');
    await assert.rejects(loadAirbyteConnector('postgres', 'source', {
      getByName(){ throw new Error('Built-ins should stay local'); }
    }), /npm install .*pg-logical-replication/);
    const {runCli} = await import('./dist/cli.js');
    await runCli(['drivers','destination','snowflake']);
    await runCli(['drivers','source','jsonl-file']);
  `], { encoding: 'utf8', cwd: new URL('../', import.meta.url) });
  assert.match(result, /npm install "snowflake-sdk@/);
  assert.match(result, /Included with airbyte-typescript/);
});
