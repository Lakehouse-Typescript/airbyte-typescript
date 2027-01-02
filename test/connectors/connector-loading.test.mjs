import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import test from 'node:test';
import { listBuiltinConnectors, loadConnector } from '../../dist/runtime/load-connector.js';
import { assertAirbyteMessage } from '../../dist/protocol/messages.js';

const execFileAsync = promisify(execFile);

test('loads and validates every built-in connector specification', async () => {
  for (const role of ['source', 'destination']) {
    for (const name of listBuiltinConnectors(role)) {
      const connector = await loadConnector(name, role);
      const spec = await connector.spec();
      assertAirbyteMessage({ type: 'SPEC', spec }, `${role} ${name}`);
    }
  }
});

test('rejects connectors requested in the wrong role', async () => {
  await assert.rejects(loadConnector('pubsub', 'source'), /destination connector/u);
  await assert.rejects(loadConnector('github', 'destination'), /source connector/u);
});

test('lists every built-in connector in CLI help', async () => {
  const { stdout } = await execFileAsync(process.execPath, ['dist/cli.js', '--help']);
  for (const role of ['source', 'destination']) {
    const line = stdout.split('\n').find((entry) => entry.startsWith(`Built-in ${role}s: `));
    assert.ok(line);
    assert.deepEqual(line.split(': ')[1].split(', '), listBuiltinConnectors(role));
  }
});

test('loading a local connector leaves unrelated connectors unloaded', async () => {
  const script = `
    import { registerHooks } from 'node:module';
    registerHooks({
      resolve(specifier, context, next) {
        const result = next(specifier, context);
        if (/\\/connectors\\/(postgres|mysql|snowflake|kafka|declarative)\\.js$/u.test(result.url)
          || /\\/control-plane\\//u.test(result.url)) throw new Error('Unexpected import: ' + result.url);
        return result;
      },
    });
    const { loadConnector } = await import('./dist/runtime/load-connector.js');
    const connector = await loadConnector('jsonl-file', 'source');
    await connector.spec();
  `;
  await execFileAsync(process.execPath, ['--input-type=module', '-e', script], { cwd: process.cwd() });
});

test('connector specs load independently of warehouse and file format drivers', async () => {
  const script = `
    import { registerHooks } from 'node:module';
    const drivers = new Set(['snowflake-sdk', '@databricks/sql', '@google-cloud/bigquery',
      'node-xlsx', 'arrow-typescript', 'avsc', 'yauzl', 'parquet-typescript']);
    registerHooks({
      resolve(specifier, context, next) {
        if (drivers.has(specifier) || specifier.startsWith('parquet-typescript/')) {
          throw new Error('Unexpected import: ' + specifier);
        }
        return next(specifier, context);
      },
    });
    const { loadConnector } = await import('./dist/runtime/load-connector.js');
    const { FileBasedSource } = await import('./dist/connectors/file-based.js');
    await new FileBasedSource().spec();
    for (const [name, role] of [['snowflake', 'source'], ['bigquery', 'source'], ['databricks', 'destination']]) {
      const connector = await loadConnector(name, role);
      await connector.spec();
    }
  `;
  await execFileAsync(process.execPath, ['--input-type=module', '-e', script], { cwd: process.cwd() });
});
