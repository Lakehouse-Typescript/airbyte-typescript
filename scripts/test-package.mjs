import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';

const cwd = mkdtempSync(join(tmpdir(), 'airbyte-package-'));
const run = (command, ...args) => execFileSync(command, args, {
  cwd, encoding: 'utf8', stdio: ['ignore', 'pipe', 'inherit'],
});
const install = (...packages) => run('npm', 'install', '--prefer-offline', '--no-audit', '--no-fund', ...packages);
const write = (name, text) => writeFileSync(join(cwd, name), text);
const read = name => readFileSync(join(cwd, name), 'utf8');
const cli = (...args) => run(process.execPath, 'node_modules/airbyte-typescript/dist/cli.js', ...args);
const types = source => {
  write('consumer.mts', source);
  run(process.execPath, resolve('node_modules/typescript/bin/tsc'), '--noEmit', '--strict',
    '--module', 'NodeNext', '--target', 'es2022', '--types', 'node', 'consumer.mts');
};
try {
  const packed = execFileSync('npm', ['pack', '--silent', '--pack-destination', cwd],
    { encoding: 'utf8' }).trim().split('\n').at(-1);
  write('package.json', JSON.stringify({ private: true, type: 'module' }));
  install(join(cwd, packed));
  const manifest = JSON.parse(read('node_modules/airbyte-typescript/package.json'));
  for (const name of Object.keys(manifest.peerDependencies)) {
    assert.equal(existsSync(join(cwd, 'node_modules', name, 'package.json')), false, name);
  }
  write('input.jsonl', '{"id":1}\n{"id":2}\n');
  write('source.json', '{"path":"input.jsonl","stream_name":"records"}');
  write('destination.json', '{"path":"output.jsonl"}');
  const sync = JSON.parse(cli('sync', '--source', 'jsonl-file', '--source-config', 'source.json',
    '--destination', 'jsonl-file', '--destination-config', 'destination.json', '--state', 'state.json'));
  assert.equal(sync.recordsCommitted, 2);
  assert.deepEqual(read('output.jsonl').trim().split('\n').map(line => JSON.parse(line).data), [{ id: 1 }, { id: 2 }]);
  assert.equal(JSON.parse(read('state.json')).state.stream.stream_state.next_line, 2);

  const dev = JSON.parse(readFileSync('package.json', 'utf8')).devDependencies;
  install('@types/node@' + dev['@types/node']);
  const source = `
    import { AirbyteConnectorRegistry, connectorDrivers, loadConnector } from 'airbyte-typescript';
    const registry = new AirbyteConnectorRegistry();
    const sources: 'source'[] = (await registry.list('source')).map(entry => entry.role);
    const role: 'destination' | undefined = (await registry.getByName('jsonl-file', 'destination'))?.role;
    // @ts-expect-error An unfiltered registry can also include destinations.
    const allSources: 'source'[] = (await registry.list()).map(entry => entry.role);
    const drivers: string[] = connectorDrivers('postgres', 'source');
    const source = await loadConnector('jsonl-file', 'source');
    console.log(drivers, await source.spec());
  `;
  types(source);
  install('arrow-typescript@' + manifest.peerDependencies['arrow-typescript']);
  for (const name of ['avsc', 'parquet-typescript', 'node-xlsx', 'yauzl']) {
    assert.equal(existsSync(join(cwd, 'node_modules', name, 'package.json')), false, name);
  }
  const feather = `
    import { FileBasedSource } from 'airbyte-typescript/connectors/file-based';
    import { tableFromArrays, tableToIPC } from 'arrow-typescript';
    import { writeFile } from 'node:fs/promises';
    await writeFile('orders.arrows', tableToIPC(tableFromArrays({ id: [9007199254740993n] }), 'stream'));
    const files = new FileBasedSource();
    const config = { streams: [{ name: 'orders', format: 'feather' }] };
    const catalog = await files.discover(config);
    for await (const message of files.read(config, { streams: [{
      stream: catalog.streams[0], sync_mode: 'incremental', destination_sync_mode: 'append',
    }] })) {
      if (message.type === 'RECORD') console.log(message.record.data.id);
    }
  `;
  assert.equal(run(process.execPath, '--input-type=module', '-e', feather).trim(), '9007199254740993');
  types(feather);
  install('parquet-typescript@' + manifest.peerDependencies['parquet-typescript']);
  const parquet = `
    import { FileBasedSource } from 'airbyte-typescript/connectors/file-based';
    import { writeParquet } from 'parquet-typescript';
    import { writeFile } from 'node:fs/promises';
    await writeFile('orders.parquet', writeParquet([{ name: 'id', type: 'long' }], [{ id: 9007199254740993n }]));
    const files = new FileBasedSource();
    const config = { streams: [{ name: 'orders', format: 'parquet' }] };
    const catalog = await files.discover(config);
    for await (const message of files.read(config, { streams: [{
      stream: catalog.streams[0], sync_mode: 'incremental', destination_sync_mode: 'append',
    }] })) {
      if (message.type === 'RECORD') console.log(message.record.data.id);
    }
  `;
  assert.equal(run(process.execPath, '--input-type=module', '-e', parquet).trim(), '9007199254740993');
  types(parquet);
  const names = JSON.parse(run(process.execPath, '--input-type=module', '-e', `
    import { connectorDrivers } from 'airbyte-typescript';
    console.log(JSON.stringify(connectorDrivers('postgres', 'source')));
  `));
  const packages = names.map(name => name + '@' + manifest.peerDependencies[name]);
  assert.equal(cli('drivers', 'source', 'postgres').trim(), 'npm install ' + packages.map(s => JSON.stringify(s)).join(' '));
  install(...packages);
  const spec = JSON.parse(cli('actor', 'source', 'postgres', 'spec'));
  assert.equal(spec.type, 'SPEC');
  types(source + `
    import { PostgresSource } from 'airbyte-typescript/connectors/postgres';
    const pg = new PostgresSource();
    console.log(await pg.spec());
  `);
  console.log('Verified the packed core, JSONL sync, Arrow-only and Parquet file imports, PostgreSQL install and strict consumer declarations.');
} finally {
  rmSync(cwd, { recursive: true, force: true });
}
