import assert from 'node:assert/strict';
import { chmod, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { ControlPlaneService } from '../../dist/control-plane/service.js';
import { SqliteControlPlaneStore } from '../../dist/control-plane/sqlite-store.js';

const spec = { protocol_version: '0.19.0', connectionSpecification: { type: 'object' } };
const code = (status) => (error) => error.statusCode === status;

test('resolves module, executable, container and definition connectors', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-connector-descriptors-'));
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  const oldPath = process.env.PATH, oldLog = process.env.AIRBYTE_FIXTURE_INVOCATIONS;
  const log = join(directory, 'calls.jsonl');
  const docker = join(directory, 'docker');
  const module = join(directory, 'connector.mjs');
  const response = `const method = process.argv.find((arg) => ['spec','check','discover'].includes(arg));
    const reply = method === 'spec' ? { type: 'SPEC', spec: ${JSON.stringify(spec)} }
      : method === 'check' ? { type: 'CONNECTION_STATUS', connectionStatus: { status: 'SUCCEEDED' } }
      : { type: 'CATALOG', catalog: { streams: [] } };
    process.stdout.write(JSON.stringify(reply) + '\\n');`;
  try {
    await writeFile(docker, '#!/usr/bin/env node\n' +
      `import { appendFileSync } from 'node:fs';\n` +
      `appendFileSync(process.env.AIRBYTE_FIXTURE_INVOCATIONS, JSON.stringify(process.argv.slice(2)) + '\\n');\n` + response);
    await chmod(docker, 0o755);
    await writeFile(module, `const spec = ${JSON.stringify(spec)};
      const actor = { spec: () => spec, check: () => ({ status: 'SUCCEEDED' }), discover: () => ({ streams: [] }),
        async *read() {}, async *write() {} };
      export const createSource = () => actor; export const createDestination = () => actor;`);
    process.env.PATH = directory + ':' + oldPath;
    process.env.AIRBYTE_FIXTURE_INVOCATIONS = log;
    const service = new ControlPlaneService(store, { dataDirectory: directory, connectorRegistryUrl: '0' });
    const workspace = store.getDefaultWorkspace().workspaceId;
    const source = (name, connector, extra = {}) => service.createSource({ name, sourceType: name,
      workspaceId: workspace, configuration: {}, connector, ...extra });
    const destination = (name, connector, extra = {}) => service.createDestination({ name, destinationType: name,
      workspaceId: workspace, configuration: {}, connector, ...extra });

    const mod = await source('module', { kind: 'module', specifier: module });
    const modDest = await destination('module', { kind: 'module', specifier: module });
    assert.equal((await service.checkSource(mod.sourceId)).status, 'SUCCEEDED');
    assert.equal((await service.checkDestination(modDest.destinationId)).status, 'SUCCEEDED');

    const executable = { kind: 'executable', command: process.execPath, args: ['-e', response, '--'] };
    const execSource = await source('executable', executable);
    const execDest = await destination('executable', executable);
    assert.equal((await service.checkSource(execSource.sourceId)).status, 'SUCCEEDED');
    assert.equal((await service.checkDestination(execDest.destinationId)).status, 'SUCCEEDED');

    const container = { kind: 'docker', image: 'fixture:1', runtime: docker, mountPath: '/data',
      args: ['--network', 'none'], user: '1000' };
    const containerSource = await source('container', container);
    assert.equal((await service.checkSource(containerSource.sourceId)).status, 'SUCCEEDED');
    const definition = await service.createConnectorDefinition(workspace, 'destination', {
      name: 'Defined', dockerRepository: 'fixture/destination', dockerImageTag: '1',
      documentationUrl: 'https://example.com/docs' });
    const defined = await service.createDestination({ name: 'Defined', workspaceId: workspace, definitionId: definition.id,
      configuration: {} });
    assert.equal((await service.checkDestination(defined.destinationId)).status, 'SUCCEEDED');
    await assert.rejects(service.deleteConnectorDefinition(workspace, 'destination', definition.id), code(409));
    const updated = await service.updateConnectorDefinition(workspace, 'destination', definition.id, {
      name: 'Defined', dockerImageTag: '2' });
    assert.equal(updated.dockerImageTag, '2');
    assert.equal((await service.checkDestination(defined.destinationId)).status, 'SUCCEEDED');
    const calls = (await readFile(log, 'utf8')).trim().split('\n').map(JSON.parse);
    assert.ok(calls.some((args) => args.includes('fixture:1') && args.includes('--network') && args.includes('--user')));
    assert.ok(calls.some((args) => args.includes('fixture/destination:2')));
    await service.deleteDestination(defined.destinationId);
    await assert.rejects(service.deleteConnectorDefinition(workspace, 'destination', definition.id), code(409));
    const unused = await service.createConnectorDefinition(workspace, 'source', {
      name: 'Unused', dockerRepository: 'fixture/source', dockerImageTag: '1' });
    assert.equal((await service.deleteConnectorDefinition(workspace, 'source', unused.id)).id, unused.id);

    for (const descriptor of [{ kind: 'builtin', id: 'pubsub' }, { kind: 'registered', name: 'missing' },
      { kind: 'unknown' }, { kind: 'executable', command: 'missing', args: [1] },
      { kind: 'docker', image: 'fixture', args: [1] }]) {
      await assert.rejects(source('invalid', descriptor), code(400));
    }
    await assert.rejects(source('pubsub', undefined), code(400));
    await assert.rejects(source('invalid', { kind: 'catalog', definitionId: 'missing' }), code(404));
    await assert.rejects(source('invalid', { kind: 'module', specifier: module }, { definitionId: 'both' }), code(400));
  } finally {
    if (oldPath === undefined) delete process.env.PATH; else process.env.PATH = oldPath;
    if (oldLog === undefined) delete process.env.AIRBYTE_FIXTURE_INVOCATIONS; else process.env.AIRBYTE_FIXTURE_INVOCATIONS = oldLog;
    store.close();
    await rm(directory, { recursive: true, force: true });
  }
});
