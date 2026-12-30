import assert from 'node:assert/strict';
import { mkdtemp, readFile, readlink, rm, stat, symlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { runCli } from '../../dist/cli.js';

test('CLI persists rotated configurations atomically through symlinks', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-cli-config-'));
  const modulePath = join(directory, 'connectors.mjs');
  const sourcePath = join(directory, 'source.json');
  const sourceLink = join(directory, 'source-link.json');
  const destinationPath = join(directory, 'destination.json');
  const output = t.mock.method(process.stdout, 'write', () => true);
  try {
    await writeFile(modulePath, [
      "import { unlink } from 'node:fs/promises';",
      "const spec = () => ({ protocol_version: '0.19.0', connectionSpecification: { type: 'object' }, supported_destination_sync_modes: ['append'] });",
      "const check = () => ({ status: 'SUCCEEDED' });",
      "const control = token => ({ type: 'CONTROL', control: { type: 'CONNECTOR_CONFIG', emitted_at: 1, connectorConfig: { config: { token } } } });",
      "const stream = { name: 'items', json_schema: { type: 'object' }, supported_sync_modes: ['full_refresh'] };",
      "export const source = { spec, check, discover: () => ({ streams: [stream] }), async *read(config) {",
      "  if (config.remove) await unlink(config.remove);",
      "  yield control('source-new');",
      "  yield { type: 'RECORD', record: { stream: 'items', data: { id: 1 }, emitted_at: 1 } };",
      "} };",
      "export const destination = { spec, check, async *write(_config, _catalog, messages, onMessage) {",
      "  for await (const _ of messages) {}",
      "  await onMessage(control('destination-new'));",
      "} };",
    ].join('\n'));
    await writeFile(sourcePath, JSON.stringify({ token: 'source-old', retained: true }), { mode: 0o640 });
    await symlink(sourcePath, sourceLink);
    await writeFile(destinationPath, JSON.stringify({ token: 'destination-old' }), { mode: 0o600 });
    const args = ['sync', '--source', modulePath, '--source-config', sourceLink,
      '--destination', modulePath, '--destination-config', destinationPath];
    assert.equal(await runCli(args), 0);
    assert.equal(await readlink(sourceLink), sourcePath);
    assert.equal((await stat(sourcePath)).mode & 0o777, 0o640);
    assert.equal((await stat(destinationPath)).mode & 0o777, 0o600);
    assert.deepEqual(JSON.parse(await readFile(sourcePath, 'utf8')), { token: 'source-new', retained: true });
    assert.deepEqual(JSON.parse(await readFile(destinationPath, 'utf8')), { token: 'destination-new' });
    await writeFile(sourcePath, JSON.stringify({ remove: sourcePath }));
    await assert.rejects(runCli(args), /Could not persist source configuration update/u);
  } finally {
    output.mock.restore();
    await rm(directory, { recursive: true, force: true });
  }
});
