import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { runCli } from '../../dist/cli.js';

test('CLI validates connector arguments and runs executable connectors', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-cli-connectors-'));
  const input = join(directory, 'input.jsonl');
  const output = join(directory, 'output.jsonl');
  const sourceConfig = join(directory, 'source.json');
  const destinationConfig = join(directory, 'destination.json');
  const catalog = join(directory, 'catalog.json');
  const cli = fileURLToPath(new URL('../../dist/cli.js', import.meta.url));
  const stdout = t.mock.method(process.stdout, 'write', () => true);
  const base = ['sync', '--source-config', sourceConfig, '--destination-config', destinationConfig];
  try {
    await writeFile(input, '{"id":1}\n');
    await writeFile(sourceConfig, JSON.stringify({ path: input }));
    await writeFile(destinationConfig, JSON.stringify({ path: output }));
    for (const [options, message] of [
      [['--source', 'jsonl-file', '--destination', 'jsonl-file', '--destination-image', 'image'], /Choose one destination/u],
      [['--source', 'jsonl-file', '--destination-executable', 'node', '--destination-args', '[]', '--source-args', '[]'], /source-args requires/u],
      [['--source-executable', process.execPath, '--destination', 'jsonl-file', '--source-args', '[1]'], /source-args must be a JSON array of strings/u],
      [['--source-image', 'image', '--destination', 'jsonl-file', '--docker-args', '{}'], /docker-args must be a JSON array of strings/u],
    ]) await assert.rejects(runCli([...base, ...options]), message);

    const executableOptions = ['--source-executable', process.execPath,
      '--source-args', JSON.stringify([cli, 'actor', 'source', 'jsonl-file']),
      '--destination-executable', process.execPath,
      '--destination-args', JSON.stringify([cli, 'actor', 'destination', 'jsonl-file'])];
    await writeFile(catalog, '{"streams":"invalid"}');
    await assert.rejects(runCli([...base, ...executableOptions, '--catalog', catalog]), /Catalog/u);
    assert.equal(await runCli([...base, ...executableOptions]), 0);
    const rows = (await readFile(output, 'utf8')).trim().split('\n').map(JSON.parse);
    assert.deepEqual(rows.map((row) => row.data), [{ id: 1 }]);
  } finally {
    stdout.mock.restore();
    await rm(directory, { recursive: true, force: true });
  }
});

test('CLI reports duplicate and missing registry options', async () => {
  await assert.rejects(runCli(['actor', 'source', 'jsonl-file', 'spec', '--connector-registry-url', 'first',
    '--connector-registry-url', 'second']), /can only be specified once/u);
  await assert.rejects(runCli(['actor', 'source', 'jsonl-file', 'spec', '--connector-registry-url', '--other']), /Expected a value/u);
});
