import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { runCli } from '../../dist/cli.js';

test('commands reject unknown and repeated options before starting work', async () => {
  for (const args of [
    ['sync', '--catlog', 'catalog.json'],
    ['serve', '--unknown', 'value'],
    ['import-control-plane', '--state', 'state.json'],
  ]) await assert.rejects(runCli(args), /Unknown option/u);
  for (const args of [
    ['sync', '--source', 'one', '--source', 'two'],
    ['serve', '--no-auth', '--no-auth'],
    ['import-control-plane', '--from-sqlite', 'one', '--from-sqlite', 'two'],
  ]) await assert.rejects(runCli(args), /can only be specified once/u);
});

test('connector-specific options require the matching connector type', async () => {
  const base = ['sync', '--source', 'jsonl-file', '--destination', 'jsonl-file'];
  await assert.rejects(runCli([...base, '--source-args', '[]']), /--source-args requires --source-executable/u);
  await assert.rejects(runCli([...base, '--docker-user', '1000']), /--docker-user requires a connector image/u);
  await assert.rejects(runCli(['sync', '--source-executable', 'source', '--source-image', 'image',
    '--destination', 'jsonl-file']), /Use either --source-executable or --source-image/u);
});

test('a misspelled catalog option preserves the destination', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-cli-options-'));
  try {
    const input = join(directory, 'input.jsonl');
    const output = join(directory, 'output.jsonl');
    const sourceConfig = join(directory, 'source.json');
    const destinationConfig = join(directory, 'destination.json');
    const state = join(directory, 'state.json');
    const previous = `${JSON.stringify({ stream: 'records', data: { id: 9 }, emitted_at: 0 })}\n`;
    await writeFile(input, '{"id":1}\n');
    await writeFile(output, previous);
    await writeFile(sourceConfig, JSON.stringify({ path: input }));
    await writeFile(destinationConfig, JSON.stringify({ path: output }));
    const cli = fileURLToPath(new URL('../../dist/cli.js', import.meta.url));
    const args = [cli, 'sync', '--source', 'jsonl-file', '--source-config', sourceConfig,
      '--destination', 'jsonl-file', '--destination-config', destinationConfig];
    const invalid = spawnSync(process.execPath, [...args, '--catlog', join(directory, 'catalog.json')], { encoding: 'utf8' });
    assert.equal(invalid.status, 1);
    assert.match(invalid.stderr, /Unknown option --catlog/u);
    assert.equal(await readFile(output, 'utf8'), previous);

    const valid = spawnSync(process.execPath, [...args, '--state', state], { encoding: 'utf8' });
    assert.equal(valid.status, 0, valid.stderr);
    const messages = (await readFile(output, 'utf8')).trim().split('\n').map((line) => JSON.parse(line));
    assert.deepEqual(messages.map((message) => message.data.id), [1]);
    assert.ok((await readFile(state, 'utf8')).length > 0);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test('each command shows its own help before opening files or starting a connector', async (t) => {
  const lines = [];
  t.mock.method(console, 'log', (line) => lines.push(line));
  t.mock.method(process.stdout, 'write', () => true);
  for (const command of ['sync', 'serve', 'import-control-plane', 'actor']) {
    for (const flag of ['-h', '--help']) {
      lines.length = 0;
      assert.equal(await runCli([command, flag]), 0);
      assert.ok(lines[0].startsWith(`Usage: airbyte ${command} `));
    }
  }
});
