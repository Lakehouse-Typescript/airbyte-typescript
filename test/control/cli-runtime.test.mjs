import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, rm, symlink } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { runCli } from '../../dist/cli.js';

const cli = fileURLToPath(new URL('../../dist/cli.js', import.meta.url));
test('npm bin symlink runs the CLI', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'airbyte-bin-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const bin = join(dir, 'airbyte');
  await symlink(cli, bin, 'file');
  const help = spawnSync(process.execPath, [bin, '--help'], { encoding: 'utf8' });
  assert.equal(help.status, 0, help.stderr);
  assert.match(help.stdout, /airbyte sync/u);
});

function run(args) {
  return spawnSync(process.execPath, [cli, ...args], { encoding: 'utf8', timeout: 15000 });
}

test('CLI help, actor commands and validation expose useful results', async () => {
  const help = run(['--help']);
  assert.equal(help.status, 0);
  assert.match(help.stdout, /airbyte sync/u);
  assert.match(help.stdout, /Built-in sources:/u);
  const source = run(['actor', 'source', 'jsonl-file', 'spec']);
  assert.equal(source.status, 0, source.stderr);
  assert.equal(JSON.parse(source.stdout).type, 'SPEC');
  const destination = run(['actor', 'destination', 'jsonl-file', 'spec']);
  assert.equal(destination.status, 0, destination.stderr);
  assert.equal(JSON.parse(destination.stdout).type, 'SPEC');
  for (const [args, message] of [
    [['unknown'], /Unknown command/u],
    [['actor', 'invalid'], /Usage:/u],
    [['actor', 'source'], /Usage:/u],
    [['actor', 'source', 'jsonl-file', 'spec', '--connector-registry-url'], /Expected a value/u],
    [['serve', '--port', '65536'], /--port/u],
    [['serve', '--port', '1.5'], /--port/u],
    [['serve', '--socket-count', '1025'], /--socket-count/u],
    [['import-control-plane', '--from-sqlite', 'missing'], /--database-url/u],
    [['sync'], /--source/u],
    [['sync', '--source', 'jsonl-file'], /--destination/u],
  ]) {
    await assert.rejects(runCli(args), message, args.join(' '));
  }
});

test('CLI serves the workbench and shuts down cleanly', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-cli-server-'));
  let child;
  try {
    child = spawn(process.execPath, [cli, 'serve', '--port', '0', '--data-dir', directory,
      '--no-auth', '--connector-registry-url', '0'], {
      env: { ...process.env, AIRBYTE_SECRETS_KEY: 'a'.repeat(32) }, stdio: ['ignore', 'pipe', 'pipe'],
    });
    let output = '', errors = '';
    child.stderr.on('data', (chunk) => { errors += chunk; });
    const listening = new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('Server startup timed out: ' + errors)), 15000);
      child.stdout.on('data', (chunk) => {
        output += chunk;
        const match = output.match(/Airbyte API listening at (http:\/\/[^\s]+)/u);
        if (match) { clearTimeout(timer); resolve(match[1]); }
      });
      child.once('exit', (code) => { clearTimeout(timer); reject(new Error('Server exited ' + code + ': ' + errors)); });
    });
    const url = await listening;
    const response = await fetch(new URL('/api/public/v1/workspaces?limit=10', url));
    assert.equal(response.status, 200);
    assert.equal((await response.json()).data.length, 1);
    const exit = once(child, 'exit');
    child.kill('SIGTERM');
    assert.deepEqual(await exit, [0, null]);
    child = undefined;
  } finally {
    if (child && child.exitCode === null) {
      child.kill('SIGKILL');
      await once(child, 'exit').catch(() => {});
    }
    await rm(directory, { recursive: true, force: true });
  }
});
