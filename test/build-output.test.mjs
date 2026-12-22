import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { copyFile, lstat, mkdir, mkdtemp, readFile, rm, symlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';

async function fixture(t) {
  const root = await mkdtemp(join(tmpdir(), 'airbyte-build-output-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  await mkdir(join(root, 'scripts'));
  const script = join(root, 'scripts', 'clean-dist.mjs');
  await copyFile(new URL('../scripts/clean-dist.mjs', import.meta.url), script);
  return { root, run: () => spawnSync(process.execPath, [script], { encoding: 'utf8' }) };
}

test('clears generated output while preserving sibling files', async (t) => {
  const { root, run } = await fixture(t);
  await mkdir(join(root, 'dist', 'nested'), { recursive: true });
  await writeFile(join(root, 'dist', 'nested', 'old.js'), 'old');
  await writeFile(join(root, 'source.ts'), 'source');
  assert.equal(run().status, 0);
  await assert.rejects(lstat(join(root, 'dist')), { code: 'ENOENT' });
  assert.equal(await readFile(join(root, 'source.ts'), 'utf8'), 'source');
  assert.equal(run().status, 0);
});

test('refuses to clear a symbolic link or a file', async (t) => {
  const { root, run } = await fixture(t);
  const target = join(root, 'outside');
  await mkdir(target);
  await writeFile(join(target, 'keep'), 'keep');
  await symlink(target, join(root, 'dist'));
  const linked = run();
  assert.notEqual(linked.status, 0);
  assert.match(linked.stderr, /cannot be a symbolic link/);
  assert.equal(await readFile(join(target, 'keep'), 'utf8'), 'keep');
  await rm(join(root, 'dist'));
  await writeFile(join(root, 'dist'), 'keep');
  assert.notEqual(run().status, 0);
  assert.equal(await readFile(join(root, 'dist'), 'utf8'), 'keep');
});
