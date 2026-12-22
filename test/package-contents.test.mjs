import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { posix } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

test('the package includes every export and source-map target', () => {
  const root = fileURLToPath(new URL('..', import.meta.url));
  const args = ['pack', '--dry-run', '--ignore-scripts', '--json'];
  const npm = process.env.npm_execpath;
  const output = npm
    ? execFileSync(process.execPath, [npm, ...args], { cwd: root, encoding: 'utf8', maxBuffer: 16 * 1024 * 1024 })
    : execFileSync(process.platform === 'win32' ? 'npm.cmd' : 'npm', args, {
      cwd: root, encoding: 'utf8', maxBuffer: 16 * 1024 * 1024, shell: process.platform === 'win32',
    });
  const [archive] = JSON.parse(output);
  const files = new Map(archive.files.map((file) => [file.path, file]));
  const manifest = JSON.parse(readFileSync(new URL('../package.json', import.meta.url), 'utf8'));
  const checkExports = (value) => {
    if (typeof value === 'string' && value.startsWith('./')) assert.ok(files.has(value.slice(2)), value);
    else if (value && typeof value === 'object') Object.values(value).forEach(checkExports);
  };
  for (const entry of [manifest.exports, manifest.bin, manifest.main, manifest.types]) checkExports(entry);
  assert.ok(files.get('dist/cli.js').mode & 0o111, 'CLI must be executable');
  for (const name of ['spec/airbyte_protocol_v0.yaml', 'spec/AIRBYTE_PROTOCOL_LICENSE', 'LICENSE', 'NOTICE']) {
    assert.ok(files.has(name), name);
  }
  const maps = [...files.keys()].filter((name) => name.startsWith('dist/') && name.endsWith('.map'));
  assert.ok(maps.length > 0);
  for (const name of maps) {
    const map = JSON.parse(readFileSync(new URL(`../${name}`, import.meta.url), 'utf8'));
    for (const source of map.sources ?? []) {
      const target = posix.normalize(posix.join(posix.dirname(name), map.sourceRoot ?? '', source));
      assert.ok(files.has(target), `${name} refers to missing ${target}`);
    }
  }
});
