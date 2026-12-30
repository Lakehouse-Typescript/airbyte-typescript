import assert from 'node:assert/strict';
import { link, mkdtemp, readFile, rm, symlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { CsvFileSource, CsvFileDestination } from '../../dist/connectors/csv-file.js';
import { JsonlFileSource, JsonlFileDestination } from '../../dist/connectors/jsonl-file.js';
import { ConfigurationError } from '../../dist/core/errors.js';
import { acquireLocalFileLock } from '../../dist/core/local-file-lock.js';
import { runLocalSync } from '../../dist/engine/sync.js';
import { FileStateStore } from '../../dist/state/file-state-store.js';
import { SqliteControlPlaneStore } from '../../dist/control-plane/sqlite-store.js';
import { ControlPlaneService } from '../../dist/control-plane/service.js';

test('Rejects shared local files before destination checks or writes', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-local-files-'));
  try {
    const original = join(directory, 'original');
    const symbolic = join(directory, 'symbolic');
    const hard = join(directory, 'hard');
    const separate = join(directory, 'separate');
    await writeFile(original, '{"id":1}\n');
    await symlink(original, symbolic);
    await link(original, hard);
    const pairs = [
      [new JsonlFileSource(), new JsonlFileDestination()],
      [new JsonlFileSource(), new CsvFileDestination()],
      [new CsvFileSource(), new JsonlFileDestination()],
      [new CsvFileSource(), new CsvFileDestination()],
    ];
    for (const [source, destination] of pairs) {
      for (const path of [original, symbolic, hard]) {
        await assert.rejects(runLocalSync({ source, destination,
          sourceConfig: { path: original }, destinationConfig: { path } }),
        (error) => error instanceof ConfigurationError && /source and destination/u.test(error.message));
        assert.equal(await readFile(original, 'utf8'), '{"id":1}\n');
      }
    }
    for (const [sourcePath, destinationPath, statePath, roles] of [
      [original, separate, symbolic, 'source and state'],
      [separate, original, hard, 'destination and state'],
    ]) {
      await assert.rejects(runLocalSync({
        source: new JsonlFileSource(), destination: new JsonlFileDestination(),
        sourceConfig: { path: sourcePath }, destinationConfig: { path: destinationPath },
        stateStore: new FileStateStore(statePath),
      }), (error) => error instanceof ConfigurationError && error.message.includes(roles));
      assert.equal(await readFile(original, 'utf8'), '{"id":1}\n');
    }
    const directoryAlias = join(directory, 'directory-alias');
    const dangling = join(directory, 'dangling');
    const future = join(directory, 'future');
    await symlink(directory, directoryAlias, 'dir');
    await symlink(future, dangling);
    for (const destinationPath of [join(directoryAlias, 'future'), dangling]) {
      await assert.rejects(runLocalSync({
        source: new JsonlFileSource(), destination: new JsonlFileDestination(),
        sourceConfig: { path: original }, destinationConfig: { path: destinationPath },
        stateStore: new FileStateStore(future),
      }), (error) => error instanceof ConfigurationError && /destination and state/u.test(error.message));
    }
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test('Cancelling a waiting file destination preserves the lock queue', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-file-lock-'));
  let release;
  try {
    const path = join(directory, 'output');
    const alias = join(directory, 'alias');
    await writeFile(path, '');
    await symlink(path, alias);
    release = await acquireLocalFileLock(path);
    const controller = new AbortController();
    const cancelled = new JsonlFileDestination().check({ path: alias }, controller.signal);
    const rejected = assert.rejects(cancelled, /Cancelled while waiting/u);
    await delay(20);
    controller.abort(new Error('Cancelled while waiting'));
    let acquired = false;
    const next = new CsvFileDestination().check({ path }).then((status) => {
      acquired = true;
      return status;
    });
    await rejected;
    await delay(20);
    assert.equal(acquired, false);
    release();
    release = undefined;
    assert.deepEqual(await next, { status: 'SUCCEEDED' });
  } finally {
    release?.();
    await rm(directory, { recursive: true, force: true });
  }
});

test('Control-plane wrappers preserve connector file path methods', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-file-wrapper-'));
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  try {
    const path = join(directory, 'input');
    await writeFile(path, '{"id":1}\n');
    class FileSource extends JsonlFileSource {
      #path = path;
      localFilePath() { return this.#path; }
    }
    class FileDestination extends JsonlFileDestination {
      #path = path;
      localFilePath() { return this.#path; }
    }
    const workspaceId = store.getDefaultWorkspace().workspaceId;
    const source = store.createSource({ name: 'Source', sourceType: 'fixture', workspaceId,
      configuration: { path }, connector: { kind: 'registered', name: 'fixture' } });
    const destination = store.createDestination({ name: 'Destination', destinationType: 'fixture', workspaceId,
      configuration: { path }, connector: { kind: 'registered', name: 'fixture' } });
    const connection = store.createConnection({ name: 'Connection', workspaceId,
      sourceId: source.sourceId, destinationId: destination.destinationId, schedule: { scheduleType: 'manual' } });
    const job = store.createJob(connection.connectionId);
    const service = new ControlPlaneService(store, { dataDirectory: directory,
      sourceConnectors: { fixture: new FileSource() }, destinationConnectors: { fixture: new FileDestination() } });
    await assert.rejects(service.runSync(job), /source and destination must use different local files/u);
    assert.equal(await readFile(path, 'utf8'), '{"id":1}\n');
  } finally { store.close(); await rm(directory, { recursive: true, force: true }); }
});
