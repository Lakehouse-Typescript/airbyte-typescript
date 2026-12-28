import assert from 'node:assert/strict';
import { test } from 'node:test';
import { SyncJobRunner, PostgresControlPlaneStore, SqliteControlPlaneStore } from 'airbyte-typescript/control-plane';

for (const Resource of [SyncJobRunner, PostgresControlPlaneStore]) {
  test(`${Resource.name} forwards close failures on disposal`, async () => {
    const resource = Object.create(Resource.prototype);
    const failure = new Error('Cleanup failed');
    let calls = 0;
    resource.close = async () => {
      calls++;
      throw failure;
    };
    await assert.rejects(resource[Symbol.asyncDispose](), error => error === failure);
    assert.equal(calls, 1);
  });
}

test('SqliteControlPlaneStore forwards close failures on disposal', () => {
  const resource = Object.create(SqliteControlPlaneStore.prototype);
  const failure = new Error('Cleanup failed');
  let calls = 0;
  resource.close = () => {
    calls++;
    throw failure;
  };
  assert.throws(() => resource[Symbol.dispose](), error => error === failure);
  assert.equal(calls, 1);
});
