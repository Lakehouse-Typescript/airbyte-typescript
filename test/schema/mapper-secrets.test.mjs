import assert from 'node:assert/strict';
import test from 'node:test';
import { setImmediate } from 'node:timers/promises';
import { connectionMapperSecretCoordinates, transformConnectionMapperKeys } from '../../dist/control-plane/mapper-secrets.js';

for (const field of ['catalog', 'configurations']) {
  test(`${field} waits for all mapper writes before reporting a failure`, async () => {
    let finishWrite;
    const write = new Promise((resolve) => { finishWrite = resolve; });
    const mapper = (key) => ({ name: 'encryption', config: { key } });
    const streams = ['first', 'second'].map((name) => ({
      ...(field === 'catalog' ? { stream: { name } } : { name }),
      mappers: [mapper(name)],
    }));
    let settled = false;
    const result = transformConnectionMapperKeys({ [field]: { streams } }, async (key) => {
      if (key === 'first') throw new Error('write failed');
      await write;
      return { _secret: 'created' };
    }).then(() => { settled = true; }, (error) => { settled = true; return error; });
    await setImmediate();
    assert.equal(settled, false);
    finishWrite();
    assert.match((await result).message, /write failed/u);
  });
}

test('waits for every mapper in a stream after one write fails', async () => {
  let finishWrite;
  const write = new Promise((resolve) => { finishWrite = resolve; });
  const mappers = ['first', 'second'].map((key) => ({ name: 'encryption', config: { key } }));
  let settled = false;
  const result = transformConnectionMapperKeys({ catalog: { streams: [{ stream: { name: 'items' }, mappers }] } },
    async (key) => {
      if (key === 'first') throw new Error('write failed');
      await write;
      return { _secret: 'created' };
    }).then(() => { settled = true; }, (error) => { settled = true; return error; });
  await setImmediate();
  assert.equal(settled, false);
  finishWrite();
  assert.match((await result).message, /write failed/u);
});

test('transforms supported encryption mapper shapes and preserves previous coordinates', async () => {
  const previous = { configurations: { streams: [{ streamName: 'items', streamNamespace: 'public', mappers: [
    { type: 'EncryptionMapper', mapperConfiguration: { config: { key: { _secret: 'old-1' } } } },
    { Encryption: { key: { _secret: 'old-2' } } },
    { name: 'encryption', key: { _secret: 'old-3' } },
    { name: 'other', config: { key: 'untouched' } },
  ] }] } };
  const input = structuredClone(previous);
  const calls = [];
  const output = await transformConnectionMapperKeys(input, async (key, address, old) => {
    calls.push({ key, address, old });
    return { _secret: key._secret + '-updated' };
  }, previous);
  assert.deepEqual(calls.map(({ address, old }) => [JSON.parse(address), old._secret]), [
    [['items', 'public', 0], 'old-1'], [['items', 'public', 1], 'old-2'], [['items', 'public', 2], 'old-3'],
  ]);
  assert.deepEqual(connectionMapperSecretCoordinates(output), ['old-1-updated', 'old-2-updated', 'old-3-updated']);
  assert.deepEqual(input, previous);
  assert.deepEqual(output.configurations.streams[0].mappers[3], input.configurations.streams[0].mappers[3]);
});
