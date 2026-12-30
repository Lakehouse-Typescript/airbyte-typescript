import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import test from 'node:test';

test('the Kafka native installer receives a streaming tar extractor', () => {
  const require = createRequire(import.meta.url);
  const kafkaRequire = createRequire(require.resolve('@confluentinc/kafka-javascript/package.json'));
  const installerRequire = createRequire(kafkaRequire.resolve('@mapbox/node-pre-gyp/package.json'));
  const extractor = installerRequire('tar').extract({ cwd: process.cwd() });
  if (typeof extractor.on !== 'function') {
    if (typeof extractor.catch === 'function') void extractor.catch(() => undefined);
    assert.fail('The native installer requires a streaming tar extractor');
  }
  assert.equal(typeof extractor.write, 'function');
  assert.equal(typeof extractor.end, 'function');
});
