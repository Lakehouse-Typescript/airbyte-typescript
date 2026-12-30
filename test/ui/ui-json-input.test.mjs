import assert from 'node:assert/strict';
import { once } from 'node:events';
import test from 'node:test';
import { parseDecimalWithNumberFidelity } from '../../dist/core/json.js';
import { createControlPlaneHttpServer } from '../../dist/control-plane/http-server.js';

test('numeric input preserves decimal values across common input forms', () => {
  for (const [input, expected] of [['.5', 0.5], ['+001.2500', 1.25], ['1e-7', 1e-7], ['-0', -0], ['1.', 1]]) {
    assert.equal(parseDecimalWithNumberFidelity(input), expected);
  }
  for (const input of ['9007199254740993', '1.0000000000000001', '1e400', '1e-400']) {
    assert.throws(() => parseDecimalWithNumberFidelity(input), /precision/iu);
  }
  for (const input of ['', 'Infinity', '0x10', '1.2.3']) {
    assert.throws(() => parseDecimalWithNumberFidelity(input), /decimal/iu);
  }
});

test('serves the shared JSON parser used by the browser editor', async () => {
  const server = createControlPlaneHttpServer({ service: {}, jobRunner: {}, authenticationDisabled: true });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const base = `http://127.0.0.1:${server.address().port}`;
  try {
    const app = await fetch(base + '/ui/app.js');
    assert.equal(app.status, 200);
    const script = await app.text();
    assert.match(script, /from ['"]\.\.\/core\/json\.js['"]/u);
    assert.match(script, /parseEditableJson\(jsonEditor\.value\)/u);
    const parser = await fetch(base + '/core/json.js');
    assert.equal(parser.status, 200);
    assert.match(parser.headers.get('content-type'), /javascript/u);
    assert.match(await parser.text(), /export function parseDecimalWithNumberFidelity/u);
  } finally {
    server.close();
    await once(server, 'close');
  }
});
