import assert from 'node:assert/strict';
import test from 'node:test';
import { ProcessAirbyteSource } from '../dist/runtime/process-actor.js';

test('connector diagnostics decode UTF-8 across chunks and replace incomplete bytes', async () => {
  const chunks = [];
  const script = `const bytes = Buffer.from('Fehler über Größe');
    process.stderr.write(bytes.subarray(0, 8));
    setTimeout(() => {
      process.stderr.write(bytes.subarray(8));
      process.stderr.write(Buffer.from([0xe2, 0x82]));
      process.exitCode = 1;
    }, 40);`;
  const source = new ProcessAirbyteSource({ command: process.execPath, args: ['-e', script, '--'],
    onStderr: (text) => chunks.push(text) });
  await assert.rejects(source.spec(), (error) => {
    assert.equal(error.message, 'Connector spec command ended with exit code 1: Fehler über Größe�');
    return true;
  });
  assert.equal(chunks.join(''), 'Fehler über Größe�');
});

test('connector diagnostic limits do not split a Unicode character', async () => {
  const script = `process.stderr.write('x'.repeat(16383) + '😀tail'); process.exitCode = 1;`;
  const source = new ProcessAirbyteSource({ command: process.execPath, args: ['-e', script, '--'], onStderr() {} });
  await assert.rejects(source.spec(), (error) => {
    assert.equal(error.message, 'Connector spec command ended with exit code 1: ' + 'x'.repeat(16383));
    return true;
  });
});
