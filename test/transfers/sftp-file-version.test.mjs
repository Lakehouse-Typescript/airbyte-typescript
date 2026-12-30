import assert from 'node:assert/strict';
import { Readable } from 'node:stream';
import test from 'node:test';
import { SftpFileStreamReader } from '../../dist/connectors/sftp-file.js';
import { FileHistoryCheckpoint } from '../../dist/connectors/file-based.js';

const config = { host: 'example.com', user: 'reader', host_key_fingerprint: 'A'.repeat(43) };
const file = { uri: 'sftp://reader@example.com:22/data', relativePath: 'data', name: 'data',
  modifiedAt: '2025-01-01T00:00:00.000Z', sizeBytes: 4, version: '4:1735689600:33188' };

function fixture() {
  const details = { size: 4, mtime: 1735689600, mode: 33188, isFile: () => true };
  const requests = [];
  let closed = 0;
  const reader = new SftpFileStreamReader();
  reader.openSession = async () => ({
    sftp: {
      stat: (_path, callback) => callback(undefined, { ...details }),
      createReadStream: (_path, options) => {
        requests.push(options);
        return Readable.from([options?.end === 1 ? 'ab' : 'abcd']);
      },
    },
    track: () => {},
    close: () => { closed += 1; },
  });
  return { reader, details, requests, closed: () => closed };
}

test('SFTP checks listed metadata before and after reading', async () => {
  const { reader, details, requests, closed } = fixture();
  const chunks = [];
  for await (const chunk of reader.openFile(config, file)) chunks.push(chunk);
  assert.equal(Buffer.concat(chunks).toString(), 'abcd');
  assert.deepEqual(requests[0], { start: 0, end: 3 });
  assert.equal(Buffer.from(await reader.readFileRange(config, file, 0, 2)).toString(), 'ab');
  await assert.rejects(async () => {
    for await (const _chunk of reader.openFile(config, file)) details.mtime += 1;
  }, /changed during the sync/u);
  await assert.rejects(reader.readFileRange(config, file, 0, 2), /changed during the sync/u);
  assert.equal(closed(), 4);
});

test('SFTP rereads files when the server provides no modification time', async () => {
  const { reader, details } = fixture();
  details.mtime = 0;
  const files = [];
  for await (const listed of reader.listFiles(config, { urls: [file.uri] })) files.push(listed);
  assert.equal(files[0].modifiedAtReliable, false);
  assert.equal(files[0].versionReliable, false);
  const checkpoint = new FileHistoryCheckpoint('records', undefined, {}, files, 1);
  const saved = checkpoint.complete(files[0]).state.stream.stream_state;
  assert.equal(new FileHistoryCheckpoint('records', undefined, saved, files, 1).changed(files[0]), true);
  details.mtime = 1735689600;
  const dated = [];
  for await (const listed of reader.listFiles(config, { urls: [file.uri] })) dated.push(listed);
  const datedState = new FileHistoryCheckpoint('records', undefined, {}, dated, 1).complete(dated[0]).state.stream.stream_state;
  assert.equal(new FileHistoryCheckpoint('records', undefined, datedState, dated, 1).changed(dated[0]), false);
});
