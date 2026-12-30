import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { EventEmitter } from 'node:events';
import { Readable } from 'node:stream';
import test from 'node:test';
import { parseSftpConfiguration, SftpFileStreamReader } from '../../dist/connectors/sftp-file.js';

const hostKey = Buffer.from('fixture host key');
const fingerprint = createHash('sha256').update(hostKey).digest('base64').replace(/=+$/u, '');
const config = { host: 'example.com', user: 'reader', port: 2222, root_directory: '/data',
  password: 'fixture', host_key_fingerprint: 'SHA256:' + fingerprint };
const stats = (kind, size = 0) => ({
  size, mtime: 1735689600, mode: 33188,
  isFile: () => kind === 'file', isDirectory: () => kind === 'directory', isSymbolicLink: () => kind === 'link',
});

function fixture({ connection = 'ready', shortRead = false } = {}) {
  const data = new Map([['/data/first.jsonl', Buffer.from('abcd')], ['/data/nested/second.jsonl', Buffer.from('efgh')],
    ['/data/ignore.txt', Buffer.from('skip')]]);
  const attrs = new Map([...data].map(([path, bytes]) => [path, stats('file', bytes.length)]));
  attrs.set('/data', stats('directory'));
  attrs.set('/data/nested', stats('directory'));
  const calls = [];
  const reader = new SftpFileStreamReader({ clientFactory: (options) => {
    calls.push(['connect', options]);
    const client = new EventEmitter();
    const sftp = new EventEmitter();
    sftp.realpath = (path, callback) => callback(undefined, path);
    sftp.readdir = (path, callback) => {
      const entries = path === '/data' ? [
        { filename: '.', attrs: stats('directory') }, { filename: '..', attrs: stats('directory') },
        { filename: 'first.jsonl', attrs: attrs.get('/data/first.jsonl') },
        { filename: 'nested', attrs: attrs.get('/data/nested') },
        { filename: 'ignore.txt', attrs: attrs.get('/data/ignore.txt') },
        { filename: 'link', attrs: stats('link') }, { filename: 'bad/name', attrs: stats('file') },
      ] : [{ filename: 'second.jsonl', attrs: attrs.get('/data/nested/second.jsonl') }];
      callback(undefined, entries);
    };
    sftp.stat = (path, callback) => {
      const value = attrs.get(path);
      callback(value ? undefined : new Error('not found'), value);
    };
    sftp.createReadStream = (path, range) => {
      calls.push(['read', path, range]);
      const bytes = data.get(path);
      const selected = range ? bytes.subarray(range.start, range.end + 1) : bytes;
      return Readable.from([shortRead ? selected.subarray(0, 1) : selected]);
    };
    sftp.end = () => calls.push(['sftp-end']);
    client.sftp = (callback) => callback(undefined, sftp);
    client.connect = () => {
      if (connection === 'ready') queueMicrotask(() => client.emit('ready'));
      else if (connection === 'close') queueMicrotask(() => client.emit('close'));
      else if (connection === 'error') queueMicrotask(() => client.emit('error', new Error('connection failed')));
    };
    client.end = () => { calls.push(['end']); queueMicrotask(() => client.emit('close')); };
    client.destroy = () => { calls.push(['destroy']); };
    return client;
  } });
  return { reader, calls, attrs };
}
async function collect(iterable) {
  const values = [];
  for await (const value of iterable) values.push(value);
  return values;
}

test('SFTP lists nested globs, verifies host keys and reads bounded ranges', async () => {
  const { reader, calls } = fixture();
  const files = await collect(reader.listFiles(config, { globs: ['*.jsonl', 'nested/*.jsonl'] }));
  assert.deepEqual(files.map((file) => file.relativePath).sort(), ['first.jsonl', 'nested/second.jsonl']);
  const first = files.find((file) => file.name === 'first.jsonl');
  assert.equal(first.uri, 'sftp://example.com:2222/data/first.jsonl');
  assert.equal(first.modifiedAt, '2025-01-01T00:00:00.000Z');
  const connection = calls.find(([kind]) => kind === 'connect')[1];
  assert.equal(connection.username, 'reader');
  assert.equal(connection.password, 'fixture');
  assert.equal(connection.hostVerifier(hostKey), true);
  assert.equal(connection.hostVerifier(Buffer.from('another key')), false);
  assert.equal(Buffer.concat(await collect(reader.openFile(config, first))).toString(), 'abcd');
  assert.equal(Buffer.from(await reader.readFileRange(config, first, 1, 3)).toString(), 'bc');
  assert.deepEqual(await reader.readFileRange(config, first, 2, 2), new Uint8Array());
  const explicit = await collect(reader.listFiles(config, { urls: ['ssh://reader@example.com:2222/data/first.jsonl'] }));
  assert.equal(explicit[0].name, 'first.jsonl');
  assert.equal(calls.filter(([kind]) => kind === 'end').length, 4);
});

test('SFTP validates paths, changes, connection failures and cancellation', async () => {
  const { reader, attrs } = fixture();
  assert.throws(() => parseSftpConfiguration({ ...config, port: 0 }), /port/u);
  assert.throws(() => parseSftpConfiguration({ ...config, host_key_fingerprint: 'invalid' }), /fingerprint/u);
  assert.throws(() => parseSftpConfiguration({ ...config, private_key_passphrase: 'pass' }), /requires private_key/u);
  await assert.rejects(collect(reader.listFiles(config, { urls: ['sftp://other.example/data/file'] })), /match the configured/u);
  await assert.rejects(collect(reader.listFiles(config, { urls: ['sftp://example.com:2222/data'] })), /regular file/u);
  await assert.rejects(collect(reader.listFiles(config, { globs: ['../*.jsonl'] })), /relative/u);
  await assert.rejects(collect(reader.listFiles(config, { globs: ['*'], urls: [] })), /cannot combine/u);
  const [file] = await collect(reader.listFiles(config, { urls: ['sftp://example.com:2222/data/first.jsonl'] }));
  await assert.rejects(reader.readFileRange(config, file, 3, 5), /outside/u);
  attrs.get('/data/first.jsonl').mtime += 1;
  await assert.rejects(collect(reader.openFile(config, file)), /changed during the sync/u);
  const short = fixture({ shortRead: true }).reader;
  await assert.rejects(short.readFileRange(config, file, 0, 3), /fewer bytes/u);
  for (const [connection, message] of [['close', /closed before/u], ['error', /connection failed/u]]) {
    await assert.rejects(collect(fixture({ connection }).reader.listFiles(config, { globs: ['*'] })), message);
  }
  const controller = new AbortController();
  const pending = collect(fixture({ connection: 'pending' }).reader.listFiles(config, { globs: ['*'] }, controller.signal));
  controller.abort(new Error('cancelled'));
  await assert.rejects(pending, /cancelled/u);
});
