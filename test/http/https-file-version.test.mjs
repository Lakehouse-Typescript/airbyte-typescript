import assert from 'node:assert/strict';
import test from 'node:test';
import { FileBasedSource, HttpsFileStreamReader } from '../../dist/connectors/file-based.js';

const uri = 'https://files.example/data.jsonl';
const modified = 'Wed, 01 Jan 2025 00:00:00 GMT';
const config = { streams: [{ name: 'records', format: 'jsonl', urls: [uri], user_schema: { id: 'integer' } }] };

async function listedReader(fetcher) {
  const reader = new HttpsFileStreamReader({ fetcher });
  const files = [];
  for await (const file of reader.listFiles(config, config.streams[0])) files.push(file);
  return { reader, file: files[0] };
}

test('HTTPS downloads and ranges use the listed strong ETag', async () => {
  const requests = [];
  const { reader, file } = await listedReader(async (_url, init) => {
    requests.push(init);
    if (init.method === 'HEAD') return new Response(null, { headers: { etag: '"v1"', 'last-modified': modified, 'content-length': '4' } });
    if (init.headers.has('range')) return new Response('ab', { status: 206, headers: { etag: '"v1"', 'content-range': 'bytes 0-1/4' } });
    return new Response('abcd', { headers: { etag: '"v1"', 'last-modified': modified } });
  });
  const chunks = [];
  for await (const chunk of await reader.openFile(config, file)) chunks.push(Buffer.from(chunk));
  assert.equal(Buffer.concat(chunks).toString(), 'abcd');
  assert.equal(Buffer.from(await reader.readFileRange(config, file, 0, 2)).toString(), 'ab');
  assert.equal(requests[1].headers.get('if-match'), '"v1"');
  assert.equal(requests[2].headers.get('if-match'), '"v1"');
  assert.equal(requests[2].headers.get('range'), 'bytes=0-1');
});

test('a changed HTTPS file stops the sync before its state is emitted', async () => {
  for (const status of [200, 412]) {
    const reader = new HttpsFileStreamReader({ fetcher: async (_url, init) => init.method === 'HEAD'
      ? new Response(null, { headers: { etag: '"v1"' } })
      : new Response('{"id":1}\n', { status, headers: { etag: '"v2"' } }) });
    const source = new FileBasedSource({ reader });
    const catalog = { streams: [{ stream: (await source.discover(config)).streams[0],
      sync_mode: 'incremental', destination_sync_mode: 'append' }] };
    const messages = [];
    await assert.rejects(async () => {
      for await (const message of source.read(config, catalog)) messages.push(message);
    }, /changed during the sync/u);
    assert.deepEqual(messages, []);
  }
});

test('HTTPS ranges reject changed validators even if the server ignores conditions', async () => {
  const { reader, file } = await listedReader(async (_url, init) => init.method === 'HEAD'
    ? new Response(null, { headers: { 'last-modified': modified, 'content-length': '4' } })
    : new Response('ab', { status: 206, headers: { 'last-modified': 'Thu, 02 Jan 2025 00:00:00 GMT', 'content-range': 'bytes 0-1/4' } }));
  await assert.rejects(reader.readFileRange(config, file, 0, 2), /changed during the sync/u);
});

test('weak ETags use Last-Modified for conditional requests', async () => {
  let headers;
  const { reader, file } = await listedReader(async (_url, init) => {
    if (init.method === 'HEAD') return new Response(null, { headers: { etag: 'W/"v1"', 'last-modified': modified } });
    headers = init.headers;
    return new Response('data', { headers: { etag: 'W/"v1"', 'last-modified': modified } });
  });
  for await (const _chunk of await reader.openFile(config, file)) {}
  assert.equal(headers.get('if-match'), null);
  assert.equal(headers.get('if-unmodified-since'), modified);
});

test('incremental HTTPS files without a reliable validator are reread', async () => {
  for (const fixture of [
    { headers: {}, reread: true },
    { headers: { etag: 'W/"v1"' }, reread: true },
    { headers: { etag: '"v1"' }, reread: false },
    { headers: { 'last-modified': modified }, reread: false },
  ]) {
    let content = '{"id":1}\n';
    let downloads = 0;
    const reader = new HttpsFileStreamReader({ fetcher: async (_url, init) => {
      if (init.method === 'HEAD') return new Response(null, { headers: fixture.headers });
      downloads += 1;
      return new Response(content, { headers: fixture.headers });
    } });
    const source = new FileBasedSource({ reader });
    const catalog = { streams: [{ stream: { name: 'records' }, sync_mode: 'incremental',
      destination_sync_mode: 'append' }] };
    async function read(states) {
      const records = [];
      let state;
      for await (const message of source.read(config, catalog, states)) {
        if (message.type === 'RECORD') records.push(message.record.data.id);
        if (message.type === 'STATE') state = message.state;
      }
      return { records, state };
    }
    const first = await read();
    content = '{"id":2}\n';
    const second = await read([first.state]);
    assert.deepEqual(first.records, [1]);
    assert.deepEqual(second.records, fixture.reread ? [2] : []);
    assert.equal(downloads, fixture.reread ? 2 : 1);
  }
});

test('HTTPS metadata follows safe redirects and falls back to a range request', async () => {
  const requests = [];
  const reader = new HttpsFileStreamReader({ fetcher: async (input, init) => {
    const url = new URL(input);
    requests.push([url.pathname, init.method, init.headers.get('range'), init.headers.get('user-agent')]);
    assert.equal(init.redirect, 'manual');
    if (url.pathname === '/data.jsonl') return new Response(null, { status: 302, headers: { location: '/actual.jsonl' } });
    if (init.method === 'HEAD') return new Response(null, { status: 405 });
    return new Response('a', { status: 206, headers: { 'content-range': 'bytes 0-0/4', etag: '"v1"',
      'last-modified': modified } });
  } });
  const files = [];
  for await (const file of reader.listFiles({ user_agent: 'fixture' }, config.streams[0])) files.push(file);
  assert.deepEqual(requests.map(([path, method, range]) => [path, method, range]), [
    ['/data.jsonl', 'HEAD', null], ['/actual.jsonl', 'HEAD', null],
    ['/data.jsonl', 'GET', 'bytes=0-0'], ['/actual.jsonl', 'GET', 'bytes=0-0'],
  ]);
  assert.ok(requests.every(([, , , agent]) => agent === 'fixture'));
  assert.equal(files[0].sizeBytes, 4);
  assert.equal(files[0].version, '"v1"');
  assert.equal(files[0].modifiedAt, '2025-01-01T00:00:00.000Z');
});

test('HTTPS file reads reject invalid redirects, metadata and byte ranges', async () => {
  for (const [location, message] of [
    ['http://files.example/file', /non-HTTPS/u], ['https://user:pass@files.example/file', /invalid/u],
    ['http://[', /invalid redirect URL/u], [uri, /redirect limit/u],
  ]) {
    const reader = new HttpsFileStreamReader({ fetcher: async () =>
      new Response(null, { status: 302, headers: { location } }) });
    await assert.rejects(async () => { for await (const _ of reader.listFiles({}, config.streams[0])) {} }, message);
  }
  for (const returnedUrl of ['http://files.example/file', 'http://[']) {
    const reader = new HttpsFileStreamReader({ fetcher: async () => {
      const response = new Response(null);
      Object.defineProperty(response, 'url', { value: returnedUrl });
      return response;
    } });
    await assert.rejects(async () => { for await (const _ of reader.listFiles({}, config.streams[0])) {} }, /URL/u);
  }
  const invalid = new HttpsFileStreamReader({ fetcher: async () =>
    new Response(null, { headers: { 'last-modified': 'invalid' } }) });
  await assert.rejects(async () => { for await (const _ of invalid.listFiles({}, config.streams[0])) {} }, /Last-Modified/u);
  await assert.rejects(async () => { for await (const _ of invalid.listFiles({ user_agent: 'bad\nheader' }, config.streams[0])) {} },
    /user_agent/u);
  for (const [response, message] of [
    [() => new Response('ab', { status: 206, headers: { 'content-range': 'bytes 1-2/4' } }), /Content-Range/u],
    [() => new Response('a', { status: 206, headers: { 'content-range': 'bytes 0-1/4' } }), /expected 2/u],
    [() => new Response('', { status: 416 }), /HTTP 416/u],
  ]) {
    const { reader, file } = await listedReader(async (_url, init) => init.method === 'HEAD'
      ? new Response(null, { headers: { 'content-length': '4' } }) : response());
    await assert.rejects(reader.readFileRange({}, file, 0, 2), message);
    await assert.rejects(reader.readFileRange({}, file, 0, 5), /outside/u);
    assert.equal((await reader.readFileRange({}, file, 0, 0)).length, 0);
  }
  const { reader, file } = await listedReader(async () => new Response(null, { headers: { 'content-length': '4' } }));
  assert.equal(await reader.readFileRange({}, file, 0, 2), undefined);
});
