import assert from 'node:assert/strict';
import { Readable } from 'node:stream';
import test from 'node:test';
import { AzureBlobFileStreamReader, createAzureBlobServiceClient, parseAzureBlobConfiguration } from '../../dist/connectors/azure-blob-file.js';
import { GcsFileStreamReader, createGcsStorageOptions, parseGcsConfiguration } from '../../dist/connectors/gcs-file.js';
import { ConfigurationError, SyncError } from '../../dist/core/errors.js';

async function list(reader, config, globs = ['**']) {
  const files = [];
  for await (const file of reader.listFiles(config, { globs })) files.push(file);
  return files;
}
const azure = { storage_account: 'account', container: 'container', prefix: 'data/' };
const gcs = { bucket: 'my-bucket', prefix: 'data/', authentication: { type: 'anonymous' } };
const azureFile = { uri: 'azblob://account/container/data/file.json', name: 'file.json', relativePath: 'file.json',
  modifiedAt: '2024-01-01T00:00:00Z', sizeBytes: 4, version: 'etag' };
const gcsFile = { ...azureFile, uri: 'gs://my-bucket/data/file.json' };

test('validates cloud credentials, endpoints and storage settings', () => {
  for (const [config, error] of [
    [{ ...azure, storage_account: 'Bad' }, /storage_account/u],
    [{ ...azure, container: 'bad--name' }, /container/u],
    [{ ...azure, prefix: 1 }, /string/u],
    [{ ...azure, endpoint: ' ' }, /non-empty/u],
    [{ ...azure, endpoint: 'bad' }, /absolute/u],
    [{ ...azure, endpoint: 'http://localhost' }, /HTTPS/u],
    [{ ...azure, endpoint: 'https://user@example.com' }, /without credentials/u],
    [{ ...azure, endpoint: 'https://example.com?sig=x' }, /without credentials/u],
    [{ ...azure, authentication: { type: 'unknown' } }, /authentication.type/u],
    [{ ...azure, authentication: { type: 'anonymous', shared_key: 'secret' } }, /shared_key requires/u],
    [{ ...azure, authentication: { type: 'anonymous', sas_token: 'sig=x' } }, /sas_token requires/u],
    [{ ...azure, authentication: { type: 'sas_token', sas_token: 'no-signature' } }, /valid SAS/u],
  ]) assert.throws(() => parseAzureBlobConfiguration(config), error);
  let clientArgs;
  const sas = parseAzureBlobConfiguration({ ...azure, endpoint: 'http://localhost:10000/account', allow_insecure_http: true,
    authentication: { type: 'sas_token', sas_token: '?sig=token&sp=rl' } });
  createAzureBlobServiceClient(sas, (...args) => { clientArgs = args; return {}; });
  assert.equal(clientArgs[0], 'http://localhost:10000/account?sig=token&sp=rl');
  assert.equal(clientArgs[1], undefined);
  const key = parseAzureBlobConfiguration({ ...azure, authentication: { type: 'shared_key', shared_key: 'YQ==' } });
  createAzureBlobServiceClient(key, (...args) => { clientArgs = args; return {}; });
  assert.equal(clientArgs[1].accountName, 'account');
  assert.throws(() => createAzureBlobServiceClient(key, () => { throw new Error('client failed'); }), /create the Azure/u);

  for (const [config, error] of [
    [{ ...gcs, bucket: '127.0.0.1' }, /bucket/u],
    [{ ...gcs, bucket: 'bad..name' }, /bucket/u],
    [{ ...gcs, project_id: ' ' }, /project_id/u],
    [{ ...gcs, user_project: '' }, /user_project/u],
    [{ ...gcs, user_agent: 'agent\nextra' }, /user_agent/u],
    [{ ...gcs, authentication: { type: 'invalid' } }, /authentication.type/u],
    [{ ...gcs, authentication: { type: 'anonymous', service_account_json: '{}' } }, /requires/u],
    [{ ...gcs, authentication: { type: 'service_account' } }, /required/u],
    [{ ...gcs, authentication: { type: 'service_account', service_account_json: '{' } }, /valid JSON/u],
    [{ ...gcs, authentication: { type: 'service_account', service_account_json: '{}' } }, /service-account key/u],
  ]) assert.throws(() => parseGcsConfiguration(config), error);
  const credentials = { type: 'service_account', client_email: 'test@example.com', private_key: 'fixture', project_id: 'project' };
  const settings = parseGcsConfiguration({ ...gcs, user_agent: 'fixture', user_project: 'payer',
    authentication: { type: 'service_account', service_account_json: JSON.stringify(credentials) } });
  assert.equal(settings.projectId, 'project');
  const options = createGcsStorageOptions(settings);
  assert.equal(options.projectId, 'project');
  assert.equal(options.userAgent, 'fixture');
  assert.ok(options.authClient);
});

test('lists Azure blobs with reliable metadata and handles listing and range failures', async () => {
  let listOptions, download;
  const reader = new AzureBlobFileStreamReader({ clientFactory: () => ({ getContainerClient: () => ({
    async *listBlobsFlat(options) {
      listOptions = options;
      yield { name: 'data/' , properties: {} };
      yield { name: 'data/file.json', properties: { lastModified: new Date('2024-01-01Z'), contentLength: 4, etag: 'etag' } };
      yield { name: 'data/unknown.json', properties: { lastModified: new Date('bad'), contentLength: -1 } };
      yield { name: 'data/ignored.txt', properties: {} };
    },
    getBlobClient: () => ({ download: async () => {
      if (download instanceof Error) throw download;
      return download;
    } }),
  }) }) });
  const files = await list(reader, azure, ['*.json']);
  assert.deepEqual(listOptions, { prefix: 'data/' });
  assert.equal(files.length, 2);
  assert.deepEqual(files[0], { ...azureFile, modifiedAt: '2024-01-01T00:00:00.000Z', modifiedAtReliable: true });
  assert.equal(files[1].modifiedAtReliable, false);
  assert.equal(files[1].sizeBytes, undefined);
  await assert.rejects(list(reader, azure, ['../escape']), /relative path/u);
  await assert.rejects(list(reader, azure, []), /non-empty glob/u);
  await assert.rejects(reader.openFile(azure, { ...azureFile, uri: 'azblob://other/container/file' }), /storage account/u);
  await assert.rejects(reader.openFile(azure, { ...azureFile, uri: 'azblob://account/other/file' }), /container/u);
  assert.equal((await reader.readFileRange(azure, azureFile, 1, 1)).byteLength, 0);
  await assert.rejects(reader.readFileRange(azure, azureFile, 0, 5), /byte range/u);
  for (const [response, error] of [
    [{}, /did not return a byte range/u],
    [{ etag: 'etag', readableStreamBody: Readable.from(['a']) }, /incomplete byte range/u],
    [{ etag: 'etag', readableStreamBody: Readable.from(['abc']) }, /more data/u],
    [Object.assign(new Error('precondition'), { statusCode: 412 }), /changed during the sync/u],
    [new Error('request failed'), /Could not read Azure blob range/u],
  ]) {
    download = response;
    await assert.rejects(reader.readFileRange(azure, azureFile, 0, 2), error);
  }
  download = {};
  await assert.rejects(reader.openFile(azure, azureFile), /did not return a readable stream/u);
  const failed = new AzureBlobFileStreamReader({ clientFactory: () => ({ getContainerClient: () => ({
    async *listBlobsFlat() { throw new Error('failed ?sig=secret'); },
  }) }) });
  await assert.rejects(list(failed, azure), (error) => /Could not list blobs/u.test(error.message)
    && !error.message.includes('secret'));
  reader.close();
});

test('pages public GCS listings and validates metadata and responses', async () => {
  const urls = [];
  let response;
  const reader = new GcsFileStreamReader({ fetcher: async (input) => {
    const url = new URL(input);
    urls.push(url);
    if (response) return response();
    if (url.searchParams.has('pageToken')) return Response.json({ items: [{ name: 'data/two.json', size: '2' }] });
    return Response.json({ nextPageToken: 'next', items: [null, { name: 'other.json' }, { name: 'data/' },
      { name: 'data/file.json', size: '4', updated: '2024-01-01T00:00:00Z', generation: '12' }] });
  } });
  const files = await list(reader, { ...gcs, user_project: 'payer', user_agent: 'fixture' }, ['*.json']);
  assert.equal(files.length, 2);
  assert.equal(files[0].generation, '12');
  assert.equal(files[0].sizeBytes, 4);
  assert.equal(files[1].modifiedAtReliable, false);
  assert.equal(urls[1].searchParams.get('pageToken'), 'next');
  assert.equal(urls[0].searchParams.get('userProject'), 'payer');
  await assert.rejects(list(reader, gcs, ['/absolute']), /relative path/u);
  await assert.rejects(list(reader, gcs, []), /non-empty glob/u);
  for (const [makeResponse, error] of [
    [() => new Response('{'), /invalid object-list response/u],
    [() => Response.json({ items: {} }), /invalid object-list response/u],
    [() => Response.json({ items: [{ name: 'data/a.json', size: '-1' }] }), /invalid size/u],
    [() => Response.json({ items: [{ name: 'data/a.json', updated: 'invalid' }] }), /update timestamp/u],
    [() => Response.json({ nextPageToken: 'repeat' }), /repeated object-list page token/u],
    [() => new Response('unavailable', { status: 503 }), SyncError],
    [() => new Response('forbidden', { status: 403 }), ConfigurationError],
  ]) {
    response = makeResponse;
    await assert.rejects(list(reader, gcs, ['*.json']), error);
  }
  reader.close();
});

test('validates GCS range responses and object references', async () => {
  let response;
  const reader = new GcsFileStreamReader({ fetcher: async () => {
    if (response instanceof Error) throw response;
    return response();
  } });
  assert.equal(await reader.readFileRange(gcs, { ...gcsFile, sizeBytes: undefined }, 0, 1), undefined);
  assert.equal((await reader.readFileRange(gcs, gcsFile, 1, 1)).byteLength, 0);
  await assert.rejects(reader.readFileRange(gcs, gcsFile, 2, 5), /byte range/u);
  await assert.rejects(reader.openFile(gcs, { ...gcsFile, uri: 'gs://other/file' }), /reference bucket/u);
  await assert.rejects(reader.openFile(gcs, { ...gcsFile, uri: 'gs://my-bucket/' }), /object name/u);
  await assert.rejects(reader.openFile(gcs, { ...gcsFile, generation: '0' }), /invalid generation/u);
  response = () => new Response('abcd', { status: 200 });
  assert.equal(await reader.readFileRange(gcs, gcsFile, 0, 2), undefined);
  for (const [makeResponse, error] of [
    [() => new Response('bad', { status: 404 }), ConfigurationError],
    [() => new Response('bad', { status: 503 }), SyncError],
    [() => new Response('ab', { status: 206 }), /Content-Range/u],
    [() => new Response('a', { status: 206, headers: { 'content-range': 'bytes 0-1/4' } }), /incomplete byte range/u],
    [() => new Response('abc', { status: 206, headers: { 'content-range': 'bytes 0-1/4' } }), /more data/u],
  ]) {
    response = makeResponse;
    await assert.rejects(reader.readFileRange(gcs, gcsFile, 0, 2), error);
  }
  response = new Error('network failed');
  await assert.rejects(reader.openFile(gcs, gcsFile), /Could not read public GCS object/u);
  const controller = new AbortController();
  controller.abort(new Error('cancelled'));
  await assert.rejects(reader.openFile(gcs, gcsFile, controller.signal), /cancelled/u);
  reader.close();
});
