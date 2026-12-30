import assert from 'node:assert/strict';
import test from 'node:test';
import { HttpsFileStreamReader } from '../../dist/connectors/file-based.js';
import { remoteHttpStatusError, remoteOperationError } from '../../dist/connectors/remote-http-errors.js';
import { ConfigurationError, SyncError } from '../../dist/core/errors.js';

const uri = 'https://files.example/data.jsonl';
const file = { uri, name: 'data.jsonl', relativePath: 'data.jsonl', modifiedAt: '2025-01-01T00:00:00.000Z', sizeBytes: 4 };

test('remote file errors distinguish retryable statuses and network failures', () => {
  for (const status of [400, 401, 403, 404, 408, 429, 500, 503]) {
    const expected = [408, 429, 500, 503].includes(status) ? SyncError : ConfigurationError;
    const error = remoteHttpStatusError(status, 'request failed');
    assert.ok(error instanceof expected);
    if (expected === SyncError) assert.equal(error.failureType, 'transient_error');
  }
  for (const [cause, expected] of [
    [new TypeError('network'), SyncError], [Object.assign(new Error('reset'), { code: 'ECONNRESET' }), SyncError],
    [{ cause: { response: { statusCode: '503' } } }, SyncError],
    [{ $metadata: { httpStatusCode: 429 } }, SyncError],
    [{ cause: { name: 'TimeoutError' } }, SyncError],
    [{ status: 404 }, ConfigurationError], [new Error('invalid'), ConfigurationError], [null, ConfigurationError],
  ]) {
    const error = remoteOperationError(cause, 'request failed');
    assert.ok(error instanceof expected);
    assert.equal(error.cause, cause);
  }
});

test('HTTPS file operations preserve network errors and cancellation', async () => {
  const list = async (reader, signal) => {
    for await (const _ of reader.listFiles({}, { urls: [uri] }, signal)) {}
  };
  const operations = [list,
    (reader, signal) => reader.openFile({}, file, signal),
    (reader, signal) => reader.readFileRange({}, file, 0, 2, signal)];
  for (const operation of operations) {
    const network = new TypeError('offline');
    const reader = new HttpsFileStreamReader({ fetcher: async () => { throw network; } });
    await assert.rejects(operation(reader), (error) => error instanceof SyncError
      && error.failureType === 'transient_error' && error.cause === network);

    const controller = new AbortController();
    const reason = new Error('cancelled');
    const aborted = new HttpsFileStreamReader({ fetcher: async () => {
      controller.abort(reason);
      throw network;
    } });
    await assert.rejects(operation(aborted, controller.signal), (error) => error === reason);
  }
});

test('HTTPS file operations cancel failed or redirected response bodies', async () => {
  for (const [operation, status, expected] of [
    ['list', 503, SyncError], ['open', 404, ConfigurationError], ['range', 429, SyncError],
    ['open', 200, ConfigurationError], ['range', 206, ConfigurationError],
  ]) {
    let cancelled = false;
    const reader = new HttpsFileStreamReader({ fetcher: async () => {
      const body = new ReadableStream({ cancel() { cancelled = true; } });
      const response = new Response(body, { status });
      if (status === 200 || status === 206) Object.defineProperty(response, 'url', { value: 'http://files.example/file' });
      return response;
    } });
    const operationPromise = operation === 'list' ? (async () => {
      for await (const _ of reader.listFiles({}, { urls: [uri] })) {}
    })() : operation === 'open' ? reader.openFile({}, file) : reader.readFileRange({}, file, 0, 2);
    await assert.rejects(operationPromise, expected);
    assert.equal(cancelled, true, operation + ' ' + status);
  }
});
