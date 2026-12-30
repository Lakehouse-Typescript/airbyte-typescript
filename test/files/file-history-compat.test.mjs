import assert from 'node:assert/strict';
import test from 'node:test';
import { fileIdentityUri, isAtOrBeforeWatermark, pruneFileHistory, streamStateMessage,
  updateFileHistoryWatermark } from '../../dist/connectors/file-based.js';

const file = (uri, modifiedAt, extra = {}) => ({ uri, modifiedAt, name: 'data', relativePath: 'data', ...extra });
const earlier = '2025-01-01T00:00:00Z';
const later = '2025-01-02T00:00:00Z';

test('legacy file watermarks order reliable files by time and identity', () => {
  const history = { files: new Map() };
  const a = file('https://example.com/a?token=first', earlier);
  const b = file('https://example.com/b?token=second', earlier);
  const c = file('https://example.com/c', later);
  assert.equal(isAtOrBeforeWatermark(a), false);
  updateFileHistoryWatermark(history, a);
  assert.equal(history.lastFileUri, fileIdentityUri(a.uri));
  assert.equal(isAtOrBeforeWatermark(a, earlier, history.lastFileUri), true);
  assert.equal(isAtOrBeforeWatermark(b, earlier, history.lastFileUri), false);
  updateFileHistoryWatermark(history, b);
  updateFileHistoryWatermark(history, a);
  assert.equal(history.lastFileUri, fileIdentityUri(b.uri));
  updateFileHistoryWatermark(history, c);
  assert.equal(isAtOrBeforeWatermark(a, history.lastModifiedAt, history.lastFileUri), true);
  const unreliable = file('https://example.com/z', '2025-01-03T00:00:00Z', { modifiedAtReliable: false });
  updateFileHistoryWatermark(history, unreliable);
  assert.equal(isAtOrBeforeWatermark(unreliable, history.lastModifiedAt, history.lastFileUri), false);
  assert.equal(history.lastModifiedAt, later);
});

test('legacy history pruning keeps the newest entries and redacts URL credentials', () => {
  const history = new Map();
  history.set('missing', { fingerprint: 'missing' });
  for (let index = 0; index < 10_000; index++) {
    history.set('file-' + String(index).padStart(5, '0'), { fingerprint: String(index), modifiedAt: earlier });
  }
  history.set('https://user:password@example.com/new?token=secret', { fingerprint: 'new', modifiedAt: later });
  pruneFileHistory(history);
  assert.equal(history.size, 10_000);
  assert.equal(history.has('missing'), false);
  assert.equal(history.has('file-00000'), false);
  assert.equal(history.has('file-00001'), true);
  const message = streamStateMessage('items', 'sales', history, later,
    'https://user:password@example.com/new?token=secret', 'fingerprint');
  const state = message.state.stream.stream_state;
  assert.equal(state.last_file_uri, fileIdentityUri('https://user:password@example.com/new?token=secret'));
  assert.equal(state.reader_sha256, 'fingerprint');
  assert.doesNotMatch(JSON.stringify(message), /password|token=secret/u);
});
