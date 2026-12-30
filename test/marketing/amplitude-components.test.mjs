import assert from 'node:assert/strict';
import test from 'node:test';
import { ActiveUsersRecordExtractor, AverageSessionLengthRecordExtractor, TransformDatetimesToRFC3339 }
  from '../../dist/connectors/amplitude/components.js';

test('Amplitude extracts session lengths and active user series', () => {
  const sessions = new AverageSessionLengthRecordExtractor();
  assert.deepEqual(sessions.extractRecords({ data: { xValues: ['2025-01-01', '2025-01-02', null],
    series: [[12, 0, { nested: ['value', true] }]] } }), [
    { date: '2025-01-01', length: 12 }, { date: '2025-01-02', length: 0 },
    { date: null, length: { nested: ['value', true] } },
  ]);
  assert.deepEqual(sessions.extractRecords({ data: { xValues: [1, 2], series: [[NaN, undefined]] } }), []);
  for (const body of [null, {}, { data: { xValues: [] } }, { data: { xValues: [1], series: [null] } }]) {
    assert.deepEqual(sessions.extractRecords(body), []);
  }
  const active = new ActiveUsersRecordExtractor();
  assert.deepEqual(active.extractRecords({ data: { xValues: ['one', 'two'], seriesLabels: ['active', 'new'],
    series: [[10, 11], [2, null]] } }), [
    { date: 'one', statistics: { active: 10, new: 2 } },
    { date: 'two', statistics: { active: 11, new: null } },
  ]);
  assert.deepEqual(active.extractRecords({ data: { xValues: [1], series: [] } }), []);
});

test('Amplitude converts event timestamps and preserves fractional precision', () => {
  const transform = new TransformDatetimesToRFC3339({});
  const record = { event_time: '2025-01-01 03:04:05.123456+0200',
    server_upload_time: '2025-01-01T01:04:05.000Z', processed_time: '', other: 'unchanged' };
  assert.deepEqual(transform.transform(record, {}), { event_time: '2025-01-01T01:04:05.123456Z',
    server_upload_time: '2025-01-01T01:04:05Z', processed_time: '', other: 'unchanged' });
  assert.throws(() => transform.transform({ event_time: 'invalid' }, {}), /invalid datetime/u);
});
