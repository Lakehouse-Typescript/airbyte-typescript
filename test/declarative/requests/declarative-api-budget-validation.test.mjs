import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

const fixed = { type: 'FixedWindowCallRatePolicy', call_limit: 2, period: 'PT1S', matchers: [] };
const moving = { type: 'MovingWindowCallRatePolicy', rates: [{ limit: 2, interval: 'PT1S' }], matchers: [] };
const budget = (policies, extra = {}) => ({ type: 'HTTPAPIBudget', policies, ...extra });

async function read(apiBudget, fetcher = async () => Response.json({ rows: [{ id: 1 }] })) {
  const source = new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] }, api_budget: apiBudget,
    streams: [{ type: 'DeclarativeStream', name: 'items', json_schema: { type: 'object' },
      retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/items' },
        record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } } } }],
  }, { client: new HttpClient({ maxRetries: 0, fetcher }) });
  const catalog = await source.discover({});
  const records = [];
  for await (const message of await source.read({}, { streams: [{ stream: catalog.streams[0],
    sync_mode: 'full_refresh', destination_sync_mode: 'append' }] })) {
    if (message.type === 'RECORD') records.push(message.record.data);
  }
  return records;
}

test('validates budget policies and matchers before requesting data', async () => {
  const cases = [
    [{ type: 'Other', policies: [] }, /api_budget/u],
    [budget(null), /policies/u],
    [budget([], { $parameters: [] }), /parameters/u],
    [budget([{ ...fixed, matchers: null }]), /matchers/u],
    [budget([{ ...fixed, type: 'Other' }]), /not supported/u],
    [budget([{ ...fixed, call_limit: 0 }]), /positive integer/u],
    [budget([{ ...fixed, period: 'PT0S' }]), /greater than zero/u],
    [budget([{ ...moving, rates: [] }]), /rates/u],
    [budget([{ ...moving, rates: [{ limit: 1, interval: 'P1M' }] }]), /fixed-length/u],
    [budget([{ ...moving, rates: [{ limit: 1, interval: 'PT0S' }] }]), /greater than zero/u],
    [budget([{ ...fixed, matchers: [{ url_base: 'invalid' }] }]), /valid URL/u],
    [budget([{ ...fixed, matchers: [{ url_path_pattern: '[' }] }]), /regular expression/u],
    [budget([{ ...fixed, matchers: [{ weight: -1 }] }]), /positive integer/u],
    [budget([], { status_codes_for_ratelimit_hit: ['429'] }), /status_codes_for_ratelimit_hit/u],
  ];
  let calls = 0;
  for (const [value, error] of cases) {
    await assert.rejects(read(value, async () => { calls++; return Response.json({}); }), error);
  }
  assert.equal(calls, 0);
});

test('enforces request weights and validates response rate-limit headers', async () => {
  for (const policy of [fixed, moving]) {
    let calls = 0;
    await assert.rejects(read(budget([{ ...policy, matchers: [{ weight: 3 }] }]), async () => {
      calls++;
      return Response.json({ rows: [] });
    }), /exceeds/u);
    assert.equal(calls, 0);
  }
  for (const headers of [{ 'ratelimit-remaining': '-1' }, { 'ratelimit-reset': 'later' }]) {
    await assert.rejects(read(budget([fixed]), async () => Response.json({ rows: [] }, { headers })), /api_budget response header/u);
  }
  assert.deepEqual(await read(budget([{ type: 'UnlimitedCallRatePolicy', matchers: [{ method: 'POST' }] }])), [{ id: 1 }]);
  assert.deepEqual(await read(budget([{ type: 'UnlimitedCallRatePolicy', matchers: [] }])), [{ id: 1 }]);
});
