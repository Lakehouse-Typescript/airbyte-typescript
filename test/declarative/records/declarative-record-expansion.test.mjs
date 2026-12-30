import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../../dist/connectors/declarative.js';
import { HttpClient } from '../../../dist/connectors/http.js';

function source(expander, rows) {
  const manifest = {
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items', json_schema: { type: 'object' },
      retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/items' },
        record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'], record_expander: expander } } } }],
  };
  return new DeclarativeManifestSource(manifest, { client: new HttpClient({ maxRetries: 0,
    fetcher: async () => Response.json({ rows }),
  }) });
}

async function read(expander, rows) {
  const reader = source(expander, rows);
  const catalog = await reader.discover({});
  const records = [];
  for await (const message of await reader.read({}, { streams: [{ stream: catalog.streams[0],
    sync_mode: 'full_refresh', destination_sync_mode: 'append' }] })) {
    if (message.type === 'RECORD') records.push(message.record.data);
  }
  return records;
}

const expander = (options = {}) => ({ type: 'RecordExpander', expand_records_from_field: ['children'], ...options });
const parent = (parent_path, record_path) => ({ type: 'ParentFieldPath', parent_path, record_path });

test('copies parent values into nested objects and arrays without altering the parent', async () => {
  const row = { id: 'p', attributes: { region: 'eu' }, children: [{ id: 'c' }, 'scalar', null] };
  const result = await read(expander({ remain_original_record: true, parent_fields: [
    parent(['id'], ['context', '0', 'parent_id']), parent(['attributes', 'region'], ['context', '1', 'region']),
    parent(['missing'], ['missing_value']),
  ] }), [row]);
  assert.deepEqual(result.map(({ context, missing_value, original_record }) => [context, missing_value, original_record]),
    Array.from({ length: 3 }, () => [[{ parent_id: 'p' }, { region: 'eu' }], null, row]));
  assert.deepEqual(result.map(({ value }) => value), [undefined, 'scalar', null]);
  assert.deepEqual(row.children, [{ id: 'c' }, 'scalar', null]);
});

test('expands wildcard paths and emits an empty parent only when requested', async () => {
  const rows = [{ id: 'a', sections: [{ items: [{ id: 1 }] }, { items: [{ id: 2 }] }] },
    { id: 'b', sections: [] }, { id: 'c', sections: [{ items: [] }] }];
  const options = expander({ expand_records_from_field: ['sections', '*', 'items'], on_no_records: 'emit_parent' });
  assert.deepEqual(await read(options, rows), [{ id: 1 }, { id: 2 }, rows[1], rows[2]]);
  options.on_no_records = 'skip';
  assert.deepEqual(await read(options, rows), [{ id: 1 }, { id: 2 }]);
});

test('merges parent fields while preferring child values and preserves truncation warnings', async () => {
  const warnings = [];
  const warn = console.warn;
  console.warn = (message) => warnings.push(message);
  try {
    const rows = [{ id: 'p', children: { has_more: true, total_count: 5, data: [{ id: 'child', value: 1 }] } },
      { id: 'q', children: { has_more: true, total_count: 2, data: [] } }];
    const result = await read(expander({ expand_records_from_field: ['children', 'data'], merge_parent: true,
      truncation_indicator_path: ['children', 'has_more'], on_no_records: 'emit_parent' }), rows);
    assert.deepEqual(result, [{ id: 'child', value: 1, children: { has_more: true, total_count: 5 } }, rows[1]]);
    assert.equal(warnings.length, 1);
    assert.match(warnings[0], /1 embedded item.*5 total/u);
  } finally {
    console.warn = warn;
  }
});

test('rejects invalid expansion settings and unsafe parent paths', async () => {
  const cases = [
    [expander({ remain_original_record: 'yes' }), /remain_original_record must be a boolean/u],
    [expander({ merge_parent: 1 }), /merge_parent must be a boolean/u],
    [expander({ merge_parent: true, expand_records_from_field: ['*'] }), /does not support wildcard/u],
    [expander({ on_no_records: 'ignore' }), /on_no_records must be skip or emit_parent/u],
    [expander({ parent_fields: {} }), /parent_fields must be an array/u],
    [expander({ parent_fields: [parent([], ['id'])] }), /paths must not be empty/u],
    [expander({ parent_fields: [parent(['id'], ['*'])] }), /cannot contain glob characters/u],
    [expander({ truncated_list_retriever: { type: 'SimpleRetriever' } }), /requires truncation_indicator_path/u],
    [expander({ truncation_indicator_path: ['*'], truncated_list_retriever: {} }), /truncation_indicator_path cannot contain glob/u],
    [expander({ expand_records_from_field: ['*'], truncation_indicator_path: ['more'], truncated_list_retriever: {} }), /expand_records_from_field cannot contain glob/u],
  ];
  for (const [options, message] of cases) await assert.rejects(read(options, [{ id: 'p', children: [] }]), message);
  for (const [child, path, message] of [
    [{ context: [7] }, ['context', '0', 'id'], /crosses a non-object/u],
    [{ context: [] }, ['context', 'label'], /array path must use an index/u],
    [{ context: [] }, ['context', '100001'], /array path must use an index/u],
    [{ context: 'text' }, ['context', 'id'], /crosses a non-object/u],
  ]) {
    await assert.rejects(read(expander({ parent_fields: [parent(['id'], path)] }), [{ id: 'p', children: [child] }]), message);
  }
});
