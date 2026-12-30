import assert from 'node:assert/strict';
import test from 'node:test';
import { RedshiftSource } from '../../dist/connectors/redshift-source.js';

const config = { host: 'localhost', database: 'db', username: 'user', ssl_mode: 'verify-full',
  fetch_size: 2, checkpoint_interval: 2 };
const relation = { table_schema: 'public', table_name: 'items', table_type: 'BASE TABLE' };
const column = (name, type, nullable = false) => ({
  column_name: name, data_type: type, is_nullable: nullable ? 'YES' : 'NO', ordinal_position: 1,
});

function fixture(columns, rows, options = {}) {
  const queries = [];
  let closed = 0;
  const source = new RedshiftSource({ clientFactory(configuration) {
    assert.equal(configuration.port, 5439);
    assert.equal(configuration.ssl.rejectUnauthorized, true);
    return {
      async connect() { if (options.connectError) throw new Error('private error'); },
      async end() { closed++; },
      query(statement, values) {
        if (typeof statement !== 'string') {
          queries.push({ text: statement.text, values: statement.values });
          const selected = statement.values?.length ? rows.filter(row => row.updated === null || row.updated >= statement.values[0]) : rows;
          let offset = 0;
          return {
            async read(size) { const part = selected.slice(offset, offset + size); offset += part.length; return part; },
            async close() {},
          };
        }
        if (statement === 'SELECT 1') return Promise.resolve({ rows: [{ '?column?': 1 }] });
        if (statement.includes('FROM information_schema.tables')) return Promise.resolve({ rows: [relation] });
        if (statement.includes('FROM information_schema.columns')) {
          assert.deepEqual(values, ['public', 'items']);
          return Promise.resolve({ rows: columns });
        }
        if (statement.includes('FROM information_schema.table_constraints')) return Promise.resolve({ rows: [{ column_name: 'id' }] });
        throw new Error('Unexpected query ' + statement);
      },
    };
  } });
  return { source, queries, closed: () => closed };
}

async function read(source, settings, stream, mode = 'full_refresh', state, cursor) {
  const messages = [];
  const catalog = { streams: [{ stream, sync_mode: mode, destination_sync_mode: 'append',
    ...(cursor === undefined ? {} : { cursor_field: cursor }) }] };
  for await (const message of source.read(settings, catalog, state ? [state] : undefined)) messages.push(message);
  return messages;
}

test('Redshift discovers types and converts temporal, binary and SUPER values', async () => {
  const columns = [
    column('id', 'bigint'), column('count', 'integer'), column('ratio', 'double precision'),
    column('active', 'boolean'), column('amount', 'numeric'), column('date', 'date'),
    column('updated', 'timestamp with time zone'), column('time', 'time with time zone'),
    column('bytes', 'varbyte'), column('text', 'character varying'), column('doc', 'super', true),
    column('nested', 'super'),
  ];
  const row = { id: '9007199254740993', count: 2, ratio: 1.25, active: true, amount: '123.4500',
    date: '2025-01-01', updated: '2025-01-01 12:30:00.123456+0200', time: '12:30:00+02',
    bytes: Buffer.from([0xab, 0xcd]), text: Buffer.from('hello'), doc: '{"id":1,"ok":true}',
    nested: { values: [1n, Buffer.from('abc'), new Date('2025-01-01T00:00:00Z')] } };
  const { source, queries, closed } = fixture(columns, [row]);
  assert.deepEqual(await source.check(config), { status: 'SUCCEEDED' });
  const stream = (await source.discover({ ...config, cursor_fields: { 'public.items': 'updated' } })).streams[0];
  assert.deepEqual(stream.default_cursor_field, ['updated']);
  assert.equal(stream.json_schema.properties.id.type, 'string');
  assert.equal(stream.json_schema.properties.count.type, 'integer');
  assert.equal(stream.json_schema.properties.ratio.type, 'number');
  assert.equal(stream.json_schema.properties.active.type, 'boolean');
  assert.equal(stream.json_schema.properties.date.format, 'date');
  assert.equal(stream.json_schema.properties.updated.format, 'date-time');
  assert.equal(stream.json_schema.properties.time.format, 'time');
  assert.ok(stream.json_schema.properties.doc.type.includes('null'));
  const messages = await read(source, config, stream);
  assert.deepEqual(messages.find(message => message.type === 'RECORD').record.data, {
    ...row, updated: '2025-01-01T12:30:00.123456+02:00', time: '12:30:00+02:00',
    bytes: 'abcd', text: 'hello', doc: { id: 1, ok: true },
    nested: { values: ['1', 'YWJj', '2025-01-01T00:00:00.000Z'] },
  });
  assert.match(queries[0].text, /SELECT \* FROM "public"\."items"/u);
  assert.equal(closed(), 3);
});

test('Redshift resumes incremental cursors and validates cursor configuration', async () => {
  const columns = [column('id', 'integer'), column('updated', 'integer'), column('active', 'boolean')];
  const rows = [{ id: 1, updated: 1, active: true }, { id: 2, updated: 2, active: false },
    { id: 3, updated: 3, active: true }];
  const { source, queries } = fixture(columns, rows);
  const settings = { ...config, cursor_fields: { 'public.items': 'updated' } };
  const stream = (await source.discover(settings)).streams[0];
  const first = await read(source, settings, stream, 'incremental', undefined, ['updated']);
  const checkpoint = first.find(message => message.type === 'STATE').state;
  assert.equal(checkpoint.stream.stream_state.updated, 2);
  const resumed = await read(source, settings, stream, 'incremental', checkpoint, ['updated']);
  assert.deepEqual(resumed.filter(message => message.type === 'RECORD').map(message => message.record.data.id), [2, 3]);
  assert.deepEqual(queries.at(-1).values, ['2']);
  assert.match(queries.at(-1).text, /WHERE \("updated" >= \$1 OR "updated" IS NULL\)/u);
  await assert.rejects(read(source, config, { ...stream, default_cursor_field: [] }, 'incremental'), /requires a configured cursor/u);
  await assert.rejects(read(source, settings, stream, 'incremental', undefined, ['updated', 'id']), /one configured cursor/u);
  await assert.rejects(source.discover({ ...config, cursor_fields: { 'public.items': 'missing' } }), /not found/u);
  await assert.rejects(source.discover({ ...config, cursor_fields: { 'public.items': 'active' } }), /must use a text, numeric/u);
});

test('Redshift rejects invalid values and reports connection errors safely', async () => {
  const { source } = fixture([column('id', 'integer'), column('doc', 'super')], [{ id: 1, doc: '{"n":9007199254740993}' }]);
  const stream = (await source.discover(config)).streams[0];
  await assert.rejects(read(source, config, stream), /SUPER field doc.*precision/iu);
  for (const [value, expected] of [[Infinity, /non-finite/u], [new Date(NaN), /invalid date/u], [undefined, /cannot be represented/u]]) {
    const invalid = fixture([column('id', 'integer')], [{ id: value }]).source;
    await assert.rejects(read(invalid, config, stream), expected);
  }
  assert.deepEqual(await fixture([], [], { connectError: true }).source.check(config), {
    status: 'FAILED', message: 'Redshift source connection could not be established',
  });
  for (const [changes, expected] of [
    [{ host: 'bad/host' }, /host must be/u], [{ port: 65536 }, /port must be/u],
    [{ ssl_mode: 'disable' }, /ssl_mode/u], [{ fetch_size: 0 }, /fetch_size/u],
    [{ schemas: [null] }, /schemas/u], [{ table_names: [1] }, /table_names/u],
  ]) {
    const result = await source.check({ ...config, ...changes });
    if (changes.schemas || changes.table_names) {
      await assert.rejects(source.discover({ ...config, ...changes }), expected);
    } else {
      assert.equal(result.status, 'FAILED');
      assert.match(result.message, expected);
    }
  }
});
