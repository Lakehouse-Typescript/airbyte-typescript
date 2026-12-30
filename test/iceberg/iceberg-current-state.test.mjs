import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { defineSchema, optional, required } from 'iceberg-typescript';
import { RestCatalog } from 'iceberg-typescript/rest';
import { LocalTable } from 'iceberg-typescript/table';
import { S3DataLakeDestination } from '../../dist/connectors/s3-data-lake-destination.js';

const config = {
  catalog_type: { type: 'REST', catalog_uri: 'https://catalog.example.com' },
  s3_bucket_name: 'orders', s3_bucket_region: 'eu-central-1', warehouse_location: 's3://orders/warehouse',
  aws_authentication: { method: 'access_key', access_key_id: 'example', secret_access_key: 'example' },
  normalize_column_names: true, cdc_mode: 'current_state',
};
const stream = {
  name: 'orders', source_defined_primary_key: [['Shop'], ['ID']],
  json_schema: { type: 'object', required: ['Shop', 'ID'], properties: {
    Shop: { type: 'string' }, ID: { type: 'integer' },
    Note: { type: ['null', 'string'] }, Amount: { type: ['null', 'integer'] },
    _ab_cdc_deleted_at: { type: ['null', 'string'], format: 'date-time' },
    _ab_cdc_truncate: { type: 'boolean' },
  } },
};
const catalog = { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append_dedup' }] };
const record = (data) => ({ type: 'RECORD', record: { stream: 'orders', emitted_at: 1, data } });
const state = { type: 'STATE', state: { type: 'STREAM', stream: {
  stream_descriptor: { name: 'orders' }, stream_state: { cursor: 10 },
} } };
const a = { Shop: 'a', ID: 1 };
const b = { Shop: 'b', ID: 1 };
const remove = (key) => record({ ...key, _ab_cdc_deleted_at: '2026-01-03T00:00:00Z' });
const truncate = record({ _ab_cdc_truncate: true });

// Only replace the REST transport. Iceberg creates, commits, reopens and scans real local files.
async function fixture(t, initialSchema) {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-cdc-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const tables = new Set();
  const open = (name = 'orders') => LocalTable.open(join(directory, name));
  async function create(name, schema) {
    const table = await LocalTable.create(join(directory, name), schema);
    tables.add(name);
    return table;
  }
  if (initialSchema) await create('orders', initialSchema);
  t.mock.method(RestCatalog, 'connect', async () => ({
    namespaceExists: async () => true,
    tableExists: async ({ name }) => tables.has(name),
    loadTable: ({ name }) => open(name),
    createTable: ({ name }, schema) => create(name, schema),
  }));
  return {
    write: (messages, settings = config, plan = catalog) =>
      Array.fromAsync(new S3DataLakeDestination().write(settings, plan, messages)),
    read: async () => (await Array.fromAsync((await open()).scan())).sort((x, y) => x.shop.localeCompare(y.shop)),
    open, create,
  };
}

test('Iceberg current state applies ordered patches, deletes and reinserts across checkpoints', async (t) => {
  const { write, read } = await fixture(t);
  await write([record({ ...a, Note: 'first', Amount: 10 }), record({ ...b, Note: 'keep' }), state]);
  await write([record({ ...a, Amount: 20 }), record({ ...a, Note: null }), state, record({ ...b, Amount: 1 })]);
  assert.deepEqual((await read()).map(({ shop, note, amount }) => [shop, note, amount]),
    [['a', null, 20n], ['b', 'keep', 1n]]);
  const changes = [remove(a), remove(a), remove(b), record({ ...b, Note: 'reinsert' }), state];
  for (let attempt = 0; attempt < 2; attempt++) {
    assert.deepEqual(await write(changes), [state.state]);
    assert.deepEqual((await read()).map(({ shop, note, amount }) => [shop, note, amount]), [['b', 'reinsert', null]]);
  }
});

test('Iceberg truncate resets old fields and replaces rows in a single merge, including an empty result', async (t) => {
  const { write, read, open } = await fixture(t);
  await write([record({ ...a, Note: 'old' }), record(b)]);
  const before = (await open()).metadata.snapshots.length;
  await write([record({ ...a, Note: 'discard' }), truncate, record(b), truncate, record({ ...a, Amount: 3 }), state]);
  assert.equal((await open()).metadata.snapshots.length, before + 1);
  assert.deepEqual((await read()).map(({ shop, note, amount }) => [shop, note, amount]), [['a', null, 3n]]);
  assert.deepEqual(await write([truncate, state, truncate]), [state.state]);
  assert.deepEqual(await read(), []);
});

test('Iceberg replays after losing the response to a committed merge, before acknowledgement', async (t) => {
  const { write, read } = await fixture(t);
  await write([record({ ...a, Note: 'keep' }), record({ ...b, Note: 'old' })]);
  const merge = LocalTable.prototype.mergeInto;
  const fault = t.mock.method(LocalTable.prototype, 'mergeInto', async function (...args) {
    await merge.apply(this, args);
    throw new Error('connection lost after commit');
  });
  const changes = [remove(b), record({ ...a, Amount: 25 }), state];
  const attempt = new S3DataLakeDestination().write(config, catalog, changes);
  await assert.rejects(attempt.next(), (error) => error.cause?.message === 'connection lost after commit');
  fault.mock.restore();
  assert.equal((await read()).length, 1);
  assert.deepEqual(await write(changes), [state.state]);
  assert.deepEqual((await read()).map(({ shop, note, amount }) => [shop, note, amount]), [['a', 'keep', 25n]]);
});

test('Iceberg retains marker rows by default and applies CDC only to incremental append-dedup', async (t) => {
  const { write, read } = await fixture(t);
  const { cdc_mode, ...defaults } = config;
  await write([remove(a)], defaults);
  assert.ok((await read())[0]._ab_cdc_deleted_at);
  const append = { streams: [{ ...catalog.streams[0], destination_sync_mode: 'append' }] };
  await write([remove(b)], config, append);
  assert.equal((await read()).length, 2);
  await assert.rejects(write([record({ Shop: 'a', _ab_cdc_deleted_at: '2026-01-03T00:00:00Z' })]), /null primary key/);
  assert.equal((await read()).length, 2);
});

function nestedOrders(addPostal = false) {
  return { streams: [{ ...catalog.streams[0], stream: { ...stream, json_schema: {
    ...stream.json_schema,
    properties: {
      ...stream.json_schema.properties,
      Customer: { type: ['object', 'null'], required: ['Customer ID'], properties: {
        'Customer ID': { type: 'integer' },
        'Customer-ID': { type: 'string' },
        Address: { type: 'object', properties: {
          City: { type: 'string' }, ...(addPostal ? { Postal: { type: ['null', 'string'] } } : {}),
        } },
        Flags: { type: 'array', items: { type: ['object', 'null'], properties: {
          Label: { type: 'string' }, Weight: { type: 'integer' },
        } } },
        Payload: { type: 'object' },
      } },
    },
  } } }] };
}

const nestedConfig = { ...config, object_mode: 'struct' };
const customer = {
  'Customer ID': 42, 'Customer-ID': 'unique', Address: { City: 'Madrid' },
  Flags: [{ Label: 'member', Weight: 2 }, null], Payload: { value: true },
};

test('Iceberg struct mode preserves nested names, lists, nulls and optional evolution on restart', async (t) => {
  const { write, read, open } = await fixture(t);
  const plan = nestedOrders();
  assert.deepEqual(await write([record({ ...a, Customer: customer }), record({ ...b, Customer: null }), state],
    nestedConfig, plan), [state.state]);
  const before = (await open()).schema.fields.find((field) => field.name === 'customer');
  assert.equal(before.type.type, 'struct');
  assert.equal(before.type.fields[0].required, true);
  assert.equal(before.type.fields[0].type, 'long');
  assert.equal(before.type.fields.find((field) => field.name === 'flags').type.element.type, 'struct');
  const rows = await read();
  assert.deepEqual(rows[0].customer, {
    customer_id: 42n, customer_id_1: 'unique', address: { city: 'Madrid' },
    flags: [{ label: 'member', weight: 2n }, null], payload: '{"value":true}',
  });
  assert.equal(rows[1].customer, null);
  await write([record({ ...b, Customer: { ...customer, Address: { City: 'Lyon', Postal: '69001' } } }), state],
    nestedConfig, nestedOrders(true));
  const after = (await open()).schema.fields.find((field) => field.name === 'customer');
  assert.equal(after.id, before.id);
  assert.equal(after.type.fields[0].id, before.type.fields[0].id);
  const updated = await read();
  assert.deepEqual(updated.map((row) => row.customer.address),
    [{ city: 'Madrid', postal: null }, { city: 'Lyon', postal: '69001' }]);
  await write([record({ ...b, Customer: null }), state], nestedConfig, nestedOrders(true));
  assert.equal((await read())[1].customer, null);
});

test('Iceberg retains declared objects as JSON text by default', async (t) => {
  const { write, read } = await fixture(t);
  await write([record({ ...a, Customer: customer })], config, nestedOrders());
  assert.deepEqual(JSON.parse((await read())[0].customer), customer);
});

function collisionPlan(names, nested = []) {
  const strings = (keys) => Object.fromEntries(keys.map(name => [name, { type: 'string' }]));
  return { streams: [{
    stream: { name: 'orders', source_defined_primary_key: [['Order-ID']], json_schema: {
      type: 'object', required: ['Order-ID'], properties: {
        ...strings(names),
        ...(nested.length === 0 ? {} : { Lines: { type: 'array', items: {
          type: 'object', properties: { Detail: { type: 'object', properties: strings(nested) } },
        } } }),
      },
    } },
    sync_mode: 'incremental', destination_sync_mode: 'append_dedup',
  }] };
}

test('Iceberg keeps key and nested field IDs across reordered and expanded normalized schemas', async (t) => {
  const { write, open } = await fixture(t);
  const initial = collisionPlan(['Order ID', 'Order-ID', 'order_id_1'], ['Item No', 'Item-No']);
  const changes = collisionPlan(['Order.ID', 'order_id_1', 'Order-ID', 'Order ID'], ['Item.No', 'Item-No', 'Item No']);
  const first = { 'Order ID': 'before', 'Order-ID': 'key', order_id_1: 'literal',
    Lines: [{ Detail: { 'Item No': 'a', 'Item-No': 'b' } }] };
  await write([record(first), state], nestedConfig, initial);
  const before = (await open()).schema;
  const ids = schema => Object.fromEntries(schema.fields.map(field => [field.name, field.id]));
  const detail = schema => schema.fields.find(field => field.name === 'lines').type.element.fields[0].type;
  assert.deepEqual(before['identifier-field-ids'], [ids(before).order_id_1]);
  const update = { ...first, 'Order ID': 'after', 'Order.ID': 'new',
    Lines: [{ Detail: { 'Item-No': 'b2', 'Item.No': 'c2', 'Item No': 'a2' } }] };
  for (let attempt = 0; attempt < 2; attempt++) {
    assert.deepEqual(await write([record(update), state], nestedConfig, changes), [state.state]);
    const current = await open();
    assert.deepEqual(current.schema['identifier-field-ids'], before['identifier-field-ids']);
    for (const [name, id] of Object.entries(ids(before))) assert.equal(ids(current.schema)[name], id);
    for (const [name, id] of Object.entries(ids(detail(before)))) assert.equal(ids(detail(current.schema))[name], id);
    assert.deepEqual(await Array.fromAsync(current.scan()), [{
      order_id: 'after', order_id_1: 'key', order_id_1_1: 'literal', order_id_2: 'new',
      lines: [{ detail: { item_no: 'a2', item_no_1: 'b2', item_no_2: 'c2' } }],
    }]);
  }
  // The first sibling disappears. Its replacement gets a fresh field ID.
  const replacement = collisionPlan(['Order#ID', 'Order-ID', 'Order.ID', 'order_id_1'], ['Item No', 'Item-No', 'Item.No']);
  const { 'Order ID': removed, ...retained } = update;
  await write([record({ ...retained, 'Order#ID': 'fresh' }), state], nestedConfig, replacement);
  const after = await open();
  assert.deepEqual(after.schema['identifier-field-ids'], before['identifier-field-ids']);
  assert.equal(ids(after.schema).order_id, undefined);
  assert.equal(ids(after.schema).order_id_1, ids(before).order_id_1);
  assert.ok(ids(after.schema).order_id_3 > ids(before).order_id);
  const rows = await Array.fromAsync(after.scan());
  assert.equal(rows.length, 1);
  assert.equal(rows[0].order_id_1, 'key');
  assert.equal(rows[0].order_id_3, 'fresh');
});

test('Iceberg adopts unique legacy columns, keeps user docs and reserves their names for later collisions', async (t) => {
  const doc = 'Order number\nFrom the billing system';
  const { write, open } = await fixture(t, defineSchema([required('order_id', 'string', { doc })],
    { identifierFields: ['order_id'] }));
  const original = (await open()).schema;
  await write([record({ 'Order-ID': 'key' }), state], config, collisionPlan(['Order-ID']));
  const later = collisionPlan(['Order ID', 'Order-ID']);
  await write([record({ 'Order-ID': 'key', 'Order ID': 'new' }), state], config, later);
  const current = await open();
  assert.equal(current.schema.fields[0].id, original.fields[0].id);
  assert.equal(current.schema.fields[0].doc, doc + '\nairbyte.source-name.v1="Order-ID"');
  assert.deepEqual(await Array.fromAsync(current.scan()), [{ order_id: 'key', order_id_1: 'new' }]);
});

test('Iceberg stops an ambiguous legacy mapping before updating any stream and resumes with verified annotations', async (t) => {
  const { open, write, create } = await fixture(t, defineSchema([
    required('order_id', 'string'), optional('order_id_1', 'string'),
  ], { identifierFields: ['order_id'] }));
  const old = await (await open()).append([{ order_id: 'key', order_id_1: 'old' }]);
  const plan = collisionPlan(['Order ID', 'Order-ID']);
  const other = collisionPlan(['Order-ID']).streams[0];
  other.stream.name = 'earlier';
  const earlier = await create('earlier', defineSchema([required('order_id', 'string')]));
  await assert.rejects(write([state], config, { streams: [other, ...plan.streams] }),
    /Ambiguous Iceberg column mapping for orders.order_id.*airbyte.source-name.v1/u);
  for (const names of [['Order-ID'], ['Order-ID', 'order_id_1'], ['Order ID', 'Order-ID', 'order_id_1']]) {
    await assert.rejects(write([state], config, collisionPlan(names)), /Ambiguous Iceberg column mapping/u);
  }
  assert.equal((await open()).metadataLocation, old.metadataLocation);
  assert.equal((await open('earlier')).metadataLocation, earlier.metadataLocation);
  await old.updateSchema(update => {
    update.updateColumnDoc('order_id', 'airbyte.source-name.v1="Order-ID"');
    update.updateColumnDoc('order_id_1', 'airbyte.source-name.v1="Order ID"');
  });
  assert.deepEqual(await write([record({ 'Order-ID': 'key', 'Order ID': 'updated' }), state], config, plan), [state.state]);
  assert.deepEqual(await Array.fromAsync((await open()).scan()), [{ order_id: 'key', order_id_1: 'updated' }]);
});

test('Iceberg checks legacy collisions inside lists before committing a schema change', async (t) => {
  const { open, write } = await fixture(t, defineSchema([
    required('order_id', 'string'),
    optional('lines', { type: 'list', element: { type: 'struct', fields: [
      optional('detail', { type: 'struct', fields: [optional('item_no', 'string'), optional('item_no_1', 'string')] }),
    ] } }),
  ]));
  const old = await open();
  await assert.rejects(write([state], nestedConfig, collisionPlan(['Order-ID'], ['Item No', 'Item-No'])),
    /orders.Lines\[\].Detail.item_no/u);
  assert.equal((await open()).metadataLocation, old.metadataLocation);
});

test('Iceberg refuses conflicting, corrupt and newer source annotations before acknowledging records', async (t) => {
  const { open, write } = await fixture(t, defineSchema([
    required('order_id', 'string', { doc: 'airbyte.source-name.v1="Order-ID"' }),
    optional('order_id_1', 'string'),
  ]));
  const plan = collisionPlan(['Order-ID', 'Order ID']);
  for (const marker of ['v1="Order-ID"', 'v1={', 'v1=42', 'v2="Order ID"', 'v1="Order ID"\nairbyte.source-name.v1="foo"']) {
    const before = await (await open()).updateSchema(update =>
      update.updateColumnDoc('order_id_1', 'airbyte.source-name.' + marker));
    await assert.rejects(write([record({ 'Order-ID': 'key' }), state], config, plan),
      /Ambiguous Iceberg column mapping for orders.order_id_1/u);
    assert.equal((await open()).metadataLocation, before.metadataLocation);
  }
});

test('Iceberg normalizes escaped source names and keeps literal suffixes and reserved words distinct', async (t) => {
  const { open, write } = await fixture(t);
  const fields = ['Order-ID', 'A\n"B', 'A--B', 'Current Date', '_current_date', 'café', 'cafe'];
  const row = Object.fromEntries(fields.map(name => [name, name]));
  await write([record(row), state], config, collisionPlan(fields));
  await write([record(row), state], config, collisionPlan(fields.toReversed()));
  assert.deepEqual(await Array.fromAsync((await open()).scan()), [{
    order_id: 'Order-ID', a__b: 'A\n"B', a__b_1: 'A--B', _current_date: 'Current Date',
    _current_date_1: '_current_date', cafe: 'café', cafe_1: 'cafe',
  }]);
});

test('Iceberg validates nested records before acknowledging and retains previously committed rows', async (t) => {
  const { write, read } = await fixture(t);
  const plan = nestedOrders();
  await write([record({ ...a, Customer: customer }), state], nestedConfig, plan);
  for (const [value, pattern] of [
    ['bad', /nested object/u],
    [{}, /requires nested field/u],
    [{ ...customer, Extra: 1 }, /undeclared nested field/u],
    [{ ...customer, Flags: [1] }, /nested object/u],
    [{ ...customer, 'Customer ID': Number.MAX_SAFE_INTEGER + 1 }, /safe integers/u],
  ]) {
    await assert.rejects(write([record({ ...b, Customer: value }), state], nestedConfig, plan), pattern);
    assert.equal((await read()).length, 1);
  }
  await assert.rejects(write([], { ...config, object_mode: 'other' }, plan), /object_mode/u);
});
