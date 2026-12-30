import assert from 'node:assert/strict';
import test from 'node:test';
import { defineSchema, optional, required } from 'iceberg-typescript';
import { RestCatalog } from 'iceberg-typescript/rest';
import { S3DataLakeDestination } from '../../dist/connectors/s3-data-lake-destination.js';

const config = {
  catalog_type: { type: 'REST', catalog_uri: 'https://catalog.example.com', warehouse: 'warehouse' },
  s3_bucket_name: 'test-bucket', s3_bucket_region: 'us-east-1', warehouse_location: 's3://test-bucket/warehouse',
  aws_authentication: { method: 'access_key', access_key_id: 'key', secret_access_key: 'secret' },
  default_namespace: 'sales.public', normalize_column_names: true,
};
const schema = { type: 'object', required: ['ID'], properties: {
  ID: { type: 'integer' }, 'Display Name': { type: ['null', 'string'] },
  tags: { type: 'array', items: { type: 'string' } }, details: { type: 'object' },
  updated: { type: 'string', format: 'date-time' }, active: { type: 'boolean' },
} };
const stream = { name: 'Orders', json_schema: schema, source_defined_primary_key: [['ID']] };
const catalog = (mode = 'append', syncMode = 'incremental') => ({ streams: [{
  stream, sync_mode: syncMode, destination_sync_mode: mode,
}] });
const row = (data) => ({ type: 'RECORD', record: { stream: 'Orders', emitted_at: 100, data } });
const state = { type: 'STATE', state: { type: 'STREAM', stream: {
  stream_descriptor: { name: 'Orders' }, stream_state: { cursor: 1 },
} } };
async function* messages(...entries) { yield* entries; }
async function collect(iterator) { const result = []; for await (const entry of iterator) result.push(entry); return result; }

function mockCatalog(t, options = {}) {
  const events = [];
  const tables = new Map();
  const namespaces = new Set();
  const key = ({ namespace, name }) => JSON.stringify([namespace, name]);
  let nextSnapshot = 1;
  let connections = 0;
  const catalog = {
    async listNamespaces() { events.push(['listNamespaces']); return [...namespaces]; },
    async listTables(namespace) { return [...tables.values()].filter((table) =>
      JSON.stringify(table.identifier.namespace) === JSON.stringify(namespace)).map((table) => table.identifier); },
    async namespaceExists(namespace) { return namespaces.has(JSON.stringify(namespace)); },
    async createNamespace(namespace) { namespaces.add(JSON.stringify(namespace)); },
    async tableExists(identifier) { return tables.has(key(identifier)); },
    async loadTable(identifier) {
      const table = tables.get(key(identifier));
      if (!table) throw new Error('Table missing');
      return table;
    },
    async createTable(identifier, schema, options) {
      events.push(['createTable', identifier, options.location]);
      const table = new Table(identifier, schema);
      tables.set(key(identifier), table);
      return table;
    },
    async dropTable(identifier) { events.push(['dropTable', identifier]); tables.delete(key(identifier)); },
    async setRef(identifier, branch, snapshot) {
      events.push(['setRef', branch, snapshot]);
      const table = await catalog.loadTable(identifier);
      table.branches.set(branch, snapshot);
    },
    async removeRef(identifier, branch) {
      events.push(['removeRef', branch]);
      (await catalog.loadTable(identifier)).branches.delete(branch);
    },
  };
  class Table {
    constructor(identifier, schema) {
      this.identifier = identifier;
      this.schema = schema;
      this.branches = new Map();
      this.snapshots = new Map();
    }
    refs() { return Object.fromEntries([...this.branches].map(([name, id]) => [name, { 'snapshot-id': id }])); }
    currentSnapshot() { const id = this.branches.get('main'); return id === undefined ? undefined : { 'snapshot-id': id }; }
    commit(branch, rows) {
      const id = nextSnapshot++;
      this.snapshots.set(id, structuredClone(rows));
      this.branches.set(branch ?? 'main', id);
      return this;
    }
    rows(branch = 'main') { return this.snapshots.get(this.branches.get(branch)) ?? []; }
    async append(rows, options = {}) {
      events.push(['append', structuredClone(rows), options.branch]);
      if (options.fail) throw new Error('failed');
      return this.commit(options.branch, [...this.rows(options.branch), ...rows]);
    }
    async mergeInto(rows, options = {}) {
      events.push(['merge', structuredClone(rows), options.keys]);
      const merged = new Map(this.rows(options.branch).map((row) => [JSON.stringify(options.keys.map((key) => String(row[key]))), row]));
      for (const row of rows) merged.set(JSON.stringify(options.keys.map((key) => String(row[key]))), row);
      return this.commit(options.branch, [...merged.values()]);
    }
    async deleteWhere(_predicate, options) {
      events.push(['deleteWhere', options.branch]);
      return this.commit(options.branch, []);
    }
    async updateSchema(edit) {
      events.push(['updateSchema']);
      let next;
      edit({
        setIdentifierFields() {}, deleteColumn() {}, requireColumn() {},
        unionByNameWith(schema) { next = schema; },
      });
      this.schema = next;
      return this;
    }
  }
  t.mock.method(RestCatalog, 'connect', async () => {
    connections++;
    if (options.failConnect) throw new Error('catalog unavailable');
    return catalog;
  });
  return { catalog, events, tables, connections: () => connections };
}

test('Iceberg creates namespaces, maps values and discovers identifier fields', async (t) => {
  const store = mockCatalog(t);
  const destination = new S3DataLakeDestination();
  assert.equal((await destination.check(config)).status, 'SUCCEEDED');
  const result = await collect(destination.write(config, catalog('append_dedup'), messages(
    row({ ID: 1, 'Display Name': 'Old', tags: ['a'], details: { x: 1 }, active: true }),
    row({ ID: 1, 'Display Name': 'New', tags: ['b'], details: { x: 2 }, active: false }),
    row({ ID: 2, 'Display Name': 'Two', tags: [] }), state,
  )));
  assert.deepEqual(result, [state.state]);
  const merge = store.events.find(([name]) => name === 'merge');
  assert.deepEqual(merge[2], ['id']);
  assert.deepEqual(merge[1], [
    { id: 1n, display_name: 'New', tags: ['b'], details: '{"x":2}', active: false },
    { id: 2n, display_name: 'Two', tags: [] },
  ]);
  const discovered = await destination.discover(config);
  assert.deepEqual(discovered.operations.map((entry) => entry.sync_mode), ['append', 'overwrite', 'append_dedup']);
  assert.deepEqual(discovered.operations[0].matching_keys, [['id']]);
  assert.equal(discovered.operations[0].json_schema.properties.updated.format, 'date-time');
  assert.ok(store.events.some(([name, , location]) => name === 'createTable' && location === 's3://test-bucket/warehouse/sales/public/Orders'));
  await destination.clear(config, catalog());
  assert.equal(store.tables.size, 0);
});

test('Iceberg overwrite publishes a staging branch after all records succeed', async (t) => {
  const store = mockCatalog(t);
  const destination = new S3DataLakeDestination();
  await collect(destination.write(config, catalog(), messages(row({ ID: 1, active: true }))));
  const table = [...store.tables.values()][0];
  const iterator = destination.write(config, catalog('overwrite'), messages(row({ ID: 2 }), state));
  assert.deepEqual(await collect(iterator), [state.state]);
  assert.deepEqual(table.rows(), [{ id: 2n }]);
  assert.equal(table.branches.size, 1);
  assert.ok(store.events.some(([name]) => name === 'deleteWhere'));
  assert.ok(store.events.some(([name]) => name === 'removeRef'));
  assert.ok(store.events.some(([name]) => name === 'updateSchema'));
  async function* failed() { yield row({ ID: 3 }); yield state; throw new Error('source failure'); }
  await assert.rejects(collect(destination.write(config, catalog('overwrite'), failed())), /write could not complete/u);
  assert.deepEqual(table.rows(), [{ id: 2n }]);
  assert.equal(table.branches.size, 1);
});

test('Iceberg validates data and cleans a new table after a failed write', async (t) => {
  const store = mockCatalog(t);
  const destination = new S3DataLakeDestination();
  await assert.rejects(collect(destination.write(config, catalog('append_dedup', 'full_refresh'), messages(row({ ID: null })))), /null primary key/u);
  assert.equal(store.tables.size, 0);
  await assert.rejects(collect(destination.write(config, catalog(), messages(row({ ID: 1, tags: 'bad' })))), /array schema/u);
  await assert.rejects(collect(destination.write(config, catalog(), messages(row({ ID: 1.5 })))), /safe integers/u);
  await assert.rejects(collect(destination.write(config, catalog(), messages({
    type: 'RECORD', record: { stream: 'other', emitted_at: 1, data: {} },
  }))), /unconfigured stream/u);
  const invalid = { streams: [{ ...catalog('append_dedup').streams[0], primary_key: [['missing']] }] };
  await assert.rejects(collect(destination.write(config, invalid, messages())), /missing/u);
  assert.equal((await destination.check({ ...config, warehouse_location: 's3://other-bucket/warehouse' })).status, 'FAILED');
  assert.equal((await destination.check({ ...config, aws_authentication: { method: 'default_credentials' } })).status, 'FAILED');
});

test('Iceberg discovers nested identifiers and reports catalog failures', async (t) => {
  const store = mockCatalog(t, { failConnect: true });
  assert.match((await new S3DataLakeDestination().check(config)).message, /catalog unavailable/u);
  assert.equal(store.connections(), 1);
});

test('Iceberg cleans prepared overwrite tables when a later stream cannot be prepared', async (t) => {
  const store = mockCatalog(t);
  const createTable = store.catalog.createTable.bind(store.catalog);
  store.catalog.createTable = async (identifier, ...args) => {
    if (identifier.name === 'Second') throw new Error('catalog rejected second table');
    return createTable(identifier, ...args);
  };
  const first = catalog('overwrite').streams[0];
  const second = { ...first, stream: { ...first.stream, name: 'Second' } };
  await assert.rejects(collect(new S3DataLakeDestination().write(config, { streams: [first, second] }, messages())),
    /write could not complete/u);
  assert.equal(store.tables.size, 0);
  assert.ok(store.events.some(([event, identifier]) => event === 'dropTable' && identifier.name === 'Orders'));
});
