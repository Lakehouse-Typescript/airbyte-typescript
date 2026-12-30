import assert from 'node:assert/strict';
import test from 'node:test';
import { runLocalSync } from '../../dist/engine/sync.js';
import { assertSelectedDestinationRoutesUnique, createDestinationRoutingPlan } from '../../dist/control-plane/destination-routing.js';

const spec = () => ({ protocol_version: '0.19.0', connectionSpecification: { type: 'object' },
  supported_destination_sync_modes: ['append', 'overwrite'] });
const check = () => ({ status: 'SUCCEEDED' });
const streams = ['one', 'two'].map((name) => ({ name, json_schema: { type: 'object',
  properties: { id: { type: 'integer' } } }, supported_sync_modes: ['full_refresh'] }));
const catalog = { streams: streams.map((stream) => ({ stream, sync_mode: 'full_refresh', destination_sync_mode: 'append' })) };
const record = { type: 'RECORD', record: { stream: 'one', data: { id: 1 }, emitted_at: 1 } };
const state = { type: 'STATE', state: { type: 'STREAM', stream: {
  stream_descriptor: { name: 'one' }, stream_state: { offset: 1 } } } };
const source = { spec, check, discover: () => ({ streams }), async *read() { yield record; yield state; } };

test('checkpoint counts reflect filtered records while saved source counts stay intact', async () => {
  const checkpoint = { ...state.state, sourceStats: { recordCount: 2 } };
  const filteredSource = { ...source, async *read() {
    yield record;
    yield { type: 'RECORD', record: { ...record.record, data: { id: 2 } } };
    yield { type: 'STATE', state: checkpoint };
  } };
  let saved;
  const destination = { spec, check, async *write(_config, _catalog, messages) {
    let received = 0;
    for await (const message of messages) {
      if (message.type === 'RECORD') received++;
      if (message.type === 'STATE') {
        assert.equal(message.state.sourceStats.recordCount, received);
        yield message.state;
      }
    }
  } };
  const result = await runLocalSync({ source: filteredSource, destination, sourceConfig: {}, destinationConfig: {},
    catalog, transformRecord: (entry) => entry.data.id === 2 ? undefined : entry,
    stateStore: { load: async () => undefined, save: async (states) => { saved = states; } } });
  assert.equal(result.recordsRead, 2);
  assert.equal(result.recordsPassedToDestination, 1);
  assert.equal(result.recordsCommitted, 1);
  assert.equal(saved[0].sourceStats.recordCount, 2);
});

test('destination object names participate in selected and full routing checks', () => {
  const aliased = { streams: [
    { ...catalog.streams[0], destination_object_name: 'shared' },
    { ...catalog.streams[1], destination_object_name: 'shared' },
    { ...catalog.streams[0], stream: { ...streams[0], name: 'safe' } },
  ] };
  const routing = { namespaceDefinition: 'destination', prefix: '' };
  assert.throws(() => createDestinationRoutingPlan(aliased, routing), /destination stream shared/u);
  for (const stream of streams) {
    assert.throws(() => assertSelectedDestinationRoutesUnique(aliased, routing, [stream]), /destination stream shared/u);
  }
  assert.doesNotThrow(() => assertSelectedDestinationRoutesUnique(aliased, routing, [{ name: 'safe' }]));
});

test('selected routes use each database destination’s physical table names', async () => {
  const [{ PostgresDestination }, { MysqlDestination }, { ClickHouseDestination }, { RedshiftDestination },
    { DatabricksDestination }, { BigQueryDestination }, { SnowflakeDestination }, { DuckDbDestination }] = await Promise.all([
    import('../../dist/connectors/postgres.js'), import('../../dist/connectors/mysql.js'), import('../../dist/connectors/clickhouse.js'),
    import('../../dist/connectors/redshift-destination.js'), import('../../dist/connectors/databricks-destination.js'),
    import('../../dist/connectors/bigquery.js'), import('../../dist/connectors/snowflake.js'), import('../../dist/connectors/duckdb-destination.js'),
  ]);
  const cases = [
    [new PostgresDestination(), { default_schema: 'public' }, 'items', undefined, 'items', 'public'],
    [new MysqlDestination(), { database: 'warehouse' }, 'items', undefined, 'items', 'warehouse'],
    [new ClickHouseDestination(), { host: 'localhost', username: 'user', database: 'default' }, 'items', undefined, 'items', 'default'],
    [new RedshiftDestination(), { host: 'localhost', database: 'db', username: 'user', password: 'pass',
      s3_access_key_id: 'key', s3_secret_access_key: 'secret', s3_bucket: 'bucket', s3_region: 'us-east-1' },
    'A-B', undefined, 'a_b', 'public'],
    [new DatabricksDestination(), { hostname: 'localhost', http_path: '/sql', database: 'db', schema: 'default',
      authentication: { auth_type: 'Personal Access Token', personal_access_token: 'token' } }, 'Items', undefined, 'items', 'default'],
    [new BigQueryDestination(), {}, 'items', 'one', 'items', 'two'],
    [new SnowflakeDestination(), { host: 'example.com', role: 'role', warehouse: 'wh', database: 'db', schema: 'PUBLIC',
      credentials: { auth_type: 'Programmatic Access Token', programmatic_access_token: 'token' } }, 'items', undefined, 'items', 'PUBLIC'],
    [new DuckDbDestination(), { schema: 'main' }, 'Items', undefined, 'items', 'main'],
  ];
  for (const [destination, config, firstName, firstNamespace, secondName, secondNamespace] of cases) {
    const selected = { name: firstName, ...(firstNamespace === undefined ? {} : { namespace: firstNamespace }) };
    const other = { name: secondName, namespace: secondNamespace };
    const current = { streams: [selected, other].map((stream) => ({ ...catalog.streams[0], stream: {
      ...stream, json_schema: { type: 'object' },
    } })) };
    assert.throws(() => assertSelectedDestinationRoutesUnique(current, { namespaceDefinition: 'source', prefix: '' },
      [selected], (stream) => destination.destinationObjectKey(stream, config)), /Multiple source streams/u,
    destination.constructor.name);
  }
});

test('invalid destination catalogs fail before writes or state changes', async () => {
  const invalid = [
    { streams: catalog.streams.slice(0, 1) },
    { streams: [catalog.streams[0], catalog.streams[0]] },
    { streams: [catalog.streams[0], { ...catalog.streams[1], destination_sync_mode: 'update' }] },
    { streams: [{ ...catalog.streams[0], stream: { ...streams[0], name: 'renamed' } }, catalog.streams[1]] },
  ];
  for (const destinationCatalog of invalid) {
    let wrote = false;
    let saved = false;
    const destination = { spec, check, async *write() { wrote = true; } };
    await assert.rejects(runLocalSync({ source, destination, sourceConfig: {}, destinationConfig: {},
      catalog, destinationCatalog, stateStore: { load: async () => undefined, save: async () => { saved = true; } } }),
    /destination catalog|destination stream|destination sync mode/iu);
    assert.equal(wrote, false);
    assert.equal(saved, false);
  }
});

test('rejects a transformed record routed outside its corresponding destination stream', async () => {
  let saved = false;
  const destination = { spec, check, async *write(_config, _catalog, messages) {
    for await (const message of messages) if (message.type === 'STATE') yield message.state;
  } };
  const destinationCatalog = { streams: catalog.streams.map((entry) => ({
    ...entry, stream: { ...entry.stream, name: 'out_' + entry.stream.name },
  })) };
  await assert.rejects(runLocalSync({ source, destination, sourceConfig: {}, destinationConfig: {}, catalog, destinationCatalog,
    transformRecord: (record) => ({ ...record, stream: 'out_two' }),
    stateStore: { load: async () => undefined, save: async () => { saved = true; } },
  }), /destination stream/iu);
  assert.equal(saved, false);
});

test('a transform cannot reroute a record without a destination catalog', async () => {
  let saved = false;
  const destination = { spec, check, async *write(_config, _catalog, messages) {
    for await (const message of messages) if (message.type === 'STATE') yield message.state;
  } };
  await assert.rejects(runLocalSync({ source, destination, sourceConfig: {}, destinationConfig: {}, catalog,
    transformRecord: (entry) => { entry.stream = 'two'; return entry; },
    stateStore: { load: async () => undefined, save: async () => { saved = true; } },
  }), /unexpected destination stream/u);
  assert.equal(saved, false);
});

for (const mode of ['STREAM', 'GLOBAL']) {
  test(`counts delivered records across interleaved ${mode} checkpoints`, async () => {
    const discovered = [...streams, { ...streams[0], name: 'unselected' }];
    const destinationCatalog = { streams: catalog.streams.map((entry) => ({ ...entry,
      stream: { ...entry.stream, name: 'out_' + entry.stream.name } })) };

    for (let seed = 1; seed <= 50; seed++) {
      let randomState = seed;
      const random = () => {
        randomState = (randomState * 1664525 + 1013904223) >>> 0;
        return randomState >>> 8;
      };
      const messages = [];
      const emitted = new Map(discovered.map((stream) => [stream.name, 0]));
      const delivered = new Map(destinationCatalog.streams.map(({ stream }) => [stream.name, 0]));
      let total = 0;
      let all = 0;
      const checkpoint = (name) => {
        if (mode === 'STREAM') {
          messages.push({ type: 'STATE', state: { type: mode, stream: {
            stream_descriptor: { name }, stream_state: { offset: emitted.get(name) },
          }, sourceStats: { recordCount: emitted.get(name) } } });
          emitted.set(name, 0);
        } else {
          messages.push({ type: 'STATE', state: { type: mode, global: { stream_states: discovered.map((stream) => ({
            stream_descriptor: { name: stream.name }, stream_state: { offset: 1 },
          })) }, sourceStats: { recordCount: all } } });
          all = 0;
        }
      };
      for (let id = 0; id < 40; id++) {
        const name = discovered[random() % discovered.length].name;
        messages.push({ type: 'RECORD', record: { stream: name, data: { id }, emitted_at: 1 } });
        emitted.set(name, emitted.get(name) + 1);
        all++;
        if (name !== 'unselected' && id % 3 !== 0) total++;
        if (random() % 4 === 0) checkpoint(name);
      }
      if (mode === 'STREAM') for (const stream of discovered) checkpoint(stream.name);
      else checkpoint('one');

      const actor = { spec, check, discover: () => ({ streams: discovered }), async *read() { yield* messages; } };
      const destination = { spec, check, async *write(_config, _catalog, input) {
        for await (const message of input) {
          if (message.type === 'RECORD') {
            const name = message.record.stream;
            delivered.set(name, delivered.get(name) + 1);
          }
          if (message.type === 'STATE') {
            const name = message.state.stream?.stream_descriptor.name;
            const count = mode === 'GLOBAL' ? [...delivered.values()].reduce((sum, value) => sum + value, 0)
              : delivered.get(name);
            assert.equal(message.state.sourceStats.recordCount, count, `${mode} seed ${seed}`);
            if (mode === 'GLOBAL') for (const key of delivered.keys()) delivered.set(key, 0);
            else delivered.set(name, 0);
            yield { ...message.state, destinationStats: { recordCount: count } };
          }
        }
      } };
      const result = await runLocalSync({ source: actor, destination, sourceConfig: {}, destinationConfig: {},
        catalog, destinationCatalog, transformRecord: (record) => record.data.id % 3 === 0 ? undefined
          : { ...record, stream: 'out_' + record.stream } });
      assert.equal(result.recordsPassedToDestination, total, `${mode} seed ${seed}`);
      assert.equal(result.recordsCommitted, total, `${mode} seed ${seed}`);
    }
  });
}
