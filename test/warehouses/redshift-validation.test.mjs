import assert from 'node:assert/strict';
import test from 'node:test';
import { RedshiftDestination } from '../../dist/connectors/redshift-destination.js';

const config = {
  host: 'warehouse.example.com', database: 'warehouse', username: 'user', password: 'password',
  s3_bucket: 'test-bucket', s3_region: 'us-east-1', s3_access_key_id: 'key',
  s3_secret_access_key: 'secret',
};
const stream = {
  name: 'Orders', namespace: 'Sales',
  json_schema: { type: 'object', properties: { id: { type: 'integer' }, name: { type: 'string' } } },
  source_defined_primary_key: [['id']],
};
const withProperties = (properties) => ({ stream: { ...stream, json_schema: { type: 'object', properties } } });
const configured = (changes = {}) => ({
  stream, sync_mode: 'incremental', destination_sync_mode: 'append_dedup',
  generation_id: 4, minimum_generation_id: 2, ...changes,
});
async function* messages(...entries) { yield* entries; }
async function collect(iterator) { const values = []; for await (const value of iterator) values.push(value); return values; }

function fixture(options = {}) {
  const queries = [];
  const commands = [];
  const connections = [];
  let closed = 0;
  let destroyed = 0;
  const destination = new RedshiftDestination({
    clientFactory(settings) {
      connections.push(settings);
      return {
        async connect() { if (options.connectError) throw new Error('connect failed'); },
        async end() { closed++; },
        async query(sql) {
          queries.push(sql);
          if (options.queryError && sql.includes(options.queryError)) throw new Error('query failed');
          if (sql.includes('information_schema.tables')) return { rowCount: 0, rows: [] };
          if (sql.includes('information_schema.columns')) return { rows: [] };
          if (sql.includes('SELECT DISTINCT')) return { rows: options.runs ?? [] };
          return { rowCount: 0, rows: [] };
        },
      };
    },
    s3ClientFactory() {
      return {
        config: { endpoint: async () => new URL('http://localhost/'), forcePathStyle: true },
        async send(command) {
          commands.push(command);
          if (command.constructor.name === 'PutObjectCommand' && options.putError) throw new Error('put failed');
          if (command.constructor.name === 'DeleteObjectsCommand' && options.deleteError) {
            return { Errors: [{ Code: 'AccessDenied' }] };
          }
          return {};
        },
        destroy() { destroyed++; },
      };
    },
  });
  return { destination, queries, commands, connections, closed: () => closed, destroyed: () => destroyed };
}

for (const [changes, message] of [
  [{ s3_bucket_path: 'staging\0path' }, /s3_bucket_path/u],
  [{ default_schema: '  ' }, /default_schema/u],
  [{ host: 'invalid/host' }, /host/u],
  [{ port: 0 }, /port/u],
  [{ port: 65536 }, /port/u],
  [{ database: '  ' }, /database and username/u],
  [{ username: '  ' }, /database and username/u],
  [{ ssl_mode: 'invalid' }, /ssl_mode/u],
  [{ ssl_ca_certificate: 1 }, /ssl_ca_certificate/u],
  [{ purge_staging_files: 'yes' }, /purge_staging_files/u],
  [{ max_file_size_mb: Number.MAX_SAFE_INTEGER }, /max_file_size_mb/u],
  [{ connection_timeout_ms: -1 }, /connection_timeout_ms/u],
]) {
  test('Redshift validates ' + Object.keys(changes)[0], async () => {
    const store = fixture();
    const result = await store.destination.check({ ...config, ...changes });
    assert.equal(result.status, 'FAILED');
    assert.match(result.message, message);
    assert.equal(store.connections.length, 0);
  });
}

test('Redshift configures TLS and temporary S3 credentials', async () => {
  const store = fixture();
  const result = await store.destination.check({
    ...config, ssl_mode: 'verify-ca', ssl_ca_certificate: 'certificate', s3_session_token: 'token',
    s3_bucket_path: '/staging/', connection_timeout_ms: 1234,
  });
  assert.equal(result.status, 'SUCCEEDED');
  assert.equal(store.connections[0].ssl.rejectUnauthorized, true);
  assert.equal(store.connections[0].ssl.ca, 'certificate');
  assert.equal(store.connections[0].ssl.checkServerIdentity(), undefined);
  assert.equal(store.connections[0].connectionTimeoutMillis, 1234);
  assert.match(store.commands[0].input.Key, /^staging\/\.airbyte-check-/u);
  assert.equal(store.commands[1].input.Delete.Objects[0].Key, store.commands[0].input.Key);
  assert.equal(store.closed(), 1);
  assert.equal(store.destroyed(), 1);
});

for (const options of [{ connectError: true }, { queryError: 'SELECT 1' }, { putError: true }, { deleteError: true }]) {
  test('Redshift closes resources after ' + Object.keys(options)[0], async () => {
    const store = fixture(options);
    const result = await store.destination.check(config);
    assert.equal(result.status, 'FAILED');
    assert.match(result.message, /could not access/u);
    assert.equal(store.closed(), 1);
    if (options.putError || options.deleteError) {
      assert.equal(store.commands.at(-1).constructor.name, 'DeleteObjectsCommand');
      assert.equal(store.destroyed(), 1);
    }
  });
}

for (const [changes, message] of [
  [{ stream: { ...stream, name: '  ' } }, /stream names/u],
  [{ destination_sync_mode: 'update' }, /sync modes/u],
  [{ generation_id: -1 }, /generation_id/u],
  [{ minimum_generation_id: 5 }, /minimum_generation_id/u],
  [{ primary_key: [['nested', 'id']] }, /top-level/u],
  [{ primary_key: [['missing']] }, /not present/u],
  [{ primary_key: [['id'], ['id']] }, /more than once/u],
  [{ stream: { ...stream, source_defined_primary_key: [] } }, /requires a primary key/u],
  [withProperties({ id: { type: ['null', 'integer'] } }), /must not be nullable/u],
  [withProperties({ id: { type: 'integer' }, 'a-b': { type: 'string' }, a_b: { type: 'string' } }), /conflicts/u],
  [withProperties({ id: { type: 'integer' }, _airbyte_raw_id: { type: 'string' } }), /conflicts/u],
]) {
  test('Redshift validates stream ' + message.source, async () => {
    const store = fixture();
    await assert.rejects(collect(store.destination.write(config, { streams: [configured(changes)] }, messages())), message);
    assert.equal(store.closed(), 1);
    assert.equal(store.destroyed(), 1);
  });
}

test('Redshift rejects duplicate normalized targets and releases its connection', async () => {
  const store = fixture();
  const second = configured({ stream: { ...stream, name: 'orders' } });
  await assert.rejects(collect(store.destination.write(config, {
    streams: [configured(), second],
  }, messages())), /same Redshift table/u);
  assert.equal(store.closed(), 1);
  assert.equal(store.destroyed(), 1);
});

test('Redshift shortens long identifiers consistently', () => {
  const store = fixture();
  const name = 'a'.repeat(160);
  const key = store.destination.destinationObjectKey(configured({ stream: { ...stream, name } }), config);
  const [schema, table] = JSON.parse(key);
  assert.equal(schema, 'sales');
  assert.equal(table.length, 127);
  assert.equal(key, store.destination.destinationObjectKey(configured({ stream: { ...stream, name } }), config));
  assert.notEqual(key, store.destination.destinationObjectKey(configured({ stream: { ...stream, name: name + 'b' } }), config));
});

for (const [run, error] of [
  [{ run_id: 'not-a-number', signature: 'U111111' }, /invalid record sequence/u],
  [{ run_id: 1, signature: 'bad' }, /invalid field signature/u],
  [{ run_id: 1, signature: 'U111101' }, /missing a primary key/u],
]) {
  test('Redshift rolls back when staged deduplication data is inconsistent: ' + error.source, async () => {
    const store = fixture({ runs: [run] });
    const record = { type: 'RECORD', record: { stream: 'Orders', namespace: 'Sales', emitted_at: 100, data: { id: 1 } } };
    const state = { type: 'STATE', state: { type: 'STREAM', stream: {
      stream_descriptor: { name: 'Orders', namespace: 'Sales' }, stream_state: { id: 1 },
    } } };
    const acknowledged = [];
    await assert.rejects((async () => {
      for await (const checkpoint of store.destination.write(config, { streams: [configured()] }, messages(record, state))) {
        acknowledged.push(checkpoint);
      }
    })(), error);
    assert.deepEqual(acknowledged, []);
    assert.ok(store.queries.includes('ROLLBACK'));
    assert.ok(store.commands.some((command) => command.constructor.name === 'DeleteObjectsCommand'));
    assert.equal(store.closed(), 1);
  });
}

test('Redshift keeps staged files when configured and includes the session token in COPY', async () => {
  const store = fixture();
  const record = { type: 'RECORD', record: { stream: 'Orders', namespace: 'Sales', emitted_at: 100, data: { id: 1 } } };
  await collect(store.destination.write({ ...config, purge_staging_files: false, s3_session_token: 'temporary-token' },
    { streams: [configured({ destination_sync_mode: 'append' })] }, messages(record)));
  assert.ok(store.queries.some((sql) => sql.includes('COPY ') && sql.includes(';token=temporary-token')));
  assert.equal(store.commands.some((command) => command.constructor.name === 'DeleteObjectsCommand'), false);
});
