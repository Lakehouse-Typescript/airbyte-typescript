import assert from 'node:assert/strict';
import { getEventListeners } from 'node:events';
import test from 'node:test';
import oracledb from 'oracledb';
import { OracleDestination, OracleSource } from '../../dist/connectors/oracle.js';

const config = {
  host: 'db.example', username: 'APP', service_name: 'FREEPDB1',
  encryption: { encryption_method: 'unencrypted' },
};

test('Oracle connects with service names, SIDs and TLS wallets', async (t) => {
  const connections = [];
  let closed = 0;
  t.mock.method(oracledb, 'getConnection', async (options) => {
    connections.push(options);
    return {
      async execute(sql) { assert.equal(sql, 'SELECT 1 AS connected FROM dual'); },
      async close() { closed++; },
    };
  });
  const source = new OracleSource();
  const destination = new OracleDestination();
  const controller = new AbortController();
  assert.deepEqual(await source.check(config, controller.signal), { status: 'SUCCEEDED' });
  assert.equal(getEventListeners(controller.signal, 'abort').length, 0);
  assert.deepEqual(connections[0], {
    user: 'APP', connectString: '(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=db.example)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=FREEPDB1)))',
    connectTimeout: 30,
  });
  assert.deepEqual(await destination.check({
    host: 'db.example', port: 2484, username: 'APP', password: { _secret: 'password' },
    connection_data: { sid: 'ORCL' }, connection_timeout_ms: 1201,
    encryption: { encryption_method: 'tls_wallet', wallet_location: ' /wallet ',
      wallet_password: { _secret: 'wallet-password' }, ssl_server_cert_dn: ' CN=db.example ' },
  }), { status: 'SUCCEEDED' });
  assert.deepEqual(connections[1], {
    user: 'APP', password: 'password', connectTimeout: 2,
    connectString: '(DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(HOST=db.example)(PORT=2484))(CONNECT_DATA=(SID=ORCL)))',
    walletLocation: '/wallet', walletPassword: 'wallet-password', sslServerDNMatch: true, sslServerCertDN: 'CN=db.example',
  });
  assert.equal(closed, 2);
});

test('Oracle reports invalid connection settings before opening a connection', async (t) => {
  const connect = t.mock.method(oracledb, 'getConnection', async () => assert.fail('Unexpected connection'));
  const source = new OracleSource();
  const cases = [
    [{ host: 'bad host' }, /hostname or IP/u],
    [{ port: 65536 }, /at most 65535/u],
    [{ port: 0 }, /positive integer/u],
    [{ service_name: undefined, connection_data: [] }, /connection_data must be an object/u],
    [{ sid: 'ORCL' }, /exactly one/u],
    [{ service_name: undefined }, /exactly one/u],
    [{ service_name: 'bad)(name' }, /unsupported characters/u],
    [{ encryption: undefined }, /encryption is required/u],
    [{ encryption: 'tcp' }, /encryption must be an object/u],
    [{ encryption: { encryption_method: 'unknown' } }, /encryption_method/u],
    [{ encryption: { encryption_method: 'tls_wallet', wallet_location: '' } }, /wallet_location/u],
    [{ encryption: { encryption_method: 'tls_wallet', wallet_location: '/wallet', wallet_password: 1 } }, /wallet_password/u],
    [{ encryption: { encryption_method: 'tls_wallet', wallet_location: '/wallet', ssl_server_cert_dn: '' } }, /ssl_server_cert_dn/u],
    [{ username: '' }, /username/u],
    [{ password: {} }, /password/u],
    [{ connection_timeout_ms: -1 }, /connection_timeout_ms/u],
  ];
  for (const [changes, error] of cases) {
    const result = await source.check({ ...config, ...changes });
    assert.equal(result.status, 'FAILED');
    assert.match(result.message, error);
  }
  assert.equal(connect.mock.callCount(), 0);
});

test('Oracle closes connections and removes abort listeners on failure and cancellation', async (t) => {
  const controller = new AbortController();
  let closed = 0;
  let interrupted = 0;
  t.mock.method(oracledb, 'getConnection', async () => ({
    async execute() {
      controller.abort(new Error('cancelled by caller'));
      throw new Error('query interrupted');
    },
    async break() { interrupted++; },
    async close() { closed++; },
  }));
  await assert.rejects(new OracleSource().check(config, controller.signal), /cancelled by caller/u);
  assert.equal(interrupted, 1);
  assert.equal(closed, 1);
  assert.equal(getEventListeners(controller.signal, 'abort').length, 0);
  await assert.rejects(new OracleDestination().check(config, controller.signal), /cancelled by caller/u);
  assert.equal(closed, 1);
});

test('Oracle connection checks hide driver errors and close failed sessions', async (t) => {
  let closed = 0;
  const connect = t.mock.method(oracledb, 'getConnection', async () => ({
    async execute() { throw new Error('private driver detail'); },
    async close() { closed++; throw new Error('close failed'); },
  }));
  assert.deepEqual(await new OracleSource().check(config), {
    status: 'FAILED', message: 'Oracle source connection could not be established',
  });
  assert.deepEqual(await new OracleDestination().check(config), {
    status: 'FAILED', message: 'Oracle destination connection could not be established',
  });
  assert.equal(closed, 2);
  connect.mock.mockImplementation(async () => { throw new Error('connect failed'); });
  assert.equal((await new OracleSource().check(config)).status, 'FAILED');
  assert.equal(closed, 2);
});

test('Oracle clears existing targets and leaves missing targets alone', async (t) => {
  const queries = [];
  let committed = 0;
  let closed = 0;
  t.mock.method(oracledb, 'getConnection', async () => ({
    async execute(sql, binds) {
      queries.push([sql, binds]);
      if (sql.includes('FROM all_tables')) return { rows: binds.table_name === 'EXISTS' ? [{ TABLE_NAME: 'EXISTS' }] : [] };
      assert.equal(sql, 'DELETE FROM "APP"."EXISTS"');
      return {};
    },
    async commit() { committed++; },
    async close() { closed++; },
  }));
  const streams = ['exists', 'missing'].map(name => ({
    stream: { name, namespace: 'APP', json_schema: { type: 'object' } },
    sync_mode: 'full_refresh', destination_sync_mode: 'append',
  }));
  await new OracleDestination().clear(config, { streams });
  assert.equal(queries.filter(([sql]) => sql.startsWith('DELETE')).length, 1);
  assert.equal(committed, 1);
  assert.equal(closed, 1);
});
