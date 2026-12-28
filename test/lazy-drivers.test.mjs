import assert from 'node:assert/strict';
import { registerHooks } from 'node:module';
import test from 'node:test';
import { connectorDrivers, loadConnector } from 'airbyte-typescript';
import { ConfigurationError } from '../dist/core/errors.js';
import { driverInstallCommand, rethrowDriverError } from '../dist/runtime/drivers.js';

const snowflake = {
  host: 'account.snowflakecomputing.com', role: 'ROLE', warehouse: 'WAREHOUSE', database: 'DB', schema: 'PUBLIC',
  credentials: { auth_type: 'username/password', username: 'user', password: 'password' },
};
const kafka = {
  bootstrap_servers: 'broker.example:9092', protocol: { security_protocol: 'PLAINTEXT' }, topic_pattern: 'items',
  subscription: { subscription_type: 'assign', topic_partitions: 'items:0' },
};
const bigquery = { project_id: 'example', dataset_id: 'items', dataset_location: 'US' };
const cases = [
  ['duckdb', 'source', { path: 'test.duckdb' }, '@duckdb/node-api'],
  ['duckdb', 'destination', { destination_path: 'test.duckdb' }, '@duckdb/node-api'],
  ['snowflake', 'source', snowflake, 'snowflake-sdk'],
  ['snowflake', 'destination', snowflake, 'snowflake-sdk'],
  ['databricks', 'destination', {
    hostname: 'workspace.example', http_path: '/sql/warehouse', database: 'Catalog', schema: 'Public',
    authentication: { auth_type: 'Personal Access Token', personal_access_token: 'token' },
  }, '@databricks/sql'],
  ['bigquery', 'source', bigquery, '@google-cloud/bigquery'],
  ['bigquery', 'destination', bigquery, '@google-cloud/bigquery'],
  ['kafka', 'source', kafka, '@confluentinc/kafka-javascript'],
  ['kafka', 'destination', kafka, '@confluentinc/kafka-javascript'],
  ['pubsub', 'destination', {
    project_id: 'example', topic_id: 'items', ordering_enabled: false, batching_enabled: false,
    credentials_json: JSON.stringify({ type: 'service_account', client_email: 'app@example.org', private_key: 'key' }),
  }, '@google-cloud/pubsub'],
];

test('lazy drivers leave specs available and return the profile install command when needed', async (t) => {
  const blocked = new Set(cases.map(([, , , driver]) => driver));
  const hooks = registerHooks({
    resolve(name, context, next) {
      if (!blocked.has(name)) return next(name, context);
      const cjs = context.conditions.includes('require');
      const kind = cjs ? 'module' : 'package';
      throw Object.assign(new Error("Cannot find " + kind + " '" + name + "'"), {
        code: cjs ? 'MODULE_NOT_FOUND' : 'ERR_MODULE_NOT_FOUND',
      });
    },
  });
  t.after(() => hooks.deregister());
  for (const [name, role, config, driver] of cases) {
    const connector = await loadConnector(name, role);
    assert.ok(await connector.spec());
    const { status, message } = await connector.check(config);
    assert.equal(status, 'FAILED');
    const command = driverInstallCommand(connectorDrivers(name, role));
    assert.ok(message.endsWith(command), name + ' ' + role + ' returned ' + message);
    if (role === 'source') {
      await assert.rejects(connector.discover(config), (error) =>
        error instanceof ConfigurationError && error.message.endsWith(command) && error.cause.message.includes(driver));
    }
  }
});

test('installation hints preserve unrelated import and native driver failures', () => {
  for (const error of [
    Object.assign(new Error("Cannot find package 'internal' imported from package 'snowflake-sdk'"), {
      code: 'ERR_MODULE_NOT_FOUND',
    }),
    Object.assign(new Error("Cannot find module '@duckdb/node-api'"), { code: 'ERR_DLOPEN_FAILED' }),
    new Error('driver initialization failed'),
  ]) {
    assert.throws(() => rethrowDriverError(error, ['snowflake-sdk', '@duckdb/node-api']), (caught) => caught === error);
  }
});
