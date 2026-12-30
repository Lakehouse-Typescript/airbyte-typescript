import assert from 'node:assert/strict';
import test from 'node:test';
import { STSClient } from '@aws-sdk/client-sts';
import { RestCatalog } from 'iceberg-typescript/rest';
import { S3DataLakeDestination } from '../../dist/connectors/s3-data-lake-destination.js';

const config = {
  catalog_type: { type: 'AWS Glue' },
  s3_bucket_name: 'test-bucket', s3_bucket_region: 'us-east-1', warehouse_location: 's3://test-bucket/warehouse',
  aws_authentication: { method: 'access_key', access_key_id: 'key', secret_access_key: 'secret', session_token: 'token' },
  default_namespace: 'Sales Data.Public',
};

test('Glue resolves the account, normalizes namespaces and discovers nested Iceberg types', async (t) => {
  const requests = [];
  t.mock.method(STSClient.prototype, 'send', async (command) => {
    requests.push(command.constructor.name);
    return { Account: '123456789012' };
  });
  const calls = [];
  t.mock.method(RestCatalog, 'connect', async (endpoint, options) => {
    calls.push({ endpoint, options });
    return {
      async listNamespaces() { return []; },
      async listTables(namespace) {
        assert.deepEqual(namespace, ['sales_data', 'public']);
        return [{ namespace, name: 'orders' }];
      },
      async loadTable() {
        return { schema: { 'identifier-field-ids': [1, 3], fields: [
          { id: 1, name: 'id', required: true, type: 'long' },
          { id: 2, name: 'detail', required: false, type: { type: 'struct', fields: [
            { id: 3, name: 'code', required: true, type: 'string' },
            { id: 4, name: 'tags', required: false, type: { type: 'list', element: 'string' } },
          ] } },
          { id: 5, name: 'amount', required: false, type: 'decimal(10,2)' },
          { id: 6, name: 'created', required: false, type: 'timestamptz' },
          { id: 7, name: 'bytes', required: false, type: 'binary' },
          { id: 8, name: 'labels', required: false, type: { type: 'map', value: 'boolean' } },
        ] } };
      },
    };
  });
  const destination = new S3DataLakeDestination();
  const result = await destination.discover(config);
  assert.deepEqual(requests, ['GetCallerIdentityCommand']);
  assert.equal(calls[0].endpoint, 'https://glue.us-east-1.amazonaws.com/iceberg');
  assert.equal(calls[0].options.warehouse, '123456789012');
  assert.deepEqual(await calls[0].options.s3.credentials(), { accessKeyId: 'key', secretAccessKey: 'secret', sessionToken: 'token' });
  assert.deepEqual(result.operations.map((entry) => entry.sync_mode), ['append', 'overwrite', 'append_dedup']);
  assert.deepEqual(result.operations[0].matching_keys, [['id'], ['detail', 'code']]);
  const properties = result.operations[0].json_schema.properties;
  assert.deepEqual(properties.id, { type: 'integer' });
  assert.deepEqual(properties.detail.type, ['object', 'null']);
  assert.deepEqual(properties.detail.properties.tags.items, { type: 'string' });
  assert.deepEqual(properties.amount.type, ['number', 'null']);
  assert.equal(properties.created.format, 'date-time');
  assert.equal(properties.bytes.format, 'byte');
  assert.deepEqual(properties.labels.additionalProperties, { type: 'boolean' });
});

test('Glue assumes and caches role credentials and reports incomplete responses', async (t) => {
  let assumptions = 0;
  let complete = true;
  t.mock.method(STSClient.prototype, 'send', async (command) => {
    assert.equal(command.constructor.name, 'AssumeRoleCommand');
    assert.equal(command.input.RoleArn, 'arn:aws:iam::123456789012:role/data');
    assert.equal(command.input.ExternalId, 'external');
    assumptions++;
    return { Credentials: complete ? { AccessKeyId: 'role', SecretAccessKey: 'secret',
      SessionToken: 'session', Expiration: new Date(Date.now() + 3_600_000) } : {} };
  });
  t.mock.method(RestCatalog, 'connect', async (_endpoint, options) => {
    const first = await options.s3.credentials();
    assert.equal(first.accessKeyId, 'role');
    assert.deepEqual(await options.s3.credentials(), first);
    return { async listNamespaces() { return []; } };
  });
  const role = { ...config, catalog_type: { type: 'AWS Glue', catalog_id: '123456789012' },
    aws_authentication: { method: 'iam_role', role_arn: 'arn:aws:iam::123456789012:role/data', external_id: 'external' } };
  const destination = new S3DataLakeDestination();
  assert.equal((await destination.check(role)).status, 'SUCCEEDED');
  assert.equal(assumptions, 1);
  complete = false;
  const failure = await destination.check(role);
  assert.equal(failure.status, 'FAILED');
  assert.match(failure.message, /incomplete credentials/u);
  assert.equal(assumptions, 2);
});

test('Glue reports a missing account and supports default credentials', async (t) => {
  t.mock.method(STSClient.prototype, 'send', async () => ({}));
  const destination = new S3DataLakeDestination();
  assert.match((await destination.check(config)).message, /did not return an account ID/u);
  const previous = [process.env.AWS_ACCESS_KEY_ID, process.env.AWS_SECRET_ACCESS_KEY];
  process.env.AWS_ACCESS_KEY_ID = 'environment-key';
  process.env.AWS_SECRET_ACCESS_KEY = 'environment-secret';
  try {
    t.mock.method(RestCatalog, 'connect', async (_endpoint, options) => {
      const credentials = await options.s3.credentials();
      assert.equal(credentials.accessKeyId, 'environment-key');
      assert.equal(credentials.secretAccessKey, 'environment-secret');
      return { async listNamespaces() { return []; } };
    });
    assert.equal((await destination.check({ ...config, catalog_type: { type: 'AWS Glue', catalog_id: '123' },
      aws_authentication: { method: 'default_credentials' } })).status, 'SUCCEEDED');
  } finally {
    for (const [index, key] of ['AWS_ACCESS_KEY_ID', 'AWS_SECRET_ACCESS_KEY'].entries()) {
      if (previous[index] === undefined) delete process.env[key];
      else process.env[key] = previous[index];
    }
  }
});
