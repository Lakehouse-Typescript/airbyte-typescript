import assert from 'node:assert/strict';
import test from 'node:test';
import { RestCatalog } from 'iceberg-typescript/rest';
import { S3DataLakeDestination } from '../../dist/connectors/s3-data-lake-destination.js';

const config = {
  catalog_type: { type: 'REST', catalog_uri: 'https://catalog.example.com', warehouse: 'warehouse' },
  s3_bucket_name: 'test-bucket', s3_bucket_region: 'us-east-1', warehouse_location: 's3://test-bucket/warehouse',
  aws_authentication: { method: 'access_key', access_key_id: 'key', secret_access_key: 'secret' },
};

test('Iceberg validates catalog, warehouse and authentication settings', async (t) => {
  const connect = t.mock.method(RestCatalog, 'connect', async () => assert.fail('Invalid settings must not connect'));
  const destination = new S3DataLakeDestination();
  const cases = [
    [{ catalog_type: null }, /catalog_type is required/u],
    [{ catalog_type: [] }, /catalog_type must be an object/u],
    [{ catalog_type: { type: 'other' } }, /Catalog type must be/u],
    [{ catalog_type: { type: 'REST' } }, /Catalog URI is required/u],
    [{ catalog_type: { type: 'REST', catalog_uri: 'not a URL' } }, /catalog_uri must be a valid URL/u],
    [{ catalog_type: { type: 'REST', catalog_uri: 'https://user@catalog.example.com' } }, /without credentials/u],
    [{ catalog_type: { type: 'REST', catalog_uri: 'http://catalog.example.com' } }, /catalog_uri must use HTTPS/u],
    [{ warehouse_location: 'relative/path' }, /absolute S3 URI/u],
    [{ warehouse_location: 's3://other-bucket/path' }, /configured bucket/u],
    [{ warehouse_location: 's3://test-bucket/path?query=1' }, /configured bucket/u],
    [{ warehouse_location: 's3://user@test-bucket/path' }, /cannot include credentials/u],
    [{ s3_endpoint: 'https://storage.example.com/#fragment' }, /without credentials/u],
    [{ s3_endpoint: 'http://storage.example.com' }, /s3_endpoint must use HTTPS/u],
    [{ aws_authentication: null }, /aws_authentication is required/u],
    [{ aws_authentication: { method: 'unknown' } }, /AWS authentication method must be/u],
    [{ aws_authentication: { method: 'access_key', access_key_id: 'key' } }, /AWS secret access key/u],
    [{ aws_authentication: { method: 'default_credentials' } }, /Default AWS credentials are supported with AWS Glue/u],
    [{ aws_authentication: { method: 'iam_role', role_arn: 'arn:aws:iam::123:role/test' } }, /IAM Role authentication/u],
    [{ normalize_column_names: 'yes' }, /normalize_column_names must be a boolean/u],
    [{ flush_batch_size_mb: '16' }, /flush_batch_size_mb/u],
    [{ flush_batch_size_mb: 0 }, /flush_batch_size_mb/u],
    [{ flush_batch_size_mb: 513 }, /flush_batch_size_mb/u],
    [{ cdc_mode: 'invalid' }, /cdc_mode must be preserve or current_state/u],
    [{ allow_insecure_http: 'yes' }, /allow_insecure_http must be a boolean/u],
    [{ catalog_type: { type: 'Polaris', catalog_uri: 'https://catalog.example.com' } }, /Polaris catalog name/u],
    [{ catalog_type: { type: 'Polaris', catalog_uri: 'https://catalog.example.com',
      oauth2_server_uri: 'http://tokens.example.com' } }, /oauth2_server_uri must use HTTPS/u],
  ];
  for (const [changes, expected] of cases) {
    const result = await destination.check({ ...config, ...changes });
    assert.equal(result.status, 'FAILED', JSON.stringify(changes));
    assert.match(result.message, expected, JSON.stringify(changes));
  }
  assert.equal(connect.mock.callCount(), 0);
});

test('Iceberg configures REST, Nessie and Polaris catalog connections', async (t) => {
  const calls = [];
  t.mock.method(RestCatalog, 'connect', async (uri, options) => {
    calls.push({ uri, options });
    return { async listNamespaces() { return []; } };
  });
  const destination = new S3DataLakeDestination();
  for (const catalogType of [
    { ...config.catalog_type, token: 'token' },
    { type: 'Nessie', catalog_uri: 'https://catalog.example.com', catalog_name: 'branch' },
    { type: 'Polaris', catalog_uri: 'https://catalog.example.com/', catalog_name: 'warehouse',
      client_id: 'client', client_secret: 'secret', realm: 'realm', oauth_scope: 'catalog' },
  ]) {
    assert.equal((await destination.check({ ...config, catalog_type: catalogType,
      s3_endpoint: 'https://storage.example.com' })).status, 'SUCCEEDED');
  }
  assert.equal(calls[0].options.token, 'token');
  assert.equal(calls[1].options.warehouse, 'branch');
  assert.deepEqual(calls[2].options.headers, { 'Polaris-Realm': 'realm' });
  assert.deepEqual(calls[2].options.oauth2, {
    tokenUrl: 'https://catalog.example.com/v1/oauth/tokens', clientId: 'client', clientSecret: 'secret', scope: 'catalog',
    tokenHeaders: { 'Polaris-Realm': 'realm' },
  });
  assert.deepEqual(await calls[0].options.s3.credentials(), { accessKeyId: 'key', secretAccessKey: 'secret' });
  assert.equal(calls[0].options.s3.pathStyle, true);
  assert.equal(calls[0].options.s3.endpoint, 'https://storage.example.com');
});

test('Iceberg respects cancellation before connecting', async () => {
  const signal = AbortSignal.abort(new Error('cancelled'));
  const destination = new S3DataLakeDestination();
  await assert.rejects(destination.check(config, signal), /cancelled/u);
  await assert.rejects(destination.discover(config, signal), /cancelled/u);
  await assert.rejects(destination.clear(config, { streams: [] }, undefined, signal), /cancelled/u);
});
