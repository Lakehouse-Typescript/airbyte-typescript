import assert from 'node:assert/strict';
import test from 'node:test';
import { parseElasticsearchConfiguration } from '../../dist/connectors/elasticsearch-destination.js';

test('Elasticsearch validates endpoint, credentials and connection options', () => {
  const endpoint = 'https://example.com';
  const basic = parseElasticsearchConfiguration({ endpoint, pathPrefix: '/proxy', ca_certificate: 'certificate', upsert: false,
    authenticationMethod: { method: 'basic', username: 'user', password: 'päss' }, mapping_strategy: 'infer_from_records' });
  assert.equal(basic.authorization, 'Basic ' + Buffer.from('user:päss').toString('base64'));
  assert.equal(basic.pathPrefix, '/proxy');
  assert.equal(basic.caCertificate, 'certificate');
  assert.equal(basic.upsert, false);
  assert.equal(basic.mappingStrategy, 'infer_from_records');
  const key = parseElasticsearchConfiguration({ endpoint, authenticationMethod: { method: 'secret', apiKeyId: 'id', apiKeySecret: 'key' } });
  assert.equal(key.authorization, 'ApiKey ' + Buffer.from('id:key').toString('base64'));
  assert.equal(parseElasticsearchConfiguration({ endpoint, authenticationMethod: { method: 'none' } }).authorization, undefined);
  assert.equal(parseElasticsearchConfiguration({ endpoint: 'http://localhost:9200', allow_insecure_http: true }).endpoint.protocol, 'http:');
  for (const [options, expected] of [
    [{ endpoint: 'not a URL' }, /valid URL/u], [{ endpoint: 'ftp://example.com' }, /HTTP or HTTPS/u],
    [{ endpoint: 'http://example.com' }, /HTTPS/u], [{ endpoint: 'https://user:pass@example.com' }, /credentials/u],
    [{ endpoint: endpoint + '?q=1' }, /query string/u], [{ endpoint: endpoint + '#fragment' }, /fragment/u],
    [{ pathPrefix: '/bad path' }, /pathPrefix/u], [{ pathPrefix: 3 }, /pathPrefix/u],
    [{ authenticationMethod: null }, /object/u], [{ authenticationMethod: {} }, /method is required/u],
    [{ authenticationMethod: { method: 'other' } }, /method must be/u],
    [{ authenticationMethod: { method: 'basic', username: 'user' } }, /password/u],
    [{ authenticationMethod: { method: 'secret', apiKeyId: 'id' } }, /apiKeySecret/u],
    [{ ca_certificate: 12 }, /ca_certificate/u], [{ upsert: 'false' }, /upsert/u],
    [{ allow_insecure_http: 'true' }, /allow_insecure_http/u],
  ]) assert.throws(() => parseElasticsearchConfiguration({ endpoint, ...options }), expected);
});
