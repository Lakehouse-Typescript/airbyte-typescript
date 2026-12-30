import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../dist/connectors/declarative.js';
import { HttpClient } from '../../dist/connectors/http.js';

function manifest(specification = { type: 'object' }) {
  return {
    spec: { type: 'Spec', connection_specification: specification },
    check: { type: 'CheckStream', stream_names: ['items'], config_overrides: { token: 'check-token' } },
    streams: [{ type: 'DeclarativeStream', name: 'items', json_schema: { type: 'object' },
      retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/items',
        request_headers: { 'X-Token': '{{ config.token }}' } },
      record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } } } }],
  };
}

test('check overrides follow local schema references and escaped property names', async () => {
  for (const specification of [
    { type: 'object', $defs: { 'token/type': { properties: { token: { type: 'string' } } } },
      allOf: [{ $ref: '#/$defs/token~1type' }] },
    { type: 'object', anyOf: [{ $ref: '#/oneOf/0' }], oneOf: [{ properties: { token: { type: 'string' } } }] },
    { type: 'object', $defs: { token: { oneOf: [{ properties: { token: { type: 'string' } } }] } },
      allOf: [{ $ref: '#/$defs/token' }] },
  ]) {
    const calls = [];
    const source = new DeclarativeManifestSource(manifest(specification), { client: new HttpClient({
      maxRetries: 0, fetcher: async (_url, options) => {
        calls.push(new Headers(options.headers).get('x-token'));
        return Response.json({ rows: [] });
      },
    }) });
    assert.equal((await source.check({ token: 'original' })).status, 'SUCCEEDED');
    assert.deepEqual(calls, ['check-token']);
  }
});

test('connection schemas preserve recursive references and resolve manifest references', async () => {
  const schema = { type: 'object', $defs: { node: { type: 'object', properties: {
    label: { type: 'string' }, child: { $ref: '#/$defs/node' },
  } } }, properties: { token: { type: 'string' }, tree: { $ref: '#/$defs/node' } } };
  const definition = manifest({ $ref: '#/definitions/connection' });
  definition.definitions = { connection: schema };
  const source = new DeclarativeManifestSource(definition, { client: new HttpClient({
    maxRetries: 0, fetcher: async () => Response.json({ rows: [] }),
  }) });
  assert.deepEqual(source.spec().connectionSpecification, schema);
  assert.equal((await source.check({ token: 'original', tree: { label: 'root', child: { label: 'leaf' } } })).status, 'SUCCEEDED');
  await assert.rejects(source.check({ token: 'original', tree: { child: { label: 1 } } }), /Configuration is invalid/u);
});

test('check overrides reject OAuth refresh updaters reached through local references', () => {
  const definition = manifest({ type: 'object', properties: { token: { type: 'string' } } });
  definition.definitions = {
    'token/updater': { access_token_config_path: ['access_token'] },
    auth: { type: 'OAuthAuthenticator', refresh_token_updater: { $ref: '#/definitions/token~1updater' } },
  };
  assert.throws(() => new DeclarativeManifestSource(definition), /config_overrides cannot be used with OAuth refresh_token_updater/u);
  definition.definitions['token/updater'] = {};
  assert.doesNotThrow(() => new DeclarativeManifestSource(definition));
});
