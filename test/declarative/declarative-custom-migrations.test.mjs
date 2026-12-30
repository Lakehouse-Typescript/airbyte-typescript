import assert from 'node:assert/strict';
import test from 'node:test';
import { DeclarativeManifestSource } from '../../dist/connectors/declarative.js';
import { HttpClient } from '../../dist/connectors/http.js';

function source(migrations, classes = new Map()) {
  return new DeclarativeManifestSource({
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['items'] },
    streams: [{ type: 'DeclarativeStream', name: 'items', json_schema: { type: 'object' }, state_migrations: migrations,
      incremental_sync: { type: 'IncrementingCountCursor', cursor_field: 'seq', start_value: 0 },
      retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/items' },
        record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: ['rows'] } } } }],
  }, { customStateMigrationClasses: classes, client: new HttpClient({ maxRetries: 0,
    fetcher: async () => Response.json({ rows: [] }) }) });
}

async function read(reader, initial) {
  const catalog = await reader.discover({});
  const messages = [];
  for await (const message of await reader.read({}, { streams: [{ stream: catalog.streams[0], sync_mode: 'incremental',
    destination_sync_mode: 'append', cursor_field: ['seq'] }] }, [{ type: 'STREAM', stream: {
    stream_descriptor: { name: 'items' }, stream_state: initial } }])) messages.push(message);
  return messages.filter((message) => message.type === 'STATE').map((message) => message.state.stream.stream_state);
}

const migration = { type: 'CustomStateMigration', class_name: 'Migration', $parameters: { field: 'old' } };
const registered = (implementation) => source([migration], new Map([['Migration', implementation]]));

test('runs custom migrations with isolated state and rendered parameters', async () => {
  class Migration {
    constructor({ parameters, streamName }) { assert.equal(streamName, 'items'); this.field = parameters.field; }
    shouldMigrate(state) { const should = Object.hasOwn(state, this.field); state.old = 99; return should; }
    migrate(state) { const seq = state[this.field]; delete state[this.field]; return { seq }; }
  }
  const initial = { old: 3 };
  assert.deepEqual((await read(registered(Migration), initial))[0], { seq: 3 });
  assert.deepEqual(initial, { old: 3 });
});

test('validates migration definitions and synchronous results', async () => {
  for (const [definitions, message] of [
    [{}, /state_migrations must be an array/u], [[{ type: 'Other' }], /not supported/u],
    [[migration], /not loaded/u],
  ]) await assert.rejects(source(definitions).discover({}), message);
  await assert.rejects(registered(class {}).discover({}), /must implement shouldMigrate and migrate/u);
  for (const [implementation, message] of [
    [class { async shouldMigrate() { return true; } migrate() { return {}; } }, /shouldMigrate must be synchronous/u],
    [class { shouldMigrate() { return 1; } migrate() { return {}; } }, /shouldMigrate must return a boolean/u],
    [class { shouldMigrate() { return true; } async migrate() { return {}; } }, /migrate must be synchronous/u],
    [class { shouldMigrate() { return true; } migrate() { return []; } }, /migrate must return an object/u],
  ]) await assert.rejects(read(registered(implementation), { old: 3 }), message);
});
