import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { upstreamStateMigrationClasses } from '../../dist/connectors/declarative-upstream-migrations.js';
import { DeclarativeManifestSource, loadDeclarativeSourceFromManifest } from '../../dist/connectors/declarative.js';
import { HttpClient } from '../../dist/connectors/http.js';

const reference = JSON.parse(readFileSync(new URL('../fixtures/upstream-state-migrations.json', import.meta.url), 'utf8'));
const prefix = 'source_declarative_manifest.components.';

for (const [index, entry] of reference.cases.entries()) {
  test(`matches upstream ${entry.name} case ${index + 1}`, (context) => {
    context.mock.method(Date, 'now', () => reference.now_seconds * 1000);
    const Migration = upstreamStateMigrationClasses.get(prefix + entry.name);
    assert.ok(Migration);
    const migration = new Migration({ parameters: entry.parameters, configuration: entry.config });
    const state = structuredClone(entry.state);
    assert.equal(migration.shouldMigrate(state), entry.should_migrate);
    if (entry.should_migrate) {
      const result = migration.migrate(state);
      if (entry.name === 'NestedLegacyToPerPartitionStateMigration') {
        const byPartition = ({ states }) => [...states].sort((a, b) =>
          JSON.stringify(a.partition).localeCompare(JSON.stringify(b.partition)));
        // JSON object keys containing integers have different iteration orders in Python and JavaScript.
        assert.deepEqual(byPartition(result), byPartition(entry.result));
      } else assert.deepEqual(result, entry.result);
      assert.equal(migration.shouldMigrate(result), false);
    }
    assert.deepEqual(state, entry.state);
  });
}

function manifest() {
  return {
    spec: { type: 'Spec', connection_specification: { type: 'object' } },
    check: { type: 'CheckStream', stream_names: ['tickets'] },
    streams: [{
      type: 'DeclarativeStream', name: 'tickets',
      schema_loader: { type: 'InlineSchemaLoader', schema: { type: 'object' } },
      incremental_sync: { type: 'IncrementingCountCursor', cursor_field: 'generated_timestamp', start_value: 0 },
      state_migrations: [{ type: 'CustomStateMigration', class_name: prefix + 'TicketsStateMigration' }],
      retriever: {
        type: 'SimpleRetriever', requester: { type: 'HttpRequester', url: 'https://example.com/tickets' },
        record_selector: { type: 'RecordSelector', extractor: { type: 'DpathExtractor', field_path: [] } },
      },
    }],
  };
}

async function readMigratedState(source) {
  const catalog = await source.discover({});
  const configured = { streams: [{ stream: catalog.streams[0], sync_mode: 'incremental',
    destination_sync_mode: 'append', cursor_field: ['generated_timestamp'] }] };
  const initial = { type: 'STREAM', stream: { stream_descriptor: { name: 'tickets' }, stream_state: { updated_at: 1_800_000_000 } } };
  const messages = [];
  for await (const message of await source.read({}, configured, [initial])) messages.push(message);
  return messages.find((message) => message.type === 'STATE').state.stream.stream_state;
}

test('emits the migrated checkpoint before reading records', async () => {
  const client = new HttpClient({ fetcher: async () => Response.json([]) });
  const source = new DeclarativeManifestSource(manifest(), { client });
  assert.deepEqual(await readMigratedState(source), { generated_timestamp: 1_772_323_200 });
});

test('loads built-in migrations from a manifest when a local module is absent', async () => {
  const client = new HttpClient({ fetcher: async () => Response.json([]) });
  const source = await loadDeclarativeSourceFromManifest(manifest(), {
    client, baseDirectory: fileURLToPath(new URL('../fixtures/', import.meta.url)),
  });
  assert.deepEqual(await readMigratedState(source), { generated_timestamp: 1_772_323_200 });
});

test('passes nested migration fields from the manifest into the built-in', async () => {
  const definition = manifest();
  definition.streams[0].incremental_sync.cursor_field = 'updated_at';
  definition.streams[0].state_migrations = [{ type: 'CustomStateMigration',
    class_name: prefix + 'NestedLegacyToPerPartitionStateMigration',
    cursor_field: 'updated_at', partition_fields: ['project_id', 'column_id'] }];
  const client = new HttpClient({ fetcher: async () => Response.json([]) });
  const source = await loadDeclarativeSourceFromManifest(definition, {
    client, baseDirectory: fileURLToPath(new URL('../fixtures/', import.meta.url)),
  });
  const catalog = await source.discover({});
  const initial = { type: 'STREAM', stream: { stream_descriptor: { name: 'tickets' },
    stream_state: { 'acme/repo': { '3': { '9': { updated_at: '2024-01-01T00:00:00Z' } } } } } };
  const configured = { streams: [{ stream: catalog.streams[0], sync_mode: 'incremental',
    destination_sync_mode: 'append', cursor_field: ['updated_at'] }] };
  for await (const message of await source.read({}, configured, [initial])) {
    if (message.type !== 'STATE') continue;
    assert.deepEqual(message.state.stream.stream_state, { states: [{
      partition: { column_id: 9, parent_slice: { project_id: 3, parent_slice: { repository: 'acme/repo' } } },
      cursor: { updated_at: '2024-01-01T00:00:00Z' },
    }] });
    return;
  }
  assert.fail('No migrated checkpoint was emitted');
});

test('prefers a connector-local migration over the built-in implementation', async () => {
  const client = new HttpClient({ fetcher: async () => Response.json([]) });
  const source = await loadDeclarativeSourceFromManifest(manifest(), {
    client, baseDirectory: fileURLToPath(new URL('../fixtures/upstream-override/', import.meta.url)),
  });
  assert.deepEqual(await readMigratedState(source), { generated_timestamp: 123 });
});

test('prefers an explicitly registered migration over the built-in implementation', async () => {
  class Override {
    shouldMigrate(state) { return Object.hasOwn(state, 'updated_at'); }
    migrate() { return { generated_timestamp: 456 }; }
  }
  const client = new HttpClient({ fetcher: async () => Response.json([]) });
  const source = new DeclarativeManifestSource(manifest(), {
    client, customStateMigrationClasses: new Map([[prefix + 'TicketsStateMigration', Override]]),
  });
  assert.deepEqual(await readMigratedState(source), { generated_timestamp: 456 });
});

for (const [connector, className, name] of [
  ['gitlab', 'source_gitlab.components.PipelinesSourcePartitionStateMigration', 'PipelinesSourcePartitionStateMigration'],
  ['intercom', prefix + 'SubstreamStateMigration', 'SubstreamStateMigration'],
  ['slack', 'source_slack.components.ThreadsStateMigration', 'ThreadsStateMigration'],
]) {
  test(`uses the upstream ${name} for the bundled ${connector} component`, async () => {
    const entry = reference.cases.find((item) => item.name === name && item.should_migrate);
    const client = new HttpClient({ fetcher: async () => { throw new Error('Unexpected HTTP request'); } });
    const definition = manifest();
    definition.streams[0].incremental_sync = {
      type: 'DatetimeBasedCursor', cursor_field: 'updated_at',
      datetime_format: '%Y-%m-%dT%H:%M:%SZ', start_datetime: '2020-01-01T00:00:00Z',
    };
    definition.streams[0].state_migrations = [{ type: 'CustomStateMigration', class_name: className }];
    const source = await loadDeclarativeSourceFromManifest(definition, {
      client, baseDirectory: fileURLToPath(new URL(`../../dist/connectors/${connector}/`, import.meta.url)),
    });
    const catalog = await source.discover(entry.config);
    const initial = { type: 'STREAM', stream: { stream_descriptor: { name: 'tickets' }, stream_state: entry.state } };
    const configured = { streams: [{ stream: catalog.streams[0], sync_mode: 'incremental',
      destination_sync_mode: 'append', cursor_field: ['updated_at'] }] };
    for await (const message of await source.read(entry.config, configured, [initial])) {
      if (message.type !== 'STATE') continue;
      assert.deepEqual(message.state.stream.stream_state, entry.result);
      return;
    }
    assert.fail('No migrated checkpoint was emitted');
  });
}

test('resolves connector-qualified upstream migrations without a local module', async () => {
  for (const className of ['source_gitlab.components.PipelinesSourcePartitionStateMigration',
    'source_slack.components.ThreadsStateMigration']) {
    const definition = manifest();
    definition.streams[0].state_migrations = [{ type: 'CustomStateMigration', class_name: className }];
    const client = new HttpClient({ fetcher: async () => Response.json([]) });
    const source = await loadDeclarativeSourceFromManifest(definition, {
      client, baseDirectory: fileURLToPath(new URL('../fixtures/', import.meta.url)),
    });
    assert.equal((await source.discover({})).streams[0].name, 'tickets');
  }
});
