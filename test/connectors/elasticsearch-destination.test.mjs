import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { ElasticsearchDestination, parseElasticsearchConfiguration } from '../../dist/connectors/elasticsearch-destination.js';
import { ElasticsearchSource } from '../../dist/connectors/elasticsearch-source.js';
import { elasticsearchFixture } from '../helpers/elasticsearch-fixture.mjs';

const liveEndpoint = process.env.AIRBYTE_TEST_ELASTICSEARCH_ENDPOINT;
const state = { type: 'STATE', state: { type: 'GLOBAL', global: { shared_state: { offset: 1 }, stream_states: [] } } };

function name() {
  return 'abtest_' + randomUUID().replaceAll('-', '');
}

function configured(index, mode = 'overwrite', primaryKey = [['id']]) {
  return {
    stream: { name: index, json_schema: { type: 'object', properties: {
      id: { type: 'integer' }, tenant: { type: 'string' }, value: { type: 'string' },
    } } },
    sync_mode: 'full_refresh', destination_sync_mode: mode, primary_key: primaryKey,
  };
}

function record(stream, data) {
  return { type: 'RECORD', record: { stream, emitted_at: 1, data } };
}

function config(fixture, options = {}) {
  return { endpoint: fixture.endpoint, allow_insecure_http: true, ...options };
}

async function write(fixture, streams, messages, options = {}, signal) {
  const states = [];
  for await (const checkpoint of new ElasticsearchDestination().write(
    config(fixture, options), { streams }, messages, undefined, signal,
  )) states.push(checkpoint);
  return states;
}

async function* messages(records) {
  for (const [stream, data] of records) yield record(stream, data);
  yield state;
}

async function seed(fixture, index, value = 'old') {
  await fixture.request('PUT', index, { settings: { number_of_replicas: 0 } });
  await fixture.request('PUT', index + '/_doc/old?refresh=true', { id: 0, value });
}

async function documents(fixture, index) {
  const result = await fixture.request('GET', index + '/_search?size=100');
  return result.hits.hits.map((hit) => ({ id: hit._id, ...hit._source }))
    .sort((a, b) => String(a.id).localeCompare(String(b.id)));
}

async function exists(fixture, index) {
  const result = await fetch(fixture.endpoint + '/' + index, { method: 'HEAD' });
  return result.status === 200;
}

async function withFixture(endpoint, run) {
  const fixture = await elasticsearchFixture(endpoint);
  try { await run(fixture); }
  finally { await fixture.close(); }
}

for (const live of [false, true]) {
  const label = live ? 'live Elasticsearch' : 'Elasticsearch fixture';
  const options = { skip: live && !liveEndpoint };
  const endpoint = live ? liveEndpoint : undefined;

  test(label + ' atomically replaces concrete indices and aliases and cleans owned backings', options, async () => {
    await withFixture(endpoint, async (fixture) => {
      const first = name();
      const second = name();
      await seed(fixture, first);
      await seed(fixture, second);
      const streams = [first, second].map((index) => configured(index));
      const firstStates = await write(fixture, streams, messages([
        [first, { id: 1, value: 'first' }], [second, { id: 2, value: 'second' }],
      ]));
      assert.deepEqual(firstStates, [state.state]);
      assert.deepEqual(await documents(fixture, first), [{ id: 1, value: 'first' }]);
      assert.deepEqual(await documents(fixture, second), [{ id: 2, value: 'second' }]);
      const oldBacking = Object.keys(await fixture.request('GET', first + '/_alias'))[0];
      assert.notEqual(oldBacking, first);
      await write(fixture, streams, messages([[first, { id: 3, value: 'new' }]]));
      assert.deepEqual(await documents(fixture, first), [{ id: 3, value: 'new' }]);
      assert.deepEqual(await documents(fixture, second), []);
      assert.equal(await exists(fixture, oldBacking), false);
      const latest = Object.keys(await fixture.request('GET', first + '/_alias'))[0];
      await new ElasticsearchDestination().clear(config(fixture), { streams });
      assert.equal(await exists(fixture, first), false);
      assert.equal(await exists(fixture, latest), false);
    });
  });

  test(label + ' retains previous data and checkpoints when the source or bulk write fails', options, async () => {
    await withFixture(endpoint, async (fixture) => {
      const index = name();
      await seed(fixture, index);
      const streams = [configured(index)];
      const observed = [];
      async function* failingSource() {
        yield record(index, { id: 1, value: 'new' });
        yield state;
        throw new Error('source failed');
      }
      await assert.rejects(async () => {
        for await (const checkpoint of new ElasticsearchDestination().write(config(fixture), { streams }, failingSource())) {
          observed.push(checkpoint);
        }
      }, /Elasticsearch destination write could not complete/u);
      assert.deepEqual(observed, []);
      assert.deepEqual(await documents(fixture, index), [{ id: 0, value: 'old' }]);
      const stages = fixture.calls.filter((call) => call.method === 'PUT' && call.path.startsWith('/airbyte_tmp_'))
        .map((call) => call.path.slice(1));
      assert.equal(stages.length, 1);
      assert.equal(await exists(fixture, stages[0]), false);
      fixture.setFault(({ method, path, phase }) => method === 'POST' && path === '/_bulk' && phase === 'before'
        ? { status: 200, body: { errors: true, items: [{ index: { status: 400, error: { reason: 'invalid mapping' } } }] } }
        : undefined);
      await assert.rejects(write(fixture, streams, messages([[index, { id: 2, value: 'bad' }]])), /invalid mapping/u);
      fixture.setFault(undefined);
      assert.deepEqual(await documents(fixture, index), [{ id: 0, value: 'old' }]);
    });
  });

  test(label + ' reconciles a lost alias response and rejects failed publication', options, async () => {
    await withFixture(endpoint, async (fixture) => {
      const index = name();
      await seed(fixture, index);
      let lost = false;
      fixture.setFault(({ method, path, phase, outcome }) => {
        if (!lost && method === 'POST' && path === '/_aliases' && phase === 'after' && outcome.status === 200) {
          lost = true;
          return 'drop';
        }
      });
      assert.deepEqual(await write(fixture, [configured(index)], messages([[index, { id: 1, value: 'new' }]])), [state.state]);
      assert.equal(lost, true);
      fixture.setFault(({ method, path, phase }) => method === 'POST' && path === '/_aliases' && phase === 'before'
        ? { status: 404, body: { error: { type: 'aliases_not_found_exception' } } } : undefined);
      await assert.rejects(write(fixture, [configured(index)], messages([[index, { id: 2, value: 'failed' }]])), /HTTP 404/u);
      fixture.setFault(undefined);
      assert.deepEqual(await documents(fixture, index), [{ id: 1, value: 'new' }]);
    });
  });

  test(label + ' preserves foreign backings and alias filters and protects other aliases', options, async () => {
    await withFixture(endpoint, async (fixture) => {
      const alias = name();
      const backing = name();
      const other = name();
      await seed(fixture, backing);
      await fixture.request('POST', '_aliases', { actions: [{ add: {
        index: backing, alias, filter: { term: { tenant: 'allowed' } }, is_write_index: true,
      } }] });
      await write(fixture, [configured(alias)], messages([[alias, { id: 1, tenant: 'allowed', value: 'new' }]]));
      const aliases = await fixture.request('GET', alias + '/_alias');
      assert.deepEqual(Object.values(aliases)[0].aliases[alias].filter, { term: { tenant: 'allowed' } });
      assert.equal(await exists(fixture, backing), true);
      await seed(fixture, other);
      await fixture.request('POST', '_aliases', { actions: [{ add: { index: other, alias: name() } }] });
      await assert.rejects(write(fixture, [configured(other)], messages([])), /other aliases/u);
      await assert.rejects(new ElasticsearchDestination().clear(config(fixture), { streams: [configured(other)] }), /other aliases/u);
      assert.deepEqual(await documents(fixture, other), [{ id: 0, value: 'old' }]);
    });
  });

  test(label + ' preserves compatible mappings and settings or infers a fresh mapping', options, async () => {
    await withFixture(endpoint, async (fixture) => {
      const index = name();
      await fixture.request('PUT', index, {
        settings: { number_of_shards: 2, number_of_replicas: 0,
          'index.analysis.analyzer.folded.type': 'custom',
          'index.analysis.analyzer.folded.tokenizer': 'standard',
          'index.analysis.analyzer.folded.filter': ['lowercase', 'asciifolding'] },
        mappings: { dynamic: 'strict', _meta: { owner: 'reader' }, properties: {
          id: { type: 'integer' }, value: { type: 'text', analyzer: 'folded' },
        } },
      });
      const streams = [configured(index)];
      await write(fixture, streams, messages([[index, { id: 1, value: 'Café' }]]));
      const mapping = Object.values(await fixture.request('GET', index + '/_mapping'))[0].mappings;
      const settings = Object.values(await fixture.request('GET', index + '/_settings?flat_settings=true'))[0].settings;
      assert.equal(mapping.dynamic, 'strict');
      assert.equal(mapping._meta.owner, 'reader');
      assert.equal(mapping.properties.value.analyzer, 'folded');
      assert.equal(String(settings['index.number_of_shards']), '2');
      assert.equal(settings['index.analysis.analyzer.folded.tokenizer'], 'standard');
      await write(fixture, streams, messages([[index, { id: 2, value: 'fresh' }]]), { mapping_strategy: 'infer_from_records' });
      const fresh = Object.values(await fixture.request('GET', index + '/_mapping'))[0].mappings;
      assert.equal(fresh._meta.owner, undefined);
      assert.equal(fresh.properties?.value?.analyzer, undefined);
      assert.deepEqual(await documents(fixture, index), [{ id: 2, value: 'fresh' }]);
    });
  });

  test(label + ' rejects routed aliases before replacing them', options, async () => {
    await withFixture(endpoint, async (fixture) => {
      const backing = name();
      const alias = name();
      await seed(fixture, backing);
      await fixture.request('POST', '_aliases', { actions: [{ add: { index: backing, alias, routing: 'tenant' } }] });
      await assert.rejects(write(fixture, [configured(alias)], messages([])), /unsupported routing/u);
      assert.equal(await exists(fixture, backing), true);
    });
  });

  test(label + ' keeps pipeline-managed targets intact until a fresh mapping is selected', options, async () => {
    await withFixture(endpoint, async (fixture) => {
      const index = name();
      const pipeline = name();
      await fixture.request('PUT', '_ingest/pipeline/' + pipeline, {
        processors: [{ set: { field: '_index', value: index } }],
      });
      try {
        await fixture.request('PUT', index, { settings: { number_of_replicas: 0, 'index.default_pipeline': pipeline } });
        await fixture.request('PUT', index + '/_doc/old?refresh=true', { id: 0, value: 'old' });
        await assert.rejects(write(fixture, [configured(index)], messages([[index, { id: 1 }]])), /ingest pipeline/u);
        assert.deepEqual(await documents(fixture, index), [{ id: 0, value: 'old' }]);
        await write(fixture, [configured(index)], messages([[index, { id: 1, value: 'fresh' }]]), {
          mapping_strategy: 'infer_from_records',
        });
        assert.deepEqual(await documents(fixture, index), [{ id: 1, value: 'fresh' }]);
      } finally {
        await fixture.request('DELETE', '_ingest/pipeline/' + pipeline);
      }
    });
  });

  test(label + ' isolates concurrent staging indices', options, async () => {
    await withFixture(endpoint, async (fixture) => {
      const index = name();
      const streams = [configured(index)];
      let enteredFirst, enteredSecond, releaseFirst, releaseSecond;
      const firstEntered = new Promise((resolve) => { enteredFirst = resolve; });
      const secondEntered = new Promise((resolve) => { enteredSecond = resolve; });
      const firstRelease = new Promise((resolve) => { releaseFirst = resolve; });
      const secondRelease = new Promise((resolve) => { releaseSecond = resolve; });
      async function* gated(id, entered, release) {
        yield record(index, { id, value: String(id) });
        entered();
        await release;
        yield state;
      }
      const first = write(fixture, streams, gated(1, enteredFirst, firstRelease));
      await firstEntered;
      const second = write(fixture, streams, gated(2, enteredSecond, secondRelease));
      try {
        await secondEntered;
        const stages = fixture.calls.filter((call) => call.method === 'PUT' && call.path.startsWith('/airbyte_tmp_'));
        assert.equal(stages.length, 2);
        assert.notEqual(stages[0].path, stages[1].path);
        releaseFirst();
        await first;
        releaseSecond();
        await assert.rejects(second, /target changed during overwrite/u);
        assert.deepEqual(await documents(fixture, index), [{ id: 1, value: '1' }]);
      } finally {
        releaseFirst();
        releaseSecond();
        await Promise.allSettled([first, second]);
      }
    });
  });

  for (const phase of ['before', 'after']) {
    test(label + ' restores all concrete indices after a ' + phase + ' clone failure', options, async () => {
      await withFixture(endpoint, async (fixture) => {
        const first = name();
        const second = name();
        const third = name();
        await seed(fixture, first, 'first-old');
        await seed(fixture, third, 'third-old');
        let failed = false;
        fixture.setFault((call) => {
          if (!failed && call.method === 'POST' && call.phase === phase && call.path.startsWith('/airbyte_tmp_')
            && call.path.endsWith('/_clone/' + third)) {
            failed = true;
            return phase === 'after' ? 'drop' : { status: 500, body: { error: { reason: 'clone failed' } } };
          }
        });
        const streams = [first, second, third].map((index) => configured(index));
        await assert.rejects(write(fixture, streams, messages([
          [first, { id: 1, value: 'new' }], [second, { id: 2, value: 'new' }], [third, { id: 3, value: 'new' }],
        ]), { overwrite_strategy: 'concrete_index' }));
        assert.equal(failed, true);
        fixture.setFault(undefined);
        assert.deepEqual(await documents(fixture, first), [{ id: 0, value: 'first-old' }]);
        assert.equal(await exists(fixture, second), false);
        assert.deepEqual(await documents(fixture, third), [{ id: 0, value: 'third-old' }]);
        const backups = fixture.calls.filter((call) => call.method === 'POST' && call.path.includes('/_clone/airbyte_previous_'))
          .map((call) => call.path.split('/').at(-1));
        assert.equal(backups.length, 2);
        for (const backup of backups) assert.equal(await exists(fixture, backup), false);
      });
    });
  }

  test(label + ' retains recovery copies when concrete rollback fails', options, async () => {
    await withFixture(endpoint, async (fixture) => {
      const first = name();
      const second = name();
      await seed(fixture, first);
      await seed(fixture, second);
      fixture.setFault(({ method, path, phase }) => {
        if (method === 'POST' && phase === 'before' && (
          path.startsWith('/airbyte_tmp_') && path.endsWith('/_clone/' + second)
          || path.startsWith('/airbyte_previous_') && path.endsWith('/_clone/' + first)
        )) return { status: 500, body: { error: { reason: 'clone failed' } } };
      });
      let failure;
      try {
        await write(fixture, [configured(first), configured(second)], messages([
          [first, { id: 1 }], [second, { id: 2 }],
        ]), { overwrite_strategy: 'concrete_index' });
      } catch (error) { failure = error; }
      assert.match(failure?.message ?? '', /recovery needs attention/u);
      const backup = fixture.calls.find((call) => call.method === 'POST' && call.path.includes('/_clone/airbyte_previous_' + first));
      assert.ok(backup);
      const backupName = backup.path.split('/').at(-1);
      assert.match(failure.message, new RegExp(backupName, 'u'));
      assert.equal(await exists(fixture, backupName), true);
      assert.deepEqual(await documents(fixture, second), [{ id: 0, value: 'old' }]);
    });
  });

  for (const lost of ['clone', 'metadata']) {
    test(label + ' reconciles a lost recovery ' + lost + ' response', options, async () => {
      await withFixture(endpoint, async (fixture) => {
        const first = name();
        const second = name();
        await seed(fixture, first);
        await seed(fixture, second);
        const originalMeta = { owner: 'reader', airbyte_typescript_recovery: { custom: true } };
        await fixture.request('PUT', first + '/_mapping', { _meta: originalMeta });
        let failed = false;
        let dropped = false;
        fixture.setFault(({ method, path, phase, outcome }) => {
          if (!failed && method === 'POST' && phase === 'before' && path.startsWith('/airbyte_tmp_')
            && path.endsWith('/_clone/' + second)) {
            failed = true;
            return { status: 500, body: { error: { reason: 'clone failed' } } };
          }
          const matches = lost === 'clone' ? method === 'POST' && path.startsWith('/airbyte_previous_')
            && path.endsWith('/_clone/' + first) : method === 'PUT' && path === '/' + first + '/_mapping';
          if (failed && !dropped && matches && phase === 'after' && outcome.status === 200) {
            dropped = true;
            return 'drop';
          }
        });
        await assert.rejects(write(fixture, [configured(first), configured(second)], messages([
          [first, { id: 1 }], [second, { id: 2 }],
        ]), { overwrite_strategy: 'concrete_index' }), /clone failed/u);
        assert.equal(dropped, true);
        fixture.setFault(undefined);
        assert.deepEqual(await documents(fixture, first), [{ id: 0, value: 'old' }]);
        const restored = Object.values(await fixture.request('GET', first + '/_mapping'))[0].mappings;
        assert.deepEqual(restored._meta, originalMeta);
      });
    });
  }

  test(label + ' keeps the installed index when its recovery copy cannot be verified', options, async () => {
    await withFixture(endpoint, async (fixture) => {
      const first = name();
      const second = name();
      await seed(fixture, first);
      await seed(fixture, second);
      let failed = false;
      fixture.setFault(({ method, path, phase }) => {
        if (phase !== 'before') return;
        if (method === 'POST' && path.startsWith('/airbyte_tmp_') && path.endsWith('/_clone/' + second)) {
          failed = true;
          return { status: 500, body: { error: { reason: 'clone failed' } } };
        }
        if (failed && method === 'GET' && path.startsWith('/airbyte_previous_' + first + '_') && path.endsWith('/_settings')) {
          return { status: 503, body: { error: { reason: 'unavailable' } } };
        }
      });
      await assert.rejects(write(fixture, [configured(first), configured(second)], messages([
        [first, { id: 1, value: 'new' }], [second, { id: 2 }],
      ]), { overwrite_strategy: 'concrete_index' }), /recovery needs attention/u);
      fixture.setFault(undefined);
      assert.deepEqual(await documents(fixture, first), [{ id: 1, value: 'new' }]);
      assert.deepEqual(await documents(fixture, second), [{ id: 0, value: 'old' }]);
    });
  });

  test(label + ' restores concrete indices after cancellation during publication', options, async () => {
    await withFixture(endpoint, async (fixture) => {
      const index = name();
      await seed(fixture, index);
      const controller = new AbortController();
      const reason = new Error('cancelled');
      let aborted = false;
      fixture.setFault(({ method, path, phase, outcome }) => {
        if (!aborted && method === 'POST' && phase === 'after' && path.startsWith('/airbyte_tmp_')
          && path.endsWith('/_clone/' + index) && outcome.status === 200) {
          aborted = true;
          controller.abort(reason);
          return 'drop';
        }
      });
      await assert.rejects(write(fixture, [configured(index)], messages([[index, { id: 1 }]]),
        { overwrite_strategy: 'concrete_index' }, controller.signal), (error) => error === reason);
      assert.equal(aborted, true);
      assert.deepEqual(await documents(fixture, index), [{ id: 0, value: 'old' }]);
    });
  });

  test(label + ' reports recovery failures even after cancellation', options, async () => {
    await withFixture(endpoint, async (fixture) => {
      const index = name();
      await seed(fixture, index);
      const controller = new AbortController();
      fixture.setFault(({ method, path, phase, outcome }) => {
        if (method === 'POST' && path.startsWith('/airbyte_tmp_') && path.endsWith('/_clone/' + index)
          && phase === 'after' && outcome.status === 200) {
          controller.abort(new Error('cancelled'));
          return 'drop';
        }
        if (method === 'POST' && path.startsWith('/airbyte_previous_') && path.endsWith('/_clone/' + index) && phase === 'before') {
          return { status: 500, body: { error: { reason: 'restore failed' } } };
        }
      });
      await assert.rejects(write(fixture, [configured(index)], messages([[index, { id: 1 }]]),
        { overwrite_strategy: 'concrete_index' }, controller.signal), /recovery needs attention/u);
      const backup = fixture.calls.find((call) => call.method === 'POST' && call.path.includes('/_clone/airbyte_previous_'));
      assert.ok(backup);
      assert.equal(await exists(fixture, backup.path.split('/').at(-1)), true);
    });
  });

  test(label + ' preserves append duplicates and upserts composite keys in append-dedup mode', options, async () => {
    await withFixture(endpoint, async (fixture) => {
      const index = name();
      const stream = { ...configured(index, 'append_dedup', [['tenant'], ['id']]), sync_mode: 'incremental' };
      await write(fixture, [stream], messages([
        [index, { tenant: 'a', id: 1, value: 'old' }],
        [index, { tenant: 'b', id: 1, value: 'other' }],
        [index, { tenant: 'a', id: 1, value: 'updated' }],
      ]));
      const rows = await documents(fixture, index);
      assert.equal(rows.length, 2);
      assert.deepEqual(rows.map((row) => row.value).sort(), ['other', 'updated']);
      await write(fixture, [stream], messages([[index, { tenant: 'a', id: 1, value: 'latest' }]]));
      assert.deepEqual((await documents(fixture, index)).map((row) => row.value).sort(), ['latest', 'other']);
      await assert.rejects(write(fixture, [stream], messages([[index, { tenant: 'a', value: 'missing' }]])), /missing a scalar primary key/u);
      const append = configured(index, 'append', [['tenant'], ['id']]);
      await write(fixture, [append], messages([
        [index, { tenant: 'a', id: 1, value: 'duplicate' }], [index, { tenant: 'a', id: 1, value: 'duplicate' }],
      ]));
      assert.equal((await documents(fixture, index)).length, 4);
      await assert.rejects(write(fixture, [stream], messages([]), { upsert: false }), /requires upsert/u);
    });
  });

  test(label + ' stages full-refresh append-dedup and replaces prior data', options, async () => {
    await withFixture(endpoint, async (fixture) => {
      const index = name();
      await seed(fixture, index);
      const stream = configured(index, 'append_dedup');
      const states = await write(fixture, [stream], messages([
        [index, { id: 1, value: 'first' }], [index, { id: 1, value: 'last' }], [index, { id: 2, value: 'other' }],
      ]));
      assert.deepEqual(states, [state.state]);
      assert.deepEqual(await documents(fixture, index), [{ id: 1, value: 'last' }, { id: 2, value: 'other' }]);
      await assert.rejects(write(fixture, [stream], messages([[index, { value: 'missing' }]])), /missing a scalar primary key/u);
      assert.deepEqual(await documents(fixture, index), [{ id: 1, value: 'last' }, { id: 2, value: 'other' }]);
      const incremental = { ...stream, sync_mode: 'incremental' };
      await write(fixture, [incremental], messages([[index, { id: 1, value: 'updated' }]]));
      assert.deepEqual(await documents(fixture, index), [{ id: 1, value: 'updated' }, { id: 2, value: 'other' }]);
    });
  });

  test(label + ' requires an established key layout before incremental deduplication', options, async () => {
    await withFixture(endpoint, async (fixture) => {
      const index = name();
      await seed(fixture, index);
      const dedup = { ...configured(index, 'append_dedup'), sync_mode: 'incremental' };
      await assert.rejects(write(fixture, [dedup], messages([[index, { id: 1 }]])), /full-refresh append_dedup/u);
      assert.deepEqual(await documents(fixture, index), [{ id: 0, value: 'old' }]);
      await write(fixture, [{ ...dedup, sync_mode: 'full_refresh' }], messages([[index, { id: 1, value: 'keyed' }]]));
      const changed = { ...dedup, primary_key: [['tenant']] };
      await assert.rejects(write(fixture, [changed], messages([[index, { tenant: 'a' }]])), /full-refresh append_dedup|single destination index/u);
      await write(fixture, [configured(index, 'append')], messages([[index, { id: 1, value: 'appended' }]]));
      await assert.rejects(write(fixture, [dedup], messages([[index, { id: 1 }]])), /full-refresh append_dedup/u);
      assert.equal((await documents(fixture, index)).length, 2);
    });
  });

  test(label + ' keeps distinct scalar primary key types separate in append-dedup', options, async () => {
    await withFixture(endpoint, async (fixture) => {
      const index = name();
      const dedup = { ...configured(index, 'append_dedup', [['tenant']]), sync_mode: 'incremental' };
      await write(fixture, [dedup], messages([
        [index, { tenant: '1', value: 'string' }], [index, { tenant: 1, value: 'number' }],
      ]));
      assert.deepEqual((await documents(fixture, index)).map((row) => row.value).sort(), ['number', 'string']);
    });
  });

  test(label + ' applies CDC changes in order and preserves omitted fields', options, async () => {
    await withFixture(endpoint, async (fixture) => {
      const index = name();
      const stream = configured(index, 'append_dedup');
      stream.stream.json_schema.properties = {
        id: { type: 'integer' }, value: { type: ['string', 'null'] }, details: { type: 'object' },
        _ab_cdc_deleted_at: { type: ['string', 'null'] }, _ab_cdc_truncate: { type: 'boolean' },
      };
      await write(fixture, [stream], messages([
        [index, { id: 1, value: 'first', details: { a: 1, b: 2 } }],
        [index, { id: 2, value: 'second', details: {} }],
      ]));
      const incremental = { ...stream, sync_mode: 'incremental' };
      await write(fixture, [incremental], messages([
        [index, { id: 1, value: null, details: { a: 3 } }],
        [index, { id: 2, _ab_cdc_deleted_at: '2025-01-01T00:00:00Z' }],
        [index, { id: 3, _ab_cdc_deleted_at: '2025-01-01T00:00:00Z' }],
      ]));
      assert.deepEqual(await documents(fixture, index), [{ id: 1, value: null, details: { a: 3 } }]);
      await assert.rejects(write(fixture, [incremental], messages([[index, { id: 9, value: 'partial' }]])), /no destination baseline/u);
      await write(fixture, [incremental], messages([
        [index, { id: 1, value: 'before truncate' }],
        [index, { _ab_cdc_truncate: true }],
        [index, { id: 1, value: 'after truncate', details: { c: 4 } }],
      ]));
      assert.deepEqual(await documents(fixture, index), [{ id: 1, value: 'after truncate', details: { c: 4 } }]);
    });
  });

  test(label + ' retains the latest value when repeated keys are retried', options, async () => {
    await withFixture(endpoint, async (fixture) => {
      const index = name();
      let retried = false;
      fixture.setFault(({ method, path, phase }) => {
        if (!retried && method === 'POST' && path === '/_bulk' && phase === 'before') {
          retried = true;
          return { status: 200, body: { items: [{ index: { status: 429, error: { reason: 'busy' } } }] } };
        }
      });
      const stream = { ...configured(index, 'append_dedup'), sync_mode: 'incremental' };
      await write(fixture, [stream], messages([[index, { id: 1, value: 'first' }], [index, { id: 1, value: 'last' }]]));
      assert.equal(retried, true);
      assert.deepEqual(await documents(fixture, index), [{ id: 1, value: 'last' }]);
    });
  });

  test(label + ' keeps ambiguous overwrite keys separate', options, async () => {
    await withFixture(endpoint, async (fixture) => {
      const index = name();
      const stream = configured(index, 'overwrite', [['tenant']]);
      await fixture.request('PUT', index, { settings: { number_of_replicas: 0 }, mappings: {
        properties: { tenant: { type: 'keyword' }, value: { type: 'keyword' } },
      } });
      const keys = [1, '1', true, 'true', 'airbyte:example', 'plain'];
      await write(fixture, [stream], messages(keys.map((tenant, i) => [index, { tenant, value: String(i) }])));
      const result = await fixture.request('GET', index + '/_search?size=100');
      const hits = result.hits.hits;
      assert.equal(hits.length, keys.length);
      assert.deepEqual(hits.map((hit) => hit._source.value).sort(), ['0', '1', '2', '3', '4', '5']);
      assert.equal(hits.find((hit) => hit._source.tenant === 'plain')._id, 'plain');
      assert.equal(hits.find((hit) => hit._source.tenant === 1)._id, '1');
      assert.match(hits.find((hit) => hit._source.tenant === '1')._id, /^airbyte:/u);
    });
  });

  test(label + ' rejects streams sharing a physical destination before writing', options, async () => {
    await withFixture(endpoint, async (fixture) => {
      const backing = name();
      const first = name();
      const second = name();
      await seed(fixture, backing);
      await fixture.request('POST', '_aliases', { actions: [
        { add: { index: backing, alias: first } }, { add: { index: backing, alias: second } },
      ] });
      await assert.rejects(write(fixture, [configured(first, 'append'), configured(second, 'append')], messages([
        [first, { id: 1 }], [second, { id: 2 }],
      ])), /share destination index/u);
      assert.deepEqual(await documents(fixture, backing), [{ id: 0, value: 'old' }]);
    });
  });

  test(label + ' removes older generations only after an incremental refresh completes', options, async () => {
    await withFixture(endpoint, async (fixture) => {
      const index = name();
      const initial = configured(index, 'append_dedup');
      await write(fixture, [initial], messages([
        [index, { id: 1, value: 'old' }], [index, { id: 2, value: 'before' }],
      ]));
      const refresh = { ...initial, sync_mode: 'incremental', generation_id: 2, minimum_generation_id: 2 };
      const observed = [];
      async function* interrupted() {
        yield record(index, { id: 2, value: 'updated' });
        yield state;
        throw new Error('interrupted');
      }
      await assert.rejects(async () => {
        for await (const checkpoint of new ElasticsearchDestination().write(config(fixture), { streams: [refresh] }, interrupted())) {
          observed.push(checkpoint);
        }
      }, /destination write could not complete/u);
      assert.deepEqual(observed, []);
      assert.equal((await documents(fixture, index)).length, 2);
      await write(fixture, [refresh], messages([
        [index, { id: 2, value: 'updated' }], [index, { id: 3, value: 'new' }],
      ]));
      assert.deepEqual(await documents(fixture, index), [
        { id: 2, value: 'updated', _airbyte_generation_id: 2 },
        { id: 3, value: 'new', _airbyte_generation_id: 2 },
      ]);
    });
  });

  test(label + ' withholds checkpoints when the dedup destination changes', options, async () => {
    await withFixture(endpoint, async (fixture) => {
      const index = name();
      await write(fixture, [configured(index, 'append_dedup')], messages([[index, { id: 1, value: 'old' }]]));
      const backing = Object.keys(await fixture.request('GET', index + '/_alias'))[0];
      const replacement = name();
      await fixture.request('PUT', replacement, { settings: { number_of_replicas: 0 } });
      const observed = [];
      async function* changedTarget() {
        yield record(index, { id: 2, value: 'pending' });
        await fixture.request('POST', '_aliases', { actions: [
          { remove: { index: backing, alias: index } }, { add: { index: replacement, alias: index, is_write_index: true } },
        ] });
        yield state;
      }
      await assert.rejects(async () => {
        const stream = { ...configured(index, 'append_dedup'), sync_mode: 'incremental' };
        for await (const checkpoint of new ElasticsearchDestination().write(config(fixture), { streams: [stream] }, changedTarget())) {
          observed.push(checkpoint);
        }
      }, /destination changed/u);
      assert.deepEqual(observed, []);
      assert.deepEqual(await documents(fixture, index), []);
    });
  });

  test(label + ' discovers logical aliases and reads them with scroll pagination', options, async () => {
    await withFixture(endpoint, async (fixture) => {
      const index = name();
      await seed(fixture, index);
      await write(fixture, [configured(index)], messages([[index, { id: 1, value: 'one' }], [index, { id: 2, value: 'two' }]]));
      const backing = Object.keys(await fixture.request('GET', index + '/_alias'))[0];
      const orphan = 'airbyte_tmp_' + name() + '_orphan';
      const recovery = 'airbyte_previous_' + name() + '_recovery';
      const ordinary = 'airbyte_tmp_' + name() + '_ordinary';
      await fixture.request('PUT', orphan, { settings: { number_of_replicas: 0 }, mappings: {
        _meta: { airbyte_typescript: { target: name(), token: randomUUID() } },
      } });
      await fixture.request('PUT', recovery, { settings: { number_of_replicas: 0 }, mappings: {
        _meta: { airbyte_typescript_recovery: { target: index, token: randomUUID() } },
      } });
      await fixture.request('PUT', ordinary, { settings: { number_of_replicas: 0 } });
      const source = new ElasticsearchSource();
      const sourceConfig = config(fixture, { read_page_size: 1 });
      const catalog = await source.discover(sourceConfig);
      const names = catalog.streams.map((stream) => stream.name);
      assert.ok(names.includes(index));
      assert.ok(names.includes(ordinary));
      for (const internal of [backing, orphan, recovery]) assert.equal(names.includes(internal), false);
      const stream = catalog.streams.find((entry) => entry.name === index);
      const output = [];
      for await (const message of source.read(sourceConfig, { streams: [{
        stream, sync_mode: 'full_refresh', destination_sync_mode: 'append',
      }] })) output.push(message);
      assert.deepEqual(output.filter((message) => message.type === 'RECORD').map((message) => message.record.data.id).sort(), [1, 2]);
      assert.equal(output.at(-1).type, 'STATE');
      assert.ok(fixture.calls.some((call) => call.method === 'POST' && call.path === '/_search/scroll'));
    });
  });

  test(label + ' rejects incomplete scroll pages and clears the latest scroll', options, async () => {
    await withFixture(endpoint, async (fixture) => {
      const index = name();
      await seed(fixture, index);
      await fixture.request('PUT', index + '/_doc/second?refresh=true', { id: 2, value: 'second' });
      let injected = false;
      fixture.setFault(({ method, path, phase, outcome }) => {
        if (!injected && method === 'POST' && path === '/_search/scroll' && phase === 'after' && outcome.status === 200) {
          injected = true;
          const body = typeof outcome.body === 'string' ? JSON.parse(outcome.body) : structuredClone(outcome.body);
          body.timed_out = true;
          return { status: 200, body };
        }
      });
      const observed = [];
      await assert.rejects(async () => {
        for await (const item of new ElasticsearchSource().read(config(fixture, { read_page_size: 1 }), {
          streams: [configured(index, 'append')],
        })) observed.push(item);
      }, /incomplete search response/u);
      assert.equal(injected, true);
      assert.equal(observed.some((item) => item.type === 'STATE'), false);
      assert.ok(fixture.calls.some((call) => call.method === 'DELETE' && call.path === '/_search/scroll'));
    });
  });

  test(label + ' reports lossy source numbers and clears the latest scroll', options, async () => {
    for (const [page, number] of [[1, '9007199254740993'], [2, '1.0000000000000001']]) {
      await withFixture(endpoint, async (fixture) => {
        const index = name();
        await seed(fixture, index);
        await fixture.request('PUT', index + '/_doc/second?refresh=true', { id: 2, value: 'second' });
        let injectedScrollId;
        fixture.setFault(({ method, path, phase, outcome }) => {
          const target = page === 1 ? '/' + index + '/_search' : '/_search/scroll';
          if (injectedScrollId !== undefined || method !== 'POST' || path !== target
            || phase !== 'after' || outcome.status !== 200) return;
          const body = typeof outcome.body === 'string' ? JSON.parse(outcome.body) : structuredClone(outcome.body);
          injectedScrollId = body._scroll_id;
          body.hits.hits[0]._source.id = '__lossy_number__';
          return { status: 200, encoded: true, body: JSON.stringify(body).replace('"__lossy_number__"', number) };
        });
        const observed = [];
        await assert.rejects(async () => {
          for await (const item of new ElasticsearchSource().read(config(fixture, { read_page_size: 1 }), {
            streams: [configured(index, 'append')],
          })) observed.push(item);
        }, /number.*precision/iu);
        assert.equal(observed.filter((item) => item.type === 'RECORD').length, page - 1);
        assert.equal(observed.some((item) => item.type === 'STATE'), false);
        assert.ok(injectedScrollId);
        const clear = fixture.calls.find((call) => call.method === 'DELETE' && call.path === '/_search/scroll');
        assert.deepEqual(JSON.parse(clear.raw).scroll_id, [injectedScrollId]);
      });
    }
  });

  test(label + ' rejects invalid source UTF-8 and clears the latest scroll', options, async () => {
    for (const page of [1, 2]) {
      await withFixture(endpoint, async (fixture) => {
        const index = name();
        await seed(fixture, index);
        await fixture.request('PUT', index + '/_doc/second?refresh=true', { id: 2, value: 'second' });
        let injectedScrollId;
        fixture.setFault(({ method, path, phase, outcome }) => {
          const target = page === 1 ? '/' + index + '/_search' : '/_search/scroll';
          if (injectedScrollId !== undefined || method !== 'POST' || path !== target
            || phase !== 'after' || outcome.status !== 200) return;
          const body = typeof outcome.body === 'string' ? JSON.parse(outcome.body) : structuredClone(outcome.body);
          injectedScrollId = body._scroll_id;
          body.hits.hits[0]._source.value = '__invalid_utf8__';
          const [before, after] = JSON.stringify(body).split('__invalid_utf8__');
          return { status: 200, encoded: true, body: Buffer.concat([Buffer.from(before), Buffer.from([0xff]), Buffer.from(after)]) };
        });
        const observed = [];
        await assert.rejects(async () => {
          for await (const item of new ElasticsearchSource().read(config(fixture, { read_page_size: 1 }), {
            streams: [configured(index, 'append')],
          })) observed.push(item);
        }, /invalid UTF-8/iu);
        assert.equal(observed.filter((item) => item.type === 'RECORD').length, page - 1);
        assert.equal(observed.some((item) => item.type === 'STATE'), false);
        assert.ok(injectedScrollId);
        const clear = fixture.calls.find((call) => call.method === 'DELETE' && call.path === '/_search/scroll');
        assert.deepEqual(JSON.parse(clear.raw).scroll_id, [injectedScrollId]);
      });
    }
  });

  test(label + ' describes the original JSON forms accepted by mapped fields', options, async () => {
    await withFixture(endpoint, async (fixture) => {
      const index = name();
      await fixture.request('PUT', index, { settings: { number_of_replicas: 0 }, mappings: { properties: {
        text: { type: 'match_only_text' }, suggestion: { type: 'completion' },
        point: { type: 'geo_point' }, count: { type: 'long' }, flag: { type: 'boolean' },
        date: { type: 'date' }, tag: { type: 'keyword' },
      } } });
      const document = { text: 3, suggestion: { input: ['hello'] }, point: '52.5,13.4',
        count: '42', flag: 'true', date: 1700000000000, tag: true };
      await fixture.request('PUT', index + '/_doc/one?refresh=true', document);
      const source = new ElasticsearchSource();
      const catalog = await source.discover(config(fixture));
      const stream = catalog.streams.find((entry) => entry.name === index);
      const fields = stream.json_schema.properties;
      for (const [field, type] of [['text', 'number'], ['suggestion', 'object'], ['point', 'string'],
        ['count', 'string'], ['flag', 'string'], ['date', 'number'], ['tag', 'boolean']]) {
        assert.ok(fields[field].type.includes(type), field);
        assert.ok(fields[field].type.includes('null'), field);
      }
      const records = [];
      for await (const item of source.read(config(fixture), { streams: [{
        stream, sync_mode: 'full_refresh', destination_sync_mode: 'append',
      }] })) if (item.type === 'RECORD') records.push(item.record.data);
      assert.deepEqual(records, [document]);
    });
  });
}

test('Elasticsearch source continues through short scroll pages', async () => {
  await withFixture(undefined, async (fixture) => {
    const index = name();
    let page = 0;
    fixture.setFault(({ method, path, phase }) => {
      if (phase !== 'before' || method !== 'POST') return;
      if (path === '/' + index + '/_search' || path === '/_search/scroll') {
        page++;
        const hits = page <= 2 ? [{ _source: { id: page } }] : [];
        return { status: 200, body: { _scroll_id: 'page-' + page, timed_out: false, _shards: { failed: 0 }, hits: { hits } } };
      }
    });
    const output = [];
    for await (const message of new ElasticsearchSource().read(config(fixture, { read_page_size: 3 }), {
      streams: [configured(index)],
    })) output.push(message);
    assert.deepEqual(output.filter((message) => message.type === 'RECORD').map((message) => message.record.data.id), [1, 2]);
    assert.equal(output.at(-1).type, 'STATE');
    const clear = fixture.calls.find((call) => call.method === 'DELETE' && call.path === '/_search/scroll');
    assert.deepEqual(JSON.parse(clear.raw).scroll_id, ['page-3']);
  });
});

test('Elasticsearch source requires a scroll ID before yielding records', async () => {
  await withFixture(undefined, async (fixture) => {
    const index = name();
    fixture.setFault(({ method, path, phase }) => method === 'POST' && path === '/' + index + '/_search' && phase === 'before'
      ? { status: 200, body: { timed_out: false, _shards: { failed: 0 }, hits: { hits: [{ _source: { id: 1 } }] } } }
      : undefined);
    const output = [];
    await assert.rejects(async () => {
      for await (const message of new ElasticsearchSource().read(config(fixture), { streams: [configured(index)] })) output.push(message);
    }, /scroll ID/u);
    assert.deepEqual(output, []);
  });
});

test('Elasticsearch destination validates overwrite strategies', () => {
  assert.equal(parseElasticsearchConfiguration({ endpoint: 'https://example.com' }).overwriteStrategy, 'atomic_alias');
  assert.equal(parseElasticsearchConfiguration({ endpoint: 'https://example.com', overwrite_strategy: 'concrete_index' })
    .overwriteStrategy, 'concrete_index');
  assert.throws(() => parseElasticsearchConfiguration({ endpoint: 'https://example.com', overwrite_strategy: 'other' }),
    /overwrite_strategy/u);
  assert.throws(() => parseElasticsearchConfiguration({ endpoint: 'https://example.com', overwrite_strategy: null }),
    /overwrite_strategy/u);
  assert.equal(parseElasticsearchConfiguration({ endpoint: 'https://example.com' }).mappingStrategy, 'preserve_existing');
  assert.throws(() => parseElasticsearchConfiguration({ endpoint: 'https://example.com', mapping_strategy: 'other' }),
    /mapping_strategy/u);
  assert.throws(() => parseElasticsearchConfiguration({ endpoint: 'https://example.com', mapping_strategy: null }),
    /mapping_strategy/u);
});

test('Elasticsearch append-dedup validates primary keys before opening a connection', async () => {
  await withFixture(undefined, async (fixture) => {
    const index = name();
    for (const keys of [[], [[]], [['id'], ['id']]]) {
      await assert.rejects(write(fixture, [configured(index, 'append_dedup', keys)], messages([])), /primary key paths/u);
    }
    assert.equal(fixture.calls.length, 0);
    const stream = configured(index, 'append_dedup', []);
    stream.stream.source_defined_primary_key = [['id']];
    await write(fixture, [stream], messages([[index, { id: 1, value: 'source key' }]]));
    assert.deepEqual(await documents(fixture, index), [{ id: 1, value: 'source key' }]);
  });
});

test('Elasticsearch source validates read page size', async () => {
  const source = new ElasticsearchSource();
  for (const size of [0, -1, 1.5, 10001, '10', null]) {
    const result = await source.check({ endpoint: 'https://example.com', read_page_size: size });
    assert.equal(result.status, 'FAILED');
    assert.match(result.message, /read_page_size/u);
  }
});

test('Elasticsearch source preserves fields with unfamiliar mapping types', async () => {
  await withFixture(undefined, async (fixture) => {
    const index = name();
    await fixture.request('PUT', index, { mappings: { properties: {
      plugin: { type: 'future_plugin_type' }, prototype: { type: 'constructor' },
    } } });
    await fixture.request('PUT', index + '/_doc/one', { plugin: { nested: [1, 'two'] }, prototype: 'value' });
    const source = new ElasticsearchSource();
    const stream = (await source.discover(config(fixture))).streams.find((entry) => entry.name === index);
    assert.deepEqual(stream.json_schema.properties, { plugin: {}, prototype: {} });
    const records = [];
    for await (const item of source.read(config(fixture), { streams: [{
      stream, sync_mode: 'full_refresh', destination_sync_mode: 'append',
    }] })) if (item.type === 'RECORD') records.push(item.record.data);
    assert.deepEqual(records, [{ plugin: { nested: [1, 'two'] }, prototype: 'value' }]);
  });
});

test('Elasticsearch destination rejects redirected staging writes', async () => {
  await withFixture(undefined, async (fixture) => {
    const index = name();
    await seed(fixture, index);
    fixture.setFault(({ method, path, phase }) => method === 'POST' && path === '/_bulk' && phase === 'before'
      ? { status: 200, body: { items: [{ index: { status: 201, _index: 'unexpected' } }] } } : undefined);
    await assert.rejects(write(fixture, [configured(index)], messages([[index, { id: 1 }]])), /staging index/u);
    fixture.setFault(undefined);
    assert.deepEqual(await documents(fixture, index), [{ id: 0, value: 'old' }]);
  });
});

test('Elasticsearch destination rejects a pipeline inherited by a staging template', async () => {
  await withFixture(undefined, async (fixture) => {
    const index = name();
    await seed(fixture, index);
    fixture.setFault(({ method, path, phase, outcome }) => {
      if (method === 'GET' && path.startsWith('/airbyte_tmp_') && path.endsWith('/_settings') && phase === 'after') {
        const body = structuredClone(outcome.body);
        Object.values(body)[0].settings['index.final_pipeline'] = 'inherited';
        return { status: 200, body };
      }
    });
    await assert.rejects(write(fixture, [configured(index)], messages([[index, { id: 1 }]])), /ingest pipeline/u);
    fixture.setFault(undefined);
    assert.equal(fixture.calls.some((call) => call.method === 'POST' && call.path === '/_bulk'), false);
    assert.deepEqual(await documents(fixture, index), [{ id: 0, value: 'old' }]);
  });
});

test('Elasticsearch destination protects hidden and lifecycle-managed indices', async () => {
  await withFixture(undefined, async (fixture) => {
    for (const setting of [{ 'index.hidden': true }, { 'index.lifecycle.name': 'retention' }]) {
      const index = name();
      await fixture.request('PUT', index, { settings: setting });
      await assert.rejects(write(fixture, [configured(index)], messages([])), /hidden or managed/u);
      assert.equal(await exists(fixture, index), true);
    }
  });
});

test('Elasticsearch destination bounds bulk batches by record count', async () => {
  await withFixture(undefined, async (fixture) => {
    const index = name();
    async function* many() {
      for (let id = 0; id < 1001; id++) yield record(index, { id });
      yield state;
    }
    await write(fixture, [configured(index, 'append')], many());
    const batches = fixture.calls.filter((call) => call.method === 'POST' && call.path === '/_bulk');
    assert.deepEqual(batches.map((call) => call.raw.trimEnd().split('\n').length / 2), [1000, 1]);
  });
});

test('Elasticsearch destination reports connection status and preserves cancellation', async () => {
  const destination = new ElasticsearchDestination();
  await withFixture(undefined, async (fixture) => {
    assert.deepEqual(await destination.check(config(fixture)), { status: 'SUCCEEDED' });
    const invalid = await destination.check({ endpoint: 'not a URL' });
    assert.equal(invalid.status, 'FAILED');
    assert.match(invalid.message, /valid URL/u);
    fixture.setFault(({ method, path, phase }) => method === 'GET' && path === '/' && phase === 'before'
      ? { status: 503, body: { error: { reason: 'temporarily unavailable' } } } : undefined);
    const unavailable = await destination.check(config(fixture));
    assert.equal(unavailable.status, 'FAILED');
    assert.match(unavailable.message, /connection could not be established.*503/u);
    const controller = new AbortController();
    const reason = new Error('Check cancelled');
    controller.abort(reason);
    await assert.rejects(destination.check(config(fixture), controller.signal), (error) => error === reason);
  });
});

test('Elasticsearch destination rejects malformed bulk results and forwards non-record messages', async () => {
  await withFixture(undefined, async (fixture) => {
    const index = name();
    const log = { type: 'LOG', log: { level: 'INFO', message: 'source ready' } };
    const received = [];
    async function* input() { yield log; yield record(index, { id: 1 }); yield state; }
    for (const body of ['{', '{}', '{"items":[]}']) {
      fixture.setFault(({ method, path, phase }) => method === 'POST' && path === '/_bulk' && phase === 'before'
        ? { status: 200, body, encoded: true } : undefined);
      await assert.rejects(async () => {
        for await (const _state of new ElasticsearchDestination().write(config(fixture),
          { streams: [configured(index, 'append')] }, input(), (message) => received.push(message))) {}
      }, /invalid bulk response/u);
    }
    assert.deepEqual(received, [log, log, log]);
    fixture.setFault(undefined);
    await assert.rejects(write(fixture, [configured(index, 'append')], messages([['unconfigured', { id: 1 }]])),
      /unconfigured stream/u);
  });
});

test('Elasticsearch destination retries transient bulk responses and cancels retry delays', async () => {
  await withFixture(undefined, async (fixture) => {
    const index = name();
    let attempts = 0;
    fixture.setFault(({ method, path, phase }) => {
      if (method === 'POST' && path === '/_bulk' && phase === 'before' && ++attempts === 1) {
        return { status: 503, body: { error: { reason: 'busy' } } };
      }
    });
    assert.deepEqual(await write(fixture, [configured(index, 'append')], messages([[index, { id: 1 }]])), [state.state]);
    assert.equal(attempts, 2);
    assert.deepEqual(await documents(fixture, index), [{ id: 1 }]);

    const controller = new AbortController();
    const reason = new Error('Write cancelled');
    fixture.setFault(({ method, path, phase }) => {
      if (method === 'POST' && path === '/_bulk' && phase === 'before') {
        setTimeout(() => controller.abort(reason), 20);
        return { status: 429, body: { error: { reason: 'busy' } } };
      }
    });
    await assert.rejects(write(fixture, [configured(index, 'append')], messages([[index, { id: 2 }]]), {}, controller.signal),
      (error) => error === reason);
  });
});
