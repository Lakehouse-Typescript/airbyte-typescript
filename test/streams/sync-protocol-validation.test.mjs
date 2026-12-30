import assert from 'node:assert/strict';
import test from 'node:test';
import { configureCatalog, runLocalSync, validateConfiguredCatalog } from '../../dist/engine/sync.js';

const stream = { name: 'items', supported_sync_modes: ['full_refresh', 'incremental'],
  json_schema: { type: 'object', properties: { id: { type: 'integer' }, updated: { type: 'string' } } } };
const spec = () => ({ protocol_version: '0.19.0', connectionSpecification: { type: 'object' },
  supported_destination_sync_modes: ['append', 'append_dedup'] });
const check = () => ({ status: 'SUCCEEDED' });
const checkpoint = (offset) => ({ type: 'STATE', state: { type: 'STREAM',
  stream: { stream_descriptor: { name: 'items' }, stream_state: { offset } } } });
const source = (messages = []) => ({ spec, check, discover: () => ({ streams: [stream] }),
  async *read() { yield* messages; } });
const destination = (write) => ({ spec, check, write });
const options = (actor, target) => ({ source: actor, destination: target, sourceConfig: {}, destinationConfig: {} });
async function* acknowledge(_config, _catalog, messages) {
  for await (const message of messages) if (message.type === 'STATE') yield message.state;
}

test('rejects incomplete and incompatible catalog settings', () => {
  const incremental = { ...stream, supported_sync_modes: ['incremental'] };
  assert.throws(() => configureCatalog({ streams: [incremental] }, spec()), /default cursor field/u);
  assert.deepEqual(configureCatalog({ streams: [{ ...incremental, default_cursor_field: ['updated'] }] }, spec())
    .streams[0].cursor_field, ['updated']);
  const configured = { stream, sync_mode: 'incremental', destination_sync_mode: 'append', cursor_field: ['updated'] };
  const validate = (entry, discovered = stream) => validateConfiguredCatalog({ streams: [entry] }, [discovered], spec());
  for (const [change, error] of [
    [{ generation_id: -1 }, /generation_id/u], [{ sync_id: 1.5 }, /sync_id/u],
    [{ generation_id: 2, minimum_generation_id: 3 }, /cannot exceed/u],
    [{ cursor_field: [] }, /needs a cursor field/u], [{ cursor_field: ['missing'] }, /not declared/u],
    [{ stream: { ...stream, json_schema: { type: 'object', properties: { id: { type: 'integer' } } } } }, /not included/u],
    [{ destination_sync_mode: 'overwrite' }, /does not support/u],
    [{ destination_sync_mode: 'append_dedup' }, /needs a primary key/u],
    [{ destination_sync_mode: 'append_dedup', primary_key: [['missing']] }, /not declared/u],
  ]) assert.throws(() => validate({ ...configured, ...change }), error);
  const keyed = { ...stream, source_defined_primary_key: [['id']] };
  assert.doesNotThrow(() => validate({ ...configured, stream: keyed, destination_sync_mode: 'append_dedup' }, keyed));
});

test('rejects invalid attempts, socket counts and incomplete acknowledgements', async () => {
  const target = destination(acknowledge);
  for (const count of [0, 1025, 1.5]) {
    await assert.rejects(runLocalSync({ ...options(source(), target), socketCount: count }), /socketCount/u);
  }
  for (const attemptNumber of [0, -1, 1.5]) {
    await assert.rejects(runLocalSync({ ...options(source(), target), attemptNumber }), /attempt number/u);
  }
  const noAcknowledgement = destination(async function* (_config, _catalog, messages) {
    for await (const _ of messages) {}
  });
  await assert.rejects(runLocalSync(options(source([checkpoint(1)]), noAcknowledgement)), /acknowledged 0 of 1/u);
  await assert.rejects(runLocalSync(options(source(), destination(async function* () {}))), /before consuming/u);
  await assert.rejects(runLocalSync(options(source(), destination(async function* () { yield checkpoint(1).state; }))),
    /not emitted or returned states out of order/u);
});

test('rejects a source changing checkpoint types within a sync', async () => {
  const legacy = { type: 'STATE', state: { type: 'LEGACY', data: { offset: 2 } } };
  await assert.rejects(runLocalSync(options(source([checkpoint(1), legacy]), destination(acknowledge))),
    /Source changed state type during a sync/u);
});

test('reports state lock cleanup failures without replacing the sync result', async (t) => {
  const warnings = [];
  t.mock.method(process, 'emitWarning', (message) => { warnings.push(message); });
  const stateStore = { async load() {}, async save() {}, async acquireLock() {
    return async () => { throw Object.assign(new Error('release failed'), { code: 'EIO' }); };
  } };
  const events = [];
  const result = await runLocalSync({ ...options(source(), destination(acknowledge)), stateStore,
    onMessage: (event) => { events.push(event); } });
  assert.equal(result.status, 'SUCCEEDED');
  assert.match(events.find((event) => event.actor === 'runtime').message.log.message, /state lock \(EIO\)/u);
  assert.deepEqual(warnings, []);
  await runLocalSync({ ...options(source(), destination(acknowledge)), stateStore,
    onMessage: () => { throw new Error('listener failed'); } });
  assert.match(warnings[0], /state lock \(EIO\)/u);
});
