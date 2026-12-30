import assert from 'node:assert/strict';
import test from 'node:test';
import {
  deleteOwnedIndex, publishAtomicAliases, updateAliases, validateOverwriteTarget, warn,
} from '../../dist/connectors/elasticsearch-publication.js';

const missing = { kind: 'missing' };
const alias = (...indices) => ({ kind: 'alias', indices });
const index = { kind: 'index', aliases: {} };
const stream = (name) => ({ index: name, writeIndex: name + '_stage', stagingToken: 'token',
  targetVersion: JSON.stringify(['missing', []]) });

test('validates alias options and concrete overwrite targets', () => {
  const backing = (name, options = {}) => ({ name, options });
  assert.doesNotThrow(() => validateOverwriteTarget('items', missing, 'atomic_alias'));
  assert.throws(() => validateOverwriteTarget('items', { kind: 'index', aliases: { other: {} } }, 'concrete_index'),
    /other aliases/);
  assert.throws(() => validateOverwriteTarget('items', alias(backing('old')), 'concrete_index'), /atomic_alias/);
  assert.throws(() => validateOverwriteTarget('items', alias(backing('a', { filter: { term: { x: 1 } } }),
    backing('b', { filter: { term: { x: 2 } } })), 'atomic_alias'), /different options/);
  assert.doesNotThrow(() => validateOverwriteTarget('items', alias(
    backing('a', { is_write_index: true, is_hidden: true }), backing('b', { is_hidden: true }),
  ), 'atomic_alias'));
});

test('reports partial or unverifiable alias publication after a lost response', async () => {
  const failure = new Error('response lost');
  for (const [verification, expected] of [
    ['partial', /partially applied/], ['unavailable', /could not be verified/], ['unchanged', /response lost/],
  ]) {
    let submitted = false;
    const connection = {
      async target(name) {
        if (!submitted) return missing;
        if (verification === 'unavailable') throw new Error('verification unavailable');
        if (verification === 'partial' && name === 'first') return alias({ name: 'first_stage', options: {} });
        return missing;
      },
      async requestJson() { submitted = true; throw failure; },
    };
    await assert.rejects(publishAtomicAliases(connection, [stream('first'), stream('second')]), expected);
  }
});

test('recognizes a completed alias publication and preserves cleanup failures as warnings', async () => {
  let submitted = false;
  const connection = {
    async target(name) {
      return submitted ? alias({ name: name + '_stage', options: {} }) : missing;
    },
    async requestJson() { submitted = true; throw new Error('response lost'); },
  };
  await publishAtomicAliases(connection, [stream('items')]);
  await assert.rejects(updateAliases({ requestJson: async () => ({ acknowledged: true, errors: true }) }, []),
    /did not confirm/);

  const warnings = [];
  const target = alias({ name: 'old', options: { is_write_index: true } });
  const targetVersion = JSON.stringify(['alias', [{ name: 'old',
    options: { is_write_index: true }, uuid: 'old-uuid' }]]);
  const cleanup = {
    async target(name) { return name === 'items' ? target : index; },
    async indexSettings() { return { uuid: 'old-uuid', lifecycleManaged: false, hidden: false,
      restricted: false, writeBlocked: false }; },
    async requestJson() { return { acknowledged: true }; },
    async ownsIndex() { return true; },
    async deleteIndexIfExists() { throw new Error('cleanup unavailable'); },
  };
  await publishAtomicAliases(cleanup, [{ ...stream('items'), targetVersion }], (message) => warnings.push(message));
  assert.match(warnings[0].log.message, /previous index cleanup for old/);
  await warn(() => { throw new Error('log unavailable'); }, 'warning');
  await deleteOwnedIndex({ target: async () => ({ kind: 'index', aliases: { other: {} } }) }, 'old', 'items');
});
