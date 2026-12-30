import assert from 'node:assert/strict';
import test from 'node:test';
import { DynamoDBDestination } from '../../dist/connectors/dynamodb-destination.js';

const config = { access_key_id: 'key', secret_access_key: 'secret', dynamodb_region: 'us-east-1',
  dynamodb_table_name_prefix: 'prefix' };
const configured = { stream: { name: 'items', json_schema: { type: 'object', properties: {
  id: { type: 'string' }, value: { type: 'string' },
} } }, sync_mode: 'full_refresh', destination_sync_mode: 'overwrite' };
const catalog = { streams: [configured] };
const record = { type: 'RECORD', record: { stream: 'items', emitted_at: 1, data: { id: 'one', value: 'value' } } };
const missing = () => Object.assign(new Error('missing'), { name: 'ResourceNotFoundException' });
const description = { TableStatus: 'ACTIVE',
  KeySchema: [{ AttributeName: '_airbyte_ab_id', KeyType: 'HASH' }, { AttributeName: 'sync_time', KeyType: 'RANGE' }],
  AttributeDefinitions: [{ AttributeName: '_airbyte_ab_id', AttributeType: 'S' }, { AttributeName: 'sync_time', AttributeType: 'N' }],
};

function fixture(handle) {
  const calls = [];
  let destroyed = 0;
  const client = {
    async send(command, options) {
      const name = command.constructor.name;
      calls.push({ name, input: command.input, options });
      return handle(name, command.input, calls);
    },
    destroy() { destroyed++; },
  };
  return { destination: new DynamoDBDestination({ clientFactory: () => client }), calls, destroyed: () => destroyed };
}

async function write(destination, settings = config, selected = catalog, messages = [record]) {
  const states = [];
  for await (const state of destination.write(settings, selected, messages)) states.push(state);
  return states;
}

test('DynamoDB connection checks create, write and remove the temporary table', async () => {
  let exists = false;
  const { destination, calls, destroyed } = fixture((name, input) => {
    if (name === 'CreateTableCommand') {
      assert.match(input.TableName, /^prefix_airbyte_connection_test_[a-f0-9]{32}$/u);
      exists = true;
      return {};
    }
    if (name === 'DescribeTableCommand') {
      if (!exists) throw missing();
      return { Table: description };
    }
    if (name === 'PutItemCommand') {
      assert.ok(input.Item._airbyte_ab_id.S);
      assert.ok(input.Item.sync_time.N);
      return {};
    }
    if (name === 'DeleteTableCommand') { exists = false; return {}; }
    assert.fail(name);
  });
  assert.deepEqual(await destination.check(config), { status: 'SUCCEEDED' });
  assert.equal(exists, false);
  assert.equal(destroyed(), 1);
  assert.ok(calls.findIndex((call) => call.name === 'PutItemCommand') < calls.findIndex((call) => call.name === 'DeleteTableCommand'));
});

test('DynamoDB connection checks preserve the first error and close the client', async () => {
  const { destination, destroyed } = fixture((name) => {
    if (name === 'CreateTableCommand') return {};
    if (name === 'DescribeTableCommand') return { Table: description };
    if (name === 'PutItemCommand') throw new Error('write denied');
    if (name === 'DeleteTableCommand') throw new Error('cleanup denied');
    assert.fail(name);
  });
  const status = await destination.check(config);
  assert.equal(status.status, 'FAILED');
  assert.match(status.message, /write denied/u);
  assert.equal(destroyed(), 1);
  const bad = fixture(() => assert.fail('Invalid configuration must not create a client'));
  assert.equal((await bad.destination.check({})).status, 'FAILED');
  assert.equal(bad.destroyed(), 0);
  await assert.rejects(bad.destination.check(config, AbortSignal.abort(new Error('cancelled'))), /cancelled/u);
});

test('DynamoDB clear rejects incomplete and repeated scan pages before deleting', async () => {
  for (const [page, expected] of [
    [{ Items: [], Count: 1 }, /incomplete page/u],
    [{ Items: [{ _airbyte_ab_id: { S: 'one' } }] }, /invalid primary key/u],
    [{ Items: [], LastEvaluatedKey: { _airbyte_ab_id: { S: 'same' }, sync_time: { N: '1' } } }, /repeated a cursor/u],
  ]) {
    const { destination, calls, destroyed } = fixture((name) => {
      if (name === 'DescribeTableCommand') return { Table: description };
      if (name === 'ScanCommand') return page;
      assert.fail(name);
    });
    await assert.rejects(destination.clear(config, catalog), expected);
    assert.equal(calls.some((call) => call.name === 'BatchWriteItemCommand'), false);
    assert.equal(destroyed(), 1);
  }
});

test('DynamoDB retries unprocessed batches and stops after the retry limit', async (t) => {
  t.mock.method(Math, 'random', () => 0);
  const append = { streams: [{ ...configured, destination_sync_mode: 'append' }] };
  for (const exhaust of [false, true]) {
    let batches = 0;
    const { destination, destroyed } = fixture((name, input) => {
      if (name === 'DescribeTableCommand') return { Table: description };
      if (name === 'BatchWriteItemCommand') {
        batches++;
        return exhaust || batches < 2 ? { UnprocessedItems: input.RequestItems } : {};
      }
      assert.fail(name);
    });
    if (exhaust) await assert.rejects(write(destination, config, append), /unprocessed after/u);
    else assert.deepEqual(await write(destination, config, append), []);
    assert.ok(batches >= 2);
    assert.equal(destroyed(), 1);
  }
});

test('DynamoDB validates local indexes and conflicting stream targets before writing', async () => {
  const append = { streams: [{ ...configured, destination_sync_mode: 'append' }] };
  for (const [index, expected] of [
    [{ KeySchema: [{}], Projection: { ProjectionType: 'ALL' } }, /incomplete local index definition/u],
    [{ KeySchema: [{ AttributeName: '_airbyte_emitted_at' }] }, /incomplete local index projection/u],
  ]) {
    const { destination } = fixture((name) => {
      if (name === 'DescribeTableCommand') return { Table: { ...description, LocalSecondaryIndexes: [index] } };
      assert.fail(name);
    });
    await assert.rejects(write(destination, config, append), expected);
  }
  const { destination, calls } = fixture(() => assert.fail('Conflicting streams must not connect'));
  await assert.rejects(write(destination, config, { streams: [configured, configured] }), /duplicate stream descriptor/u);
  await assert.rejects(write(destination, config, { streams: [configured, {
    ...configured, stream: { ...configured.stream, name: 'items!' },
  }, { ...configured, stream: { ...configured.stream, name: 'items?' } }] }), /same output table/u);
  assert.deepEqual(calls, []);
});
