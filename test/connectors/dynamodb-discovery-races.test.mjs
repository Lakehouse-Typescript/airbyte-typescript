import assert from 'node:assert/strict';
import test from 'node:test';
import { DynamoDBClient, ResourceNotFoundException } from '@aws-sdk/client-dynamodb';
import { DynamoDBSource } from '../../dist/connectors/dynamodb.js';

const configuration = { region: 'us-east-1', credentials: {
  auth_type: 'User', access_key_id: 'local', secret_access_key: 'local',
} };

function missingTable() {
  return new ResourceNotFoundException({ message: 'Table was deleted', $metadata: { httpStatusCode: 400 } });
}

function description(name) {
  return { TableName: name, KeySchema: [{ AttributeName: 'id', KeyType: 'HASH' }],
    AttributeDefinitions: [{ AttributeName: 'id', AttributeType: 'S' }] };
}

test('continues discovery when a listed table disappears before describe or scan', async (t) => {
  const calls = [];
  t.mock.method(DynamoDBClient.prototype, 'send', async (command) => {
    const name = command.input.TableName;
    calls.push([command.constructor.name, name]);
    if (command.constructor.name === 'ListTablesCommand') return { TableNames: ['gone-describe', 'gone-scan', 'live'] };
    if (command.constructor.name === 'DescribeTableCommand') {
      if (name === 'gone-describe') throw missingTable();
      return { Table: description(name) };
    }
    if (command.constructor.name === 'ScanCommand') {
      if (name === 'gone-scan') throw missingTable();
      return { Items: [{ id: { S: 'one' } }] };
    }
    assert.fail('Unexpected command ' + command.constructor.name);
  });
  const catalog = await new DynamoDBSource().discover(configuration);
  assert.deepEqual(catalog.streams.map((stream) => stream.name), ['live']);
  assert.deepEqual(calls.map(([command, name]) => command + (name ? ':' + name : '')), [
    'ListTablesCommand', 'DescribeTableCommand:gone-describe', 'DescribeTableCommand:gone-scan',
    'ScanCommand:gone-scan', 'DescribeTableCommand:live', 'ScanCommand:live',
  ]);
});

test('surfaces discovery failures other than tables deleted during discovery', async (t) => {
  const denied = Object.assign(new Error('Access denied'), { name: 'AccessDeniedException' });
  t.mock.method(DynamoDBClient.prototype, 'send', async (command) => {
    if (command.constructor.name === 'ListTablesCommand') return { TableNames: ['private'] };
    if (command.constructor.name === 'DescribeTableCommand') return { Table: description('private') };
    throw denied;
  });
  const source = new DynamoDBSource();
  await assert.rejects(source.discover(configuration), (error) => error === denied);
  assert.deepEqual((await source.discover({ ...configuration, ignore_missing_read_permissions_tables: true })).streams, []);
});
