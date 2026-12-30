import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { setTimeout } from 'node:timers/promises';
import {
  CreateTableCommand, DeleteItemCommand, DeleteTableCommand, DynamoDBClient, PutItemCommand,
  waitUntilTableExists,
} from '@aws-sdk/client-dynamodb';
import { DynamoDBSource } from '../../dist/connectors/dynamodb.js';

for (const type of ['N', 'S']) {
  test('DynamoDB replays equal, missing and NULL ' + type + ' cursors and validates types', {
    skip: !process.env.AIRBYTE_TEST_DYNAMODB_ENDPOINT,
  }, async () => {
    const endpoint = process.env.AIRBYTE_TEST_DYNAMODB_ENDPOINT;
    const table = 'ab_cursor_' + randomUUID().replaceAll('-', '');
    const credentials = { accessKeyId: 'local', secretAccessKey: 'local' };
    const client = new DynamoDBClient({ endpoint, region: 'us-east-1', credentials });
    const config = { endpoint, allow_insecure_http: new URL(endpoint).protocol === 'http:', region: 'us-east-1', credentials: {
      auth_type: 'User', access_key_id: 'local', secret_access_key: 'local',
    } };
    const values = type === 'N'
      ? ['9007199254740992', '9007199254740993', '9007199254740994']
      : ['alpha', 'beta', 'gamma'];
    const catalog = { streams: [{
      stream: { name: table, json_schema: { type: 'object', properties: {
        id: { type: 'string' }, cursor: { type: type === 'N' ? 'number' : 'string' },
      } } },
      sync_mode: 'incremental', destination_sync_mode: 'append', cursor_field: ['cursor'],
    }] };
    async function put(id, cursor) {
      const Item = { id: { S: id } };
      if (cursor !== undefined) Item.cursor = cursor;
      await client.send(new PutItemCommand({ TableName: table, Item }));
    }
    async function read(state) {
      const records = [];
      let checkpoint;
      for await (const message of new DynamoDBSource().read(config, catalog, state ? [state] : undefined)) {
        if (message.type === 'RECORD') records.push(message.record.data.id);
        if (message.type === 'STATE') checkpoint = message.state;
      }
      return { records: records.sort(), checkpoint };
    }
    let created = false;
    try {
      await client.send(new CreateTableCommand({
        TableName: table, BillingMode: 'PAY_PER_REQUEST',
        AttributeDefinitions: [{ AttributeName: 'id', AttributeType: 'S' }],
        KeySchema: [{ AttributeName: 'id', KeyType: 'HASH' }],
      }));
      created = true;
      await waitUntilTableExists({ client, maxWaitTime: 20, minDelay: 1, maxDelay: 2 }, { TableName: table });
      await put('1', { [type]: values[0] });
      await put('2', { [type]: values[1] });
      const first = await read();
      assert.deepEqual(first.records, ['1', '2']);
      await put('3', { [type]: values[1] });
      await put('4', { [type]: values[2] });
      await put('5');
      await put('6', { NULL: true });
      const second = await read(first.checkpoint);
      assert.deepEqual(second.records, ['2', '3', '4', '5', '6']);
      assert.deepEqual((await read(second.checkpoint)).records, ['4', '5', '6']);
      await put('7', { BOOL: true });
      await assert.rejects(read(second.checkpoint), /top-level S or N/u);
      await put('7', { [type === 'N' ? 'S' : 'N']: type === 'N' ? 'other' : '1' });
      await assert.rejects(read(second.checkpoint), /one consistent S or N type/u);
      await client.send(new DeleteItemCommand({ TableName: table, Key: { id: { S: '7' } } }));
      assert.deepEqual((await read(second.checkpoint)).records, ['4', '5', '6']);
    } finally {
      try {
        if (created) await client.send(new DeleteTableCommand({ TableName: table }));
      } finally { client.destroy(); }
    }
  });
}

test('DynamoDB resumes a paginated scan with its highest cursor', {
  skip: !process.env.AIRBYTE_TEST_DYNAMODB_ENDPOINT,
}, async () => {
  const endpoint = process.env.AIRBYTE_TEST_DYNAMODB_ENDPOINT;
  const table = 'ab_scan_' + randomUUID().replaceAll('-', '');
  const client = new DynamoDBClient({
    endpoint, region: 'us-east-1', credentials: { accessKeyId: 'local', secretAccessKey: 'local' },
  });
  const config = { endpoint, allow_insecure_http: new URL(endpoint).protocol === 'http:', region: 'us-east-1', checkpoint_target_interval_seconds: 1, credentials: {
    auth_type: 'User', access_key_id: 'local', secret_access_key: 'local',
  } };
  const catalog = { streams: [{
    stream: { name: table, json_schema: { type: 'object', properties: {
      id: { type: 'string' }, cursor: { type: 'number' }, payload: { type: 'string' },
    } } },
    sync_mode: 'incremental', destination_sync_mode: 'append', cursor_field: ['cursor'],
  }] };
  let created = false;
  try {
    await client.send(new CreateTableCommand({
      TableName: table, BillingMode: 'PAY_PER_REQUEST',
      AttributeDefinitions: [{ AttributeName: 'id', AttributeType: 'S' }],
      KeySchema: [{ AttributeName: 'id', KeyType: 'HASH' }],
    }));
    created = true;
    await waitUntilTableExists({ client, maxWaitTime: 20, minDelay: 1, maxDelay: 2 }, { TableName: table });
    for (let id = 1; id <= 5; id++) {
      await client.send(new PutItemCommand({ TableName: table, Item: {
        id: { S: String(id) }, cursor: { N: String(id) }, payload: { S: 'x'.repeat(300000) },
      } }));
    }
    const records = [];
    let checkpoint;
    for await (const message of new DynamoDBSource().read(config, catalog)) {
      if (message.type === 'RECORD') {
        records.push(message.record.data.id);
        if (records.length === 1) await setTimeout(1100);
      }
      if (message.type === 'STATE') {
        checkpoint = message.state;
        break;
      }
    }
    assert.ok(checkpoint?.stream?.stream_state?._ab_dynamodb_scan);
    assert.ok(records.length > 0 && records.length < 5);
    let completed;
    for await (const message of new DynamoDBSource().read(config, catalog, [checkpoint])) {
      if (message.type === 'RECORD') records.push(message.record.data.id);
      if (message.type === 'STATE') completed = message.state;
    }
    assert.deepEqual(records.sort(), ['1', '2', '3', '4', '5']);
    assert.equal(completed.stream.stream_state.cursor, '5');
    assert.equal(completed.stream.stream_state._ab_dynamodb_scan, undefined);
    const next = [];
    for await (const message of new DynamoDBSource().read(config, catalog, [completed])) {
      if (message.type === 'RECORD') next.push(message.record.data.id);
    }
    assert.deepEqual(next, ['5']);
  } finally {
    try {
      if (created) await client.send(new DeleteTableCommand({ TableName: table }));
    } finally { client.destroy(); }
  }
});
