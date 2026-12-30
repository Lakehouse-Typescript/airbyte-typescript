import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import {
  CreateTableCommand, DeleteTableCommand, DynamoDBClient, PutItemCommand, waitUntilTableExists,
} from '@aws-sdk/client-dynamodb';
import { DynamoDBSource } from '../../dist/connectors/dynamodb.js';

const endpoint = process.env.AIRBYTE_TEST_DYNAMODB_ENDPOINT;

test('DynamoDB discovery merges sampled attributes and reads their precise values', {
  skip: !endpoint,
}, async () => {
  const table = 'ab_discover_' + randomUUID().replaceAll('-', '');
  const client = new DynamoDBClient({
    endpoint, region: 'us-east-1', credentials: { accessKeyId: 'local', secretAccessKey: 'local' },
  });
  const config = {
    endpoint, allow_insecure_http: new URL(endpoint).protocol === 'http:', region: 'us-east-1',
    credentials: { auth_type: 'User', access_key_id: 'local', secret_access_key: 'local' },
  };
  const source = new DynamoDBSource();
  let created = false;
  try {
    await client.send(new CreateTableCommand({
      TableName: table, BillingMode: 'PAY_PER_REQUEST',
      AttributeDefinitions: [{ AttributeName: 'id', AttributeType: 'S' }],
      KeySchema: [{ AttributeName: 'id', KeyType: 'HASH' }],
    }));
    created = true;
    await waitUntilTableExists({ client, maxWaitTime: 20, minDelay: 1, maxDelay: 2 }, { TableName: table });
    assert.equal((await source.check(config)).status, 'SUCCEEDED');
    const empty = (await source.discover(config)).streams.find((stream) => stream.name === table);
    assert.deepEqual(empty.json_schema.properties.id, { type: 'string' });
    assert.deepEqual(empty.source_defined_primary_key, [['id']]);

    await client.send(new PutItemCommand({ TableName: table, Item: {
      id: { S: 'a' }, count: { N: '9007199254740993' }, flag: { BOOL: true },
      binary: { B: Buffer.from([0, 255]) }, nullable: { NULL: true }, mixed: { S: 'text' },
      strings: { SS: ['a', 'b'] }, numbers: { NS: ['1', '1.25'] },
      binaries: { BS: [Buffer.from('hi')] }, list: { L: [{ S: 'x' }, { NULL: true }] },
      nested: { M: { first: { S: 'one' }, count: { N: '1' } } },
    } }));
    await client.send(new PutItemCommand({ TableName: table, Item: {
      id: { S: 'b' }, count: { N: '1.25' }, flag: { BOOL: false }, nullable: { S: 'value' },
      mixed: { N: '12345678901234567890123456789012345678' },
      list: { L: [] }, nested: { M: { second: { S: 'two' }, count: { N: '1.5' } } },
    } }));
    const stream = (await source.discover(config)).streams.find((entry) => entry.name === table);
    const properties = stream.json_schema.properties;
    assert.deepEqual(properties.count, { type: 'string', airbyte_type: 'number' });
    assert.deepEqual(properties.nullable, { type: 'string' });
    assert.equal(properties.mixed.type, 'string');
    assert.deepEqual(properties.binary, { type: 'string', contentEncoding: 'base64' });
    assert.deepEqual(properties.binaries.items, { type: 'string', contentEncoding: 'base64' });
    assert.deepEqual(properties.numbers.items, { type: 'string', airbyte_type: 'number' });
    assert.deepEqual(Object.keys(properties.nested.properties).sort(), ['count', 'first', 'second']);

    const records = [];
    for await (const message of source.read(config, { streams: [{
      stream, sync_mode: 'full_refresh', destination_sync_mode: 'append',
    }] })) {
      if (message.type === 'RECORD') records.push(message.record.data);
    }
    records.sort((left, right) => left.id.localeCompare(right.id));
    assert.equal(records[0].count, '9007199254740993');
    assert.equal(records[0].binary, 'AP8=');
    assert.equal(records[0].nullable, null);
    assert.deepEqual(records[0].strings.sort(), ['a', 'b']);
    assert.deepEqual(records[0].numbers.sort(), ['1', '1.25'].sort());
    assert.deepEqual(records[0].binaries, ['aGk=']);
    assert.deepEqual(records[1].nested, { first: null, second: 'two', count: '1.5' });
    assert.equal(records[1].mixed, '12345678901234567890123456789012345678');
    assert.equal((await source.check({})).status, 'FAILED');
    const controller = new AbortController();
    controller.abort(new Error('cancelled'));
    await assert.rejects(source.discover(config, controller.signal), /cancelled/);
  } finally {
    try {
      if (created) await client.send(new DeleteTableCommand({ TableName: table }));
    } finally { client.destroy(); }
  }
});
