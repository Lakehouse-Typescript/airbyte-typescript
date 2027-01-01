import assert from 'node:assert/strict';
import test from 'node:test';
import { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import { STSClient } from '@aws-sdk/client-sts';
import { DynamoDBSource } from '../../dist/connectors/dynamodb.js';

const config = { region: 'us-east-1', credentials: {
  auth_type: 'User', access_key_id: 'key', secret_access_key: 'secret', session_token: 'token',
} };
const stream = { name: 'items', namespace: 'sales', json_schema: { type: 'object', properties: {
  id: { type: 'string' }, cursor: { type: 'string', airbyte_type: 'number' },
} } };
const catalog = { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append', cursor_field: ['cursor'] }] };
const checkpoint = (value) => ({ type: 'STREAM', stream: { stream_descriptor: { name: 'items', namespace: 'sales' }, stream_state: value } });
async function collect(source, selected = catalog, state, settings = config) {
  const messages = [];
  for await (const message of source.read(settings, selected, state === undefined ? undefined : [checkpoint(state)])) messages.push(message);
  return messages;
}
const commandName = (command) => command.constructor.name;

test('validates DynamoDB settings before contacting the service', async () => {
  const source = new DynamoDBSource();
  for (const [settings, expected] of [
    [{}, /region/u], [{ ...config, credentials: null }, /credentials/u],
    [{ ...config, credentials: { ...config.credentials, auth_type: 'Other' } }, /User or AssumeRole/u],
    [{ ...config, credentials: { ...config.credentials, auth_type: 'AssumeRole' } }, /role_arn/u],
    [{ ...config, credentials: { ...config.credentials, session_token: 2 } }, /session_token/u],
    [{ ...config, endpoint: 'invalid' }, /http or https/u], [{ ...config, endpoint: 'ftp://example.com' }, /http or https/u],
    [{ ...config, endpoint: 'https://a:b@example.com' }, /credentials/u],
    [{ ...config, endpoint: 'https://example.com?query' }, /query/u],
    [{ ...config, endpoint: 'https://example.com#fragment' }, /fragment/u],
    [{ ...config, endpoint: 'http://example.com' }, /HTTPS/u],
    [{ ...config, discover_sample_size: 0 }, /positive integer/u],
    [{ ...config, discover_sample_size: 100001 }, /at most 100000/u],
    [{ ...config, checkpoint_target_interval_seconds: 1.5 }, /positive integer/u],
    [{ ...config, ignore_missing_read_permissions_tables: 'yes' }, /boolean/u],
  ]) {
    const result = await source.check(settings);
    assert.equal(result.status, 'FAILED');
    assert.match(result.message, expected);
  }
  const controller = new AbortController();
  const reason = new Error('Cancelled');
  controller.abort(reason);
  await assert.rejects(source.check(config, controller.signal), (error) => error === reason);
  await assert.rejects(source.discover(config, controller.signal), (error) => error === reason);
});

test('paginates discovery and merges nested schemas and key types', async (t) => {
  const calls = [];
  t.mock.method(DynamoDBClient.prototype, 'send', async (command) => {
    const name = commandName(command);
    const input = command.input;
    calls.push([name, input]);
    if (name === 'ListTablesCommand') return input.ExclusiveStartTableName
      ? { TableNames: ['second'] } : { TableNames: ['first'], LastEvaluatedTableName: 'first' };
    if (name === 'DescribeTableCommand') return { Table: {
      KeySchema: [{ AttributeName: 'id', KeyType: 'HASH' }, { AttributeName: 'sort', KeyType: 'RANGE' }],
      AttributeDefinitions: [{ AttributeName: 'id', AttributeType: 'B' }, { AttributeName: 'sort', AttributeType: 'N' }],
    } };
    if (name === 'ScanCommand' && input.TableName === 'second') return { Items: [] };
    if (name === 'ScanCommand' && !input.ExclusiveStartKey) return {
      Items: [{ value: { NULL: true }, amount: { N: '2' }, list: { L: [] },
        nested: { M: { first: { S: 'one' } } }, binary: { B: Buffer.from([255]) },
        numbers: { NS: ['1', '1.25'] }, strings: { SS: ['a'] }, binaries: { BS: [Buffer.from('x')] } }],
      LastEvaluatedKey: { id: { B: Buffer.from('a') } },
    };
    if (name === 'ScanCommand') return { Items: [{ value: { BOOL: true }, amount: { N: '1.25' },
      list: { L: [{ S: 'one' }, { NULL: true }] }, nested: { M: { second: { N: '4' } } } }] };
    assert.fail(name);
  });
  const streams = (await new DynamoDBSource().discover({ ...config, discover_sample_size: 2 })).streams;
  assert.deepEqual(streams.map((entry) => entry.name), ['first', 'second']);
  const properties = streams[0].json_schema.properties;
  assert.deepEqual(properties.id, { type: 'string', contentEncoding: 'base64' });
  assert.deepEqual(properties.sort, { type: 'string', airbyte_type: 'integer' });
  assert.deepEqual(properties.amount, { type: 'string', airbyte_type: 'number' });
  assert.deepEqual(properties.value, { type: 'boolean' });
  assert.deepEqual(Object.keys(properties.nested.properties).sort(), ['first', 'second']);
  assert.deepEqual(properties.list.items, { type: 'string' });
  assert.deepEqual(properties.numbers.items, { type: 'string', airbyte_type: 'number' });
  assert.ok(calls.some(([name, input]) => name === 'ScanCommand' && input.ExclusiveStartKey));
});

test('rejects repeated discovery tokens and incomplete service responses', async (t) => {
  let mode = 'tables';
  t.mock.method(DynamoDBClient.prototype, 'send', async (command) => {
    if (commandName(command) === 'ListTablesCommand') return mode === 'tables'
      ? { TableNames: [], LastEvaluatedTableName: 'same' } : { TableNames: ['items'] };
    if (commandName(command) === 'DescribeTableCommand') return mode === 'describe' ? {} : { Table: {} };
    if (commandName(command) === 'ScanCommand') return { Items: [], LastEvaluatedKey: { id: { S: 'same' } } };
    assert.fail('Unexpected command');
  });
  const source = new DynamoDBSource();
  await assert.rejects(source.discover(config), /repeated LastEvaluatedTableName/u);
  mode = 'describe';
  await assert.rejects(source.discover(config), /was not found/u);
  mode = 'scan';
  await assert.rejects(source.discover(config), /repeated LastEvaluatedKey/u);
});

test('converts DynamoDB attributes using the discovered schema', async (t) => {
  const item = Object.fromEntries([
    ['id', { S: 'one' }], ['cursor', { N: '1.5' }], ['binary', { B: Buffer.from([0, 255]) }],
    ['strings', { SS: ['a', 'b'] }], ['numbers', { NS: ['1', '2.5'] }], ['binaries', { BS: [Buffer.from('x')] }],
    ['nested', { M: { present: { BOOL: true }, extra: { L: [{ S: 'x' }, { NULL: true }] } } }],
    ['__proto__', { S: 'safe' }],
  ]);
  t.mock.method(DynamoDBClient.prototype, 'send', async () => ({ Items: [item] }));
  const selected = { streams: [{ ...catalog.streams[0], sync_mode: 'full_refresh', stream: { ...stream,
    json_schema: { type: 'object', properties: { id: { type: 'string' }, missing: { type: 'string' },
      nested: { type: 'object', properties: { present: { type: 'boolean' }, absent: { type: 'string' } } } } },
  } }] };
  const data = (await collect(new DynamoDBSource(), selected))[0].record.data;
  assert.equal(data.binary, 'AP8=');
  assert.deepEqual(data.numbers, ['1', '2.5']);
  assert.deepEqual(data.binaries, ['eA==']);
  assert.deepEqual(data.nested, { present: true, absent: null, extra: ['x', null] });
  assert.equal(data.missing, null);
  assert.equal(Object.hasOwn(data, '__proto__'), true);
  assert.equal(data.__proto__, 'safe');
});

test('compares precise numeric cursors and resets state when the cursor changes', async (t) => {
  const requests = [];
  t.mock.method(DynamoDBClient.prototype, 'send', async (command) => {
    requests.push(command.input);
    return { Items: ['-1000', '-1.2', '-0', '0.001', '1.20', '1.21', '10', '1e5', '99999.999'].map((n) => ({ cursor: { N: n } })) };
  });
  const source = new DynamoDBSource();
  const messages = await collect(source, catalog, { cursor: '1', _ab_dynamodb_cursor_field: 'cursor', _ab_dynamodb_cursor_type: 'N' });
  assert.equal(messages.at(-1).state.stream.stream_state.cursor, '1e5');
  assert.deepEqual(requests[0].ExpressionAttributeValues, { ':ab_cursor': { N: '1' }, ':ab_cursor_type': { S: 'N' } });
  await collect(source, catalog, { old: 'before', _ab_dynamodb_cursor_field: 'old', _ab_dynamodb_cursor_type: 'S' });
  assert.equal(requests[1].FilterExpression, undefined);
});

test('rejects malformed cursor settings, values and scan checkpoints', async (t) => {
  let response = { Items: [] };
  t.mock.method(DynamoDBClient.prototype, 'send', async () => response);
  const source = new DynamoDBSource();
  for (const cursor_field of [[], ['nested', 'field'], ['missing']]) {
    const selected = { streams: [{ ...catalog.streams[0], cursor_field }] };
    await assert.rejects(collect(source, selected), /cursor field|cursor field|cursor/u);
  }
  for (const value of [true, {}, '', 'not-a-number', '1e999999999999999999999999']) {
    await assert.rejects(collect(source, catalog, { cursor: value, _ab_dynamodb_cursor_type: 'N', _ab_dynamodb_cursor_field: 'cursor' }), /cursor/u);
  }
  for (const key of [{ id: 'bad' }, { id: { N: 'bad' } }, { id: { BOOL: true } }]) {
    await assert.rejects(collect(source, catalog, { _ab_dynamodb_scan: {
      sync_mode: 'incremental', cursor_field: 'cursor', last_evaluated_key: key,
    } }), /cursor|table key/u);
  }
  response = { Items: [{ cursor: { N: 'invalid' } }] };
  await assert.rejects(collect(source), /invalid numeric cursor/u);
  response = { Items: [{ cursor: { S: '' } }] };
  await assert.rejects(collect(source), /empty strings/u);
  response = { Items: [{ cursor: { BOOL: true } }] };
  await assert.rejects(collect(source), /top-level S or N/u);
});

test('saves and resumes binary scan keys and rejects repeated pages', async (t) => {
  let clock = 0;
  t.mock.method(Date, 'now', () => (clock += 1100));
  let mode = 'first';
  const requests = [];
  t.mock.method(DynamoDBClient.prototype, 'send', async (command) => {
    requests.push(command.input);
    if (mode === 'first' && !command.input.ExclusiveStartKey) return {
      Items: [{ cursor: { N: '2' } }], LastEvaluatedKey: { id: { B: Buffer.from([0, 255]) } },
    };
    if (mode === 'repeat') return { Items: [], LastEvaluatedKey: { id: { S: 'same' } } };
    return { Items: [{ cursor: { N: '3' } }] };
  });
  const source = new DynamoDBSource();
  const settings = { ...config, checkpoint_target_interval_seconds: 1 };
  const first = await collect(source, catalog, undefined, settings);
  const progress = first.find((message) => message.type === 'STATE').state.stream.stream_state;
  assert.deepEqual(progress._ab_dynamodb_scan.last_evaluated_key, { id: { B: 'AP8=' } });
  mode = 'resume';
  const resumed = await collect(source, catalog, progress, settings);
  assert.deepEqual(requests.at(-1).ExclusiveStartKey.id.B, Buffer.from([0, 255]));
  assert.equal(resumed.at(-1).state.stream.stream_state.cursor, '3');
  mode = 'repeat';
  await assert.rejects(collect(source), /repeated LastEvaluatedKey/u);
});

test('assumes and caches role credentials', async (t) => {
  let calls = 0;
  t.mock.method(STSClient.prototype, 'send', async (command) => {
    calls++;
    assert.equal(commandName(command), 'AssumeRoleCommand');
    assert.equal(command.input.ExternalId, 'external');
    return { Credentials: { AccessKeyId: 'role-key', SecretAccessKey: 'role-secret', SessionToken: 'role-token',
      Expiration: new Date(Date.now() + 3600000) } };
  });
  t.mock.method(DynamoDBClient.prototype, 'send', async function () {
    const credentials = await this.config.credentials();
    assert.equal(credentials.accessKeyId, 'role-key');
    await this.config.credentials();
    return { TableNames: ['items'] };
  });
  const settings = { ...config, credentials: { ...config.credentials, auth_type: 'AssumeRole',
    role_arn: 'arn:aws:iam::123456789012:role/reader', external_id: 'external' } };
  assert.equal((await new DynamoDBSource().check(settings)).status, 'SUCCEEDED');
  assert.equal(calls, 1);
});

test('DynamoDB keeps both key columns and values that were null during sampling', async (t) => {
  let sampled = false;
  t.mock.method(DynamoDBClient.prototype, 'send', async command => {
    if (commandName(command) === 'ListTablesCommand') return { TableNames: ['items'] };
    if (commandName(command) === 'DescribeTableCommand') return { Table: { KeySchema: [
      { AttributeName: 'sort', KeyType: 'RANGE' }, { AttributeName: 'id', KeyType: 'HASH' },
    ] } };
    const value = sampled ? { S: 'later' } : { NULL: true };
    sampled = true;
    return { Items: [{ id: { S: 'a' }, sort: { S: 'b' }, value, nested: { M: { value } } }] };
  });
  const source = new DynamoDBSource();
  const [discovered] = (await source.discover(config)).streams;
  assert.deepEqual(discovered.source_defined_primary_key, [['id'], ['sort']]);
  assert.deepEqual(discovered.json_schema.properties.value, {});
  for (const schema of [{}, { type: 'null' }]) {
    discovered.json_schema.properties.value = schema;
    const [message] = await collect(source, { streams: [
      { stream: discovered, sync_mode: 'full_refresh', destination_sync_mode: 'append' },
    ] });
    assert.equal(message.record.data.value, 'later');
    assert.equal(message.record.data.nested.value, 'later');
  }
});
