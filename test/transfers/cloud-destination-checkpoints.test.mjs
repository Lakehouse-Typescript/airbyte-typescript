import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtemp, readdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { CreateTableCommand, DeleteTableCommand, DescribeTableCommand, DynamoDBClient, ScanCommand } from '@aws-sdk/client-dynamodb';
import { DynamoDBDestination } from '../../dist/connectors/dynamodb-destination.js';
import { GoogleSheetsDestination } from '../../dist/connectors/google-sheets-destination.js';

const stream = (name, mode) => ({
  stream: { name, json_schema: { type: 'object', properties: {
    id: { type: 'string' }, region: { type: 'string' }, value: { type: 'string' },
  } }, source_defined_primary_key: [['id'], ['region']] },
  sync_mode: mode === 'append_dedup' ? 'incremental' : 'full_refresh', destination_sync_mode: mode,
});
const record = (name, id, region, value) => ({
  type: 'RECORD', record: { stream: name, emitted_at: 1, data: { id, region, value } },
});
const state = (name, offset) => ({ type: 'STATE', state: {
  type: 'STREAM', stream: { stream_descriptor: { name }, stream_state: { offset } },
} });

function sheets(initial = {}, failure) {
  const rows = new Map(Object.entries(initial).map(([name, values], index) => [name, {
    id: index, values: structuredClone(values), grid: { rowCount: Math.max(2, values.length + 1), columnCount: 26 },
  }]));
  const requests = [];
  let failed = false;
  const afterWrite = (operation) => {
    if (failed || failure?.operation !== operation) return Response.json({});
    failed = true;
    if (failure.status) return Response.json({ error: { message: 'unavailable' } }, { status: 503 });
    throw new Error('connection lost after write');
  };
  const fetcher = async (input, options) => {
    const url = new URL(input);
    const path = decodeURIComponent(url.pathname);
    const body = options.body === undefined ? undefined : JSON.parse(options.body);
    requests.push({ path, body, url: url.href });
    if (path.endsWith('/spreadsheets/abcdefghijk')) {
      return Response.json({ sheets: [...rows].map(([title, sheet]) => ({ properties: {
        sheetId: sheet.id, title, sheetType: sheet.sheetType ?? 'GRID', gridProperties: sheet.grid,
      } })) });
    }
    if (path.endsWith('/values:batchGet')) {
      const valueRanges = url.searchParams.getAll('ranges').map((range) => {
        const header = range.match(/'([^']+)'!1:1/u);
        if (header) {
          const values = rows.get(header[1]).values;
          return { values: values.length === 0 ? [] : [values[0]] };
        }
        const whole = range.match(/^'([^']+)'$/u);
        if (whole) return { values: rows.get(whole[1]).values };
        const tail = range.match(/'([^']+)'!([A-Z]+):([A-Z]+)$/u);
        if (tail) {
          const column = [...tail[2]].reduce((total, letter) => total * 26 + letter.charCodeAt(0) - 64, 0) - 1;
          return { values: rows.get(tail[1]).values.map((row) => row.slice(column)) };
        }
        const [, name, letters] = range.match(/'([^']+)'!([A-Z]+)2:/);
        const column = [...letters].reduce((total, letter) => total * 26 + letter.charCodeAt(0) - 64, 0) - 1;
        const values = rows.get(name).values.slice(1).map((row) => row[column] === undefined || row[column] === '' ? [] : [row[column]]);
        while (values.at(-1)?.length === 0) values.pop();
        return { values };
      });
      return Response.json({ valueRanges });
    }
    if (path.endsWith('/values:batchUpdate')) {
      for (const update of body.data) {
        const [, name, letters, number] = update.range.match(/'([^']+)'!([A-Z]+)(\d+):[A-Z]+\d+/u);
        const column = [...letters].reduce((total, letter) => total * 26 + letter.charCodeAt(0) - 64, 0) - 1;
        const row = rows.get(name).values[Number(number) - 1];
        row.splice(column, update.values[0].length, ...update.values[0]);
      }
      return afterWrite('update');
    }
    if (path.endsWith(':batchUpdate')) {
      const working = structuredClone(rows);
      const byId = (id) => [...working].find(([, sheet]) => sheet.id === id);
      const operation = body.requests.some((request) => request.copyPaste) ? 'publish'
        : body.requests.some((request) => request.addSheet) ? 'stage-create'
          : body.requests.some((request) => request.deleteRange) ? 'delete' : 'cleanup';
      if (failure?.operation === `${operation}-before` && !failed) {
        failed = true;
        throw new Error('request failed before applying');
      }
      for (const request of body.requests) {
        if (request.addSheet) {
          const { title, gridProperties } = request.addSheet.properties;
          const sheetId = request.addSheet.properties.sheetId
            ?? Math.max(-1, ...[...working.values()].map((sheet) => sheet.id)) + 1;
          assert.equal(byId(sheetId), undefined);
          assert.equal(working.has(title), false);
          working.set(title, { id: sheetId, values: [], grid: gridProperties });
          continue;
        }
        if (request.updateSheetProperties) {
          const { sheetId, gridProperties } = request.updateSheetProperties.properties;
          byId(sheetId)[1].grid = gridProperties;
          continue;
        }
        if (request.updateCells) {
          assert.equal(request.updateCells.fields, 'userEnteredValue');
          byId(request.updateCells.range.sheetId)[1].values = [];
          continue;
        }
        if (request.copyPaste) {
          const source = byId(request.copyPaste.source.sheetId)[1];
          const target = byId(request.copyPaste.destination.sheetId)[1];
          assert.equal(request.copyPaste.pasteType, 'PASTE_VALUES');
          target.values = structuredClone(source.values);
          continue;
        }
        if (request.deleteSheet) {
          working.delete(byId(request.deleteSheet.sheetId)[0]);
          continue;
        }
        const range = request.deleteRange?.range;
        assert.ok(range);
        assert.equal(request.deleteRange.shiftDimension, 'ROWS');
        const sheet = byId(range.sheetId)[1];
        sheet.values.splice(range.startRowIndex, range.endRowIndex - range.startRowIndex);
      }
      rows.clear();
      for (const [title, sheet] of working) rows.set(title, sheet);
      return afterWrite(operation);
    }
    const [, name] = path.match(/\/values\/'([^']+)'(?:!|:clear)/);
    const sheet = rows.get(name);
    if (path.endsWith(':clear')) sheet.values = path.includes('!A2:') ? sheet.values.slice(0, 1) : [];
    else if (path.endsWith(':append')) {
      sheet.values.push(...body.values);
      sheet.grid.rowCount = Math.max(sheet.grid.rowCount, sheet.values.length + 1);
      return afterWrite('append');
    }
    else {
      const [, letters] = path.match(/!([A-Z]+)1/u);
      const column = [...letters].reduce((total, letter) => total * 26 + letter.charCodeAt(0) - 64, 0) - 1;
      sheet.values[0] ??= [];
      sheet.values[0].splice(column, body.values[0].length, ...body.values[0]);
    }
    return Response.json({});
  };
  const destination = new GoogleSheetsDestination({ fetcher });
  destination.getAuthClient = async () => ({ getRequestHeaders: async () => new Headers() });
  destination.acquireBudget = async () => {};
  return { destination, rows, requests, config: { spreadsheet_id: 'abcdefghijk' } };
}

function dynamo({ beforeSend } = {}) {
  const tables = new Map();
  const client = {
    async send(command) {
      const input = command.input;
      await beforeSend?.(command);
      if (command.constructor.name === 'DescribeTableCommand') {
        const table = tables.get(input.TableName);
        if (table === undefined) throw Object.assign(new Error('missing'), { name: 'ResourceNotFoundException' });
        return { Table: table.description };
      }
      if (command.constructor.name === 'CreateTableCommand') {
        tables.set(input.TableName, { description: { ...input, TableStatus: 'ACTIVE' }, items: [] });
        return {};
      }
      if (command.constructor.name === 'DeleteTableCommand') {
        tables.delete(input.TableName);
        return {};
      }
      if (command.constructor.name === 'ScanCommand') {
        assert.equal(input.ConsistentRead, true);
        const items = tables.get(input.TableName).items;
        const key = (item) => ({ _airbyte_ab_id: item._airbyte_ab_id, sync_time: item.sync_time });
        const start = input.ExclusiveStartKey === undefined ? 0
          : items.findIndex((item) => JSON.stringify(key(item)) === JSON.stringify(input.ExclusiveStartKey)) + 1;
        const page = items.slice(start, start + 20);
        return { Items: page.map(key), ...(start + page.length < items.length ? { LastEvaluatedKey: key(page.at(-1)) } : {}) };
      }
      if (command.constructor.name === 'BatchWriteItemCommand') {
        for (const [name, writes] of Object.entries(input.RequestItems)) {
          const items = tables.get(name).items;
          assert.ok(writes.length <= 25);
          for (const write of writes) {
            if (write.PutRequest) items.push(write.PutRequest.Item);
            else {
              const key = write.DeleteRequest.Key;
              const index = items.findIndex((item) => item._airbyte_ab_id.S === key._airbyte_ab_id.S
                && item.sync_time.N === key.sync_time.N);
              if (index >= 0) items.splice(index, 1);
            }
          }
        }
        return {};
      }
      assert.fail(`Unexpected command ${command.constructor.name}`);
    },
    destroy() {},
  };
  return { destination: new DynamoDBDestination({ clientFactory: () => client }), tables,
    config: { access_key_id: 'local', secret_access_key: 'local', dynamodb_region: 'us-east-1', dynamodb_table_name_prefix: 'prefix' } };
}

for (const [name, create] of [['Google Sheets', () => sheets({ items: [], other: [] })], ['DynamoDB', dynamo]]) {
  test(`${name} defers all mixed overwrite checkpoints until the source finishes`, async () => {
    for (const failure of [false, true]) {
      const { destination, config } = create();
      let finished = false;
      const messages = async function* () {
        yield record('items', 'a', 'x', 'one');
        yield state('items', 1);
        yield record('other', 'b', 'y', 'two');
        yield state('other', 2);
        if (failure) throw new Error('source failed');
        finished = true;
      };
      const received = [];
      const callbacks = [];
      const consume = async () => {
        for await (const checkpoint of destination.write(config, { streams: [stream('items', 'overwrite'), stream('other', 'append')] },
          messages(), (message) => callbacks.push(message.type))) {
          assert.equal(finished, true);
          received.push(checkpoint);
        }
      };
      if (failure) await assert.rejects(consume(), /source failed|could not complete/u);
      else await consume();
      assert.deepEqual(received.map((checkpoint) => checkpoint.stream.stream_state.offset), failure ? [] : [1, 2]);
      assert.deepEqual(callbacks, []);
    }
  });

  test(`${name} still acknowledges append checkpoints as they arrive`, async () => {
    const { destination, config } = create();
    let acknowledged = false;
    const messages = async function* () {
      yield record('items', 'a', 'x', 'one');
      yield state('items', 1);
      assert.equal(acknowledged, true);
    };
    for await (const checkpoint of destination.write(config, { streams: [stream('items', 'append')] }, messages())) {
      assert.equal(checkpoint.stream.stream_state.offset, 1);
      acknowledged = true;
    }
    assert.equal(acknowledged, true);
  });
}

test('DynamoDB stages overwrites until the source finishes and cleans spilled records', async () => {
  const root = await mkdtemp(join(tmpdir(), 'airbyte-dynamodb-staging-test-'));
  const variables = ['TMPDIR', 'TMP', 'TEMP'];
  const previous = Object.fromEntries(variables.map((name) => [name, process.env[name]]));
  for (const name of variables) process.env[name] = root;
  const { destination, config, tables } = dynamo();
  const catalog = { streams: [stream('items', 'overwrite'), stream('other', 'overwrite')] };
  const consume = async (messages) => {
    const checkpoints = [];
    for await (const checkpoint of destination.write(config, catalog, messages)) checkpoints.push(checkpoint);
    return checkpoints;
  };
  try {
    await consume([record('items', 'old', 'x', 'original a'), record('other', 'old', 'y', 'original b')]);
    const original = structuredClone([...tables]);
    const failing = async function* () {
      for (let index = 0; index < 300; index += 1) yield record('items', String(index), 'x', 'new');
      yield state('items', 1);
      assert.deepEqual([...tables], original);
      assert.ok((await readdir(root)).some((name) => name.startsWith('airbyte-values-')));
      throw new Error('source failed');
    };
    await assert.rejects(consume(failing()), /could not complete/u);
    assert.deepEqual([...tables], original);
    assert.deepEqual(await readdir(root), []);

    for (const name of variables) process.env[name] = join(root, 'missing');
    await assert.rejects(consume(Array.from({ length: 300 }, (_, index) => record('items', String(index), 'x', 'new'))),
      /could not complete/u);
    assert.deepEqual([...tables], original);
    for (const name of variables) process.env[name] = root;

    let finished = false;
    const successful = async function* () {
      for (let index = 0; index < 300; index += 1) yield record('items', String(index), 'x', 'new');
      yield state('items', 1);
      yield record('other', 'new', 'y', 'new b');
      assert.deepEqual([...tables], original);
      finished = true;
    };
    const checkpoints = await consume(successful());
    assert.equal(finished, true);
    assert.equal(checkpoints.length, 1);
    assert.equal(tables.get('prefix_items').items.length, 300);
    assert.equal(tables.get('prefix_other').items[0]._airbyte_data.M.value.S, 'new b');
    assert.deepEqual(await readdir(root), []);

    await consume([]);
    assert.deepEqual(tables.get('prefix_items').items, []);
    assert.deepEqual(tables.get('prefix_other').items, []);
  } finally {
    for (const name of variables) {
      if (previous[name] === undefined) delete process.env[name];
      else process.env[name] = previous[name];
    }
    await rm(root, { recursive: true, force: true });
  }
});

test('DynamoDB preserves table metadata on overwrite and clear', async () => {
  const commands = [];
  const { destination, config, tables } = dynamo({ beforeSend: (command) => commands.push(command.constructor.name) });
  const catalog = { streams: [stream('items', 'overwrite')] };
  const write = async (configuration, messages) => {
    for await (const _checkpoint of destination.write(configuration, catalog, messages)) {}
  };
  await write(config, Array.from({ length: 300 }, (_, index) => record('items', String(index), 'x', 'old')));
  const table = tables.get('prefix_items');
  table.description.GlobalSecondaryIndexes = [{ IndexName: 'by_time' }];
  table.description.StreamSpecification = { StreamEnabled: true, StreamViewType: 'NEW_IMAGE' };
  const metadata = structuredClone(table.description);
  commands.length = 0;
  await write(config, [record('items', 'new', 'x', 'new')]);
  assert.equal(tables.get('prefix_items'), table);
  assert.deepEqual(table.description, metadata);
  assert.equal(table.items.length, 1);
  assert.equal(table.items[0]._airbyte_data.M.value.S, 'new');
  assert.ok(commands.filter((name) => name === 'ScanCommand').length > 1);
  assert.equal(commands.includes('DeleteTableCommand'), false);

  await destination.clear(config, catalog);
  assert.equal(tables.get('prefix_items'), table);
  assert.deepEqual(table.items, []);
  assert.deepEqual(table.description, metadata);

  await write({ ...config, overwrite_strategy: 'replace_table' }, [record('items', 'replacement', 'x', 'new')]);
  assert.notEqual(tables.get('prefix_items'), table);
  assert.equal(commands.includes('DeleteTableCommand'), true);
  await destination.clear({ ...config, overwrite_strategy: 'replace_table' }, catalog);
  assert.equal(tables.has('prefix_items'), false);
  await assert.rejects(write({ ...config, overwrite_strategy: 'invalid' }, []), /overwrite_strategy/u);
});

test('DynamoDB leaves every table intact when a scan or schema check fails', async () => {
  let failScan = false;
  const { destination, config, tables } = dynamo({ beforeSend: (command) => {
    if (failScan && command.constructor.name === 'ScanCommand' && command.input.TableName === 'prefix_other') {
      throw new Error('scan denied');
    }
  } });
  const catalog = { streams: [stream('items', 'overwrite'), stream('other', 'overwrite')] };
  const write = async (messages) => {
    const checkpoints = [];
    for await (const checkpoint of destination.write(config, catalog, messages)) checkpoints.push(checkpoint);
    return checkpoints;
  };
  await write([record('items', 'a', 'x', 'old a'), record('other', 'b', 'y', 'old b')]);
  const original = structuredClone([...tables]);
  failScan = true;
  await assert.rejects(write([record('items', 'new', 'x', 'new'), state('items', 1)]), /could not complete/u);
  assert.deepEqual([...tables], original);
  failScan = false;
  tables.get('prefix_other').description.KeySchema = [];
  await assert.rejects(write([]), /must use a string/u);
  assert.deepEqual(tables.get('prefix_items').items, original[0][1].items);
  await assert.rejects(destination.clear(config, catalog), /must use a string/u);
  assert.deepEqual(tables.get('prefix_items').items, original[0][1].items);
  const other = tables.get('prefix_other').description;
  other.KeySchema = structuredClone(original[1][1].description.KeySchema);
  other.AttributeDefinitions.push({ AttributeName: '_airbyte_emitted_at', AttributeType: 'S' });
  await assert.rejects(write([]), /indexes _airbyte_emitted_at with an incompatible type/u);
  assert.deepEqual(tables.get('prefix_items').items, original[0][1].items);
});

test('DynamoDB validates number, name and nesting limits before overwrite publication', async () => {
  const commands = [];
  const { destination, config, tables } = dynamo({ beforeSend: (command) => commands.push(command.constructor.name) });
  const catalog = { streams: [stream('items', 'overwrite')] };
  const write = async (configuration, messages) => {
    const checkpoints = [];
    for await (const checkpoint of destination.write(configuration, catalog, messages)) checkpoints.push(checkpoint);
    return checkpoints;
  };
  const nested = (depth, leaf, wrap) => {
    let value = leaf;
    for (let index = 0; index < depth; index += 1) value = wrap(value);
    return value;
  };
  const invalid = [1e126, -1e-131, Infinity, NaN, { '': 'empty name' }, { ['é'.repeat(32768)]: 'long name' },
    nested(31, 'leaf', (value) => [value]), nested(31, 'leaf', (value) => ({ child: value })),
    nested(30, [], (value) => [value])];
  await write(config, [record('items', 'old', 'x', 'original')]);
  const original = structuredClone([...tables]);
  for (const strategy of ['preserve_table', 'replace_table']) {
    for (const value of invalid) {
      commands.length = 0;
      await assert.rejects(write({ ...config, overwrite_strategy: strategy }, [
        record('items', 'valid', 'x', 'staged'), state('items', 1), record('items', 'bad', 'x', value),
      ]), /DynamoDB (numbers|attribute names|records)/u);
      assert.deepEqual([...tables], original);
      assert.deepEqual(commands, []);
    }
    const invalidTimestamp = record('items', 'bad', 'x', 'timestamp');
    invalidTimestamp.record.emitted_at = 1e126;
    await assert.rejects(write({ ...config, overwrite_strategy: strategy }, [invalidTimestamp]), /DynamoDB numbers/u);
    assert.deepEqual([...tables], original);
  }
  const valid = [0, 1e-130, -1e125, nested(30, 'leaf', (value) => [value]),
    nested(30, 'leaf', (value) => ({ child: value })), nested(29, [], (value) => [value])];
  await write(config, valid.map((value, index) => record('items', String(index), 'x', value)));
  assert.equal(tables.get('prefix_items').items.length, valid.length);
});

test('DynamoDB measures stored item and local index sizes before replacing data', async () => {
  const { destination, config, tables } = dynamo();
  const catalog = { streams: [stream('items', 'overwrite')] };
  const write = async (value) => {
    for await (const _checkpoint of destination.write(config, catalog, [record('items', 'a', 'x', value)])) {}
  };
  await write('original');
  await write('\n'.repeat(300_000));
  const table = tables.get('prefix_items');
  assert.equal(table.items[0]._airbyte_data.M.value.S.length, 300_000);
  const original = structuredClone(table.items);
  await assert.rejects(write('x'.repeat(410_000)), /400 KiB item size/u);
  assert.deepEqual(table.items, original);

  const index = { KeySchema: [{ AttributeName: '_airbyte_ab_id', KeyType: 'HASH' },
    { AttributeName: '_airbyte_emitted_at', KeyType: 'RANGE' }], Projection: { ProjectionType: 'ALL' } };
  table.description.LocalSecondaryIndexes = [index];
  await assert.rejects(write('x'.repeat(250_000)), /local index entries/u);
  assert.deepEqual(table.items, original);
  index.Projection = { ProjectionType: 'INCLUDE', NonKeyAttributes: ['_airbyte_data'] };
  await assert.rejects(write('x'.repeat(250_000)), /local index entries/u);
  assert.deepEqual(table.items, original);
  index.Projection = { ProjectionType: 'KEYS_ONLY' };
  await write('x'.repeat(250_000));
  assert.equal(table.items[0]._airbyte_data.M.value.S.length, 250_000);
  index.Projection = { ProjectionType: 'ALL' };
  await assert.rejects(async () => {
    for await (const _checkpoint of destination.write(config, { streams: [stream('items', 'append')] },
      [record('items', 'b', 'x', 'x'.repeat(250_000))])) {}
  }, /local index entries/u);
  assert.equal(table.items.length, 1);
});

test('Google Sheets publishes overwrite worksheets together and keeps their IDs', async () => {
  const initial = { items: [['id', 'region', 'value'], ['old', 'x', 'old a']],
    other: [['id', 'region', 'value'], ['old', 'y', 'old b']] };
  const { destination, config, rows, requests } = sheets(initial);
  let finished = false;
  const messages = async function* () {
    yield record('items', 'a', 'x', 'new a');
    yield state('items', 1);
    yield record('other', 'b', 'y', 'new b');
    assert.deepEqual(rows.get('items').values, initial.items);
    assert.deepEqual(rows.get('other').values, initial.other);
    finished = true;
  };
  const received = [];
  for await (const checkpoint of destination.write(config, { streams: [stream('items', 'overwrite'), stream('other', 'overwrite')] }, messages())) {
    assert.equal(finished, true);
    received.push(checkpoint.stream.stream_state.offset);
  }
  assert.deepEqual(received, [1]);
  assert.deepEqual([...rows.keys()].sort(), ['items', 'other']);
  assert.equal(rows.get('items').id, 0);
  assert.equal(rows.get('other').id, 1);
  assert.deepEqual(rows.get('items').values, [['id', 'region', 'value'], ['a', 'x', 'new a']]);
  assert.deepEqual(rows.get('other').values, [['id', 'region', 'value'], ['b', 'y', 'new b']]);
  const publications = requests.filter(({ body }) => body?.requests?.some((request) => request.copyPaste));
  assert.equal(publications.length, 1);
  assert.equal(publications[0].body.requests.filter((request) => request.copyPaste).length, 2);
});

test('Google Sheets retains old targets on source and staging failures', async () => {
  const initial = { items: [['id', 'region', 'value'], ['old', 'x', 'original']] };
  for (const failure of ['source', 'stage-create', 'stage-create-before', 'publish-before', 'abort']) {
    const { destination, config, rows } = sheets(initial, { operation: failure });
    const controller = new AbortController();
    const messages = async function* () {
      yield record('items', 'a', 'x', 'new');
      yield state('items', 1);
      if (failure === 'source') throw new Error('source failed');
      if (failure === 'abort') controller.abort(new Error('aborted'));
    };
    const received = [];
    await assert.rejects(async () => {
      for await (const checkpoint of destination.write(config, { streams: [stream('items', 'overwrite')] },
        messages(), undefined, controller.signal)) received.push(checkpoint);
    });
    assert.deepEqual(received, []);
    assert.deepEqual([...rows.keys()], ['items']);
    assert.deepEqual(rows.get('items').values, initial.items, failure);
  }
});

test('Google Sheets reports failed stage cleanup while preserving the source error', async () => {
  const initial = { items: [['id', 'region', 'value'], ['old', 'x', 'original']] };
  const { destination, config, rows } = sheets(initial, { operation: 'cleanup-before' });
  const logs = [];
  const messages = async function* () {
    yield record('items', 'a', 'x', 'new');
    throw new Error('source failed');
  };
  await assert.rejects(async () => {
    for await (const _checkpoint of destination.write(config, { streams: [stream('items', 'overwrite')] },
      messages(), (message) => logs.push(message))) {}
  }, (error) => error.cause?.message === 'source failed');
  assert.deepEqual(rows.get('items').values, initial.items);
  assert.ok(logs.some((message) => message.type === 'LOG' && message.log.level === 'WARN'
    && /Could not clean up temporary Google Sheets worksheets/u.test(message.log.message)));
});

test('Google Sheets creates new overwrite targets only during publication', async () => {
  const { destination, config, rows, requests } = sheets({ Existing: [['untouched']] });
  const catalog = { streams: [stream('items', 'overwrite'), stream('other', 'overwrite')] };
  const consume = async (messages) => {
    const checkpoints = [];
    for await (const checkpoint of destination.write(config, catalog, messages)) checkpoints.push(checkpoint);
    return checkpoints;
  };
  const failing = async function* () {
    yield record('items', 'a', 'x', 'new');
    assert.equal(rows.has('items'), false);
    assert.equal(rows.has('other'), false);
    throw new Error('source failed');
  };
  await assert.rejects(consume(failing()), /could not complete/u);
  assert.deepEqual([...rows.keys()], ['Existing']);

  const successful = async function* () {
    yield record('items', 'a', 'x', 'new');
    yield state('items', 1);
    assert.equal(rows.has('items'), false);
    assert.equal(rows.has('other'), false);
  };
  assert.equal((await consume(successful())).length, 1);
  assert.deepEqual(rows.get('items').values, [['id', 'region', 'value'], ['a', 'x', 'new']]);
  assert.deepEqual(rows.get('other').values, [['id', 'region', 'value']]);
  assert.deepEqual(rows.get('Existing').values, [['untouched']]);
  const publication = requests.find(({ body }) => body?.requests?.some((request) => request.copyPaste));
  assert.equal(publication.body.requests.filter((request) => request.addSheet).length, 2);
});

test('Google Sheets creates and expands append worksheets while preserving existing headers', async () => {
  const { destination, config, rows, requests } = sheets({ items: [['id'], ['old']] });
  rows.get('items').grid.columnCount = 1;
  const catalog = { streams: [stream('items', 'append'), stream('new', 'append')] };
  for await (const _checkpoint of destination.write(config, catalog, [
    record('items', 'a', 'x', 'new a'), record('new', 'b', 'y', 'new b'),
  ])) {}
  assert.deepEqual(rows.get('items').values, [['id', 'region', 'value'], ['old'], ['a', 'x', 'new a']]);
  assert.deepEqual(rows.get('new').values, [['id', 'region', 'value'], ['b', 'y', 'new b']]);
  assert.ok(requests.some(({ body }) => body?.requests?.some((request) => request.updateSheetProperties)));
  assert.ok(requests.some(({ body }) => body?.requests?.some((request) => request.addSheet)));
});

test('Google Sheets rejects ambiguous append worksheets before writing records', async () => {
  for (const [values, properties, error] of [
    [[['id', 'region', 'value']], { sheetType: 'OBJECT' }, /not a grid worksheet/u],
    [[['id', 'id']], {}, /unique, non-empty column headers/u],
    [[['id', 2]], {}, /unique, non-empty column headers/u],
    [[[], ['orphan']], {}, /data without column headers/u],
    [[['id'], ['a', '', 'orphan']], {}, /data beyond its headers/u],
    [[['id'], ['a']], { grid: { rowCount: 2 } }, /no column count/u],
  ]) {
    const { destination, config, rows } = sheets({ items: values });
    Object.assign(rows.get('items'), properties);
    await assert.rejects(async () => {
      for await (const _checkpoint of destination.write(config, { streams: [stream('items', 'append')] },
        [record('items', 'new', 'x', 'value')])) {}
    }, error);
    assert.deepEqual(rows.get('items').values, values);
  }
});

test('Google Sheets preserves a new target created concurrently', async () => {
  const { destination, config, rows } = sheets({ Existing: [['untouched']] });
  const messages = async function* () {
    yield record('items', 'a', 'x', 'new');
    rows.set('items', { id: 123, values: [['external']], grid: { rowCount: 2, columnCount: 26 } });
  };
  await assert.rejects(async () => {
    for await (const _checkpoint of destination.write(config, { streams: [stream('items', 'overwrite')] }, messages())) {}
  }, /created during the sync/u);
  assert.deepEqual([...rows.keys()], ['Existing', 'items']);
  assert.deepEqual(rows.get('items').values, [['external']]);
});

test('Google Sheets handles an unknown atomic publication outcome without repeating it', async () => {
  const { destination, config, rows, requests } = sheets({ items: [['id', 'region', 'value'], ['old', 'x', 'old']] },
    { operation: 'publish', status: true });
  const received = [];
  await assert.rejects(async () => {
    for await (const checkpoint of destination.write(config, { streams: [stream('items', 'overwrite')] }, [
      record('items', 'a', 'x', 'new'), state('items', 1),
    ])) received.push(checkpoint);
  }, /outcome is unknown/u);
  assert.deepEqual(received, []);
  assert.deepEqual([...rows.keys()], ['items']);
  assert.deepEqual(rows.get('items').values, [['id', 'region', 'value'], ['a', 'x', 'new']]);
  assert.equal(requests.filter(({ body }) => body?.requests?.some((request) => request.copyPaste)).length, 1);
});

test('Google Sheets keeps the latest row per composite key across checkpoints', async () => {
  const { destination, config, rows } = sheets({ items: [
    ['id', 'region', 'value'], ['a', 'x', 'old'], ['b', 'y', 'old b'], ['a', 'x', 'older duplicate'],
  ] });
  const messages = async function* () {
    for (const [id, region, value] of [
      ['a', 'x', 'new'], ['a', 'y', 'different'], ['b', 'y', 'new b'], ['A', 'x', 'case sensitive'],
      ['a|b', 'c', 'tuple one'], ['a', 'b|c', 'tuple two'],
    ]) yield record('items', id, region, value);
    yield state('items', 1);
    yield record('items', 'a', 'x', 'newest');
    yield state('items', 2);
  };
  const checkpoints = [];
  for await (const checkpoint of destination.write(config, { streams: [stream('items', 'append_dedup')] }, messages())) {
    checkpoints.push(checkpoint.stream.stream_state.offset);
  }
  assert.deepEqual(checkpoints, [1, 2]);
  assert.deepEqual(rows.get('items').values, [
    ['id', 'region', 'value'], ['a', 'y', 'different'], ['b', 'y', 'new b'], ['A', 'x', 'case sensitive'],
    ['a|b', 'c', 'tuple one'], ['a', 'b|c', 'tuple two'], ['a', 'x', 'newest'],
  ]);
});

test('Google Sheets preserves existing column positions as schemas evolve', async () => {
  const { destination, config, rows } = sheets({ items: [['value', 'id'], ['old', 'a']] });
  for await (const _checkpoint of destination.write(config, { streams: [stream('items', 'append')] }, [
    record('items', 'b', 'y', 'new'), state('items', 1),
  ])) {}
  assert.deepEqual(rows.get('items').values, [['value', 'id', 'region'], ['old', 'a'], ['new', 'b', 'y']]);
});

test('Google Sheets resolves deduplication keys using the existing header order', async () => {
  const { destination, config, rows } = sheets({ items: [['value', 'region', 'id'], ['old', 'x', 'a']] });
  for await (const _checkpoint of destination.write(config, { streams: [stream('items', 'append_dedup')] }, [
    record('items', 'a', 'x', 'new'), state('items', 1),
  ])) {}
  assert.deepEqual(rows.get('items').values, [['value', 'region', 'id'], ['new', 'x', 'a']]);
});

test('Google Sheets preserves omitted fields and clears explicit nulls in partial updates', async () => {
  for (const batchSize of [1, 10]) {
    const { destination, config, rows } = sheets({ items: [
      ['id', 'region', 'value', 'detail'], ['a', 'x', 'older value', 'older detail'], ['a', 'x', 'old value', 'old detail'],
    ] });
    const configured = stream('items', 'append_dedup');
    configured.stream.json_schema.properties.detail = { type: ['string', 'null'] };
    const partial = (data) => ({ type: 'RECORD', record: { stream: 'items', emitted_at: 1, data } });
    const messages = [
      partial({ id: 'a', region: 'x', value: 'new value' }),
      partial({ id: 'a', region: 'x', detail: null }),
      partial({ id: 'b', region: 'y', value: 'first' }),
      partial({ id: 'b', region: 'y', detail: 'later' }),
      state('items', 1),
      partial({ id: 'a', region: 'x', detail: 'restored' }),
      state('items', 2),
    ];
    for await (const _checkpoint of destination.write({ ...config, write_batch_size: batchSize },
      { streams: [configured] }, messages)) {}
    assert.deepEqual(rows.get('items').values, [
      ['id', 'region', 'value', 'detail'], ['a', 'x', 'new value', 'restored'], ['b', 'y', 'first', 'later'],
    ]);
  }
});

test('Google Sheets protects data with missing or ambiguous headers', async () => {
  for (const values of [
    [[], ['orphan']], [['id', 'id'], ['a', 'b']], [['id', 'value'], ['a', 'old', 'unlabelled']],
  ]) {
    const { destination, config, rows, requests } = sheets({ items: values });
    await assert.rejects(async () => {
      for await (const _checkpoint of destination.write(config, { streams: [stream('items', 'append')] }, [])) {}
    }, /headers|header/u);
    assert.deepEqual(rows.get('items').values, values);
    assert.equal(requests.some(({ body }) => body !== undefined), false);
  }
});

test('Google Sheets bounds batched header request URLs', async () => {
  const names = Array.from({ length: 30 }, (_, index) => 'ü'.repeat(80) + index);
  const { destination, config, requests } = sheets(Object.fromEntries(names.map((name) => [name, [['id', 'region', 'value']]])));
  for await (const _checkpoint of destination.write(config, { streams: names.map((name) => stream(name, 'append')) }, [])) {}
  const reads = requests.filter(({ path }) => path.endsWith('/values:batchGet'));
  assert.ok(reads.length > 1);
  assert.ok(reads.every(({ url }) => url.length < 6300));
});

test('Google Sheets rejects invalid keys before writing or deleting rows', async () => {
  const { destination, config, rows, requests } = sheets({ items: [['id', 'region', 'value'], ['a', '', 'existing']] });
  const catalog = { streams: [stream('items', 'append_dedup')] };
  const collect = async (messages) => {
    const states = [];
    for await (const checkpoint of destination.write(config, catalog, messages)) states.push(checkpoint);
    return states;
  };
  await assert.rejects(collect([record('items', null, 'x', 'bad'), state('items', 1)]), /non-empty scalar primary key/u);
  assert.equal(rows.get('items').values.length, 2);
  await assert.rejects(collect([record('items', 'b', 'x', 'new'), state('items', 2)]), /missing or invalid primary key/u);
  assert.equal(requests.some(({ path }) => path.endsWith(':batchUpdate')), false);
});

test('Google Sheets applies CDC deletes and truncates in arrival order', async () => {
  const { destination, config, rows } = sheets({ items: [
    ['id', 'region', 'value'], ['a', 'x', 'old a'], ['b', 'x', 'old b'],
  ] });
  const marker = (data) => ({ type: 'RECORD', record: { stream: 'items', emitted_at: 1, data } });
  const messages = async function* () {
    yield record('items', 'a', 'x', 'updated');
    yield marker({ id: 'a', region: 'x', _ab_cdc_deleted_at: 'now' });
    yield record('items', 'a', 'x', 'restored');
    yield marker({ id: 'b', region: 'x', _ab_cdc_deleted_at: 'now' });
    yield state('items', 1);
    assert.deepEqual(rows.get('items').values, [['id', 'region', 'value'], ['a', 'x', 'restored']]);
    yield record('items', 'c', 'x', 'before truncate');
    yield marker({ _ab_cdc_truncate: true });
    yield record('items', 'd', 'x', 'after truncate');
    yield state('items', 2);
  };
  const checkpoints = [];
  for await (const checkpoint of destination.write(config, { streams: [stream('items', 'append_dedup')] }, messages())) {
    checkpoints.push(checkpoint.stream.stream_state.offset);
  }
  assert.deepEqual(checkpoints, [1, 2]);
  assert.deepEqual(rows.get('items').values, [['id', 'region', 'value'], ['d', 'x', 'after truncate']]);
});

test('Google Sheets matches ordered CDC changes across streams and batch sizes', async () => {
  for (let seed = 1; seed <= 20; seed += 1) {
    let random = seed;
    const next = (limit) => {
      random = (Math.imul(random, 1664525) + 1013904223) >>> 0;
      return Math.floor(random / 0x1_0000_0000 * limit);
    };
    const names = ['items', 'other'];
    const { destination, config, rows } = sheets({ items: [], other: [] });
    const expected = new Map(names.map((name) => [name, new Map()]));
    const messages = async function* () {
      for (let index = 0; index < 100; index += 1) {
        const name = names[next(names.length)];
        const id = String(next(5));
        const region = String(next(3));
        const key = JSON.stringify([id, region]);
        const operation = next(8);
        const current = expected.get(name);
        if (operation === 0) {
          current.clear();
          yield { type: 'RECORD', record: { stream: name, emitted_at: 1, data: { _ab_cdc_truncate: true } } };
        } else if (operation < 3) {
          current.delete(key);
          yield { type: 'RECORD', record: { stream: name, emitted_at: 1, data: { id, region, _ab_cdc_deleted_at: 'now' } } };
        } else {
          current.delete(key);
          current.set(key, [id, region, String(index)]);
          yield record(name, id, region, String(index));
        }
        if (index % 11 === 0) yield state(name, index);
      }
      yield state('items', 100);
    };
    for await (const _checkpoint of destination.write({ ...config, write_batch_size: seed % 7 + 1 }, {
      streams: names.map((name) => stream(name, 'append_dedup')),
    }, messages())) {
      for (const name of names) {
        assert.deepEqual(rows.get(name).values, [['id', 'region', 'value'], ...expected.get(name).values()], `seed ${seed}, ${name}`);
      }
    }
  }
});

test('Google Sheets matches partial updates across batches and CDC changes', async () => {
  for (let seed = 1; seed <= 12; seed += 1) {
    let random = seed;
    const next = (limit) => {
      random = (Math.imul(random, 1664525) + 1013904223) >>> 0;
      return Math.floor(random / 0x1_0000_0000 * limit);
    };
    const { destination, config, rows } = sheets({ items: [['id', 'region', 'value', 'detail']] });
    const configured = stream('items', 'append_dedup');
    configured.stream.json_schema.properties.detail = { type: ['string', 'null'] };
    const expected = new Map();
    const messages = async function* () {
      for (let index = 0; index < 80; index += 1) {
        const id = String(next(5));
        const region = String(next(3));
        const key = JSON.stringify([id, region]);
        const operation = next(12);
        const data = { id, region };
        if (operation === 0) {
          expected.clear();
          yield { type: 'RECORD', record: { stream: 'items', emitted_at: 1, data: { _ab_cdc_truncate: true } } };
        } else if (operation === 1) {
          expected.delete(key);
          yield { type: 'RECORD', record: { stream: 'items', emitted_at: 1, data: { ...data, _ab_cdc_deleted_at: 'now' } } };
        } else {
          if (operation % 3 !== 0) data.value = next(3) === 0 ? null : String(index);
          if (operation % 3 !== 1) data.detail = next(3) === 0 ? null : String(index);
          const row = expected.get(key) ?? [id, region, '', ''];
          if (Object.hasOwn(data, 'value')) row[2] = data.value ?? '';
          if (Object.hasOwn(data, 'detail')) row[3] = data.detail ?? '';
          expected.set(key, row);
          yield { type: 'RECORD', record: { stream: 'items', emitted_at: 1, data } };
        }
        if (index % 9 === 0) yield state('items', index);
      }
      yield state('items', 80);
    };
    for await (const _checkpoint of destination.write({ ...config, write_batch_size: seed % 8 + 1 },
      { streams: [configured] }, messages())) {
      const actual = rows.get('items').values.slice(1);
      const byKey = new Map(actual.map((row) => [JSON.stringify(row.slice(0, 2)), row]));
      assert.equal(actual.length, byKey.size);
      assert.deepEqual(byKey, expected, `seed ${seed}`);
    }
  }
});

test('Google Sheets does not repeat mutations with an unknown outcome', async () => {
  for (const operation of ['append', 'delete']) {
    for (const status of [false, true]) {
      const { destination, config, rows, requests } = sheets({ items: [
        ['id', 'region', 'value'], ['a', 'x', 'old'],
      ] }, { operation, status });
      const mode = operation === 'append' ? 'append' : 'append_dedup';
      const checkpoints = [];
      await assert.rejects(async () => {
        for await (const checkpoint of destination.write(config, { streams: [stream('items', mode)] }, [
          record('items', 'a', 'x', 'new'), state('items', 1),
        ])) checkpoints.push(checkpoint);
      }, /outcome is unknown/u);
      assert.deepEqual(checkpoints, []);
      assert.equal(requests.filter(({ path }) => operation === 'append' ? path.endsWith(':append') : path.endsWith(':batchUpdate')).length, 1);
      assert.deepEqual(rows.get('items').values, operation === 'append'
        ? [['id', 'region', 'value'], ['a', 'x', 'old'], ['a', 'x', 'new']]
        : [['id', 'region', 'value'], ['a', 'x', 'new']]);
    }
  }
});

test('Google Sheets does not repeat partial updates with an unknown outcome', async () => {
  const { destination, config, rows, requests } = sheets({ items: [
    ['id', 'region', 'value', 'legacy'], ['a', 'x', 'old', 'preserved'],
  ] }, { operation: 'update', status: true });
  const checkpoints = [];
  await assert.rejects(async () => {
    for await (const checkpoint of destination.write(config, { streams: [stream('items', 'append_dedup')] }, [
      record('items', 'a', 'x', 'new'), state('items', 1),
    ])) checkpoints.push(checkpoint);
  }, /outcome is unknown/u);
  assert.deepEqual(checkpoints, []);
  assert.equal(requests.filter(({ path }) => path.endsWith('/values:batchUpdate')).length, 1);
  assert.deepEqual(rows.get('items').values, [['id', 'region', 'value', 'legacy'], ['a', 'x', 'new', 'preserved']]);
});

test('DynamoDB retries an interrupted overwrite from the beginning', {
  skip: !process.env.AIRBYTE_TEST_DYNAMODB_ENDPOINT,
}, async () => {
  const endpoint = process.env.AIRBYTE_TEST_DYNAMODB_ENDPOINT;
  const prefix = 'ab_ck_' + randomUUID().replaceAll('-', '');
  const table = prefix + '_items';
  const credentials = { accessKeyId: 'local', secretAccessKey: 'local' };
  const client = new DynamoDBClient({ endpoint, region: 'us-east-1', credentials });
  const config = { access_key_id: 'local', secret_access_key: 'local', dynamodb_region: 'us-east-1',
    dynamodb_table_name_prefix: prefix, dynamodb_endpoint: endpoint, allow_insecure_http: new URL(endpoint).protocol === 'http:' };
  const destination = new DynamoDBDestination();
  const catalog = { streams: [stream('items', 'overwrite')] };
  let created = false;
  try {
    await client.send(new CreateTableCommand({
      TableName: table, BillingMode: 'PAY_PER_REQUEST',
      AttributeDefinitions: [
        { AttributeName: '_airbyte_ab_id', AttributeType: 'S' },
        { AttributeName: 'sync_time', AttributeType: 'N' },
        { AttributeName: '_airbyte_emitted_at', AttributeType: 'N' },
      ],
      KeySchema: [{ AttributeName: '_airbyte_ab_id', KeyType: 'HASH' }, { AttributeName: 'sync_time', KeyType: 'RANGE' }],
      GlobalSecondaryIndexes: [{ IndexName: 'by_emitted_at',
        KeySchema: [{ AttributeName: '_airbyte_emitted_at', KeyType: 'HASH' }], Projection: { ProjectionType: 'ALL' } }],
      LocalSecondaryIndexes: [{ IndexName: 'by_local_time', KeySchema: [
        { AttributeName: '_airbyte_ab_id', KeyType: 'HASH' }, { AttributeName: '_airbyte_emitted_at', KeyType: 'RANGE' },
      ], Projection: { ProjectionType: 'ALL' } }],
      StreamSpecification: { StreamEnabled: true, StreamViewType: 'NEW_AND_OLD_IMAGES' },
    }));
    created = true;
    for await (const _checkpoint of destination.write(config, { streams: [stream('items', 'append')] },
      [record('items', 'old', 'x', 'original')])) {}
    const before = (await client.send(new DescribeTableCommand({ TableName: table }))).Table;
    const received = [];
    const failing = async function* () {
      yield record('items', 'a', 'x', 'partial');
      yield state('items', 1);
      throw new Error('source failed');
    };
    await assert.rejects(async () => {
      for await (const checkpoint of destination.write(config, catalog, failing())) received.push(checkpoint);
    }, /could not complete/u);
    assert.deepEqual(received, []);
    const preserved = await client.send(new ScanCommand({ TableName: table, ConsistentRead: true }));
    assert.deepEqual(preserved.Items.map((item) => item._airbyte_data.M.value.S), ['original']);
    const tooDeep = Array.from({ length: 31 }).reduce((value) => [value], 'leaf');
    for (const strategy of ['preserve_table', 'replace_table']) {
      for (const value of [1e126, 1e-131, tooDeep, { '': 'invalid' }]) {
        await assert.rejects(async () => {
          for await (const _checkpoint of destination.write({ ...config, overwrite_strategy: strategy }, catalog,
            [record('items', 'bad', 'x', value)])) {}
        }, /DynamoDB (numbers|attribute names|records)/u);
      }
    }
    await assert.rejects(async () => {
      for await (const _checkpoint of destination.write(config, catalog, [record('items', 'bad', 'x', 'x'.repeat(250_000))])) {}
    }, /local index entries/u);
    const afterInvalid = await client.send(new ScanCommand({ TableName: table, ConsistentRead: true }));
    assert.deepEqual(afterInvalid.Items, preserved.Items);
    let finished = false;
    const retry = async function* () {
      yield record('items', 'a', 'x', 'complete a');
      yield state('items', 1);
      yield record('items', 'b', 'x', 'complete b');
      for (let index = 0; index < 300; index += 1) yield record('items', String(index), 'x', `record ${index}`);
      yield state('items', 2);
      finished = true;
    };
    for await (const checkpoint of destination.write(config, catalog, retry())) {
      assert.equal(finished, true);
      received.push(checkpoint.stream.stream_state.offset);
    }
    assert.deepEqual(received, [1, 2]);
    const result = await client.send(new ScanCommand({ TableName: table, ConsistentRead: true }));
    assert.deepEqual(result.Items.map((item) => item._airbyte_data.M.value.S).sort(),
      ['complete a', 'complete b', ...Array.from({ length: 300 }, (_, index) => `record ${index}`)].sort());
    const after = (await client.send(new DescribeTableCommand({ TableName: table }))).Table;
    assert.equal(after.TableId, before.TableId);
    assert.deepEqual(after.GlobalSecondaryIndexes.map((index) => index.IndexName), ['by_emitted_at']);
    assert.deepEqual(after.LocalSecondaryIndexes.map((index) => index.IndexName), ['by_local_time']);
    assert.deepEqual(after.StreamSpecification, before.StreamSpecification);
    assert.equal(after.LatestStreamArn, before.LatestStreamArn);
    const boundaryValues = [1e-130, -1e125, Array.from({ length: 30 }).reduce((value) => [value], 'leaf'), '\n'.repeat(180_000)];
    for await (const _checkpoint of destination.write(config, { streams: [stream('items', 'append')] },
      boundaryValues.map((value, index) => record('items', String(index), 'x', value)))) {}
    const withBoundaries = await client.send(new ScanCommand({ TableName: table, ConsistentRead: true, Select: 'COUNT' }));
    assert.equal(withBoundaries.Count, 302 + boundaryValues.length);
  } finally {
    try { if (created) await client.send(new DeleteTableCommand({ TableName: table })); } finally { client.destroy(); }
  }
});
