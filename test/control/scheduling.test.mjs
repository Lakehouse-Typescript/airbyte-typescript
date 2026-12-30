import assert from 'node:assert/strict';
import test from 'node:test';
import { nextScheduledRun } from '../../dist/control-plane/scheduling.js';
import { ControlPlaneService, ControlPlaneError } from '../../dist/control-plane/service.js';
import { SqliteControlPlaneStore } from '../../dist/control-plane/sqlite-store.js';
import { recoverNextScheduledRun } from '../../dist/control-plane/schedule-recovery.js';

test('Quartz weekdays follow Sunday-first numbering, ranges, and modifiers', () => {
  const after = new Date('2025-01-01T00:00:00Z');
  const run = (day, cronDialect = 'quartz') => nextScheduledRun({ scheduleType: 'cron',
    cronExpression: `0 0 12 ? * ${day}`, cronDialect }, after);
  for (const [day, expected] of [
    ['1', '2025-01-05'], ['2', '2025-01-06'], ['7', '2025-01-04'],
    ['2-6', '2025-01-01'], ['1,3', '2025-01-05'], ['1/2', '2025-01-02'],
    ['6L', '2025-01-31'], ['6#3', '2025-01-17'], ['L', '2025-01-04'],
    ['FRI-MON', '2025-01-03'], ['MON', '2025-01-06'], ['*/2', '2025-01-02'],
  ]) assert.equal(run(day), `${expected}T12:00:00.000Z`, day);
  for (const day of ['0', '8', 'BAD', '6#0', '6#6', '1/0', '1,6L']) {
    assert.throws(() => run(day), /Quartz/u, day);
  }
  assert.equal(run('1', 'unix'), '2025-01-06T12:00:00.000Z');
  assert.equal(nextScheduledRun({ scheduleType: 'cron', cronExpression: '0 0 12 ? * 1' }, after),
    '2025-01-06T12:00:00.000Z');
  assert.throws(() => nextScheduledRun({ scheduleType: 'cron', cronExpression: '0 12 * * *',
    cronDialect: 'quartz' }, after), /Quartz/u);
  assert.equal(nextScheduledRun({ scheduleType: 'cron', cronExpression: '0 0 15 * * MON,TUE', cronDialect: 'quartz' }, after),
    '2025-01-06T15:00:00.000Z');
  assert.equal(nextScheduledRun({ scheduleType: 'cron', cronExpression: '0 0 12 15 * *', cronDialect: 'quartz' }, after),
    '2025-01-15T12:00:00.000Z');
  for (const cronExpression of ['0 0 12 15 * 2', '0 0 12 ? * ?', '0 ? 12 * * ?']) {
    assert.throws(() => nextScheduledRun({ scheduleType: 'cron', cronExpression, cronDialect: 'quartz' }, after), /Quartz/u);
  }
});

test('Quartz month rules and year ranges follow the local calendar', () => {
  const run = (expression, after, timeZone = 'UTC') => nextScheduledRun({ scheduleType: 'cron',
    cronExpression: expression, cronDialect: 'quartz', timeZone }, new Date(after));
  assert.equal(run('0 0 12 1W * ?', '2025-01-31T23:00:00Z'), '2025-02-03T12:00:00.000Z');
  assert.equal(run('0 0 12 1W * ?', '2025-05-31T23:00:00Z'), '2025-06-02T12:00:00.000Z');
  assert.equal(run('0 0 12 LW * ?', '2025-08-01T00:00:00Z'), '2025-08-29T12:00:00.000Z');
  assert.equal(run('0 0 12 L-2 * ?', '2024-02-01T00:00:00Z'), '2024-02-27T12:00:00.000Z');
  assert.equal(run('0 0 12 L-2W * ?', '2025-03-01T00:00:00Z'), '2025-03-28T12:00:00.000Z');
  assert.equal(run('0 0 12 29W FEB ?', '2025-03-01T00:00:00Z'), '2028-02-29T12:00:00.000Z');
  assert.equal(run('0 0 12 29W FEB ?', '2025-02-01T00:00:00Z'), '2025-02-28T12:00:00.000Z');
  assert.equal(run('0 0 12 31W APR ?', '2025-01-01T00:00:00Z'), '2027-04-30T12:00:00.000Z');
  assert.equal(run('0 0 0 1 JAN ? 2027,2029-2033/2', '2025-01-01T00:00:00Z', 'Asia/Tokyo'),
    '2026-12-31T15:00:00.000Z');
  assert.equal(run('0 0 0 1 JAN ? 2027,2029-2033/2', '2027-01-01T00:00:00Z'), '2029-01-01T00:00:00.000Z');
  assert.equal(run('0 0 0 1 JAN ? 2027', '2027-01-01T00:00:00Z'), undefined);
  for (const expression of ['0 0 12 32W * ?', '0 0 12 L-31 * ?', '0 0 12 * * ? 1969',
    '0 0 12 * * ? 2100', '0 0 12 * * ? 2027/0']) {
    assert.throws(() => run(expression, '2025-01-01T00:00:00Z'), /Quartz/u);
  }
  const expired = { scheduleType: 'cron', cronExpression: '0 0 0 1 JAN ? 2027', cronDialect: 'quartz' };
  assert.equal(recoverNextScheduledRun('expired', JSON.stringify(expired), 'cron', '2027-01-02T00:00:00Z'), null);
});

test('cron schedules follow local time across daylight-saving changes', () => {
  const daily = { scheduleType: 'cron', cronExpression: '0 0 9 * * ?', timeZone: 'Europe/Berlin' };
  assert.equal(nextScheduledRun(daily, new Date('2025-03-29T08:00:00Z')), '2025-03-30T07:00:00.000Z');
  assert.equal(nextScheduledRun(daily, new Date('2025-10-25T07:00:00Z')), '2025-10-26T08:00:00.000Z');
  const transition = { ...daily, cronExpression: '0 30 2 * * ?' };
  assert.equal(nextScheduledRun(transition, new Date('2025-03-29T12:00:00Z')), '2025-03-30T01:30:00.000Z');
  assert.equal(nextScheduledRun(transition, new Date('2025-10-25T23:00:00Z')), '2025-10-26T00:30:00.000Z');
  assert.equal(nextScheduledRun(transition, new Date('2025-10-26T00:30:00Z')), '2025-10-27T01:30:00.000Z');
  assert.equal(nextScheduledRun({ scheduleType: 'cron', cronExpression: '0 0 9 * * ?' },
    new Date('2025-03-29T12:00:00Z')), '2025-03-30T09:00:00.000Z');
  for (const timeZone of ['', ' Europe/Berlin', 'Mars/Olympus', '+02:00', null, 123]) {
    assert.throws(() => nextScheduledRun({ ...daily, timeZone }, new Date()), /IANA time zone/u);
  }
});

test('Quartz skips missing local times and uses the later repeated time', () => {
  const schedule = { scheduleType: 'cron', cronDialect: 'quartz', timeZone: 'Europe/Berlin', cronExpression: '0 30 2 * * ?' };
  assert.equal(nextScheduledRun(schedule, new Date('2025-03-29T12:00:00Z')), '2025-03-31T00:30:00.000Z');
  assert.equal(nextScheduledRun(schedule, new Date('2025-10-25T23:00:00Z')), '2025-10-26T01:30:00.000Z');
  assert.equal(nextScheduledRun(schedule, new Date('2025-10-26T00:45:00Z')), '2025-10-26T01:30:00.000Z');
  assert.equal(nextScheduledRun(schedule, new Date('2025-10-26T01:30:00Z')), '2025-10-27T01:30:00.000Z');
  assert.equal(nextScheduledRun({ ...schedule, cronExpression: '0 0,30 2 * * ?' },
    new Date('2025-10-26T00:15:00Z')), '2025-10-26T01:00:00.000Z');
  assert.equal(nextScheduledRun({ ...schedule, timeZone: 'America/New_York', cronExpression: '0 30 1 * * ?' },
    new Date('2025-11-02T04:00:00Z')), '2025-11-02T06:30:00.000Z');
  assert.equal(nextScheduledRun({ ...schedule, timeZone: 'Australia/Lord_Howe', cronExpression: '0 15 2 * * ?' },
    new Date('2025-10-04T00:00:00Z')), '2025-10-05T15:15:00.000Z');
});

test('connection API persists and validates cron time zones', async () => {
  const store = new SqliteControlPlaneStore(':memory:', 'a'.repeat(32));
  try {
    const workspaceId = store.getDefaultWorkspace().workspaceId;
    const source = store.createSource({ name: 'Source', sourceType: 'sqlite', workspaceId,
      configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
    const destination = store.createDestination({ name: 'Destination', destinationType: 'sqlite', workspaceId,
      configuration: {}, connector: { kind: 'builtin', id: 'sqlite' } });
    const service = new ControlPlaneService(store, { dataDirectory: '.' });
    const schedule = { scheduleType: 'cron', cronExpression: '0 0 9 * * ?', timeZone: 'America/New_York' };
    const body = { sourceId: source.sourceId, destinationId: destination.destinationId, catalog: { streams: [] }, schedule };
    const connection = await service.createConnection(body);
    assert.deepEqual(store.getConnection(connection.connectionId).schedule, { ...schedule, cronDialect: 'quartz' });
    await store.rescheduleConnection(connection.connectionId, new Date('2025-03-08T15:00:00Z'));
    assert.equal(store.getConnection(connection.connectionId).nextRunAt, '2025-03-09T13:00:00.000Z');
    await assert.rejects(service.updateConnection(connection.connectionId, {
      schedule: { ...schedule, timeZone: 'Not/A_Zone' },
    }), (error) => error instanceof ControlPlaneError && error.statusCode === 400);
    assert.deepEqual(store.getConnection(connection.connectionId).schedule, { ...schedule, cronDialect: 'quartz' });
    const updated = await service.updateConnection(connection.connectionId, { schedule: {
      ...schedule, timeZone: 'Asia/Tokyo',
    } });
    assert.equal(updated.schedule.timeZone, 'Asia/Tokyo');
    assert.equal(store.getConnection(connection.connectionId).schedule.timeZone, 'Asia/Tokyo');
    assert.equal(updated.schedule.cronDialect, 'quartz');
    await assert.rejects(service.updateConnection(connection.connectionId, {
      schedule: { ...schedule, cronDialect: 'other' },
    }), (error) => error instanceof ControlPlaneError && error.statusCode === 400);

    const legacySchedule = { scheduleType: 'cron', cronExpression: '0 0 12 ? * 1' };
    await store.updateConnection({ ...store.getConnection(connection.connectionId), schedule: legacySchedule });
    const legacyEdit = await service.updateConnection(connection.connectionId, { schedule: legacySchedule });
    assert.equal(legacyEdit.schedule.cronDialect, 'unix');
    const quartzEdit = await service.updateConnection(connection.connectionId, {
      schedule: { ...legacySchedule, cronDialect: 'quartz' },
    });
    assert.equal(quartzEdit.schedule.cronDialect, 'quartz');
    const fiveField = await service.createConnection({ ...body,
      schedule: { scheduleType: 'cron', cronExpression: '0 12 * * *' } });
    assert.equal(fiveField.schedule.cronDialect, 'unix');
    await assert.rejects(service.updateConnection(connection.connectionId, {
      schedule: { scheduleType: 'cron', cronExpression: '0 0 12 1 JAN ? 1970', cronDialect: 'quartz' },
    }), (error) => error instanceof ControlPlaneError && error.statusCode === 400 && /no future run/u.test(error.message));
  } finally { store.close(); }
});
