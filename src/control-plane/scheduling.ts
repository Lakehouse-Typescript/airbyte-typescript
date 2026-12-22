import { CronDate, CronExpressionParser } from 'cron-parser';
import type { ConnectionSchedule } from './types.js';
import { parseCronSchedule, type CronSchedule, type QuartzDayRule } from './cron-dialect.js';
import { nextQuartzTime } from './quartz-time.js';

const basicIntervals = new Map<string, number>([
  ['EVERY15MINUTES', 15 * 60_000],
  ['EVERY1HOUR', 60 * 60_000],
  ['EVERY2HOURS', 2 * 60 * 60_000],
  ['EVERY3HOURS', 3 * 60 * 60_000],
  ['EVERY4HOURS', 4 * 60 * 60_000],
  ['EVERY6HOURS', 6 * 60 * 60_000],
  ['EVERY8HOURS', 8 * 60 * 60_000],
  ['EVERY12HOURS', 12 * 60 * 60_000],
  ['EVERY24HOURS', 24 * 60 * 60_000],
]);

export function firstScheduledRun(
  schedule: ConnectionSchedule,
  createdAt: Date,
): string | undefined {
  if (schedule.scheduleType === 'manual') return undefined;
  if (nextScheduledRun(schedule, createdAt) === undefined) {
    throw new TypeError('Cron schedule has no future run');
  }
  return createdAt.toISOString();
}

export function nextScheduledRun(
  schedule: ConnectionSchedule,
  after: Date,
): string | undefined {
  if (schedule.scheduleType === 'manual') return undefined;
  if (schedule.scheduleType === 'basic') {
    const interval = basicIntervals.get(normalizeBasicTiming(schedule.basicTiming));
    if (interval === undefined) {
      throw new TypeError('basicTiming must select a supported Airbyte sync interval');
    }
    return new Date(after.getTime() + interval).toISOString();
  }

  const parsed = parseCronSchedule(schedule.cronExpression, schedule.cronDialect);
  const timeZone = schedule.timeZone === undefined ? 'UTC' : schedule.timeZone;
  if (typeof timeZone !== 'string' || timeZone.length === 0 || timeZone.trim() !== timeZone || /^[+-]/u.test(timeZone)) {
    throw new TypeError('Cron timeZone must be an IANA time zone');
  }
  try {
    new Intl.DateTimeFormat('en-US', { timeZone });
  } catch {
    throw new TypeError('Cron timeZone must be an IANA time zone');
  }
  if (schedule.cronDialect === 'quartz') {
    return nextQuartzTime(after, timeZone, (wallTime) => nextCronCalendarRun(parsed, wallTime, 'UTC'));
  }
  return nextCronCalendarRun(parsed, after, timeZone);
}

export function nextScheduledRunAfterJob(
  schedule: ConnectionSchedule,
  completedAt: Date,
  startedAt?: Date,
  currentNextRunAt?: string,
): string | undefined {
  if (startedAt === undefined || !Number.isFinite(startedAt.getTime()) || startedAt > completedAt) {
    return nextScheduledRun(schedule, completedAt);
  }
  const next = nextScheduledRun(schedule, startedAt);
  if (next === undefined) return undefined;
  // A schedule change made during the job can establish a later run.
  return currentNextRunAt !== undefined && Date.parse(currentNextRunAt) > Date.parse(next)
    ? currentNextRunAt : next;
}

function nextCronCalendarRun(parsed: CronSchedule, after: Date, timeZone: string): string | undefined {
  const { expression, years, dayRule } = parsed;
  let cursor = after.getTime();
  const lastYear = new CronDate(after, timeZone).getFullYear() + 400;
  for (let attempt = 0; attempt < 10_000; attempt++) {
    const next = CronExpressionParser.parse(expression, { currentDate: cursor, tz: timeZone }).next();
    const year = next.getFullYear();
    if (year > lastYear) return undefined;
    if (years && !years.includes(year)) {
      const nextYear = years.find((value) => value > year);
      if (nextYear === undefined) return undefined;
      cursor = new CronDate(`${nextYear}-01-01T00:00:00`, timeZone).getTime() - 1;
      continue;
    }
    if (!dayRule) return next.toDate().toISOString();
    const target = quartzMonthDay(dayRule, year, next.getMonth());
    if (target === next.getDate()) return next.toDate().toISOString();
    if (target !== undefined && target > next.getDate()) {
      next.setDate(target);
      next.setStartOfDay();
    } else {
      next.setDate(1);
      next.setStartOfDay();
      next.addMonth();
    }
    const advanced = next.getTime() - 1;
    if (advanced <= cursor) throw new TypeError('Quartz calendar could not advance');
    cursor = advanced;
  }
  throw new TypeError('Quartz calendar exceeded its search limit');
}

function quartzMonthDay(rule: QuartzDayRule, year: number, month: number): number | undefined {
  const last = new Date(Date.UTC(year, month + 1, 0)).getUTCDate();
  const day = rule.kind === 'nearest' ? rule.day : last - rule.offset;
  if (day < 1) return undefined;
  if (rule.kind === 'last' && !rule.nearest) return day;
  const weekday = new Date(Date.UTC(year, month, day)).getUTCDay();
  const nearest = weekday === 6 ? day === 1 ? 3 : day - 1
    : weekday === 0 ? day === last ? day - 2 : day + 1 : day;
  return nearest <= last ? nearest : undefined;
}

function normalizeBasicTiming(value: string): string {
  const normalized = value.toUpperCase().replace(/[^A-Z0-9]/gu, '');
  const match = /^EVERY(\d+)(MINUTES?|HOURS?)$/u.exec(normalized);
  if (!match) return normalized;
  const amount = Number(match[1]);
  const unitName = match[2]?.startsWith('MINUTE') ? 'MINUTE' : 'HOUR';
  const unit = amount === 1 ? unitName : unitName + 'S';
  return 'EVERY' + amount + unit;
}

