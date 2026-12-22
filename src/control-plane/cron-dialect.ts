import type { CronDialect } from './types.js';

const quartzWeekdays = ['SUN', 'MON', 'TUE', 'WED', 'THU', 'FRI', 'SAT'];

export type QuartzDayRule =
  | { kind: 'nearest'; day: number }
  | { kind: 'last'; offset: number; nearest: boolean };

export interface CronSchedule {
  expression: string;
  years?: number[];
  dayRule?: QuartzDayRule;
}

export function parseCronSchedule(value: string, dialect: CronDialect = 'unix'): CronSchedule {
  if (dialect !== 'unix' && dialect !== 'quartz') throw new TypeError('cronDialect must be quartz or unix');
  const fields = value.trim().split(/\s+/u);
  let years: number[] | undefined;
  if (fields.length === 7) {
    const year = fields.pop();
    if (dialect === 'quartz' && year !== '*') years = quartzYears(year!);
    else if (dialect === 'unix' && year !== '*' && year !== '?') {
      throw new TypeError('Unix cron schedules do not specify a year');
    }
  }
  if (fields.length !== 6 && (dialect === 'quartz' || fields.length !== 5)) {
    throw new TypeError(dialect === 'quartz'
      ? 'Quartz cron schedules use six fields, with an optional year field'
      : 'Cron schedules use five or six fields, with an optional year field');
  }
  let dayRule: QuartzDayRule | undefined;
  if (dialect === 'quartz') {
    if (fields[3] === '*' && fields[5] !== '?' && fields[5] !== '*') fields[3] = '?';
    else if (fields[5] === '*' && fields[3] !== '?') fields[5] = '?';
    if ((fields[3] === '?') === (fields[5] === '?')
      || fields.slice(3, 6).some((field) => field.includes('?') && field !== '?')
      || fields.some((field, index) => index !== 3 && index !== 5 && field.includes('?'))) {
      throw new TypeError('Quartz cron schedules require ? in exactly one day field');
    }
    dayRule = quartzDayOfMonth(fields[3]!);
    if (dayRule) fields[3] = '*';
    fields[5] = quartzDayOfWeek(fields[5]!);
  }
  return { expression: fields.join(' '), ...(years === undefined ? {} : { years }),
    ...(dayRule === undefined ? {} : { dayRule }) };
}

function quartzYears(value: string): number[] {
  const years = new Set<number>();
  for (const part of value.split(',')) {
    const match = /^(\*|\d{4})(?:-(\d{4}))?(?:\/(\d+))?$/u.exec(part);
    if (!match || match[1] === '*' && match[2] !== undefined) throw new TypeError('Invalid Quartz year');
    const start = match[1] === '*' ? 1970 : Number(match[1]);
    const end = match[2] === undefined ? match[3] === undefined && match[1] !== '*' ? start : 2099 : Number(match[2]);
    const step = match[3] === undefined ? 1 : Number(match[3]);
    if (start < 1970 || end > 2099 || end < start || !Number.isSafeInteger(step) || step < 1 || step > 130) {
      throw new TypeError('Quartz years must be between 1970 and 2099 with a positive increment');
    }
    for (let year = start; year <= end; year += step) years.add(year);
  }
  return [...years].sort((a, b) => a - b);
}

function quartzDayOfMonth(value: string): QuartzDayRule | undefined {
  const field = value.toUpperCase();
  const last = /^L(?:-(\d+))?(W)?$/u.exec(field);
  if (last) {
    const offset = Number(last[1] ?? 0);
    if (offset > 30) throw new TypeError('Quartz last-day offset must be between 0 and 30');
    return { kind: 'last', offset, nearest: last[2] === 'W' };
  }
  const nearest = /^(\d{1,2})W$/u.exec(field);
  if (nearest) {
    const day = Number(nearest[1]);
    if (day < 1 || day > 31) throw new TypeError('Quartz weekday must be between 1 and 31');
    return { kind: 'nearest', day };
  }
  return undefined;
}

function quartzDayOfWeek(value: string): string {
  const field = value.toUpperCase();
  if (field === '*' || field === '?') return field;
  if (field === 'L') return '6';
  const parts = field.split(',');
  const days = new Set<number>();
  for (const part of parts) {
    const match = /^(\*|[1-7]|[A-Z]{3})(?:-([1-7]|[A-Z]{3}))?(?:\/(\d+))?(L|#(\d+))?$/u.exec(part);
    if (!match) throw new TypeError('Invalid Quartz day of week');
    const [, startValue, endValue, stepValue, modifier, ordinalValue] = match;
    if (modifier) {
      if (parts.length !== 1 || startValue === '*' || endValue || stepValue) {
        throw new TypeError('Invalid Quartz day of week modifier');
      }
      const day = quartzWeekdayNumber(startValue!);
      if (ordinalValue && (Number(ordinalValue) < 1 || Number(ordinalValue) > 5)) {
        throw new TypeError('Quartz weekday occurrence must be between 1 and 5');
      }
      return `${day}${modifier}`;
    }
    if (startValue === '*' && endValue) throw new TypeError('Invalid Quartz day of week range');
    const start = startValue === '*' ? 0 : quartzWeekdayNumber(startValue!);
    const end = endValue ? quartzWeekdayNumber(endValue) : stepValue || startValue === '*' ? 6 : start;
    const step = stepValue === undefined ? 1 : Number(stepValue);
    if (!Number.isSafeInteger(step) || step < 1 || step > 7) throw new TypeError('Invalid Quartz weekday increment');
    const span = (end - start + 7) % 7;
    for (let offset = 0; offset <= span; offset += step) days.add((start + offset) % 7);
  }
  return [...days].sort((a, b) => a - b).join(',');
}

function quartzWeekdayNumber(value: string): number {
  const named = quartzWeekdays.indexOf(value);
  if (named >= 0) return named;
  if (/^[1-7]$/u.test(value)) return Number(value) - 1;
  throw new TypeError('Invalid Quartz day of week');
}
