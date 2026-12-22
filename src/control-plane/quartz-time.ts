import { CronDate } from 'cron-parser';

const hour = 3_600_000;

export function nextQuartzTime(
  after: Date,
  timeZone: string,
  nextWallTime: (after: Date) => string | undefined,
): string | undefined {
  if (timeZone === 'UTC') return nextWallTime(after);
  const offsetAt = (instant: number): number => new CronDate(instant, timeZone).getUTCOffset() * 60_000;
  const start = after.getTime();
  const offset = offsetAt(start);
  let cursor = start + offset;
  const lastYear = new CronDate(cursor, 'UTC').getFullYear() + 400;
  const futureOffset = offsetAt(start + 36 * hour);
  if (futureOffset < offset) {
    const transition = offsetTransition(start, start + 36 * hour, offsetAt);
    if (start >= transition - (offset - futureOffset)) {
      cursor = transition + futureOffset - 1;
    }
  }

  for (let attempt = 0; attempt < 1000; attempt++) {
    const wall = nextWallTime(new Date(cursor));
    if (wall === undefined) return undefined;
    const wallTime = Date.parse(wall);
    if (new CronDate(wallTime, 'UTC').getFullYear() > lastYear) return undefined;
    const matches = possibleInstants(wallTime, offsetAt);
    if (matches.length > 0) {
      const instant = Math.max(...matches);
      if (instant > start) return new Date(instant).toISOString();
      cursor = wallTime;
      continue;
    }
    let end = wallTime + hour;
    while (possibleInstants(end, offsetAt).length === 0 && end - wallTime < 48 * hour) end += hour;
    if (possibleInstants(end, offsetAt).length === 0) throw new TypeError('Quartz time zone gap could not be resolved');
    let low = wallTime;
    while (end - low > 1) {
      const middle = Math.floor((low + end) / 2);
      if (possibleInstants(middle, offsetAt).length === 0) low = middle;
      else end = middle;
    }
    cursor = end - 1;
  }
  throw new TypeError('Quartz time zone search exceeded its limit');
}

function possibleInstants(wallTime: number, offsetAt: (instant: number) => number): number[] {
  const offsets = new Set([offsetAt(wallTime - 36 * hour), offsetAt(wallTime), offsetAt(wallTime + 36 * hour)]);
  return [...offsets].map((offset) => wallTime - offset)
    .filter((instant) => instant + offsetAt(instant) === wallTime);
}

function offsetTransition(start: number, end: number, offsetAt: (instant: number) => number): number {
  const initial = offsetAt(start);
  while (end - start > 1) {
    const middle = Math.floor((start + end) / 2);
    if (offsetAt(middle) === initial) start = middle;
    else end = middle;
  }
  return end;
}
