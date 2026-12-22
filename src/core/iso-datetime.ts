interface IsoDatetime {
  wholeSecondMs: number;
  fraction: string;
}

export function compareIsoDatetimes(left: string, right: string): number | undefined {
  const a = parseIsoDatetime(left);
  const b = parseIsoDatetime(right);
  if (a === undefined || b === undefined) return undefined;
  if (a.wholeSecondMs !== b.wholeSecondMs) return a.wholeSecondMs < b.wholeSecondMs ? -1 : 1;
  return a.fraction < b.fraction ? -1 : a.fraction > b.fraction ? 1 : 0;
}

export function isoDatetimeMilliseconds(value: string): number | undefined {
  const parsed = parseIsoDatetime(value);
  if (parsed === undefined) return undefined;
  // Window arithmetic uses milliseconds. Retain the available fractional part before rounding.
  return parsed.wholeSecondMs + (parsed.fraction === '' ? 0 : Number(`0.${parsed.fraction}`) * 1_000);
}

export function shiftIsoDatetimeSeconds(value: string, seconds: number): string | undefined {
  const parsed = parseIsoDatetime(value);
  if (parsed === undefined || !Number.isSafeInteger(seconds)) return undefined;
  const shifted = new Date(parsed.wholeSecondMs + seconds * 1_000);
  if (!Number.isFinite(shifted.getTime())) return undefined;
  const iso = shifted.toISOString();
  if (!/^\d{4}-/u.test(iso)) return undefined;
  const fraction = parsed.fraction.padEnd(3, '0');
  return iso.replace(/\.\d{3}Z$/u, `.${fraction}Z`);
}

export function hasInvalidIsoCalendarDate(value: string): boolean {
  const match = /^(\d{4})-(\d{2})-(\d{2})(?:$|[Tt ])/u.exec(value);
  if (match === null) return false;
  const year = Number(match[1]);
  const month = Number(match[2]);
  const day = Number(match[3]);
  const leap = year % 4 === 0 && (year % 100 !== 0 || year % 400 === 0);
  const days = [31, leap ? 29 : 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
  return month < 1 || month > 12 || day < 1 || day > (days[month - 1] ?? 0);
}

function parseIsoDatetime(value: string): IsoDatetime | undefined {
  const match = /^(\d{4}-\d{2}-\d{2})(?:[Tt ](\d{2}:\d{2})(?::(\d{2})(?:[.,](\d+))?)?(Z|[+-]\d{2}(?::?\d{2})?)?)?$/iu.exec(value);
  if (match === null || hasInvalidIsoCalendarDate(value)) return undefined;
  const fraction = (match[4] ?? '').replace(/0+$/u, '');
  if (match[2] === '24:00' && (fraction !== '' || (match[3] ?? '00') !== '00')) return undefined;
  let zone = match[5] ?? 'Z';
  if (/^[+-]\d{2}$/u.test(zone)) zone += ':00';
  else if (/^[+-]\d{4}$/u.test(zone)) zone = zone.slice(0, 3) + ':' + zone.slice(3);
  // Use UTC for timezone-free values so wall-clock ordering is independent of the host timezone.
  const wholeSecondMs = Date.parse(match[2] === undefined
    ? match[1]!
    : `${match[1]}T${match[2]}:${match[3] ?? '00'}${zone.toUpperCase()}`);
  return Number.isFinite(wholeSecondMs) ? { wholeSecondMs, fraction } : undefined;
}
