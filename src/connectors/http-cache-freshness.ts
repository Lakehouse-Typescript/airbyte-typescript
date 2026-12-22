export interface HttpCacheTiming {
  receivedAtMs: number;
  initialAgeMs: number;
}

export function httpCacheTiming(
  headers: Headers,
  requestAtMs: number,
  receivedAtMs: number,
): HttpCacheTiming | undefined {
  const ageHeader = headers.get('age');
  const ageSeconds = ageHeader === null ? 0 : deltaSeconds(ageHeader.trim());
  if (ageSeconds === undefined) return undefined;
  const date = Date.parse(headers.get('date') ?? '');
  const apparentAge = Number.isFinite(date) ? Math.max(0, receivedAtMs - date) : 0;
  const responseDelay = Math.max(0, receivedAtMs - requestAtMs);
  return {
    receivedAtMs,
    initialAgeMs: Math.max(apparentAge, ageSeconds * 1_000 + responseDelay),
  };
}

export function httpCacheAge(timing: HttpCacheTiming, nowMs: number): number | undefined {
  if (!Number.isSafeInteger(timing.receivedAtMs) || !Number.isSafeInteger(timing.initialAgeMs)
    || timing.initialAgeMs < 0 || nowMs < timing.receivedAtMs) return undefined;
  return timing.initialAgeMs + nowMs - timing.receivedAtMs;
}

export function isHttpCacheFresh(headers: Headers, timing: HttpCacheTiming | undefined, nowMs: number): boolean {
  const directives = cacheDirectives(headers.get('cache-control'));
  if (directives === undefined || directives.some(([name]) => name === 'no-cache' || name === 'no-store')
    || headers.get('pragma')?.toLowerCase().includes('no-cache') === true
    || headers.get('vary')?.trim() === '*') return false;

  const maxAge = directives.filter(([name]) => name === 'max-age');
  const expires = headers.get('expires');
  if (maxAge.length === 0 && expires === null) {
    return !directives.some(([name]) => name === 'must-revalidate');
  }
  if (timing === undefined) return false;
  const age = httpCacheAge(timing, nowMs);
  if (age === undefined) return false;

  let lifetime: number;
  if (maxAge.length > 0) {
    if (maxAge.length !== 1) return false;
    const seconds = deltaSeconds(maxAge[0]?.[1] ?? '');
    if (seconds === undefined) return false;
    lifetime = seconds * 1_000;
  } else {
    const expiration = Date.parse(expires ?? '');
    const date = Date.parse(headers.get('date') ?? '');
    if (!Number.isFinite(expiration)) return false;
    lifetime = Math.max(0, expiration - (Number.isFinite(date) ? date : timing.receivedAtMs));
  }
  return age < lifetime;
}

function deltaSeconds(value: string): number | undefined {
  if (!/^\d+$/u.test(value)) return undefined;
  const seconds = Number(value);
  return Number.isFinite(seconds) ? Math.min(seconds, 2_147_483_648) : undefined;
}

function cacheDirectives(value: string | null): Array<[string, string | undefined]> | undefined {
  if (value === null) return [];
  const parts: string[] = [];
  let start = 0;
  let quoted = false;
  let escaped = false;
  for (let index = 0; index < value.length; index++) {
    const character = value[index];
    if (escaped) { escaped = false; continue; }
    if (quoted && character === '\\') { escaped = true; continue; }
    if (character === '"') quoted = !quoted;
    if (character === ',' && !quoted) {
      parts.push(value.slice(start, index));
      start = index + 1;
    }
  }
  if (quoted || escaped) return undefined;
  parts.push(value.slice(start));
  return parts.map((part) => {
    const equal = part.indexOf('=');
    const name = (equal < 0 ? part : part.slice(0, equal)).trim().toLowerCase();
    const raw = equal < 0 ? undefined : part.slice(equal + 1).trim();
    return [name, raw?.startsWith('"') && raw.endsWith('"') ? raw.slice(1, -1) : raw];
  });
}
