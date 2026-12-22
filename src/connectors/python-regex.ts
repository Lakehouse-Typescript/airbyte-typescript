import { ConfigurationError } from '../core/errors.js';

const WORD = '\\p{L}\\p{N}_';
const SPACE = '\\u0009-\\u000d\\u001c-\\u0020\\u0085\\u00a0\\u1680\\u2000-\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000';

function translateComplementClass(pattern: string, start: number, ascii: boolean): { source: string; end: number } | undefined {
  const word = ascii ? 'A-Za-z0-9_' : WORD;
  const space = ascii ? '\\u0009-\\u000d\\u0020' : SPACE;
  let index = start + 1;
  const negated = pattern[index] === '^';
  if (negated) index += 1;
  let ordinary = '';
  const complements: string[] = [];
  if (pattern[index] === ']') { ordinary += '\\]'; index += 1; }
  for (; index < pattern.length && pattern[index] !== ']'; index += 1) {
    const character = pattern[index]!;
    if (character === '\\' && index + 1 < pattern.length) {
      const escaped = pattern[++index]!;
      if (escaped === 'W') complements.push('[^' + word + ']');
      else if (escaped === 'S') complements.push('[^' + space + ']');
      else if (escaped === 'w') ordinary += word;
      else if (escaped === 's') ordinary += space;
      else if (escaped === 'd' && !ascii) ordinary += '\\p{Nd}';
      else if (escaped === 'D' && !ascii) ordinary += '\\P{Nd}';
      else if (escaped === 'a') ordinary += '\\x07';
      else ordinary += '\\' + escaped;
    } else if (character === '[' || character === '^' && ordinary.length === 0) ordinary += '\\' + character;
    else ordinary += character;
  }
  if (index >= pattern.length || complements.length === 0) return undefined;
  const alternatives = [...(ordinary ? ['[' + ordinary + ']'] : []), ...complements];
  const union = '(?:' + alternatives.join('|') + ')';
  return { source: negated ? '(?:(?!' + union + ')[\\s\\S])' : union, end: index };
}

function compilePattern(pattern: string, global: boolean): RegExp {
  const flags = new Set<string>();
  let remaining = pattern;
  for (;;) {
    const prefix = /^\(\?([aimsux]+)\)/u.exec(remaining);
    if (!prefix) break;
    for (const flag of prefix[1]!) flags.add(flag);
    remaining = remaining.slice(prefix[0].length);
  }
  if (flags.has('a') && flags.has('u')) throw new ConfigurationError('Conflicting regular expression flags');
  const ascii = flags.has('a');
  const word = ascii ? 'A-Za-z0-9_' : WORD;
  const space = ascii ? '\\u0009-\\u000d\\u0020' : SPACE;
  let source = '';
  let inClass = false;
  for (let index = 0; index < remaining.length; index += 1) {
    const character = remaining[index]!;
    if (character === '[' && !inClass) {
      const translated = translateComplementClass(remaining, index, ascii);
      if (translated) { source += translated.source; index = translated.end; continue; }
    }
    if (!inClass && flags.has('x')) {
      if (/\s/u.test(character)) continue;
      if (character === '#') {
        const newline = remaining.indexOf('\n', index);
        if (newline < 0) break;
        index = newline;
        continue;
      }
    }
    if (!inClass && remaining.startsWith('(?P<', index)) {
      const end = remaining.indexOf('>', index + 4);
      if (end < 0) throw new ConfigurationError('Invalid named regular expression group');
      source += '(?<' + remaining.slice(index + 4, end) + '>';
      index = end;
      continue;
    }
    if (!inClass && remaining.startsWith('(?P=', index)) {
      const end = remaining.indexOf(')', index + 4);
      if (end < 0) throw new ConfigurationError('Invalid named regular expression reference');
      source += '\\k<' + remaining.slice(index + 4, end) + '>';
      index = end;
      continue;
    }
    if (!inClass && remaining.startsWith('(?#', index)) {
      const end = remaining.indexOf(')', index + 3);
      if (end < 0) throw new ConfigurationError('Unterminated regular expression comment');
      index = end;
      continue;
    }
    if (character === '\\') {
      const escaped = remaining[++index];
      if (escaped === undefined) throw new ConfigurationError('Incomplete regular expression escape');
      if (escaped === 'w') source += inClass ? word : '[' + word + ']';
      else if (escaped === 'W' && !inClass) source += '[^' + word + ']';
      else if (escaped === 'd' && !ascii) source += '\\p{Nd}';
      else if (escaped === 'D' && !ascii) source += '\\P{Nd}';
      else if (escaped === 's') source += inClass ? space : '[' + space + ']';
      else if (escaped === 'S' && !inClass) source += '[^' + space + ']';
      else if ((escaped === 'b' || escaped === 'B') && !inClass && !ascii) {
        const boundary = '(?:(?<![' + word + '])(?=[' + word + '])|(?<=[' + word + '])(?![' + word + ']))';
        source += escaped === 'b' ? boundary : '(?!' + boundary + ')(?=[\\s\\S]|(?<=[\\s\\S]))';
      } else if (escaped === 'A' && !inClass) source += '(?<![\\s\\S])';
      else if ((escaped === 'Z' || escaped === 'z') && !inClass) source += '(?![\\s\\S])';
      else if (escaped === 'a') source += '\\x07';
      else if (escaped === 'U') {
        const digits = remaining.slice(index + 1, index + 9);
        if (!/^[\da-fA-F]{8}$/u.test(digits) || Number.parseInt(digits, 16) > 0x10ffff) {
          throw new ConfigurationError('Invalid Unicode regular expression escape');
        }
        source += '\\u{' + digits + '}';
        index += 8;
      } else if (!/[\da-zA-Z]/u.test(escaped) && !'.*+?^$()|[]{}\\/'.includes(escaped)) {
        source += inClass && escaped === '-' ? '\\-' : escaped;
      } else source += '\\' + escaped;
      continue;
    }
    if (character === '[' && !inClass) inClass = true;
    else if (character === ']' && inClass) inClass = false;
    else if (character === '[' && inClass) { source += '\\['; continue; }
    source += character;
  }
  const options = (global ? 'g' : '') + (flags.has('i') ? 'i' : '') + (flags.has('m') ? 'm' : '')
    + (flags.has('s') ? 's' : '') + 'u';
  try { return new RegExp(source, options); } catch (error) {
    throw new ConfigurationError('Invalid or unsupported regular expression', { cause: error });
  }
}

export function searchPythonRegex(value: string, pattern: string): string | null {
  const match = compilePattern(pattern, false).exec(value);
  if (!match || match.length < 2) return '';
  return match[1] ?? null;
}

type ReplacementPart = { text: string } | { group: number | string };

function replacementParts(replacement: string): ReplacementPart[] {
  const parts: ReplacementPart[] = [];
  let text = '';
  const addGroup = (group: number | string): void => {
    if (text) parts.push({ text });
    text = '';
    parts.push({ group });
  };
  const escapes: Record<string, string> = { '\\': '\\', a: '\x07', b: '\b', f: '\f', n: '\n', r: '\r', t: '\t', v: '\v' };
  for (let index = 0; index < replacement.length; index += 1) {
    const character = replacement[index]!;
    if (character !== '\\') { text += character; continue; }
    const escaped = replacement[++index];
    if (escaped === undefined) throw new ConfigurationError('Incomplete regular expression replacement escape');
    if (Object.hasOwn(escapes, escaped)) { text += escapes[escaped]; continue; }
    if (escaped === 'g' && replacement[index + 1] === '<') {
      const end = replacement.indexOf('>', index + 2);
      if (end < 0) throw new ConfigurationError('Invalid regular expression replacement reference');
      const group = replacement.slice(index + 2, end);
      if (!/^(?:\d+|[a-zA-Z_]\w*)$/u.test(group)) throw new ConfigurationError('Invalid regular expression replacement reference');
      addGroup(/^\d+$/u.test(group) ? Number(group) : group);
      index = end;
    } else if (/\d/u.test(escaped)) {
      const octal = replacement.slice(index, index + 3);
      if (escaped === '0' || /^[0-7]{3}$/u.test(octal)) {
        const match = /^[0-7]{1,3}/u.exec(replacement.slice(index))!;
        const code = Number.parseInt(match[0], 8);
        if (code > 0xff) throw new ConfigurationError('Invalid regular expression replacement octal escape');
        text += String.fromCodePoint(code);
        index += match[0].length - 1;
      } else {
        const next = replacement[index + 1];
        const digits = next !== undefined && /\d/u.test(next) ? escaped + next : escaped;
        addGroup(Number(digits));
        index += digits.length - 1;
      }
    } else if (/[a-zA-Z]/u.test(escaped)) {
      throw new ConfigurationError('Invalid regular expression replacement escape');
    } else text += '\\' + escaped;
  }
  if (text) parts.push({ text });
  return parts;
}

export function replacePythonRegex(value: string, pattern: string, replacement: string): string {
  const expression = compilePattern(pattern, true);
  const parts = replacementParts(replacement);
  const groups = new RegExp('(?:' + expression.source + ')|', expression.flags.replace('g', '')).exec('')!;
  for (const part of parts) {
    if ('text' in part || part.group === 0) continue;
    if (typeof part.group === 'number' ? part.group >= groups.length : !groups.groups || !Object.hasOwn(groups.groups, part.group)) {
      throw new ConfigurationError('Unknown regular expression group');
    }
  }
  return value.replace(expression, (match: string, ...args: unknown[]) => {
    const last = args.at(-1);
    const named = typeof last === 'object' && last !== null ? last as Record<string, string | undefined> : undefined;
    const captures = args.slice(0, named ? -3 : -2) as Array<string | undefined>;
    return parts.map((part) => {
      if ('text' in part) return part.text;
      if (part.group === 0) return match;
      if (typeof part.group === 'number') {
        if (part.group > captures.length) throw new ConfigurationError('Unknown regular expression group');
        return captures[part.group - 1] ?? '';
      }
      if (!named || !Object.hasOwn(named, part.group)) throw new ConfigurationError('Unknown regular expression group');
      return named[part.group] ?? '';
    }).join('');
  });
}
