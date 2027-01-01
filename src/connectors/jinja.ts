import { createHash, createHmac, getHashes, randomUUID } from 'node:crypto';
import { ConfigurationError } from '../core/errors.js';
import { replacePythonRegex, searchPythonRegex } from './python-regex.js';

type TokenKind = 'identifier' | 'number' | 'string' | 'symbol' | 'end';

interface Token {
  kind: TokenKind;
  value: string;
  position: number;
}

type Expression =
  | { kind: 'literal'; value: unknown }
  | { kind: 'identifier'; name: string }
  | { kind: 'array'; values: Expression[] }
  | { kind: 'object'; entries: Array<[Expression, Expression]> }
  | { kind: 'member'; object: Expression; key: string }
  | { kind: 'index'; object: Expression; key: Expression }
  | { kind: 'call'; callee: Expression; args: CallArguments }
  | { kind: 'filter'; value: Expression; name: string; args: CallArguments }
  | { kind: 'test'; value: Expression; name: string; args: CallArguments; negate: boolean }
  | { kind: 'unary'; operator: string; value: Expression }
  | { kind: 'binary'; operator: string; left: Expression; right: Expression }
  | { kind: 'compare'; left: Expression; operands: Array<{ operator: string; right: Expression }> }
  | { kind: 'conditional'; value: Expression; condition: Expression; fallback: Expression };

interface CallArguments {
  positional: Expression[];
  keywords: Record<string, Expression>;
}

interface EvaluatedArguments {
  positional: unknown[];
  keywords: Record<string, unknown>;
}

const MAX_SEQUENCE_REPETITION_LENGTH = 10_000;
const HASH_ALGORITHMS = new Set(getHashes().map((algorithm) => algorithm.toLowerCase()));

class JinjaDateTime {
  readonly epochMs: number;
  readonly microsecondRemainder: number;

  constructor(epochMs: number, readonly timeZone = 'UTC', readonly dateOnly = false, microsecondRemainder = 0) {
    if (!Number.isFinite(epochMs) || Math.abs(epochMs) > 8.64e15) throw new ConfigurationError('Invalid datetime');
    const wholeMs = Math.floor(epochMs);
    const micros = Math.round((epochMs - wholeMs) * 1000) + microsecondRemainder;
    this.epochMs = wholeMs + Math.floor(micros / 1000);
    this.microsecondRemainder = ((micros % 1000) + 1000) % 1000;
  }

  toString(): string {
    if (this.dateOnly) return formatDateTime(this, '%Y-%m-%d');
    const fraction = this.epochMs % 1000 !== 0 || this.microsecondRemainder !== 0 ? '.%f' : '';
    return formatDateTime(this, '%Y-%m-%d %H:%M:%S' + fraction + '%:z');
  }
}

class JinjaDuration {
  constructor(readonly months: number, readonly milliseconds: number, readonly years = 0) {}

  toString(): string {
    const micros = Math.round(this.milliseconds * 1000);
    const day = 86_400_000_000;
    const days = Math.floor(micros / day);
    const remainder = ((micros % day) + day) % day;
    const hours = Math.floor(remainder / 3_600_000_000);
    const minutes = Math.floor(remainder / 60_000_000) % 60;
    const seconds = Math.floor(remainder / 1_000_000) % 60;
    const fraction = remainder % 1_000_000;
    const clock = hours + ':' + String(minutes).padStart(2, '0') + ':' + String(seconds).padStart(2, '0')
      + (fraction ? '.' + String(fraction).padStart(6, '0') : '');
    const parts: string[] = [];
    if (this.years) parts.push(Math.trunc(this.years) + ' years');
    if (this.months) parts.push(Math.trunc(this.months) + (this.months <= 1 ? ' month' : ' months'));
    if (days) parts.push(days + (Math.abs(days) === 1 ? ' day' : ' days'));
    parts.push(clock);
    return parts.join(', ');
  }
}

class ExpressionParser {
  private index = 0;

  constructor(private readonly expression: string, private readonly tokens: Token[]) {}

  parse(): Expression {
    const result = this.parseConditional();
    if (!this.isEnd()) this.fail('Unexpected token ' + this.current().value);
    return result;
  }

  private parseConditional(): Expression {
    const value = this.parseOr();
    if (!this.acceptKeyword('if')) return value;
    const condition = this.parseOr();
    const fallback = this.acceptKeyword('else')
      ? this.parseConditional()
      : { kind: 'literal', value: '' } as Expression;
    return { kind: 'conditional', value, condition, fallback };
  }

  private parseOr(): Expression {
    let left = this.parseAnd();
    while (this.acceptKeyword('or')) left = { kind: 'binary', operator: 'or', left, right: this.parseAnd() };
    return left;
  }

  private parseAnd(): Expression {
    let left = this.parseNot();
    while (this.acceptKeyword('and')) left = { kind: 'binary', operator: 'and', left, right: this.parseNot() };
    return left;
  }

  private parseNot(): Expression {
    if (this.acceptKeyword('not')) return { kind: 'unary', operator: 'not', value: this.parseNot() };
    return this.parseComparison();
  }

  private parseComparison(): Expression {
    const left = this.parseAdd();
    const operands: Array<{ operator: string; right: Expression }> = [];
    for (;;) {
      if (this.acceptKeyword('not')) {
        if (!this.acceptKeyword('in')) this.fail('expected in after not');
        operands.push({ operator: 'not in', right: this.parseAdd() });
        continue;
      }
      if (this.acceptKeyword('in')) {
        operands.push({ operator: 'in', right: this.parseAdd() });
        continue;
      }
      const operator = this.current().value;
      if (['==', '!=', '>', '>=', '<', '<='].includes(operator)) {
        this.index += 1;
        operands.push({ operator, right: this.parseAdd() });
        continue;
      }
      return operands.length === 0 ? left : { kind: 'compare', left, operands };
    }
  }

  private parseConcat(): Expression {
    let left = this.parseMultiply();
    while (this.acceptSymbol('~')) left = { kind: 'binary', operator: '~', left, right: this.parseMultiply() };
    return left;
  }

  private parseAdd(): Expression {
    let left = this.parseConcat();
    while (this.isSymbol('+') || this.isSymbol('-')) {
      const operator = this.current().value;
      this.index += 1;
      left = { kind: 'binary', operator, left, right: this.parseConcat() };
    }
    return left;
  }

  private parseMultiply(): Expression {
    let left = this.parsePower();
    while (['*', '/', '//', '%'].includes(this.current().value)) {
      const operator = this.current().value;
      this.index += 1;
      left = { kind: 'binary', operator, left, right: this.parsePower() };
    }
    return left;
  }

  private parseUnary(withFilter = true): Expression {
    let value: Expression;
    if (this.isSymbol('+') || this.isSymbol('-')) {
      const operator = this.current().value;
      this.index += 1;
      value = { kind: 'unary', operator, value: this.parseUnary(false) };
    } else {
      value = this.parsePostfix();
    }
    return withFilter ? this.parseFilter(value) : value;
  }

  private parsePower(): Expression {
    let left = this.parseUnary();
    while (this.acceptSymbol('**')) left = { kind: 'binary', operator: '**', left, right: this.parseUnary() };
    return left;
  }

  private parseFilter(value: Expression): Expression {
    for (;;) {
      if (this.acceptSymbol('|')) {
        const name = this.expect('identifier', 'expected a filter name').value;
        const args = this.isSymbol('(') ? this.parseArguments() : { positional: [], keywords: {} };
        value = { kind: 'filter', value, name, args };
      } else if (this.acceptKeyword('is')) {
        const negate = this.acceptKeyword('not');
        const name = this.expect('identifier', 'expected a Jinja test name').value;
        let args: CallArguments = { positional: [], keywords: {} };
        if (this.isSymbol('(')) {
          args = this.parseArguments();
        } else {
          const next = this.current();
          if (next.kind === 'number' || next.kind === 'string' || this.isSymbol('[') || this.isSymbol('{')
            || next.kind === 'identifier' && !['and', 'or', 'else', 'if', 'is', 'not', 'in'].includes(next.value.toLowerCase())) {
            args.positional.push(this.parsePostfix());
          }
        }
        value = { kind: 'test', value, name, args, negate };
      } else {
        return value;
      }
    }
  }

  private parsePostfix(): Expression {
    let value = this.parsePrimary();
    for (;;) {
      if (this.acceptSymbol('.')) {
        value = { kind: 'member', object: value, key: this.expect('identifier', 'expected an attribute name').value };
      } else if (this.acceptSymbol('[')) {
        const key = this.parseConditional();
        this.expectSymbol(']');
        value = { kind: 'index', object: value, key };
      } else if (this.isSymbol('(')) {
        value = { kind: 'call', callee: value, args: this.parseArguments() };
      } else {
        return value;
      }
    }
  }

  private parsePrimary(): Expression {
    const token = this.current();
    if (token.kind === 'number') {
      this.index += 1;
      const literal = token.value.replaceAll('_', '');
      const value = Number(literal);
      const integer = /^(?:0[xob][\da-f]+|\d+)$/iu.test(literal);
      if (!Number.isFinite(value) || integer && !Number.isSafeInteger(value)) {
        throw new ConfigurationError('Manifest numeric literal exceeds the supported range at position ' + token.position);
      }
      return { kind: 'literal', value };
    }
    if (token.kind === 'string') {
      this.index += 1;
      return { kind: 'literal', value: token.value };
    }
    if (token.kind === 'identifier') {
      this.index += 1;
      const keyword = token.value.toLowerCase();
      if (keyword === 'true') return { kind: 'literal', value: true };
      if (keyword === 'false') return { kind: 'literal', value: false };
      if (keyword === 'none' || keyword === 'null') return { kind: 'literal', value: null };
      return { kind: 'identifier', name: token.value };
    }
    if (this.acceptSymbol('(')) {
      if (this.acceptSymbol(')')) return { kind: 'literal', value: [] };
      const first = this.parseConditional();
      if (!this.acceptSymbol(',')) {
        this.expectSymbol(')');
        return first;
      }
      const values = [first];
      while (!this.isSymbol(')')) {
        values.push(this.parseConditional());
        if (!this.acceptSymbol(',')) break;
      }
      this.expectSymbol(')');
      return { kind: 'array', values };
    }
    if (this.acceptSymbol('[')) {
      const values: Expression[] = [];
      while (!this.isSymbol(']')) {
        values.push(this.parseConditional());
        if (!this.acceptSymbol(',')) break;
      }
      this.expectSymbol(']');
      return { kind: 'array', values };
    }
    if (this.acceptSymbol('{')) {
      const entries: Array<[Expression, Expression]> = [];
      while (!this.isSymbol('}')) {
        const key = this.parseConditional();
        this.expectSymbol(':');
        entries.push([key, this.parseConditional()]);
        if (!this.acceptSymbol(',')) break;
      }
      this.expectSymbol('}');
      return { kind: 'object', entries };
    }
    this.fail('expected a value');
  }

  private parseArguments(): CallArguments {
    this.expectSymbol('(');
    const positional: Expression[] = [];
    const keywords = Object.create(null) as Record<string, Expression>;
    while (!this.isSymbol(')')) {
      if (this.current().kind === 'identifier' && this.peek().value === '=') {
        const name = this.current().value;
        this.index += 2;
        keywords[name] = this.parseConditional();
      } else {
        positional.push(this.parseConditional());
      }
      if (!this.acceptSymbol(',')) break;
    }
    this.expectSymbol(')');
    return { positional, keywords };
  }

  private current(): Token {
    return this.tokens[this.index] ?? { kind: 'end', value: '', position: this.expression.length };
  }

  private peek(): Token {
    return this.tokens[this.index + 1] ?? { kind: 'end', value: '', position: this.expression.length };
  }

  private isEnd(): boolean {
    return this.current().kind === 'end';
  }

  private isSymbol(value: string): boolean {
    return this.current().kind === 'symbol' && this.current().value === value;
  }

  private acceptSymbol(value: string): boolean {
    if (!this.isSymbol(value)) return false;
    this.index += 1;
    return true;
  }

  private expectSymbol(value: string): void {
    if (!this.acceptSymbol(value)) this.fail('expected ' + value);
  }

  private acceptKeyword(value: string): boolean {
    if (this.current().kind !== 'identifier' || this.current().value.toLowerCase() !== value) return false;
    this.index += 1;
    return true;
  }

  private expect(kind: TokenKind, message: string): Token {
    if (this.current().kind !== kind) this.fail(message);
    const token = this.current();
    this.index += 1;
    return token;
  }

  private fail(message: string): never {
    throw new ConfigurationError(
      'Invalid manifest expression at position ' + this.current().position + ': ' + message,
    );
  }
}

export function evaluateJinjaExpression(expression: string, scope: Record<string, unknown>): unknown {
  return evaluateExpression(new ExpressionParser(expression, tokenize(expression)).parse(), scope);
}

export function renderJinjaValue(value: unknown, scope: Record<string, unknown>): unknown {
  if (typeof value === 'string') {
    if (value.includes('{%') || value.includes('{#')) return renderedLiteral(renderTemplateBlocks(value, scope));
    if (!value.includes('{{')) return value;
    const tokens = templateTokens(value);
    const expression = tokens.filter((token) => token.startsWith('{{'));
    if (expression.length === 1 && tokens.every((token) => token === expression[0] || token.trim() === '')) {
      return templateValue(evaluateJinjaExpression(expression[0]!.slice(2, -2).trim(), scope));
    }
    return tokens.map((token) => {
      if (!token.startsWith('{{')) return token;
      const result = evaluateJinjaExpression(token.slice(2, -2).trim(), scope);
      return result === null || result === undefined ? '' : pythonString(result);
    }).join('');
  }
  if (Array.isArray(value)) return value.map((entry) => renderJinjaValue(entry, scope));
  if (isPlainObject(value)) {
    return Object.fromEntries(Object.entries(value).map(([key, entry]) => [key, renderJinjaValue(entry, scope)]));
  }
  return value;
}

export function renderJinjaMapping(value: unknown, scope: Record<string, unknown>): unknown {
  if (typeof value === 'string') {
    const rendered = /\{[{%#]/u.test(value) ? renderTemplateBlocks(value, scope, true) : value;
    return rendered.length === 0 ? null : renderedLiteral(rendered);
  }
  if (Array.isArray(value)) return value.map((entry) => renderJinjaMapping(entry, scope));
  if (isPlainObject(value)) {
    const entries: Array<[string, unknown]> = [];
    for (const [key, entry] of Object.entries(value)) {
      const renderedKey = renderJinjaMapping(key, scope);
      const renderedEntry = renderJinjaMapping(entry, scope);
      if (renderedEntry === null || renderedEntry === undefined) continue;
      if (renderedKey !== null && !['string', 'number', 'boolean'].includes(typeof renderedKey)) {
        throw new ConfigurationError('Manifest request body keys must be scalar values');
      }
      entries.push([String(renderedKey), renderedEntry]);
    }
    return Object.fromEntries(entries);
  }
  return value;
}

function renderedLiteral(value: string): unknown {
  const text = value.trim();
  if (text.startsWith('"""') && text.endsWith('"""')) return templateValue(text);
  if (!/^(?:[\[{(+'"-]|\d|True$|False$|None$)/u.test(text)) return value;
  try {
    const tokens = tokenize(text);
    if (tokens.some((token) => token.kind === 'identifier' && !['True', 'False', 'None'].includes(token.value))) return value;
    const expression = new ExpressionParser(text, tokens).parse();
    const literal = (entry: Expression): boolean => {
      if (entry.kind === 'literal') return true;
      if (entry.kind === 'array') return entry.values.every(literal);
      if (entry.kind === 'object') return entry.entries.every(([key, item]) => literal(key) && literal(item));
      return entry.kind === 'unary' && ['+', '-'].includes(entry.operator)
        && entry.value.kind === 'literal' && typeof entry.value.value === 'number';
    };
    return literal(expression) ? evaluateExpression(expression, {}) : value;
  } catch {
    return value;
  }
}

function templateTokens(template: string): string[] {
  const tokens: string[] = [];
  let start = 0;
  while (start < template.length) {
    const marker = /\{[{%#]/gu;
    marker.lastIndex = start;
    const match = marker.exec(template);
    if (match === null) { tokens.push(template.slice(start)); break; }
    const opening = match[0];
    let position = match.index + 2;
    const control = template[position];
    const trimBefore = control === '-';
    if (trimBefore || control === '+' && opening !== '{{') position++;
    const literal = template.slice(start, match.index);
    const before = trimBefore ? literal.replace(/\s+$/u, '') : literal;
    if (before) tokens.push(before);
    const contentStart = position;
    const end = opening === '{{' ? '}}' : opening === '{%' ? '%}' : '#}';
    let quote = '';
    let braces = 0;
    for (; position < template.length; position++) {
      const character = template[position]!;
      if (opening === '{#') {
        if (template.startsWith(end, position)) break;
      } else if (quote) {
        if (character === '\\') position++;
        else if (character === quote) quote = '';
      } else if (character === "'" || character === '"') quote = character;
      else if (braces === 0 && template.startsWith(end, position)) break;
      else if (character === '{') braces++;
      else if (character === '}' && braces > 0) braces--;
    }
    if (position >= template.length) throw new ConfigurationError('Unclosed manifest template expression');
    const closingControl = template[position - 1];
    const trimAfter = closingControl === '-';
    const contentEnd = trimAfter || closingControl === '+' && opening !== '{{'
      ? position - 1 : position;
    const content = template.slice(contentStart, contentEnd);
    start = position + 2;
    if (trimAfter) start += /^\s*/u.exec(template.slice(start))![0].length;
    if (opening === '{#') continue;
    tokens.push(opening + content + end);
    if (opening === '{%' && content.trim() === 'raw') {
      const rawEnd = /\{%[+-]?\s*endraw\s*[+-]?%\}/gu;
      rawEnd.lastIndex = start;
      const closing = rawEnd.exec(template);
      if (closing === null) throw new ConfigurationError('Unclosed manifest raw block');
      let raw = template.slice(start, closing.index);
      if (closing[0].startsWith('{%-')) raw = raw.replace(/\s+$/u, '');
      if (raw) tokens.push(raw);
      tokens.push('{% endraw %}');
      start = rawEnd.lastIndex;
      if (closing[0].endsWith('-%}')) start += /^\s*/u.exec(template.slice(start))![0].length;
    }
  }
  return tokens;
}

type TemplateNode =
  | { kind: 'text'; value: string }
  | { kind: 'expression'; value: string }
  | { kind: 'set'; target: string; value: string }
  | { kind: 'if'; branches: Array<{ condition?: string; body: TemplateNode[] }> }
  | { kind: 'for'; targets: string[]; expression: string; condition?: string; body: TemplateNode[]; emptyBody: TemplateNode[] };

function blockTag(token: string): string {
  const tag = token.slice(2, -2).trim();
  return /^(?:if|elif|else|for)(?:\s|:|$)/u.test(tag) ? tag.replace(/:\s*$/u, '').trimEnd() : tag;
}

function renderTemplateBlocks(template: string, scope: Record<string, unknown>, pythonNull = false): string {
  const tokens = templateTokens(template);
  let index = 0;
  const parse = (end: string[]): TemplateNode[] => {
    const nodes: TemplateNode[] = [];
    while (index < tokens.length) {
      const token = tokens[index]!;
      if (token.startsWith('{%')) {
        const tag = blockTag(token);
        const command = tag.split(/\s/u, 1)[0]!;
        if (end.includes(command)) break;
        index++;
        const set = /^set\s+([\w.]+)\s*=\s*([\s\S]+)$/u.exec(tag);
        if (command === 'raw') {
          let value = '';
          while (index < tokens.length && !/^\{%\s*endraw\s*%\}$/u.test(tokens[index]!.trim())) value += tokens[index++]!;
          if (index === tokens.length) throw new ConfigurationError('Unclosed manifest raw block');
          index++;
          nodes.push({ kind: 'text', value });
        } else if (set) {
          nodes.push({ kind: 'set', target: set[1]!, value: set[2]! });
        } else if (command === 'if') {
          const branches: Array<{ condition?: string; body: TemplateNode[] }> = [];
          let condition: string | undefined = tag.slice(2).trim();
          for (;;) {
            const body = parse(['elif', 'else', 'endif']);
            branches.push(condition === undefined ? { body } : { condition, body });
            const next = tokens[index] === undefined ? undefined : blockTag(tokens[index]!);
            if (next === 'endif') { index++; break; }
            if (next === 'else') { index++; condition = undefined; }
            else if (next?.startsWith('elif ')) { index++; condition = next.slice(5).trim(); }
            else throw new ConfigurationError('Unclosed manifest if block');
          }
          nodes.push({ kind: 'if', branches });
        } else if (command === 'for') {
          const loop = /^for\s+([\w,\s]+?)\s+in\s+([\s\S]+?)(?:\s+if\s+([\s\S]+))?$/u.exec(tag);
          if (!loop) throw new ConfigurationError('Invalid manifest for block');
          const body = parse(['else', 'endfor']);
          let emptyBody: TemplateNode[] = [];
          if (tokens[index] !== undefined && blockTag(tokens[index]!) === 'else') {
            index++;
            emptyBody = parse(['endfor']);
          }
          if (tokens[index]?.slice(2, -2).trim() !== 'endfor') throw new ConfigurationError('Unclosed manifest for block');
          index++;
          const node: TemplateNode = { kind: 'for', targets: loop[1]!.split(',').map((key) => key.trim()), expression: loop[2]!, body, emptyBody };
          if (loop[3] !== undefined) node.condition = loop[3];
          nodes.push(node);
        } else throw new ConfigurationError('Unsupported manifest block ' + command);
      } else {
        index++;
        nodes.push(token.startsWith('{{')
          ? { kind: 'expression', value: token.slice(2, -2).trim() }
          : { kind: 'text', value: token });
      }
    }
    return nodes;
  };
  const localScope = (parent: Record<string, unknown>): Record<string, unknown> =>
    Object.defineProperties({}, Object.getOwnPropertyDescriptors(parent)) as Record<string, unknown>;
  const render = (nodes: TemplateNode[], local: Record<string, unknown>): string => {
    let result = '';
    for (const node of nodes) {
      if (node.kind === 'text') result += node.value;
      else if (node.kind === 'expression') {
        const value = evaluateJinjaExpression(node.value, local);
        result += value === undefined ? '' : value === null && !pythonNull ? '' : pythonString(value);
      } else if (node.kind === 'set') {
        const value = evaluateJinjaExpression(node.value, local);
        const [name, field] = node.target.split('.');
        if (field === undefined) Object.defineProperty(local, name!, { value, configurable: true, enumerable: true, writable: true });
        else {
          const object = local[name!];
          if (!isPlainObject(object)) throw new ConfigurationError('Manifest set target must be an object');
          Object.defineProperty(object, field, { value, configurable: true, enumerable: true, writable: true });
        }
      } else if (node.kind === 'if') {
        const branch = node.branches.find((entry) => entry.condition === undefined || jinjaTruthy(evaluateJinjaExpression(entry.condition, local)));
        if (branch) result += render(branch.body, local);
      } else {
        const value = evaluateJinjaExpression(node.expression, local);
        const entries = Array.isArray(value) ? value : typeof value === 'string' ? [...value] : isPlainObject(value) ? Object.keys(value) : [];
        const iterations = entries.map((entry) => {
          const child = localScope(local);
          const values = node.targets.length === 1 ? [entry]
            : Array.isArray(entry) ? entry
              : typeof entry === 'string' ? [...entry]
                : isPlainObject(entry) ? Object.keys(entry) : undefined;
          if (values === undefined || values.length !== node.targets.length) {
            throw new ConfigurationError('Manifest for block cannot unpack the loop value');
          }
          node.targets.forEach((key, position) => Object.defineProperty(child, key, { value: values[position], configurable: true, enumerable: true, writable: true }));
          return child;
        }).filter((child) => node.condition === undefined || jinjaTruthy(evaluateJinjaExpression(node.condition, child)));
        if (iterations.length === 0) result += render(node.emptyBody, local);
        iterations.forEach((child, position) => {
          Object.defineProperty(child, 'loop', { value: { index: position + 1, index0: position, first: position === 0, last: position === iterations.length - 1, length: iterations.length }, configurable: true, enumerable: true });
          result += render(node.body, child);
        });
      }
    }
    return result;
  };
  return render(parse([]), localScope(scope));
}

export function jinjaTruthy(value: unknown): boolean {
  if (value === undefined || value === null || value === false || value === 0 || value === '') return false;
  if (Array.isArray(value)) return value.length > 0;
  if (isPlainObject(value)) return Object.keys(value).length > 0;
  return true;
}

function tokenize(expression: string): Token[] {
  const result: Token[] = [];
  let index = 0;
  while (index < expression.length) {
    const character = expression[index]!;
    if (/\s/u.test(character)) {
      index += 1;
      continue;
    }
    const number = /^(?:\d(?:_?\d)*(?:\.\d(?:_?\d)*)?[eE][+-]?\d(?:_?\d)*|\d(?:_?\d)*\.\d(?:_?\d)*|0[bB](?:_?[01])+|0[oO](?:_?[0-7])+|0[xX](?:_?[\da-fA-F])+|[1-9](?:_?\d)*|0(?:_?0)*)/u.exec(expression.slice(index));
    if (number?.[0]) {
      result.push({ kind: 'number', value: number[0], position: index });
      index += number[0].length;
      continue;
    }
    if (character === '\'' || character === '"') {
      const start = index;
      index += 1;
      let value = '';
      let closed = false;
      while (index < expression.length) {
        const current = expression[index++]!;
        if (current === character) {
          closed = true;
          break;
        }
        if (current === '\\' && index < expression.length) {
          const escaped = expression[index++]!;
          const escapes: Record<string, string> = {
            a: '\x07', b: '\b', f: '\f', n: '\n', r: '\r', t: '\t', v: '\v', '\\': '\\', '\'': '\'', '"': '"',
          };
          if (Object.hasOwn(escapes, escaped)) {
            value += escapes[escaped];
          } else if (escaped === 'x' || escaped === 'u' || escaped === 'U') {
            const length = escaped === 'x' ? 2 : escaped === 'u' ? 4 : 8;
            const digits = expression.slice(index, index + length);
            if (digits.length !== length || !/^[\da-f]+$/iu.test(digits) || Number.parseInt(digits, 16) > 0x10ffff) {
              throw new ConfigurationError('Invalid Unicode escape in manifest expression at position ' + (index - 2));
            }
            value += String.fromCodePoint(Number.parseInt(digits, 16));
            index += length;
          } else if (/^[0-7]$/u.test(escaped)) {
            let digits = escaped;
            while (digits.length < 3 && index < expression.length && /[0-7]/u.test(expression[index]!)) {
              digits += expression[index++];
            }
            value += String.fromCodePoint(Number.parseInt(digits, 8));
          } else if (escaped === '\n' || escaped === '\r') {
            if (escaped === '\r' && expression[index] === '\n') index += 1;
          } else {
            value += '\\' + escaped;
          }
        } else {
          value += current;
        }
      }
      if (!closed) throw new ConfigurationError('Unterminated string in manifest expression at position ' + start);
      result.push({ kind: 'string', value, position: start });
      continue;
    }
    const identifier = /^[A-Za-z_$][\w$]*/u.exec(expression.slice(index));
    if (identifier?.[0]) {
      result.push({ kind: 'identifier', value: identifier[0], position: index });
      index += identifier[0].length;
      continue;
    }
    const operator = ['**', '//', '==', '!=', '>=', '<='].find((candidate) => expression.startsWith(candidate, index));
    if (operator !== undefined) {
      result.push({ kind: 'symbol', value: operator, position: index });
      index += operator.length;
      continue;
    }
    if ('+-*/%~<>()[]{}:,.|='.includes(character)) {
      result.push({ kind: 'symbol', value: character, position: index });
      index += 1;
      continue;
    }
    throw new ConfigurationError('Unsupported character in manifest expression at position ' + index);
  }
  result.push({ kind: 'end', value: '', position: expression.length });
  return result;
}

function evaluateExpression(expression: Expression, scope: Record<string, unknown>): unknown {
  switch (expression.kind) {
    case 'literal':
      return expression.value;
    case 'identifier':
      if ((expression.name === 'stream_interval' || expression.name === 'stream_partition')
        && Object.hasOwn(scope, 'stream_slice')) {
        return scope.stream_slice;
      }
      if (!Object.hasOwn(scope, expression.name)) {
        throw new ConfigurationError('Unsupported manifest expression root ' + expression.name);
      }
      return scope[expression.name];
    case 'array':
      return expression.values.map((value) => evaluateExpression(value, scope));
    case 'object':
      return Object.fromEntries(expression.entries.map(([key, value]) => [
        pythonString(evaluateExpression(key, scope)),
        evaluateExpression(value, scope),
      ]));
    case 'member':
      return getMember(evaluateExpression(expression.object, scope), expression.key);
    case 'index':
      return getIndex(evaluateExpression(expression.object, scope), evaluateExpression(expression.key, scope));
    case 'call':
      return evaluateCall(expression, scope);
    case 'filter':
      return applyFilter(
        expression.name,
        evaluateExpression(expression.value, scope),
        evaluateArguments(expression.args, scope),
      );
    case 'test': {
      const matches = applyTest(
        expression.name,
        evaluateExpression(expression.value, scope),
        evaluateArguments(expression.args, scope),
      );
      return expression.negate ? !matches : matches;
    }
    case 'unary': {
      const value = evaluateExpression(expression.value, scope);
      if (expression.operator === 'not') return !jinjaTruthy(value);
      const numeric = numericValue(value);
      return expression.operator === '-' ? -numeric : numeric;
    }
    case 'compare': {
      let left = evaluateExpression(expression.left, scope);
      for (const operand of expression.operands) {
        const right = evaluateExpression(operand.right, scope);
        if (evaluateBinary(operand.operator, left, right) !== true) return false;
        left = right;
      }
      return true;
    }
    case 'binary':
      if (expression.operator === 'and') {
        const left = evaluateExpression(expression.left, scope);
        return jinjaTruthy(left) ? evaluateExpression(expression.right, scope) : left;
      }
      if (expression.operator === 'or') {
        const left = evaluateExpression(expression.left, scope);
        return jinjaTruthy(left) ? left : evaluateExpression(expression.right, scope);
      }
      return evaluateBinary(
        expression.operator,
        evaluateExpression(expression.left, scope),
        evaluateExpression(expression.right, scope),
      );
    case 'conditional':
      return jinjaTruthy(evaluateExpression(expression.condition, scope))
        ? evaluateExpression(expression.value, scope)
        : evaluateExpression(expression.fallback, scope);
  }
}

function evaluateArguments(args: CallArguments, scope: Record<string, unknown>): EvaluatedArguments {
  return {
    positional: args.positional.map((value) => evaluateExpression(value, scope)),
    keywords: Object.fromEntries(Object.entries(args.keywords).map(([name, value]) => [
      name,
      evaluateExpression(value, scope),
    ])),
  };
}

function evaluateCall(expression: Extract<Expression, { kind: 'call' }>, scope: Record<string, unknown>): unknown {
  const args = evaluateArguments(expression.args, scope);
  if (expression.callee.kind === 'identifier') return callMacro(expression.callee.name, args);
  if (expression.callee.kind === 'member') {
    return callMethod(evaluateExpression(expression.callee.object, scope), expression.callee.key, args);
  }
  throw new ConfigurationError('Manifest expressions can call only Airbyte macros and approved value methods');
}

function getMember(value: unknown, key: string): unknown {
  if (value instanceof JinjaDateTime) {
    const parts = dateParts(value);
    if (key === 'year') return parts.year;
    if (key === 'month') return parts.month;
    if (key === 'day') return parts.day;
    if (key === 'hour') return parts.hour;
    if (key === 'minute') return parts.minute;
    if (key === 'second') return parts.second;
    if (key === 'microsecond') return parts.millisecond * 1000 + value.microsecondRemainder;
    if (key === 'tzinfo') return value.timeZone;
  }
  if (value instanceof JinjaDuration) {
    if (key === 'years' && (value.years || value.months)) return value.years;
    if (key === 'months' && (value.years || value.months)) return value.months;
    const microseconds = Math.round(value.milliseconds * 1000);
    const day = 86_400_000_000;
    const remainder = ((microseconds % day) + day) % day;
    if (key === 'days') return Math.floor(microseconds / day);
    if (key === 'seconds') return Math.floor(remainder / 1_000_000);
    if (key === 'microseconds') return remainder % 1_000_000;
  }
  if (Array.isArray(value)) {
    if (key === 'length') return value.length;
    const index = Number(key);
    return Number.isInteger(index) ? value[index < 0 ? value.length + index : index] : undefined;
  }
  if (typeof value === 'string' && key === 'length') return [...value].length;
  if (isPlainObject(value) && Object.hasOwn(value, key)) return value[key];
  return undefined;
}

function getIndex(value: unknown, key: unknown): unknown {
  if (Array.isArray(value)) {
    const index = typeof key === 'number' ? key : typeof key === 'string' ? Number(key) : Number.NaN;
    return Number.isInteger(index) ? value[index < 0 ? value.length + index : index] : undefined;
  }
  if (typeof value === 'string') {
    const index = typeof key === 'number' ? key : typeof key === 'string' ? Number(key) : Number.NaN;
    const characters = [...value];
    if (Number.isInteger(index)) return characters[index < 0 ? characters.length + index : index];
  }
  if (isPlainObject(value)) return Object.hasOwn(value, String(key)) ? value[String(key)] : undefined;
  return undefined;
}

function getAttribute(value: unknown, attribute: unknown, fallback?: unknown): unknown {
  if (attribute === undefined || attribute === null) return value;
  let parts: Array<string | number>;
  if (typeof attribute === 'string') {
    parts = attribute.split('.').map((part) => /^\d+$/u.test(part) ? Number(part) : part);
  } else if (typeof attribute === 'number' && Number.isInteger(attribute)) {
    parts = [attribute];
  } else {
    throw new ConfigurationError('Manifest attribute must be a string or integer');
  }
  let current = value;
  for (const part of parts) {
    current = getIndex(current, part);
    if (current === undefined && fallback !== undefined && fallback !== null) current = fallback;
  }
  return current;
}

function iterableValues(value: unknown, filter: string): unknown[] {
  if (Array.isArray(value)) return value;
  if (typeof value === 'string') return [...value];
  if (isPlainObject(value)) return Object.keys(value);
  throw new ConfigurationError('Manifest ' + filter + ' filter requires an iterable');
}

function callMethod(value: unknown, name: string, args: EvaluatedArguments): unknown {
  const positional = args.positional;
  if (value instanceof JinjaDateTime) {
    if (name === 'strftime') return formatDateTime(value, requiredString(positional[0], 'strftime format'));
    if (name === 'timestamp') return value.epochMs / 1000 + value.microsecondRemainder / 1_000_000;
    if (name === 'isoformat') {
      if (value.dateOnly) return value.toString();
      const separator = requiredString(positional[0] ?? args.keywords.sep ?? 'T', name);
      if ([...separator].length !== 1) throw new ConfigurationError('Manifest isoformat requires a single separator');
      const timespec = positional[1] ?? args.keywords.timespec ?? 'auto';
      const formats: Record<string, string> = { hours: '%H', minutes: '%H:%M', seconds: '%H:%M:%S',
        milliseconds: '%H:%M:%S.%_ms', microseconds: '%H:%M:%S.%f' };
      const auto = value.epochMs % 1000 !== 0 || value.microsecondRemainder !== 0 ? '%H:%M:%S.%f' : '%H:%M:%S';
      const timeFormat = timespec === 'auto' ? auto : typeof timespec === 'string' ? formats[timespec] : undefined;
      if (timeFormat === undefined) throw new ConfigurationError('Invalid manifest isoformat timespec');
      return formatDateTime(value, '%Y-%m-%d') + separator + formatDateTime(value, timeFormat + '%:z');
    }
    if (name === 'date') {
      const parts = dateParts(value);
      return new JinjaDateTime(utcMilliseconds(parts.year, parts.month, parts.day), 'UTC', true);
    }
    if (name === 'weekday') return (dateParts(value).weekday + 6) % 7;
  }
  if (value instanceof JinjaDuration && name === 'total_seconds') return value.milliseconds / 1000;
  if (isPlainObject(value)) {
    if (name === 'get') return Object.hasOwn(value, String(positional[0])) ? value[String(positional[0])] : positional[1];
    if (name === 'keys') return Object.keys(value);
    if (name === 'values') return Object.values(value);
    if (name === 'items') return Object.entries(value);
    if (name === 'copy') return { ...value };
    if (name === 'update') {
      if (positional.length > 1) throw new ConfigurationError('Manifest update accepts at most one positional argument');
      const source = positional[0];
      let entries: Array<[string, unknown]> = [];
      if (isPlainObject(source)) entries = Object.entries(source);
      else if (Array.isArray(source)) {
        entries = source.map((entry: unknown) => {
          if (!Array.isArray(entry) || entry.length !== 2) {
            throw new ConfigurationError('Manifest update requires key-value pairs');
          }
          return [pythonString(entry[0]), entry[1]];
        });
      } else if (source !== undefined) throw new ConfigurationError('Manifest update requires a mapping or key-value pairs');
      for (const [key, entry] of [...entries, ...Object.entries(args.keywords)]) {
        Object.defineProperty(value, key, { value: entry, enumerable: true, configurable: true, writable: true });
      }
      return null;
    }
  }
  if (Array.isArray(value)) {
    if (name === 'append') {
      if (positional.length !== 1 || Object.keys(args.keywords).length !== 0) {
        throw new ConfigurationError('Manifest append requires one positional argument');
      }
      value.push(positional[0]);
      return null;
    }
    if (name === 'count') return value.filter((entry) => deepEqual(entry, positional[0])).length;
    if (name === 'index') {
      const index = value.findIndex((entry) => deepEqual(entry, positional[0]));
      if (index < 0) throw new ConfigurationError('list.index value was not found');
      return index;
    }
    if (name === 'copy') return [...value];
  }
  if (typeof value === 'string') {
    const text = value;
    if (name === 'join') {
      if (positional.length !== 1 || Object.keys(args.keywords).length !== 0) {
        throw new ConfigurationError('Manifest join requires one positional argument');
      }
      const values = iterableValues(positional[0], name);
      if (!values.every((entry): entry is string => typeof entry === 'string')) {
        throw new ConfigurationError('Manifest join requires string values');
      }
      return values.join(text);
    }
    if (name === 'format') return formatPythonString(text, args);
    if (name === 'lower') return text.toLowerCase();
    if (name === 'upper') return text.toUpperCase();
    if (name === 'trim') return text.trim();
    if (name === 'strip' || name === 'lstrip' || name === 'rstrip') {
      const chars = positional[0];
      if (chars == null) return name === 'lstrip' ? text.trimStart() : name === 'rstrip' ? text.trimEnd() : text.trim();
      const allowed = new Set(requiredString(chars, name));
      const points = Array.from(text);
      let start = 0;
      let end = points.length;
      if (name !== 'rstrip') while (start < end && allowed.has(points[start]!)) start++;
      if (name !== 'lstrip') while (end > start && allowed.has(points[end - 1]!)) end--;
      return points.slice(start, end).join('');
    }
    if (name === 'startswith') return text.startsWith(requiredString(positional[0], name));
    if (name === 'endswith') return text.endsWith(requiredString(positional[0], name));
    if (name === 'split') return splitString(text, args);
    if (name === 'replace') return replaceString(text, requiredString(positional[0], name), requiredString(positional[1], name), positional[2]);
    if (name === 'find') return text.indexOf(requiredString(positional[0], name));
    if (name === 'count') return countSubstring(text, requiredString(positional[0], name));
    if (name === 'title') return pythonTitle(text);
    if (name === 'capitalize') return capitalizeString(text);
  }
  throw new ConfigurationError('Unsupported manifest method ' + name);
}

function splitString(text: string, args: EvaluatedArguments): string[] {
  const { positional, keywords } = args;
  const separator = positional.length ? positional[0] : keywords.sep;
  const limit = positional.length > 1 ? positional[1] : keywords.maxsplit ?? -1;
  if (typeof limit !== 'number' || !Number.isSafeInteger(limit)) throw new ConfigurationError('split requires an integer maxsplit');
  const parts: string[] = [];
  if (separator == null) {
    for (const match of text.matchAll(/\S+/gu)) {
      if (parts.length === limit) {
        parts.push(text.slice(match.index));
        break;
      }
      parts.push(match[0]);
    }
    return parts;
  }
  const sep = requiredString(separator, 'split');
  if (!sep) throw new ConfigurationError('split requires a nonempty separator');
  let start = 0;
  while (parts.length !== limit) {
    const index = text.indexOf(sep, start);
    if (index < 0) break;
    parts.push(text.slice(start, index));
    start = index + sep.length;
  }
  parts.push(text.slice(start));
  return parts;
}

function formatPythonString(template: string, args: EvaluatedArguments): string {
  let nextIndex = 0;
  let numbering: 'automatic' | 'manual' | undefined;
  const fail = (): never => { throw new ConfigurationError('Invalid manifest string format'); };
  const render = (format: string, nested: boolean): string => {
    let result = '';
    for (let index = 0; index < format.length;) {
      const character = format[index]!;
      if ((character === '{' || character === '}') && format[index + 1] === character) {
        result += character;
        index += 2;
        continue;
      }
      if (character === '}') return fail();
      if (character !== '{') {
        result += character;
        index++;
        continue;
      }
      let end = index + 1;
      let depth = 0;
      for (; end < format.length; end++) {
        if (format[end] === '{') depth++;
        else if (format[end] === '}' && depth-- === 0) break;
      }
      if (end === format.length) return fail();
      const field = format.slice(index + 1, end);
      let position = 0;
      while (position < field.length && !'.[!:'.includes(field[position]!)) position++;
      const root = field.slice(0, position);
      let value: unknown;
      if (root === '' || /^\d+$/u.test(root)) {
        const mode = root === '' ? 'automatic' : 'manual';
        if (numbering !== undefined && numbering !== mode) return fail();
        numbering = mode;
        const argument = root === '' ? nextIndex++ : Number(root);
        if (!Number.isSafeInteger(argument) || argument >= args.positional.length) return fail();
        value = args.positional[argument];
      } else {
        if (!Object.hasOwn(args.keywords, root)) return fail();
        value = args.keywords[root];
      }
      while (field[position] === '.' || field[position] === '[') {
        if (field[position] === '.') {
          const attribute = /^\.([^.[\]!:]+)/u.exec(field.slice(position));
          if (!attribute || attribute[1]!.startsWith('_') || attribute[1] === 'constructor' || attribute[1] === 'prototype') return fail();
          value = getMember(value, attribute[1]!);
          position += attribute[0].length;
        } else {
          const item = /^\[([^\]]+)\]/u.exec(field.slice(position));
          if (!item) return fail();
          if ((Array.isArray(value) || typeof value === 'string') && !/^\d+$/u.test(item[1]!)) return fail();
          value = getIndex(value, /^\d+$/u.test(item[1]!) ? Number(item[1]) : item[1]);
          position += item[0].length;
        }
        if (value === undefined) return fail();
      }
      let conversion: string | undefined;
      if (field[position] === '!') {
        conversion = field[position + 1];
        if (conversion === undefined || !['s', 'r', 'a'].includes(conversion)) return fail();
        position += 2;
      }
      let specification = '';
      if (field[position] === ':') {
        specification = field.slice(position + 1);
        if (specification.includes('{') || specification.includes('}')) {
          if (!nested) return fail();
          specification = render(specification, false);
        }
        position = field.length;
      }
      if (position !== field.length) return fail();
      if (conversion !== undefined) {
        value = conversion === 's' ? pythonString(value) : pythonRepr(value);
        if (conversion === 'a') {
          value = String(value).replace(/[^\x00-\x7f]/gu, (character) => {
            const code = character.codePointAt(0)!;
            const width = code <= 0xff ? 2 : code <= 0xffff ? 4 : 8;
            return (width === 2 ? '\\x' : width === 4 ? '\\u' : '\\U') + code.toString(16).padStart(width, '0');
          });
        }
      }
      result += formatPythonValue(value, specification);
      if (result.length > MAX_SEQUENCE_REPETITION_LENGTH) return fail();
      index = end + 1;
    }
    return result;
  };
  return render(template, true);
}

function formatPythonValue(value: unknown, specification: string): string {
  if (!specification) return pythonString(value);
  const parts = /^(?:(.)([<>=^])|([<>=^]))?([+\- ])?(z)?(#)?(0)?(\d+)?([,_])?(?:\.(\d+))?([bcdeEfFgGnosxX%])?$/su.exec(specification);
  const fail = (): never => { throw new ConfigurationError('Invalid manifest format specification ' + specification); };
  if (!parts) return fail();
  const [, fillValue, pairedAlign, alignValue, sign, normalizeZero, alternate, zero, widthValue, grouping, precisionValue, type] = parts;
  const width = Number(widthValue ?? 0);
  const precision = precisionValue === undefined ? undefined : Number(precisionValue);
  if (!Number.isSafeInteger(width) || width > MAX_SEQUENCE_REPETITION_LENGTH
    || precision !== undefined && (!Number.isSafeInteger(precision) || precision > MAX_SEQUENCE_REPETITION_LENGTH)) return fail();
  const numeric = typeof value === 'number' || typeof value === 'boolean';
  const align = pairedAlign ?? alignValue ?? (numeric ? zero ? '=' : '>' : '<');
  const fill = fillValue ?? (zero ? '0' : ' ');
  let prefix = '';
  let text: string;
  if (!numeric) {
    if (sign || normalizeZero || alternate || grouping || align === '=' || type !== undefined && type !== 's') return fail();
    if (typeof value !== 'string') return fail();
    text = precision === undefined ? value : [...value].slice(0, precision).join('');
  } else {
    const number = Number(value);
    if (!Number.isFinite(number)) return fail();
    const negative = number < 0 || Object.is(number, -0);
    prefix = negative ? '-' : sign === '+' ? '+' : sign === ' ' ? ' ' : '';
    const magnitude = Math.abs(number);
    if (type === 'n' && grouping) return fail();
    const integer = Number.isSafeInteger(number) && !Object.is(number, -0);
    const kind = type === 'n' && integer ? 'd' : type ?? (integer ? 'd' : 'g');
    let groupSize = 3;
    let integerPattern = /^\d+/u;
    if (type === undefined && !integer) {
      text = defaultFloatDecimal(magnitude, precision, Boolean(alternate));
      if (normalizeZero && prefix === '-' && /^0*(?:\.0*)?(?:e[+-]\d+)?$/iu.test(text)) {
        prefix = sign === '+' ? '+' : sign === ' ' ? ' ' : '';
      }
    } else if (['b', 'c', 'd', 'o', 'x', 'X'].includes(kind)) {
      if (!Number.isSafeInteger(number) || Object.is(number, -0) || precision !== undefined || normalizeZero) return fail();
      if (kind === 'c') {
        if (sign || alternate || grouping || number < 0 || number > 0x10ffff) return fail();
        text = String.fromCodePoint(number);
      } else {
        const base = kind === 'b' ? 2 : kind === 'o' ? 8 : kind === 'd' ? 10 : 16;
        if (grouping === ',' && base !== 10) return fail();
        text = magnitude.toString(base);
        if (kind === 'X') text = text.toUpperCase();
        if (alternate && base !== 10) prefix += kind === 'X' ? '0X' : base === 16 ? '0x' : base === 8 ? '0o' : '0b';
        if (base !== 10) {
          groupSize = 4;
          integerPattern = /^[\da-f]+/iu;
        }
      }
    } else {
      if (!['e', 'E', 'f', 'F', 'g', 'G', 'n', '%'].includes(kind)) return fail();
      if (precision !== undefined && precision > 100) return fail();
      const digits = precision ?? 6;
      const amount = kind === '%' ? magnitude * 100 : magnitude;
      if (!Number.isFinite(amount)) text = 'inf';
      else if (kind === 'e' || kind === 'E') text = scientificDecimal(amount, digits, Boolean(alternate));
      else if (kind === 'f' || kind === 'F' || kind === '%') text = fixedDecimal(amount, digits, Boolean(alternate));
      else {
        text = generalDecimal(amount, Math.max(1, digits), Boolean(alternate));
      }
      if (normalizeZero && prefix === '-' && /^0*(?:\.0*)?(?:e[+-]\d+)?$/iu.test(text)) {
        prefix = sign === '+' ? '+' : sign === ' ' ? ' ' : '';
      }
      if (kind === 'E' || kind === 'F' || kind === 'G') text = text.toUpperCase();
      if (kind === '%') text += '%';
    }
    if (grouping) {
      const whole = integerPattern.exec(text)?.[0];
      if (whole !== undefined) {
        const suffix = text.slice(whole.length);
        let digits = whole;
        const group = (part: string): string => part.replace(
          groupSize === 3 ? /\B(?=(?:\d{3})+$)/gu : /\B(?=(?:[\da-f]{4})+$)/giu, grouping,
        );
        if (align === '=' && fill === '0') {
          const required = width - prefix.length - suffix.length;
          let low = digits.length;
          let high = Math.max(low, required);
          while (low < high) {
            const middle = Math.floor((low + high) / 2);
            const groupedLength = middle + Math.floor((middle - 1) / groupSize);
            if (groupedLength >= required) high = middle;
            else low = middle + 1;
          }
          digits = digits.padStart(low, '0');
        }
        text = group(digits) + suffix;
      }
    }
  }
  const padding = Math.max(0, width - [...(prefix + text)].length);
  if (align === '=') return prefix + fill.repeat(padding) + text;
  if (align === '>') return fill.repeat(padding) + prefix + text;
  if (align === '^') {
    const left = Math.floor(padding / 2);
    return fill.repeat(left) + prefix + text + fill.repeat(padding - left);
  }
  return prefix + text + fill.repeat(padding);
}

function decimalFraction(value: number): [bigint, bigint] {
  const view = new DataView(new ArrayBuffer(8));
  view.setFloat64(0, value);
  const bits = view.getBigUint64(0);
  const exponent = Number((bits >> 52n) & 0x7ffn);
  const fraction = bits & ((1n << 52n) - 1n);
  const mantissa = exponent === 0 ? fraction : fraction + (1n << 52n);
  const power = exponent === 0 ? -1074 : exponent - 1075;
  return power >= 0 ? [mantissa << BigInt(power), 1n] : [mantissa, 1n << BigInt(-power)];
}

function roundedDecimal(value: number, places: number): bigint {
  let [numerator, denominator] = decimalFraction(value);
  if (places >= 0) numerator *= 10n ** BigInt(places);
  else denominator *= 10n ** BigInt(-places);
  let result = numerator / denominator;
  const remainder = numerator % denominator;
  if (remainder * 2n > denominator || remainder * 2n === denominator && result % 2n !== 0n) result++;
  return result;
}

function decimalExponent(value: number): number {
  if (value === 0) return 0;
  const [numerator, denominator] = decimalFraction(value);
  const compare = (power: number): boolean => power >= 0
    ? numerator >= denominator * 10n ** BigInt(power)
    : numerator * 10n ** BigInt(-power) >= denominator;
  let exponent = Math.floor(Math.log10(value));
  while (!compare(exponent)) exponent--;
  while (compare(exponent + 1)) exponent++;
  return exponent;
}

function fixedDecimal(value: number, places: number, alternate: boolean): string {
  const digits = String(roundedDecimal(value, places)).padStart(places + 1, '0');
  if (places === 0) return digits + (alternate ? '.' : '');
  return digits.slice(0, -places) + '.' + digits.slice(-places);
}

function scientificParts(value: number, places: number): [string, number] {
  let exponent = decimalExponent(value);
  let digits = roundedDecimal(value, places - exponent);
  if (digits >= 10n ** BigInt(places + 1)) {
    digits /= 10n;
    exponent++;
  }
  return [String(digits).padStart(places + 1, '0'), exponent];
}

function scientificDecimal(value: number, places: number, alternate: boolean): string {
  const [digits, exponent] = scientificParts(value, places);
  const mantissa = digits[0] + (places || alternate ? '.' + digits.slice(1) : '');
  return mantissa + 'e' + (exponent < 0 ? '-' : '+') + String(Math.abs(exponent)).padStart(2, '0');
}

function generalDecimal(value: number, precision: number, alternate: boolean): string {
  const [, exponent] = scientificParts(value, precision - 1);
  const result = exponent < -4 || exponent >= precision
    ? scientificDecimal(value, precision - 1, alternate)
    : fixedDecimal(value, Math.max(0, precision - 1 - exponent), alternate);
  return alternate ? result : result.replace(/(\.\d*?[1-9])0+(?=e|$)|\.0+(?=e|$)|\.(?=e|$)/giu, '$1');
}

function defaultFloatDecimal(value: number, precision: number | undefined, alternate: boolean): string {
  if (precision === undefined) {
    if (value === 0) return '0.0';
    const scientific = value.toExponential();
    const exponent = Number(scientific.split('e')[1]);
    if (exponent < -4 || exponent >= 16) {
      const mantissa = alternate && !scientific.includes('.') ? scientific.replace('e', '.e') : scientific;
      return mantissa.replace(/e([+-])(\d+)$/u, (_match, sign: string, digits: string) => 'e' + sign + digits.padStart(2, '0'));
    }
    const plain = String(value);
    return plain.includes('.') ? plain : plain + '.0';
  }
  const significant = Math.max(1, precision);
  const [, exponent] = scientificParts(value, significant - 1);
  const scientific = exponent < -4 || exponent >= significant - 1;
  let result = scientific
    ? scientificDecimal(value, significant - 1, alternate)
    : fixedDecimal(value, Math.max(1, significant - 1 - exponent), alternate);
  if (!alternate) result = result.replace(/(\.\d*?[1-9])0+(?=e|$)|\.0+(?=e|$)|\.(?=e|$)/giu, '$1');
  if (!scientific && !result.includes('.')) result += '.0';
  return result;
}

function evaluateBinary(operator: string, left: unknown, right: unknown): unknown {
  if (operator === '==') return deepEqual(left, right);
  if (operator === '!=') return !deepEqual(left, right);
  if (operator === 'in' || operator === 'not in') {
    const included = typeof right === 'string'
      ? right.includes(pythonString(left))
      : Array.isArray(right)
        ? right.some((entry) => deepEqual(entry, left))
        : isPlainObject(right) ? Object.hasOwn(right, pythonString(left)) : false;
    return operator === 'in' ? included : !included;
  }
  if (operator === '~') return pythonString(left) + pythonString(right);
  if (operator === '+' || operator === '-' || operator === '*') {
    const dateResult = dateArithmetic(operator, left, right);
    if (dateResult !== undefined) return dateResult;
    if (operator === '+' && typeof left === 'string' && typeof right === 'string') return left + right;
    if (operator === '+' && Array.isArray(left) && Array.isArray(right)) return [...left, ...right];
  }
  if (operator === '*' && (typeof left === 'string' || Array.isArray(left)) && typeof right === 'number') {
    return repeatSequence(left, right);
  }
  if (operator === '*' && (typeof right === 'string' || Array.isArray(right)) && typeof left === 'number') {
    return repeatSequence(right, left);
  }
  if (['<', '<=', '>', '>='].includes(operator)) {
    const compared = compareValues(left, right);
    if (operator === '<') return compared < 0;
    if (operator === '<=') return compared <= 0;
    if (operator === '>') return compared > 0;
    return compared >= 0;
  }
  const leftNumber = numericValue(left);
  const rightNumber = numericValue(right);
  let result: number;
  if (operator === '+') result = leftNumber + rightNumber;
  else if (operator === '-') result = leftNumber - rightNumber;
  else if (operator === '*') result = leftNumber * rightNumber;
  else if (operator === '/') result = leftNumber / rightNumber;
  else if (operator === '//') result = Math.floor(leftNumber / rightNumber);
  else if (operator === '%') result = ((leftNumber % rightNumber) + rightNumber) % rightNumber;
  else if (operator === '**') result = leftNumber ** rightNumber;
  else throw new ConfigurationError('Unsupported manifest operator ' + operator);
  if (!Number.isFinite(result)) throw new ConfigurationError('Manifest arithmetic must resolve to a finite number');
  return result;
}

function dateArithmetic(operator: string, left: unknown, right: unknown): unknown {
  if (operator === '+' && left instanceof JinjaDateTime && right instanceof JinjaDuration) {
    return addDuration(left, right, 1);
  }
  if (operator === '+' && left instanceof JinjaDuration && right instanceof JinjaDateTime) {
    return addDuration(right, left, 1);
  }
  if (operator === '-' && left instanceof JinjaDateTime && right instanceof JinjaDuration) {
    return addDuration(left, right, -1);
  }
  if (operator === '-' && left instanceof JinjaDateTime && right instanceof JinjaDateTime) {
    return new JinjaDuration(0, left.epochMs - right.epochMs + (left.microsecondRemainder - right.microsecondRemainder) / 1000);
  }
  if (left instanceof JinjaDuration && right instanceof JinjaDuration) {
    if (operator === '+') return new JinjaDuration(left.months + right.months, left.milliseconds + right.milliseconds, left.years + right.years);
    if (operator === '-') return new JinjaDuration(left.months - right.months, left.milliseconds - right.milliseconds, left.years - right.years);
  }
  if (operator === '*' && left instanceof JinjaDuration && typeof right === 'number') {
    return new JinjaDuration(left.months * right, left.milliseconds * right, left.years * right);
  }
  if (operator === '*' && right instanceof JinjaDuration && typeof left === 'number') {
    return new JinjaDuration(right.months * left, right.milliseconds * left, right.years * left);
  }
  return undefined;
}

function applyTest(name: string, value: unknown, args: EvaluatedArguments): boolean {
  const test = name.toLowerCase();
  if (test === 'defined') return value !== undefined;
  if (test === 'undefined') return value === undefined;
  if (test === 'none') return value === null;
  if (test === 'boolean') return typeof value === 'boolean';
  if (test === 'true') return value === true;
  if (test === 'false') return value === false;
  if (test === 'string') return typeof value === 'string';
  if (test === 'number') return typeof value === 'number' || typeof value === 'boolean';
  if (test === 'integer') return typeof value === 'number' && Number.isInteger(value);
  if (test === 'float') return typeof value === 'number' && !Number.isInteger(value);
  if (test === 'mapping') return isPlainObject(value);
  if (test === 'sequence') return typeof value === 'string' || Array.isArray(value);
  if (test === 'iterable') return typeof value === 'string' || Array.isArray(value) || isPlainObject(value);
  const numeric = typeof value === 'number' || typeof value === 'boolean' ? Number(value) : undefined;
  if (test === 'odd') return numeric !== undefined && Math.abs(numeric % 2) === 1;
  if (test === 'even') return numeric !== undefined && numeric % 2 === 0;
  if (test === 'divisibleby') {
    const divisor = args.positional[0];
    return numeric !== undefined && (typeof divisor === 'number' || typeof divisor === 'boolean')
      && Number(divisor) !== 0 && numeric % Number(divisor) === 0;
  }
  if (test === 'equalto') return deepEqual(value, args.positional[0]);
  if (test === 'sameas') return value === args.positional[0];
  if (test === 'in') return Array.isArray(args.positional[0])
    ? args.positional[0].some((entry) => deepEqual(entry, value))
    : typeof args.positional[0] === 'string' && args.positional[0].includes(pythonString(value));
  throw new ConfigurationError('Unsupported manifest test ' + name);
}

function applyFilter(name: string, value: unknown, args: EvaluatedArguments): unknown {
  name = name.toLowerCase();
  const positional = args.positional;
  switch (name) {
    case 'format': {
      const format = requiredString(value, name);
      let index = 0;
      return format.replace(/%([%rs])/gu, (_match, specifier: string) => {
        if (specifier === '%') return '%';
        if (index >= positional.length) throw new ConfigurationError('Manifest format has too few arguments');
        const argument = positional[index++];
        return specifier === 'r' ? pythonRepr(argument) : pythonString(argument);
      });
    }
    case 'string': return typeof value === 'string' ? value : '"""' + pythonJson(value) + '"""';
    case 'int': {
      const fallback = positional[0] === undefined ? args.keywords.default ?? 0 : positional[0];
      const base = positional[1] === undefined ? args.keywords.base ?? 10 : positional[1];
      return jinjaInteger(value, base) ?? fallback;
    }
    case 'float': {
      const fallback = positional[0] === undefined ? args.keywords.default ?? 0 : positional[0];
      return jinjaFloat(value) ?? fallback;
    }
    case 'length':
      if (typeof value === 'string') return [...value].length;
      if (Array.isArray(value)) return value.length;
      if (isPlainObject(value)) return Object.keys(value).length;
      throw new ConfigurationError('Manifest length filter requires a string, array, or object');
    case 'lower': return softString(value).toLowerCase();
    case 'upper': return softString(value).toUpperCase();
    case 'trim': return stripCharacters(softString(value), positional[0] ?? args.keywords.chars);
    case 'strip': return requiredString(value, name).trim();
    case 'default':
    case 'd':
      return value === undefined || ((positional[1] ?? args.keywords.boolean) === true && !jinjaTruthy(value))
        ? positional[0] ?? ''
        : value;
    case 'join':
      return iterableValues(value, name).map((entry) => {
        const selected = getAttribute(entry, positional[1] ?? args.keywords.attribute);
        return selected === undefined ? '' : pythonString(selected);
      }).join(pythonString(positional[0] ?? args.keywords.d ?? ''));
    case 'replace':
      if (positional[0] === undefined || positional[1] === undefined) throw new ConfigurationError('Manifest replace requires old and new values');
      return replaceString(softString(value), softString(positional[0]), softString(positional[1]), positional[2] ?? args.keywords.count);
    case 'first':
      return Array.isArray(value) ? value[0] : typeof value === 'string' ? [...value][0] : undefined;
    case 'last':
      return Array.isArray(value) ? value.at(-1) : typeof value === 'string' ? [...value].at(-1) : undefined;
    case 'list':
      if (Array.isArray(value)) return [...value];
      if (typeof value === 'string') return [...value];
      if (isPlainObject(value)) return Object.keys(value);
      return [];
    case 'reverse':
      if (Array.isArray(value)) return [...value].reverse();
      if (typeof value === 'string') return [...value].reverse().join('');
      throw new ConfigurationError('Manifest reverse filter requires a string or array');
    case 'sort': {
      const entries = iterableValues(value, name);
      const attribute = args.keywords.attribute ?? positional[2];
      const attributes = typeof attribute === 'string' ? attribute.split(',') : [attribute];
      const caseSensitive = jinjaTruthy(positional[1] ?? args.keywords.case_sensitive ?? false);
      const direction = jinjaTruthy(positional[0] ?? args.keywords.reverse ?? false) ? -1 : 1;
      return [...entries].sort((left, right) => {
        for (const path of attributes) {
          const compared = compareValues(sortValue(getAttribute(left, path), caseSensitive),
            sortValue(getAttribute(right, path), caseSensitive));
          if (compared !== 0) return direction * compared;
        }
        return 0;
      });
    }
    case 'unique': {
      const entries = iterableValues(value, name);
      const caseSensitive = jinjaTruthy(positional[0] ?? args.keywords.case_sensitive ?? false);
      const attribute = positional[1] ?? args.keywords.attribute;
      const result: unknown[] = [];
      const seen: unknown[] = [];
      for (const entry of entries) {
        const key = sortValue(getAttribute(entry, attribute), caseSensitive);
        if (!seen.some((candidate) => deepEqual(candidate, key))) {
          seen.push(key);
          result.push(entry);
        }
      }
      return result;
    }
    case 'sum': return sumValues(value, positional[0] ?? args.keywords.attribute, positional[1] ?? args.keywords.start ?? 0);
    case 'min':
    case 'max': return filterExtremum(value, name === 'max', positional[0] ?? args.keywords.case_sensitive ?? false,
      positional[1] ?? args.keywords.attribute);
    case 'capitalize': {
      return capitalizeString(softString(value));
    }
    case 'title': return titleCase(softString(value));
    case 'abs': return Math.abs(numericValue(value));
    case 'round': {
      const number = numericValue(value);
      const precision = positional[0] ?? args.keywords.precision ?? 0;
      const mode = positional[1] ?? args.keywords.method ?? 'common';
      if (typeof precision !== 'number' || !Number.isSafeInteger(precision) || typeof mode !== 'string'
        || !['common', 'floor', 'ceil'].includes(mode) || !Number.isFinite(number)) {
        throw new ConfigurationError('Manifest round requires an integer precision and a valid rounding method');
      }
      if (mode === 'common') return roundToEven(number, precision);
      if (Number.isInteger(number) && precision >= 0) return number;
      const factor = 10 ** precision;
      const scaled = number * factor;
      const result = (mode === 'floor' ? Math.floor(scaled) : Math.ceil(scaled)) / factor;
      if (!Number.isFinite(result)) throw new ConfigurationError('Manifest round exceeds the numeric range');
      return result;
    }
    case 'tojson': {
      const indent = positional[0] ?? args.keywords.indent;
      return pythonJson(value, true, indent).replace(/[<>&']/gu, (character) =>
        '\\u' + character.charCodeAt(0).toString(16).padStart(4, '0'));
    }
    case 'tojsonstring': return JSON.stringify(value);
    case 'urlencode': return encodeUrl(value);
    case 'urlencoder': return encodeUrl(value);
    case 'urldecode': return decodeURIComponent(requiredString(value, name));
    case 'hash': return hashValue(value, positional[0] ?? args.keywords.hash_type ?? 'md5', positional[1] ?? args.keywords.salt);
    case 'base64encode': return Buffer.from(requiredString(value, name), 'utf8').toString('base64');
    case 'base64decode': return Buffer.from(requiredString(value, name), 'base64').toString('utf8');
    case 'base64encoder': return Buffer.from(requiredString(value, name), 'utf8').toString('base64');
    case 'base64decoder': return Buffer.from(requiredString(value, name), 'base64').toString('utf8');
    case 'b64encode': return Buffer.from(requiredString(value, name), 'utf8').toString('base64');
    case 'b64decode': return Buffer.from(requiredString(value, name), 'base64').toString('utf8');
    case 'codechallenges256': return createHash('sha256')
      .update(requiredString(value, name), 'utf8')
      .digest('base64url');
    case 'base64binascii_decode': return Buffer.from(requiredString(value, name), 'ascii').toString('base64');
    case 'regex_search': return searchPythonRegex(requiredString(value, name), requiredString(positional[0] ?? args.keywords.regex, name));
    case 'regex_replace': return replacePythonRegex(requiredString(value, name), requiredString(positional[0] ?? args.keywords.regex, name),
      requiredString(positional[1] ?? args.keywords.replacement, name));
    case 'hmac': return hmacValue(value, positional[0] ?? args.keywords.key, positional[1] ?? args.keywords.hash_type ?? 'sha256');
    case 'wordcount': return (softString(value).match(/[\p{L}\p{N}_]+/gu) ?? []).length;
    case 'truncate': return truncateString(requiredString(value, name), args);
    case 'select': return selectValues(value, positional, false);
    case 'reject': return selectValues(value, positional, true);
    case 'selectattr': return selectAttributeValues(value, positional, false);
    case 'rejectattr': return selectAttributeValues(value, positional, true);
    case 'map':
      if (!jinjaTruthy(value)) return [];
      if (args.keywords.attribute !== undefined) {
        const attribute = args.keywords.attribute;
        const fallback = args.keywords.default;
        return iterableValues(value, name).map((entry) => getAttribute(entry, attribute, fallback));
      }
      if (positional[0] === undefined) throw new ConfigurationError('Manifest map requires a filter or attribute');
      return iterableValues(value, name).map((entry) => applyFilter(String(positional[0]), entry, {
        positional: positional.slice(1),
        keywords: args.keywords,
      }));
    default:
      throw new ConfigurationError('Unsupported manifest filter ' + name);
  }
}

function callMacro(name: string, args: EvaluatedArguments): unknown {
  const values = args.positional;
  switch (name) {
    case 'namespace': return { ...args.keywords };
    case 'json_loads':
      try {
        return JSON.parse(requiredString(values[0], name)) as unknown;
      } catch {
        throw new ConfigurationError('Manifest json_loads requires valid JSON');
      }
    case 'max': return extremum(values, true);
    case 'min': return extremum(values, false);
    case 'now_utc': return new JinjaDateTime(Date.now());
    case 'today_utc': {
      const now = new Date();
      return new JinjaDateTime(Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate()), 'UTC', true);
    }
    case 'today_with_timezone': {
      const zone = requiredString(values[0] ?? args.keywords.timezone, name);
      const parts = dateParts(new JinjaDateTime(Date.now(), zone));
      const localMidnight = Date.UTC(parts.year, parts.month - 1, parts.day);
      const offset = timezoneOffset(localMidnight, zone);
      return new JinjaDateTime(localMidnight - offset * 60_000, zone, true);
    }
    case 'timestamp': {
      const value = values[0] ?? args.keywords.dt;
      if (typeof value === 'number') return Math.trunc(value);
      const date = parseDateTime(requiredString(value, name));
      return date.epochMs / 1000 + date.microsecondRemainder / 1_000_000;
    }
    case 'str_to_datetime': return parseDateTime(requiredString(values[0], name));
    case 'day_delta': {
      const days = numericValue(values[0]);
      const formatValue = values[1] ?? args.keywords.format;
      const format = formatValue === undefined ? '%Y-%m-%dT%H:%M:%S.%f%z' : requiredString(formatValue, name);
      return formatDateTime(new JinjaDateTime(Date.now() + days * 86_400_000), format);
    }
    case 'duration': return parseDuration(requiredString(values[0], name));
    case 'format_datetime': {
      const input = values[0] ?? args.keywords.dt;
      const format = values[1] ?? args.keywords.format;
      const inputFormat = values[2] ?? args.keywords.input_format;
      return formatDateTime(toDateTime(input, inputFormat), requiredString(format, name));
    }
    case 'sanitize_url': return quotePlus(requiredString(values[0] ?? args.keywords.value, name));
    case 'camel_case_to_snake_case':
      return requiredString(values[0] ?? args.keywords.value, name).replace(/(?!^)(?=[A-Z])/gu, '_').toLowerCase();
    case 'generate_uuid': return randomUUID();
    default:
      throw new ConfigurationError('Unsupported manifest macro ' + name);
  }
}

function selectValues(value: unknown, args: unknown[], reject: boolean): unknown[] {
  if (!jinjaTruthy(value)) return [];
  const entries = iterableValues(value, 'select');
  const testName = args[0] === undefined ? undefined : String(args[0]);
  const testArgs: EvaluatedArguments = { positional: args.slice(1), keywords: {} };
  return entries.filter((entry) => {
    const matches = testName === undefined ? jinjaTruthy(entry) : applyTest(testName, entry, testArgs);
    return reject ? !matches : matches;
  });
}

function selectAttributeValues(value: unknown, args: unknown[], reject: boolean): unknown[] {
  if (!jinjaTruthy(value)) return [];
  if (args.length === 0) throw new ConfigurationError('Manifest selectattr requires an attribute');
  const entries = iterableValues(value, 'selectattr');
  const attribute = args[0];
  const testName = args[1] === undefined ? undefined : String(args[1]);
  const testArgs: EvaluatedArguments = { positional: args.slice(2), keywords: {} };
  return entries.filter((entry) => {
    const attributeValue = getAttribute(entry, attribute);
    const matches = testName === undefined ? jinjaTruthy(attributeValue) : applyTest(testName, attributeValue, testArgs);
    return reject ? !matches : matches;
  });
}

function sumValues(value: unknown, attribute: unknown, start: unknown): unknown {
  if (typeof start === 'string') throw new ConfigurationError('Manifest sum cannot use a string start');
  let total = start;
  for (const entry of iterableValues(value, 'sum')) {
    const item = getAttribute(entry, attribute);
    if ((typeof total === 'number' || typeof total === 'boolean') && (typeof item === 'number' || typeof item === 'boolean')) {
      total = Number(total) + Number(item);
    } else if (Array.isArray(total) && Array.isArray(item)) {
      total = [...total, ...item];
    } else if (total instanceof JinjaDuration && item instanceof JinjaDuration) {
      total = new JinjaDuration(total.months + item.months, total.milliseconds + item.milliseconds, total.years + item.years);
    } else throw new ConfigurationError('Manifest sum requires compatible values');
  }
  return total;
}

function filterExtremum(value: unknown, maximum: boolean, caseSensitive: unknown, attribute: unknown): unknown {
  const entries = iterableValues(value, maximum ? 'max' : 'min');
  if (entries.length === 0) return undefined;
  const key = (entry: unknown): unknown => sortValue(getAttribute(entry, attribute), jinjaTruthy(caseSensitive));
  return entries.slice(1).reduce((best, entry) => {
    const comparison = compareValues(key(entry), key(best));
    return (maximum ? comparison > 0 : comparison < 0) ? entry : best;
  }, entries[0]);
}

function parseDuration(value: string): JinjaDuration {
  const alternative = /^([+-])?P(\d{4})-?(\d{2})-?(\d{2})T(\d{2}):?(\d{2}):?(\d{2})([.,]\d+)?$/u.exec(value);
  const normalized = alternative
    ? (alternative[1] ?? '') + 'P' + alternative[2] + 'Y' + alternative[3] + 'M' + alternative[4] + 'DT'
      + alternative[5] + 'H' + alternative[6] + 'M' + alternative[7] + (alternative[8] ?? '') + 'S'
    : value;
  const match = /^([+-])?P(?:(\d+(?:[.,]\d+)?)Y)?(?:(\d+(?:[.,]\d+)?)M)?(?:(\d+(?:[.,]\d+)?)W)?(?:(\d+(?:[.,]\d+)?)D)?(?:T(?:(\d+(?:[.,]\d+)?)H)?(?:(\d+(?:[.,]\d+)?)M)?(?:(\d+(?:[.,]\d+)?)S)?)?$/u.exec(normalized);
  if (!match || !value.includes('T') && !/[YMWD]/u.test(value)) {
    throw new ConfigurationError('Invalid ISO 8601 duration ' + value);
  }
  const sign = match[1] === '-' ? -1 : 1;
  const number = (part: string | undefined): number => Number((part ?? '0').replace(',', '.'));
  const years = number(match[2]);
  const months = number(match[3]);
  const weeks = number(match[4]);
  const days = number(match[5]);
  const hours = number(match[6]);
  const minutes = number(match[7]);
  const seconds = number(match[8]);
  return new JinjaDuration(
    sign * months,
    sign * ((weeks * 7 + days) * 86_400_000 + hours * 3_600_000 + minutes * 60_000 + seconds * 1000),
    sign * years,
  );
}

function parseDateTime(value: string): JinjaDateTime {
  const invalid = (): never => { throw new ConfigurationError('Invalid datetime ' + value); };
  const sections = /^([^Tt ]+)(?:[Tt ](.+))?$/u.exec(value);
  if (!sections) return invalid();
  const date = /^(\d{4})(?:(?:-(\d{2})(?:-(\d{2}))?)|(\d{2})(\d{2})|(?:-?(\d{3}))|(?:-?W(\d{2})(?:-?(\d))?))?$/u.exec(sections[1]!);
  if (!date) return invalid();
  const year = Number(date[1]);
  if (year < 1) return invalid();
  let month = Number(date[2] ?? date[4] ?? 1);
  let day = Number(date[3] ?? date[5] ?? 1);
  if (date[6] !== undefined) {
    const ordinal = Number(date[6]);
    const ordinalDate = new Date(utcMilliseconds(year, 1, ordinal));
    if (ordinal < 1 || ordinalDate.getUTCFullYear() !== year) return invalid();
    month = ordinalDate.getUTCMonth() + 1;
    day = ordinalDate.getUTCDate();
  } else if (date[7] !== undefined) {
    const week = Number(date[7]);
    const weekday = Number(date[8] ?? 1);
    if (week < 1 || week > 53 || weekday < 1 || weekday > 7) return invalid();
    const january4 = utcMilliseconds(year, 1, 4);
    const monday = january4 - ((new Date(january4).getUTCDay() + 6) % 7) * 86_400_000;
    const thursday = new Date(monday + ((week - 1) * 7 + 3) * 86_400_000);
    if (thursday.getUTCFullYear() !== year) return invalid();
    const result = new Date(monday + ((week - 1) * 7 + weekday - 1) * 86_400_000);
    month = result.getUTCMonth() + 1;
    day = result.getUTCDate();
    return parseIsoClock(value, result.getUTCFullYear(), month, day, sections[2], invalid);
  }
  return parseIsoClock(value, year, month, day, sections[2], invalid);
}

function utcMilliseconds(year: number, month: number, day: number, hour = 0, minute = 0, second = 0, millisecond = 0): number {
  const date = new Date(0);
  date.setUTCFullYear(year, month - 1, day);
  date.setUTCHours(hour, minute, second, millisecond);
  return date.getTime();
}

function parseIsoClock(value: string, year: number, month: number, day: number, time: string | undefined,
  invalid: () => never): JinjaDateTime {
  const midnight = utcMilliseconds(year, month, day);
  const date = new Date(midnight);
  if (date.getUTCFullYear() !== year || date.getUTCMonth() + 1 !== month || date.getUTCDate() !== day) return invalid();
  if (time === undefined) return new JinjaDateTime(midnight);
  const zone = /(Z|[+-]\d{2}(?::?\d{2})?)$/iu.exec(time)?.[0];
  const clock = zone ? time.slice(0, -zone.length) : time;
  const fields = /^(\d{2})(?:(?::(\d{2})(?::(\d{2})(?:[.,](\d+))?)?)|(?:(\d{2})(?:(\d{2})(?:[.,](\d+))?)?))?$/u.exec(clock);
  if (!fields) return invalid();
  const hour = Number(fields[1]);
  const minute = Number(fields[2] ?? fields[5] ?? 0);
  const second = Number(fields[3] ?? fields[6] ?? 0);
  const fraction = (fields[4] ?? fields[7] ?? '').padEnd(6, '0').slice(0, 6);
  const micros = Number(fraction || 0);
  if (hour > 24 || minute > 59 || second > 59 || hour === 24 && (minute || second || micros)) return invalid();
  let offset = 0;
  if (zone && zone.toUpperCase() !== 'Z') {
    const digits = zone.replace(':', '');
    const hours = Number(digits.slice(1, 3));
    const minutes = Number(digits.slice(3, 5) || 0);
    if (hours > 23 || minutes > 59) return invalid();
    offset = (hours * 60 + minutes) * 60_000 * (digits[0] === '+' ? 1 : -1);
  }
  const epochMs = midnight + hour * 3_600_000 + minute * 60_000 + second * 1000 + Math.floor(micros / 1000) - offset;
  if (!Number.isFinite(epochMs)) throw new ConfigurationError('Invalid datetime ' + value);
  return new JinjaDateTime(epochMs, 'UTC', false, micros % 1000);
}

function toDateTime(value: unknown, inputFormat: unknown): JinjaDateTime {
  if (value instanceof JinjaDateTime) return value;
  if (typeof value === 'number') {
    return parseEpochDate(String(value), typeof inputFormat === 'string' ? inputFormat : '%s');
  }
  const text = requiredString(value, 'format_datetime');
  if (typeof inputFormat === 'string' && inputFormat.length > 0) return parseWithFormat(text, inputFormat);
  return parseDateTime(text);
}

function parseEpochDate(value: string, format: string): JinjaDateTime {
  const text = value.trim();
  if (format === '%s_as_float') {
    const seconds = jinjaFloat(text);
    if (seconds === undefined || !Number.isFinite(seconds)) throw new ConfigurationError('Invalid datetime timestamp');
    return new JinjaDateTime(seconds * 1000);
  }
  if (!/^[+-]?\d+$/u.test(text)) throw new ConfigurationError('Invalid datetime timestamp');
  const amount = BigInt(text);
  if (format === '%epoch_microseconds') return new JinjaDateTime(Number(amount / 1000n), 'UTC', false, Number(amount % 1000n));
  if (format === '%ms') return new JinjaDateTime(Number(amount));
  return new JinjaDateTime(Number(amount) * 1000);
}

function parseWithFormat(value: string, format: string): JinjaDateTime {
  if (['%s', '%s_as_float', '%ms', '%epoch_microseconds'].includes(format)) return parseEpochDate(value, format);
  const shortWeekdays = ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'];
  const longWeekdays = ['Sunday', 'Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday'];
  const shortMonths = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  const longMonths = ['January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October', 'November', 'December'];
  const directives: Record<string, string> = {
    '%Y': '(\\d{4})',
    '%y': '(\\d{2})',
    '%m': '(\\d{1,2})',
    '%d': '(\\d{1,2})',
    '%H': '(\\d{1,2})',
    '%I': '(\\d{1,2})',
    '%M': '(\\d{1,2})',
    '%S': '(\\d{1,2})',
    '%f': '(\\d{1,6})',
    '%z': '(Z|[+-]\\d{2}:?\\d{2})',
    '%:z': '(Z|[+-]\\d{2}:?\\d{2})',
    '%a': '(' + shortWeekdays.join('|') + ')',
    '%A': '(' + longWeekdays.join('|') + ')',
    '%b': '(' + shortMonths.join('|') + ')',
    '%B': '(' + longMonths.join('|') + ')',
    '%p': '(AM|PM)',
    '%j': '(\\d{1,3})',
    '%w': '([0-6])',
    '%u': '([1-7])',
    '%s': '(-?\\d+(?:\\.\\d+)?)',
  };
  const captureOrder: string[] = [];
  let pattern = '';
  for (let index = 0; index < format.length; index += 1) {
    const character = format[index]!;
    if (character === '%' && index + 1 < format.length) {
      const token = format.startsWith('%:z', index) ? '%:z' : format.slice(index, index + 2);
      if (Object.hasOwn(directives, token)) {
        captureOrder.push(token);
        pattern += directives[token];
        index += token.length - 1;
        continue;
      }
    }
    pattern += escapeRegexCharacter(character);
  }
  const match = new RegExp('^' + pattern + '$', 'iu').exec(value);
  if (!match) throw new ConfigurationError('Datetime does not match input format ' + format);
  const fields: Record<string, string> = {};
  captureOrder.forEach((token, index) => { fields[token] = match[index + 1] ?? ''; });
  if (fields['%s'] !== undefined) return new JinjaDateTime(Number(fields['%s']) * 1000);
  const shortYear = Number(fields['%y'] ?? 0);
  const year = fields['%Y'] !== undefined ? Number(fields['%Y'])
    : fields['%y'] === undefined ? 1900 : (shortYear >= 69 ? 1900 : 2000) + shortYear;
  const monthName = fields['%b'] ?? fields['%B'];
  const namedMonth = monthName === undefined ? undefined : shortMonths.findIndex((month) => month.toLowerCase() === monthName.toLowerCase()) + 1
    || longMonths.findIndex((month) => month.toLowerCase() === monthName.toLowerCase()) + 1;
  let month = Number(fields['%m'] ?? namedMonth ?? 1);
  let day = Number(fields['%d'] ?? 1);
  if (fields['%j'] !== undefined && fields['%m'] === undefined && monthName === undefined) {
    const ordinalDate = new Date(utcMilliseconds(year, 1, Number(fields['%j'])));
    if (ordinalDate.getUTCFullYear() !== year) throw new ConfigurationError('Invalid datetime fields');
    month = ordinalDate.getUTCMonth() + 1;
    day = ordinalDate.getUTCDate();
  }
  const meridiem = fields['%p']?.toUpperCase();
  const parsedHour = Number(fields['%H'] ?? fields['%I'] ?? 0);
  const hour = fields['%I'] === undefined ? parsedHour : parsedHour % 12 + (meridiem === 'PM' ? 12 : 0);
  const minute = Number(fields['%M'] ?? 0);
  const second = Number(fields['%S'] ?? 0);
  const fraction = Number((fields['%f'] ?? '').padEnd(6, '0') || 0);
  const midnight = new Date(utcMilliseconds(year, month, day));
  if (year < 1 || midnight.getUTCFullYear() !== year || midnight.getUTCMonth() + 1 !== month
    || midnight.getUTCDate() !== day || hour > 23 || minute > 59 || second > 59
    || fields['%I'] !== undefined && (parsedHour < 1 || parsedHour > 12)) {
    throw new ConfigurationError('Invalid datetime fields');
  }
  let epochMs = utcMilliseconds(year, month, day, hour, minute, second, Math.floor(fraction / 1000));
  const zone = fields['%z'] ?? fields['%:z'];
  let timeZone = 'UTC';
  if (zone && zone.toUpperCase() !== 'Z') {
    const digits = zone.replace(':', '');
    const hours = Number(digits.slice(1, 3));
    const minutes = Number(digits.slice(3, 5));
    if (hours > 23 || minutes > 59) throw new ConfigurationError('Invalid datetime offset');
    const offset = (hours * 60 + minutes) * 60_000;
    epochMs -= digits[0] === '+' ? offset : -offset;
    if (offset !== 0) timeZone = digits[0] + digits.slice(1, 3) + ':' + digits.slice(3, 5);
  }
  return new JinjaDateTime(epochMs, timeZone, false, fraction % 1000);
}

function formatDateTime(value: JinjaDateTime, format: string): string {
  const epochMicroseconds = BigInt(value.epochMs) * 1000n + BigInt(value.microsecondRemainder);
  if (format === '%s') return String(epochMicroseconds / 1_000_000n);
  if (format === '%ms') return String(epochMicroseconds / 1000n);
  if (format === '%epoch_microseconds') return String(epochMicroseconds);
  if (format === '%s_as_float') {
    const seconds = Number(epochMicroseconds) / 1_000_000;
    const text = seconds !== 0 && (Math.abs(seconds) < 0.0001 || Math.abs(seconds) >= 1e16)
      ? seconds.toExponential() : String(seconds);
    return (text.includes('.') || text.includes('e') ? text : text + '.0').replace(/e([+-])(\d)$/u, 'e$10$2');
  }
  const parts = dateParts(value);
  const weekdayNames = ['Sunday', 'Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday'];
  const monthNames = ['January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October', 'November', 'December'];
  const offsetMinutes = timezoneOffset(value.epochMs, value.timeZone);
  const offsetSign = offsetMinutes >= 0 ? '+' : '-';
  const absoluteOffset = Math.abs(offsetMinutes);
  const offsetCompact = offsetSign + String(Math.floor(absoluteOffset / 60)).padStart(2, '0')
    + String(absoluteOffset % 60).padStart(2, '0');
  const replacements: Record<string, string> = {
    '%Y': String(parts.year).padStart(4, '0'),
    '%y': String(parts.year % 100).padStart(2, '0'),
    '%m': String(parts.month).padStart(2, '0'),
    '%d': String(parts.day).padStart(2, '0'),
    '%H': String(parts.hour).padStart(2, '0'),
    '%M': String(parts.minute).padStart(2, '0'),
    '%S': String(parts.second).padStart(2, '0'),
    '%f': String(parts.millisecond).padStart(3, '0') + String(value.microsecondRemainder).padStart(3, '0'),
    '%_ms': String(parts.millisecond).padStart(3, '0'),
    '%z': offsetCompact,
    '%:z': offsetCompact.slice(0, 3) + ':' + offsetCompact.slice(3),
    '%Z': /^[+-]\d{2}:\d{2}$/u.test(value.timeZone) ? 'UTC' + value.timeZone : value.timeZone,
    '%a': weekdayNames[parts.weekday]!.slice(0, 3),
    '%A': weekdayNames[parts.weekday]!,
    '%b': monthNames[parts.month - 1]!.slice(0, 3),
    '%B': monthNames[parts.month - 1]!,
    '%w': String(parts.weekday),
    '%u': String(parts.weekday === 0 ? 7 : parts.weekday),
    '%I': String((parts.hour + 11) % 12 + 1).padStart(2, '0'),
    '%p': parts.hour < 12 ? 'AM' : 'PM',
    '%j': String(Math.floor((utcMilliseconds(parts.year, parts.month, parts.day) - utcMilliseconds(parts.year, 1, 1)) / 86_400_000) + 1).padStart(3, '0'),
    '%s': String(Math.floor(value.epochMs / 1000)),
    '%%': '%',
  };
  return format.replace(/%:z|%_ms|%[YymdHMSfzZaAbBwupjsc%]/gu, (token) => replacements[token] ?? token);
}

function dateParts(value: JinjaDateTime): {
  year: number;
  month: number;
  day: number;
  hour: number;
  minute: number;
  second: number;
  millisecond: number;
  weekday: number;
} {
  const fixedOffset = /^[+-]\d{2}:\d{2}$/u.test(value.timeZone) ? timezoneOffset(value.epochMs, value.timeZone) : undefined;
  const epochMs = value.epochMs + (fixedOffset ?? 0) * 60_000;
  const parts = new Intl.DateTimeFormat('en-US', {
    timeZone: fixedOffset === undefined ? value.timeZone : 'UTC',
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hourCycle: 'h23',
    weekday: 'short',
  }).formatToParts(new Date(epochMs));
  const values = Object.fromEntries(parts.map((part) => [part.type, part.value]));
  const weekday = ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'].indexOf(values.weekday ?? 'Sun');
  return {
    year: Number(values.year),
    month: Number(values.month),
    day: Number(values.day),
    hour: Number(values.hour),
    minute: Number(values.minute),
    second: Number(values.second),
    millisecond: new Date(epochMs).getUTCMilliseconds(),
    weekday: weekday < 0 ? 0 : weekday,
  };
}

function timezoneOffset(epochMs: number, timeZone: string): number {
  if (timeZone === 'UTC') return 0;
  const fixed = /^([+-])(\d{2}):(\d{2})$/u.exec(timeZone);
  if (fixed) return (Number(fixed[2]) * 60 + Number(fixed[3])) * (fixed[1] === '+' ? 1 : -1);
  const parts = new Intl.DateTimeFormat('en-US', {
    timeZone,
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hourCycle: 'h23',
  }).formatToParts(new Date(epochMs));
  const values = Object.fromEntries(parts.map((part) => [part.type, part.value]));
  const localAsUtc = utcMilliseconds(
    Number(values.year),
    Number(values.month),
    Number(values.day),
    Number(values.hour),
    Number(values.minute),
    Number(values.second),
  );
  return Math.round((localAsUtc - epochMs) / 60_000);
}

function addDuration(value: JinjaDateTime, duration: JinjaDuration, sign: number): JinjaDateTime {
  if (!Number.isInteger(duration.years) || !Number.isInteger(duration.months)) {
    throw new ConfigurationError('Manifest datetime arithmetic requires whole years and months');
  }
  const parts = dateParts(value);
  const totalMonths = parts.year * 12 + parts.month - 1 + (duration.years * 12 + duration.months) * sign;
  const year = Math.floor(totalMonths / 12);
  const month = ((totalMonths % 12) + 12) % 12;
  const day = Math.min(parts.day, new Date(utcMilliseconds(year, month + 2, 0)).getUTCDate());
  const microseconds = Math.round(duration.milliseconds * 1000) * sign + value.microsecondRemainder;
  const remainder = ((microseconds % 1000) + 1000) % 1000;
  const localAsUtc = utcMilliseconds(year, month + 1, day, parts.hour, parts.minute, parts.second, parts.millisecond)
    + Math.floor(microseconds / 1000);
  const offset = timezoneOffset(localAsUtc, value.timeZone);
  return new JinjaDateTime(localAsUtc - offset * 60_000, value.timeZone, value.dateOnly, remainder);
}

function extremum(args: unknown[], maximum: boolean): unknown {
  const values = args.length === 1 ? iterableValues(args[0], maximum ? 'max' : 'min') : args;
  if (values.length === 0) throw new ConfigurationError((maximum ? 'max' : 'min') + ' requires at least one value');
  return values.reduce((best, value) => {
    const comparison = compareValues(value, best);
    return maximum ? comparison > 0 ? value : best : comparison < 0 ? value : best;
  });
}

function compareValues(left: unknown, right: unknown): number {
  if (left instanceof JinjaDateTime && right instanceof JinjaDateTime) {
    return Math.sign(left.epochMs - right.epochMs) || Math.sign(left.microsecondRemainder - right.microsecondRemainder);
  }
  if ((typeof left === 'number' || typeof left === 'boolean')
    && (typeof right === 'number' || typeof right === 'boolean')) return Math.sign(Number(left) - Number(right));
  if (typeof left === 'string' && typeof right === 'string') {
    const rightCharacters = right[Symbol.iterator]();
    for (const character of left) {
      const other = rightCharacters.next();
      if (other.done) return 1;
      const difference = character.codePointAt(0)! - other.value.codePointAt(0)!;
      if (difference !== 0) return Math.sign(difference);
    }
    return rightCharacters.next().done ? 0 : -1;
  }
  if (Array.isArray(left) && Array.isArray(right)) {
    for (let index = 0; index < Math.min(left.length, right.length); index += 1) {
      if (!deepEqual(left[index], right[index])) return compareValues(left[index], right[index]);
    }
    return Math.sign(left.length - right.length);
  }
  throw new ConfigurationError('Manifest values cannot be compared');
}

function sortValue(value: unknown, caseSensitive: boolean): unknown {
  return typeof value === 'string' && !caseSensitive ? value.toLowerCase() : value;
}

function numericValue(value: unknown): number {
  if (typeof value === 'number') return value;
  if (typeof value === 'boolean') return value ? 1 : 0;
  if (typeof value === 'string' && value.trim().length > 0) {
    const number = Number(value);
    if (Number.isFinite(number)) return number;
  }
  throw new ConfigurationError('Manifest arithmetic requires numeric values');
}

function roundToEven(value: number, precision: number): number {
  if (precision >= 324 || value === 0) return value;
  const negative = value < 0;
  if (precision <= -309) return negative ? -0 : 0;

  // Round the exact binary value at the requested decimal position.
  const view = new DataView(new ArrayBuffer(8));
  view.setFloat64(0, Math.abs(value));
  const bits = view.getBigUint64(0);
  const exponent = Number((bits >> 52n) & 0x7ffn);
  const significand = (bits & ((1n << 52n) - 1n)) | (exponent === 0 ? 0n : 1n << 52n);
  const shift = exponent === 0 ? -1074 : exponent - 1023 - 52;
  let numerator = significand << BigInt(Math.max(shift, 0));
  let denominator = 1n << BigInt(Math.max(-shift, 0));
  if (precision >= 0) numerator *= 10n ** BigInt(precision);
  else denominator *= 10n ** BigInt(-precision);
  let rounded = numerator / denominator;
  const remainder = numerator % denominator;
  if (remainder * 2n > denominator || remainder * 2n === denominator && rounded % 2n !== 0n) rounded += 1n;
  const result = Number(`${rounded}e${-precision}`);
  if (!Number.isFinite(result)) throw new ConfigurationError('Manifest round exceeds the numeric range');
  return negative ? -result : result;
}

function repeatSequence(value: string | unknown[], count: number): string | unknown[] {
  if (!Number.isInteger(count)) throw new ConfigurationError('Sequence repetition requires an integer count');
  const repetitions = Math.max(0, count);
  const length = (typeof value === 'string' ? [...value].length : value.length) * repetitions;
  if (length > MAX_SEQUENCE_REPETITION_LENGTH) {
    throw new ConfigurationError('Jinja sequence repetition exceeds ' + MAX_SEQUENCE_REPETITION_LENGTH + ' items');
  }
  return typeof value === 'string'
    ? value.repeat(repetitions)
    : Array.from({ length: repetitions }, () => value).flat();
}

function deepEqual(left: unknown, right: unknown): boolean {
  if (left === right) return true;
  if ((typeof left === 'number' || typeof left === 'boolean')
    && (typeof right === 'number' || typeof right === 'boolean')) return Number(left) === Number(right);
  if (left instanceof JinjaDateTime && right instanceof JinjaDateTime) {
    return left.epochMs === right.epochMs && left.microsecondRemainder === right.microsecondRemainder;
  }
  if (left instanceof JinjaDuration && right instanceof JinjaDuration) {
    return left.years === right.years && left.months === right.months && left.milliseconds === right.milliseconds;
  }
  if (Array.isArray(left) && Array.isArray(right)) {
    return left.length === right.length && left.every((value, index) => deepEqual(value, right[index]));
  }
  if (isPlainObject(left) && isPlainObject(right)) {
    const leftKeys = Object.keys(left);
    const rightKeys = Object.keys(right);
    return leftKeys.length === rightKeys.length
      && leftKeys.every((key) => Object.hasOwn(right, key) && deepEqual(left[key], right[key]));
  }
  return false;
}

function pythonString(value: unknown): string {
  if (value === undefined || value === null) return 'None';
  if (value === true) return 'True';
  if (value === false) return 'False';
  if (typeof value === 'number') {
    if (Number.isNaN(value)) return 'nan';
    if (!Number.isFinite(value)) return value < 0 ? '-inf' : 'inf';
    if (!Number.isSafeInteger(value) || Object.is(value, -0)) {
      return (value < 0 || Object.is(value, -0) ? '-' : '') + defaultFloatDecimal(Math.abs(value), undefined, false);
    }
  }
  if (value instanceof JinjaDateTime || value instanceof JinjaDuration) return value.toString();
  if (Array.isArray(value)) return '[' + value.map(pythonRepr).join(', ') + ']';
  if (isPlainObject(value)) {
    return '{' + Object.entries(value).map(([key, entry]) => pythonRepr(key) + ': ' + pythonRepr(entry)).join(', ') + '}';
  }
  return String(value);
}

function softString(value: unknown): string {
  return value === undefined ? '' : pythonString(value);
}

function pythonJson(value: unknown, sortKeys = false, indent?: unknown): string {
  let indentation: string | undefined;
  if (indent !== undefined && indent !== null) {
    if (typeof indent === 'string') indentation = indent;
    else if (typeof indent === 'number' && Number.isSafeInteger(indent) && indent <= 10_000) indentation = ' '.repeat(Math.max(0, indent));
    else throw new ConfigurationError('Manifest JSON indentation must be a string or integer');
  }
  const quote = (text: string): string => JSON.stringify(text).replace(/[\u007f-\uffff]/g, (character) =>
    '\\u' + character.charCodeAt(0).toString(16).padStart(4, '0'));
  const serialize = (entry: unknown, depth: number): string => {
    if (entry === null) return 'null';
    if (typeof entry === 'string') return quote(entry);
    if (typeof entry === 'boolean') return String(entry);
    if (typeof entry === 'number') {
      if (Number.isNaN(entry)) return 'NaN';
      if (!Number.isFinite(entry)) return entry < 0 ? '-Infinity' : 'Infinity';
      if (Object.is(entry, -0)) return '-0.0';
      return String(entry).replace(/e([+-])(\d)$/u, 'e$10$2');
    }
    let open: string;
    let close: string;
    let items: string[];
    if (Array.isArray(entry)) {
      open = '[';
      close = ']';
      items = entry.map((item) => serialize(item, depth + 1));
    } else if (isPlainObject(entry)) {
      open = '{';
      close = '}';
      const keys = Object.keys(entry);
      if (sortKeys) keys.sort((left, right) => compareValues(left, right));
      items = keys.map((key) => quote(key) + ': ' + serialize(entry[key], depth + 1));
    } else {
      throw new ConfigurationError('Manifest value cannot be serialized as JSON');
    }
    if (items.length === 0) return open + close;
    if (indentation === undefined) return open + items.join(', ') + close;
    const padding = indentation.repeat(depth + 1);
    return open + '\n' + padding + items.join(',\n' + padding) + '\n' + indentation.repeat(depth) + close;
  };
  return serialize(value, 0);
}

function stripCharacters(value: string, characters: unknown): string {
  if (characters !== undefined && characters !== null && typeof characters !== 'string') {
    throw new ConfigurationError('Manifest trim requires a string of characters');
  }
  const allowed = typeof characters === 'string' ? new Set([...characters]) : undefined;
  const whitespace = /^[\u0009-\u000d\u001c-\u0020\u0085\u00a0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000]$/u;
  const matches = (character: string): boolean => allowed === undefined ? whitespace.test(character) : allowed.has(character);
  const parts = [...value];
  let start = 0;
  let end = parts.length;
  while (start < end && matches(parts[start]!)) start += 1;
  while (end > start && matches(parts[end - 1]!)) end -= 1;
  return parts.slice(start, end).join('');
}

function normalizeDecimalDigits(value: string): string {
  return value.replace(/\p{Nd}/gu, (digit) => {
    const point = digit.codePointAt(0)!;
    let first = point;
    while (first > 0 && /\p{Nd}/u.test(String.fromCodePoint(first - 1))) first -= 1;
    return String((point - first) % 10);
  });
}

function jinjaFloat(value: unknown): number | undefined {
  if (typeof value === 'number') return value;
  if (typeof value === 'boolean') return Number(value);
  if (typeof value !== 'string') return undefined;
  const text = normalizeDecimalDigits(stripCharacters(value, undefined));
  if (/^[+-]?(?:inf(?:inity)?|nan)$/iu.test(text)) {
    if (/nan$/iu.test(text)) return Number.NaN;
    return text.startsWith('-') ? Number.NEGATIVE_INFINITY : Number.POSITIVE_INFINITY;
  }
  if (!/^[+-]?(?:\d(?:_?\d)*(?:\.(?:\d(?:_?\d)*)?)?|\.\d(?:_?\d)*)(?:[eE][+-]?\d(?:_?\d)*)?$/u.test(text)) return undefined;
  return Number(text.replace(/_/gu, ''));
}

function jinjaInteger(value: unknown, baseValue: unknown): number | undefined {
  if (typeof value === 'boolean') return Number(value);
  if (typeof value === 'number') return Number.isFinite(value) ? Math.trunc(value) : undefined;
  if (typeof value !== 'string') return undefined;
  const text = normalizeDecimalDigits(stripCharacters(value, undefined));
  const requestedBase = typeof baseValue === 'boolean' ? Number(baseValue) : baseValue;
  let digits = text.toLowerCase();
  const sign = digits.startsWith('-') ? -1 : 1;
  if (digits.startsWith('-') || digits.startsWith('+')) digits = digits.slice(1);
  if (typeof requestedBase === 'number' && Number.isInteger(requestedBase) && (requestedBase === 0 || requestedBase >= 2 && requestedBase <= 36)) {
    let base = requestedBase;
    const prefixBase = digits.startsWith('0x') ? 16 : digits.startsWith('0o') ? 8 : digits.startsWith('0b') ? 2 : undefined;
    if (prefixBase !== undefined && (base === 0 || base === prefixBase)) {
      base = prefixBase;
      digits = digits.slice(2).replace(/^_/u, '');
    } else if (base === 0) {
      base = 10;
    }
    if (/^[\da-z](?:_?[\da-z])*$/u.test(digits)) {
      let result = 0n;
      let valid = true;
      for (const digit of digits.replace(/_/gu, '')) {
        const number = Number.parseInt(digit, 36);
        if (number >= base) { valid = false; break; }
        result = result * BigInt(base) + BigInt(number);
      }
      if (valid) return result === 0n ? 0 : sign * Number(result);
    }
  }
  const number = jinjaFloat(value);
  return number !== undefined && Number.isFinite(number) ? Math.trunc(number) : undefined;
}

function pythonRepr(value: unknown): string {
  if (typeof value === 'string') {
    const quote = value.includes("'") && !value.includes('"') ? '"' : "'";
    const escaped = value.replace(/\\/gu, '\\\\').replace(/\n/gu, '\\n').replace(/\r/gu, '\\r').replace(/\t/gu, '\\t');
    return quote + escaped.replaceAll(quote, '\\' + quote) + quote;
  }
  return pythonString(value);
}

function templateValue(value: unknown): unknown {
  if (typeof value === 'string' && value.length >= 6 && value.startsWith('"""') && value.endsWith('"""')) {
    const body = value.slice(3, -3);
    let escaped = '';
    let backslashes = 0;
    for (let index = 0; index < body.length; index += 1) {
      const character = body[index]!;
      if (character === '"' && body.startsWith('"""', index) && backslashes % 2 === 0) return value;
      escaped += character === "'" && backslashes % 2 === 0 ? "\\'" : character;
      backslashes = character === '\\' ? backslashes + 1 : 0;
    }
    if (backslashes % 2 !== 0) return value;
    try { return tokenize("'" + escaped + "'")[0]!.value; } catch { return value; }
  }
  return value instanceof JinjaDateTime || value instanceof JinjaDuration ? value.toString() : value;
}

function requiredString(value: unknown, name: string): string {
  if (typeof value !== 'string') throw new ConfigurationError(name + ' requires a string value');
  return value;
}

function replaceString(value: string, search: string, replacement: string, count: unknown): string {
  if (count !== undefined && count !== null && typeof count !== 'boolean'
    && (typeof count !== 'number' || !Number.isInteger(count))) {
    throw new ConfigurationError('Manifest replace count must be an integer');
  }
  let remaining = count === undefined || count === null || Number(count) < 0 ? Infinity : Number(count);
  if (remaining === 0) return value;
  if (search.length === 0) {
    const parts = [...value];
    let result = '';
    for (let index = 0; index <= parts.length; index += 1) {
      if (remaining > 0) { result += replacement; remaining -= 1; }
      if (index < parts.length) result += parts[index];
    }
    return result;
  }
  return value.replace(new RegExp(escapeRegex(search), 'gu'), (match) => {
    if (remaining <= 0) return match;
    remaining -= 1;
    return replacement;
  });
}

function truncateString(value: string, args: EvaluatedArguments): string {
  const { positional, keywords } = args;
  const length = positional[0] ?? keywords.length ?? 255;
  const killwords = positional[1] ?? keywords.killwords ?? false;
  const end = positional[2] ?? keywords.end ?? '...';
  const leeway = positional[3] ?? keywords.leeway ?? 5;
  if (typeof length !== 'number' || !Number.isInteger(length) || typeof end !== 'string'
    || typeof leeway !== 'number' || !Number.isFinite(leeway) || leeway < 0 || length < [...end].length) {
    throw new ConfigurationError('Manifest truncate requires a valid length, ending, and leeway');
  }
  const characters = [...value];
  if (characters.length <= length + leeway) return value;
  let prefix = characters.slice(0, length - [...end].length).join('');
  if (!jinjaTruthy(killwords)) {
    const lastSpace = prefix.lastIndexOf(' ');
    if (lastSpace >= 0) prefix = prefix.slice(0, lastSpace);
  }
  return prefix + end;
}

function countSubstring(value: string, search: string): number {
  if (search.length === 0) return [...value].length + 1;
  return value.split(search).length - 1;
}

function titleCase(value: string): string {
  return value.split(/([-\s({\[<]+)/u).map((part) => {
    if (part.length === 0) return part;
    const first = String.fromCodePoint(part.codePointAt(0)!);
    return first.toUpperCase() + part.slice(first.length).toLowerCase();
  }).join('');
}

function titleCharacter(value: string): string {
  const digraphs: Record<string, string> = { 'Ǆ': 'ǅ', 'ǆ': 'ǅ', 'Ǉ': 'ǈ', 'ǉ': 'ǈ', 'Ǌ': 'ǋ', 'ǌ': 'ǋ', 'Ǳ': 'ǲ', 'ǳ': 'ǲ' };
  if (digraphs[value] !== undefined) return digraphs[value]!;
  const upper = [...value.toUpperCase()];
  return upper.length > 1 ? upper[0]! + upper.slice(1).join('').toLowerCase() : upper[0] ?? value;
}

function capitalizeString(value: string): string {
  if (value.length === 0) return value;
  const first = String.fromCodePoint(value.codePointAt(0)!);
  return titleCharacter(first) + value.slice(first.length).toLowerCase();
}

function pythonTitle(value: string): string {
  let result = '';
  let previousCased = false;
  for (const character of value) {
    const cased = character.toUpperCase() !== character.toLowerCase();
    result += previousCased ? character.toLowerCase() : titleCharacter(character);
    previousCased = cased;
  }
  return result;
}

function hashValue(value: unknown, algorithmValue: unknown, saltValue: unknown): string {
  const algorithm = String(algorithmValue ?? 'md5').toLowerCase();
  if (!HASH_ALGORITHMS.has(algorithm)) throw new ConfigurationError('Unsupported hash algorithm ' + algorithm);
  const hash = createHash(algorithm);
  hash.update(pythonString(value), 'utf8');
  if (saltValue) hash.update(pythonString(saltValue), 'utf8');
  return hash.digest('hex');
}

function hmacValue(value: unknown, keyValue: unknown, algorithmValue: unknown): string {
  const algorithm = String(algorithmValue ?? 'sha256').toLowerCase();
  if (algorithm !== 'sha256') throw new ConfigurationError('HMAC supports only sha256');
  return createHmac(algorithm, pythonString(keyValue)).update(pythonString(value), 'utf8').digest('hex');
}

function encodeUrl(value: unknown): string {
  if (isPlainObject(value) || Array.isArray(value)) {
    const pairs: unknown[] = isPlainObject(value) ? Object.entries(value) : value;
    return pairs.map((pair) => {
      const items = typeof pair === 'string' ? [...pair] : pair;
      if (!Array.isArray(items) || items.length !== 2) throw new ConfigurationError('Manifest urlencode requires key-value pairs');
      return quotePlus(pythonString(items[0])) + '=' + quotePlus(pythonString(items[1]));
    }).join('&');
  }
  return quoteUrl(pythonString(value), true, false);
}

function quotePlus(value: string): string {
  return quoteUrl(value, false, true);
}

function quoteUrl(value: string, safeSlash: boolean, plusSpace: boolean): string {
  let encoded = encodeURIComponent(value)
    .replace(/[!'()*]/gu, (character) => '%' + character.charCodeAt(0).toString(16).toUpperCase())
  if (safeSlash) encoded = encoded.replace(/%2F/giu, '/');
  return plusSpace ? encoded.replace(/%20/gu, '+') : encoded;
}

function escapeRegexCharacter(character: string): string {
  return '.*+?^$()|[]{}\\'.includes(character) ? '\\' + character : character;
}

function escapeRegex(value: string): string {
  return [...value].map(escapeRegexCharacter).join('');
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return false;
  const prototype = Object.getPrototypeOf(value) as object | null;
  return prototype === Object.prototype || prototype === null;
}
