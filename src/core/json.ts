import { JsonNumberPrecisionError } from '../error-definitions.js';
export { JsonNumberPrecisionError } from '../error-definitions.js';

/**
 * Parse JSON while checking that every number retains its decimal value when
 * serialized. Strings and object keys are left untouched.
 */
export function parseJsonWithNumberFidelity(text: string): unknown {
  const value: unknown = JSON.parse(text);
  const numberToken = /-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?/y;
  for (let index = 0; index < text.length;) {
    const char = text[index];
    if (char === '"') {
      index += 1;
      while (index < text.length) {
        if (text[index] === '\\') index += 2;
        else if (text[index++] === '"') break;
      }
    } else if (char === '-' || (char !== undefined && char >= '0' && char <= '9')) {
      numberToken.lastIndex = index;
      const token = numberToken.exec(text)?.[0];
      if (token === undefined) throw new SyntaxError('Invalid JSON number');
      assertJsonNumberFidelity(token, index + 1);
      index += token.length;
    } else {
      index += 1;
    }
  }
  return value;
}

/** Check a number token before a streaming parser converts it to a number. */
export function assertJsonNumberFidelity(token: string, position?: number): void {
  const number = Number(token);
  if (!Number.isFinite(number) ||
      ((!Number.isSafeInteger(number) || /[.eE]/u.test(token)) &&
        decimalValue(token) !== decimalValue(JSON.stringify(number)))) {
    throw new JsonNumberPrecisionError(position);
  }
}

/** Parse the decimal forms accepted by numeric input fields without rounding. */
export function parseDecimalWithNumberFidelity(text: string): number {
  const match = /^([+-]?)(?:(\d+)(?:\.(\d*))?|\.(\d+))([eE][+-]?\d+)?$/u.exec(text.trim());
  if (match === null) throw new SyntaxError('Invalid decimal number');
  const integer = (match[2] ?? '0').replace(/^0+(?=\d)/u, '');
  const fraction = match[3] ?? match[4];
  const token = (match[1] === '-' ? '-' : '') + integer
    + (fraction === undefined || fraction.length === 0 ? '' : '.' + fraction) + (match[5] ?? '');
  assertJsonNumberFidelity(token);
  return Number(token);
}

/** Validate packed number tokens before a streaming JSON assembler reads them. */
export function jsonNumberFidelityTransform(): TransformStream<unknown, unknown> {
  return new TransformStream({
    transform(token: unknown, controller) {
      if (typeof token === 'object' && token !== null && 'name' in token && token.name === 'numberValue'
        && 'value' in token && typeof token.value === 'string') {
        assertJsonNumberFidelity(token.value);
      }
      controller.enqueue(token);
    },
  });
}

function decimalValue(token: string): string {
  const parts = /^(-?)(\d+)(?:\.(\d+))?(?:[eE]([+-]?\d+))?$/u.exec(token);
  if (parts === null) throw new SyntaxError('Invalid JSON number');
  const fraction = parts[3] ?? '';
  const digits = parts[2]! + fraction;
  let start = 0;
  let end = digits.length;
  while (start < end && digits[start] === '0') start += 1;
  if (start === end) return '0';
  while (digits[end - 1] === '0') end -= 1;
  const exponent = Number(parts[4] ?? 0) - fraction.length + digits.length - end;
  return `${parts[1]}${digits.slice(start, end)}e${exponent}`;
}
