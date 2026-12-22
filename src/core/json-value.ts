import { types } from 'node:util';
import type { JsonObject, JsonValue } from '../protocol/types.js';

export function getJsonProperty(target: JsonObject, key: string): JsonValue | undefined {
  return Object.hasOwn(target, key) ? target[key] : undefined;
}

export function setJsonProperty(target: JsonObject, key: string, value: JsonValue): void {
  Object.defineProperty(target, key, { value, enumerable: true, configurable: true, writable: true });
}

interface JsonPath {
  parent: JsonPath | undefined;
  key: string;
  array: boolean;
}

type Visit = { value: unknown; path: JsonPath | undefined; exit?: false }
  | { value: object; exit: true };

/** Return the first value that cannot be represented faithfully as JSON. */
export function jsonValueError(value: unknown): string | undefined {
  const active = new WeakSet<object>();
  const pending: Visit[] = [{ value, path: undefined }];
  while (pending.length > 0) {
    const visit = pending.pop()!;
    if (visit.exit) {
      active.delete(visit.value);
      continue;
    }
    const current = visit.value;
    const fail = (reason: string): string => `Invalid JSON value at ${formatPath(visit.path)}: ${reason}`;
    if (current === null || typeof current === 'string' || typeof current === 'boolean') continue;
    if (typeof current === 'number') {
      if (!Number.isFinite(current)) return fail('number must be finite');
      continue;
    }
    if (typeof current !== 'object') return fail(`${typeof current} cannot be serialized`);
    if (types.isProxy(current)) return fail('proxies cannot be serialized safely');

    const array = Array.isArray(current);
    const prototype: unknown = Object.getPrototypeOf(current);
    if (array ? prototype !== Array.prototype : prototype !== Object.prototype && prototype !== null) {
      return fail('expected a plain object or array');
    }
    if (active.has(current)) return fail('circular reference');
    const toJson = Object.getOwnPropertyDescriptor(current, 'toJSON');
    if (toJson !== undefined && (Object.hasOwn(toJson, 'get') || typeof toJson.value === 'function')) {
      return fail('custom JSON serialization is not supported');
    }
    if (toJson === undefined) {
      let inherited = prototype as object | null;
      while (inherited !== null) {
        if (inherited !== Object.prototype && inherited !== Array.prototype) return fail('expected a plain object or array');
        const inheritedToJson = Object.getOwnPropertyDescriptor(inherited, 'toJSON');
        if (inheritedToJson !== undefined) {
          if (Object.hasOwn(inheritedToJson, 'get') || typeof inheritedToJson.value === 'function') {
            return fail('inherited custom JSON serialization is not supported');
          }
          break;
        }
        inherited = Object.getPrototypeOf(inherited) as object | null;
      }
    }
    if (Object.getOwnPropertySymbols(current).some((key) => Object.prototype.propertyIsEnumerable.call(current, key))) {
      return fail('symbol keys cannot be serialized');
    }
    const keys = Object.keys(current);
    if (array && (keys.length !== current.length || keys.some((key, index) => key !== String(index)))) {
      return fail('sparse arrays and extra array properties cannot be serialized');
    }
    active.add(current);
    pending.push({ value: current, exit: true });
    for (let index = keys.length - 1; index >= 0; index -= 1) {
      const key = keys[index]!;
      const path = { parent: visit.path, key, array };
      const descriptor = Object.getOwnPropertyDescriptor(current, key)!;
      if (!Object.hasOwn(descriptor, 'value')) {
        return `Invalid JSON value at ${formatPath(path)}: accessors cannot be serialized safely`;
      }
      pending.push({ value: descriptor.value, path });
    }
  }
  return undefined;
}

function formatPath(path: JsonPath | undefined): string {
  const segments: string[] = [];
  while (path !== undefined && segments.length < 20) {
    segments.push(path.array ? `[${path.key}]` : `[${JSON.stringify(path.key.slice(0, 80))}]`);
    path = path.parent;
  }
  return `$${path === undefined ? '' : '[…]'}${segments.reverse().join('')}`;
}

