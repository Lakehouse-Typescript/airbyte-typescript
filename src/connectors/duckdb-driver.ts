import { createRequire } from 'node:module';
import { ConfigurationError } from '../core/errors.js';

const require = createRequire(import.meta.url);
let driver: typeof import('@duckdb/node-api') | undefined;

export function duckDbDriver(): typeof import('@duckdb/node-api') {
  try {
    return driver ??= require('@duckdb/node-api') as typeof import('@duckdb/node-api');
  } catch (cause) {
    throw new ConfigurationError('DuckDB connectors require npm install @duckdb/node-api', { cause });
  }
}
