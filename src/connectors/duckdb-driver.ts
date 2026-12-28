import { createRequire } from 'node:module';
import { connectorDriverError } from '../runtime/drivers.js';

const require = createRequire(import.meta.url);
let driver: typeof import('@duckdb/node-api') | undefined;

export function duckDbDriver(): typeof import('@duckdb/node-api') {
  try {
    return driver ??= require('@duckdb/node-api') as typeof import('@duckdb/node-api');
  } catch (cause) {
    return connectorDriverError('duckdb')(cause);
  }
}
