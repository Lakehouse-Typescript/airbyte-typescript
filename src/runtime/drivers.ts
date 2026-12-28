import { createRequire } from 'node:module';
import { ConfigurationError } from '../core/errors.js';
import type { BuiltinConnectorName, ConnectorRole } from './load-connector.js';

const fileReader = ['avsc', 'hyparquet', 'hyparquet-compressors', 'yauzl', 'node-xlsx', 'arrow-typescript'];
const fileWriter = ['avsc', 'hyparquet', 'hyparquet-writer', 'hysnappy', 'lzo1x', 'compress-utils'];
const s3 = ['@aws-sdk/client-s3', '@aws-sdk/client-sts'];
const google = ['google-auth-library'];
const gcs = ['@google-cloud/storage', ...google];
const azure = ['@azure/storage-blob'];
const ssh = ['ssh2', '@types/ssh2'];
const pg = ['pg', '@types/pg'];
const dynamo = ['@aws-sdk/client-dynamodb'];

// Include optional capabilities (tunnels, codecs and alternate file formats)
// so one install covers every configuration of the selected connector.
type Drivers = Partial<Record<BuiltinConnectorName, readonly string[]>>;
const common: Drivers = {
  clickhouse: ['@clickhouse/client', ...ssh],
  duckdb: ['@duckdb/node-api'],
  postgres: [...pg, 'pg-cursor', 'pg-logical-replication', 'postgres-array', ...ssh],
  mysql: ['@vlasky/zongji', 'mysql2', ...ssh],
  mssql: ['mssql', ...ssh],
  oracle: ['oracledb', ...ssh],
  bigquery: ['@google-cloud/bigquery', '@google-cloud/storage', '@types/node-int64'],
  mongodb: ['bson', 'mongodb'],
  elasticsearch: ssh,
  snowflake: ['snowflake-sdk'],
  kafka: ['@confluentinc/kafka-javascript', 'avsc', 'aws-msk-iam-sasl-signer-js'],
  'google-sheets': google,
};
const profiles: Record<ConnectorRole, Drivers> = {
  source: {
    ...common,
    s3: [...s3, ...fileReader],
    's3-file': [...s3, ...fileReader],
    'gcs-file': [...gcs, ...fileReader],
    'azure-blob-file': [...azure, ...fileReader],
    'sftp-file': [...ssh, ...fileReader],
    redshift: [...pg, 'pg-cursor'],
    dynamodb: [...dynamo, '@aws-sdk/client-sts'],
    'google-search-console': google,
    'google-ads': google,
    'google-drive': [...google, ...fileReader],
    gmail: google,
    'google-calendar': google,
    'google-tasks': google,
  },
  destination: {
    ...common,
    s3: [...s3, '@aws-sdk/lib-storage', ...fileReader, ...fileWriter],
    's3-data-lake': ['@aws-sdk/client-sts', '@aws-sdk/credential-provider-node', 'iceberg-typescript'],
    gcs: [...gcs, ...fileReader, ...fileWriter],
    'azure-blob': [...azure, ...fileReader, ...fileWriter],
    sftp: [...ssh, ...fileReader, ...fileWriter],
    redshift: [...pg, ...ssh, ...s3, '@aws-sdk/lib-storage', ...fileReader],
    databricks: ['@databricks/sql', '@types/node-fetch', '@types/thrift', '@types/node-int64'],
    dynamodb: dynamo,
    pubsub: ['@google-cloud/pubsub', ...google],
  },
};

const require = createRequire(import.meta.url);
export function profileDrivers(name: BuiltinConnectorName, role: ConnectorRole): string[] {
  const profile = profiles[role];
  return Object.hasOwn(profile, name) ? [...new Set(profile[name])].sort() : [];
}

export function driverInstallCommand(drivers: readonly string[]): string {
  const { peerDependencies } = require('../../package.json') as { peerDependencies: Record<string, string> };
  const packages = drivers.map((name) => {
    if (!Object.hasOwn(peerDependencies, name)) throw new TypeError('Unknown driver ' + name);
    return '"' + name + '@' + peerDependencies[name] + '"';
  });
  return packages.length ? 'npm install ' + packages.join(' ') : 'Included with airbyte-typescript';
}

// A broken native binding or a missing transitive package needs its original
// diagnostic. Only suggest installing a driver when Node named it directly.
export function rethrowDriverError(error: unknown, drivers: readonly string[], label = 'connector'): never {
  if (error instanceof Error && 'code' in error
    && (error.code === 'ERR_MODULE_NOT_FOUND' || error.code === 'MODULE_NOT_FOUND')
    && drivers.some((driver) => error.message.startsWith("Cannot find package '" + driver + "'")
      || error.message.startsWith("Cannot find module '" + driver + "'"))) {
    throw new ConfigurationError('Install the ' + label + ' drivers with ' + driverInstallCommand(drivers), {
      cause: error,
    });
  }
  throw error;
}

export function connectorDriverError(name: BuiltinConnectorName, role?: ConnectorRole) {
  return (error: unknown): never => {
    const drivers = role ? profileDrivers(name, role) : [...(common[name] ?? [])].sort();
    return rethrowDriverError(error, drivers, role ? name + ' ' + role : name);
  };
}
