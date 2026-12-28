import { connectorDriverError, profileDrivers } from './drivers.js';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { isAbsolute, resolve } from 'node:path';
import { AirbyteConnectorRegistry } from '../connectors/registry.js';
import { isSource } from '../protocol/messages.js';
import type { AirbyteDestination, AirbyteSource } from '../protocol/types.js';
import { dockerConnectorCommand, ProcessAirbyteDestination, ProcessAirbyteSource } from './process-actor.js';

export type ConnectorRole = 'source' | 'destination';

// Keep the key union in public declarations while hiding driver-specific
// implementations from TypeScript projects using just the runtime.
function factories<T>() {
  return <Name extends string>(entries: Record<Name, () => Promise<T>>) => entries;
}

const builtinSources = factories<AirbyteSource>()({
  'airbyte': () => import('../connectors/airbyte.js').then((module) => new module.AirbyteMetadataSource()),
  'jsonl-file': () => import('../connectors/jsonl-file.js').then((module) => new module.JsonlFileSource()),
  'csv-file': () => import('../connectors/csv-file.js').then((module) => new module.CsvFileSource()),
  's3-file': () => import('../connectors/s3-file.js').then((module) => new module.S3FileSource()),
  's3': () => import('../connectors/s3-source.js').then((module) => new module.S3Source()),
  'redshift': () => import('../connectors/redshift-source.js').then((module) => new module.RedshiftSource()),
  'clickhouse': () => import('../connectors/clickhouse.js').then((module) => new module.ClickHouseSource()),
  'duckdb': () => import('../connectors/duckdb.js').then((module) => new module.DuckDbSource()),
  'gcs-file': () => import('../connectors/gcs-file.js').then((module) => new module.GcsFileSource()),
  'azure-blob-file': () => import('../connectors/azure-blob-file.js').then((module) => new module.AzureBlobFileSource()),
  'sftp-file': () => import('../connectors/sftp-file.js').then((module) => new module.SftpFileSource()),
  'sqlite': () => import('../connectors/sqlite.js').then((module) => new module.SqliteSource()),
  'postgres': () => import('../connectors/postgres.js').then((module) => new module.PostgresSource()),
  'mysql': () => import('../connectors/mysql.js').then((module) => new module.MysqlSource()),
  'mssql': () => import('../connectors/mssql.js').then((module) => new module.MssqlSource()),
  'oracle': () => import('../connectors/oracle.js').then((module) => new module.OracleSource()),
  'bigquery': () => import('../connectors/bigquery.js').then((module) => new module.BigQuerySource()),
  'dynamodb': () => import('../connectors/dynamodb.js').then((module) => new module.DynamoDBSource()),
  'mongodb': () => import('../connectors/mongodb.js').then((module) => new module.MongoDbSource()),
  'elasticsearch': () => import('../connectors/elasticsearch.js').then((module) => new module.ElasticsearchSource()),
  'snowflake': () => import('../connectors/snowflake.js').then((module) => new module.SnowflakeSource()),
  'kafka': () => import('../connectors/kafka.js').then((module) => new module.KafkaSource()),
  'salesforce': () => import('../connectors/salesforce.js').then((module) => new module.SalesforceSource()),
  'github': () => import('../connectors/github.js').then((module) => new module.GithubSource()),
  'shopify': () => import('../connectors/shopify.js').then((module) => new module.ShopifySource()),
  'stripe': () => import('../connectors/stripe.js').then((module) => new module.StripeSource()),
  'hubspot': () => import('../connectors/hubspot.js').then((module) => new module.HubSpotSource()),
  'zendesk': () => import('../connectors/zendesk.js').then((module) => new module.ZendeskSource()),
  'google-sheets': () => import('../connectors/google-sheets.js').then((module) => new module.GoogleSheetsSource()),
  'google-search-console': () => import('../connectors/google-search-console.js').then((module) => new module.GoogleSearchConsoleSource()),
  'google-analytics-data-api': () => import('../connectors/google-analytics-data-api.js').then((module) => new module.GoogleAnalyticsDataApiSource()),
  'google-ads': () => import('../connectors/google-ads.js').then((module) => new module.GoogleAdsSource()),
  'google-drive': () => import('../connectors/google-drive.js').then((module) => new module.GoogleDriveSource()),
  'gmail': () => import('../connectors/gmail.js').then((module) => new module.GmailSource()),
  'google-calendar': () => import('../connectors/google-calendar.js').then((module) => new module.GoogleCalendarSource()),
  'google-tasks': () => import('../connectors/google-tasks.js').then((module) => new module.GoogleTasksSource()),
  'intercom': () => import('../connectors/intercom.js').then((module) => new module.IntercomSource()),
  'airtable': () => import('../connectors/airtable.js').then((module) => new module.AirtableSource()),
  'asana': () => import('../connectors/asana.js').then((module) => new module.AsanaSource()),
  'slack': () => import('../connectors/slack.js').then((module) => new module.SlackSource()),
  'notion': () => import('../connectors/notion.js').then((module) => new module.NotionSource()),
  'jira': () => import('../connectors/jira.js').then((module) => new module.JiraSource()),
  'linear': () => import('../connectors/linear.js').then((module) => new module.LinearSource()),
  'sentry': () => import('../connectors/sentry.js').then((module) => new module.SentrySource()),
  'gitlab': () => import('../connectors/gitlab.js').then((module) => new module.GitLabSource()),
  'amplitude': () => import('../connectors/amplitude.js').then((module) => new module.AmplitudeSource()),
  'mixpanel': () => import('../connectors/mixpanel.js').then((module) => new module.MixpanelSource()),
  'posthog': () => import('../connectors/posthog.js').then((module) => new module.PostHogSource()),
  'facebook-marketing': () => import('../connectors/facebook-marketing.js').then((module) => new module.FacebookMarketingSource()),
  'tiktok-marketing': () => import('../connectors/tiktok-marketing.js').then((module) => new module.TikTokMarketingSource()),
  'amazon-ads': () => import('../connectors/amazon-ads.js').then((module) => new module.AmazonAdsSource()),
  'amazon-seller-partner': () => import('../connectors/amazon-seller-partner.js').then((module) => new module.AmazonSellerPartnerSource()),
});

const builtinDestinations = factories<AirbyteDestination>()({
  'jsonl-file': () => import('../connectors/jsonl-file.js').then((module) => new module.JsonlFileDestination()),
  'csv-file': () => import('../connectors/csv-file.js').then((module) => new module.CsvFileDestination()),
  's3': () => import('../connectors/s3-destination.js').then((module) => new module.S3Destination()),
  's3-data-lake': () => import('../connectors/s3-data-lake-destination.js').then((module) => new module.S3DataLakeDestination()),
  'gcs': () => import('../connectors/gcs-destination.js').then((module) => new module.GcsDestination()),
  'azure-blob': () => import('../connectors/azure-blob-destination.js').then((module) => new module.AzureBlobDestination()),
  'sftp': () => import('../connectors/sftp-destination.js').then((module) => new module.SftpDestination()),
  'redshift': () => import('../connectors/redshift-destination.js').then((module) => new module.RedshiftDestination()),
  'clickhouse': () => import('../connectors/clickhouse.js').then((module) => new module.ClickHouseDestination()),
  'databricks': () => import('../connectors/databricks-destination.js').then((module) => new module.DatabricksDestination()),
  'duckdb': () => import('../connectors/duckdb.js').then((module) => new module.DuckDbDestination()),
  'sqlite': () => import('../connectors/sqlite.js').then((module) => new module.SqliteDestination()),
  'postgres': () => import('../connectors/postgres.js').then((module) => new module.PostgresDestination()),
  'mysql': () => import('../connectors/mysql.js').then((module) => new module.MysqlDestination()),
  'mssql': () => import('../connectors/mssql.js').then((module) => new module.MssqlDestination()),
  'oracle': () => import('../connectors/oracle.js').then((module) => new module.OracleDestination()),
  'bigquery': () => import('../connectors/bigquery.js').then((module) => new module.BigQueryDestination()),
  'dynamodb': () => import('../connectors/dynamodb-destination.js').then((module) => new module.DynamoDBDestination()),
  'mongodb': () => import('../connectors/mongodb.js').then((module) => new module.MongoDbDestination()),
  'elasticsearch': () => import('../connectors/elasticsearch.js').then((module) => new module.ElasticsearchDestination()),
  'snowflake': () => import('../connectors/snowflake.js').then((module) => new module.SnowflakeDestination()),
  'kafka': () => import('../connectors/kafka.js').then((module) => new module.KafkaDestination()),
  'google-sheets': () => import('../connectors/google-sheets-destination.js').then((module) => new module.GoogleSheetsDestination()),
  'pubsub': () => import('../connectors/google-pubsub-destination.js').then((module) => new module.GooglePubSubDestination()),
});

export type BuiltinConnectorName = keyof typeof builtinSources | keyof typeof builtinDestinations;

export function listBuiltinConnectors(role: ConnectorRole): string[] {
  return Object.keys(role === 'source' ? builtinSources : builtinDestinations);
}

export function isBuiltinConnector(name: string, role: ConnectorRole): name is BuiltinConnectorName {
  return Object.hasOwn(role === 'source' ? builtinSources : builtinDestinations, name);
}

export function connectorDrivers(name: string, role: ConnectorRole): string[] {
  if ((role !== 'source' && role !== 'destination') || !isBuiltinConnector(name, role)) {
    throw new TypeError('Choose a built-in connector and a supported role');
  }
  return profileDrivers(name, role);
}

export async function loadConnector(name: string, role: 'source'): Promise<AirbyteSource>;
export async function loadConnector(name: string, role: 'destination'): Promise<AirbyteDestination>;
export async function loadConnector(
  name: string,
  role: ConnectorRole,
): Promise<AirbyteSource | AirbyteDestination> {
  if (role === 'source' && isDeclarativeManifestPath(name)) {
    const { loadDeclarativeSource } = await import('../connectors/declarative.js');
    return loadDeclarativeSource(name.startsWith('file:') ? fileURLToPath(name) : name);
  }
  if (isBuiltinConnector(name, role)) {
    const factories: Record<string, () => Promise<AirbyteSource | AirbyteDestination>> =
      role === 'source' ? builtinSources : builtinDestinations;
    const factory = factories[name];
    if (factory) return factory().catch(connectorDriverError(name, role));
  }
  const otherRole = role === 'source' ? 'destination' : 'source';
  if (isBuiltinConnector(name, otherRole)) {
    throw new TypeError(`${name} is a ${otherRole} connector`);
  }

  const moduleUrl = moduleSpecifier(name);
  const loaded: unknown = await import(moduleUrl);
  if (typeof loaded !== 'object' || loaded === null) {
    throw new TypeError(`Connector module ${name} must export a connector`);
  }

  const moduleExports = loaded as Record<string, unknown>;
  const factoryName = role === 'source' ? 'createSource' : 'createDestination';
  const factory = moduleExports[factoryName];
  if (typeof factory === 'function') {
    const connector: unknown = await factory();
    if (role === 'source' && isSource(connector)) return connector;
    if (role === 'destination' && isDestination(connector)) return connector;
    throw new TypeError(`${factoryName}() returned an incompatible connector`);
  }

  const candidate = moduleExports[role] ?? moduleExports.default;
  if (typeof candidate === 'function') {
    const constructor = candidate as new () => unknown;
    const connector = new constructor();
    if (role === 'source' && isSource(connector)) return connector;
    if (role === 'destination' && isDestination(connector)) return connector;
  } else {
    if (role === 'source' && isSource(candidate)) return candidate;
    if (role === 'destination' && isDestination(candidate)) return candidate;
  }

  throw new TypeError(`Connector module ${name} does not provide a valid ${role}`);
}

function isDeclarativeManifestPath(value: string): boolean {
  const isManifest = /\.ya?ml$/iu.test(value);
  const isPath = value.startsWith('file:') || value.startsWith('./') || value.startsWith('../') || isAbsolute(value);
  return isManifest && isPath;
}

function moduleSpecifier(value: string): string {
  if (value.startsWith('file:')) return value;
  if (value.startsWith('./') || value.startsWith('../') || isAbsolute(value)) {
    return pathToFileURL(resolve(value)).href;
  }
  return value;
}

export async function loadAirbyteConnector(
  name: string,
  role: 'source',
  registry?: AirbyteConnectorRegistry,
): Promise<AirbyteSource>;
export async function loadAirbyteConnector(
  name: string,
  role: 'destination',
  registry?: AirbyteConnectorRegistry,
): Promise<AirbyteDestination>;
export async function loadAirbyteConnector(
  name: string,
  role: ConnectorRole,
  registry: AirbyteConnectorRegistry = new AirbyteConnectorRegistry(),
): Promise<AirbyteSource | AirbyteDestination> {
  try {
    return role === 'source'
      ? await loadConnector(name, 'source')
      : await loadConnector(name, 'destination');
  } catch (error) {
    if (!isConnectorName(name) || !isMissingRequestedModule(error, name)) throw error;
    const entry = await registry.getByName(name, role);
    if (!entry) {
      throw new TypeError(`No ${role} connector named ${name} was found as a module or registry entry`, {
        cause: error,
      });
    }
    const process = dockerConnectorCommand(`${entry.dockerRepository}:${entry.dockerImageTag}`);
    return role === 'source'
      ? new ProcessAirbyteSource(
        process,
        entry.specification,
        entry.connectorIPCOptions,
        entry.supportsFileTransfer,
      )
      : new ProcessAirbyteDestination(
        process,
        entry.specification,
        entry.connectorIPCOptions,
        entry.supportsFileTransfer,
      );
  }
}

function isDestination(value: unknown): value is AirbyteDestination {
  if (typeof value !== 'object' || value === null) return false;
  const candidate = value as Partial<AirbyteDestination>;
  return typeof candidate.spec === 'function'
    && typeof candidate.check === 'function'
    && typeof candidate.write === 'function';
}

function isConnectorName(value: string): boolean {
  return /^[a-z0-9][a-z0-9._-]*$/iu.test(value);
}

function isModuleNotFound(error: unknown): boolean {
  return typeof error === 'object'
    && error !== null
    && 'code' in error
    && error.code === 'ERR_MODULE_NOT_FOUND';
}

function isMissingRequestedModule(error: unknown, specifier: string): boolean {
  if (!isModuleNotFound(error)) return false;
  try {
    import.meta.resolve(specifier);
    return false;
  } catch (resolutionError) {
    return isModuleNotFound(resolutionError);
  }
}
