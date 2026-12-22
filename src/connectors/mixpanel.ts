import { fileURLToPath } from 'node:url';
import { ConfigurationError } from '../core/errors.js';
import { loadDeclarativeSource } from './declarative.js';
import type { DeclarativeManifestSource } from './declarative.js';
import { HttpClient } from './http.js';
import type {
  AirbyteCatalog,
  AirbyteConnectionStatus,
  AirbyteDataChannelConfig,
  AirbyteFileTransferConfig,
  AirbyteMessage,
  AirbyteSource,
  AirbyteStateMessage,
  ConfiguredAirbyteCatalog,
  ConnectorSpecification,
  JsonObject,
} from '../protocol/types.js';

export interface MixpanelSourceOptions {
  client?: HttpClient;
  fetcher?: typeof fetch;
}

export class MixpanelSource implements AirbyteSource {
  private manifestSource: Promise<DeclarativeManifestSource> | undefined;
  private readonly client: HttpClient;

  constructor(options: MixpanelSourceOptions = {}) {
    this.client = options.client ?? new HttpClient(
      options.fetcher === undefined ? {} : { fetcher: options.fetcher },
    );
  }

  async spec(): Promise<ConnectorSpecification> {
    return (await this.getManifestSource()).spec();
  }

  async check(configuration: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    return (await this.getManifestSource()).check(normalizeMixpanelConfiguration(configuration), signal);
  }

  async discover(configuration: JsonObject, signal?: AbortSignal): Promise<AirbyteCatalog> {
    return (await this.getManifestSource()).discover(normalizeMixpanelConfiguration(configuration), signal);
  }

  async read(
    configuration: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    state?: AirbyteStateMessage[],
    signal?: AbortSignal,
    dataChannel?: AirbyteDataChannelConfig,
    fileTransfer?: AirbyteFileTransferConfig,
  ): Promise<AsyncIterable<AirbyteMessage>> {
    return (await this.getManifestSource()).read(
      normalizeMixpanelConfiguration(configuration),
      catalog,
      state,
      signal,
      dataChannel,
      fileTransfer,
    );
  }

  private getManifestSource(): Promise<DeclarativeManifestSource> {
    this.manifestSource ??= loadDeclarativeSource(
      fileURLToPath(new URL('./mixpanel/manifest.yaml', import.meta.url)),
      { client: this.client },
    );
    return this.manifestSource;
  }
}

function normalizeMixpanelConfiguration(configuration: JsonObject): JsonObject {
  const normalized = structuredClone(configuration);
  const credentialsValue = normalized.credentials;
  const credentials: JsonObject = isObject(credentialsValue) ? credentialsValue : {};
  if (Object.hasOwn(normalized, 'api_secret')) {
    credentials.api_secret = normalized.api_secret as JsonObject[keyof JsonObject];
    delete normalized.api_secret;
  }
  if (Object.hasOwn(normalized, 'project_id')) {
    credentials.project_id = normalized.project_id as JsonObject[keyof JsonObject];
    delete normalized.project_id;
  }
  const hasServiceCredentials = isString(credentials.username) && credentials.username.length > 0
    || isString(credentials.secret) && credentials.secret.length > 0;
  const optionTitle = credentials.option_title;
  if (!isString(optionTitle) || optionTitle.length === 0) {
    credentials.option_title = hasServiceCredentials || credentials.api_secret === undefined
      ? 'Service Account'
      : 'Project Secret';
  }
  if (credentials.option_title === 'Project Secret') delete credentials.project_id;
  normalized.credentials = credentials;

  const region = normalized.region ?? 'US';
  if (region !== 'US' && region !== 'EU') throw new ConfigurationError('Mixpanel region must be US or EU');
  normalized.region = region;

  const timezone = normalized.project_timezone ?? 'US/Pacific';
  if (!isString(timezone) || timezone.length === 0) {
    throw new ConfigurationError('Mixpanel project_timezone must be a valid timezone');
  }
  try {
    new Intl.DateTimeFormat('en-US', { timeZone: timezone }).format();
  } catch (error) {
    throw new ConfigurationError(`Mixpanel project_timezone ${timezone} is not a valid timezone`, { cause: error });
  }
  normalized.project_timezone = timezone;

  normalized.start_date = normalizeMixpanelDate(
    normalized.start_date,
    shiftDate(dateInTimezone(timezone), -365),
    'start_date',
  );
  normalized.end_date = normalizeMixpanelDate(
    normalized.end_date,
    shiftDate(dateInTimezone(timezone), -1),
    'end_date',
  );
  if (normalized.select_properties_by_default === undefined || normalized.select_properties_by_default === null) {
    normalized.select_properties_by_default = true;
  }
  if (typeof normalized.select_properties_by_default !== 'boolean') {
    throw new ConfigurationError('Mixpanel select_properties_by_default must be a boolean');
  }
  normalized.attribution_window = nonNegativeInteger(normalized.attribution_window, 5, 'attribution_window');
  normalized.export_lookback_window = nonNegativeInteger(
    normalized.export_lookback_window,
    0,
    'export_lookback_window',
  );
  normalized.date_window_size = positiveInteger(normalized.date_window_size, 30, 'date_window_size');
  normalized.page_size = positiveInteger(normalized.page_size, 1000, 'page_size');
  normalized.num_workers = positiveInteger(normalized.num_workers, 3, 'num_workers');
  if ((normalized.num_workers as number) > 25) {
    throw new ConfigurationError('Mixpanel num_workers must be 25 or less');
  }
  return normalized;
}

function normalizeMixpanelDate(value: unknown, fallback: string, name: string): string {
  if (value === undefined || value === null || value === '') return fallback;
  if (!isString(value)) throw new ConfigurationError(`Mixpanel ${name} must be a date string`);
  if (/^\d{4}-\d{2}-\d{2}$/u.test(value)) {
    const parsed = new Date(`${value}T00:00:00.000Z`);
    if (Number.isFinite(parsed.getTime()) && parsed.toISOString().slice(0, 10) === value) return value;
  } else if (/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$/u.test(value)) {
    const parsed = new Date(value);
    if (Number.isFinite(parsed.getTime()) && parsed.toISOString().slice(0, 19) + 'Z' === value) {
      return value.slice(0, 10);
    }
  }
  throw new ConfigurationError(`Mixpanel ${name} must use YYYY-MM-DD or YYYY-MM-DDTHH:mm:ssZ`);
}

function dateInTimezone(timezone: string): string {
  const parts = new Intl.DateTimeFormat('en-CA', {
    timeZone: timezone,
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
  }).formatToParts(new Date());
  const values = Object.fromEntries(parts.map(({ type, value }) => [type, value]));
  return `${values.year}-${values.month}-${values.day}`;
}

function shiftDate(value: string, days: number): string {
  const date = new Date(`${value}T00:00:00.000Z`);
  date.setUTCDate(date.getUTCDate() + days);
  return date.toISOString().slice(0, 10);
}

function nonNegativeInteger(value: unknown, fallback: number, name: string): number {
  const resolved = value ?? fallback;
  if (typeof resolved !== 'number' || !Number.isSafeInteger(resolved) || resolved < 0) {
    throw new ConfigurationError(`Mixpanel ${name} must be a non-negative integer`);
  }
  return resolved;
}

function positiveInteger(value: unknown, fallback: number, name: string): number {
  const resolved = value ?? fallback;
  if (typeof resolved !== 'number' || !Number.isSafeInteger(resolved) || resolved < 1) {
    throw new ConfigurationError(`Mixpanel ${name} must be a positive integer`);
  }
  return resolved;
}

function isObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function isString(value: unknown): value is string {
  return typeof value === 'string';
}
