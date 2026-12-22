import { OAuth2Client } from 'google-auth-library';
import { ConfigurationError, SyncError } from '../core/errors.js';
import { setJsonProperty } from '../core/json-value.js';
import { parseJsonResponse, readJsonText } from './json-response.js';
import { readErrorResponseBody } from './error-response.js';
import { DEFAULT_HTTP_RESPONSE_SIZE_BYTES, limitHttpResponseBody } from './http.js';
import { AIRBYTE_PROTOCOL_VERSION } from '../protocol/types.js';
import type {
  AirbyteCatalog,
  AirbyteConnectionStatus,
  AirbyteJsonSchema,
  AirbyteMessage,
  AirbyteSource,
  AirbyteStateMessage,
  AirbyteStream,
  ConfiguredAirbyteCatalog,
  ConnectorSpecification,
  JsonObject,
} from '../protocol/types.js';
import type { DeclarativeOAuthTokenUpdateCallback } from './declarative.js';

const GOOGLE_ADS_SCOPE = 'https://www.googleapis.com/auth/adwords';
const MAX_RETRIES = 5;
const REPORT_WINDOW_DAYS = 14;
const CLICK_VIEW_WINDOW_DAYS = 1;
const REPORT_RETENTION_MONTHS = 37;
const CLICK_VIEW_RETENTION_DAYS = 90;
const CHANGE_STATUS_RETENTION_DAYS = 90;
const CHANGE_STATUS_QUERY_DELAY_SECONDS = 180;
const CHANGE_STATUS_OVERLAP_SECONDS = 180;
const CHANGE_STATUS_LIMIT = 10_000;
const CHANGE_STATUS_RESOURCE_BATCH_SIZE = 250;

interface GoogleAdsStreamDefinition {
  name: string;
  query: string;
  primaryKey?: string[][];
  hasDateCursor: boolean;
  changeStatusResourceType?: 'AD_GROUP_CRITERION' | 'CAMPAIGN_CRITERION';
  changeStatusResourceField?: 'adGroupCriterion' | 'campaignCriterion';
  resourceNameField?: string;
  statusField?: string;
  isListingGroupCriterion?: boolean;
  isClickView?: boolean;
  hasMetrics: boolean;
}

interface GoogleAdsCustomQuery {
  name: string;
  query: string;
  primaryKey?: string[][];
}

interface GoogleAdsConfiguration {
  credentials: JsonObject;
  customerIds: string[];
  loginCustomerId?: string;
  startDate: string;
  endDate?: string;
  customerStatusFilter: string[];
  conversionWindowDays: number;
  customQueries: GoogleAdsCustomQuery[];
}

interface GoogleAdsAccount {
  customerId: string;
  isManager: boolean;
  timeZone: string;
  loginCustomerId?: string;
  status?: string;
}

interface DateWindow {
  start: string;
  end: string;
}

const DEFAULT_STREAMS: GoogleAdsStreamDefinition[] = [
  {
    name: 'customer',
    query: 'SELECT customer.id, customer.descriptive_name, customer.currency_code, customer.time_zone, customer.manager, customer.status FROM customer',
    primaryKey: [['customer', 'id']],
    hasDateCursor: false,
    hasMetrics: false,
  },
  {
    name: 'customer_label',
    query: 'SELECT customer.id, customer_label.customer, customer_label.label, customer_label.resource_name, label.id, label.name FROM customer_label',
    primaryKey: [['customer_label', 'resource_name']],
    hasDateCursor: false,
    hasMetrics: false,
  },
  {
    name: 'campaign_criterion',
    query: 'SELECT campaign.id, campaign.name, campaign_criterion.criterion_id, campaign_criterion.type, campaign_criterion.status, campaign_criterion.negative, campaign_criterion.resource_name FROM campaign_criterion',
    primaryKey: [['campaign', 'id'], ['campaign_criterion', 'criterion_id']],
    hasDateCursor: false,
    changeStatusResourceType: 'CAMPAIGN_CRITERION',
    changeStatusResourceField: 'campaignCriterion',
    resourceNameField: 'campaign_criterion.resource_name',
    statusField: 'campaign_criterion.status',
    hasMetrics: false,
  },
  {
    name: 'campaign_label',
    query: 'SELECT campaign.id, campaign.name, campaign_label.campaign, campaign_label.label, campaign_label.resource_name, label.id, label.name FROM campaign_label',
    primaryKey: [['campaign_label', 'resource_name']],
    hasDateCursor: false,
    hasMetrics: false,
  },
  {
    name: 'label',
    query: 'SELECT label.id, label.name, label.status, label.resource_name FROM label',
    primaryKey: [['label', 'id']],
    hasDateCursor: false,
    hasMetrics: false,
  },
  {
    name: 'ad_group_ad_label',
    query: 'SELECT ad_group.id, ad_group_ad.ad.id, ad_group_ad_label.ad_group_ad, ad_group_ad_label.label, ad_group_ad_label.resource_name, label.id, label.name FROM ad_group_ad_label',
    primaryKey: [['ad_group_ad_label', 'resource_name']],
    hasDateCursor: false,
    hasMetrics: false,
  },
  {
    name: 'ad_group_criterion_label',
    query: 'SELECT ad_group.id, ad_group_criterion.criterion_id, ad_group_criterion_label.ad_group_criterion, ad_group_criterion_label.label, ad_group_criterion_label.resource_name, label.id, label.name FROM ad_group_criterion_label',
    primaryKey: [['ad_group_criterion_label', 'resource_name']],
    hasDateCursor: false,
    hasMetrics: false,
  },
  {
    name: 'ad_group_label',
    query: 'SELECT ad_group.id, ad_group_label.ad_group, ad_group_label.label, ad_group_label.resource_name, label.id, label.name FROM ad_group_label',
    primaryKey: [['ad_group', 'id'], ['ad_group_label', 'resource_name']],
    hasDateCursor: false,
    hasMetrics: false,
  },
  {
    name: 'campaign_bidding_strategy',
    query: 'SELECT campaign.id, campaign.name, campaign.bidding_strategy, campaign.bidding_strategy_type FROM campaign',
    primaryKey: [['campaign', 'id']],
    hasDateCursor: false,
    hasMetrics: false,
  },
  {
    name: 'ad_group_bidding_strategy',
    query: 'SELECT campaign.id, ad_group.id, ad_group.name, ad_group.cpc_bid_micros, ad_group.cpm_bid_micros, ad_group.target_cpa_micros, ad_group.target_roas FROM ad_group',
    primaryKey: [['campaign', 'id'], ['ad_group', 'id']],
    hasDateCursor: false,
    hasMetrics: false,
  },
  {
    name: 'audience',
    query: 'SELECT audience.resource_name, audience.description, audience.dimensions FROM audience',
    primaryKey: [['audience', 'resource_name']],
    hasDateCursor: false,
    hasMetrics: false,
  },
  {
    name: 'user_interest',
    query: 'SELECT user_interest.resource_name, user_interest.name, user_interest.taxonomy_type, user_interest.launched_to_all FROM user_interest',
    primaryKey: [['user_interest', 'resource_name']],
    hasDateCursor: false,
    hasMetrics: false,
  },
  {
    name: 'account_performance_report',
    query: 'SELECT customer.id, customer.descriptive_name, customer.currency_code, segments.date, metrics.clicks, metrics.impressions, metrics.cost_micros, metrics.conversions, metrics.ctr, metrics.average_cpc FROM customer',
    primaryKey: [['customer', 'id'], ['segments', 'date']],
    hasDateCursor: true,
    hasMetrics: true,
  },
  {
    name: 'campaign',
    query: 'SELECT campaign.id, campaign.name, campaign.status, campaign.advertising_channel_type, campaign.start_date, campaign.end_date, campaign.bidding_strategy_type, segments.date, metrics.clicks, metrics.impressions, metrics.cost_micros, metrics.conversions, metrics.ctr FROM campaign',
    primaryKey: [['campaign', 'id'], ['segments', 'date']],
    hasDateCursor: true,
    hasMetrics: true,
  },
  {
    name: 'campaign_budget',
    query: 'SELECT campaign_budget.id, campaign_budget.name, campaign_budget.status, campaign_budget.amount_micros, segments.date, metrics.clicks, metrics.impressions, metrics.cost_micros, metrics.conversions FROM campaign_budget',
    primaryKey: [['campaign_budget', 'id'], ['segments', 'date']],
    hasDateCursor: true,
    hasMetrics: true,
  },
  {
    name: 'geographic_view',
    query: 'SELECT geographic_view.country_criterion_id, geographic_view.location_type, segments.date FROM geographic_view',
    primaryKey: [['geographic_view', 'country_criterion_id'], ['geographic_view', 'location_type'], ['segments', 'date']],
    hasDateCursor: true,
    hasMetrics: false,
  },
  {
    name: 'geographic_view_with_metrics',
    query: 'SELECT geographic_view.country_criterion_id, geographic_view.location_type, segments.date, metrics.clicks, metrics.impressions, metrics.cost_micros, metrics.conversions, metrics.ctr FROM geographic_view',
    primaryKey: [['geographic_view', 'country_criterion_id'], ['geographic_view', 'location_type'], ['segments', 'date']],
    hasDateCursor: true,
    hasMetrics: true,
  },
  {
    name: 'geo_performance',
    query: 'SELECT geographic_view.country_criterion_id, geographic_view.location_type, segments.geo_target_region, segments.geo_target_metro, segments.geo_target_city, segments.geo_target_most_specific_location, segments.date, segments.device, segments.ad_network_type, metrics.clicks, metrics.impressions, metrics.cost_micros, metrics.conversions FROM geographic_view',
    primaryKey: [['geographic_view', 'country_criterion_id'], ['segments', 'geo_target_most_specific_location'], ['segments', 'date'], ['segments', 'device'], ['segments', 'ad_network_type']],
    hasDateCursor: true,
    hasMetrics: true,
  },
  {
    name: 'user_location_view',
    query: 'SELECT user_location_view.country_criterion_id, user_location_view.targeting_location, segments.date, metrics.clicks, metrics.impressions, metrics.cost_micros, metrics.conversions FROM user_location_view',
    primaryKey: [['user_location_view', 'country_criterion_id'], ['user_location_view', 'targeting_location'], ['segments', 'date']],
    hasDateCursor: true,
    hasMetrics: true,
  },
  {
    name: 'display_keyword_view',
    query: 'SELECT display_keyword_view.resource_name, campaign.id, ad_group.id, ad_group_criterion.criterion_id, ad_group_criterion.keyword.text, segments.date, segments.ad_network_type, metrics.clicks, metrics.impressions, metrics.cost_micros, metrics.conversions FROM display_keyword_view',
    primaryKey: [['display_keyword_view', 'resource_name'], ['segments', 'date'], ['segments', 'ad_network_type']],
    hasDateCursor: true,
    hasMetrics: true,
  },
  {
    name: 'topic_view',
    query: 'SELECT topic_view.resource_name, campaign.id, ad_group.id, ad_group_criterion.criterion_id, segments.date, segments.ad_network_type, metrics.clicks, metrics.impressions, metrics.cost_micros, metrics.conversions FROM topic_view',
    primaryKey: [['topic_view', 'resource_name'], ['segments', 'date'], ['segments', 'ad_network_type']],
    hasDateCursor: true,
    hasMetrics: true,
  },
  {
    name: 'shopping_performance_view',
    query: 'SELECT campaign.id, ad_group.id, segments.product_item_id, segments.product_brand, segments.product_title, segments.product_type_l1, segments.product_type_l2, segments.product_type_l3, segments.product_condition, segments.product_channel, segments.date, metrics.clicks, metrics.impressions, metrics.cost_micros, metrics.conversions FROM shopping_performance_view',
    primaryKey: [['campaign', 'id'], ['ad_group', 'id'], ['segments', 'product_item_id'], ['segments', 'product_brand'], ['segments', 'product_type_l1'], ['segments', 'product_type_l2'], ['segments', 'product_type_l3'], ['segments', 'date']],
    hasDateCursor: true,
    hasMetrics: true,
  },
  {
    name: 'keyword_view',
    query: 'SELECT campaign.id, ad_group.id, ad_group_criterion.criterion_id, ad_group_criterion.keyword.text, ad_group_criterion.keyword.match_type, segments.date, segments.ad_network_type, segments.device, metrics.clicks, metrics.impressions, metrics.cost_micros, metrics.conversions FROM keyword_view',
    primaryKey: [['campaign', 'id'], ['ad_group', 'id'], ['ad_group_criterion', 'criterion_id'], ['segments', 'date'], ['segments', 'ad_network_type'], ['segments', 'device']],
    hasDateCursor: true,
    hasMetrics: true,
  },
  {
    name: 'ad_performance',
    query: 'SELECT campaign.id, ad_group.id, ad_group_ad.ad.id, ad_group_ad.ad.name, ad_group_ad.status, segments.date, segments.ad_network_type, segments.device, metrics.clicks, metrics.impressions, metrics.cost_micros, metrics.conversions FROM ad_group_ad',
    primaryKey: [['campaign', 'id'], ['ad_group', 'id'], ['ad_group_ad', 'ad', 'id'], ['segments', 'date'], ['segments', 'ad_network_type'], ['segments', 'device']],
    hasDateCursor: true,
    hasMetrics: true,
  },
  {
    name: 'ad_group_ad_legacy',
    query: 'SELECT campaign.id, ad_group.id, ad_group_ad.ad.id, ad_group_ad.ad.name, ad_group_ad.status, segments.date, metrics.clicks, metrics.impressions, metrics.cost_micros, metrics.conversions FROM ad_group_ad',
    primaryKey: [['campaign', 'id'], ['ad_group', 'id'], ['ad_group_ad', 'ad', 'id'], ['segments', 'date']],
    hasDateCursor: true,
    hasMetrics: true,
  },
  {
    name: 'ad_group',
    query: 'SELECT campaign.id, campaign.name, ad_group.id, ad_group.name, ad_group.status, ad_group.type, segments.date, metrics.clicks, metrics.impressions, metrics.cost_micros, metrics.conversions FROM ad_group',
    primaryKey: [['campaign', 'id'], ['ad_group', 'id'], ['segments', 'date']],
    hasDateCursor: true,
    hasMetrics: true,
  },
  {
    name: 'ad_group_ad',
    query: 'SELECT campaign.id, ad_group.id, ad_group_ad.ad.id, ad_group_ad.ad.name, ad_group_ad.status, segments.date, metrics.clicks, metrics.impressions, metrics.cost_micros, metrics.conversions FROM ad_group_ad',
    primaryKey: [['campaign', 'id'], ['ad_group', 'id'], ['ad_group_ad', 'ad', 'id'], ['segments', 'date']],
    hasDateCursor: true,
    hasMetrics: true,
  },
  {
    name: 'ad_group_criterion',
    query: 'SELECT campaign.id, ad_group.id, ad_group_criterion.criterion_id, ad_group_criterion.type, ad_group_criterion.status, ad_group_criterion.negative, ad_group_criterion.keyword.text, ad_group_criterion.keyword.match_type, ad_group_criterion.resource_name FROM ad_group_criterion',
    primaryKey: [['campaign', 'id'], ['ad_group', 'id'], ['ad_group_criterion', 'criterion_id']],
    hasDateCursor: false,
    changeStatusResourceType: 'AD_GROUP_CRITERION',
    changeStatusResourceField: 'adGroupCriterion',
    resourceNameField: 'ad_group_criterion.resource_name',
    statusField: 'ad_group_criterion.status',
    hasMetrics: false,
  },
  {
    name: 'ad_listing_group_criterion',
    query: "SELECT campaign.id, ad_group.id, ad_group_criterion.criterion_id, ad_group_criterion.type, ad_group_criterion.status, ad_group_criterion.resource_name FROM ad_group_criterion WHERE ad_group_criterion.type = 'LISTING_GROUP'",
    primaryKey: [['campaign', 'id'], ['ad_group', 'id'], ['ad_group_criterion', 'criterion_id']],
    hasDateCursor: false,
    changeStatusResourceType: 'AD_GROUP_CRITERION',
    changeStatusResourceField: 'adGroupCriterion',
    resourceNameField: 'ad_group_criterion.resource_name',
    statusField: 'ad_group_criterion.status',
    isListingGroupCriterion: true,
    hasMetrics: false,
  },
  {
    name: 'click_view',
    query: 'SELECT click_view.gclid, click_view.ad_group_ad, segments.date, segments.ad_network_type, segments.device FROM click_view',
    primaryKey: [['click_view', 'gclid'], ['segments', 'date']],
    hasDateCursor: true,
    isClickView: true,
    hasMetrics: false,
  },
];

const googleAdsSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  documentationUrl: 'https://docs.airbyte.com/integrations/sources/google-ads',
  supportsIncremental: true,
  connectionSpecification: {
    type: 'object',
    required: ['credentials'],
    additionalProperties: true,
    properties: {
      credentials: {
        type: 'object',
        required: ['auth_type'],
        additionalProperties: true,
        properties: {
          auth_type: { type: 'string', enum: ['Client', 'AccessToken'], default: 'Client' },
          client_id: { type: 'string', minLength: 1, airbyte_secret: true },
          client_secret: { type: 'string', minLength: 1, airbyte_secret: true },
          refresh_token: { type: 'string', minLength: 1, airbyte_secret: true },
          access_token: { type: 'string', minLength: 1, airbyte_secret: true },
          developer_token: {
            type: 'string',
            airbyte_secret: true,
            description: 'Accepted for existing configurations. Google Ads no longer requires this header.',
          },
        },
        oneOf: [
          {
            title: 'Google OAuth',
            required: ['auth_type', 'client_id', 'client_secret', 'refresh_token'],
            properties: { auth_type: { const: 'Client' } },
          },
          {
            title: 'Access Token',
            required: ['auth_type', 'access_token'],
            properties: { auth_type: { const: 'AccessToken' } },
          },
        ],
      },
      customer_id: {
        type: 'string',
        description: 'Optional comma-separated customer IDs. A manager account ID includes its active linked accounts.',
      },
      customer_ids: {
        type: 'array',
        items: { type: 'string' },
        description: 'Optional customer IDs to sync.',
      },
      login_customer_id: {
        type: 'string',
        description: 'Manager account ID used to access customer accounts when needed.',
      },
      customer_status_filter: {
        type: 'array',
        items: { type: 'string' },
        description: 'Optional customer statuses to include.',
      },
      start_date: {
        type: 'string',
        format: 'date',
        pattern: '^[0-9]{4}-[0-9]{2}-[0-9]{2}$',
        description: 'First date included in reports. Defaults to two years before the current date.',
      },
      end_date: {
        type: 'string',
        format: 'date',
        pattern: '^[0-9]{4}-[0-9]{2}-[0-9]{2}$',
        description: 'Last date included in reports. Defaults to the latest completed day in each account time zone.',
      },
      conversion_window_days: {
        type: 'integer',
        minimum: 1,
        maximum: 90,
        default: 14,
        description: 'Number of recent days to re-read so updated conversion totals are captured.',
      },
      custom_queries_array: {
        type: 'array',
        items: {
          type: 'object',
          required: ['name', 'query'],
          additionalProperties: false,
          properties: {
            name: { type: 'string', minLength: 1 },
            query: { type: 'string', minLength: 1 },
            primary_key: {
              type: 'array',
              items: { type: 'array', items: { type: 'string' } },
            },
          },
        },
      },
    },
  },
  advanced_auth: {
    auth_flow_type: 'oauth2.0',
    predicate_key: ['credentials', 'auth_type'],
    predicate_value: 'Client',
    oauth_config_specification: {
      oauth_connector_input_specification: {
        consent_url: 'https://accounts.google.com/o/oauth2/v2/auth?{{client_id_param}}&{{redirect_uri_param}}&response_type=code&scope=https%3A%2F%2Fwww.googleapis.com%2Fauth%2Fadwords&access_type=offline&{{state_param}}&include_granted_scopes=true&prompt=consent',
        access_token_url: 'https://oauth2.googleapis.com/token?{{client_id_param}}&{{client_secret_param}}&{{auth_code_param}}&{{redirect_uri_param}}&grant_type=authorization_code',
        scope: GOOGLE_ADS_SCOPE,
        extract_output: ['refresh_token', 'access_token'],
      },
      complete_oauth_output_specification: {
        type: 'object',
        properties: {
          access_token: { type: 'string', path_in_connector_config: ['credentials', 'access_token'] },
          refresh_token: { type: 'string', path_in_connector_config: ['credentials', 'refresh_token'] },
        },
      },
      complete_oauth_server_input_specification: {
        type: 'object',
        required: ['client_id', 'client_secret'],
        properties: {
          client_id: { type: 'string' },
          client_secret: { type: 'string', airbyte_secret: true },
        },
      },
      complete_oauth_server_output_specification: {
        type: 'object',
        client_id_key: 'client_id',
        client_secret_key: 'client_secret',
      },
    },
  },
};

export interface GoogleAdsSourceOptions {
  fetcher?: typeof fetch;
  onOAuthTokenUpdated?: DeclarativeOAuthTokenUpdateCallback;
  apiVersion?: string;
}

/** Reads customer metadata and reporting data from Google Ads. */
export class GoogleAdsSource implements AirbyteSource {
  private readonly fetcher: typeof fetch;
  private readonly apiBase: string;
  private readonly authClients = new WeakMap<JsonObject, Promise<OAuth2Client>>();
  private readonly pendingTokenUpdates = new WeakMap<OAuth2Client, Promise<void>>();

  constructor(private readonly options: GoogleAdsSourceOptions = {}) {
    this.fetcher = options.fetcher ?? fetch;
    const version = options.apiVersion ?? 'v26';
    if (!/^v[0-9]+$/u.test(version)) throw new TypeError('Google Ads API version must look like v26');
    this.apiBase = 'https://googleads.googleapis.com/' + version;
  }

  spec(): ConnectorSpecification {
    return structuredClone(googleAdsSpecification);
  }

  async check(configuration: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    try {
      const settings = parseConfiguration(configuration);
      await this.resolveAccounts(configuration, settings, signal);
      return { status: 'SUCCEEDED' };
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      return { status: 'FAILED', message: errorMessage(error) };
    }
  }

  discover(configuration: JsonObject, signal?: AbortSignal): AirbyteCatalog {
    throwIfAborted(signal);
    const definitions = streamDefinitions(parseConfiguration(configuration));
    return { streams: definitions.map(streamFromDefinition) };
  }

  async *read(
    configuration: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    state: AirbyteStateMessage[] = [],
    signal?: AbortSignal,
  ): AsyncGenerator<AirbyteMessage> {
    const settings = parseConfiguration(configuration);
    const definitions = new Map(streamDefinitions(settings).map((definition) => [definition.name, definition]));
    const accounts = await this.resolveAccounts(configuration, settings, signal);

    for (const configured of catalog.streams) {
      throwIfAborted(signal);
      const definition = definitions.get(configured.stream.name);
      if (definition === undefined) {
        throw new ConfigurationError('Google Ads stream ' + configured.stream.name + ' is not available in this configuration');
      }
      if (configured.sync_mode === 'incremental'
        && !definition.hasDateCursor
        && definition.changeStatusResourceType === undefined) {
        throw new ConfigurationError('Google Ads stream ' + definition.name + ' supports full refresh only');
      }

      const namespace = configured.stream.namespace ?? undefined;
      const customerDates = configured.sync_mode === 'incremental'
        ? readCustomerDates(state, definition.name, namespace)
        : {};
      const customerChangeTimestamps = configured.sync_mode === 'incremental'
        && definition.changeStatusResourceType !== undefined
        ? readCustomerChangeTimestamps(state, definition.name, namespace)
        : {};
      const legacyDate = customerDates.__legacy_date;
      if (typeof legacyDate === 'string') {
        delete customerDates.__legacy_date;
        for (const account of accounts) {
          customerDates[account.customerId] ??= legacyDate;
        }
      }

      for (const account of accounts) {
        throwIfAborted(signal);
        if (definition.hasMetrics && account.isManager) continue;

        if (configured.sync_mode === 'incremental' && definition.changeStatusResourceType !== undefined) {
          const savedTimestamp = customerChangeTimestamps[account.customerId];
          if (savedTimestamp === undefined) {
            const initialCursor = changeStatusCursorAt(account);
            const statusField = definition.statusField;
            if (statusField === undefined) throw new SyncError('Google Ads Change Status stream is missing its status field');
            const query = addGaqlPredicate(definition.query, statusField + " != 'REMOVED'");
            for await (const record of this.readQuery(configuration, account, query, signal)) {
              yield recordMessage(definition.name, withCdcDeletedAt(record, null), namespace);
            }
            customerChangeTimestamps[account.customerId] = initialCursor;
          } else {
            const upperBound = changeStatusCursorAt(account);
            const retentionBoundary = subtractGoogleAdsDateTime(
              formatGoogleAdsDateTime(new Date(), account.timeZone),
              CHANGE_STATUS_RETENTION_DAYS * 24 * 60 * 60,
            );
            if (savedTimestamp < retentionBoundary) {
              throw new ConfigurationError(
                'Google Ads Change Status state for ' + definition.name + ' is older than the 90-day retention window; reset the stream to run a new full refresh',
              );
            }
            const retentionFloor = addGoogleAdsDateTimeSeconds(retentionBoundary, 1);
            const overlappedStart = subtractGoogleAdsDateTime(savedTimestamp, CHANGE_STATUS_OVERLAP_SECONDS);
            const start = laterGoogleAdsDateTime(overlappedStart, retentionFloor);
            if (start <= upperBound) {
              const changes: JsonObject[] = [];
              for await (const change of this.readChangeStatuses(configuration, account, definition, start, upperBound, signal)) {
                changes.push(change);
              }
              for await (const record of this.readChangedResources(configuration, account, definition, changes, signal)) {
                yield recordMessage(definition.name, record, namespace);
              }
            }
            customerChangeTimestamps[account.customerId] = laterGoogleAdsDateTime(savedTimestamp, upperBound);
          }
          yield changeStatusStateMessage(definition.name, namespace, { ...customerChangeTimestamps });
          continue;
        }

        if (!definition.hasDateCursor) {
          for await (const record of this.readQuery(configuration, account, definition.query, signal)) {
            yield recordMessage(
              definition.name,
              definition.changeStatusResourceType === undefined ? record : withCdcDeletedAt(record, null),
              namespace,
            );
          }
          continue;
        }

        const endDate = effectiveEndDate(settings, account);
        const retentionStartDate = effectiveRetentionStartDate(account, definition);
        const savedDate = customerDates[account.customerId];
        const savedCursor = typeof savedDate === 'string'
          ? savedDate
          : undefined;
        const cursorStart = savedCursor === undefined
          ? settings.startDate
          : laterDate(settings.startDate, addDays(savedCursor, -(settings.conversionWindowDays - 1)));
        const startDate = laterDate(cursorStart, retentionStartDate);
        if (startDate > endDate) continue;

        const windowSize = definition.isClickView === true ? CLICK_VIEW_WINDOW_DAYS : REPORT_WINDOW_DAYS;
        for (const window of dateWindows(startDate, endDate, windowSize)) {
          throwIfAborted(signal);
          const query = addDateRange(definition.query, window.start, window.end);
          for await (const record of this.readQuery(configuration, account, query, signal)) {
            yield recordMessage(definition.name, record, namespace);
          }
          if (configured.sync_mode === 'incremental') {
            customerDates[account.customerId] = window.end;
            yield streamStateMessage(definition.name, namespace, { ...customerDates });
          }
        }
      }
    }
  }

  private async resolveAccounts(
    configuration: JsonObject,
    settings: GoogleAdsConfiguration,
    signal?: AbortSignal,
  ): Promise<GoogleAdsAccount[]> {
    const rootIds = settings.customerIds.length > 0
      ? settings.customerIds
      : await this.listAccessibleCustomers(configuration, signal);
    if (rootIds.length === 0) throw new ConfigurationError('No Google Ads customer accounts are accessible');

    const accounts = new Map<string, GoogleAdsAccount>();
    const visited = new Set<string>();
    for (const customerId of rootIds) {
      await this.addAccount(configuration, settings, customerId, settings.loginCustomerId, accounts, visited, signal, 0);
    }
    const statusFilter = new Set(settings.customerStatusFilter);
    const filtered = [...accounts.values()].filter((account) => account.status === undefined
      || statusFilter.size === 0
      || statusFilter.has(account.status));
    return filtered.map(({ status: _status, ...account }) => account);
  }

  private async addAccount(
    configuration: JsonObject,
    settings: GoogleAdsConfiguration,
    customerId: string,
    loginCustomerId: string | undefined,
    accounts: Map<string, GoogleAdsAccount>,
    visited: Set<string>,
    signal: AbortSignal | undefined,
    depth: number,
  ): Promise<void> {
    if (visited.has(customerId)) return;
    if (depth > 12) throw new SyncError('Google Ads customer hierarchy exceeded 12 levels');
    visited.add(customerId);

    const response = await this.search(
      configuration,
      customerId,
      'SELECT customer.id, customer.manager, customer.time_zone, customer.status FROM customer LIMIT 1',
      loginCustomerId,
      signal,
    );
    const row = response.results[0];
    const customer = isObject(row) && isObject(row.customer) ? row.customer : undefined;
    if (customer === undefined) {
      throw new ConfigurationError('Google Ads customer ' + customerId + ' could not be read');
    }

    const isManager = customer.manager === true;
    const effectiveLoginCustomerId = loginCustomerId ?? (isManager ? customerId : undefined);
    const status = typeof customer.status === 'string' ? customer.status : undefined;
    accounts.set(customerId, {
      customerId,
      isManager,
      timeZone: typeof customer.timeZone === 'string' ? customer.timeZone : 'UTC',
      ...(effectiveLoginCustomerId === undefined ? {} : { loginCustomerId: effectiveLoginCustomerId }),
      ...(status === undefined ? {} : { status }),
    });

    if (!isManager) return;
    const children = await this.search(
      configuration,
      customerId,
      'SELECT customer_client.client_customer, customer_client.manager, customer_client.status FROM customer_client WHERE customer_client.level = 1',
      effectiveLoginCustomerId,
      signal,
    );
    for (const childRow of children.results) {
      if (!isObject(childRow) || !isObject(childRow.customerClient)) continue;
      const childId = customerIdFromResource(childRow.customerClient.clientCustomer);
      if (childId === undefined) continue;
      const childStatus = childRow.customerClient.status;
      if (settings.customerStatusFilter.length > 0
        && typeof childStatus === 'string'
        && !settings.customerStatusFilter.includes(childStatus)) continue;
      await this.addAccount(
        configuration,
        settings,
        childId,
        effectiveLoginCustomerId,
        accounts,
        visited,
        signal,
        depth + 1,
      );
    }
  }

  private async listAccessibleCustomers(
    configuration: JsonObject,
    signal?: AbortSignal,
  ): Promise<string[]> {
    const response = await this.requestJson(
      configuration,
      this.apiBase + '/customers:listAccessibleCustomers',
      'GET',
      undefined,
      undefined,
      signal,
    );
    if (!isObject(response) || !Array.isArray(response.resourceNames)) {
      throw new SyncError('Google Ads returned an invalid accessible customers response');
    }
    const ids = response.resourceNames
      .map(customerIdFromResource)
      .filter((customerId): customerId is string => customerId !== undefined);
    return [...new Set(ids)];
  }

  private async *readQuery(
    configuration: JsonObject,
    account: GoogleAdsAccount,
    query: string,
    signal?: AbortSignal,
  ): AsyncGenerator<JsonObject> {
    let pageToken: string | undefined;
    const seenPageTokens = new Set<string>();
    do {
      throwIfAborted(signal);
      const body: JsonObject = { query };
      if (pageToken !== undefined) body.pageToken = pageToken;
      const response = await this.requestJson(
        configuration,
        this.apiBase + '/customers/' + account.customerId + '/googleAds:search',
        'POST',
        body,
        account.loginCustomerId,
        signal,
      );
      if (!isObject(response) || !Array.isArray(response.results)) {
        throw new SyncError('Google Ads returned an invalid search response for customer ' + account.customerId);
      }
      for (const row of response.results) {
        if (!isObject(row)) continue;
        yield { ...row, customer_id: account.customerId };
      }
      const nextPageToken = typeof response.nextPageToken === 'string' && response.nextPageToken.length > 0
        ? response.nextPageToken
        : undefined;
      if (nextPageToken !== undefined) {
        if (seenPageTokens.has(nextPageToken)) {
          throw new SyncError(`Google Ads returned a repeated search page token for customer ${account.customerId}`);
        }
        seenPageTokens.add(nextPageToken);
      }
      pageToken = nextPageToken;
    } while (pageToken !== undefined);
  }

  private async *readChangeStatuses(
    configuration: JsonObject,
    account: GoogleAdsAccount,
    definition: GoogleAdsStreamDefinition,
    start: string,
    end: string,
    signal?: AbortSignal,
  ): AsyncGenerator<JsonObject> {
    const query = [
      'SELECT change_status.resource_type, change_status.resource_status, change_status.last_change_date_time,',
      'change_status.campaign, change_status.ad_group, change_status.ad_group_criterion, change_status.campaign_criterion',
      'FROM change_status',
      "WHERE change_status.resource_type = '" + definition.changeStatusResourceType + "'",
      "AND change_status.last_change_date_time >= '" + start + "'",
      "AND change_status.last_change_date_time <= '" + end + "'",
      'ORDER BY change_status.last_change_date_time',
      'LIMIT ' + CHANGE_STATUS_LIMIT,
    ].join(' ');
    const changes: JsonObject[] = [];
    for await (const change of this.readQuery(configuration, account, query, signal)) changes.push(change);

    if (changes.length < CHANGE_STATUS_LIMIT) {
      yield* changes;
      return;
    }

    const split = splitGoogleAdsDateTimeWindow(start, end);
    if (split === undefined) {
      throw new SyncError(
        'Google Ads returned 10,000 or more Change Status rows within one second for customer ' + account.customerId,
      );
    }
    yield* this.readChangeStatuses(configuration, account, definition, start, split.leftEnd, signal);
    yield* this.readChangeStatuses(configuration, account, definition, split.rightStart, end, signal);
  }

  private async *readChangedResources(
    configuration: JsonObject,
    account: GoogleAdsAccount,
    definition: GoogleAdsStreamDefinition,
    changes: JsonObject[],
    signal?: AbortSignal,
  ): AsyncGenerator<JsonObject> {
    const changesByResourceName = new Map<string, JsonObject>();
    for (const change of changes) {
      const changeStatus = isObject(change.changeStatus) ? change.changeStatus : undefined;
      const resourceName = changeStatus?.[definition.changeStatusResourceField!];
      const changedAt = optionalString(changeStatus?.lastChangeDateTime);
      if (typeof resourceName !== 'string'
        || changedAt === undefined
        || !isGoogleAdsCriterionResourceName(resourceName, account.customerId, definition.changeStatusResourceType!)) continue;
      const current = changesByResourceName.get(resourceName);
      const currentChangeStatus = isObject(current?.changeStatus) ? current.changeStatus : undefined;
      if (current === undefined || changedAt > (optionalString(currentChangeStatus?.lastChangeDateTime) ?? '')) {
        changesByResourceName.set(resourceName, change);
      }
    }

    const resourceNames = [...changesByResourceName.keys()];
    for (let offset = 0; offset < resourceNames.length; offset += CHANGE_STATUS_RESOURCE_BATCH_SIZE) {
      throwIfAborted(signal);
      const batch = resourceNames.slice(offset, offset + CHANGE_STATUS_RESOURCE_BATCH_SIZE);
      const quotedNames = batch.map((name) => "'" + name + "'").join(', ');
      const resourceNameField = definition.resourceNameField;
      if (resourceNameField === undefined) throw new SyncError('Google Ads Change Status stream is missing its resource name field');
      const query = addGaqlPredicate(definition.query, resourceNameField + ' IN (' + quotedNames + ')');
      for await (const record of this.readQuery(configuration, account, query, signal)) {
        const resourceName = stringAtPath(record, resourceNameField);
        if (resourceName === undefined) continue;
        const change = changesByResourceName.get(resourceName);
        if (change === undefined) continue;
        changesByResourceName.delete(resourceName);
        const changeStatus = isObject(change.changeStatus) ? change.changeStatus : undefined;
        const deleted = changeStatus?.resourceStatus === 'REMOVED';
        yield withCdcDeletedAt(record, deleted ? new Date().toISOString() : null);
      }
    }

    const missingRemovals = [...changesByResourceName.entries()].filter(([, change]) => {
      return isObject(change.changeStatus) && change.changeStatus.resourceStatus === 'REMOVED';
    });
    if (missingRemovals.length === 0 || definition.isListingGroupCriterion === true) return;

    const resolvedCampaignIds = definition.changeStatusResourceType === 'AD_GROUP_CRITERION'
      ? await this.resolveAdGroupCampaignIds(configuration, account, missingRemovals.map(([name]) => parseAdGroupCriterionResourceName(name)!.adGroupId), signal)
      : new Map<string, string>();
    for (const [resourceName, change] of missingRemovals) {
      const tombstone = createCriterionTombstone(
        account,
        definition,
        resourceName,
        change,
        resolvedCampaignIds,
      );
      yield tombstone;
    }
  }

  private async resolveAdGroupCampaignIds(
    configuration: JsonObject,
    account: GoogleAdsAccount,
    adGroupIds: string[],
    signal?: AbortSignal,
  ): Promise<Map<string, string>> {
    const campaignIds = new Map<string, string>();
    const uniqueIds = [...new Set(adGroupIds)];
    for (let offset = 0; offset < uniqueIds.length; offset += CHANGE_STATUS_RESOURCE_BATCH_SIZE) {
      const ids = uniqueIds.slice(offset, offset + CHANGE_STATUS_RESOURCE_BATCH_SIZE);
      const query = 'SELECT ad_group.id, campaign.id FROM ad_group WHERE ad_group.id IN (' + ids.join(', ') + ')';
      for await (const record of this.readQuery(configuration, account, query, signal)) {
        const adGroupId = stringAtPath(record, 'ad_group.id');
        const campaignId = stringAtPath(record, 'campaign.id');
        if (adGroupId !== undefined && campaignId !== undefined) campaignIds.set(adGroupId, campaignId);
      }
    }
    return campaignIds;
  }

  private async search(
    configuration: JsonObject,
    customerId: string,
    query: string,
    loginCustomerId: string | undefined,
    signal?: AbortSignal,
  ): Promise<{ results: unknown[] }> {
    const response = await this.requestJson(
      configuration,
      this.apiBase + '/customers/' + customerId + '/googleAds:search',
      'POST',
      { query },
      loginCustomerId,
      signal,
    );
    if (!isObject(response) || !Array.isArray(response.results)) {
      throw new SyncError('Google Ads returned an invalid search response for customer ' + customerId);
    }
    return { results: response.results };
  }

  private async requestJson(
    configuration: JsonObject,
    url: string,
    method: 'GET' | 'POST',
    body: JsonObject | undefined,
    loginCustomerId: string | undefined,
    signal?: AbortSignal,
  ): Promise<unknown> {
    for (let attempt = 0; attempt <= MAX_RETRIES; attempt += 1) {
      throwIfAborted(signal);
      let response: Response;
      try {
        const headers = await this.requestHeaders(configuration, url);
        if (loginCustomerId !== undefined) headers.set('login-customer-id', loginCustomerId);
        headers.set('accept', 'application/json');
        if (body !== undefined) headers.set('content-type', 'application/json');
        const timeout = AbortSignal.timeout(60_000);
        const requestSignal = signal === undefined ? timeout : AbortSignal.any([signal, timeout]);
        response = await this.fetcher(url, {
          method,
          headers,
          ...(body === undefined ? {} : { body: JSON.stringify(body) }),
          redirect: 'error',
          signal: requestSignal,
        });
      } catch (error) {
        if (signal?.aborted) throw abortReason(signal);
        if (attempt === MAX_RETRIES) throw new SyncError('Google Ads request failed', { cause: error });
        await delay(retryDelay(attempt), signal);
        continue;
      }

      if (response.ok) response = limitHttpResponseBody(response, DEFAULT_HTTP_RESPONSE_SIZE_BYTES);
      let text: string;
      try {
        text = response.ok
          ? await readJsonText(response, 'Google Ads')
          : await readErrorResponseBody(response);
      } catch (error) {
        if (error instanceof SyncError) throw error;
        if (signal?.aborted) throw abortReason(signal);
        if (attempt === MAX_RETRIES) throw new SyncError('Google Ads response could not be read', { cause: error });
        await delay(retryDelay(attempt, response.headers.get('retry-after')), signal);
        continue;
      }
      if (response.ok) return text.length === 0 ? {} : parseJsonResponse(text, 'Google Ads');
      let value: unknown;
      try {
        value = text.length === 0 ? {} : JSON.parse(text) as unknown;
      } catch (error) {
        value = {};
      }

      const message = apiErrorMessage(value) || text || response.statusText;
      if (isRetryableStatus(response.status) && attempt < MAX_RETRIES) {
        await delay(retryDelay(attempt, response.headers.get('retry-after')), signal);
        continue;
      }
      throw new SyncError('Google Ads API returned HTTP ' + response.status + ': ' + message);
    }
    throw new SyncError('Google Ads request retries were exhausted');
  }

  private async requestHeaders(configuration: JsonObject, url: string): Promise<Headers> {
    const credentials = configuration.credentials as JsonObject;
    const authType = optionalString(credentials.auth_type) ?? 'Client';
    if (authType === 'AccessToken') {
      return new Headers({ authorization: 'Bearer ' + requiredString(credentials, 'access_token', 'credentials') });
    }
    const client = await this.authClient(configuration);
    const headers = new Headers(await client.getRequestHeaders(url));
    await this.pendingTokenUpdates.get(client);
    return headers;
  }

  private authClient(configuration: JsonObject): Promise<OAuth2Client> {
    let pending = this.authClients.get(configuration);
    if (pending !== undefined) return pending;
    pending = this.createAuthClient(configuration);
    this.authClients.set(configuration, pending);
    return pending;
  }

  private async createAuthClient(configuration: JsonObject): Promise<OAuth2Client> {
    const credentials = configuration.credentials as JsonObject;
    const client = new OAuth2Client(
      requiredString(credentials, 'client_id', 'credentials'),
      requiredString(credentials, 'client_secret', 'credentials'),
    );
    client.setCredentials({ refresh_token: requiredString(credentials, 'refresh_token', 'credentials') });
    if (this.options.onOAuthTokenUpdated !== undefined) {
      client.on('tokens', (tokens) => {
        if (typeof tokens.access_token !== 'string') return;
        const update = this.options.onOAuthTokenUpdated!({
          accessToken: tokens.access_token,
          ...(typeof tokens.refresh_token !== 'string' ? {} : { refreshToken: tokens.refresh_token }),
          ...(typeof tokens.expiry_date !== 'number' ? {} : { expiresAt: tokens.expiry_date }),
        });
        this.pendingTokenUpdates.set(client, Promise.resolve(update));
      });
    }
    return client;
  }
}

function streamDefinitions(configuration: GoogleAdsConfiguration): GoogleAdsStreamDefinition[] {
  const definitions = DEFAULT_STREAMS.map((definition) => ({
    ...definition,
    ...(definition.primaryKey === undefined ? {} : { primaryKey: scopePrimaryKey(definition.primaryKey) }),
  }));
  const names = new Set(definitions.map((definition) => definition.name));
  for (const custom of configuration.customQueries) {
    if (names.has(custom.name)) throw new ConfigurationError('Google Ads stream name is already in use: ' + custom.name);
    names.add(custom.name);
    const query = validateCustomQuery(custom.name, custom.query);
    const fields = parseSelectedFields(query);
    definitions.push({
      name: custom.name,
      query,
      ...(custom.primaryKey === undefined ? {} : { primaryKey: scopePrimaryKey(custom.primaryKey) }),
      hasDateCursor: fields.includes('segments.date'),
      isClickView: /\bFROM\s+click_view\b/iu.test(query),
      hasMetrics: /\bmetrics\./iu.test(query),
    });
  }
  return definitions;
}

function scopePrimaryKey(primaryKey: string[][]): string[][] {
  const normalized = primaryKey.map((fieldPath) => fieldPath.map(jsonFieldName));
  if (normalized.some((fieldPath) => fieldPath.length === 1 && fieldPath[0] === 'customer_id')) {
    return normalized;
  }
  return [['customer_id'], ...normalized];
}

function jsonFieldName(field: string): string {
  if (field === 'customer_id') return field;
  return field.replace(/_([a-z0-9])/gu, (_match, letter: string) => letter.toUpperCase());
}

function streamFromDefinition(definition: GoogleAdsStreamDefinition): AirbyteStream {
  const hasChangeStatusCursor = definition.changeStatusResourceType !== undefined;
  const schema = schemaForQuery(definition.query);
  if (hasChangeStatusCursor) {
    (schema.properties as JsonObject)._ab_cdc_deleted_at = {
      type: ['string', 'null'],
      format: 'date-time',
    };
  }
  const stream: AirbyteStream = {
    name: definition.name,
    json_schema: schema,
    supported_sync_modes: definition.hasDateCursor || hasChangeStatusCursor ? ['full_refresh', 'incremental'] : ['full_refresh'],
    ...(definition.hasDateCursor ? {
      source_defined_cursor: true,
      default_cursor_field: ['segments', 'date'],
      is_resumable: true,
    } : hasChangeStatusCursor ? {
      source_defined_cursor: true,
      default_cursor_field: [],
      is_resumable: true,
    } : {}),
  };
  if (definition.primaryKey !== undefined && definition.primaryKey.length > 0) {
    stream.source_defined_primary_key = definition.primaryKey;
  }
  return stream;
}

function withCdcDeletedAt(record: JsonObject, deletedAt: string | null): JsonObject {
  return { ...record, _ab_cdc_deleted_at: deletedAt };
}

function stringAtPath(record: JsonObject, path: string): string | undefined {
  let value: unknown = record;
  for (const part of path.split('.')) {
    const field = jsonFieldName(part);
    if (!isObject(value) || !Object.hasOwn(value, field)) return undefined;
    value = value[field];
  }
  return typeof value === 'string' ? value : undefined;
}

function addGaqlPredicate(query: string, predicate: string): string {
  const clauseIndex = query.search(/\s+(?:ORDER\s+BY|LIMIT|PARAMETERS)\b/iu);
  const head = clauseIndex < 0 ? query : query.slice(0, clauseIndex);
  const tail = clauseIndex < 0 ? '' : query.slice(clauseIndex);
  return head + (/\bWHERE\b/iu.test(head) ? ' AND ' : ' WHERE ') + predicate + tail;
}

function isGoogleAdsCriterionResourceName(
  resourceName: string,
  customerId: string,
  resourceType: 'AD_GROUP_CRITERION' | 'CAMPAIGN_CRITERION',
): boolean {
  const resource = resourceType === 'AD_GROUP_CRITERION' ? 'adGroupCriteria' : 'campaignCriteria';
  return new RegExp('^customers/' + customerId + '/' + resource + '/[0-9]+~[0-9]+$').test(resourceName);
}

function parseAdGroupCriterionResourceName(resourceName: string): { adGroupId: string; criterionId: string } | undefined {
  const match = resourceName.match(/^customers\/[0-9]{10}\/adGroupCriteria\/([0-9]+)~([0-9]+)$/u);
  if (match === null) return undefined;
  return { adGroupId: match[1]!, criterionId: match[2]! };
}

function parseCampaignCriterionResourceName(resourceName: string): { campaignId: string; criterionId: string } | undefined {
  const match = resourceName.match(/^customers\/[0-9]{10}\/campaignCriteria\/([0-9]+)~([0-9]+)$/u);
  if (match === null) return undefined;
  return { campaignId: match[1]!, criterionId: match[2]! };
}

function campaignIdFromResource(value: unknown): string | undefined {
  if (typeof value !== 'string') return undefined;
  return value.match(/^customers\/[0-9]{10}\/campaigns\/([0-9]+)$/u)?.[1];
}

function createCriterionTombstone(
  account: GoogleAdsAccount,
  definition: GoogleAdsStreamDefinition,
  resourceName: string,
  change: JsonObject,
  adGroupCampaignIds: Map<string, string>,
): JsonObject {
  const changeStatus = isObject(change.changeStatus) ? change.changeStatus : {};
  if (definition.changeStatusResourceType === 'CAMPAIGN_CRITERION') {
    const parsed = parseCampaignCriterionResourceName(resourceName);
    if (parsed === undefined) throw new SyncError('Google Ads returned an invalid campaign criterion resource name');
    return withCdcDeletedAt({
      customer_id: account.customerId,
      campaign: { id: parsed.campaignId },
      campaignCriterion: {
        criterionId: parsed.criterionId,
        resourceName,
        status: 'REMOVED',
      },
    }, new Date().toISOString());
  }

  const parsed = parseAdGroupCriterionResourceName(resourceName);
  if (parsed === undefined) throw new SyncError('Google Ads returned an invalid ad group criterion resource name');
  const campaignId = campaignIdFromResource(changeStatus.campaign)
    ?? adGroupCampaignIds.get(parsed.adGroupId);
  if (campaignId === undefined) {
    throw new SyncError('Google Ads could not resolve the campaign for removed criterion ' + resourceName);
  }
  return withCdcDeletedAt({
    customer_id: account.customerId,
    campaign: { id: campaignId },
    adGroup: { id: parsed.adGroupId },
    adGroupCriterion: {
      criterionId: parsed.criterionId,
      resourceName,
      status: 'REMOVED',
    },
  }, new Date().toISOString());
}

function schemaForQuery(query: string): AirbyteJsonSchema {
  const schema: AirbyteJsonSchema = {
    type: 'object',
    properties: {
      customer_id: { type: 'string' },
    },
    additionalProperties: true,
  };
  for (const field of parseSelectedFields(query)) {
    addSchemaField(schema, field.split('.').map(jsonFieldName));
  }
  return schema;
}

function addSchemaField(schema: AirbyteJsonSchema, path: string[]): void {
  if (path.length === 0) return;
  if (!isObject(schema.properties)) schema.properties = {};
  const properties = schema.properties as JsonObject;
  const key = path[0]!;
  if (path.length === 1) {
    setJsonProperty(properties, key, key === 'date' && path[0] === 'date'
      ? { type: ['string', 'null'], format: 'date' }
      : {
        type: ['string', 'number', 'boolean', 'object', 'array', 'null'],
        additionalProperties: true,
        items: { type: ['string', 'number', 'boolean', 'object', 'array', 'null'] },
      });
    return;
  }
  let child = Object.hasOwn(properties, key) ? properties[key] : undefined;
  if (!isObject(child)) {
    child = { type: 'object', properties: {}, additionalProperties: true };
    setJsonProperty(properties, key, child);
  }
  addSchemaField(child as AirbyteJsonSchema, path.slice(1));
}

function validateCustomQuery(name: string, query: string): string {
  const normalized = query.trim().replace(/;\s*$/u, '');
  if (!/^[A-Za-z_][A-Za-z0-9_]*$/u.test(name)) {
    throw new ConfigurationError('Google Ads custom query names must contain only letters, numbers, and underscores');
  }
  if (normalized.length === 0 || !/^SELECT\b/iu.test(normalized)) {
    throw new ConfigurationError('Google Ads custom query ' + name + ' must start with SELECT');
  }
  if (/\{\{|\{[%#]/u.test(normalized) || normalized.includes(';')) {
    throw new ConfigurationError('Google Ads custom query ' + name + ' must be plain GAQL without templates or extra statements');
  }
  const match = normalized.match(/^SELECT\s+([\s\S]+?)\s+FROM\s+[A-Za-z_][A-Za-z0-9_]*/iu);
  if (match === null) {
    throw new ConfigurationError('Google Ads custom query ' + name + ' must include a GAQL FROM resource');
  }
  const fields = match[1]!.split(',').map((field) => field.trim());
  if (fields.some((field) => !/^[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)*$/u.test(field))) {
    throw new ConfigurationError('Google Ads custom query ' + name + ' must select GAQL fields by name');
  }
  return normalized;
}

function parseSelectedFields(query: string): string[] {
  const match = query.match(/^SELECT\s+([\s\S]+?)\s+FROM\s+/iu);
  if (match === null) return [];
  return match[1]!.split(',').map((field) => field.trim()).filter((field) => field.length > 0);
}

function addDateRange(query: string, startDate: string, endDate: string): string {
  const clauseIndex = query.search(/\s+(?:ORDER\s+BY|LIMIT|PARAMETERS)\b/iu);
  const head = clauseIndex < 0 ? query : query.slice(0, clauseIndex);
  const tail = clauseIndex < 0 ? '' : query.slice(clauseIndex);
  const datePredicate = "segments.date BETWEEN '" + startDate + "' AND '" + endDate + "'";
  const whereMatch = /\bWHERE\b/iu.exec(head);
  const filtered = whereMatch === null
    ? head + ' WHERE ' + datePredicate
    : head + ' AND ' + datePredicate;
  return filtered + tail;
}

function parseConfiguration(configuration: JsonObject): GoogleAdsConfiguration {
  if (!isObject(configuration.credentials)) {
    throw new ConfigurationError('credentials must be a JSON object');
  }
  const credentials = configuration.credentials as JsonObject;
  const authType = optionalString(credentials.auth_type)
    ?? (typeof credentials.access_token === 'string' ? 'AccessToken' : 'Client');
  if (authType === 'Client') {
    requiredString(credentials, 'client_id', 'credentials');
    requiredString(credentials, 'client_secret', 'credentials');
    requiredString(credentials, 'refresh_token', 'credentials');
  } else if (authType === 'AccessToken') {
    requiredString(credentials, 'access_token', 'credentials');
  } else {
    throw new ConfigurationError('credentials.auth_type must be Client or AccessToken');
  }

  const ids = [
    ...splitCustomerIds(configuration.customer_id),
    ...stringArray(configuration.customer_ids, 'customer_ids'),
  ];
  const customerIds = [...new Set(ids.map(normalizeCustomerId))];
  const loginCustomerId = optionalString(configuration.login_customer_id)?.trim() || undefined;
  const normalizedLoginCustomerId = loginCustomerId === undefined ? undefined : normalizeCustomerId(loginCustomerId);
  const startDateValue = optionalString(configuration.start_date)?.trim() || undefined;
  const endDateValue = optionalString(configuration.end_date);
  const startDate = startDateValue === undefined ? addMonths(utcToday(), -24) : validateDate(startDateValue, 'start_date');
  const endDate = endDateValue === undefined || endDateValue.length === 0
    ? undefined
    : validateDate(endDateValue, 'end_date');
  const conversionWindowDays = optionalInteger(configuration.conversion_window_days, 1, 90)
    ?? 14;
  const customerStatusFilter = stringArray(configuration.customer_status_filter, 'customer_status_filter');
  const customQueries = parseCustomQueries(configuration);
  return {
    credentials,
    customerIds,
    ...(normalizedLoginCustomerId === undefined ? {} : { loginCustomerId: normalizedLoginCustomerId }),
    startDate,
    ...(endDate === undefined ? {} : { endDate }),
    customerStatusFilter,
    conversionWindowDays,
    customQueries,
  };
}

function parseCustomQueries(configuration: JsonObject): GoogleAdsCustomQuery[] {
  let raw: unknown = configuration.custom_queries_array;
  if (raw === undefined && typeof configuration.custom_queries === 'string') {
    try {
      raw = JSON.parse(configuration.custom_queries) as unknown;
    } catch (error) {
      throw new ConfigurationError('custom_queries must contain a valid JSON array', { cause: error });
    }
  } else if (raw === undefined) {
    raw = configuration.custom_queries;
  }
  if (raw === undefined || raw === null) return [];
  if (!Array.isArray(raw)) throw new ConfigurationError('custom_queries_array must be an array');
  return raw.map((entry, index) => {
    if (!isObject(entry)) throw new ConfigurationError('custom_queries_array[' + index + '] must be an object');
    const name = optionalString(entry.name);
    const query = optionalString(entry.query) ?? optionalString(entry.custom_query);
    if (name === undefined) throw new ConfigurationError('custom_queries_array[' + index + '].name is required');
    if (query === undefined) throw new ConfigurationError('custom_queries_array[' + index + '].query is required');
    const primaryKey = parsePrimaryKey(entry.primary_key, index);
    return { name, query, ...(primaryKey === undefined ? {} : { primaryKey }) };
  });
}

function parsePrimaryKey(value: unknown, index: number): string[][] | undefined {
  if (value === undefined) return undefined;
  if (!Array.isArray(value) || value.some((fieldPath) => !Array.isArray(fieldPath)
    || fieldPath.length === 0
    || fieldPath.some((field) => typeof field !== 'string' || field.length === 0))) {
    throw new ConfigurationError('custom_queries_array[' + index + '].primary_key must be an array of field paths');
  }
  return value as string[][];
}

function splitCustomerIds(value: unknown): string[] {
  if (value === undefined || value === null || value === '') return [];
  if (typeof value !== 'string') throw new ConfigurationError('customer_id must be a comma-separated string');
  return value.split(',').map((entry) => entry.trim()).filter((entry) => entry.length > 0);
}

function normalizeCustomerId(value: string): string {
  const normalized = value.replace(/-/gu, '').trim();
  if (!/^[0-9]{10}$/u.test(normalized)) {
    throw new ConfigurationError('Google Ads customer IDs must contain 10 digits');
  }
  return normalized;
}

function customerIdFromResource(value: unknown): string | undefined {
  if (typeof value !== 'string') return undefined;
  const match = value.match(/(?:^|\/)customers\/([0-9]{10})$/u);
  return match?.[1];
}

function readCustomerDates(
  states: AirbyteStateMessage[],
  name: string,
  namespace: string | undefined,
): Record<string, string> {
  let result: Record<string, string> = {};
  const readStream = (stream: AirbyteStateMessage['stream']): void => {
    if (stream === null || stream === undefined
      || stream.stream_descriptor.name !== name
      || (stream.stream_descriptor.namespace ?? undefined) !== namespace
      || !isObject(stream.stream_state)) return;
    const raw = stream.stream_state.customer_dates;
    if (isObject(raw)) {
      const dates = isObject(raw.customer_dates) ? raw.customer_dates : raw;
      result = Object.fromEntries(Object.entries(dates).filter((entry): entry is [string, string] => typeof entry[1] === 'string'));
    } else if (typeof stream.stream_state.date === 'string') {
      result = { ...result, __legacy_date: stream.stream_state.date };
    }
  };

  for (const message of states) {
    if (message.type === 'STREAM') readStream(message.stream);
    if (message.type === 'GLOBAL' && message.global !== null && message.global !== undefined) {
      for (const stream of message.global.stream_states) readStream(stream);
    }
    if (message.type === 'LEGACY' && isObject(message.data)) {
      if (isObject(message.data.customer_dates)) {
        result = Object.fromEntries(Object.entries(message.data.customer_dates)
          .filter((entry): entry is [string, string] => typeof entry[1] === 'string'));
      } else if (typeof message.data.date === 'string') {
        result = { ...result, __legacy_date: message.data.date };
      }
    }
  }
  if (result.__legacy_date !== undefined) {
    const legacy = result.__legacy_date;
    delete result.__legacy_date;
    Object.defineProperty(result, '__legacy_date', { value: legacy, enumerable: false });
  }
  return result;
}

function readCustomerChangeTimestamps(
  states: AirbyteStateMessage[],
  name: string,
  namespace: string | undefined,
): Record<string, string> {
  let result: Record<string, string> = {};
  const readStream = (stream: AirbyteStateMessage['stream']): void => {
    if (stream === null || stream === undefined
      || stream.stream_descriptor.name !== name
      || (stream.stream_descriptor.namespace ?? undefined) !== namespace
      || !isObject(stream.stream_state)) return;
    const raw = stream.stream_state.customer_change_timestamps;
    if (isObject(raw)) {
      result = Object.fromEntries(Object.entries(raw)
        .filter((entry): entry is [string, string] => typeof entry[1] === 'string'));
    }
  };

  for (const message of states) {
    if (message.type === 'STREAM') readStream(message.stream);
    if (message.type === 'GLOBAL' && message.global !== null && message.global !== undefined) {
      for (const stream of message.global.stream_states) readStream(stream);
    }
    if (message.type === 'LEGACY' && isObject(message.data) && isObject(message.data.customer_change_timestamps)) {
      result = Object.fromEntries(Object.entries(message.data.customer_change_timestamps)
        .filter((entry): entry is [string, string] => typeof entry[1] === 'string'));
    }
  }
  return result;
}

function recordMessage(stream: string, data: JsonObject, namespace: string | undefined): AirbyteMessage {
  return {
    type: 'RECORD',
    record: {
      stream,
      data,
      emitted_at: Date.now(),
      ...(namespace === undefined ? {} : { namespace }),
    },
  };
}

function streamStateMessage(name: string, namespace: string | undefined, customerDates: JsonObject): AirbyteMessage {
  return {
    type: 'STATE',
    state: {
      type: 'STREAM',
      stream: {
        stream_descriptor: { name, ...(namespace === undefined ? {} : { namespace }) },
        stream_state: { customer_dates: customerDates },
      },
    },
  };
}

function changeStatusStateMessage(name: string, namespace: string | undefined, customerTimestamps: JsonObject): AirbyteMessage {
  return {
    type: 'STATE',
    state: {
      type: 'STREAM',
      stream: {
        stream_descriptor: { name, ...(namespace === undefined ? {} : { namespace }) },
        stream_state: { customer_change_timestamps: customerTimestamps },
      },
    },
  };
}

function changeStatusCursorAt(account: GoogleAdsAccount): string {
  return formatGoogleAdsDateTime(
    new Date(Date.now() - CHANGE_STATUS_QUERY_DELAY_SECONDS * 1_000),
    account.timeZone,
  );
}

function formatGoogleAdsDateTime(value: Date, timeZone: string): string {
  const parts = new Intl.DateTimeFormat('en-CA', {
    timeZone,
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hourCycle: 'h23',
  }).formatToParts(value);
  const fields = Object.fromEntries(parts.map(({ type, value: part }) => [type, part]));
  return fields.year + '-' + fields.month + '-' + fields.day + ' '
    + fields.hour + ':' + fields.minute + ':' + fields.second;
}

function parseGoogleAdsDateTime(value: string): number {
  const match = value.match(/^([0-9]{4})-([0-9]{2})-([0-9]{2}) ([0-9]{2}):([0-9]{2}):([0-9]{2})$/u);
  if (match === null) throw new ConfigurationError('Google Ads Change Status state contains an invalid timestamp');
  return Date.UTC(Number(match[1]), Number(match[2]) - 1, Number(match[3]), Number(match[4]), Number(match[5]), Number(match[6]));
}

function googleAdsDateTimeFromEpoch(value: number): string {
  const iso = new Date(value).toISOString();
  return iso.slice(0, 10) + ' ' + iso.slice(11, 19);
}

function subtractGoogleAdsDateTime(value: string, seconds: number): string {
  return googleAdsDateTimeFromEpoch(parseGoogleAdsDateTime(value) - seconds * 1_000);
}

function addGoogleAdsDateTimeSeconds(value: string, seconds: number): string {
  return googleAdsDateTimeFromEpoch(parseGoogleAdsDateTime(value) + seconds * 1_000);
}

function laterGoogleAdsDateTime(left: string, right: string): string {
  return left > right ? left : right;
}

function splitGoogleAdsDateTimeWindow(start: string, end: string): { leftEnd: string; rightStart: string } | undefined {
  const startMilliseconds = parseGoogleAdsDateTime(start);
  const endMilliseconds = parseGoogleAdsDateTime(end);
  if (endMilliseconds - startMilliseconds < 1_000) return undefined;
  const midpoint = Math.floor((startMilliseconds + endMilliseconds) / 2_000) * 1_000;
  const rightStart = midpoint + 1_000;
  if (midpoint < startMilliseconds || rightStart > endMilliseconds) return undefined;
  return {
    leftEnd: googleAdsDateTimeFromEpoch(midpoint),
    rightStart: googleAdsDateTimeFromEpoch(rightStart),
  };
}

function effectiveEndDate(configuration: GoogleAdsConfiguration, account: GoogleAdsAccount): string {
  const yesterday = addDays(todayInTimeZone(account.timeZone), -1);
  return configuration.endDate === undefined ? yesterday : earlierDate(configuration.endDate, yesterday);
}

function effectiveRetentionStartDate(account: GoogleAdsAccount, definition: GoogleAdsStreamDefinition): string {
  const today = todayInTimeZone(account.timeZone);
  return definition.isClickView === true
    ? addDays(today, -CLICK_VIEW_RETENTION_DAYS)
    : addMonths(today, -REPORT_RETENTION_MONTHS);
}

function dateWindows(start: string, end: string, size: number): DateWindow[] {
  const windows: DateWindow[] = [];
  for (let current = start; current <= end;) {
    const windowEnd = earlierDate(addDays(current, size - 1), end);
    windows.push({ start: current, end: windowEnd });
    current = addDays(windowEnd, 1);
  }
  return windows;
}

function validateDate(value: string, field: string): string {
  if (!/^[0-9]{4}-[0-9]{2}-[0-9]{2}$/u.test(value)) {
    throw new ConfigurationError(field + ' must be a date in YYYY-MM-DD format');
  }
  const date = new Date(value + 'T00:00:00.000Z');
  if (!Number.isFinite(date.getTime()) || date.toISOString().slice(0, 10) !== value) {
    throw new ConfigurationError(field + ' must be a valid calendar date');
  }
  return value;
}

function utcToday(): string {
  return new Date().toISOString().slice(0, 10);
}

function todayInTimeZone(timeZone: string): string {
  try {
    const parts = new Intl.DateTimeFormat('en-CA', {
      timeZone,
      year: 'numeric',
      month: '2-digit',
      day: '2-digit',
    }).formatToParts(new Date());
    const values = Object.fromEntries(parts.map(({ type, value }) => [type, value]));
    return values.year + '-' + values.month + '-' + values.day;
  } catch {
    return utcToday();
  }
}

function addDays(value: string, amount: number): string {
  const date = new Date(value + 'T00:00:00.000Z');
  date.setUTCDate(date.getUTCDate() + amount);
  return date.toISOString().slice(0, 10);
}

function addMonths(value: string, amount: number): string {
  const [year, month, day] = value.split('-').map(Number);
  const targetMonthIndex = year! * 12 + month! - 1 + amount;
  const targetYear = Math.floor(targetMonthIndex / 12);
  const targetMonth = targetMonthIndex - targetYear * 12;
  const lastDay = new Date(Date.UTC(targetYear, targetMonth + 1, 0)).getUTCDate();
  return new Date(Date.UTC(targetYear, targetMonth, Math.min(day!, lastDay))).toISOString().slice(0, 10);
}

function laterDate(left: string, right: string): string {
  return left > right ? left : right;
}

function earlierDate(left: string, right: string): string {
  return left < right ? left : right;
}

function optionalString(value: unknown): string | undefined {
  return typeof value === 'string' ? value : undefined;
}

function requiredString(object: JsonObject, key: string, path: string): string {
  const value = object[key];
  if (typeof value !== 'string' || value.length === 0) {
    throw new ConfigurationError(path + '.' + key + ' is required');
  }
  return value;
}

function optionalInteger(value: unknown, minimum: number, maximum: number): number | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== 'number' || !Number.isInteger(value) || value < minimum || value > maximum) {
    throw new ConfigurationError('conversion_window_days must be an integer from ' + minimum + ' to ' + maximum);
  }
  return value;
}

function stringArray(value: unknown, path: string): string[] {
  if (value === undefined || value === null) return [];
  if (!Array.isArray(value) || value.some((entry) => typeof entry !== 'string')) {
    throw new ConfigurationError(path + ' must be an array of strings');
  }
  return [...new Set(value.map((entry) => (entry as string).trim()).filter((entry) => entry.length > 0))];
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function apiErrorMessage(value: unknown): string | undefined {
  if (!isObject(value) || !isObject(value.error)) return undefined;
  const error = value.error;
  if (Array.isArray(error.details)) {
    const messages = error.details.flatMap((detail) => {
      if (!isObject(detail) || !Array.isArray(detail.errors)) return [];
      return detail.errors
        .filter((entry) => isObject(entry) && typeof entry.message === 'string')
        .map((entry) => (entry as { message: string }).message);
    });
    if (messages.length > 0) return messages.join('; ');
  }
  if (typeof error.message === 'string') return error.message;
  if (typeof error.status === 'string') return error.status;
  return undefined;
}

function isRetryableStatus(status: number): boolean {
  return status === 408 || status === 429 || status === 500 || status === 502 || status === 503 || status === 504;
}

function retryDelay(attempt: number, retryAfter?: string | null): number {
  if (retryAfter !== undefined && retryAfter !== null) {
    const seconds = Number(retryAfter);
    if (Number.isFinite(seconds) && seconds >= 0) return Math.min(seconds * 1_000, 60_000);
    const time = Date.parse(retryAfter);
    if (Number.isFinite(time)) return Math.min(Math.max(0, time - Date.now()), 60_000);
  }
  return Math.min(500 * (2 ** attempt), 30_000);
}

function delay(milliseconds: number, signal?: AbortSignal): Promise<void> {
  throwIfAborted(signal);
  if (milliseconds <= 0) return Promise.resolve();
  return new Promise((resolve, reject) => {
    const abort = (): void => {
      clearTimeout(timeout);
      signal?.removeEventListener('abort', abort);
      if (signal !== undefined) reject(abortReason(signal));
    };
    const timeout = setTimeout(() => {
      signal?.removeEventListener('abort', abort);
      resolve();
    }, milliseconds);
    signal?.addEventListener('abort', abort, { once: true });
  });
}

function throwIfAborted(signal?: AbortSignal): void {
  if (signal?.aborted) throw abortReason(signal);
}

function abortReason(signal: AbortSignal): Error {
  return signal.reason instanceof Error ? signal.reason : new SyncError('Google Ads request was cancelled');
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
