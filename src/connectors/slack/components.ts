import { ConfigurationError } from '../../core/errors.js';
import type {
  DeclarativeCustomRecordComponentContext,
  DeclarativeCustomRecordComponentInitContext,
  DeclarativeCustomRecordExtractor,
  DeclarativeCustomRecordFilter,
  DeclarativeCustomRequester,
  DeclarativeCustomRequesterContext,
} from '../declarative.js';
import type { HttpApiBudgetController, HttpClient } from '../http.js';
import type { JsonObject } from '../../protocol/types.js';
export { ThreadsStateMigration } from '../declarative-upstream-migrations.js';

const slackApiBase = 'https://slack.com/api/';
const messageRateLimitMs = 60_000;
const recoveryThreshold = 5;
const messageBudgets = new WeakMap<HttpClient, WeakMap<JsonObject, SlackMessagesAndThreadsBudget>>();

export class ChannelMembersExtractor implements DeclarativeCustomRecordExtractor {
  extractRecords(body: unknown): JsonObject[] {
    if (!isJsonObject(body) || !Array.isArray(body.members)) return [];
    return body.members
      .filter((member): member is string => typeof member === 'string')
      .map((member) => ({ member_id: member }));
  }
}

export class ChannelsRetriever implements DeclarativeCustomRecordFilter {
  private readonly client: HttpClient | undefined;
  private readonly partitioned: boolean;

  constructor(context: DeclarativeCustomRecordComponentInitContext) {
    this.client = context.client;
    this.partitioned = context.parameters.partitioned === true;
  }

  async filterRecords(
    records: JsonObject[],
    context: DeclarativeCustomRecordComponentContext,
  ): Promise<JsonObject[]> {
    const configuredChannels = context.configuration.channel_filter;
    const channelNames = Array.isArray(configuredChannels)
      ? new Set(configuredChannels.filter((name): name is string => typeof name === 'string'))
      : new Set<string>();
    const selected = records.filter((record) => (
      (channelNames.size === 0 || (typeof record.name === 'string' && channelNames.has(record.name)))
      && (!this.partitioned || record.is_member === true
        || (context.configuration.join_channels === true && record.is_archived !== true))
    ));

    if (context.configuration.join_channels !== true) return selected;
    if (this.client === undefined) throw new ConfigurationError('Slack channel joining requires an HTTP client');

    const token = slackToken(context.configuration);
    for (const channel of selected) {
      if (channel.is_archived === true || channel.is_member === true || typeof channel.id !== 'string') continue;
      const response = await this.client.send(`${slackApiBase}conversations.join`, {
        method: 'POST',
        headers: {
          authorization: `Bearer ${token}`,
          'content-type': 'application/x-www-form-urlencoded',
        },
        body: new URLSearchParams({ channel: channel.id }),
        ...(context.signal === undefined ? {} : { signal: context.signal }),
      }, { retryable: true });
      const result: unknown = await response.json();
      if (!isJsonObject(result) || result.ok !== false) continue;
      if (result.error === 'missing_scope') {
        const needed = typeof result.needed === 'string' ? result.needed : 'unknown';
        throw new ConfigurationError(`OAuth scope '${needed}' is required to join Slack channels`);
      }
    }
    return selected;
  }
}

export class MessagesAndThreadsHttpRequester implements DeclarativeCustomRequester {
  constructor(context: DeclarativeCustomRecordComponentInitContext) {
    if (context.client !== undefined && usesOAuth(context.configuration)) {
      installMessageBudget(context.client, context.configuration);
    }
  }

  getUrl(context: DeclarativeCustomRequesterContext): string {
    const path = context.streamName === 'threads'
      ? 'conversations.replies'
      : context.streamName === 'channel_messages'
        ? 'conversations.history'
        : undefined;
    if (path === undefined) throw new ConfigurationError(`Slack message requester does not support ${context.streamName}`);
    return `${slackApiBase}${path}`;
  }
}

class SlackMessagesAndThreadsBudget implements HttpApiBudgetController {
  private limited = false;
  private nextAllowedAt = 0;
  private successCount = 0;
  private queue: Promise<void> = Promise.resolve();

  constructor(private readonly oauthOnly: boolean) {}

  async acquireCall(input: string | URL, _init: RequestInit, signal?: AbortSignal): Promise<void> {
    if (!this.oauthOnly || !this.limited || !isMessageRequest(input)) return;

    const previous = this.queue;
    let release!: () => void;
    this.queue = new Promise<void>((resolve) => { release = resolve; });
    await previous;
    try {
      if (!this.limited || !isMessageRequest(input)) return;
      signal?.throwIfAborted();
      const waitMs = Math.max(0, this.nextAllowedAt - Date.now());
      if (waitMs > 0) await waitWithSignal(waitMs, signal);
      this.nextAllowedAt = Date.now() + messageRateLimitMs;
    } finally {
      release();
    }
  }

  async updateFromResponse(input: string | URL, _init: RequestInit, response: Response): Promise<void> {
    if (!this.oauthOnly || !isMessageRequest(input)) return;
    if (response.status === 429) {
      this.limited = true;
      this.successCount = 0;
      this.nextAllowedAt = Math.max(this.nextAllowedAt, Date.now() + messageRateLimitMs);
      return;
    }
    if (!this.limited) return;

    let body: unknown;
    if (response.status >= 200 && response.status < 300) {
      try {
        body = await response.clone().json();
      } catch {
        body = undefined;
      }
    }
    if (response.status >= 200 && response.status < 300 && (!isJsonObject(body) || body.ok !== false)) {
      this.successCount += 1;
      if (this.successCount >= recoveryThreshold) {
        this.limited = false;
        this.nextAllowedAt = 0;
        this.successCount = 0;
      }
    } else {
      this.successCount = 0;
    }
  }
}

function installMessageBudget(client: HttpClient, configuration: JsonObject): void {
  let budgets = messageBudgets.get(client);
  if (budgets === undefined) {
    budgets = new WeakMap<JsonObject, SlackMessagesAndThreadsBudget>();
    messageBudgets.set(client, budgets);
  }
  let budget = budgets.get(configuration);
  if (budget === undefined) {
    budget = new SlackMessagesAndThreadsBudget(true);
    budgets.set(configuration, budget);
  }
  client.setApiBudget(configuration, budget);
}

function isMessageRequest(input: string | URL): boolean {
  try {
    const path = new URL(input).pathname;
    return path.endsWith('/conversations.history') || path.endsWith('/conversations.replies');
  } catch {
    return false;
  }
}

function usesOAuth(configuration: JsonObject): boolean {
  return isJsonObject(configuration.credentials)
    && configuration.credentials.option_title === 'Default OAuth2.0 authorization';
}

function slackToken(configuration: JsonObject): string {
  const credentials = configuration.credentials;
  if (!isJsonObject(credentials)) throw new ConfigurationError('Slack credentials are required to join channels');
  const token = credentials.api_token ?? credentials.access_token;
  if (typeof token !== 'string' || token.length === 0) {
    throw new ConfigurationError('Slack OAuth access_token or bot api_token is required to join channels');
  }
  return token;
}

function isJsonObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function waitWithSignal(ms: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) return Promise.reject(signal.reason ?? new Error('The operation was aborted'));
  return new Promise<void>((resolve, reject) => {
    let timer: ReturnType<typeof setTimeout>;
    const cleanup = (): void => signal?.removeEventListener('abort', abort);
    const abort = (): void => {
      clearTimeout(timer);
      cleanup();
      reject(signal?.reason ?? new Error('The operation was aborted'));
    };
    timer = setTimeout(() => {
      cleanup();
      resolve();
    }, ms);
    signal?.addEventListener('abort', abort, { once: true });
    if (signal?.aborted) abort();
  });
}
