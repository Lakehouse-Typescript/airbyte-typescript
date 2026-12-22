import { fileURLToPath } from 'node:url';
import { loadDeclarativeSource } from './declarative.js';
import type { DeclarativeManifestSource, DeclarativeOAuthTokenUpdateCallback } from './declarative.js';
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
import { prepareJiraConfiguration } from './jira/components.js';

export interface JiraSourceOptions {
  client?: HttpClient;
  fetcher?: typeof fetch;
  onOAuthTokenUpdated?: DeclarativeOAuthTokenUpdateCallback;
}

export class JiraSource implements AirbyteSource {
  private manifestSource: Promise<DeclarativeManifestSource> | undefined;
  private readonly client: HttpClient;

  constructor(private readonly options: JiraSourceOptions = {}) {
    this.client = options.client ?? new HttpClient(
      options.fetcher === undefined ? {} : { fetcher: options.fetcher },
    );
  }

  async spec(): Promise<ConnectorSpecification> {
    return (await this.getManifestSource()).spec();
  }

  async check(configuration: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    await this.prepareConfiguration(configuration, signal);
    return (await this.getManifestSource()).check(configuration, signal);
  }

  async discover(configuration: JsonObject, signal?: AbortSignal): Promise<AirbyteCatalog> {
    await this.prepareConfiguration(configuration, signal);
    return (await this.getManifestSource()).discover(configuration, signal);
  }

  async read(
    configuration: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    state?: AirbyteStateMessage[],
    signal?: AbortSignal,
    dataChannel?: AirbyteDataChannelConfig,
    fileTransfer?: AirbyteFileTransferConfig,
  ): Promise<AsyncIterable<AirbyteMessage>> {
    await this.prepareConfiguration(configuration, signal);
    return (await this.getManifestSource()).read(
      configuration,
      catalog,
      state,
      signal,
      dataChannel,
      fileTransfer,
    );
  }

  private async prepareConfiguration(configuration: JsonObject, signal?: AbortSignal): Promise<void> {
    await prepareJiraConfiguration(
      configuration,
      this.client,
      this.options.onOAuthTokenUpdated,
      signal,
    );
  }

  private getManifestSource(): Promise<DeclarativeManifestSource> {
    this.manifestSource ??= loadDeclarativeSource(
      fileURLToPath(new URL('./jira/manifest.yaml', import.meta.url)),
      {
        client: this.client,
        ...(this.options.onOAuthTokenUpdated === undefined
          ? {}
          : { onOAuthTokenUpdated: this.options.onOAuthTokenUpdated }),
      },
    );
    return this.manifestSource;
  }
}
