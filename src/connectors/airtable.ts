import { fileURLToPath } from 'node:url';
import { loadDeclarativeSource } from './declarative.js';
import type { DeclarativeManifestSource, DeclarativeOAuthTokenUpdateCallback } from './declarative.js';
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

export interface AirtableSourceOptions {
  onOAuthTokenUpdated?: DeclarativeOAuthTokenUpdateCallback;
}

export class AirtableSource implements AirbyteSource {
  private manifestSource: Promise<DeclarativeManifestSource> | undefined;

  constructor(private readonly options: AirtableSourceOptions = {}) {}

  async spec(): Promise<ConnectorSpecification> {
    return (await this.getManifestSource()).spec();
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    return (await this.getManifestSource()).check(config, signal);
  }

  async discover(config: JsonObject, signal?: AbortSignal): Promise<AirbyteCatalog> {
    return (await this.getManifestSource()).discover(config, signal);
  }

  async read(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    state?: AirbyteStateMessage[],
    signal?: AbortSignal,
    dataChannel?: AirbyteDataChannelConfig,
    fileTransfer?: AirbyteFileTransferConfig,
  ): Promise<AsyncIterable<AirbyteMessage>> {
    return (await this.getManifestSource()).read(
      config,
      catalog,
      state,
      signal,
      dataChannel,
      fileTransfer,
    );
  }

  private getManifestSource(): Promise<DeclarativeManifestSource> {
    this.manifestSource ??= loadDeclarativeSource(
      fileURLToPath(new URL('./airtable/manifest.yaml', import.meta.url)),
      this.options.onOAuthTokenUpdated === undefined
        ? {}
        : { onOAuthTokenUpdated: this.options.onOAuthTokenUpdated },
    );
    return this.manifestSource;
  }
}
