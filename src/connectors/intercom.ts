import { fileURLToPath } from 'node:url';
import { loadDeclarativeSource } from './declarative.js';
import type { DeclarativeManifestSource } from './declarative.js';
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

/** Intercom source backed by the upstream declarative stream definitions. */
export class IntercomSource implements AirbyteSource {
  private manifestSource: Promise<DeclarativeManifestSource> | undefined;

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
      fileURLToPath(new URL('./intercom/manifest.yaml', import.meta.url)),
    );
    return this.manifestSource;
  }
}
