import { fileURLToPath } from 'node:url';
import { HttpClient } from './http.js';
import { loadDeclarativeSource } from './declarative.js';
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

export interface AirbyteMetadataSourceOptions {
  fetcher?: typeof fetch;
}

export class AirbyteMetadataSource implements AirbyteSource {
  private readonly source: ReturnType<typeof loadDeclarativeSource>;

  constructor(readonly options: AirbyteMetadataSourceOptions = {}) {
    this.source = loadDeclarativeSource(
      fileURLToPath(new URL('./airbyte/manifest.yaml', import.meta.url)),
      {
        client: new HttpClient({
          ...(options.fetcher === undefined ? {} : { fetcher: options.fetcher }),
        }),
      },
    );
  }

  async spec(): Promise<ConnectorSpecification> {
    return (await this.source).spec();
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    return (await this.source).check(config, signal);
  }

  async discover(config: JsonObject, signal?: AbortSignal): Promise<AirbyteCatalog> {
    return (await this.source).discover(config, signal);
  }

  async *read(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    state?: AirbyteStateMessage[],
    signal?: AbortSignal,
    dataChannel?: AirbyteDataChannelConfig,
    fileTransfer?: AirbyteFileTransferConfig,
  ): AsyncGenerator<AirbyteMessage> {
    const messages = await (await this.source).read(
      config,
      catalog,
      state,
      signal,
      dataChannel,
      fileTransfer,
    );
    for await (const message of messages) yield message;
  }
}
