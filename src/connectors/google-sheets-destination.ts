import { snapshotDestinationMessage } from '../protocol/message-snapshot.js';
import { randomInt, randomUUID } from 'node:crypto';
import { GoogleAuth, OAuth2Client } from 'google-auth-library';
import type { AuthClient, JWTInput } from 'google-auth-library';
import { ConfigurationError, SyncError } from '../core/errors.js';
import { reportCleanupWarning } from '../core/cleanup-warning.js';
import { getJsonProperty } from '../core/json-value.js';
import { DeferredCheckpointQueue } from '../core/temporary-checkpoints.js';
import { readErrorResponseBody } from './error-response.js';
import { DEFAULT_HTTP_RESPONSE_SIZE_BYTES, limitHttpResponseBody } from './http.js';
import { readJsonResponse } from './json-response.js';
import { AIRBYTE_PROTOCOL_VERSION } from '../protocol/types.js';
import { projectAirbyteRecordData } from '../protocol/record-schema.js';
import type {
  AirbyteConnectionStatus,
  AirbyteDestination,
  AirbyteMessage,
  AirbyteStateMessage,
  ConfiguredAirbyteCatalog,
  ConfiguredAirbyteStream,
  ConnectorSpecification,
  JsonObject,
} from '../protocol/types.js';

const GOOGLE_SHEETS_API = 'https://sheets.googleapis.com/v4/';
const GOOGLE_SCOPES = [
  'https://www.googleapis.com/auth/spreadsheets',
  'https://www.googleapis.com/auth/drive.file',
];
const DEFAULT_WRITE_BATCH_SIZE = 500;
const MAX_CELL_LENGTH = 50_000;
const TRUNCATION_SUFFIX = '...[TRUNCATED]';
const MAX_COLUMN_COUNT = 18_278;
const MAX_RETRIES = 5;
const MAX_DELETE_REQUESTS = 200;
const MAX_UPDATE_BYTES = 1_000_000;

interface GoogleSheetProperties {
  sheetId?: number;
  title?: string;
  sheetType?: string;
  gridProperties?: {
    columnCount?: number;
    rowCount?: number;
  };
}

interface GoogleDestinationStream {
  configured: ConfiguredAirbyteStream;
  key: string;
  title: string;
  sheetId: number;
  columns: string[];
  primaryKeyColumns: number[];
  existingColumns: number;
  createOnPublish: boolean;
}

interface PendingSheetRow {
  cells: string[];
  present: boolean[];
  key: string | undefined;
}

interface OverwriteStage {
  target: GoogleDestinationStream;
  title: string;
  sheetId: number;
}

interface GoogleBudget {
  nextRequestAt: number;
}

type RequestOptions = {
  method?: 'GET' | 'POST' | 'PUT';
  body?: string;
  query?: Record<string, string | undefined>;
  retryOnUncertainFailure?: boolean;
};

const googleSheetsDestinationSpecification: ConnectorSpecification = {
  protocol_version: AIRBYTE_PROTOCOL_VERSION,
  documentationUrl: 'https://docs.airbyte.com/integrations/destinations/google-sheets',
  supported_destination_sync_modes: ['append', 'overwrite', 'append_dedup'],
  connectionSpecification: {
    type: 'object',
    required: ['credentials', 'spreadsheet_id'],
    additionalProperties: true,
    properties: {
      credentials: {
        type: 'object',
        required: ['auth_type'],
        additionalProperties: true,
        properties: {
          auth_type: {
            type: 'string',
            enum: ['Client', 'Service'],
            description: 'Google OAuth refresh-token or service-account authentication.',
          },
          client_id: { type: 'string', minLength: 1 },
          client_secret: { type: 'string', minLength: 1, airbyte_secret: true },
          refresh_token: { type: 'string', minLength: 1, airbyte_secret: true },
          service_account_info: {
            type: 'string',
            minLength: 1,
            airbyte_secret: true,
            description: 'The complete Google service-account JSON key serialized as a string.',
          },
        },
        allOf: [
          {
            if: { properties: { auth_type: { const: 'Client' } }, required: ['auth_type'] },
            then: { required: ['client_id', 'client_secret', 'refresh_token'] },
          },
          {
            if: { properties: { auth_type: { const: 'Service' } }, required: ['auth_type'] },
            then: { required: ['service_account_info'] },
          },
        ],
      },
      spreadsheet_id: {
        type: 'string',
        minLength: 1,
        description: 'A Google Sheets spreadsheet ID or URL.',
      },
      write_batch_size: {
        type: 'integer',
        minimum: 1,
        default: DEFAULT_WRITE_BATCH_SIZE,
        description: 'Number of records sent to Google Sheets in each write request.',
      },
    },
  },
};

export interface GoogleSheetsDestinationOptions {
  fetcher?: typeof fetch;
}

/** Writes each configured Airbyte stream to a tab in one Google spreadsheet. */
export class GoogleSheetsDestination implements AirbyteDestination {
  private readonly fetcher: typeof fetch;
  private readonly authClients = new WeakMap<JsonObject, Promise<AuthClient>>();
  private readonly budgets = new WeakMap<JsonObject, GoogleBudget>();

  constructor(options: GoogleSheetsDestinationOptions = {}) {
    this.fetcher = options.fetcher ?? fetch;
  }

  spec(): ConnectorSpecification {
    return structuredClone(googleSheetsDestinationSpecification);
  }

  async check(config: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    try {
      const spreadsheetId = parseSpreadsheetId(requiredString(config, 'spreadsheet_id'));
      await this.getSpreadsheet(config, spreadsheetId, signal);
      return { status: 'SUCCEEDED' };
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      return { status: 'FAILED', message: errorMessage(error) };
    }
  }

  async clear(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    _onMessage?: (message: AirbyteMessage) => void | Promise<void>,
    signal?: AbortSignal,
  ): Promise<void> {
    throwIfAborted(signal);
    const spreadsheetId = parseSpreadsheetId(requiredString(config, 'spreadsheet_id'));
    const sheets = await this.getSpreadsheet(config, spreadsheetId, signal);
    const byTitle = new Map(sheets.flatMap((sheet) => (
      sheet.title === undefined || sheet.sheetId === undefined ? [] : [[sheet.title, sheet.sheetId] as const]
    )));
    for (const configured of catalog.streams) {
      throwIfAborted(signal);
      const title = destinationSheetTitle(configured);
      if (!byTitle.has(title)) continue;
      await this.clearValues(config, spreadsheetId, title, signal);
    }
  }

  async *write(
    config: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    messages: AsyncIterable<AirbyteMessage>,
    onMessage?: (message: AirbyteMessage) => void | Promise<void>,
    signal?: AbortSignal,
  ): AsyncGenerator<AirbyteStateMessage> {
    throwIfAborted(signal);
    const spreadsheetId = parseSpreadsheetId(requiredString(config, 'spreadsheet_id'));
    const batchSize = positiveInteger(config.write_batch_size, DEFAULT_WRITE_BATCH_SIZE, 'write_batch_size');
    const targets = await this.prepareStreams(config, spreadsheetId, catalog, signal);
    const stages = await this.planOverwriteStages(config, spreadsheetId, targets, signal);
    const stagesByStream = new Map(stages.map((stage) => [stage.target.key, stage]));
    const streams = targets.map((target) => {
      const stage = stagesByStream.get(target.key);
      return stage === undefined ? target : { ...target, title: stage.title, sheetId: stage.sheetId, existingColumns: 0 };
    });
    const byDescriptor = new Map(streams.map((stream) => [stream.key, stream]));
    const pending = new Map<string, PendingSheetRow[]>();
    const pendingDeletes = new Map<string, Set<string>>();
    const changed = new Set<string>();
    const hasOverwrite = streams.some((stream) => stream.configured.destination_sync_mode === 'overwrite');
    using deferredStates = new DeferredCheckpointQueue<AirbyteStateMessage>();
    let publishedStages = false;

    const flush = async (): Promise<void> => {
      for (const stream of streams) {
        const deletes = pendingDeletes.get(stream.key);
        if (deletes !== undefined && deletes.size > 0) {
          await this.deleteRowsMatching(config, spreadsheetId, stream, (key) => deletes.has(key), signal);
          deletes.clear();
        }
        const rows = pending.get(stream.key);
        if (rows === undefined || rows.length === 0) continue;
        throwIfAborted(signal);
        if (stream.configured.destination_sync_mode === 'append_dedup' && rows.some((row) => row.present.includes(false))) {
          await this.updatePartialRows(config, spreadsheetId, stream, rows, signal);
        } else {
          await this.appendRows(config, spreadsheetId, stream.title, rows.map((row) => row.cells), signal);
        }
        pending.set(stream.key, []);
        changed.add(stream.key);
      }
    };

    const deduplicateChangedStreams = async (): Promise<void> => {
      for (const stream of streams) {
        if (!changed.has(stream.key) || stream.configured.destination_sync_mode !== 'append_dedup') continue;
        throwIfAborted(signal);
        await this.deleteDuplicateRows(config, spreadsheetId, stream, signal);
      }
      changed.clear();
    };

    try {
      if (stages.length > 0) {
        await this.batchUpdate(config, spreadsheetId, { requests: stages.map((stage) => ({
          addSheet: { properties: { sheetId: stage.sheetId, title: stage.title, hidden: true,
            gridProperties: { rowCount: 2, columnCount: stage.target.columns.length } } },
        })) }, signal);
      }
      for (const stream of streams) {
        pending.set(stream.key, []);
        pendingDeletes.set(stream.key, new Set());
        if (stream.existingColumns < stream.columns.length) {
          const start = columnName(stream.existingColumns + 1);
          await this.updateValues(config, spreadsheetId, `${quoteSheetName(stream.title)}!${start}1`,
            [stream.columns.slice(stream.existingColumns)], signal);
        }
      }

      for await (const incoming of messages) {
        const message = snapshotDestinationMessage(incoming);
        throwIfAborted(signal);
        if (message.type === 'RECORD') {
          const key = streamDescriptorKey(message.record.stream, message.record.namespace);
          const stream = byDescriptor.get(key);
          if (stream === undefined) {
            throw new ConfigurationError('Google Sheets destination received an unconfigured stream: ' + message.record.stream);
          }
          const projected = projectAirbyteRecordData(message.record.data, stream.configured.stream.json_schema);
          let rowKey: string | undefined;
          if (stream.configured.destination_sync_mode === 'append_dedup') {
            if (message.record.data._ab_cdc_truncate === true) {
              await flush();
              await this.clearValues(config, spreadsheetId, stream.title, signal, stream.columns.length);
              changed.delete(stream.key);
              continue;
            }
            rowKey = sheetRecordKey(stream, projected);
            const deletes = pendingDeletes.get(stream.key)!;
            if (message.record.data._ab_cdc_deleted_at != null) {
              if (pending.get(stream.key)!.length > 0) await flush();
              deletes.add(rowKey);
              if (deletes.size >= batchSize) await flush();
              continue;
            }
            if (deletes.size > 0) await flush();
          }
          const rows = pending.get(stream.key)!;
          rows.push({
            cells: stream.columns.map((column) => cellValue(getJsonProperty(projected, column))),
            present: rowKey === undefined ? [] : stream.columns.map((column) => Object.hasOwn(projected, column)),
            key: rowKey,
          });
          if (rows.length >= batchSize) await flush();
        } else if (message.type === 'STATE') {
          await flush();
          await deduplicateChangedStreams();
          if (hasOverwrite) deferredStates.push(message.state);
          else yield message.state;
        } else {
          await onMessage?.(message);
        }
      }
      await flush();
      await deduplicateChangedStreams();
      if (stages.length > 0) {
        await this.publishOverwriteStages(config, spreadsheetId, stages, signal);
        publishedStages = true;
      }
      if (hasOverwrite) {
        throwIfAborted(signal);
        for (const state of deferredStates) yield state;
      }
    } catch (error) {
      if (signal?.aborted) throw abortReason(signal);
      if (error instanceof ConfigurationError || error instanceof SyncError) throw error;
      throw new SyncError('Google Sheets destination write could not complete', { cause: error });
    } finally {
      if (stages.length > 0 && !publishedStages) {
        await this.cleanupOverwriteStages(config, spreadsheetId, stages, onMessage);
      }
    }
  }

  private async planOverwriteStages(
    config: JsonObject,
    spreadsheetId: string,
    streams: GoogleDestinationStream[],
    signal?: AbortSignal,
  ): Promise<OverwriteStage[]> {
    const targets = streams.filter((stream) => stream.configured.destination_sync_mode === 'overwrite');
    if (targets.length === 0) return [];
    const sheets = await this.getSpreadsheet(config, spreadsheetId, signal);
    const ids = new Set([...sheets.map((sheet) => sheet.sheetId), ...streams.map((stream) => stream.sheetId)]);
    const titles = new Set([...sheets.map((sheet) => sheet.title), ...streams.map((stream) => stream.title)]);
    return targets.map((target) => {
      let sheetId: number;
      let title: string;
      do { sheetId = randomInt(1, 2_147_483_647); } while (ids.has(sheetId));
      do { title = `__airbyte_stage_${randomUUID()}`; } while (titles.has(title));
      ids.add(sheetId);
      titles.add(title);
      return { target, title, sheetId };
    });
  }

  private async publishOverwriteStages(
    config: JsonObject,
    spreadsheetId: string,
    stages: OverwriteStage[],
    signal?: AbortSignal,
  ): Promise<void> {
    const sheets = await this.getSpreadsheet(config, spreadsheetId, signal);
    const requests: JsonObject[] = [];
    for (const stage of stages) {
      const source = sheets.find((sheet) => sheet.sheetId === stage.sheetId && sheet.title === stage.title);
      const target = sheets.find((sheet) => sheet.sheetId === stage.target.sheetId && sheet.title === stage.target.title);
      const sourceRows = source?.gridProperties?.rowCount;
      const sourceColumns = source?.gridProperties?.columnCount;
      if (!isGridCount(sourceRows) || !isGridCount(sourceColumns)) {
        throw new SyncError(`Google Sheets could not verify the staged worksheet for ${stage.target.title}`);
      }
      if (stage.target.createOnPublish) {
        if (sheets.some((sheet) => sheet.sheetId === stage.target.sheetId || sheet.title === stage.target.title)) {
          throw new SyncError(`Google Sheets worksheet ${stage.target.title} was created during the sync`);
        }
        requests.push({ addSheet: { properties: { sheetId: stage.target.sheetId, title: stage.target.title,
          gridProperties: { rowCount: sourceRows, columnCount: sourceColumns } } } });
      } else {
        const targetRows = target?.gridProperties?.rowCount;
        const targetColumns = target?.gridProperties?.columnCount;
        if (!isGridCount(targetRows) || !isGridCount(targetColumns)) {
          throw new SyncError(`Google Sheets could not verify the target worksheet for ${stage.target.title}`);
        }
        if (targetRows < sourceRows || targetColumns < sourceColumns) {
          requests.push({ updateSheetProperties: {
            properties: { sheetId: stage.target.sheetId, gridProperties: {
              rowCount: Math.max(targetRows, sourceRows), columnCount: Math.max(targetColumns, sourceColumns),
            } },
            fields: 'gridProperties.rowCount,gridProperties.columnCount',
          } });
        }
      }
      const bounds = { startRowIndex: 0, endRowIndex: sourceRows, startColumnIndex: 0, endColumnIndex: sourceColumns };
      requests.push(
        { updateCells: { range: { sheetId: stage.target.sheetId }, rows: [], fields: 'userEnteredValue' } },
        { copyPaste: { source: { sheetId: stage.sheetId, ...bounds },
          destination: { sheetId: stage.target.sheetId, ...bounds }, pasteType: 'PASTE_VALUES', pasteOrientation: 'NORMAL' } },
        { deleteSheet: { sheetId: stage.sheetId } },
      );
    }
    // Sheets applies the entire batch atomically, preserving the target worksheet IDs.
    await this.batchUpdate(config, spreadsheetId, { requests }, signal);
  }

  private async cleanupOverwriteStages(
    config: JsonObject,
    spreadsheetId: string,
    stages: OverwriteStage[],
    onMessage?: (message: AirbyteMessage) => void | Promise<void>,
  ): Promise<void> {
    try {
      const signal = AbortSignal.timeout(10_000);
      const sheets = await this.getSpreadsheet(config, spreadsheetId, signal);
      const remaining = stages.filter((stage) => sheets.some((sheet) => (
        sheet.sheetId === stage.sheetId && sheet.title === stage.title
      )));
      if (remaining.length > 0) {
        await this.batchUpdate(config, spreadsheetId, {
          requests: remaining.map((stage) => ({ deleteSheet: { sheetId: stage.sheetId } })),
        }, signal);
      }
    } catch {
      const message = `Could not clean up temporary Google Sheets worksheets ${stages.map((stage) => stage.title).join(', ')}.`;
      await reportCleanupWarning(message, onMessage === undefined ? undefined : (warning) => (
        onMessage({ type: 'LOG', log: { level: 'WARN', message: warning } })
      ));
    }
  }

  private async prepareStreams(
    config: JsonObject,
    spreadsheetId: string,
    catalog: ConfiguredAirbyteCatalog,
    signal?: AbortSignal,
  ): Promise<GoogleDestinationStream[]> {
    const requested = catalog.streams.map((configured) => {
      const mode = configured.destination_sync_mode;
      if (mode !== 'append' && mode !== 'overwrite' && mode !== 'append_dedup') {
        throw new ConfigurationError(`Google Sheets destination does not support ${mode} sync mode`);
      }
      const title = destinationSheetTitle(configured);
      validateSheetTitle(title);
      const columns = schemaColumns(configured);
      if (columns.length === 0) {
        throw new ConfigurationError(`Google Sheets stream ${configured.stream.name} needs top-level schema columns`);
      }
      if (columns.some((column) => column.length === 0)) {
        throw new ConfigurationError(`Google Sheets stream ${configured.stream.name} needs non-empty column names`);
      }
      if (columns.length > MAX_COLUMN_COUNT) {
        throw new ConfigurationError(`Google Sheets stream ${configured.stream.name} exceeds the worksheet column limit`);
      }
      const primaryKeyColumns = mode === 'append_dedup' ? resolvePrimaryKeyColumns(configured, columns) : [];
      return { configured, title, columns, primaryKeyColumns, existingColumns: 0 };
    });
    const titles = new Set<string>();
    for (const stream of requested) {
      if (titles.has(stream.title)) {
        throw new ConfigurationError(`Multiple Google Sheets streams target the same worksheet: ${stream.title}`);
      }
      titles.add(stream.title);
    }

    let properties = await this.getSpreadsheet(config, spreadsheetId, signal);
    let sheetsByTitle = new Map(properties.flatMap((sheet) => (
      sheet.title === undefined || sheet.sheetId === undefined ? [] : [[sheet.title, sheet] as const]
    )));
    const originalTitles = new Set(sheetsByTitle.keys());
    const missing = requested.filter((stream) => !sheetsByTitle.has(stream.title)
      && stream.configured.destination_sync_mode !== 'overwrite');
    if (missing.length > 0) {
      await this.batchUpdate(config, spreadsheetId, {
        requests: missing.map((stream) => ({
          addSheet: {
            properties: {
              title: stream.title,
              gridProperties: { columnCount: Math.max(26, stream.columns.length) },
            },
          },
        })),
      }, signal);
      properties = await this.getSpreadsheet(config, spreadsheetId, signal);
      sheetsByTitle = new Map(properties.flatMap((sheet) => (
        sheet.title === undefined || sheet.sheetId === undefined ? [] : [[sheet.title, sheet] as const]
      )));
    }

    const reservedIds = new Set(properties.map((sheet) => sheet.sheetId));
    const newTargets = new Map<string, number>();
    for (const stream of requested) {
      if (sheetsByTitle.has(stream.title) || stream.configured.destination_sync_mode !== 'overwrite') continue;
      let sheetId: number;
      do { sheetId = randomInt(1, 2_147_483_647); } while (reservedIds.has(sheetId));
      reservedIds.add(sheetId);
      newTargets.set(stream.title, sheetId);
    }

    const existing = requested.filter((stream) => originalTitles.has(stream.title)
      && stream.configured.destination_sync_mode !== 'overwrite');
    const headers = await this.sheetValues(config, spreadsheetId,
      existing.map((stream) => `${quoteSheetName(stream.title)}!1:1`), 'UNFORMATTED_VALUE', signal);
    for (const [index, stream] of existing.entries()) {
      const header = headers[index]?.[0] ?? [];
      if (header.some((value) => typeof value !== 'string' || value.length === 0)
        || new Set(header).size !== header.length) {
        throw new ConfigurationError(`Google Sheets worksheet ${stream.title} needs unique, non-empty column headers`);
      }
      const prior = header as string[];
      if (prior.length === 0) {
        const [values] = await this.sheetValues(config, spreadsheetId, [quoteSheetName(stream.title)], 'FORMULA', signal);
        if (hasSheetValues(values ?? [])) {
          throw new ConfigurationError(`Google Sheets worksheet ${stream.title} contains data without column headers`);
        }
      }
      const additions = stream.columns.filter((column) => !prior.includes(column));
      if (prior.length > 0 && additions.length > 0) {
        const gridColumns = sheetsByTitle.get(stream.title)?.gridProperties?.columnCount;
        if (gridColumns === undefined) {
          throw new ConfigurationError(`Google Sheets worksheet ${stream.title} has no column count`);
        }
        if (gridColumns > prior.length) {
          const tail = `${quoteSheetName(stream.title)}!${columnName(prior.length + 1)}:${columnName(gridColumns)}`;
          const [values] = await this.sheetValues(config, spreadsheetId, [tail], 'FORMULA', signal);
          if (hasSheetValues(values ?? [])) {
            throw new ConfigurationError(`Google Sheets worksheet ${stream.title} contains data beyond its headers`);
          }
        }
      }
      stream.existingColumns = prior.length;
      stream.columns = [...prior, ...additions];
      if (stream.configured.destination_sync_mode === 'append_dedup') {
        stream.primaryKeyColumns = resolvePrimaryKeyColumns(stream.configured, stream.columns);
      }
      if (stream.columns.length > MAX_COLUMN_COUNT) {
        throw new ConfigurationError(`Google Sheets stream ${stream.configured.stream.name} exceeds the worksheet column limit`);
      }
    }

    const sheetUpdates = requested.flatMap((stream) => {
      const sheet = sheetsByTitle.get(stream.title);
      if (sheet === undefined || sheet.sheetId === undefined) return [];
      if (sheet.sheetType !== undefined && sheet.sheetType !== 'GRID') {
        throw new ConfigurationError(`Google Sheets worksheet ${stream.title} is not a grid worksheet`);
      }
      if (stream.columns.length <= (sheet.gridProperties?.columnCount ?? 26)) return [];
      return [{
        updateSheetProperties: {
          properties: {
            sheetId: sheet.sheetId,
            gridProperties: { columnCount: stream.columns.length },
          },
          fields: 'gridProperties.columnCount',
        },
      }];
    });
    if (sheetUpdates.length > 0) {
      await this.batchUpdate(config, spreadsheetId, { requests: sheetUpdates }, signal);
    }

    return requested.map((stream) => {
      const sheetId = sheetsByTitle.get(stream.title)?.sheetId ?? newTargets.get(stream.title);
      if (sheetId === undefined) throw new SyncError(`Google Sheets worksheet ${stream.title} was not created`);
      return {
        ...stream,
        key: streamDescriptorKey(stream.configured.stream.name, stream.configured.stream.namespace),
        sheetId,
        createOnPublish: newTargets.has(stream.title),
      };
    });
  }

  private async getSpreadsheet(
    config: JsonObject,
    spreadsheetId: string,
    signal?: AbortSignal,
  ): Promise<GoogleSheetProperties[]> {
    const url = this.apiUrl(`spreadsheets/${encodeURIComponent(spreadsheetId)}`, {
      fields: 'spreadsheetId,sheets(properties(sheetId,title,sheetType,gridProperties(columnCount,rowCount)))',
    });
    const response = await this.requestJson(config, url, {}, signal);
    if (!isJsonObject(response) || !Array.isArray(response.sheets)) {
      throw new ConfigurationError('Google Sheets metadata response must include a sheets array');
    }
    return response.sheets.flatMap((entry): GoogleSheetProperties[] => {
      if (!isJsonObject(entry) || !isJsonObject(entry.properties)) return [];
      const properties = entry.properties;
      return [{
        ...(typeof properties.sheetId === 'number' ? { sheetId: properties.sheetId } : {}),
        ...(typeof properties.title === 'string' ? { title: properties.title } : {}),
        ...(typeof properties.sheetType === 'string' ? { sheetType: properties.sheetType } : {}),
        ...(isJsonObject(properties.gridProperties) ? { gridProperties: {
          ...(typeof properties.gridProperties.columnCount === 'number' ? { columnCount: properties.gridProperties.columnCount } : {}),
          ...(typeof properties.gridProperties.rowCount === 'number' ? { rowCount: properties.gridProperties.rowCount } : {}),
        } } : {}),
      }];
    });
  }

  private async appendRows(
    config: JsonObject,
    spreadsheetId: string,
    title: string,
    rows: string[][],
    signal?: AbortSignal,
  ): Promise<void> {
    if (rows.length === 0) return;
    const range = `${quoteSheetName(title)}!A:${columnName(rows[0]!.length)}`;
    const url = this.apiUrl(`spreadsheets/${encodeURIComponent(spreadsheetId)}/values/${encodeURIComponent(range)}:append`, {
      valueInputOption: 'RAW',
      insertDataOption: 'INSERT_ROWS',
      includeValuesInResponse: 'false',
    });
    await this.requestJson(config, url, {
      method: 'POST',
      body: JSON.stringify({ majorDimension: 'ROWS', values: rows }),
      retryOnUncertainFailure: false,
    }, signal);
  }

  private async updatePartialRows(
    config: JsonObject,
    spreadsheetId: string,
    stream: GoogleDestinationStream,
    rows: PendingSheetRow[],
    signal?: AbortSignal,
  ): Promise<void> {
    const existing = new Map((await this.sheetRowKeys(config, spreadsheetId, stream, signal))
      .map((key, index) => [key, index + 2] as const));
    const combined = new Map<string, PendingSheetRow>();
    for (const row of rows) {
      if (row.key === undefined) throw new SyncError('Google Sheets deduplication needs a primary key');
      const previous = combined.get(row.key);
      const merged = previous ?? row;
      if (previous !== undefined) {
        for (let column = 0; column < row.present.length; column += 1) {
          if (row.present[column]) {
            merged.cells[column] = row.cells[column]!;
            merged.present[column] = true;
          }
        }
      }
      combined.delete(row.key);
      combined.set(row.key, merged);
    }

    const additions: string[][] = [];
    let updates: Array<{ range: string; values: string[][] }> = [];
    let updateBytes = 0;
    const sendUpdates = async (): Promise<void> => {
      if (updates.length === 0) return;
      const url = this.apiUrl(`spreadsheets/${encodeURIComponent(spreadsheetId)}/values:batchUpdate`);
      await this.requestJson(config, url, {
        method: 'POST', body: JSON.stringify({ valueInputOption: 'RAW', data: updates }), retryOnUncertainFailure: false,
      }, signal);
      updates = [];
      updateBytes = 0;
    };
    for (const [key, row] of combined) {
      const rowNumber = existing.get(key);
      if (rowNumber === undefined) {
        additions.push(row.cells);
        continue;
      }
      for (let start = 0; start < row.present.length;) {
        if (!row.present[start]) {
          start += 1;
          continue;
        }
        let end = start;
        let cellBytes = 0;
        while (end < row.present.length && row.present[end]) {
          const size = Buffer.byteLength(JSON.stringify(row.cells[end])) + 1;
          if (end > start && cellBytes + size > MAX_UPDATE_BYTES / 2) break;
          cellBytes += size;
          end += 1;
        }
        const first = columnName(start + 1);
        const last = columnName(end);
        const update = {
          range: `${quoteSheetName(stream.title)}!${first}${rowNumber}:${last}${rowNumber}`,
          values: [row.cells.slice(start, end)],
        };
        const size = Buffer.byteLength(JSON.stringify(update)) + 1;
        if (updates.length >= MAX_DELETE_REQUESTS || updateBytes + size > MAX_UPDATE_BYTES) await sendUpdates();
        updates.push(update);
        updateBytes += size;
        start = end;
      }
    }
    await sendUpdates();
    if (additions.length > 0) await this.appendRows(config, spreadsheetId, stream.title, additions, signal);
  }

  private async updateValues(
    config: JsonObject,
    spreadsheetId: string,
    range: string,
    rows: string[][],
    signal?: AbortSignal,
  ): Promise<void> {
    const url = this.apiUrl(`spreadsheets/${encodeURIComponent(spreadsheetId)}/values/${encodeURIComponent(range)}`, {
      valueInputOption: 'RAW',
    });
    await this.requestJson(config, url, {
      method: 'PUT',
      body: JSON.stringify({ majorDimension: 'ROWS', values: rows }),
    }, signal);
  }

  private async clearValues(
    config: JsonObject,
    spreadsheetId: string,
    title: string,
    signal?: AbortSignal,
    dataColumns?: number,
  ): Promise<void> {
    const range = dataColumns === undefined
      ? quoteSheetName(title) : `${quoteSheetName(title)}!A2:${columnName(dataColumns)}`;
    const url = this.apiUrl(
      `spreadsheets/${encodeURIComponent(spreadsheetId)}/values/${encodeURIComponent(range)}:clear`,
    );
    await this.requestJson(config, url, { method: 'POST', body: '{}' }, signal);
  }

  private async sheetValues(
    config: JsonObject,
    spreadsheetId: string,
    ranges: string[],
    valueRenderOption: 'FORMULA' | 'UNFORMATTED_VALUE',
    signal?: AbortSignal,
  ): Promise<unknown[][][]> {
    if (ranges.length === 0) return [];
    const batches: string[][] = [[]];
    let encodedLength = 0;
    for (const range of ranges) {
      const size = new URLSearchParams({ ranges: range }).toString().length + 1;
      if (encodedLength + size > 6000 && batches.at(-1)!.length > 0) {
        batches.push([]);
        encodedLength = 0;
      }
      batches.at(-1)!.push(range);
      encodedLength += size;
    }
    if (batches.length > 1) {
      const values: unknown[][][] = [];
      for (const batch of batches) values.push(...await this.sheetValues(config, spreadsheetId, batch, valueRenderOption, signal));
      return values;
    }
    const url = this.apiUrl(`spreadsheets/${encodeURIComponent(spreadsheetId)}/values:batchGet`, {
      majorDimension: 'ROWS', valueRenderOption,
    });
    for (const range of ranges) url.searchParams.append('ranges', range);
    const response = await this.requestJson(config, url, {}, signal);
    if (!isJsonObject(response) || !Array.isArray(response.valueRanges) || response.valueRanges.length !== ranges.length) {
      throw new SyncError('Google Sheets value lookup returned an incomplete response');
    }
    return response.valueRanges.map((value): unknown[][] => {
      if (!isJsonObject(value) || (value.values !== undefined && !Array.isArray(value.values))) {
        throw new SyncError('Google Sheets value lookup returned an invalid range');
      }
      return (value.values ?? []).map((row: unknown) => {
        if (!Array.isArray(row)) throw new SyncError('Google Sheets value lookup returned an invalid row');
        return row as unknown[];
      });
    });
  }

  private async deleteDuplicateRows(
    config: JsonObject,
    spreadsheetId: string,
    stream: GoogleDestinationStream,
    signal?: AbortSignal,
  ): Promise<void> {
    const seen = new Set<string>();
    await this.deleteRowsMatching(config, spreadsheetId, stream, (key) => {
      if (seen.has(key)) return true;
      seen.add(key);
      return false;
    }, signal);
  }

  private async deleteRowsMatching(
    config: JsonObject,
    spreadsheetId: string,
    stream: GoogleDestinationStream,
    matches: (key: string) => boolean,
    signal?: AbortSignal,
  ): Promise<void> {
    const keys = await this.sheetRowKeys(config, spreadsheetId, stream, signal);
    const deletions: Array<{ startRowIndex: number; endRowIndex: number }> = [];
    // Scan upwards so duplicate removal retains the most recently appended row.
    for (let row = keys.length - 1; row >= 0; row -= 1) {
      if (!matches(keys[row]!)) continue;
      const rowIndex = row + 1;
      const previous = deletions.at(-1);
      if (previous?.startRowIndex === rowIndex + 1) previous.startRowIndex = rowIndex;
      else deletions.push({ startRowIndex: rowIndex, endRowIndex: rowIndex + 1 });
    }
    // Deleting from the bottom keeps the remaining row indexes stable.
    for (let offset = 0; offset < deletions.length; offset += MAX_DELETE_REQUESTS) {
      const requests = deletions.slice(offset, offset + MAX_DELETE_REQUESTS).map((range) => ({
        deleteRange: {
          range: { sheetId: stream.sheetId, ...range, startColumnIndex: 0, endColumnIndex: stream.columns.length },
          shiftDimension: 'ROWS',
        },
      }));
      await this.batchUpdate(config, spreadsheetId, { requests }, signal);
    }
  }

  private async sheetRowKeys(
    config: JsonObject,
    spreadsheetId: string,
    stream: GoogleDestinationStream,
    signal?: AbortSignal,
  ): Promise<string[]> {
    if (stream.primaryKeyColumns.length === 0) return [];
    const ranges = stream.primaryKeyColumns.map((index) => (
      `${quoteSheetName(stream.title)}!${columnName(index + 1)}2:${columnName(index + 1)}`
    ));
    const keyColumns = await this.sheetValues(config, spreadsheetId, ranges, 'UNFORMATTED_VALUE', signal);
    const rowCount = Math.max(0, ...keyColumns.map((column) => column.length));
    const keys: string[] = [];
    for (let row = 0; row < rowCount; row += 1) {
      const values = keyColumns.map((column) => {
        const cell = column[row];
        const value: unknown = Array.isArray(cell) ? cell[0] : undefined;
        if (!isSheetKeyValue(value)) {
          throw new ConfigurationError(`Google Sheets stream ${stream.configured.stream.name} has a missing or invalid primary key`);
        }
        return String(value);
      });
      keys.push(JSON.stringify(values));
    }
    return keys;
  }

  private async batchUpdate(
    config: JsonObject,
    spreadsheetId: string,
    body: JsonObject,
    signal?: AbortSignal,
  ): Promise<void> {
    const url = this.apiUrl(`spreadsheets/${encodeURIComponent(spreadsheetId)}:batchUpdate`);
    await this.requestJson(config, url, {
      method: 'POST', body: JSON.stringify(body), retryOnUncertainFailure: false,
    }, signal);
  }

  private apiUrl(path: string, query: Record<string, string | undefined> = {}): URL {
    const url = new URL(path, GOOGLE_SHEETS_API);
    for (const [key, value] of Object.entries(query)) {
      if (value !== undefined) url.searchParams.set(key, value);
    }
    return url;
  }

  private async requestJson(
    config: JsonObject,
    url: URL,
    options: RequestOptions,
    signal?: AbortSignal,
  ): Promise<unknown> {
    for (let attempt = 0; attempt <= MAX_RETRIES; attempt += 1) {
      throwIfAborted(signal);
      await this.acquireBudget(config, signal);
      const client = await this.getAuthClient(config);
      const headers = new Headers(await client.getRequestHeaders(url));
      headers.set('accept', 'application/json');
      if (options.body !== undefined) headers.set('content-type', 'application/json');
      const requestSignal = signal === undefined
        ? AbortSignal.timeout(30_000)
        : AbortSignal.any([signal, AbortSignal.timeout(30_000)]);
      let response: Response;
      try {
        response = await this.fetcher(url, {
          method: options.method ?? 'GET',
          headers,
          ...(options.body === undefined ? {} : { body: options.body }),
          redirect: 'error',
          signal: requestSignal,
        });
      } catch (error) {
        if (signal?.aborted) throw abortReason(signal);
        if (options.retryOnUncertainFailure === false) {
          throw new SyncError('Google Sheets API request outcome is unknown', { cause: error }, 'transient_error');
        }
        if (attempt >= MAX_RETRIES) {
          throw new SyncError('Google Sheets API request failed after retrying', { cause: error }, 'transient_error');
        }
        await waitFor(retryDelay(attempt), signal);
        continue;
      }

      if (response.ok) {
        if (response.status === 204) return {};
        return readJsonResponse(limitHttpResponseBody(response, DEFAULT_HTTP_RESPONSE_SIZE_BYTES), 'Google Sheets API');
      }
      if (response.status === 401 && attempt < MAX_RETRIES) {
        this.authClients.delete(config);
        await response.body?.cancel().catch(() => undefined);
        continue;
      }
      if ((response.status === 429 || options.retryOnUncertainFailure !== false
        && (response.status === 500 || response.status === 502 || response.status === 503))
        && attempt < MAX_RETRIES) {
        await response.body?.cancel().catch(() => undefined);
        await waitFor(response.status === 429 ? retryAfterMs(response) : retryDelay(attempt), signal);
        continue;
      }
      const message = googleErrorMessage(response.status, await readResponseBody(response));
      if ([400, 401, 403, 404].includes(response.status)) throw new ConfigurationError(message);
      if (options.retryOnUncertainFailure === false && response.status >= 500) {
        throw new SyncError(`${message}. Google Sheets API request outcome is unknown`, undefined, 'transient_error');
      }
      throw new SyncError(message, undefined, response.status >= 500 ? 'transient_error' : undefined);
    }
    throw new SyncError('Google Sheets API request exceeded its retry limit', undefined, 'transient_error');
  }

  private async getAuthClient(config: JsonObject): Promise<AuthClient> {
    let pending = this.authClients.get(config);
    if (pending === undefined) {
      pending = this.createAuthClient(config);
      this.authClients.set(config, pending);
      void pending.catch(() => this.authClients.delete(config));
    }
    return pending;
  }

  private async createAuthClient(config: JsonObject): Promise<AuthClient> {
    const credentials = requiredObject(config, 'credentials');
    const authType = requiredString(credentials, 'auth_type');
    if (authType === 'Client') {
      const client = new OAuth2Client(
        requiredString(credentials, 'client_id'),
        requiredString(credentials, 'client_secret'),
      );
      client.setCredentials({ refresh_token: requiredString(credentials, 'refresh_token') });
      return client;
    }
    if (authType === 'Service') {
      let serviceAccount: unknown;
      try {
        serviceAccount = JSON.parse(requiredString(credentials, 'service_account_info')) as unknown;
      } catch (error) {
        throw new ConfigurationError('Google service_account_info must be valid JSON', { cause: error });
      }
      if (!isJsonObject(serviceAccount)
        || serviceAccount.type !== 'service_account'
        || typeof serviceAccount.client_email !== 'string'
        || typeof serviceAccount.private_key !== 'string') {
        throw new ConfigurationError('Google service_account_info must contain a service-account client_email and private_key');
      }
      const auth = new GoogleAuth({
        credentials: serviceAccount as unknown as JWTInput,
        scopes: GOOGLE_SCOPES,
      });
      return auth.getClient();
    }
    throw new ConfigurationError('Google credentials.auth_type must be Client or Service');
  }

  private async acquireBudget(config: JsonObject, signal?: AbortSignal): Promise<void> {
    let budget = this.budgets.get(config);
    if (budget === undefined) {
      budget = { nextRequestAt: 0 };
      this.budgets.set(config, budget);
    }
    const now = Date.now();
    const requestAt = Math.max(now, budget.nextRequestAt);
    budget.nextRequestAt = requestAt + 200;
    if (requestAt > now) await waitFor(requestAt - now, signal);
  }
}

function destinationSheetTitle(configured: ConfiguredAirbyteStream): string {
  const name = configured.destination_object_name ?? configured.stream.name;
  return name.trim();
}

function validateSheetTitle(title: string): void {
  if (title.length === 0) throw new ConfigurationError('Google Sheets worksheet name cannot be empty');
  if (title.length > 100) throw new ConfigurationError('Google Sheets worksheet names can contain at most 100 characters');
  if (/[:\\/?*\[\]]/.test(title)) {
    throw new ConfigurationError(`Google Sheets worksheet name ${title} contains a character Sheets does not allow`);
  }
}

function schemaColumns(configured: ConfiguredAirbyteStream): string[] {
  const properties = configured.stream.json_schema.properties;
  if (!isJsonObject(properties)) return [];
  return Object.keys(properties).sort();
}

function resolvePrimaryKeyColumns(configured: ConfiguredAirbyteStream, columns: string[]): number[] {
  const primaryKey = configured.primary_key?.length
    ? configured.primary_key : configured.stream.source_defined_primary_key;
  if (primaryKey === undefined || primaryKey.length === 0) {
    throw new ConfigurationError(`Google Sheets stream ${configured.stream.name} needs a primary key for append_dedup`);
  }
  const indexes = primaryKey.map((path) => {
    if (path.length !== 1 || typeof path[0] !== 'string') {
      throw new ConfigurationError('Google Sheets append_dedup supports top-level primary-key fields');
    }
    const index = columns.indexOf(path[0]);
    if (index < 0) {
      throw new ConfigurationError(`Google Sheets primary-key field ${path[0]} is not in the stream schema`);
    }
    return index;
  });
  if (new Set(indexes).size !== indexes.length) {
    throw new ConfigurationError('Google Sheets append_dedup primary-key fields must be unique');
  }
  return indexes;
}

function isSheetKeyValue(value: unknown): value is string | number | boolean {
  return typeof value === 'string' ? value.length > 0
    : typeof value === 'boolean' || typeof value === 'number' && Number.isFinite(value);
}

function isGridCount(value: number | undefined): value is number {
  return value !== undefined && Number.isSafeInteger(value) && value > 0;
}

function hasSheetValues(rows: unknown[][]): boolean {
  return rows.some((row) => row.some((value) => value !== undefined && value !== null && value !== ''));
}

function sheetRecordKey(stream: GoogleDestinationStream, data: JsonObject): string {
  return JSON.stringify(stream.primaryKeyColumns.map((index) => {
    const column = stream.columns[index]!;
    const value = getJsonProperty(data, column);
    if (!isSheetKeyValue(value) || (typeof value === 'string' && Array.from(value).length > MAX_CELL_LENGTH)) {
      throw new ConfigurationError(`Google Sheets append_dedup record needs a non-empty scalar primary key ${column}`);
    }
    return String(value);
  }));
}

function cellValue(value: unknown): string {
  if (value === undefined || value === null) return '';
  const serialized = typeof value === 'string' ? value : typeof value === 'object' ? JSON.stringify(value) : String(value);
  const characters = Array.from(serialized);
  if (characters.length <= MAX_CELL_LENGTH) return serialized;
  return characters.slice(0, MAX_CELL_LENGTH - TRUNCATION_SUFFIX.length).join('') + TRUNCATION_SUFFIX;
}

function positiveInteger(value: unknown, fallback: number, name: string): number {
  if (value === undefined) return fallback;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1) {
    throw new ConfigurationError(`Google Sheets ${name} must be a positive integer`);
  }
  return value;
}

function parseSpreadsheetId(value: string): string {
  const trimmed = value.trim();
  if (/^[A-Za-z0-9_-]{10,}$/.test(trimmed)) return trimmed;
  let url: URL;
  try {
    url = new URL(trimmed);
  } catch {
    throw new ConfigurationError('Google spreadsheet_id must be a spreadsheet ID or supported Google Sheets URL');
  }
  if (url.protocol !== 'https:') throw new ConfigurationError('Google spreadsheet links must use HTTPS');
  const match = url.pathname.match(/\/spreadsheets\/(?:u\/\d+\/)?d\/([A-Za-z0-9_-]+)/)
    ?? url.pathname.match(/\/v4\/spreadsheets\/([A-Za-z0-9_-]+)/);
  if (match?.[1] === undefined) throw new ConfigurationError('Google spreadsheet URL must contain a spreadsheet ID');
  return match[1];
}

function quoteSheetName(name: string): string {
  return `'${name.replace(/'/g, "''")}'`;
}

function columnName(index: number): string {
  let value = index;
  let name = '';
  while (value > 0) {
    value -= 1;
    name = String.fromCharCode(65 + value % 26) + name;
    value = Math.floor(value / 26);
  }
  return name;
}

function streamDescriptorKey(name: string, namespace: string | null | undefined): string {
  return JSON.stringify([name, namespace ?? null]);
}

function requiredString(config: JsonObject, name: string): string {
  const value = config[name];
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new ConfigurationError(`Google Sheets configuration field ${name} is required`);
  }
  return value.trim();
}

function requiredObject(config: JsonObject, name: string): JsonObject {
  const value = config[name];
  if (!isJsonObject(value)) throw new ConfigurationError(`Google Sheets configuration field ${name} must be an object`);
  return value;
}

function isJsonObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function googleErrorMessage(status: number, body: string): string {
  let detail = body;
  try {
    const parsed: unknown = JSON.parse(body);
    if (isJsonObject(parsed) && isJsonObject(parsed.error) && typeof parsed.error.message === 'string') {
      detail = parsed.error.message;
    }
  } catch {
    // Google can return plain text for gateway errors.
  }
  if (status === 403) return `Google denied access to the spreadsheet. ${detail}`;
  if (status === 404) return `Google could not find the spreadsheet. ${detail}`;
  if (status === 401) return `Google rejected the credentials. ${detail}`;
  return `Google Sheets API returned HTTP ${status}${detail.length === 0 ? '' : `: ${detail}`}`;
}

async function readResponseBody(response: Response): Promise<string> {
  return readErrorResponseBody(response);
}

function retryAfterMs(response: Response): number {
  const value = response.headers.get('retry-after');
  if (value !== null) {
    const seconds = Number(value);
    if (Number.isFinite(seconds) && seconds >= 0) return Math.max(250, seconds * 1_000);
    const date = Date.parse(value);
    if (Number.isFinite(date)) return Math.max(250, date - Date.now());
  }
  return 1_000;
}

function retryDelay(attempt: number): number {
  return Math.min(60_000, 1_000 * 2 ** attempt);
}

function waitFor(milliseconds: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) return Promise.reject(abortReason(signal));
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', abort);
      resolve();
    }, milliseconds);
    const abort = (): void => {
      clearTimeout(timer);
      signal?.removeEventListener('abort', abort);
      reject(abortReason(signal));
    };
    signal?.addEventListener('abort', abort, { once: true });
  });
}

function throwIfAborted(signal: AbortSignal | undefined): void {
  if (signal?.aborted) throw abortReason(signal);
}

function abortReason(signal: AbortSignal | undefined): Error {
  return signal?.reason instanceof Error ? signal.reason : new Error('Google Sheets request was aborted');
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : 'Google Sheets operation failed';
}
