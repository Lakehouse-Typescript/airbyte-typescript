import { randomUUID } from 'node:crypto';
import { posix } from 'node:path';
import { GoogleAuth, OAuth2Client } from 'google-auth-library';
import type { AuthClient, JWTInput } from 'google-auth-library';
import { ConfigurationError, SyncError } from '../core/errors.js';
import { readErrorResponseBody } from './error-response.js';
import { DEFAULT_HTTP_RESPONSE_SIZE_BYTES, limitHttpResponseBody } from './http.js';
import { readJsonResponse } from './json-response.js';
import { remoteHttpStatusError } from './remote-http-errors.js';
import type {
  AirbyteCatalog,
  AirbyteConnectionStatus,
  AirbyteDataChannelConfig,
  AirbyteFileTransferConfig,
  AirbyteJsonSchema,
  AirbyteMessage,
  AirbyteRecordMessageFileReference,
  AirbyteSource,
  AirbyteStateMessage,
  AirbyteStream,
  ConfiguredAirbyteCatalog,
  ConnectorSpecification,
  JsonObject,
  JsonValue,
} from '../protocol/types.js';
import type { DeclarativeOAuthTokenUpdateCallback } from './declarative.js';
import {
  createFileBasedSpecification,
  fileCheckpointInterval,
  fileFingerprint,
  fileIdentityUri,
  fileReaderFingerprint,
  FileBasedSource,
  FileHistoryCheckpoint,
  readFileHistory,
  stateForStream,
} from './file-based.js';
import type {
  FileBasedFile,
  FileBasedParser,
  FileBasedParserContext,
  FileBasedStreamReader,
} from './file-based.js';
import { compileFileUploaderPolicy, stageFileResponse } from './file-uploader.js';

const DRIVE_API = 'https://www.googleapis.com/drive/v3/';
const ADMIN_API = 'https://admin.googleapis.com/admin/directory/v1/';
const DRIVE_SCOPE = 'https://www.googleapis.com/auth/drive.readonly';
const DIRECTORY_SCOPES = [
  'https://www.googleapis.com/auth/admin.directory.group.readonly',
  'https://www.googleapis.com/auth/admin.directory.group.member.readonly',
  'https://www.googleapis.com/auth/admin.directory.user.readonly',
];
const FOLDER_MIME_TYPE = 'application/vnd.google-apps.folder';
const GOOGLE_DOC_MIME_TYPE = 'application/vnd.google-apps.document';
const GOOGLE_PRESENTATION_MIME_TYPE = 'application/vnd.google-apps.presentation';
const GOOGLE_SPREADSHEET_MIME_TYPE = 'application/vnd.google-apps.spreadsheet';
const GOOGLE_DRAWING_MIME_TYPE = 'application/vnd.google-apps.drawing';
const MAX_FILE_SIZE_BYTES = 1_500_000_000;
const MAX_RETRIES = 5;
const FILE_CURSOR_FIELD = '_ab_source_file_last_modified';

const EXPORTABLE_RAW_FILES: Record<string, { mimeType: string; extension: string }> = {
  [GOOGLE_DOC_MIME_TYPE]: {
    mimeType: 'application/vnd.openxmlformats-officedocument.wordprocessingml.document',
    extension: '.docx',
  },
  [GOOGLE_SPREADSHEET_MIME_TYPE]: {
    mimeType: 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
    extension: '.xlsx',
  },
  [GOOGLE_PRESENTATION_MIME_TYPE]: {
    mimeType: 'application/vnd.openxmlformats-officedocument.presentationml.presentation',
    extension: '.pptx',
  },
  [GOOGLE_DRAWING_MIME_TYPE]: { mimeType: 'application/pdf', extension: '.pdf' },
};

const RECORD_EXPORT_MIME_TYPES: Record<string, string> = {
  [GOOGLE_DOC_MIME_TYPE]: 'text/plain',
  [GOOGLE_SPREADSHEET_MIME_TYPE]: EXPORTABLE_RAW_FILES[GOOGLE_SPREADSHEET_MIME_TYPE]!.mimeType,
  [GOOGLE_PRESENTATION_MIME_TYPE]: 'text/plain',
  [GOOGLE_DRAWING_MIME_TYPE]: 'image/svg+xml',
};

const DEFAULT_GLOBS: Record<string, string[]> = {
  csv: ['**/*.csv', '**/*.CSV'],
  jsonl: ['**/*.jsonl', '**/*.ndjson'],
  json: ['**/*.json'],
  excel: ['**/*.xlsx', '**/*.xlsm', '**/*.xls'],
  excel_binary: ['**/*.xlsb'],
  fwf: ['**/*.fwf', '**/*.txt'],
  feather: ['**/*.feather'],
  yaml: ['**/*.yaml', '**/*.yml'],
  parquet: ['**/*.parquet'],
  text: ['**/*.txt', '**/*.TXT'],
};
const SUPPORTED_FORMATS = Object.keys(DEFAULT_GLOBS);

const FILE_TRANSFER_SCHEMA: AirbyteJsonSchema = {
  type: 'object',
  properties: {
    folder: { type: 'string' },
    file_name: { type: 'string' },
    source_uri: { type: 'string' },
    bytes: { type: 'integer' },
    id: { type: ['null', 'string'] },
    created_at: { type: ['null', 'string'] },
    updated_at: { type: ['null', 'string'] },
    mime_type: { type: ['null', 'string'] },
    [FILE_CURSOR_FIELD]: { type: 'string', format: 'date-time' },
  },
};

const FILE_PERMISSIONS_SCHEMA: AirbyteJsonSchema = {
  type: 'object',
  properties: {
    id: { type: 'string' },
    file_path: { type: 'string' },
    allowed_identity_remote_ids: { type: 'array', items: { type: 'string' } },
    publicly_accessible: { type: 'boolean' },
    [FILE_CURSOR_FIELD]: { type: 'string', format: 'date-time' },
  },
};

const IDENTITIES_SCHEMA: AirbyteJsonSchema = {
  type: 'object',
  properties: {
    id: { type: 'string' },
    remote_id: { type: 'string' },
    parent_id: { type: ['null', 'string'] },
    name: { type: ['null', 'string'] },
    description: { type: ['null', 'string'] },
    email_address: { type: ['null', 'string'] },
    member_email_addresses: { type: ['null', 'array'], items: { type: 'string' } },
    type: { type: 'string' },
    modified_at: { type: 'string', format: 'date-time' },
  },
};

export interface GoogleDriveSourceOptions {
  fetcher?: typeof fetch;
  onOAuthTokenUpdated?: DeclarativeOAuthTokenUpdateCallback;
}

interface GoogleDriveFileDetails {
  id: string;
  mimeType: string;
  name: string;
  webViewLink: string;
  driveId?: string;
  createdAt?: string;
  sizeBytes?: number;
  md5Checksum?: string;
  serverVersion?: string;
}

interface GoogleDriveStreamConfig extends JsonObject {
  name: string;
  format: string;
  namespace?: string;
  globs: string[];
}

interface DrivePage extends JsonObject {
  nextPageToken?: string;
  incompleteSearch?: boolean;
  files?: JsonValue[];
}

const googleDriveSpecification: ConnectorSpecification = makeSpecification();

export class GoogleDriveSource implements AirbyteSource {
  readonly supportsFileTransfer = true;
  private readonly reader: GoogleDriveStreamReader;
  private readonly recordsSource: FileBasedSource;

  constructor(options: GoogleDriveSourceOptions = {}) {
    this.reader = new GoogleDriveStreamReader(options);
    this.recordsSource = new FileBasedSource({
      reader: this.reader,
      parsers: [new GoogleDriveTextParser()],
      specification: googleDriveSpecification,
    });
  }

  spec(): ConnectorSpecification {
    return structuredClone(googleDriveSpecification);
  }

  async check(configuration: JsonObject, signal?: AbortSignal): Promise<AirbyteConnectionStatus> {
    try {
      validateGoogleDriveConfiguration(configuration);
      const mode = deliveryType(configuration);
      if (mode === 'use_records_transfer') return this.recordsSource.check(configuration, signal);

      const streams = compileGoogleDriveStreams(configuration, mode);
      let firstFile: FileBasedFile | undefined;
      for (const stream of streams) {
        throwIfAborted(signal);
        const file = (await collectDriveFiles(this.reader, configuration, stream, signal))[0];
        if (file === undefined) return { status: 'FAILED', message: `No files matched stream ${stream.name}` };
        firstFile ??= file;
      }

      if (mode === 'use_permissions_transfer' && firstFile !== undefined) {
        await this.reader.getFilePermissions(configuration, firstFile, signal);
        if (includeIdentities(configuration)) {
          const identities = this.reader.listIdentities(configuration, signal);
          const firstIdentity = await identities.next();
          if (firstIdentity.done) {
            return { status: 'FAILED', message: 'Google Admin Directory returned no identities for the configured domain' };
          }
        }
      }
      return { status: 'SUCCEEDED' };
    } catch (error) {
      throwIfAborted(signal);
      return { status: 'FAILED', message: errorMessage(error) };
    }
  }

  async discover(configuration: JsonObject, signal?: AbortSignal): Promise<AirbyteCatalog> {
    validateGoogleDriveConfiguration(configuration);
    const mode = deliveryType(configuration);
    if (mode === 'use_records_transfer') return this.recordsSource.discover(configuration, signal);

    const streamConfigs = compileGoogleDriveStreams(configuration, mode);
    const streams: AirbyteStream[] = [];
    for (const streamConfig of streamConfigs) {
      throwIfAborted(signal);
      const files = await collectDriveFiles(this.reader, configuration, streamConfig, signal);
      if (files.length === 0) throw new ConfigurationError(`No files matched stream ${streamConfig.name}`);
      const stream: AirbyteStream = {
        name: streamConfig.name,
        json_schema: mode === 'use_file_transfer' ? structuredClone(FILE_TRANSFER_SCHEMA) : structuredClone(FILE_PERMISSIONS_SCHEMA),
        supported_sync_modes: ['full_refresh', 'incremental'],
        source_defined_cursor: true,
        default_cursor_field: [FILE_CURSOR_FIELD],
        source_defined_primary_key: [['id']],
        is_resumable: true,
        ...(mode === 'use_file_transfer' ? { is_file_based: true } : {}),
        ...(streamConfig.namespace === undefined ? {} : { namespace: streamConfig.namespace }),
      };
      streams.push(stream);
    }

    if (mode === 'use_permissions_transfer' && includeIdentities(configuration)) {
      if (streams.some((stream) => stream.name === 'identities' && stream.namespace === undefined)) {
        throw new ConfigurationError('A Google Drive file stream cannot use the reserved name identities when identity sync is enabled');
      }
      streams.push({
        name: 'identities',
        json_schema: structuredClone(IDENTITIES_SCHEMA),
        supported_sync_modes: ['full_refresh'],
        is_resumable: false,
      });
    }
    return { streams };
  }

  read(
    configuration: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    state?: AirbyteStateMessage[],
    signal?: AbortSignal,
    _dataChannel?: AirbyteDataChannelConfig,
    fileTransfer?: AirbyteFileTransferConfig,
  ): AsyncIterable<AirbyteMessage> | Promise<AsyncIterable<AirbyteMessage>> {
    const mode = deliveryType(configuration);
    if (mode === 'use_records_transfer') {
      return this.recordsSource.read(configuration, catalog, state, signal);
    }
    return this.readTransferMode(configuration, catalog, state, signal, fileTransfer, mode);
  }

  private async *readTransferMode(
    configuration: JsonObject,
    catalog: ConfiguredAirbyteCatalog,
    state: AirbyteStateMessage[] | undefined,
    signal: AbortSignal | undefined,
    fileTransfer: AirbyteFileTransferConfig | undefined,
    mode: 'use_file_transfer' | 'use_permissions_transfer',
  ): AsyncGenerator<AirbyteMessage> {
    validateGoogleDriveConfiguration(configuration);
    const streams = compileGoogleDriveStreams(configuration, mode);
    const streamsByDescriptor = new Map(streams.map((stream) => [descriptorKey(stream.name, stream.namespace), stream]));
    const startDate = optionalStartDate(configuration.start_date);
    const includeFiles = mode === 'use_file_transfer';
    const preserveDirectoryStructure = includeFiles && preserveDirectories(configuration);
    const filePolicy = compileFileUploaderPolicy({ maxFileSizeBytes: MAX_FILE_SIZE_BYTES });

    const domains = new Set<string>();
    const isIdentityStream = (configured: (typeof catalog.streams)[number]) => mode === 'use_permissions_transfer'
      && includeIdentities(configuration) && configured.stream.name === 'identities'
      && configured.stream.namespace == null;
    const configuredStreams = [...catalog.streams].sort((left, right) => Number(isIdentityStream(left)) - Number(isIdentityStream(right)));
    for (const configured of configuredStreams) {
      throwIfAborted(signal);
      const key = descriptorKey(configured.stream.name, configured.stream.namespace);
      if (isIdentityStream(configured)) {
        for await (const identity of this.reader.listIdentities(configuration, signal, domains)) {
          yield recordMessage(configured.stream.name, identity, configured.stream.namespace ?? undefined);
        }
        continue;
      }

      const streamConfig = streamsByDescriptor.get(key);
      if (streamConfig === undefined) continue;
      const files = (await collectDriveFiles(this.reader, configuration, streamConfig, signal)).filter((file) =>
        startDate === undefined || file.modifiedAtReliable === false || Date.parse(file.modifiedAt) >= startDate);
      if (mode === 'use_file_transfer' && configured.include_files !== false) {
        const transferredPaths = new Set<string>();
        for (const file of files) {
          const details = driveFileDetails(file);
          const exportDetails = EXPORTABLE_RAW_FILES[details.mimeType];
          const sourcePath = preserveDirectoryStructure ? file.relativePath : file.name;
          const transferredPath = `${sourcePath}${exportDetails?.extension ?? ''}`;
          if (transferredPaths.has(transferredPath)) {
            throw new ConfigurationError(`Google Drive files map to the same raw-file path: ${transferredPath}`);
          }
          transferredPaths.add(transferredPath);
        }
      }
      const previous = stateForStream(state, streamConfig.name, streamConfig.namespace);
      const checkpoint = new FileHistoryCheckpoint(
        streamConfig.name, streamConfig.namespace, previous,
        files, fileCheckpointInterval(configuration),
        fileReaderFingerprint({
          mode,
          ...(mode === 'use_file_transfer' ? {
            preserve_directories: preserveDirectoryStructure, include_files: configured.include_files !== false,
          } : {}),
        }),
      );

      if (mode === 'use_permissions_transfer') {
        const listed = new Set(files.map((file) => fileIdentityUri(file.uri)));
        let revoked = false;
        for (const [uri, entry] of readFileHistory(previous).files) {
          throwIfAborted(signal);
          if (listed.has(uri)) continue;
          const removed = drivePermissionReference(entry.fingerprint);
          yield recordMessage(streamConfig.name, {
            id: removed.id, file_path: removed.path, allowed_identity_remote_ids: [],
            publicly_accessible: false, [FILE_CURSOR_FIELD]: new Date().toISOString(),
          }, streamConfig.namespace);
          revoked = true;
        }
        throwIfAborted(signal);
        if (revoked) yield checkpoint.finish()!;
      }

      for (const file of files) {
        throwIfAborted(signal);
        const permissions = mode === 'use_permissions_transfer'
          ? await this.reader.getFilePermissions(configuration, file, signal) : undefined;
        if (permissions !== undefined) {
          for (const id of permissions.allowedIdentityRemoteIds) {
            if (id.startsWith('domain:')) domains.add(id.slice('domain:'.length));
          }
        }
        const fingerprint = permissions === undefined
          ? JSON.stringify({
            kind: 'file_transfer', file: fileFingerprint(file),
            path: preserveDirectoryStructure ? file.relativePath : file.name,
          })
          : JSON.stringify({
            kind: 'drive_permissions', file: fileFingerprint(file), id: driveFileDetails(file).id,
            path: file.relativePath, identities: [...permissions.allowedIdentityRemoteIds].sort(),
            public: permissions.publiclyAccessible,
          });
        if (permissions === undefined ? !checkpoint.changed(file, fingerprint)
          : checkpoint.matchesFingerprint(file, fingerprint)) continue;

        if (mode === 'use_file_transfer') {
          let fileReference: AirbyteRecordMessageFileReference | undefined;
          let bytes = file.sizeBytes ?? 0;
          const details = driveFileDetails(file);
          const exportDetails = EXPORTABLE_RAW_FILES[details.mimeType];
          const sourceRelativePath = preserveDirectoryStructure ? file.relativePath : file.name;
          const transferredPath = `${sourceRelativePath}${exportDetails?.extension ?? ''}`;
          const mimeType = exportDetails?.mimeType ?? details.mimeType;
          if (configured.include_files !== false) {
            if (fileTransfer === undefined) {
              throw new ConfigurationError('Google Drive raw-file sync requires a file-transfer staging directory');
            }
            const response = await this.reader.getFileResponse(configuration, file, 'use_file_transfer', signal);
            if (!response.ok) {
              await cancelResponseBody(response);
              throw new SyncError(`Google Drive file ${file.relativePath} returned HTTP ${response.status}`);
            }
            fileReference = await stageFileResponse(
              response,
              fileTransfer,
              streamConfig.name,
              transferredPath,
              filePolicy,
            );
            bytes = fileReference.file_size_bytes ?? bytes;
          }
          const folder = parentDirectory(transferredPath);
          const data: JsonObject = {
            folder,
            file_name: posix.basename(transferredPath),
            source_uri: details.webViewLink,
            bytes,
            id: details.id,
            created_at: details.createdAt ?? null,
            updated_at: file.modifiedAt,
            mime_type: mimeType,
            [FILE_CURSOR_FIELD]: file.modifiedAt,
          };
          yield recordMessage(streamConfig.name, data, streamConfig.namespace, fileReference);
        } else {
          yield recordMessage(streamConfig.name, {
            id: driveFileDetails(file).id,
            file_path: file.relativePath,
            allowed_identity_remote_ids: permissions!.allowedIdentityRemoteIds,
            publicly_accessible: permissions!.publiclyAccessible,
            [FILE_CURSOR_FIELD]: new Date().toISOString(),
          }, streamConfig.namespace);
        }

        const message = checkpoint.complete(file, fingerprint);
        if (message !== undefined) yield message;
      }

      const final = checkpoint.finish();
      if (final !== undefined) yield final;
    }
  }
}

export class GoogleDriveStreamReader implements FileBasedStreamReader {
  readonly supportsUrls = false;
  private readonly fetcher: typeof fetch;
  private readonly authClients = new WeakMap<JsonObject, Promise<AuthClient>>();
  private readonly pendingTokenUpdates = new WeakMap<AuthClient, Promise<void>>();

  constructor(private readonly options: GoogleDriveSourceOptions = {}) {
    this.fetcher = options.fetcher ?? fetch;
  }

  async *listFiles(
    configuration: JsonObject,
    streamConfig: JsonObject,
    signal?: AbortSignal,
  ): AsyncGenerator<FileBasedFile> {
    validateGoogleDriveConfiguration(configuration);
    const rootFolderId = parseFolderId(requiredString(configuration, 'folder_url'));
    const excludeTrashed = booleanOption(configuration.exclude_trashed_files, false, 'exclude_trashed_files');
    const patterns = stringArray(streamConfig.globs, `stream ${String(streamConfig.name)} globs`);
    if (patterns.length === 0 || patterns.some((pattern) => pattern.trim().length === 0)) {
      throw new ConfigurationError(`Google Drive stream ${String(streamConfig.name)} must include at least one glob`);
    }
    if (streamConfig.urls !== undefined) {
      throw new ConfigurationError('Google Drive streams use globs rather than file URLs');
    }
    const format = typeof streamConfig.format === 'string' ? streamConfig.format : '';
    const nativeTextDefaults = format === 'text'
      && DEFAULT_GLOBS.text!.every((pattern) => patterns.includes(pattern));
    const nativeSpreadsheetDefaults = format === 'excel'
      && ['**/*.xls', '**/*.XLS', '**/*.xlsx', '**/*.XLSX', '**/*.xlsm', '**/*.XLSM']
        .every((pattern) => patterns.includes(pattern));
    const folderQueue: Array<{ path: string; id: string }> = [{ path: '', id: rootFolderId }];
    const seenFiles = new Set<string>();
    const seenFolders = new Set<string>();

    while (folderQueue.length > 0) {
      throwIfAborted(signal);
      const current = folderQueue.shift()!;
      if (seenFolders.has(current.id)) continue;
      seenFolders.add(current.id);
      const query = `'${current.id.replace(/\\/gu, '\\\\').replace(/'/gu, "\\'")}' in parents`
        + (excludeTrashed ? ' and trashed = false' : '');
      let pageToken: string | undefined;
      const seenPageTokens = new Set<string>();
      do {
        const url = new URL('files', DRIVE_API);
        url.searchParams.set('q', query);
        url.searchParams.set('pageSize', '1000');
        url.searchParams.set('supportsAllDrives', 'true');
        url.searchParams.set('includeItemsFromAllDrives', 'true');
        url.searchParams.set('fields', 'nextPageToken,incompleteSearch,files(id,name,modifiedTime,mimeType,webViewLink,driveId,createdTime,size,md5Checksum,version)');
        if (pageToken !== undefined) url.searchParams.set('pageToken', pageToken);
        const page = await this.requestJson(configuration, url, signal) as DrivePage;
        if (page.incompleteSearch === true) {
          throw new SyncError('Google Drive returned an incomplete file listing; retry the sync');
        }
        const entries = Array.isArray(page.files) ? page.files : [];
        for (const entry of entries) {
          throwIfAborted(signal);
          if (!isJsonObject(entry) || typeof entry.id !== 'string' || typeof entry.name !== 'string'
            || typeof entry.mimeType !== 'string') continue;
          if (seenFiles.has(entry.id)) continue;
          seenFiles.add(entry.id);
          const relativePath = `${current.path}${entry.name}`;
          if (entry.mimeType === FOLDER_MIME_TYPE) {
            folderQueue.push({ path: `${relativePath}/`, id: entry.id });
            continue;
          }
          const isNativeText = format === 'text'
            && nativeTextDefaults
            && [GOOGLE_DOC_MIME_TYPE, GOOGLE_PRESENTATION_MIME_TYPE, GOOGLE_DRAWING_MIME_TYPE].includes(entry.mimeType);
          const isNativeSpreadsheet = nativeSpreadsheetDefaults && entry.mimeType === GOOGLE_SPREADSHEET_MIME_TYPE;
          if (!isNativeText && !isNativeSpreadsheet
            && !patterns.some((pattern) => posix.matchesGlob(relativePath, pattern))) continue;
          const modified = parseGoogleDate(entry.modifiedTime);
          const created = parseGoogleDate(entry.createdTime);
          const sizeBytes = parseOptionalSize(entry.size);
          const details: GoogleDriveFileDetails = {
            id: entry.id,
            name: entry.name,
            mimeType: entry.mimeType,
            webViewLink: typeof entry.webViewLink === 'string'
              ? entry.webViewLink
              : `https://drive.google.com/open?id=${encodeURIComponent(entry.id)}`,
            ...(typeof entry.driveId === 'string' ? { driveId: entry.driveId } : {}),
            ...(created === undefined ? {} : { createdAt: created.value }),
            ...(sizeBytes === undefined ? {} : { sizeBytes }),
            ...(typeof entry.md5Checksum === 'string' ? { md5Checksum: entry.md5Checksum } : {}),
            ...(typeof entry.version === 'string' ? { serverVersion: entry.version } : {}),
          };
          yield {
            uri: `https://drive.google.com/file/d/${encodeURIComponent(entry.id)}/view`,
            relativePath,
            name: entry.name,
            modifiedAt: modified?.value ?? new Date(0).toISOString(),
            modifiedAtReliable: modified?.reliable ?? false,
            ...(sizeBytes === undefined ? {} : { sizeBytes }),
            version: JSON.stringify(details),
            versionReliable: details.serverVersion !== undefined || details.md5Checksum !== undefined,
          };
        }
        const nextPageToken = typeof page.nextPageToken === 'string' ? page.nextPageToken : undefined;
        if (nextPageToken !== undefined) {
          if (seenPageTokens.has(nextPageToken)) throw new ConfigurationError('Google Drive returned a repeated page token');
          seenPageTokens.add(nextPageToken);
        }
        pageToken = nextPageToken;
      } while (pageToken !== undefined);
    }
  }

  async openFile(
    configuration: JsonObject,
    file: FileBasedFile,
    signal?: AbortSignal,
  ): Promise<AsyncIterable<Uint8Array>> {
    const response = await this.getFileResponse(configuration, file, deliveryType(configuration), signal);
    if (!response.ok) {
      await cancelResponseBody(response);
      throw remoteHttpStatusError(
        response.status,
        `Google Drive file ${file.relativePath} returned HTTP ${response.status}`,
      );
    }
    return response.body ?? emptyBytes();
  }

  async getFileResponse(
    configuration: JsonObject,
    file: FileBasedFile,
    mode: 'use_records_transfer' | 'use_file_transfer' | 'use_permissions_transfer',
    signal?: AbortSignal,
  ): Promise<Response> {
    const details = driveFileDetails(file);
    const hasModifiedTime = file.modifiedAtReliable !== false && Number.isFinite(Date.parse(file.modifiedAt));
    const exportDetails = EXPORTABLE_RAW_FILES[details.mimeType];
    const url = new URL(`files/${encodeURIComponent(details.id)}`, DRIVE_API);
    if (exportDetails !== undefined) {
      url.pathname += '/export';
      url.searchParams.set('mimeType', mode === 'use_file_transfer'
        ? exportDetails.mimeType
        : RECORD_EXPORT_MIME_TYPES[details.mimeType] ?? exportDetails.mimeType);
    } else {
      url.searchParams.set('alt', 'media');
      url.searchParams.set('supportsAllDrives', 'true');
    }
    const response = await this.request(configuration, url, signal);
    if (!response.ok) return response;
    const verify = async () => {
      if (details.serverVersion === undefined && details.md5Checksum === undefined && !hasModifiedTime) return;
      const metadataUrl = new URL(`files/${encodeURIComponent(details.id)}`, DRIVE_API);
      metadataUrl.searchParams.set('supportsAllDrives', 'true');
      metadataUrl.searchParams.set('fields', details.serverVersion === undefined ? 'modifiedTime,md5Checksum' : 'version');
      const metadata = await this.requestJson(configuration, metadataUrl, signal);
      const changed = details.serverVersion !== undefined ? metadata.version !== details.serverVersion
        : hasModifiedTime && (typeof metadata.modifiedTime !== 'string' || Date.parse(metadata.modifiedTime) !== Date.parse(file.modifiedAt))
          || details.md5Checksum !== undefined && metadata.md5Checksum !== details.md5Checksum;
      if (changed) {
        throw new SyncError(`Google Drive file ${file.relativePath} changed during the sync; retry with a fresh listing`);
      }
    };
    if (response.body === null) {
      await verify();
      return response;
    }
    const body = response.body.pipeThrough(new TransformStream<Uint8Array, Uint8Array>({ async flush() { await verify(); } }));
    return new Response(body, { status: response.status, statusText: response.statusText, headers: response.headers });
  }

  async getFilePermissions(
    configuration: JsonObject,
    file: FileBasedFile,
    signal?: AbortSignal,
  ): Promise<{ allowedIdentityRemoteIds: string[]; publiclyAccessible: boolean }> {
    const fileId = driveFileDetails(file).id;
    const permissions: JsonObject[] = [];
    let pageToken: string | undefined;
    const seenPageTokens = new Set<string>();
    do {
      const url = new URL(`files/${encodeURIComponent(fileId)}/permissions`, DRIVE_API);
      url.searchParams.set('supportsAllDrives', 'true');
      url.searchParams.set('fields', 'nextPageToken,permissions(id,type,emailAddress,domain,role,deleted)');
      if (pageToken !== undefined) url.searchParams.set('pageToken', pageToken);
      const page = await this.requestJson(configuration, url, signal);
      if (Array.isArray(page.permissions)) {
        for (const permission of page.permissions) if (isJsonObject(permission)) permissions.push(permission);
      }
      const nextPageToken = typeof page.nextPageToken === 'string' ? page.nextPageToken : undefined;
      if (nextPageToken !== undefined) {
        if (seenPageTokens.has(nextPageToken)) throw new ConfigurationError('Google Drive returned a repeated permission page token');
        seenPageTokens.add(nextPageToken);
      }
      pageToken = nextPageToken;
    } while (pageToken !== undefined);

    let publiclyAccessible = false;
    const allowedIdentityRemoteIds: string[] = [];
    for (const permission of permissions) {
      if (permission.deleted === true) continue;
      if (permission.type === 'anyone') {
        publiclyAccessible = true;
      } else if (permission.type === 'domain' && typeof permission.domain === 'string' && permission.domain.trim().length > 0) {
        allowedIdentityRemoteIds.push(`domain:${permission.domain.trim().toLowerCase()}`);
      } else if ((permission.type === 'user' || permission.type === 'group')
        && typeof permission.emailAddress === 'string' && permission.emailAddress.length > 0) {
        allowedIdentityRemoteIds.push(permission.emailAddress);
      } else {
        throw new SyncError(`Google Drive returned an incomplete permission for file ${fileId}`);
      }
    }
    return {
      allowedIdentityRemoteIds: [...new Set(allowedIdentityRemoteIds)].sort(),
      publiclyAccessible,
    };
  }

  async *listIdentities(
    configuration: JsonObject, signal?: AbortSignal, domains: ReadonlySet<string> = new Set(),
  ): AsyncGenerator<JsonObject> {
    const delivery = objectOption(configuration.delivery_method, 'delivery_method');
    const domain = optionalString(delivery.domain);
    const scope = domain === undefined || domain.trim().length === 0
      ? { customer: 'my_customer' }
      : { domain: domain.trim() };
    const domainMembers = new Map([...domains].map((name) => [name, new Set<string>()]));
    for await (const user of this.listDirectoryItems(configuration, 'users', 'users', scope, signal)) {
      if (typeof user.primaryEmail !== 'string') continue;
      const name = isJsonObject(user.name) && typeof user.name.fullName === 'string' ? user.name.fullName : null;
      const emails = Array.isArray(user.emails)
        ? user.emails.flatMap((entry) => isJsonObject(entry) && typeof entry.address === 'string' ? [entry.address] : [])
        : [];
      const separator = user.primaryEmail.lastIndexOf('@');
      if (separator >= 0) {
        const domainName = user.primaryEmail.slice(separator + 1).toLowerCase();
        const members = domainMembers.get(domainName) ?? new Set<string>();
        members.add(user.primaryEmail);
        domainMembers.set(domainName, members);
      }
      yield {
        id: randomUUID(),
        remote_id: user.primaryEmail,
        parent_id: null,
        name,
        description: null,
        email_address: user.primaryEmail,
        member_email_addresses: emails,
        type: 'user',
        modified_at: new Date().toISOString(),
      };
    }

    for await (const group of this.listDirectoryItems(configuration, 'groups', 'groups', scope, signal)) {
      if (typeof group.id !== 'string' || typeof group.email !== 'string') continue;
      const memberEmailAddresses: string[] = [];
      for await (const member of this.listDirectoryItems(
        configuration,
        'groups',
        'members',
        { groupKey: group.id },
        signal,
      )) {
        if (typeof member.email === 'string') memberEmailAddresses.push(member.email);
      }
      yield {
        id: randomUUID(),
        remote_id: group.email,
        parent_id: null,
        name: typeof group.name === 'string' ? group.name : null,
        description: null,
        email_address: group.email,
        member_email_addresses: memberEmailAddresses,
        type: 'group',
        modified_at: new Date().toISOString(),
      };
    }
    for (const [name, members] of domainMembers) {
      yield {
        id: randomUUID(), remote_id: `domain:${name}`, parent_id: null, name,
        description: null, email_address: null, member_email_addresses: [...members].sort(),
        type: 'group', modified_at: new Date().toISOString(),
      };
    }
  }

  private async *listDirectoryItems(
    configuration: JsonObject,
    resource: 'users' | 'groups',
    listKey: 'users' | 'groups' | 'members',
    params: Record<string, string>,
    signal?: AbortSignal,
  ): AsyncGenerator<JsonObject> {
    let pageToken: string | undefined;
    const seenPageTokens = new Set<string>();
    do {
      const groupKey = params.groupKey;
      const endpoint = listKey === 'members'
        ? `groups/${encodeURIComponent(groupKey ?? '')}/members`
        : listKey;
      const url = new URL(endpoint, ADMIN_API);
      for (const [key, value] of Object.entries(params)) {
        if (listKey !== 'members' || key !== 'groupKey') url.searchParams.set(key, value);
      }
      url.searchParams.set('maxResults', resource === 'users' ? '500' : '200');
      url.searchParams.set('fields', listKey === 'users'
        ? 'nextPageToken,users(id,primaryEmail,name(fullName),emails(address))'
        : listKey === 'groups'
          ? 'nextPageToken,groups(id,email,name)'
          : 'nextPageToken,members(id,email,type,role)');
      if (pageToken !== undefined) url.searchParams.set('pageToken', pageToken);
      const page = await this.requestJson(configuration, url, signal);
      const items = page[listKey];
      if (Array.isArray(items)) {
        for (const item of items) if (isJsonObject(item)) yield item;
      }
      const nextPageToken = typeof page.nextPageToken === 'string' ? page.nextPageToken : undefined;
      if (nextPageToken !== undefined) {
        if (seenPageTokens.has(nextPageToken)) throw new ConfigurationError(`Google Admin Directory returned a repeated ${listKey} page token`);
        seenPageTokens.add(nextPageToken);
      }
      pageToken = nextPageToken;
    } while (pageToken !== undefined);
  }

  private async requestJson(configuration: JsonObject, url: URL, signal?: AbortSignal): Promise<JsonObject> {
    const response = await this.request(configuration, url, signal);
    if (!response.ok) {
      const body = await readErrorResponseBody(response);
      throw new SyncError(
        `Google API returned HTTP ${response.status}${body.length > 0 ? `: ${body.slice(0, 500)}` : ''}`,
      );
    }
    const payload = await readJsonResponse(limitHttpResponseBody(response, DEFAULT_HTTP_RESPONSE_SIZE_BYTES), 'Google API');
    if (!isJsonObject(payload)) throw new SyncError('Google API response must be a JSON object');
    return payload;
  }

  private async request(configuration: JsonObject, url: URL, signal?: AbortSignal): Promise<Response> {
    for (let attempt = 1; ; attempt += 1) {
      throwIfAborted(signal);
      const authClient = await this.authClient(configuration);
      const headers = new Headers(await authClient.getRequestHeaders(url.toString()));
      const userAgent = optionalString(configuration.user_agent);
      if (userAgent !== undefined) {
        if (userAgent.trim().length === 0 || /[\r\n]/u.test(userAgent)) {
          throw new ConfigurationError('user_agent must be a non-empty single-line value');
        }
        try {
          headers.set('user-agent', userAgent);
        } catch (error) {
          throw new ConfigurationError('user_agent is invalid', { cause: error });
        }
      }
      await this.pendingTokenUpdates.get(authClient);
      const requestSignal = signal === undefined
        ? AbortSignal.timeout(30_000)
        : AbortSignal.any([signal, AbortSignal.timeout(30_000)]);
      const response = await this.fetcher(url, {
        headers,
        redirect: url.searchParams.get('alt') === 'media' ? 'follow' : 'error',
        signal: requestSignal,
      });
      if (attempt < MAX_RETRIES && (response.status === 429 || response.status >= 500)) {
        const retryAfter = parseRetryAfter(response.headers.get('retry-after'));
        await cancelResponseBody(response);
        await waitFor(retryAfter ?? Math.min(250 * (2 ** (attempt - 1)), 4_000), signal);
        continue;
      }
      return response;
    }
  }

  private authClient(configuration: JsonObject): Promise<AuthClient> {
    let pending = this.authClients.get(configuration);
    if (pending !== undefined) return pending;
    pending = this.createAuthClient(configuration);
    this.authClients.set(configuration, pending);
    return pending;
  }

  private async createAuthClient(configuration: JsonObject): Promise<AuthClient> {
    const credentials = objectOption(configuration.credentials, 'credentials');
    const authType = requiredString(credentials, 'auth_type');
    const scopes = [DRIVE_SCOPE, ...DIRECTORY_SCOPES];
    if (authType === 'Client') {
      const client = new OAuth2Client(
        requiredString(credentials, 'client_id'),
        requiredString(credentials, 'client_secret'),
      );
      client.setCredentials({ refresh_token: requiredString(credentials, 'refresh_token') });
      if (this.options.onOAuthTokenUpdated !== undefined) {
        client.on('tokens', (tokens) => {
          const accessToken = tokens.access_token;
          if (typeof accessToken !== 'string') return;
          const update = this.options.onOAuthTokenUpdated!({
            accessToken,
            ...(typeof tokens.refresh_token !== 'string' ? {} : { refreshToken: tokens.refresh_token }),
            ...(typeof tokens.expiry_date !== 'number' ? {} : { expiresAt: tokens.expiry_date }),
          });
          this.pendingTokenUpdates.set(client, Promise.resolve(update));
        });
      }
      return client;
    }
    if (authType === 'Service') {
      const raw = requiredString(credentials, 'service_account_info');
      let parsed: unknown;
      try {
        parsed = JSON.parse(raw) as unknown;
      } catch (error) {
        throw new ConfigurationError('Google service_account_info must be valid JSON', { cause: error });
      }
      if (!isJsonObject(parsed) || parsed.type !== 'service_account'
        || typeof parsed.client_email !== 'string' || typeof parsed.private_key !== 'string') {
        throw new ConfigurationError('Google service_account_info must contain a service-account client_email and private_key');
      }
      const info = { ...parsed };
      if (info.token_uri !== undefined
        && info.token_uri !== 'https://oauth2.googleapis.com/token'
        && info.token_uri !== 'https://accounts.google.com/o/oauth2/token') {
        throw new ConfigurationError('Google service account token_uri is not supported');
      }
      if (info.universe_domain !== undefined && info.universe_domain !== '' && info.universe_domain !== 'googleapis.com') {
        throw new ConfigurationError('Google service account universe_domain must be googleapis.com');
      }
      info.token_uri = 'https://oauth2.googleapis.com/token';
      info.universe_domain = 'googleapis.com';
      const auth = new GoogleAuth({ credentials: info as unknown as JWTInput, scopes });
      return auth.getClient();
    }
    throw new ConfigurationError('Google Drive credentials.auth_type must be Client or Service');
  }
}

class GoogleDriveTextParser implements FileBasedParser {
  readonly format = 'text';
  readonly defaultGlobs: readonly string[] = DEFAULT_GLOBS.text!;

  validateOptions(options: JsonObject): void {
    if (Object.keys(options).length > 0) {
      throw new ConfigurationError('Google Drive text streams do not accept reader_options');
    }
  }

  async *parseRecords(context: FileBasedParserContext): AsyncGenerator<JsonObject> {
    const decoder = new TextDecoder('utf-8', { fatal: true });
    let text = '';
    try {
      for await (const chunk of await context.reader.openFile(context.configuration, context.file, context.signal)) {
        throwIfAborted(context.signal);
        text += decoder.decode(chunk, { stream: true });
      }
      text += decoder.decode();
    } catch (error) {
      if (error instanceof TypeError) throw new SyntaxError(`Google Drive text file ${context.file.uri} is not valid UTF-8`, { cause: error });
      throw error;
    }
    yield { text };
  }

  async inferSchema(): Promise<AirbyteJsonSchema> {
    return { type: 'object', properties: { text: { type: 'string' } }, additionalProperties: false };
  }
}

function makeSpecification(): ConnectorSpecification {
  const fileBase = createFileBasedSpecification({
    folder_url: {
      type: 'string',
      minLength: 1,
      pattern: '^https://drive\\.google\\.com/.+',
      examples: ['https://drive.google.com/drive/folders/1Xaz0vXXXX2enKnNYU5qSt9NS70gvMyYn'],
      description: 'Google Drive folder URL. Files in nested folders are included when their stream glob matches.',
    },
    delivery_method: {
      type: 'object',
      default: { delivery_type: 'use_records_transfer' },
      oneOf: [
        {
          title: 'Replicate Records',
          type: 'object',
          required: ['delivery_type'],
          properties: { delivery_type: { type: 'string', const: 'use_records_transfer' } },
          additionalProperties: false,
        },
        {
          title: 'Copy Raw Files',
          type: 'object',
          required: ['delivery_type'],
          properties: {
            delivery_type: { type: 'string', const: 'use_file_transfer' },
            preserve_directory_structure: { type: 'boolean', default: true },
          },
          additionalProperties: false,
        },
        {
          title: 'Replicate Permissions ACL',
          type: 'object',
          required: ['delivery_type'],
          properties: {
            delivery_type: { type: 'string', const: 'use_permissions_transfer' },
            include_identities_stream: { type: 'boolean', default: true },
            domain: { type: 'string', description: 'Google Workspace domain used to list users and groups.' },
          },
          additionalProperties: false,
        },
      ],
    },
    exclude_trashed_files: {
      type: 'boolean',
      default: false,
      description: 'Exclude files and folders in the Google Drive trash.',
    },
    credentials: {
      type: 'object',
      required: ['auth_type'],
      additionalProperties: false,
      properties: {
        auth_type: { type: 'string', enum: ['Client', 'Service'] },
        client_id: { type: 'string', minLength: 1, airbyte_secret: true },
        client_secret: { type: 'string', minLength: 1, airbyte_secret: true },
        refresh_token: { type: 'string', minLength: 1, airbyte_secret: true },
        service_account_info: { type: 'string', minLength: 1, airbyte_secret: true },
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
  }, ['folder_url', 'credentials'], SUPPORTED_FORMATS, { supportsUrls: false });
  return {
    ...fileBase,
    documentationUrl: 'https://docs.airbyte.com/integrations/sources/google-drive',
    supportsIncremental: true,
    advanced_auth: {
      auth_flow_type: 'oauth2.0',
      predicate_key: ['credentials', 'auth_type'],
      predicate_value: 'Client',
      oauth_config_specification: {
        oauth_connector_input_specification: {
          consent_url: 'https://accounts.google.com/o/oauth2/v2/auth?{{client_id_param}}&{{redirect_uri_param}}&response_type=code&{{scope_param}}&access_type=offline&{{state_param}}&include_granted_scopes=true&prompt=consent',
          access_token_url: 'https://oauth2.googleapis.com/token?{{client_id_param}}&{{client_secret_param}}&{{auth_code_param}}&{{redirect_uri_param}}&grant_type=authorization_code',
          scope: [DRIVE_SCOPE, ...DIRECTORY_SCOPES].join(' '),
        },
        complete_oauth_output_specification: {
          type: 'object',
          additionalProperties: false,
          properties: {
            refresh_token: {
              type: 'string',
              path_in_connector_config: ['credentials', 'refresh_token'],
              path_in_oauth_response: ['refresh_token'],
            },
          },
        },
        complete_oauth_server_input_specification: {
          type: 'object',
          additionalProperties: false,
          required: ['client_id', 'client_secret'],
          properties: {
            client_id: { type: 'string' },
            client_secret: { type: 'string', airbyte_secret: true },
          },
        },
        complete_oauth_server_output_specification: {
          type: 'object',
          additionalProperties: false,
          properties: {
            client_id: { type: 'string', path_in_connector_config: ['credentials', 'client_id'] },
            client_secret: { type: 'string', path_in_connector_config: ['credentials', 'client_secret'] },
          },
        },
      },
    },
  };
}

function validateGoogleDriveConfiguration(configuration: JsonObject): void {
  fileCheckpointInterval(configuration);
  requiredString(configuration, 'folder_url');
  parseFolderId(requiredString(configuration, 'folder_url'));
  objectOption(configuration.credentials, 'credentials');
  const authType = requiredString(objectOption(configuration.credentials, 'credentials'), 'auth_type');
  if (authType === 'Client') {
    requiredString(objectOption(configuration.credentials, 'credentials'), 'client_id');
    requiredString(objectOption(configuration.credentials, 'credentials'), 'client_secret');
    requiredString(objectOption(configuration.credentials, 'credentials'), 'refresh_token');
  } else if (authType === 'Service') {
    requiredString(objectOption(configuration.credentials, 'credentials'), 'service_account_info');
  } else {
    throw new ConfigurationError('Google Drive credentials.auth_type must be Client or Service');
  }
}

function deliveryType(configuration: JsonObject): 'use_records_transfer' | 'use_file_transfer' | 'use_permissions_transfer' {
  if (configuration.delivery_method === undefined) return 'use_records_transfer';
  const value = objectOption(configuration.delivery_method, 'delivery_method');
  const deliveryTypeValue = optionalString(value.delivery_type) ?? 'use_records_transfer';
  if (deliveryTypeValue !== 'use_records_transfer'
    && deliveryTypeValue !== 'use_file_transfer'
    && deliveryTypeValue !== 'use_permissions_transfer') {
    throw new ConfigurationError('Google Drive delivery_method.delivery_type is unsupported');
  }
  return deliveryTypeValue;
}

function compileGoogleDriveStreams(
  configuration: JsonObject,
  mode: 'use_file_transfer' | 'use_permissions_transfer',
): GoogleDriveStreamConfig[] {
  if (!Array.isArray(configuration.streams) || configuration.streams.length === 0) {
    throw new ConfigurationError('Google Drive streams must be a non-empty array');
  }
  const streams: GoogleDriveStreamConfig[] = configuration.streams.map((value, index) => {
    const stream = objectOption(value, `streams[${index}]`);
    const name = requiredString(stream, 'name', `streams[${index}]`);
    const format = requiredString(stream, 'format', `streams[${index}]`);
    if (!SUPPORTED_FORMATS.includes(format)) throw new ConfigurationError(`Google Drive file format ${format} is unsupported`);
    if (stream.urls !== undefined) throw new ConfigurationError('Google Drive streams use globs rather than file URLs');
    const namespace = optionalString(stream.namespace);
    if (stream.namespace !== undefined && namespace === undefined) {
      throw new ConfigurationError(`streams[${index}].namespace must be a string`);
    }
    const globs = stream.globs === undefined
      ? mode === 'use_file_transfer' || mode === 'use_permissions_transfer'
        ? ['**/*']
        : [...(DEFAULT_GLOBS[format] ?? [])]
      : stringArray(stream.globs, `streams[${index}].globs`);
    if (globs.length === 0 || globs.some((pattern) => pattern.trim().length === 0)) {
      throw new ConfigurationError(`streams[${index}].globs must contain non-empty patterns`);
    }
    return {
      ...stream,
      name,
      format,
      globs,
      ...(namespace === undefined ? {} : { namespace }),
    };
  });
  const descriptors = streams.map((stream) => descriptorKey(stream.name, stream.namespace));
  if (new Set(descriptors).size !== descriptors.length) {
    throw new ConfigurationError('Google Drive stream names and namespaces must be unique');
  }
  return streams;
}

async function collectDriveFiles(
  reader: GoogleDriveStreamReader,
  configuration: JsonObject,
  streamConfig: GoogleDriveStreamConfig,
  signal?: AbortSignal,
): Promise<FileBasedFile[]> {
  const files: FileBasedFile[] = [];
  for await (const file of reader.listFiles(configuration, streamConfig, signal)) files.push(file);
  return files.sort((left, right) => Date.parse(left.modifiedAt) - Date.parse(right.modifiedAt)
    || left.uri.localeCompare(right.uri));
}

function drivePermissionReference(fingerprint: string): { id: string; path: string } {
  try {
    const value: unknown = JSON.parse(fingerprint);
    if (isJsonObject(value) && value.kind === 'drive_permissions'
      && typeof value.id === 'string' && typeof value.path === 'string') {
      return { id: value.id, path: value.path };
    }
    // Earlier checkpoints stored the file metadata inside the file fingerprint.
    const fileFingerprintValue = Array.isArray(value) && value.length === 4 ? value[0] : fingerprint;
    const path = Array.isArray(value) && value.length === 4 && typeof value[1] === 'string' ? value[1] : undefined;
    const fileValue: unknown = typeof fileFingerprintValue === 'string' ? JSON.parse(fileFingerprintValue) : value;
    if (Array.isArray(fileValue) && typeof fileValue[0] === 'string') {
      const details: unknown = JSON.parse(fileValue[0]);
      if (isJsonObject(details) && typeof details.id === 'string' && typeof details.name === 'string') {
        return { id: details.id, path: path ?? details.name };
      }
    }
  } catch (error) {
    throw new SyncError('Google Drive permission checkpoint metadata is invalid', { cause: error });
  }
  throw new SyncError('Google Drive permission checkpoint metadata is incomplete');
}

function driveFileDetails(file: FileBasedFile): GoogleDriveFileDetails {
  if (typeof file.version !== 'string') throw new ConfigurationError(`Google Drive file ${file.uri} is missing metadata`);
  let value: unknown;
  try {
    value = JSON.parse(file.version) as unknown;
  } catch (error) {
    throw new ConfigurationError(`Google Drive file ${file.uri} metadata is invalid`, { cause: error });
  }
  if (!isJsonObject(value) || typeof value.id !== 'string' || typeof value.name !== 'string'
    || typeof value.mimeType !== 'string' || typeof value.webViewLink !== 'string') {
    throw new ConfigurationError(`Google Drive file ${file.uri} metadata is incomplete`);
  }
  return {
    id: value.id,
    name: value.name,
    mimeType: value.mimeType,
    webViewLink: value.webViewLink,
    ...(typeof value.driveId === 'string' ? { driveId: value.driveId } : {}),
    ...(typeof value.createdAt === 'string' ? { createdAt: value.createdAt } : {}),
    ...(typeof value.sizeBytes === 'number' ? { sizeBytes: value.sizeBytes } : {}),
    ...(typeof value.md5Checksum === 'string' ? { md5Checksum: value.md5Checksum } : {}),
    ...(typeof value.serverVersion === 'string' ? { serverVersion: value.serverVersion } : {}),
  };
}

function parseFolderId(value: string): string {
  try {
    const url = new URL(value);
    if (url.protocol !== 'https:' || url.hostname !== 'drive.google.com') throw new Error('host');
    const segments = url.pathname.split('/').filter(Boolean);
    if (segments.at(-1) === 'my-drive' || segments.at(-1) === 'home') return 'root';
    const foldersIndex = segments.lastIndexOf('folders');
    if (foldersIndex < 0 || segments[foldersIndex + 1] === undefined) throw new Error('folder');
    return segments[foldersIndex + 1]!;
  } catch {
    throw new ConfigurationError('folder_url must be a Google Drive folder URL');
  }
}

function parseGoogleDate(value: unknown): { value: string; reliable: boolean } | undefined {
  if (typeof value !== 'string') return undefined;
  const timestamp = Date.parse(value);
  if (!Number.isFinite(timestamp)) return undefined;
  return { value: new Date(timestamp).toISOString(), reliable: true };
}

function parseOptionalSize(value: unknown): number | undefined {
  if (typeof value === 'number' && Number.isSafeInteger(value) && value >= 0) return value;
  if (typeof value === 'string' && /^\d+$/u.test(value)) {
    const parsed = Number(value);
    if (Number.isSafeInteger(parsed)) return parsed;
  }
  return undefined;
}

function includeIdentities(configuration: JsonObject): boolean {
  if (deliveryType(configuration) !== 'use_permissions_transfer') return false;
  const delivery = objectOption(configuration.delivery_method, 'delivery_method');
  return booleanOption(delivery.include_identities_stream, true, 'delivery_method.include_identities_stream');
}

function preserveDirectories(configuration: JsonObject): boolean {
  const delivery = objectOption(configuration.delivery_method, 'delivery_method');
  return booleanOption(delivery.preserve_directory_structure, true, 'delivery_method.preserve_directory_structure');
}

function optionalStartDate(value: JsonValue | undefined): number | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== 'string' || !Number.isFinite(Date.parse(value))) {
    throw new ConfigurationError('start_date must be a valid datetime');
  }
  return Date.parse(value);
}

function recordMessage(
  stream: string,
  data: JsonObject,
  namespace: string | undefined,
  fileReference?: AirbyteRecordMessageFileReference,
): AirbyteMessage {
  return {
    type: 'RECORD',
    record: {
      stream,
      data,
      emitted_at: Date.now(),
      ...(namespace === undefined ? {} : { namespace }),
      ...(fileReference === undefined ? {} : { file_reference: fileReference }),
    },
  };
}

function parentDirectory(path: string): string {
  const directory = posix.dirname(path);
  return directory === '.' ? '' : directory;
}

function descriptorKey(name: string, namespace?: string | null): string {
  return JSON.stringify([name, namespace ?? null]);
}

function objectOption(value: unknown, field: string): JsonObject {
  if (isJsonObject(value)) return value;
  throw new ConfigurationError(`${field} must be an object`);
}

function requiredString(value: JsonObject, field: string, location = field): string {
  const result = value[field];
  if (typeof result !== 'string' || result.trim().length === 0) {
    throw new ConfigurationError(`${location} must be a non-empty string`);
  }
  return result;
}

function optionalString(value: unknown): string | undefined {
  return typeof value === 'string' ? value : undefined;
}

function stringArray(value: unknown, field: string): string[] {
  if (!Array.isArray(value) || value.some((entry) => typeof entry !== 'string')) {
    throw new ConfigurationError(`${field} must be an array of strings`);
  }
  return value as string[];
}

function booleanOption(value: unknown, fallback: boolean, field: string): boolean {
  if (value === undefined) return fallback;
  if (typeof value !== 'boolean') throw new ConfigurationError(`${field} must be a boolean`);
  return value;
}

function isJsonObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
    && Object.getPrototypeOf(value) === Object.prototype;
}

function throwIfAborted(signal?: AbortSignal): void {
  if (!signal?.aborted) return;
  const reason = signal.reason;
  throw reason instanceof Error ? reason : new Error('Google Drive request was aborted');
}

async function* emptyBytes(): AsyncGenerator<Uint8Array> {}

async function cancelResponseBody(response: Response): Promise<void> {
  await response.body?.cancel().catch(() => undefined);
}

function parseRetryAfter(value: string | null): number | undefined {
  if (value === null) return undefined;
  const seconds = Number(value);
  if (Number.isFinite(seconds) && seconds >= 0) return Math.min(seconds * 1000, 30_000);
  const date = Date.parse(value);
  return Number.isFinite(date) ? Math.min(Math.max(0, date - Date.now()), 30_000) : undefined;
}

async function waitFor(milliseconds: number, signal?: AbortSignal): Promise<void> {
  if (milliseconds <= 0) return;
  await new Promise<void>((resolveWait, rejectWait) => {
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolveWait();
    }, milliseconds);
    const onAbort = (): void => {
      clearTimeout(timer);
      rejectWait(signal?.reason ?? new Error('Google Drive request was aborted'));
    };
    signal?.addEventListener('abort', onAbort, { once: true });
    if (signal?.aborted) onAbort();
  });
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
